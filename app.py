#!/usr/bin/env python3
"""FlighttrackingERT - personal live flight tracker. Python 3.8+, no packages to install.

Phone/PC:  python app.py               (open in Chrome: http://localhost:8787)
Online:    deploy as a web service,    start command: python app.py

Optional OpenSky account (faster world updates, history): environment variables
OPENSKY_CLIENT_ID and OPENSKY_CLIENT_SECRET, or credentials.json next to this file.

Data: adsb.fi, adsb.lol (ODbL), OpenSky Network, adsbdb, OurAirports,
NOAA Aviation Weather Center. Personal / non-commercial use only.
"""
import base64, calendar, csv, gzip, io, json, math, os, re, sqlite3, sys, threading, time, webbrowser
import urllib.parse, urllib.request, urllib.error
from xml.etree import ElementTree
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

ONLINE = "PORT" in os.environ  # set by the host
PORT = int(os.environ.get("PORT", 8787))
HERE = os.path.dirname(os.path.abspath(__file__))
UA = "FlighttrackingERT/1.0 (personal non-commercial flight map)"
# on Android the Download folder may not be writable, so save in the app folder
DATA_DIR = os.path.expanduser("~") if "ANDROID_ROOT" in os.environ else HERE
DB_PATH = os.path.join(DATA_DIR, "flighttrackingert_history.db")
AIRPORT_CACHE = os.path.join(DATA_DIR, "flighttrackingert_airports2.json")
KEEP_HOURS = 6

# ---------------- upstream fetch na may cache at rate limit ----------------
_cache, _last, _locks = {}, {}, {}
_guard = threading.Lock()


class Upstream(Exception):
    def __init__(self, code, msg, retry=None):
        super().__init__(msg)
        self.code, self.retry = code, retry


def fetch(url, ttl=0, gap=1.1, headers=None, data=None, timeout=25):
    hit = _cache.get(url)
    if hit and time.time() - hit[0] < ttl:
        return hit[1]
    host = urllib.parse.urlparse(url).netloc
    with _guard:
        lock = _locks.setdefault(host, threading.Lock())
    with lock:
        wait = gap - (time.time() - _last.get(host, 0))
        if wait > 0:
            time.sleep(wait)
        h = {"User-Agent": UA, "Accept": "*/*", "Accept-Encoding": "gzip"}
        h.update(headers or {})
        try:
            with urllib.request.urlopen(urllib.request.Request(url, headers=h, data=data), timeout=timeout) as r:
                body = r.read()
                if r.headers.get("Content-Encoding") == "gzip":
                    body = gzip.decompress(body)
        except urllib.error.HTTPError as e:
            raise Upstream(e.code, "%s returned HTTP %s" % (host, e.code),
                           e.headers.get("X-Rate-Limit-Retry-After-Seconds") or e.headers.get("Retry-After"))
        except Exception as e:
            raise Upstream(502, "Cannot reach %s (%s)" % (host, e))
        finally:
            _last[host] = time.time()
    if ttl:
        if len(_cache) > 400:
            _cache.clear()
        _cache[url] = (time.time(), body)
    return body


def fetch_json(url, **kw):
    body = fetch(url, **kw)
    if not body.strip():
        return None
    try:
        return json.loads(body)
    except ValueError:
        raise Upstream(502, "Bad response from " + urllib.parse.urlparse(url).netloc)


# ---------------- aircraft normalisation ----------------
def num(v):
    return v if isinstance(v, (int, float)) else None


def from_readsb(a, now):
    if num(a.get("lat")) is None or num(a.get("lon")) is None:
        return None
    ground = a.get("alt_baro") == "ground"
    return {
        "hex": str(a.get("hex", "")).lower(), "cs": (a.get("flight") or "").strip(),
        "reg": a.get("r"), "type": a.get("t"), "desc": a.get("desc"), "year": a.get("year"),
        "op": a.get("ownOp"), "lat": a["lat"], "lon": a["lon"],
        "alt": 0 if ground else num(a.get("alt_baro")), "ground": ground,
        "gs": num(a.get("gs")), "trk": num(a.get("track")) if num(a.get("track")) is not None else num(a.get("true_heading")),
        "vr": num(a.get("baro_rate")) if num(a.get("baro_rate")) is not None else num(a.get("geom_rate")),
        "sq": a.get("squawk"), "cat": a.get("category"),
        "t": int(now - (num(a.get("seen_pos")) or 0)), "src": "adsb",
        "mil": bool(int(a.get("dbFlags") or 0) & 1),
        **{k: num(a.get(k)) for k in ("wd", "ws", "oat", "tat", "ias", "tas", "mach", "nav_altitude_mcp")},
    }


def readsb_query(paths):
    """Try adsb.fi first, then adsb.lol."""
    errors = []
    for url in paths:
        try:
            j = fetch_json(url, ttl=4) or {}
            now = time.time()
            rows = j.get("ac") or j.get("aircraft") or []
            return [x for x in (from_readsb(a, now) for a in rows) if x]
        except Upstream as e:
            errors.append(str(e))
    raise Upstream(502, "; ".join(errors))


# ---------------- OpenSky (whole world) ----------------
_token = {"v": None, "exp": 0}
_world = {"at": 0, "ac": [], "block": 0, "error": None}
_world_lock = threading.Lock()


def opensky_creds():
    i, k = os.environ.get("OPENSKY_CLIENT_ID"), os.environ.get("OPENSKY_CLIENT_SECRET")
    path = os.path.join(HERE, "credentials.json")
    if not (i and k) and os.path.exists(path):
        with open(path, encoding="utf-8") as f:
            c = json.load(f)
        i, k = c.get("clientId") or c.get("client_id"), c.get("clientSecret") or c.get("client_secret")
    return (i, k) if i and k else None


def opensky_headers():
    c = opensky_creds()
    if not c:
        return {}
    if time.time() > _token["exp"]:
        form = urllib.parse.urlencode({"grant_type": "client_credentials", "client_id": c[0], "client_secret": c[1]}).encode()
        j = fetch_json("https://auth.opensky-network.org/auth/realms/opensky-network/protocol/openid-connect/token",
                       data=form, headers={"Content-Type": "application/x-www-form-urlencoded"})
        _token.update(v=j["access_token"], exp=time.time() + j.get("expires_in", 1800) - 60)
    return {"Authorization": "Bearer " + _token["v"]}


def world():
    with _world_lock:
        auth = opensky_creds() is not None
        interval = 30 if auth else 150
        now = time.time()
        if now - _world["at"] >= interval and now >= _world["block"]:
            _world["at"] = now
            try:
                j = fetch_json("https://opensky-network.org/api/states/all", headers=opensky_headers(), timeout=40)
                out = []
                for s in j.get("states") or []:
                    if s[5] is None or s[6] is None:
                        continue
                    out.append({
                        "hex": s[0], "cs": (s[1] or "").strip(), "country": s[2],
                        "lon": s[5], "lat": s[6], "ground": bool(s[8]),
                        "alt": 0 if s[8] else (round(s[7] * 3.28084) if s[7] is not None else None),
                        "gs": round(s[9] * 1.94384) if s[9] is not None else None, "trk": s[10],
                        "vr": round(s[11] * 196.85) if s[11] is not None else None,
                        "sq": s[14], "t": s[3] or s[4], "src": "opensky"})
                _world.update(ac=out, error=None)
                if now - _world.get('saved', 0) >= 150:
                    _world['saved'] = now
                    record(out)
            except Exception as e:
                retry = getattr(e, "retry", None)
                _world["block"] = now + (int(retry) if str(retry).isdigit() else 300)
                _world["error"] = str(e)
        return {"ac": _world["ac"], "error": _world["error"], "interval": interval}


# ---------------- history for replay ----------------
_db_lock = threading.Lock()
db = sqlite3.connect(DB_PATH, check_same_thread=False)
db.execute("CREATE TABLE IF NOT EXISTS p(t INTEGER, hex TEXT, cs TEXT, type TEXT, lat REAL, lon REAL,"
           " alt INTEGER, trk REAL, gs REAL, PRIMARY KEY(hex,t))")
db.execute("CREATE INDEX IF NOT EXISTS pt ON p(t)")
_pruned = [0]


def record(rows):
    data = [(int(a["t"] // 10 * 10), a["hex"], a.get("cs"), a.get("type"), a["lat"], a["lon"],
             a.get("alt"), a.get("trk"), a.get("gs")) for a in rows if a.get("t")]
    with _db_lock:
        db.executemany("INSERT OR IGNORE INTO p VALUES(?,?,?,?,?,?,?,?,?)", data)
        if time.time() - _pruned[0] > 600:
            db.execute("DELETE FROM p WHERE t<?", (time.time() - KEEP_HOURS * 3600,))
            _pruned[0] = time.time()
        db.commit()


def history_range():
    with _db_lock:
        lo = db.execute("SELECT MIN(t) FROM p").fetchone()[0]
        hi = db.execute("SELECT MAX(t) FROM p").fetchone()[0]
    return {"from": lo, "to": hi}


def history_at(t, s, w, n, e):
    with _db_lock:
        rows = db.execute(
            "SELECT hex,cs,type,lat,lon,alt,trk,gs,MAX(t) FROM p WHERE t BETWEEN ? AND ?"
            " AND lat BETWEEN ? AND ? AND lon BETWEEN ? AND ? GROUP BY hex LIMIT 15000",
            (t - 200, t, s, n, w, e)).fetchall()
    keys = ("hex", "cs", "type", "lat", "lon", "alt", "trk", "gs", "t")
    return [dict(zip(keys, r)) for r in rows]


def history_trail(h):
    with _db_lock:
        return db.execute("SELECT t,lat,lon,alt FROM p WHERE hex=? AND t>? ORDER BY t",
                          (h, time.time() - 3 * 3600)).fetchall()


# ---------------- airports + ATC frequencies ----------------
_ap_lock = threading.Lock()


def airports():
    with _ap_lock:
        if os.path.exists(AIRPORT_CACHE) and time.time() - os.path.getmtime(AIRPORT_CACHE) < 30 * 86400:
            with open(AIRPORT_CACHE, "rb") as f:
                return f.read()
        base = "https://davidmegginson.github.io/ourairports-data/"

        def table(name):
            return csv.DictReader(io.StringIO(fetch(base + name, gap=0, timeout=90).decode("utf-8")))

        freqs = {}
        for r in table("airport-frequencies.csv"):
            freqs.setdefault(r["airport_ident"], []).append(
                [r["type"], r["description"], r["frequency_mhz"]])
        out = []
        for r in table("airports.csv"):
            if r["type"] == "closed":
                continue
            f = freqs.get(r["ident"], [])
            atc = any(re.search(r"TWR|TOWER|APP|ATC|GND", x[0].upper()) for x in f)
            size = {"large_airport": 3, "medium_airport": 2}.get(r["type"], 1)
            if size == 1 and not atc:
                continue
            out.append({"id": r.get("icao_code") or r.get("gps_code") or r["ident"], "iata": r["iata_code"],
                        "name": r["name"], "city": r["municipality"], "cc": r["iso_country"],
                        "k": r["ident"], "lat": round(float(r["latitude_deg"]), 5), "lon": round(float(r["longitude_deg"]), 5),
                        "elev": r["elevation_ft"], "size": size, "atc": atc, "freq": f})
        body = json.dumps(out, separators=(",", ":")).encode()
        with open(AIRPORT_CACHE, "wb") as fh:
            fh.write(body)
        return body


# ---------------- v2: military, history, hazards, runways, FAA ----------------
def military():
    ac = readsb_query(["https://opendata.adsb.fi/api/v2/mil", "https://api.adsb.lol/v2/mil"])
    for a in ac:
        a["mil"] = True
    record(ac)
    return {"ac": ac}


def opensky_history(path):
    if not opensky_creds():
        raise Upstream(400, "Needs a free OpenSky account: set OPENSKY_CLIENT_ID and OPENSKY_CLIENT_SECRET in Render > Environment.")
    try:
        return fetch_json("https://opensky-network.org/api/" + path, ttl=3600, headers=opensky_headers(), timeout=40)
    except Upstream as e:
        if e.code == 404:
            return None
        if e.code == 429:
            raise Upstream(429, "OpenSky quota used up. Try again later.")
        raise


_runways = {}


def runways(ident):
    with _ap_lock:
        if not _runways:
            text = fetch("https://davidmegginson.github.io/ourairports-data/runways.csv", gap=0, timeout=90).decode("utf-8")
            for r in csv.DictReader(io.StringIO(text)):
                if r["closed"] == "1":
                    continue
                try:
                    line = [[float(r["le_latitude_deg"]), float(r["le_longitude_deg"])],
                            [float(r["he_latitude_deg"]), float(r["he_longitude_deg"])]]
                except ValueError:
                    line = None
                _runways.setdefault(r["airport_ident"], []).append(
                    {"a": r["le_ident"], "b": r["he_ident"], "len": r["length_ft"], "wid": r["width_ft"],
                     "surf": r["surface"], "line": line})
    return _runways.get(ident, [])


def faa_delays(code):
    root = ElementTree.fromstring(fetch("https://nasstatus.faa.gov/api/airport-status-information", ttl=120))
    out = []
    for group in root.iter("Delay_type"):
        name = group.findtext("Name", "")
        for node in group.iter():
            if node.findtext("ARPT") == code:
                out.append(name + "\n" + "\n".join(
                    "%s: %s" % (x.tag, x.text.strip()) for x in node.iter() if x.text and x.text.strip()))
    return out


def bbox_arg(q):
    v = [float(x) for x in q["bbox"].split(",")]
    if len(v) != 4 or not all(math.isfinite(x) for x in v):
        raise ValueError("bbox")
    return ",".join("%.1f" % x for x in v)


def route_v2(path, q):
    if path == "/api/mil":
        return military()
    if path == "/api/route":
        cs = q.get("cs", "").strip().upper()
        if not CODE.match(cs):
            raise ValueError("cs")
        try:
            r = (fetch_json("https://api.adsbdb.com/v0/callsign/" + cs, ttl=3600, gap=0.3) or {}).get("response")
        except Upstream as e:
            if e.code != 404:
                raise
            r = None
        return {"route": r.get("flightroute") if isinstance(r, dict) else None}
    if path in ("/api/flights", "/api/track"):
        h = q.get("hex", "").lower()
        if not HEX.match(h):
            raise ValueError("hex")
        if path == "/api/track":
            t = int(fnum(q, "time", 0, 4e9))
            return {"path": (opensky_history("tracks/all?icao24=%s&time=%d" % (h, t)) or {}).get("path", [])}
        begin = calendar.timegm(time.strptime(q["day"], "%Y-%m-%d"))
        return {"flights": opensky_history("flights/aircraft?icao24=%s&begin=%d&end=%d" % (h, begin, begin + 86399)) or []}
    if path in ("/api/board", "/api/runways", "/api/faa"):
        i = q.get("id", "").upper()
        if not CODE.match(i):
            raise ValueError("id")
        if path == "/api/runways":
            return {"runways": runways(i)}
        if path == "/api/faa":
            return {"delays": faa_delays(i)}
        begin = int(time.time() // 86400 * 86400) - 86400
        out = {"errors": []}
        for k in ("arrival", "departure"):
            try:
                out[k] = opensky_history("flights/%s?airport=%s&begin=%d&end=%d" % (k, i, begin, begin + 86399)) or []
            except Upstream as e:
                out[k] = []
                out["errors"].append(str(e))
        return out
    if path == "/api/metarmap":
        j = fetch_json("https://aviationweather.gov/api/data/metar?format=json&bbox=" + bbox_arg(q), ttl=180, gap=0.7)
        return {"metar": j or []}
    if path == "/api/hazards":
        out = {"features": [], "errors": []}
        for u in ("isigmet?format=geojson", "airsigmet?format=geojson", "pirep?format=geojson&age=2&bbox=" + bbox_arg(q)):
            try:
                j = fetch_json("https://aviationweather.gov/api/data/" + u, ttl=240, gap=0.7) or {}
                out["features"] += [f for f in j.get("features", []) if f.get("geometry")]
            except Upstream as e:
                out["errors"].append(str(e))
        return out
    return None


# ---------------- HTTP server ----------------
HEX = re.compile(r"^[0-9a-f]{6}$")
CODE = re.compile(r"^[A-Z0-9-]{2,10}$")


def fnum(q, k, lo, hi):
    v = float(q[k])
    if not math.isfinite(v):
        raise ValueError(k)
    return min(hi, max(lo, v))


def route(path, q):
    if path == "/api/area":
        lat, lon = fnum(q, "lat", -90, 90), fnum(q, "lon", -180, 180)
        d = int(fnum(q, "dist", 5, 250))
        ac = readsb_query([
            "https://opendata.adsb.fi/api/v3/lat/%.3f/lon/%.3f/dist/%d" % (lat, lon, d),
            "https://api.adsb.lol/v2/point/%.3f/%.3f/%d" % (lat, lon, d)])
        record(ac)
        return {"ac": ac}
    if path == "/api/world":
        return world()
    if path == "/api/find":
        v = q.get("q", "").strip().upper()
        if not CODE.match(v):
            raise ValueError("q")
        kinds = ["hex"] if HEX.match(v.lower()) else []
        kinds += ["registration"] if "-" in v or v.startswith("N") else ["callsign", "registration"]
        for k in kinds:
            ac = readsb_query(["https://opendata.adsb.fi/api/v2/%s/%s" % (k, v),
                               "https://api.adsb.lol/v2/%s/%s" % ("reg" if k == "registration" else k, v)])
            if ac:
                return {"ac": ac}
        return {"ac": []}
    if path == "/api/details":
        h = q.get("hex", "").lower()
        cs = q.get("cs", "").strip().upper()
        if not HEX.match(h):
            raise ValueError("hex")
        out = {"live": None, "aircraft": None, "route": None, "errors": []}
        try:
            ac = readsb_query(["https://opendata.adsb.fi/api/v2/hex/" + h, "https://api.adsb.lol/v2/hex/" + h])
            out["live"] = ac[0] if ac else None
        except Upstream as e:
            out["errors"].append(str(e))
        for key, url in (("aircraft", "https://api.adsbdb.com/v0/aircraft/" + h),
                         ("route", "https://api.adsbdb.com/v0/callsign/" + cs if CODE.match(cs) else None)):
            if not url:
                continue
            try:
                r = (fetch_json(url, ttl=3600, gap=0.3) or {}).get("response")
                if isinstance(r, dict):
                    out[key] = r.get("aircraft" if key == "aircraft" else "flightroute")
            except Upstream as e:
                if e.code != 404:
                    out["errors"].append(str(e))
        return out
    if path == "/api/weather":
        i = q.get("id", "").upper()
        if not re.match(r"^[A-Z0-9]{4}$", i):
            raise ValueError("id")
        out = {}
        for k in ("metar", "taf"):
            try:
                out[k] = fetch_json("https://aviationweather.gov/api/data/%s?ids=%s&format=json" % (k, i),
                                    ttl=120, gap=0.7) or []
            except Upstream as e:
                out[k], out[k + "Error"] = [], str(e)
        return out
    if path == "/api/trail":
        h = q.get("hex", "").lower()
        if not HEX.match(h):
            raise ValueError("hex")
        pts = history_trail(h)
        try:
            j = fetch_json("https://opensky-network.org/api/tracks/all?icao24=%s&time=0" % h,
                           ttl=60, headers=opensky_headers())
            first = pts[0][0] if pts else time.time() + 1
            older = [(p[0], p[1], p[2], round((p[3] or 0) * 3.28084)) for p in (j or {}).get("path", [])
                     if p[0] < first and p[1] is not None]
            pts = older + pts
        except Exception:
            pass  # our own history still works
        return {"path": pts}
    if path == "/api/history/range":
        return history_range()
    if path == "/api/history":
        return {"ac": history_at(int(fnum(q, "t", 0, 4e9)), fnum(q, "s", -90, 90), fnum(q, "w", -180, 180),
                                 fnum(q, "n", -90, 90), fnum(q, "e", -180, 180))}
    return None


# ---------------- installable app (PWA) ----------------
MANIFEST = {'name': 'FlighttrackingERT', 'short_name': 'FlighttrackingERT', 'description': 'Live flight tracker with satellite map, METAR and replay', 'start_url': '/', 'scope': '/', 'display': 'standalone', 'background_color': '#0b1220', 'theme_color': '#0b1220', 'icons': [{'src': '/icon-192.png', 'sizes': '192x192', 'type': 'image/png', 'purpose': 'any'}, {'src': '/icon-192.png', 'sizes': '192x192', 'type': 'image/png', 'purpose': 'maskable'}, {'src': '/icon-512.png', 'sizes': '512x512', 'type': 'image/png', 'purpose': 'any'}, {'src': '/icon-512.png', 'sizes': '512x512', 'type': 'image/png', 'purpose': 'maskable'}]}
ICON192 = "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"
ICON512 = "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"
OFFLINE = "<meta name=viewport content='width=device-width'><body style='font-family:sans-serif'><h3>FlighttrackingERT</h3>No connection to the server. <a href='/'>Try again</a>"
SW = ("self.addEventListener('notificationclick',e=>{e.notification.close();e.waitUntil(clients.matchAll({type:'window'}).then(w=>w[0]?w[0].focus():clients.openWindow('/')))});"
      "self.addEventListener('fetch',e=>{if(e.request.mode==='navigate')e.respondWith(fetch(e.request).catch("
      "()=>new Response(%s,{headers:{'Content-Type':'text/html'}})))});" % json.dumps(OFFLINE))
STATIC = {
    "/manifest.webmanifest": ("application/manifest+json", json.dumps(MANIFEST).encode()),
    "/sw.js": ("text/javascript", SW.encode()),
    "/icon-192.png": ("image/png", base64.b64decode(ICON192)),
    "/icon-512.png": ("image/png", base64.b64decode(ICON512)),
}


class Handler(BaseHTTPRequestHandler):
    def log_message(self, *a):
        pass

    def send(self, code, body, ctype="application/json"):
        if isinstance(body, (dict, list)):
            body = json.dumps(body, separators=(",", ":")).encode()
        zipped = len(body) > 2000 and "gzip" in self.headers.get("Accept-Encoding", "")
        if zipped:
            body = gzip.compress(body, 4)
        self.send_response(code)
        self.send_header("Content-Type", ctype)
        if zipped:
            self.send_header("Content-Encoding", "gzip")
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        u = urllib.parse.urlparse(self.path)
        q = dict(urllib.parse.parse_qsl(u.query))
        try:
            if u.path == "/":
                return self.send(200, PAGE.encode("utf-8"), "text/html; charset=utf-8")
            if u.path in STATIC:
                return self.send(200, STATIC[u.path][1], STATIC[u.path][0])
            if u.path == "/api/airports":
                return self.send(200, airports())
            res = route(u.path, q)
            if res is None:
                res = route_v2(u.path, q)
            if res is None:
                return self.send(404, {"error": "not found"})
            self.send(200, res)
        except (BrokenPipeError, ConnectionResetError):
            pass
        except (KeyError, ValueError):
            self.send(400, {"error": "bad request"})
        except Upstream as e:
            self.send(502, {"error": str(e)})
        except Exception as e:
            self.send(500, {"error": str(e)})


def main():
    host = "0.0.0.0" if ONLINE or "--lan" in sys.argv else "127.0.0.1"
    srv = ThreadingHTTPServer((host, PORT), Handler)
    url = "http://localhost:%d" % PORT
    print("FlighttrackingERT running: " + url + "   (Ctrl+C to stop)", flush=True)
    if not ONLINE and "--no-browser" not in sys.argv:
        threading.Timer(1, lambda: webbrowser.open(url)).start()
    try:
        srv.serve_forever()
    except KeyboardInterrupt:
        pass


PAGE = r'''<!doctype html>
<html lang="en"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>FlighttrackingERT - Live Flight Tracker</title>
<meta name="description" content="FlighttrackingERT: live flight tracker with satellite map, aircraft details, METAR and replay">
<meta name="theme-color" content="#0b1220">
<link rel="manifest" href="/manifest.webmanifest">
<link rel="icon" href="/icon-192.png">
<link rel="stylesheet" href="https://cdnjs.cloudflare.com/ajax/libs/leaflet/1.9.4/leaflet.min.css">
<script src="https://cdnjs.cloudflare.com/ajax/libs/leaflet/1.9.4/leaflet.min.js"></script>
<style>
*{box-sizing:border-box}
html,body{margin:0;height:100%;background:#0b1220;color:#e8edf5;font:14px system-ui,Segoe UI,Roboto,sans-serif}
#map{position:fixed;inset:0;background:#0b1220}
#sky{position:fixed;inset:0;z-index:450;pointer-events:none}
.box{position:fixed;z-index:1000;background:rgba(18,24,38,.95);border:1px solid #2b364d;border-radius:10px;box-shadow:0 6px 24px #0008}
#top{top:10px;left:10px;right:10px;z-index:1003!important;display:flex;gap:8px;align-items:center;padding:8px;flex-wrap:wrap}
#logo{font-weight:800;color:#ffcc00;letter-spacing:.5px;margin:0 6px}
input,select,button{background:#1d2639;color:#e8edf5;border:1px solid #34415c;border-radius:7px;padding:7px 10px;font:inherit}
button{cursor:pointer}button:hover{border-color:#ffcc00}button.on{background:#ffcc00;color:#111;border-color:#ffcc00}
#q{width:260px;max-width:100%}
#results{top:62px;left:10px;width:340px;max-width:calc(100% - 20px);max-height:50vh;overflow:auto}
.row{padding:8px 12px;border-bottom:1px solid #263149;cursor:pointer}.row:hover{background:#222d44}
#panel{top:66px;left:10px;bottom:34px;width:350px;overflow:auto}
#filters label{display:block;margin:8px 0 3px;color:#9fb0cc}#filters input:not([type=checkbox]){width:100%}
.head{padding:12px 40px 10px 14px;background:#232c41}.head b{font-size:21px;color:#ffcc00}
.x{position:absolute;right:8px;top:8px;padding:2px 9px}
.photo img{width:100%;display:block;min-height:120px;object-fit:cover}
.cred{font-size:11px;padding:4px 14px;color:#9fb0cc}a{color:#7cc4ff}
.sec{padding:10px 14px;border-top:1px solid #2b364d}.sec h4{margin:0 0 8px;font-size:11px;text-transform:uppercase;color:#8fa1c2}
.grid{display:grid;grid-template-columns:1fr 1fr;gap:8px}
.grid div{background:#1b2336;border-radius:7px;padding:7px 9px;overflow-wrap:anywhere}.grid small{display:block;color:#8fa1c2;font-size:11px}
.route{display:flex;justify-content:space-between;align-items:center;text-align:center;gap:8px}
.route>div{flex:1;cursor:pointer}.route b{font-size:26px;display:block}
.bar{height:5px;background:#2b364d;border-radius:3px;margin-top:8px}.bar i{display:block;height:100%;background:#ffcc00;border-radius:3px}
pre{white-space:pre-wrap;background:#0f1626;padding:8px;border-radius:7px;margin:6px 0;font-size:12px}
.tag{display:inline-block;padding:2px 8px;border-radius:5px;font-weight:700;font-size:12px}
#status{left:10px;bottom:8px;padding:4px 10px;font-size:12px;border-radius:6px}
#play{left:50%;transform:translateX(-50%);bottom:40px;width:min(640px,calc(100% - 20px));padding:10px 14px;z-index:1002}
#play input[type=range]{width:100%}
#alerts{right:10px;bottom:44px;max-width:260px}#alerts .row{color:#ff8a80}
#side{right:10px;top:80px;bottom:40px;width:340px;max-width:calc(100% - 20px);overflow:auto;padding:14px;z-index:1004}
#toast{left:50%;transform:translateX(-50%);bottom:90px;padding:10px 14px;max-width:calc(100% - 20px);width:max-content;z-index:1006}
#v3d{position:fixed;inset:0;z-index:2000}#b3dx{position:fixed;top:10px;left:10px;z-index:2001}#bStop{position:fixed;bottom:44px;left:50%;transform:translateX(-50%);z-index:1005}
.leaflet-popup-content{color:#111;max-height:200px;overflow:auto}
.hide{display:none!important}
@media(max-width:700px){#panel{top:auto;right:10px;width:auto;height:55%;bottom:34px}#logo{display:none}#top{flex-wrap:nowrap;overflow-x:auto}#top>*{flex:0 0 auto}#top button,#top select{padding:7px 9px;font-size:12px}#base{width:130px}#q{width:220px}#results{top:120px}}
/* ---- v3 design ---- */
:root{--glass:rgba(13,20,36,.86);--edge:rgba(255,255,255,.10);--gold:#ffcc00}
.box{background:var(--glass);border:1px solid var(--edge);border-radius:18px;backdrop-filter:blur(14px);box-shadow:0 10px 30px #0007}
input,select,button{border-radius:12px;background:rgba(255,255,255,.07);border-color:var(--edge)}
select option{color:#111}
button.on{background:linear-gradient(135deg,#ffe066,#ffb300);color:#1b1400;border-color:transparent;font-weight:600}
#top{flex-wrap:nowrap!important;overflow:visible!important;padding:8px 10px}
#logo{display:flex;align-items:center;gap:8px;color:#fff;margin:0}#logo img{width:30px;height:30px;border-radius:9px}#logo i{color:var(--gold);font-style:normal}
#top #q{flex:1 1 auto;width:auto;min-width:0;border-radius:999px;padding:9px 16px}
#dock{position:fixed;right:10px;top:82px;z-index:999;display:flex;flex-direction:column;gap:9px;max-height:calc(100% - 125px);overflow-y:auto;scrollbar-width:none}
.fab{flex:0 0 auto;width:54px;height:54px;border-radius:50%;padding:0;display:flex;flex-direction:column;align-items:center;justify-content:center;gap:1px;background:var(--glass);border:1px solid var(--edge);box-shadow:0 6px 18px #0008;color:#e8edf5}
.fab svg{width:25px;height:25px}.fab span{font-size:9px;line-height:1;letter-spacing:.2px}
#bFilter svg,#bAr svg{width:31px;height:31px}
.fab.on{background:linear-gradient(135deg,#ffe066,#ffb300);color:#1b1400}#bFilter.on{background:#3a2a00;color:#ffe066;border-color:var(--gold)}
.sheet{position:fixed;right:74px;top:82px;width:300px;max-width:calc(100% - 84px);max-height:calc(100% - 125px);overflow:auto;padding:14px;z-index:1002}
.sheet h4,#side h4{margin:4px 0 8px;font-size:11px;letter-spacing:.8px;text-transform:uppercase;color:#8fa1c2}
#filters label{display:block;margin:9px 0 3px;color:#b9c6de;font-size:12px}#filters input:not([type=checkbox]){width:100%}
#types{display:grid;grid-template-columns:repeat(3,1fr);gap:8px}#types button{padding:6px;font-size:12px}
#types i{display:block;height:42px;border-radius:8px;margin-bottom:4px}
.t1{background:linear-gradient(115deg,transparent 46%,#ffd54f 47% 52%,transparent 53%),linear-gradient(135deg,#24502f,#6b7f4a 55%,#1f5673)}
.t2{background:linear-gradient(135deg,#24502f,#6b7f4a 55%,#1f5673)}.t3{background:linear-gradient(135deg,#0c0f15,#343b49)}
.wide{width:100%;margin:8px 0 10px;font-size:12px}.chips{display:flex;flex-wrap:wrap;gap:7px;margin-bottom:12px}.chips button{border-radius:999px;font-size:12px;padding:7px 12px}
#region{width:100%}
.head{background:linear-gradient(135deg,#25335a,#17213a);border-radius:18px 18px 0 0}
.sec button,#side button{margin:0 4px 6px 0}
.grid div{background:rgba(255,255,255,.05);border-radius:11px}
#filters{z-index:1002!important}#alerts{right:74px}#status{border-radius:999px}
#side{top:82px}
#ar{position:fixed;inset:0;z-index:2100;background:#000}#arVideo,#arCanvas{position:absolute;inset:0;width:100%;height:100%;object-fit:cover}#arCanvas{touch-action:none}
#arClose{position:absolute;top:12px;left:12px;background:var(--glass)}#arInfo{position:absolute;bottom:18px;left:50%;transform:translateX(-50%);background:var(--glass);padding:8px 14px;border-radius:999px;font-size:12px;max-width:92%;text-align:center}
@media(max-width:700px){.leaflet-control-zoom{display:none}#logo b{display:none}#panel{top:auto!important;height:58%;z-index:1001}#side{left:10px;width:auto}#play{bottom:60px}}
.hide{display:none!important}
</style></head><body>
<div id="map"></div><canvas id="sky"></canvas>
<div id="top" class="box">
 <span id="logo"><img src="/icon-192.png" alt=""><b>Flighttracking<i>ERT</i></b></span>
 <input id="q" placeholder="Search flight, reg or airport" autocomplete="off">
 <button id="bInstall" class="on hide">Install</button>
</div>
<nav id="dock"><button id="bLayers" class="fab" aria-label="Map"><svg viewBox="0 0 48 48" aria-hidden="true"><path d="M24 7 43 17 24 27 5 17ZM8 25l16 9 16-9M8 33l16 9 16-9" fill="none" stroke="currentColor" stroke-width="3.2" stroke-linecap="round" stroke-linejoin="round"/></svg><span>Map</span></button><button id="bFilter" class="fab" aria-label="Filters"><svg viewBox="0 0 48 48" aria-hidden="true"><defs><linearGradient id="gC" x1="0" y1="0" x2="1" y2="1"><stop offset="0" stop-color="#fff3b0"/><stop offset=".5" stop-color="#ffc928"/><stop offset="1" stop-color="#c67c00"/></linearGradient></defs><circle cx="24" cy="24" r="21" fill="url(#gC)"/><circle cx="24" cy="24" r="16" fill="none" stroke="#8a5600" stroke-width="1.6" opacity=".65"/><path d="M14 16h20l-7.5 9v8l-5 3V25z" fill="#5b3800"/><path d="M10 18a15 15 0 0 1 9-9" fill="none" stroke="#fff" stroke-width="2.4" stroke-linecap="round" opacity=".8"/></svg><span>Filters</span></button><button id="bAr" class="fab" aria-label="AR"><svg viewBox="0 0 48 48" aria-hidden="true"><defs><linearGradient id="gA" x1="0" y1="0" x2="1" y2="1"><stop offset="0" stop-color="#5ee7ff"/><stop offset=".55" stop-color="#5b7cff"/><stop offset="1" stop-color="#b45cff"/></linearGradient></defs><path d="M6 16a5 5 0 0 1 5-5h5l3-4h10l3 4h5a5 5 0 0 1 5 5v19a5 5 0 0 1-5 5H11a5 5 0 0 1-5-5z" fill="url(#gA)"/><circle cx="24" cy="26" r="11" fill="#0d1526" stroke="#fff" stroke-width="2"/><path d="M24 18.5c1 0 1.5 1.2 1.5 2.5v3l6.5 4v2l-6.5-2v3.5l2 1.5v1.5l-3.5-1-3.500 1V33l2-1.500V28L16 30v-2l6.500-4v-3c0-1.300.5-2.500 1.500-2.500z" fill="#ffcc00"/><circle cx="37" cy="17" r="2.200" fill="#fff"/></svg><span>AR</span></button><button id="b3d" class="fab" aria-label="3D"><svg viewBox="0 0 48 48" aria-hidden="true"><path d="M24 5 41 14.500v19L24 43 7 33.500v-19ZM7 14.500 24 24l17-9.500M24 24v19" fill="none" stroke="currentColor" stroke-width="3.2" stroke-linecap="round" stroke-linejoin="round"/></svg><span>3D</span></button><button id="bAlerts" class="fab" aria-label="Alerts"><svg viewBox="0 0 48 48" aria-hidden="true"><path d="M12 33V21a12 12 0 0 1 24 0v12l4 4H8zM20 42h8" fill="none" stroke="currentColor" stroke-width="3.2" stroke-linecap="round" stroke-linejoin="round"/></svg><span>Alerts</span></button><button id="bPlay" class="fab" aria-label="Replay"><svg viewBox="0 0 48 48" aria-hidden="true"><path d="M10 24a15 15 0 1 0 5-11M14 6v8h8M21 18l10 6-10 6z" fill="none" stroke="currentColor" stroke-width="3.2" stroke-linecap="round" stroke-linejoin="round"/></svg><span>Replay</span></button><button id="bMe" class="fab" aria-label="Locate"><svg viewBox="0 0 48 48" aria-hidden="true"><path d="M24 4v8M24 36v8M4 24h8M36 24h8M24 12a12 12 0 1 0 0 24 12 12 0 1 0 0-24M24 22v4M22 24h4" fill="none" stroke="currentColor" stroke-width="3.2" stroke-linecap="round" stroke-linejoin="round"/></svg><span>Locate</span></button></nav>
<div id="layers" class="box sheet hide">
 <h4>Map type</h4>
 <div id="types"><button data-map="hybrid" class="on"><i class="t1"></i>Hybrid</button><button data-map="satellite"><i class="t2"></i>Satellite</button><button data-map="dark"><i class="t3"></i>Dark</button></div>
 <button data-map="google" class="wide">Google satellite (needs your API key)</button>
 <h4>Layers</h4><div class="chips"><button id="bAtc" class="on">ATC & airports</button><button id="bRain">Rain radar</button><button id="bClouds">Clouds</button><button id="bSig">SIGMET & turbulence</button><button id="bMetar">Airport weather</button><button id="bNight">Day / night</button><button id="bMil">Military only</button></div>
 <h4>Jump to</h4>
 <select id="region"><option value="">Choose a region…</option><option value="20,10,2">Whole world</option><option value="14.5,121,7">Philippines</option><option value="8,108,5">Southeast Asia</option><option value="33,115,4">Asia</option><option value="50,10,5">Europe</option><option value="39,-96,4">America</option><option value="25,52,5">Middle East</option><option value="-27,140,4">Australia</option><option value="3,22,3">Africa</option><option value="-18,-58,3">South America</option></select>
</div>
<div id="results" class="box hide"></div>
<div id="panel" class="box hide"></div>
<div id="filters" class="box sheet hide">
 <h4>Filters</h4>
 <label>Airline / callsign prefix (e.g. PAL, CEB, UAE)</label><input id="fCs">
 <label>Aircraft type (e.g. A32, B77)</label><input id="fType">
 <label>Minimum altitude (ft)</label><input id="fMin" type="number">
 <label>Maximum altitude (ft)</label><input id="fMax" type="number">
 <label class="check"><input id="fGround" type="checkbox" checked> Show aircraft on the ground</label>
 <label class="check"><input id="fTags" type="checkbox" checked> Show callsign labels</label>
</div>
<div id="play" class="box hide">
 <div style="display:flex;gap:8px;align-items:center;margin-bottom:6px">
  <button id="pGo">⏵</button><select id="pSpeed"><option value="10">10x</option><option value="30" selected>30x</option><option value="60">60x</option><option value="300">300x</option></select>
  <b id="pTime" style="flex:1"></b><button id="pLive">Back to LIVE</button></div>
 <input id="pBar" type="range" step="10"><div class="cred">Replay uses positions recorded while the app server was running (up to 6 hours).</div>
</div>
<div id="alerts" class="box hide"></div>
<div id="side" class="box hide"></div><div id="toast" class="box hide"></div>
<div id="v3d" class="hide"></div><button id="b3dx" class="hide">✕ Close 3D</button><button id="bStop" class="hide">✕ Close replay</button>
<div id="ar" class="hide"><video id="arVideo" autoplay playsinline muted></video><canvas id="arCanvas"></canvas><button id="arClose">✕ Close AR</button><div id="arInfo"></div></div>
<div id="status" class="box">Connecting…</div>
<script>
"use strict";
const $=id=>document.getElementById(id);
const esc=v=>String(v??"").replace(/[&<>"']/g,c=>({"&":"&amp;","<":"&lt;",">":"&gt;",'"':"&quot;","'":"&#39;"}[c]));
const val=(v,u="")=>v===null||v===undefined||v===""?"—":esc(v)+u;
const store={get(k){try{return localStorage.getItem(k)}catch(e){return null}},set(k,v){try{localStorage.setItem(k,v)}catch(e){}}};
async function api(u){const r=await fetch(u);const j=await r.json();if(!r.ok)throw new Error(j.error||r.status);return j}
const now=()=>Date.now()/1000;
/* keep panels below the top bar */
new ResizeObserver(()=>{const y=$("top").offsetHeight+18;for(const id of["results","panel"])$(id).style.top=(id==="panel"&&innerWidth<=700)?"auto":y+"px"}).observe($("top"));

/* ---------- map ---------- */
const map=L.map("map",{zoomControl:false,worldCopyJump:true,minZoom:2,maxZoom:18}).setView([14.5,121],6);
L.control.zoom({position:"bottomright"}).addTo(map);
const ESRI="https://server.arcgisonline.com/ArcGIS/rest/services/";
const esri=L.tileLayer(ESRI+"World_Imagery/MapServer/tile/{z}/{y}/{x}",{maxZoom:18,attribution:"Imagery © Esri, Maxar, Earthstar Geographics"});
const dark=L.tileLayer(ESRI+"Canvas/World_Dark_Gray_Base/MapServer/tile/{z}/{y}/{x}",{maxZoom:18,maxNativeZoom:16,attribution:"© Esri"});
const ref=(name,o)=>L.tileLayer(ESRI+name+"/MapServer/tile/{z}/{y}/{x}",{maxZoom:18,zIndex:6,...o});
const hybridRef=[ref("Reference/World_Transportation"),ref("Reference/World_Boundaries_and_Places")],darkRef=ref("Canvas/World_Dark_Gray_Reference",{maxNativeZoom:16});
let mapLayers=[];
function showMap(layers){for(const l of mapLayers)map.removeLayer(l);mapLayers=layers;for(const l of layers)l.addTo(map);layers[0].bringToBack()}
map.attributionControl.addAttribution('Flights: <a href="https://adsb.fi" target="_blank">adsb.fi</a>, <a href="https://adsb.lol" target="_blank">adsb.lol</a> (ODbL), <a href="https://opensky-network.org" target="_blank">OpenSky</a> · adsbdb · OurAirports · NOAA AWC');
async function googleLayer(){
  let key=store.get("gkey");
  if(!key){key=(prompt("Paste your Google Maps Platform API key (Map Tiles API must be enabled):")||"").trim();if(!key)return null}
  const r=await fetch("https://tile.googleapis.com/v1/createSession?key="+encodeURIComponent(key),{method:"POST",headers:{"Content-Type":"application/json"},body:JSON.stringify({mapType:"satellite",language:"en-US",region:"PH"})});
  const j=await r.json();
  if(!j.session){store.set("gkey","");throw new Error(j.error?.message||"The key was rejected")}
  store.set("gkey",key);
  return L.tileLayer(`https://tile.googleapis.com/v1/2dtiles/{z}/{x}/{y}?session=${j.session}&key=${encodeURIComponent(key)}`,{maxZoom:18,attribution:"Imagery © Google"});
}
async function setMap(type){
  let layers=type==="dark"?[dark,darkRef]:type==="satellite"?[esri]:[esri,...hybridRef];
  if(type==="google"){try{const g=await googleLayer();if(!g)return;layers=[g]}catch(e){return alert("Google: "+e.message)}}
  showMap(layers);for(const b of document.querySelectorAll("[data-map]"))b.classList.toggle("on",b.dataset.map===type);
  if(type!=="google")store.set("maptype",type);
}
for(const b of document.querySelectorAll("[data-map]"))b.onclick=()=>setMap(b.dataset.map);
setMap(["hybrid","satellite","dark"].includes(store.get("maptype"))?store.get("maptype"):"hybrid");
$("region").onchange=e=>{if(e.target.value){const[a,b,z]=e.target.value.split(",").map(Number);map.setView([a,b],z)}e.target.value=""};

/* ---------- aircraft icons (original drawings, pointing up, 64x64) ---------- */
const SHAPES={
 jet:"M32 2C34.5 2 36 6 36 11V23L61 38V43L36 35.5V49L44 55V59L33.5 56.5L32 62L30.5 56.5L20 59V55L28 49V35.5L3 43V38L28 23V11C28 6 29.5 2 32 2Z",
 heavy:"M32 1C35 1 36.5 5 36.5 10V22L43 26V22H46V28L51 31V27H54V33L63 39V44L36.5 36V49L46 56V60L34 57L32 63L30 57L18 60V56L27.5 49V36L1 44V39L10 33V27H13V31L18 28V22H21V26L27.5 22V10C27.5 5 29 1 32 1Z",
 biz:"M32 3C34 3 35 8 35 13V28L57 39V43L35 38V42L40 41V51L35 50V53L43 58V61L33 59L32 62L31 59L21 61V58L29 53V50L24 51V41L29 42V38L7 43V39L29 28V13C29 8 30 3 32 3Z",
 prop:"M30 8H34L35 14H43V16H35.5L35 23H61V31L35 33L33.5 50L42 53V57H33L32 60L31 57H22V53L30.5 50L29 33L3 31V23H29L28.5 16H21V14H29Z",
 heli:"M9 11L12 8L32 28L52 8L55 11L35 31L38 34C39 38 37 42 34 43L33 55H39V58H25V55H31L30 43C27 42 25 38 26 34L29 31ZM26 36L9 53L12 56L29 39ZM38 36L35 39L52 56L55 53Z",
};
const PATHS={};for(const k in SHAPES)PATHS[k]=new Path2D(SHAPES[k]);
function kind(a){
  const t=a.type||"";
  if(a.cat==="A7"||/^(R22|R44|R66|H1[2-9]|H47|H53|H60|H64|EC|AS3|AS5|AS6|A109|A119|A139|A169|A189|B06|B407|B412|B429|B505|S76|S92|UH|MI8)/.test(t))return["heli",.95];
  if(/^(A38|A34|B74|AN12|C5M|IL76|IL96)/.test(t))return["heavy",1.35];
  if(a.cat==="A5"||/^(B77|B78|A35|A33|B76|MD11|C17|A30)/.test(t))return["jet",1.25];
  if(/^(C1[0-9]{2}|C20|C21|P28|P32|P46|PA|SR2|DA[24]|BE[2-5]|AT[4-7]|DH8|PC12|C208|C130|E110|SF34|D228|TBM)/.test(t)||a.cat==="A1"||a.cat==="B1"||a.cat==="B4")return["prop",a.cat==="A1"||/^(C1[0-9]{2}|P28|SR2)/.test(t)?.75:.95];
  if(/^(CRJ|GLF|GL[5-7]|CL[36]|LJ|FA[0-9]|F[29]TH|E13|E14|E35L|E55P|C25|C5[0-9]{2}|C6[0-9]{2}|C7[0-9]{2}|H25)/.test(t))return["biz",.85];
  return["jet",a.cat==="A2"?.85:1];
}

/* ---------- data ---------- */
const planes=new Map();
let airports=[],selected=null,selAirport=null,trail=[],route=null,follow=false,playback=null,showAtc=true,errors={};
function merge(list){
  for(const a of list){
    const old=planes.get(a.hex);
    if(!old){planes.set(a.hex,a);continue}
    const fresh=a.t>=old.t?a:old,other=fresh===a?old:a,m={...other};
    for(const k in fresh)if(fresh[k]!==null&&fresh[k]!==undefined&&fresh[k]!=="")m[k]=fresh[k];
    planes.set(a.hex,m);
  }
}
/* estimated position between updates (dead reckoning) */
function pos(a,at){
  const dt=Math.max(0,Math.min(at-a.t,180));
  if(a.ground||!a.gs||a.trk===null||a.trk===undefined)return[a.lat,a.lon];
  const d=a.gs*dt/3600/60,r=a.trk*Math.PI/180;
  return[a.lat+d*Math.cos(r),a.lon+d*Math.sin(r)/Math.max(.05,Math.cos(a.lat*Math.PI/180))];
}
const F={cs:"",type:"",min:null,max:null,ground:true,tags:true};
for(const id of["fCs","fType","fMin","fMax","fGround","fTags"])$(id).oninput=()=>{
  F.cs=$("fCs").value.trim().toUpperCase();F.type=$("fType").value.trim().toUpperCase();
  F.min=$("fMin").value===""?null:+$("fMin").value;F.max=$("fMax").value===""?null:+$("fMax").value;
  F.ground=$("fGround").checked;F.tags=$("fTags").checked;draw()};
function passes(a){
  if(a.hex===selected)return true;
  if(milOnly&&!isMil(a))return false;
  if(F.cs&&!(a.cs||"").startsWith(F.cs))return false;
  if(F.type&&!(a.type||"").startsWith(F.type))return false;
  if(!F.ground&&a.ground)return false;
  if(F.min!==null&&!(a.alt>=F.min))return false;
  if(F.max!==null&&!(a.alt<=F.max))return false;
  return true;
}

/* ---------- drawing ---------- */
const cv=$("sky"),ctx=cv.getContext("2d");let hits=[];
const altColor=h=>`hsl(${Math.min(300,Math.max(0,(h||0)/40000*300))+20},95%,55%)`;
function project(lat,lon){
  const c=map.getCenter().lng;lon+=Math.round((c-lon)/360)*360;
  return map.latLngToContainerPoint([lat,lon]);
}
function draw(){
  const w=innerWidth,h=innerHeight,r=devicePixelRatio||1;
  if(cv.width!==Math.round(w*r)||cv.height!==Math.round(h*r)){cv.width=Math.round(w*r);cv.height=Math.round(h*r);cv.style.width=w+"px";cv.style.height=h+"px"}
  ctx.setTransform(r,0,0,r,0,0);ctx.clearRect(0,0,w,h);hits=[];
  const z=map.getZoom(),inView=p=>p.x>-30&&p.y>-30&&p.x<w+30&&p.y<h+30;
  if(showAtc)for(const ap of airports){
    if(z<4&&!(ap.size===3&&ap.atc))continue;if(z<6&&ap.size<3)continue;if(z<8&&ap.size<2&&!ap.atc)continue;if(z<9&&ap.size<2)continue;
    const p=project(ap.lat,ap.lon);if(!inView(p))continue;
    drawAirport(p,ap,z);hits.push({x:p.x,y:p.y,r:z<5?6:11,ap});
  }
  drawLines();
  const at=playback?playback.t:now(),list=playback?playback.ac:planes.values();
  const scale=z<3?.19:z<4?.23:z<5?.28:z<7?.36:.47;let shown=0,sel=null;
  for(const a of list){
    if(!passes(a))continue;
    const[la,lo]=pos(a,at),p=project(la,lo);if(!inView(p))continue;
    shown++;if(a.hex===selected){sel={a,p};continue}
    drawPlane(a,p,scale,false,z);
  }
  if(sel)drawPlane(sel.a,sel.p,scale*1.2,true,z);
  const e=Object.values(errors).filter(Boolean);
  $("status").textContent=(playback?"⏪ PLAYBACK":"● LIVE")+` · ${shown.toLocaleString()} aircraft in view`+(e.length?" · ⚠ "+e[0].slice(0,90):"");
}
function drawPlane(a,p,scale,isSel,z){
  const[k,m]=kind(a),s=Math.max(scale*m,isSel?.42:0);
  ctx.save();ctx.translate(p.x,p.y);ctx.rotate((a.trk||0)*Math.PI/180);ctx.scale(s,s);ctx.translate(-32,-32);
  ctx.shadowColor="rgba(0,0,0,.6)";ctx.shadowBlur=4;ctx.shadowOffsetY=2;
  ctx.fillStyle=isSel?"#ff2d2d":a.ground?"#c9ced8":["7500","7600","7700"].includes(a.sq)?"#ff7a00":"#ffcc00";
  ctx.fill(PATHS[k]);ctx.shadowColor="transparent";ctx.lineWidth=2.4;ctx.strokeStyle="#2a2100";ctx.stroke(PATHS[k]);ctx.restore();
  if(F.tags&&(z>=8||isSel)&&a.cs){ctx.font="bold 11px system-ui";ctx.lineWidth=3;ctx.strokeStyle="#000c";ctx.fillStyle="#fff";ctx.strokeText(a.cs,p.x+16,p.y+4);ctx.fillText(a.cs,p.x+16,p.y+4)}
  hits.push({x:p.x,y:p.y,r:Math.max(10,32*s*.8),a});
}
function drawAirport(p,ap,z){
  ctx.save();ctx.translate(p.x,p.y);const s=z<4?.5:z<6?.65:.9;ctx.scale(s,s);
  ctx.fillStyle=ap.atc?"#1565c0":"#566178";ctx.strokeStyle="#fff";ctx.lineWidth=1.5;
  ctx.beginPath();ctx.arc(0,0,11,0,7);ctx.fill();ctx.stroke();
  if(ap.atc){ /* control tower */
    ctx.fillStyle="#fff";ctx.fillRect(-5,-6,10,4);ctx.fillRect(-2,-2,4,9);ctx.fillRect(-4,6,8,1.6);ctx.fillRect(-.5,-9,1,3);
  }else{ctx.fillStyle="#fff";ctx.fillRect(-1.5,-7,3,14)}
  ctx.restore();
  if(z>=7){ctx.font="11px system-ui";ctx.lineWidth=3;ctx.strokeStyle="#000c";ctx.fillStyle="#9fd0ff";const t=ap.iata||ap.id;ctx.strokeText(t,p.x-10,p.y+22);ctx.fillText(t,p.x-10,p.y+22)}
}
function line(pts,color,dash){
  if(pts.length<2)return;ctx.beginPath();ctx.setLineDash(dash||[]);let prev=null;
  for(const[la,lo]of pts){const p=project(la,lo);
    if(prev===null||Math.abs(p.x-prev)>256*2**map.getZoom()/2)ctx.moveTo(p.x,p.y);else ctx.lineTo(p.x,p.y);prev=p.x}
  ctx.strokeStyle=color;ctx.lineWidth=2.5;ctx.stroke();ctx.setLineDash([]);
}
function drawLines(){
  const a=selected&&(playback?playback.ac.find(x=>x.hex===selected):planes.get(selected));if(!a)return;
  const at=playback?playback.t:now(),here=pos(a,at),pts=trail.filter(q=>q[0]<=at);
  for(let i=1;i<pts.length;i++)line([[pts[i-1][1],pts[i-1][2]],[pts[i][1],pts[i][2]]],altColor(pts[i][3]));
  if(pts.length){const q=pts[pts.length-1];line([[q[1],q[2]],here],altColor(a.alt))}
  if(route&&route.destination)line(greatCircle(here,[route.destination.latitude,route.destination.longitude]),"#ffffffcc",[7,7]);
}
function greatCircle(a,b){
  const R=Math.PI/180,v=([la,lo])=>[Math.cos(la*R)*Math.cos(lo*R),Math.cos(la*R)*Math.sin(lo*R),Math.sin(la*R)];
  const p=v(a),q=v(b),d=Math.acos(Math.min(1,Math.max(-1,p[0]*q[0]+p[1]*q[1]+p[2]*q[2])));
  if(d<1e-4)return[a,b];const out=[];
  for(let i=0;i<=64;i++){const f=i/64,A=Math.sin((1-f)*d)/Math.sin(d),B=Math.sin(f*d)/Math.sin(d),x=A*p[0]+B*q[0],y=A*p[1]+B*q[1],z=A*p[2]+B*q[2];
    out.push([Math.atan2(z,Math.hypot(x,y))/R,Math.atan2(y,x)/R])}
  return out;
}
const km=(a,b)=>map.distance(a,b)/1000;
map.on("move resize zoomend",draw);
map.on("zoomstart",()=>cv.style.opacity=0);map.on("zoomend",()=>cv.style.opacity=1);
map.on("click",e=>{
  if(drawing)return drawTap(e.latlng);
  $("results").classList.add("hide");openSheet();
  const p=e.containerPoint;let best=null,bd=1e9;
  for(const h of hits){const d=Math.hypot(h.x-p.x,h.y-p.y);if(d<=h.r+4){const score=d+(h.ap?8:0);if(score<bd){bd=score;best=h}}}
  if(!best)closePanel();else if(best.a)selectPlane(best.a);else selectAirport(best.ap);
});
function closePanel(){rwLayer.clearLayers();selected=null;selAirport=null;route=null;trail=[];follow=false;$("panel").classList.add("hide");history.replaceState(null,""," ");draw()}

/* ---------- aircraft panel ---------- */
let detail={},photo=null;
async function selectPlane(a){
  $("panel").classList.remove("hide");selected=a.hex;selAirport=null;trail=[];route=null;detail={};photo=null;history.replaceState(null,"","#"+a.hex);
  renderPlane();draw();const h=a.hex;
  loadPhoto(h,a.reg);
  api("/api/trail?hex="+encodeURIComponent(h)).then(j=>{if(selected===h){trail=j.path;draw()}}).catch(()=>{});
  await refreshDetail();
}
async function refreshDetail(){
  const h=selected;if(!h||playback)return;
  const a=planes.get(h)||{};
  try{const j=await api(`/api/details?hex=${encodeURIComponent(h)}&cs=${encodeURIComponent(a.cs||"")}`);
    if(selected!==h)return;detail=j;
    if(j.live){merge([j.live]);const q=j.live;trail.push([q.t,q.lat,q.lon,q.alt])}
    route=j.route;
    if(!photo&&j.aircraft?.registration)loadPhoto(h,j.aircraft.registration);
  }catch(e){detail={errors:[e.message]}}
  if(selected===h)renderPlane();draw();
}
async function loadPhoto(h,reg){
  const urls=["https://api.planespotters.net/pub/photos/hex/"+h.toUpperCase()];
  if(reg)urls.push("https://api.planespotters.net/pub/photos/reg/"+encodeURIComponent(reg));
  for(const u of urls){try{const j=await(await fetch(u)).json();const p=j.photos?.[0];
    if(p){if(selected===h){photo={src:p.thumbnail_large.src,link:p.link,by:p.photographer};renderPlane()}return}}catch(e){}}
}
function renderPlane(){
  const a=(playback?playback.ac.find(x=>x.hex===selected):planes.get(selected))||{hex:selected};
  const ac=detail.aircraft||{},rt=route,reg=a.reg||ac.registration,type=a.type||ac.icao_type;
  const model=a.desc||[ac.manufacturer,ac.type].filter(Boolean).join(" ");
  const year=parseInt(a.year,10),age=year>1900?`${new Date().getFullYear()-year} years (built ${year})`:null;
  const flight=rt?.callsign_iata||null,airline=rt?.airline?.name||a.op||ac.registered_owner;
  let img=photo;if(!img&&/^https:/.test(ac.url_photo_thumbnail||""))img={src:ac.url_photo_thumbnail,link:ac.url_photo,by:"airport-data.com"};
  let r='<div class="sec">No route information for this flight.</div>';
  if(rt?.origin&&rt?.destination){
    const o=rt.origin,d=rt.destination,here=pos(a,now()),fromO=a.lat!==undefined?km([o.latitude,o.longitude],here):0,toD=a.lat!==undefined?km(here,[d.latitude,d.longitude]):0;
    const pct=fromO+toD?Math.round(fromO/(fromO+toD)*100):0,eta=a.gs>80&&!a.ground?Math.round(toD/(a.gs*1.852)*60):null;
    r=`<div class="sec"><div class="route"><div data-ap="${esc(o.icao_code)}"><b>${val(o.iata_code||o.icao_code)}</b>${val(o.municipality)}</div>✈<div data-ap="${esc(d.icao_code)}"><b>${val(d.iata_code||d.icao_code)}</b>${val(d.municipality)}</div></div>
    <div class="bar"><i style="width:${pct}%"></i></div><div class="cred" style="padding:6px 0">${Math.round(fromO).toLocaleString()} km flown · ${Math.round(toD).toLocaleString()} km to go${eta!==null?` · about ${Math.floor(eta/60)}h ${eta%60}m left`:""}<br>Route from a community database; it can be wrong for some flights.</div></div>`;
  }
  const g=(k,v)=>`<div><small>${k}</small>${v}</div>`;
  $("panel").innerHTML=`<button class="x" data-act="close">✕</button>
  <div class="head"><b>${val(flight||a.cs||a.hex?.toUpperCase())}</b> <span class="tag" style="background:#34415c">${val(type)}</span><br>${val(airline)}</div>
  ${img?`<div class="photo"><a href="${esc(img.link)}" target="_blank" rel="noopener"><img src="${esc(img.src)}" alt="Aircraft photo"></a></div><div class="cred">Photo © ${val(img.by)}</div>`:'<div class="sec">No photo found for this aircraft.</div>'}
  ${r}
  <div class="sec"><h4>Aircraft details</h4><div class="grid">${g("Registration",val(reg))}${g("Flight number",val(flight))}${g("Callsign",val(a.cs))}${g("Aircraft age",age?esc(age):"Not available")}
  ${g("Model",val(model))}${g("ICAO type",val(type))}${g("Owner / operator",val(ac.registered_owner||a.op))}${g("Country",val(ac.registered_owner_country_name||a.country))}${g("ICAO 24-bit hex",val(a.hex?.toUpperCase()))}${g("Squawk",val(a.sq))}</div></div>
  <div class="sec"><h4>Flight data</h4><div class="grid">${g("Altitude",a.ground?"On ground":val(a.alt?.toLocaleString?.()," ft"))}${g("Ground speed",a.gs!=null?`${Math.round(a.gs)} kt (${Math.round(a.gs*1.852)} km/h)`:"—")}
  ${g("Vertical speed",val(a.vr!=null?Math.round(a.vr):null," fpm"))}${g("Heading",a.trk!=null?Math.round(a.trk)+"°":"—")}${g("Latitude",val(a.lat?.toFixed(4)))}${g("Longitude",val(a.lon?.toFixed(4)))}
  ${g("Last signal",a.t?Math.max(0,Math.round((playback?playback.t:now())-a.t))+" s ago":"—")}${g("Source",a.src==="opensky"?"OpenSky":a.src?"ADS-B":"Recorded")}</div></div>
  <div class="sec"><h4>Mode S data</h4><div class="grid">${g("Wind",a.ws!=null?`${val(a.wd,"°")} / ${val(a.ws," kt")}`:"—")}${g("Outside temp",val(a.oat," °C"))}${g("IAS / TAS",`${val(a.ias)} / ${val(a.tas," kt")}`)}${g("Mach",val(a.mach))}${g("Selected altitude",val(a.nav_altitude_mcp," ft"))}${g("Military",isMil(a)?"Yes":"—")}</div></div>
  <div class="sec"><button data-act="acars">💬 ACARS</button> <button data-act="hist">📅 30-day history</button> <button data-act="lock">🔔 Lock screen</button></div>
  <div class="sec"><button data-act="follow" class="${follow?"on":""}">Follow</button> <button data-act="share">Copy link</button> <button data-act="csv">Download trail (CSV)</button>
  ${detail.errors?.length?`<div class="cred" style="padding:8px 0">⚠ ${esc(detail.errors[0])}</div>`:""}</div>`;
}
$("panel").onclick=e=>{
  const t=e.target.closest("[data-act],[data-ap],[data-hex]");if(!t)return;
  if(t.dataset.ap){const ap=airports.find(x=>x.id===t.dataset.ap);if(ap){map.setView([ap.lat,ap.lon],10);selectAirport(ap)}return}
  if(t.dataset.hex){const a=planes.get(t.dataset.hex);if(a)selectPlane(a);return}
  const act=t.dataset.act;
  if(act==="acars")showAcars(selected);
  if(act==="hist")historyForm(selected);
  if(act==="lock")trackOnLock(selected);
  if(act==="close")closePanel();
  if(act==="follow"){follow=!follow;renderPlane()}
  if(act==="share"){navigator.clipboard?.writeText(location.href);t.textContent="Copied"}
  if(act==="csv"){const b=new Blob(["unix_time,lat,lon,alt_ft\n"+trail.map(r=>r.join(",")).join("\n")],{type:"text/csv"}),l=document.createElement("a");l.href=URL.createObjectURL(b);l.download=selected+"_trail.csv";l.click()}
};

/* ---------- airport panel + METAR ---------- */
function decodeMetar(m){
  const g=(k,v)=>`<div><small>${k}</small>${v}</div>`,cat=m.fltCat||m.fltcat;
  const color={VFR:"#2e7d32",MVFR:"#1565c0",IFR:"#c62828",LIFR:"#8e24aa"}[cat]||"#455";
  const wind=m.wspd==null?"—":m.wspd===0?"Calm":`${m.wdir==="VRB"?"Variable":val(m.wdir,"°")} at ${esc(m.wspd)} kt${m.wgst?`, gusting ${esc(m.wgst)} kt`:""}`;
  const sky=(m.clouds||[]).map(c=>esc(c.cover)+(c.base!=null?" "+Number(c.base).toLocaleString()+" ft":"")).join(", ")||val(m.cover);
  return `${cat?`<span class="tag" style="background:${color}">${esc(cat)}</span>`:""}<pre>${val(m.rawOb)}</pre><div class="grid">
  ${g("Wind",wind)}${g("Visibility",val(m.visib," SM"))}${g("Temperature",val(m.temp,"°C"))}${g("Dew point",val(m.dewp,"°C"))}
  ${g("QNH",m.altim!=null?`${Math.round(m.altim)} hPa (${(m.altim*.02953).toFixed(2)} inHg)`:"—")}${g("Clouds",sky)}${g("Weather",val(m.wxString))}${g("Report time",m.obsTime?new Date(m.obsTime*1000).toLocaleString():"—")}</div>`;
}
async function selectAirport(ap){
  selected=null;route=null;trail=[];follow=false;selAirport=ap.id;
  const p=$("panel");p.classList.remove("hide");
  const freq=ap.freq.map(f=>`<div><small>${esc(f[0])} · ${esc(f[1])}</small>${esc(f[2])} MHz</div>`).join("")||"<div>No listed frequency</div>";
  p.innerHTML=`<button class="x" data-act="close">✕</button><div class="head"><b>${val(ap.iata||ap.id)} / ${esc(ap.id)}</b><br>${esc(ap.name)}<br><small>${val(ap.city)}, ${val(ap.cc)} · elev ${val(ap.elev," ft")}</small></div>
  <div class="sec"><h4>METAR (live weather)</h4><div id="wx">Loading…</div></div>
  <div class="sec"><h4>ATC frequencies</h4><div class="grid">${freq}</div><p><a href="https://www.liveatc.net/search/?icao=${encodeURIComponent(ap.id)}" target="_blank" rel="noopener">Find ATC audio on LiveATC ↗</a></p></div>
  <div id="extra"></div><div class="sec"><h4>Traffic within 80 km</h4><div id="near"></div></div>`;
  renderNear(ap);draw();airportExtras(ap);
  let h;try{const j=await api("/api/weather?id="+encodeURIComponent(ap.id));
    h=j.metar[0]?decodeMetar(j.metar[0]):esc(j.metarError||"No METAR for this airport.");
    if(j.taf[0])h+=`<h4 style="margin-top:12px">TAF (forecast)</h4><pre>${esc(j.taf[0].rawTAF)}</pre>`;
  }catch(e){h=esc(e.message)}
  if(selAirport===ap.id&&$("wx"))$("wx").innerHTML=h;
}
function renderNear(ap){
  if(!$("near"))return;
  const list=[];for(const a of planes.values()){if(now()-a.t>300)continue;const d=km([ap.lat,ap.lon],[a.lat,a.lon]);if(d<80)list.push([d,a])}
  list.sort((x,y)=>x[0]-y[0]);
  $("near").innerHTML=list.slice(0,30).map(([d,a])=>{const s=a.ground?"On ground":a.alt<12000&&a.vr<-300?"↘ Descending":a.alt<12000&&a.vr>300?"↗ Climbing":"✈ Passing";
    return `<div class="row" data-hex="${esc(a.hex)}"><b>${val(a.cs||a.hex)}</b> ${val(a.type)} · ${s} · ${Math.round(d)} km</div>`}).join("")||"No aircraft visible (zoom in on the airport).";
}

/* ---------- search ---------- */
let st;
$("q").oninput=()=>{clearTimeout(st);st=setTimeout(()=>search(false),250)};
$("q").onkeydown=e=>{if(e.key==="Enter")search(true)};
async function search(remote){
  const q=$("q").value.trim().toUpperCase(),box=$("results");if(q.length<2){box.classList.add("hide");return}
  const ps=[...planes.values()].filter(a=>[a.cs,a.reg,a.hex?.toUpperCase()].some(v=>v&&v.toUpperCase().includes(q))).slice(0,12);
  const as=airports.filter(a=>a.id===q||a.iata===q||(q.length>2&&(a.name+" "+a.city).toUpperCase().includes(q))).sort((a,b)=>(b.iata===q)-(a.iata===q)||b.size-a.size).slice(0,8);
  let note="";
  if(remote&&!ps.length){
    box.innerHTML='<div class="row">Searching worldwide…</div>';box.classList.remove("hide");
    let term=q.replace(/\s/g,"");
    const m=term.match(/^(PR|5J|Z2|2P|DG|SQ|CX|EK|QR|JL|NH|KE|OZ|TG|VN|MH|GA|BR|CI|UA|AA|DL|BA|LH|AF|KL|QF|TK|EY|AK)(\d{1,4}[A-Z]?)$/);
    if(m)term={PR:"PAL","5J":"CEB",Z2:"APG","2P":"GAP",DG:"SRQ",SQ:"SIA",CX:"CPA",EK:"UAE",QR:"QTR",JL:"JAL",NH:"ANA",KE:"KAL",OZ:"AAR",TG:"THA",VN:"HVN",MH:"MAS",GA:"GIA",BR:"EVA",CI:"CAL",UA:"UAL",AA:"AAL",DL:"DAL",BA:"BAW",LH:"DLH",AF:"AFR",KL:"KLM",QF:"QFA",TK:"THY",EY:"ETD",AK:"AXM"}[m[1]]+m[2];
    try{const j=await api("/api/find?q="+encodeURIComponent(term));merge(j.ac);ps.push(...j.ac);if(!j.ac.length)note="No matching flight is airborne right now."}catch(e){note=e.message}
  }
  box.innerHTML=ps.map(a=>`<div class="row" data-hex="${esc(a.hex)}">✈ <b>${val(a.cs||a.hex)}</b> ${val(a.reg)} ${val(a.type)}</div>`).join("")+
   as.map(a=>`<div class="row" data-ap="${esc(a.id)}">🛫 <b>${esc(a.iata||a.id)}</b> ${esc(a.name)}</div>`).join("")+
   (note||!ps.length&&!as.length?`<div class="row">${esc(note||"Press Enter to search worldwide")}</div>`:"");
  box.classList.remove("hide");
}
$("results").onclick=e=>{
  const t=e.target.closest("[data-hex],[data-ap]");if(!t)return;$("results").classList.add("hide");
  if(t.dataset.hex){const a=planes.get(t.dataset.hex);if(a){map.setView([a.lat,a.lon],Math.max(map.getZoom(),8));selectPlane(a);$("panel").classList.remove("hide")}}
  else{const a=airports.find(x=>x.id===t.dataset.ap);if(a){map.setView([a.lat,a.lon],10);selectAirport(a)}}
};

/* ---------- buttons ---------- */
const toggle=(id,fn)=>$(id).onclick=()=>fn($(id).classList.toggle("on"));
toggle("bAtc",on=>{showAtc=on;draw()});
const SHEETS={bFilter:"filters",bLayers:"layers"};
function openSheet(id){for(const[b,s]of Object.entries(SHEETS)){const show=b===id&&$(s).classList.contains("hide");$(s).classList.toggle("hide",!show);$(b).classList.toggle("on",show)}if(id)$("side").classList.add("hide")}
$("bFilter").onclick=()=>openSheet("bFilter");$("bLayers").onclick=()=>openSheet("bLayers");
let rain=null;
async function loadRain(){
  const j=await(await fetch("https://api.rainviewer.com/public/weather-maps.json")).json(),f=j.radar.past.at(-1);
  if(!$("bRain").classList.contains("on"))return;
  if(rain)map.removeLayer(rain);
  rain=L.tileLayer(j.host+f.path+"/256/{z}/{x}/{y}/2/1_1.png",{opacity:.65,maxNativeZoom:7,maxZoom:18,zIndex:5,attribution:"Radar © RainViewer"}).addTo(map);
}
toggle("bRain",on=>{if(on)loadRain().catch(()=>alert("Could not load the weather radar."));else if(rain){map.removeLayer(rain);rain=null}});
let night=null;
function drawNight(){
  if(night){map.removeLayer(night);night=null}if(!$("bNight").classList.contains("on"))return;
  const R=Math.PI/180,d=new Date(),n=d.getTime()/86400000+2440587.5-2451545;
  const L0=(280.46+.9856474*n)%360,g=(357.528+.9856003*n)%360,lam=L0+1.915*Math.sin(g*R)+.02*Math.sin(2*g*R),eps=23.439-4e-7*n;
  const ra=Math.atan2(Math.cos(eps*R)*Math.sin(lam*R),Math.cos(lam*R))/R,dec=Math.asin(Math.sin(eps*R)*Math.sin(lam*R))/R;
  const gmst=(18.697374558+24.06570982441908*n)%24*15,pts=[];
  for(let lo=-540;lo<=540;lo+=2)pts.push([Math.atan(-Math.cos((gmst+lo-ra)*R)/Math.tan((Math.abs(dec)<.01?.01:dec)*R))/R,lo]);
  const pole=dec>0?-90:90;pts.push([pole,540],[pole,-540]);
  night=L.polygon(pts,{stroke:false,fillColor:"#000",fillOpacity:.42,interactive:false}).addTo(map);
}
toggle("bNight",drawNight);
$("bMe").onclick=()=>navigator.geolocation?.getCurrentPosition(p=>map.setView([p.coords.latitude,p.coords.longitude],9),()=>alert("Could not get your location."));

/* ---------- playback ---------- */
let pTimer=null,pBusy=false;
async function seek(t){
  if(!playback||pBusy)return;pBusy=true;
  const b=map.getBounds(),wide=b.getEast()-b.getWest()>=360||b.getWest()<-180||b.getEast()>180;
  try{const j=await api(`/api/history?t=${Math.round(t)}&s=${b.getSouth()}&n=${b.getNorth()}&w=${wide?-180:b.getWest()}&e=${wide?180:b.getEast()}`);
    if(playback){playback.ac=j.ac;playback.t=t;$("pBar").value=t;$("pTime").textContent=new Date(t*1000).toLocaleString();draw();if(selected)renderPlane()}
  }catch(e){errors.play=e.message}finally{pBusy=false}
}
function stopPlay(){clearInterval(pTimer);pTimer=null;$("pGo").textContent="⏵"}
function exitPlay(){stopPlay();playback=null;errors.play=null;$("play").classList.add("hide");$("bPlay").classList.remove("on");draw();tick()}
$("bPlay").onclick=async()=>{
  if(playback)return exitPlay();
  const r=await api("/api/history/range");
  if(!r.from||r.to-r.from<60)return alert("Not enough recording yet. Keep the app open for a few minutes, then try again.");
  const bar=$("pBar");bar.min=r.from;bar.max=r.to;playback={t:r.from,ac:[],end:r.to};
  $("play").classList.remove("hide");$("bPlay").classList.add("on");seek(r.from);
};
$("pBar").onchange=e=>seek(+e.target.value);
$("pLive").onclick=exitPlay;
$("pGo").onclick=()=>{if(pTimer)return stopPlay();$("pGo").textContent="⏸";if(playback.t>=playback.end)playback.t=+$("pBar").min;
  pTimer=setInterval(()=>{const t=Math.min(playback.end,playback.t+ +$("pSpeed").value);seek(t);if(t>=playback.end)stopPlay()},1000)};

/* ---------- install as app ---------- */
if("serviceWorker" in navigator)navigator.serviceWorker.register("/sw.js").catch(()=>{});
let installEvent=null;
addEventListener("beforeinstallprompt",e=>{e.preventDefault();installEvent=e;$("bInstall").classList.remove("hide")});
$("bInstall").onclick=async()=>{if(!installEvent)return;installEvent.prompt();await installEvent.userChoice;installEvent=null;$("bInstall").classList.add("hide")};

/* ================= v2 features ================= */
const isMil=a=>a.mil===true;
const isEmg=a=>["7500","7600","7700"].includes(a.sq);
let reg=null;
if("serviceWorker" in navigator)navigator.serviceWorker.ready.then(r=>reg=r);
async function allowNotify(){if(!("Notification" in window))return false;if(Notification.permission==="default")await Notification.requestPermission();return Notification.permission==="granted"}
function notify(title,body,tag,quiet){if(reg&&window.Notification&&Notification.permission==="granted")reg.showNotification(title,{body,tag,icon:"/icon-192.png",silent:!!quiet,renotify:!quiet}).catch(()=>{})}
function toast(t){const d=$("toast");d.textContent=t;d.classList.remove("hide");clearTimeout(d._t);d._t=setTimeout(()=>d.classList.add("hide"),7000)}

/* ---- military ---- */
let milOnly=false;
async function loadMil(){try{merge((await api("/api/mil")).ac);errors.mil=null;draw()}catch(e){errors.mil="Military feed: "+e.message}}
toggle("bMil",on=>{milOnly=on;if(on){loadMil();toast("Showing military aircraft only. Zoom out to see the whole world.")}draw()});

/* ---- alerts ---- */
let rules=[];try{rules=JSON.parse(store.get("rules")||"[]")}catch(e){}
const seen=new Map();let drawing=null;
const saveRules=()=>store.set("rules",JSON.stringify(rules));
function parseRule(text){
  let s=" "+text.toUpperCase().replace(/,/g,"")+" ";const r={text:text.trim()},said=[];
  const take=(re,fn)=>{const m=s.match(re);if(m){fn(m);s=s.replace(m[0]," ")}};
  take(/\b(?:WITHIN )?(\d+)\s*KM\s*(?:OF|FROM)?\s+([A-Z]{3,4})\b/,m=>{const ap=airports.find(x=>x.iata===m[2]||x.id===m[2]);if(!ap)throw new Error("Unknown airport: "+m[2]);r.area={lat:ap.lat,lon:ap.lon,km:+m[1]};said.push(`within ${m[1]} km of ${m[2]}`)});
  take(/\b(MILITARY)\b/,()=>{r.mil=true;said.push("military")});
  take(/\b(EMERGENCY)\b/,()=>{r.emg=true;said.push("emergency")});
  take(/\bSQUAWK\s+([0-7]{4})\b/,m=>{r.sq=m[1];said.push("squawk "+m[1])});
  take(/\b(?:ABOVE|OVER|HIGHER THAN)\s+(\d+)\s*(?:FT|FEET)?\b/,m=>{r.min=+m[1];said.push("above "+m[1]+" ft")});
  take(/\b(?:BELOW|UNDER|LOWER THAN)\s+(\d+)\s*(?:FT|FEET)?\b/,m=>{r.max=+m[1];said.push("below "+m[1]+" ft")});
  take(/\bAIRLINE\s+([A-Z]{3})\b/,m=>{r.airline=m[1];said.push("airline "+m[1])});
  take(/\bTYPE\s+([A-Z0-9]{2,4})\b/,m=>{r.type=m[1];said.push("type "+m[1])});
  take(/\bREG(?:ISTRATION)?\s+([A-Z0-9-]{3,10})\b/,m=>{r.regn=m[1];said.push("registration "+m[1])});
  take(/\b(?:FLIGHT|CALLSIGN)\s+([A-Z]{2,3}\d{1,4}[A-Z]?)\b/,m=>{r.cs=m[1];said.push("callsign "+m[1])});
  const left=s.replace(/\b(ALERT|NOTIFY|ME|WHEN|IF|A|AN|THE|ANY|AIRCRAFT|PLANE|PLANES|FLIGHT|FLIGHTS|IS|ARE|FLYING|FLIES|AND|SQUAWKING)\b/g,"").trim();
  if(left)throw new Error("I did not understand: "+left);
  r.said=said.join(", ");return r;
}
function matches(r,a){
  if(a.ground)return false;
  if(r.mil&&!isMil(a))return false;if(r.emg&&!isEmg(a))return false;if(r.sq&&a.sq!==r.sq)return false;
  if(r.min!=null&&!(a.alt>=r.min))return false;if(r.max!=null&&!(a.alt<=r.max))return false;
  if(r.airline&&!(a.cs||"").startsWith(r.airline))return false;if(r.type&&a.type!==r.type)return false;
  if(r.regn&&(a.reg||"").toUpperCase()!==r.regn)return false;if(r.cs&&a.cs!==r.cs)return false;
  if(r.area&&km([r.area.lat,r.area.lon],[a.lat,a.lon])>r.area.km)return false;
  return true;
}
let alertLog=[],areaTurn=0,alertTurn=0;
function checkAlerts(){
  if(playback)return;
  rules.forEach((r,i)=>{const hit=[];for(const a of planes.values())if(now()-a.t<180&&matches(r,a)){const k=i+r.text+a.hex;if(!seen.has(k)||now()-seen.get(k)>1800)hit.push(a);seen.set(k,now())}
    if(!hit.length)return;const msg=hit.slice(0,4).map(a=>`${a.cs||a.hex} ${a.type||""} ${a.alt??"?"} ft`).join(" · ")+(hit.length>4?` +${hit.length-4}`:"");
    alertLog.unshift({t:new Date().toLocaleTimeString(),rule:r.said,msg,hex:hit[0].hex});alertLog=alertLog.slice(0,30);toast("🔔 "+r.said+": "+msg);notify("🔔 "+r.said,msg,"rule"+i)});
}
/* fetch the data alerts need even when it is off screen */
async function feedAlerts(){
  if(playback||!rules.length)return;
  if(rules.some(r=>r.mil)&&alertTurn++%2===0)await loadMil();
  const areas=rules.filter(r=>r.area);if(areas.length){const q=areas[areaTurn++%areas.length].area;
    try{merge((await api(`/api/area?lat=${q.lat}&lon=${q.lon}&dist=${Math.min(250,Math.max(5,Math.ceil(q.km/1.852)))}`)).ac)}catch(e){}}
}
function renderAlerts(note){
  side(`<h4>Alerts</h4><input id="rText" style="width:100%" placeholder="e.g. military within 200 km of MNL"><p><button data-v="add">+ Add</button> <button data-v="draw">✏️ Draw an area</button></p>
  <div class="cred" style="padding:0">${esc(note||"Examples: emergency · airline PAL above 30000 · type A388 within 150 km of DXB · squawk 7700. Alerts work only while the app is open. Alerts without an area check only the aircraft already loaded.")}</div>
  ${rules.map((r,i)=>`<div class="row">${esc(r.said)} <button data-v="del" data-i="${i}">Delete</button></div>`).join("")}
  <h4 style="margin-top:12px">Triggered</h4>${alertLog.map(l=>`<div class="row" data-v="go" data-h="${esc(l.hex)}">${esc(l.t)} · <b>${esc(l.rule)}</b><br>${esc(l.msg)}</div>`).join("")||"Nothing yet."}`);
}
function side(html){$("side").innerHTML='<button class="x" data-v="close">✕</button>'+html;$("side").classList.remove("hide")}
$("bAlerts").onclick=()=>{openSheet();allowNotify();renderAlerts()};
$("side").onclick=e=>{const t=e.target.closest("[data-v]");if(!t)return;const v=t.dataset.v;
  if(v==="close")$("side").classList.add("hide");
  if(v==="add"){try{const r=parseRule($("rText").value);if(!r.said)throw new Error("Enter a condition.");rules.push(r);saveRules();renderAlerts("Added: "+r.said);drawAreas()}catch(x){renderAlerts(x.message)}}
  if(v==="del"){rules.splice(+t.dataset.i,1);saveRules();seen.clear();renderAlerts();drawAreas()}
  if(v==="draw"){drawing={text:$("rText").value};$("side").classList.add("hide");toast("Tap the CENTER of the area on the map.")}
  if(v==="go"){const a=planes.get(t.dataset.h);if(a){$("side").classList.add("hide");map.setView([a.lat,a.lon],8);selectPlane(a)}}
  if(v==="flight")showTrack(+t.dataset.t,t.dataset.cs);
};
function drawTap(ll){
  if(!drawing.c){drawing.c=ll;toast("Now tap the EDGE of the area.");return}
  const area={lat:drawing.c.lat,lon:L.latLng(drawing.c).wrap().lng,km:Math.max(1,Math.round(map.distance(drawing.c,ll)/1000))};
  let r={said:""};try{if(drawing.text.trim())r=parseRule(drawing.text)}catch(x){drawing=null;return renderAlerts(x.message)}
  r.area=area;r.text=(r.text||"")+JSON.stringify(area);r.said=[r.said,`inside the drawn area (${area.km} km radius)`].filter(Boolean).join(", ");
  rules.push(r);saveRules();drawing=null;drawAreas();renderAlerts("Added: "+r.said);
}
const areaLayer=L.layerGroup().addTo(map);
function drawAreas(){areaLayer.clearLayers();for(const r of rules)if(r.area)L.circle([r.area.lat,r.area.lon],{radius:r.area.km*1000,color:"#ff5252",weight:1.5,fillOpacity:.06,interactive:false}).addTo(areaLayer)}
drawAreas();

/* ---- airport weather on the map ---- */
const wxLayer=L.layerGroup().addTo(map),sigLayer=L.layerGroup().addTo(map);
const on=id=>$(id).classList.contains("on");
const box=()=>{const b=map.getBounds(),c=(v,m)=>Math.max(-m,Math.min(m,v)).toFixed(2);return [c(b.getSouth(),90),c(b.getWest(),180),c(b.getNorth(),90),c(b.getEast(),180)].join(",")};
async function loadMetarMap(){
  wxLayer.clearLayers();if(!on("bMetar"))return;if(map.getZoom()<5)return toast("Zoom in to see airport weather.");
  try{const j=await api("/api/metarmap?bbox="+box());wxLayer.clearLayers();if(!on("bMetar"))return;
    for(const m of j.metar){if(m.lat==null)continue;const c={VFR:"#43a047",MVFR:"#1e88e5",IFR:"#e53935",LIFR:"#ab47bc"}[m.fltCat]||"#999";
      L.circleMarker([m.lat,m.lon],{radius:6,color:"#fff",weight:1,fillColor:c,fillOpacity:.95,bubblingMouseEvents:false}).bindPopup(`<b>${esc(m.icaoId)}</b> ${esc(m.fltCat||"")}<br>${esc(m.rawOb)}`).addTo(wxLayer)}
  }catch(e){toast("METAR map: "+e.message)}
}
toggle("bMetar",()=>loadMetarMap());

/* ---- SIGMET at turbulence reports ---- */
async function loadSig(){
  sigLayer.clearLayers();if(!on("bSig"))return;
  try{const j=await api("/api/hazards?bbox="+box());sigLayer.clearLayers();if(!on("bSig"))return;
    for(const f of j.features){const p=f.properties||{},point=f.geometry?.type==="Point";
      const text=p.rawSigmet||p.rawAirSigmet||p.rawOb||[p.hazard,p.qualifier].filter(Boolean).join(" ");
      const turb=/TURB|\bTB\b|\/TB/.test(String(text)+" "+(p.hazard||"")+" "+(p.tbInt1||""));
      if(point&&!turb)continue;
      L.geoJSON(f,{bubblingMouseEvents:false,style:{color:turb?"#ff9100":"#e040fb",weight:1.5,fillOpacity:.1},pointToLayer:(x,ll)=>L.circleMarker(ll,{radius:6,color:"#000",weight:1,fillColor:"#ff9100",fillOpacity:1,bubblingMouseEvents:false})})
       .bindPopup(`<b>${point?"Pilot report: turbulence":"SIGMET "+esc(p.hazard||"")}</b><br>${esc(text)}`).addTo(sigLayer)}
    if(j.errors.length)toast(j.errors[0]);
  }catch(e){toast("Hazards: "+e.message)}
}
toggle("bSig",()=>loadSig());
let moveT;map.on("moveend",()=>{clearTimeout(moveT);moveT=setTimeout(()=>{if(on("bMetar"))loadMetarMap();if(on("bSig"))loadSig()},900)});

/* ---- clouds (satellite infrared, NASA GIBS) ---- */
const clouds=L.layerGroup();
for(const n of["Himawari_AHI","GOES-East_ABI","GOES-West_ABI"])L.tileLayer(`https://gibs.earthdata.nasa.gov/wmts/epsg3857/best/${n}_Band13_Clean_Infrared/default/default/GoogleMapsCompatible_Level6/{z}/{y}/{x}.png`,{opacity:.45,maxNativeZoom:6,maxZoom:18,zIndex:4,attribution:"Clouds: NASA GIBS"}).addTo(clouds);
toggle("bClouds",v=>v?clouds.addTo(map):map.removeLayer(clouds));

/* ---- aircraft extras: ACARS, 30-day history, lock-screen notification ---- */
let tracked=null;
async function showAcars(hex){
  side('<h4>ACARS messages</h4>Loading…');
  try{const r=await fetch("https://api.airframes.io/v1/messages?limit=100&icao="+hex.toUpperCase());if(!r.ok)throw new Error("HTTP "+r.status);
    const j=await r.json(),list=(Array.isArray(j)?j:j.messages||j.data||[]);
    side(`<h4>ACARS · ${esc(hex.toUpperCase())}</h4><input id="aFind" placeholder="Search flight or text" style="width:100%"><p><input id="aDay" type="date" style="width:100%"></p><div id="aList"></div><div class="cred" style="padding:6px 0">Source: <a href="https://app.airframes.io" target="_blank" rel="noopener">Airframes.io</a>. Only the most recent messages can be searched.</div>`);
    const show=()=>{const q=$("aFind").value.toUpperCase(),d=$("aDay").value;
      $("aList").innerHTML=list.filter(m=>(!q||JSON.stringify(m).toUpperCase().includes(q))&&(!d||String(m.timestamp||m.createdAt||"").startsWith(d))).map(m=>`<div class="row"><small>${esc(m.timestamp||m.createdAt)} · ${esc(m.flight?.flight||m.flightNumber||"")} · label ${esc(m.label)}</small><pre>${esc(m.text||m.data||"(no text)")}</pre></div>`).join("")||"No matching ACARS messages."};
    $("aFind").oninput=$("aDay").oninput=show;show();
  }catch(e){side(`<h4>ACARS</h4>Could not load (${esc(e.message)}). <p><a href="https://app.airframes.io" target="_blank" rel="noopener">Open Airframes.io ↗</a></p>`)}
}
function historyForm(hex){
  const day=n=>new Date(Date.now()-n*864e5).toISOString().slice(0,10);
  side(`<h4>History · ${esc(hex.toUpperCase())}</h4><p>Pick a day (UTC), up to 30 days back:</p><input id="hDay" type="date" min="${day(30)}" max="${day(1)}" value="${day(1)}" style="width:100%"><div id="hList" style="margin-top:8px"></div>`);
  const load=async()=>{$("hList").textContent="Loading…";try{const j=await api(`/api/flights?hex=${hex}&day=${$("hDay").value}`);
    $("hList").innerHTML=j.flights.map(f=>`<div class="row" data-v="flight" data-t="${+f.firstSeen}" data-cs="${esc(f.callsign)}"><b>${val(f.callsign)}</b> ${val(f.estDepartureAirport)} → ${val(f.estArrivalAirport)}<br><small>${new Date(f.firstSeen*1000).toLocaleString()} (tap to replay)</small></div>`).join("")||"No flights on that day."}catch(e){$("hList").textContent=e.message}};
  $("hDay").onchange=load;load();
}
const past=L.layerGroup().addTo(map);let pastTimer=null;
function clearPast(){clearInterval(pastTimer);past.clearLayers();$("bStop").classList.add("hide")}
async function showTrack(t,cs){
  try{const j=await api(`/api/track?hex=${selected}&time=${t}`),p=j.path.filter(x=>x[1]!=null);if(p.length<2)throw new Error("No track for this flight.");
    clearPast();$("side").classList.add("hide");closePanel();const ll=p.map(x=>[x[1],x[2]]);
    L.polyline(ll,{color:"#00e5ff",weight:3}).addTo(past);const m=L.circleMarker(ll[0],{radius:8,color:"#000",fillColor:"#ff2d2d",fillOpacity:1}).addTo(past);
    map.fitBounds(ll,{padding:[40,40]});$("bStop").classList.remove("hide");let i=0;
    pastTimer=setInterval(()=>{const q=p[i];m.setLatLng([q[1],q[2]]).bindTooltip(`${esc(cs)} · ${new Date(q[0]*1000).toLocaleTimeString()} · ${Math.round((q[3]||0)*3.28084)} ft`,{permanent:true}).openTooltip();i=(i+1)%p.length},400);
  }catch(e){toast(e.message)}
}
$("bStop").onclick=clearPast;
async function trackOnLock(hex){
  if(tracked===hex){tracked=null;return toast("Lock-screen tracking stopped.")}
  if(!await allowNotify())return toast("Please allow notifications first.");
  tracked=hex;lockUpdate();toast("Flight notification is on. Updates may stop if Android puts Chrome to sleep.");
}
async function lockUpdate(){
  if(!tracked)return;
  try{const j=await api("/api/details?hex="+tracked);if(j.live)merge([j.live])}catch(e){}
  const a=planes.get(tracked);if(a)notify("✈ "+(a.cs||a.hex),`${a.ground?"On ground":(a.alt??"?")+" ft"} · ${Math.round(a.gs||0)} kt · update ${new Date(a.t*1000).toLocaleTimeString()}`,"track",true);
}

/* ---- airport: runways, boards, links ---- */
const rwLayer=L.layerGroup().addTo(map);
async function airportExtras(ap){
  const el=$("extra");if(!el)return;const us=ap.cc==="US",id=encodeURIComponent(ap.id),iata=encodeURIComponent(ap.iata||ap.id);
  el.innerHTML=`<div class="sec"><h4>Runways</h4><div id="rw">Loading…</div></div><div class="sec"><h4>Arrivals / departures</h4><button id="bLive">Live (nearby)</button> <button id="bPast">Yesterday</button><div id="board"></div></div>
  ${us?'<div class="sec"><h4>FAA delays</h4><div id="faa">Loading…</div></div>':""}
  <div class="sec"><h4>More info (official sites)</h4><a href="https://notams.aim.faa.gov/notamSearch/" target="_blank" rel="noopener">NOTAM search (FAA) ↗</a>${us?'<br><a href="https://www.faa.gov/air_traffic/flight_info/aeronav/digital_products/dtpp/search/" target="_blank" rel="noopener">Approach charts (FAA) ↗</a><br><a href="https://www.tsa.gov/mobile" target="_blank" rel="noopener">TSA wait times (MyTSA) ↗</a>':""}</div>`;
  $("bLive").onclick=()=>liveBoard(ap);$("bPast").onclick=()=>pastBoard(ap);
  const still=()=>selAirport===ap.id;
  api("/api/runways?id="+encodeURIComponent(ap.k||ap.id)).then(j=>{if(!still())return;rwLayer.clearLayers();
    $("rw").innerHTML=j.runways.map(r=>`<div>${val(r.a)}/${val(r.b)} · ${val(r.len," ft")} × ${val(r.wid," ft")} · ${val(r.surf)}</div>`).join("")||"No data.";
    for(const r of j.runways)if(r.line)L.polyline(r.line,{color:"#00e5ff",weight:4,interactive:false}).addTo(rwLayer)}).catch(e=>{if(still())$("rw").textContent=e.message});
  if(us)api("/api/faa?id="+iata).then(j=>{if(still())$("faa").innerHTML=j.delays.map(d=>`<pre>${esc(d)}</pre>`).join("")||"No delays reported."}).catch(e=>{if(still())$("faa").textContent=e.message});
}
async function liveBoard(ap){
  const b=$("board");b.textContent="Loading routes…";
  try{const j=await api(`/api/area?lat=${ap.lat}&lon=${ap.lon}&dist=100`);merge(j.ac);
    const list=j.ac.filter(a=>a.cs).sort((x,y)=>km([ap.lat,ap.lon],[x.lat,x.lon])-km([ap.lat,ap.lon],[y.lat,y.lon])).slice(0,25),arr=[],dep=[];
    for(const a of list){if(selAirport!==ap.id)return;const d=await api(`/api/route?cs=${encodeURIComponent(a.cs)}`).catch(()=>({}));const r=d.route;if(!r)continue;
      if(r.destination?.icao_code===ap.id)arr.push(`<div class="row" data-hex="${esc(a.hex)}"><b>${val(r.callsign_iata||a.cs)}</b> from ${val(r.origin?.iata_code)} · ${val(a.alt," ft")}</div>`);
      if(r.origin?.icao_code===ap.id)dep.push(`<div class="row" data-hex="${esc(a.hex)}"><b>${val(r.callsign_iata||a.cs)}</b> to ${val(r.destination?.iata_code)} · ${val(a.alt," ft")}</div>`);
      b.innerHTML=`<p><b>Arrivals</b></p>${arr.join("")||"—"}<p><b>Departures</b></p>${dep.join("")||"—"}`}
    b.insertAdjacentHTML("beforeend",'<div class="cred" style="padding:6px 0">Flights airborne now within about 185 km. This is not an official schedule board.</div>');
  }catch(e){b.textContent=e.message}
}
async function pastBoard(ap){
  const b=$("board");b.textContent="Loading…";
  try{const j=await api("/api/board?id="+encodeURIComponent(ap.id));const row=(f,k)=>`<div><b>${val(f.callsign)}</b> ${k==="a"?"from "+val(f.estDepartureAirport):"→ "+val(f.estArrivalAirport)} · ${new Date((k==="a"?f.lastSeen:f.firstSeen)*1000).toLocaleTimeString()}</div>`;
    b.innerHTML=`<p><b>Arrivals yesterday</b></p>${j.arrival.slice(-60).map(f=>row(f,"a")).join("")||"—"}<p><b>Departures yesterday</b></p>${j.departure.slice(-60).map(f=>row(f,"d")).join("")||"—"}${j.errors.length?`<div class="cred">${esc(j.errors[0])}</div>`:""}`}catch(e){b.textContent=e.message}
}

/* ---- 3D mode (CesiumJS, loaded only when opened) ---- */
let viewer=null,t3=null;
function loadCesium(){return window.Cesium?Promise.resolve():new Promise((ok,no)=>{const base="https://cdn.jsdelivr.net/npm/cesium@1.120.0/Build/Cesium/";window.CESIUM_BASE_URL=base;
  const c=document.createElement("link");c.rel="stylesheet";c.href=base+"Widgets/widgets.css";document.head.append(c);
  const s=document.createElement("script");s.src=base+"Cesium.js";s.onload=ok;s.onerror=()=>{s.remove();no(new Error("Could not load the 3D library"))};document.head.append(s)})}
const iconCache={};
function icon3d(k,color){const key=k+color;if(!iconCache[key]){const c=document.createElement("canvas");c.width=c.height=64;const x=c.getContext("2d");x.fillStyle=color;x.fill(PATHS[k]);x.lineWidth=2;x.stroke(PATHS[k]);iconCache[key]=c}return iconCache[key]}
function paint3d(){
  if(!viewer)return;const C=Cesium,c=map.getCenter().wrap(),list=[...planes.values()].map(a=>[km([c.lat,c.lng],[a.lat,a.lon]),a]).sort((x,y)=>x[0]-y[0]).slice(0,900);
  viewer.entities.suspendEvents();viewer.entities.removeAll();
  for(const[,a]of list){if(!passes(a))continue;const[la,lo]=pos(a,now()),h=(a.alt||0)*.3048,p=C.Cartesian3.fromDegrees(lo,la,h);
    viewer.entities.add({id:a.hex,position:p,billboard:{image:icon3d(kind(a)[0],a.hex===selected?"#ff2d2d":"#ffcc00"),scale:.4,rotation:-(a.trk||0)*Math.PI/180,alignedAxis:C.Cartesian3.normalize(C.Cartesian3.cross(C.Cartesian3.cross(p,C.Cartesian3.UNIT_Z,new C.Cartesian3()),p,new C.Cartesian3()),new C.Cartesian3())},
      polyline:{positions:[C.Cartesian3.fromDegrees(lo,la,0),p],width:1,material:C.Color.WHITE.withAlpha(.35)}})}
  viewer.entities.resumeEvents();
}
function close3d(){clearInterval(t3);if(viewer)viewer.destroy();viewer=null;$("v3d").classList.add("hide");$("b3dx").classList.add("hide")}
$("b3d").onclick=async()=>{
  try{toast("Opening 3D…");await loadCesium();const C=Cesium;$("v3d").classList.remove("hide");$("b3dx").classList.remove("hide");
    viewer=new C.Viewer("v3d",{baseLayer:new C.ImageryLayer(new C.UrlTemplateImageryProvider({url:ESRI+"World_Imagery/MapServer/tile/{z}/{y}/{x}",maximumLevel:18,credit:"Imagery © Esri, Maxar, Earthstar Geographics"})),baseLayerPicker:false,geocoder:false,timeline:false,animation:false,homeButton:false,sceneModePicker:false,navigationHelpButton:false,fullscreenButton:false,infoBox:false,selectionIndicator:false});
    const c=map.getCenter().wrap();viewer.camera.setView({destination:C.Cartesian3.fromDegrees(c.lng,c.lat-3,250000),orientation:{heading:0,pitch:C.Math.toRadians(-40),roll:0}});
    viewer.screenSpaceEventHandler.setInputAction(e=>{const p=viewer.scene.pick(e.position),a=p?.id&&planes.get(p.id.id);if(a){close3d();map.setView([a.lat,a.lon],9);selectPlane(a)}},C.ScreenSpaceEventType.LEFT_CLICK);
    paint3d();t3=setInterval(paint3d,3000);
  }catch(e){close3d();toast("3D: "+e.message)}
};
$("b3dx").onclick=close3d;
setInterval(checkAlerts,10000);setInterval(feedAlerts,20000);setInterval(lockUpdate,20000);
setInterval(()=>{if(milOnly)loadMil();if(on("bMetar"))loadMetarMap();if(on("bSig"))loadSig()},240000);

/* ================= AR mode ================= */
let AR=null;
function arOrient(e){
  if(!AR||e.alpha==null)return;if(e.type==="deviceorientation"&&AR.absolute&&e.webkitCompassHeading==null)return;
  if(e.type==="deviceorientationabsolute"||e.absolute)AR.absolute=true;
  AR.o=[e.webkitCompassHeading!=null?360-e.webkitCompassHeading:e.alpha,e.beta,e.gamma];
}
/* world vector (east, north, up) -> screen coordinates */
function arProject(v,o,w,h,offset,angle){
  const R=Math.PI/180,a=(o[0]-offset)*R,b=o[1]*R,g=o[2]*R,ca=Math.cos(a),sa=Math.sin(a),cb=Math.cos(b),sb=Math.sin(b),cg=Math.cos(g),sg=Math.sin(g);
  const dx=(ca*cg-sa*sb*sg)*v[0]+(sa*cg+ca*sb*sg)*v[1]-cb*sg*v[2],dy=-sa*cb*v[0]+ca*cb*v[1]+sb*v[2],dz=(ca*sg+sa*sb*cg)*v[0]+(sa*sg-ca*sb*cg)*v[1]+cb*cg*v[2];
  if(dz>-1e-6)return null;
  const[x,y]=angle===90?[-dy,dx]:angle===270?[dy,-dx]:[dx,dy],f=Math.max(w,h)/2/Math.tan(33*R);
  return[w/2+x/-dz*f,h/2-y/-dz*f];
}
function arDraw(){
  if(!AR)return;const c=$("arCanvas"),x=c.getContext("2d"),w=innerWidth,h=innerHeight,r=devicePixelRatio||1;
  if(c.width!==Math.round(w*r)||c.height!==Math.round(h*r)){c.width=Math.round(w*r);c.height=Math.round(h*r)}
  x.setTransform(r,0,0,r,0,0);x.clearRect(0,0,w,h);AR.hits=[];let near=0,seenN=0;
  if(AR.me)for(const a of planes.values()){
    if(a.ground||a.alt==null||now()-a.t>120)continue;const[la,lo]=pos(a,now()),R=Math.PI/180;
    const e=((lo-AR.me[1]+540)%360-180)*R*6371000*Math.cos(AR.me[0]*R),n=(la-AR.me[0])*R*6371000,d=Math.hypot(e,n);if(d>100000)continue;near++;
    if(!AR.o)continue;const p=arProject([e,n,a.alt*.3048-AR.me[2]-d*d/12742000],AR.o,w,h,AR.offset,screen.orientation?.angle||0);
    if(!p||p[0]<0||p[0]>w||p[1]<0||p[1]>h)continue;seenN++;
    x.strokeStyle="#ffcc00";x.lineWidth=2;x.beginPath();x.arc(p[0],p[1],16,0,7);x.stroke();
    const t1=a.cs||a.hex.toUpperCase(),t2=`${a.type||""} ${a.alt.toLocaleString()} ft · ${Math.round(d/1000)} km`;
    x.font="12px system-ui";const bw=Math.max(x.measureText(t2).width,x.measureText(t1).width+14)+16;
    x.fillStyle="rgba(10,16,30,.8)";x.beginPath();x.roundRect(p[0]-bw/2,p[1]+22,bw,38,8);x.fill();
    x.textAlign="center";x.fillStyle="#ffcc00";x.font="bold 13px system-ui";x.fillText(t1,p[0],p[1]+38);x.fillStyle="#fff";x.font="12px system-ui";x.fillText(t2,p[0],p[1]+53);
    AR.hits.push({x:p[0],y:p[1]+25,a})}
  $("arInfo").textContent=!AR.me?"Waiting for your location…":!AR.o?"Waiting for the compass sensor… (use a phone)":`${near} aircraft within 100 km · ${seenN} in view${AR.absolute?"":" · compass not absolute, swipe to align"}`;
  AR.frame=requestAnimationFrame(arDraw);
}
async function arFetch(){if(!AR?.me)return;try{merge((await api(`/api/area?lat=${AR.me[0]}&lon=${AR.me[1]}&dist=60`)).ac)}catch(e){toast(e.message)}}
function closeAR(){
  if(!AR)return;cancelAnimationFrame(AR.frame);clearInterval(AR.timer);AR.stream?.getTracks().forEach(t=>t.stop());
  if(AR.watch!=null)navigator.geolocation.clearWatch(AR.watch);
  removeEventListener("deviceorientationabsolute",arOrient);removeEventListener("deviceorientation",arOrient);AR=null;$("ar").classList.add("hide");
}
$("bAr").onclick=async()=>{
  if(!navigator.mediaDevices?.getUserMedia)return toast("AR needs a camera and a secure (https) connection.");
  try{if(typeof DeviceOrientationEvent!=="undefined"&&DeviceOrientationEvent.requestPermission)await DeviceOrientationEvent.requestPermission()}catch(e){}
  AR={offset:0,hits:[]};const mine=AR;
  try{const s=await navigator.mediaDevices.getUserMedia({video:{facingMode:"environment"},audio:false});
    if(AR!==mine)return s.getTracks().forEach(t=>t.stop());AR.stream=s;$("arVideo").srcObject=s}
  catch(e){AR=null;return toast("Camera not available: "+e.message)}
  $("ar").classList.remove("hide");addEventListener("deviceorientationabsolute",arOrient);addEventListener("deviceorientation",arOrient);
  AR.watch=navigator.geolocation.watchPosition(p=>{if(!AR)return;const first=!AR.me;AR.me=[p.coords.latitude,p.coords.longitude,p.coords.altitude||0];if(first)arFetch()},e=>toast("Location: "+e.message),{enableHighAccuracy:true});
  AR.timer=setInterval(arFetch,8000);arDraw();
};
$("arClose").onclick=closeAR;
let arDrag=null,arMoved=false;
$("arCanvas").onpointerdown=e=>{arDrag=e.clientX;arMoved=false};
$("arCanvas").onpointermove=e=>{if(AR&&arDrag!=null&&Math.abs(e.clientX-arDrag)>4){AR.offset+=(e.clientX-arDrag)*.12;arDrag=e.clientX;arMoved=true}};
$("arCanvas").onpointerup=e=>{arDrag=null;if(!AR||arMoved)return;const h=AR.hits.find(q=>Math.hypot(q.x-e.clientX,q.y-e.clientY)<48);
  if(h){closeAR();map.setView([h.a.lat,h.a.lon],9);selectPlane(h.a)}};

/* ---------- live loop ---------- */
const HUBS=[[14.5,121],[1.35,104],[22.3,114],[35.6,139.8],[25.2,55.3],[51.5,-.4],[50,8.6],[40.7,-74],[34,-118.4],[41.9,-87.9],[-33.9,151.2],[37.5,126.5],[28.5,77.1],[-23.4,-46.5]];
let hub=0,worldOk=false;
async function loadWorld(){
  if(playback||document.hidden)return;
  try{const j=await api("/api/world");merge(j.ac);worldOk=j.ac.length>0&&!j.error;errors.world=j.error?"World feed: "+j.error:null}
  catch(e){worldOk=false;errors.world=e.message}
}
let busy=false;
async function tick(){
  if(busy||playback||document.hidden)return;busy=true;
  try{
    let c=map.getCenter().wrap(),dist;
    if(map.getZoom()>=6){const b=map.getBounds();dist=Math.min(250,Math.ceil(map.distance(b.getCenter(),b.getNorthEast())/1852))}
    else if(!worldOk){const h=HUBS[hub++%HUBS.length];c={lat:h[0],lng:h[1]};dist=250}
    else return;
    const j=await api(`/api/area?lat=${c.lat}&lon=${c.lng}&dist=${Math.max(5,dist)}`);merge(j.ac);errors.area=null;
  }catch(e){errors.area=e.message}finally{busy=false;draw()}
}
function housekeeping(){
  for(const[h,a]of planes)if(now()-a.t>600&&h!==selected&&h!==tracked)planes.delete(h);
  const em=[...planes.values()].filter(a=>["7500","7600","7700"].includes(a.sq)&&!a.ground&&now()-a.t<300).slice(0,6);
  $("alerts").classList.toggle("hide",!em.length||!!playback);
  $("alerts").innerHTML=em.map(a=>`<div class="row" data-hex="${esc(a.hex)}">⚠ Squawk ${esc(a.sq)} · ${val(a.cs||a.hex)}</div>`).join("");
  if(selAirport){const ap=airports.find(x=>x.id===selAirport);if(ap)renderNear(ap)}
}
$("alerts").onclick=$("results").onclick;
setInterval(()=>{if(!playback){if(follow&&planes.get(selected))map.panTo(pos(planes.get(selected),now()),{animate:false});draw()}},1000);
setInterval(tick,6000);setInterval(loadWorld,15000);setInterval(housekeeping,10000);
setInterval(refreshDetail,15000);setInterval(()=>{drawNight();if(rain)loadRain().catch(()=>{})},300000);
api("/api/airports").then(j=>{airports=j.sort((a,b)=>a.size-b.size);draw()}).catch(e=>{errors.ap="Airports: "+e.message});
loadWorld().then(async()=>{await tick();
  const h=location.hash.slice(1);
  if(/^[0-9a-f]{6}$/.test(h)){if(!planes.get(h)){try{merge((await api("/api/find?q="+h)).ac)}catch(e){}}
    const a=planes.get(h);if(a){map.setView([a.lat,a.lon],8);$("panel").classList.remove("hide");selectPlane(a)}}
});
</script></body></html>
'''


if __name__ == "__main__":
    main()
