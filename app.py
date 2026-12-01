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


def position_source(t):
    t = str(t or "")
    for prefix, name in (("adsb", "adsb"), ("mlat", "mlat"), ("adsc", "adsc"), ("tisb", "tisb"), ("adsr", "tisb")):
        if t.startswith(prefix):
            return name
    return "other" if t else "adsb"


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
        "mil": bool(int(a.get("dbFlags") or 0) & 1), "special": bool(int(a.get("dbFlags") or 0) & 2), "blk": bool(int(a.get("dbFlags") or 0) & 12), "pos": position_source(a.get("type")),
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


_tokens = {}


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
    token, expires = _tokens.get(c, (None, 0))
    if time.time() > expires:
        form = urllib.parse.urlencode({"grant_type": "client_credentials", "client_id": c[0], "client_secret": c[1]}).encode()
        j = fetch_json("https://auth.opensky-network.org/auth/realms/opensky-network/protocol/openid-connect/token",
                       data=form, headers={"Content-Type": "application/x-www-form-urlencoded"})
        token, expires = j["access_token"], time.time() + j.get("expires_in", 1800) - 60
        if len(_tokens) > 100:
            _tokens.clear()
        _tokens[c] = (token, expires)
    return {"Authorization": "Bearer " + token}


def world_base():
    auth = opensky_creds() is not None
    interval = 30 if auth else 150
    now = time.time()
    if now - _world["at"] >= interval and now >= _world["block"] and _world_lock.acquire(blocking=False):
        _world["at"] = now
        threading.Thread(target=pull_opensky, daemon=True).start()
    return {"ac": _world["ac"], "error": _world["error"], "interval": interval}


def pull_opensky():
    now = time.time()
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
                "sq": s[14], "t": s[3] or s[4], "src": "opensky",
                "pos": "mlat" if len(s) > 16 and s[16] == 2 else "adsb"})
        _world.update(ac=out, error=None)
        if now - _world.get("saved", 0) >= 150:
            _world["saved"] = now
            record(out)
    except Exception as e:
        retry = getattr(e, "retry", None)
        _world["block"] = now + (int(retry) if str(retry).isdigit() else 300)
        _world["error"] = str(e)
    finally:
        _world_lock.release()


# 250 NM circles over busy airspace, scanned one by one while someone is using the app
SWEEP = [(40.7, -74), (33.7, -84.4), (41.9, -87.9), (32.9, -97), (34, -118.2), (37.6, -122.4), (47.4, -122.3),
         (39.8, -104.7), (26.5, -80.5), (33.4, -112), (44.9, -93.2), (29.9, -95.3), (38.8, -90.4), (43.7, -79.6),
         (21.3, -157.9), (61.2, -150), (49.2, -123.2), (19.4, -99.1), (10, -84), (4.7, -74.1), (-12, -77), (-23.4, -46.5),
         (-34.8, -58.5), (51.5, -0.4), (48.8, 2.5), (50, 8.6), (52.3, 4.8), (40.5, -3.6), (41.8, 12.2), (47.5, 11),
         (52.2, 21), (59.6, 17.9), (55.6, 37.4), (41, 28.8), (38, 23.7), (38.7, -9.1), (64, -22), (30.1, 31.4),
         (6.5, 3.3), (-1.3, 36.9), (-26.1, 28.2), (33.6, -7.6), (25.2, 55.3), (24.9, 46.7), (35.7, 51.4), (24.9, 67),
         (28.5, 77.1), (19, 72.8), (13, 80), (23.8, 90.4), (13.7, 100.7), (1.35, 104), (-6.1, 106.7), (14.5, 121),
         (8, 125), (21.2, 105.8), (22.3, 114), (25, 121.2), (31.2, 121.4), (39.9, 116.4), (30.6, 104), (37.5, 126.5),
         (35.6, 139.8), (34.4, 135.2), (43.8, 87.5), (43.3, 77), (-33.9, 151.2), (-37.7, 144.8), (-27.4, 153),
         (-31.9, 116), (-36.9, 174.8)]
_sweep, _active = {}, [0.0]


def sweeper():
    i = 0
    while True:
        if time.time() - _active[0] > 90:
            time.sleep(3)
            continue
        lat, lon = SWEEP[i % len(SWEEP)]
        i += 1
        try:
            for a in readsb_query(["https://opendata.adsb.fi/api/v3/lat/%s/lon/%s/dist/250" % (lat, lon),
                                   "https://api.adsb.lol/v2/point/%s/%s/250" % (lat, lon)]):
                _sweep[a["hex"]] = a
            time.sleep(1.8)
        except Exception:
            time.sleep(12)
        if i % 10 == 0:
            old = time.time() - 400
            for h, a in list(_sweep.items()):
                if a["t"] < old:
                    _sweep.pop(h, None)


def world():
    _active[0] = time.time()
    base = world_base()
    merged = {a["hex"]: a for a in base["ac"]}
    for h, a in list(_sweep.items()):
        o = merged.get(h, {})
        new, old = (a, o) if a["t"] >= o.get("t", 0) else (o, a)
        merged[h] = {**old, **{k: v for k, v in new.items() if v not in (None, "")}}
    limit = time.time() - 400
    ac = [{k: v for k, v in a.items() if v not in (None, "")} for a in merged.values() if a.get("t", 0) > limit]
    return {"ac": ac, "error": base["error"], "interval": base["interval"]}


_info, _queue, _qlock = {}, [], threading.Lock()


# The community database is out of date for these airlines.
# Source: https://en.wikipedia.org/wiki/List_of_airlines_of_the_Philippines (read 2026-11-28)
AIRLINE_FIXES = {code: {"icao": code, "iata": iata, "name": name, "callsign": callsign,
                        "country": "Philippines", "country_iso": "PH"}
                 for code, iata, name, callsign in (
    ("PAL", "PR", "Philippine Airlines", "PHILIPPINE"), ("GAP", "2P", "PAL Express", "AIRPHIL"),
    ("CEB", "5J", "Cebu Pacific", "CEBU"), ("SRQ", "DG", "Cebgo", "BLUE JAY"),
    ("APG", "Z2", "Philippines AirAsia", "COOL RED"), ("RYL", "RW", "Royal Air Philippines", "DOUBLE GOLD"),
    ("RLB", "2R", "Sunlight Air", "SUNLIGHT"), ("MSJ", "M8", "SkyJet Airlines", "MAGNUM AIR"),
    ("SGD", "XO", "SEAir International", "AIR BLUE"), ("WCC", "SP", "Sky Pasada", "SKY PASADA"))}


def fix_route(route):
    airline = (route or {}).get("airline")
    if airline and airline.get("icao") in AIRLINE_FIXES:
        route = dict(route, airline=AIRLINE_FIXES[airline["icao"]])
    return route


def resolver():
    """Routes and airlines from adsbdb, slowly enough to respect its rate limit."""
    while True:
        with _qlock:
            key = _queue.pop(0) if _queue else None
        if not key:
            time.sleep(0.5)
            continue
        kind, code = key
        try:
            url = "https://api.adsbdb.com/v0/%s/%s" % ("callsign" if kind == "route" else "airline", code)
            r = (fetch_json(url, gap=0.25, timeout=12) or {}).get("response")
            if kind == "route":
                f = r.get("flightroute") if isinstance(r, dict) else None
                _info[key] = f and {"origin": f.get("origin"), "destination": f.get("destination")}
            else:
                _info[key] = r[0] if isinstance(r, list) and r else None
        except Upstream as e:
            if e.code == 404:
                _info[key] = None
            else:
                time.sleep(30 if e.code == 429 else 3)
        except Exception:
            time.sleep(3)


def lookup(kind, codes):
    found = {}
    if len(_info) > 30000:
        _info.clear()
    with _qlock:
        for c in codes[:80]:
            if kind != "route" and c in AIRLINE_FIXES:
                found[c] = AIRLINE_FIXES[c]
                continue
            if (kind, c) in _info:
                found[c] = _info[(kind, c)]
            elif (kind, c) not in _queue:
                _queue.insert(0, (kind, c))
        del _queue[500:]
    return found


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
        raise Upstream(400, "Flight history is not available on this site yet.")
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


def gdacs_time(text):
    for layout in ("%Y-%m-%dT%H:%M:%S", "%d/%m/%Y %H:%M:%S"):
        try:
            return calendar.timegm(time.strptime(str(text)[:19], layout))
        except ValueError:
            pass
    return None


def cyclone_shapes(j):
    """Positions and wind areas of one storm from a GDACS geometry file."""
    points, areas = [], []
    for f in (j or {}).get("features", []):
        p, g = f.get("properties") or {}, f.get("geometry") or {}
        kind = str(p.get("Class", ""))
        if re.match(r"^Point_\d+$", kind) and g.get("type") == "Point":
            lon, lat = g["coordinates"][:2]
            points.append({"lat": lat, "lon": lon, "t": gdacs_time(p.get("trackdate", "")), "wind": p.get("windspeed"),
                           "status": p.get("stormstatus"), "label": p.get("polygonlabel")})
        elif re.match(r"^Poly_(Green|Orange|Red|Cones)$", kind) and g.get("type") in ("Polygon", "MultiPolygon"):
            areas.append({"kind": kind[5:], "label": p.get("polygonlabel"), "geometry": g})
    points.sort(key=lambda x: x["t"] or 0)
    return points, areas


def cyclones():
    """Active tropical cyclones worldwide (GDACS, European Commission and United Nations)."""
    j = fetch_json("https://www.gdacs.org/gdacsapi/api/events/geteventlist/SEARCH?eventlist=TC&alertlevel=Green;Orange;Red&pageSize=40",
                   ttl=900, timeout=30) or {}
    storms, seen = [], set()
    for f in j.get("features", []):
        p = f.get("properties") or {}
        end = gdacs_time(p.get("todate", ""))
        if str(p.get("iscurrent", "")).lower() != "true" or p.get("eventid") in seen or (end and time.time() - end > 36 * 3600):
            continue
        seen.add(p.get("eventid"))
        coords = (f.get("geometry") or {}).get("coordinates") or [None, None]
        links = p.get("url") or {}
        severity = p.get("severitydata") or {}
        storm = {"name": p.get("name") or p.get("eventname"), "alert": p.get("alertlevel"), "lon": coords[0], "lat": coords[1],
                 "updated": p.get("todate"), "text": severity.get("severitytext"), "wind": severity.get("severity"),
                 "link": links.get("report"), "points": [], "areas": []}
        geometry = str(links.get("geometry", ""))
        if geometry.startswith("https://www.gdacs.org/") and len(storms) < 8:
            try:
                storm["points"], storm["areas"] = cyclone_shapes(fetch_json(geometry, ttl=900, timeout=30))
            except (Upstream, ValueError, KeyError, TypeError):
                pass
        storms.append(storm)
    return {"storms": storms}


def enso():
    """Relative Oceanic Nino Index from the NOAA Climate Prediction Center."""
    text = fetch("https://www.cpc.ncep.noaa.gov/data/indices/RONI.ascii.txt", ttl=21600, timeout=25).decode("ascii", "replace")
    rows = []
    for line in text.splitlines():
        part = line.split()
        if len(part) >= 3 and part[1].isdigit():
            try:
                rows.append({"season": part[0], "year": int(part[1]), "value": float(part[-1])})
            except ValueError:
                pass
    if not rows:
        raise Upstream(502, "The ENSO file could not be read")
    return {"rows": rows[-36:]}


_adb = {"day": "", "used": 0}


def aerodatabox(path):
    """AeroDataBox with the site owner's key. A daily cap protects the small free allowance."""
    key = os.environ.get("AERODATABOX_KEY")
    if not key:
        return None
    url = "https://aerodatabox.p.rapidapi.com" + path
    ttl = 3 * 3600 if path.startswith("/flights/") else 7 * 86400
    hit = _cache.get(url)
    if not (hit and time.time() - hit[0] < ttl):
        today = time.strftime("%Y-%m-%d", time.gmtime())
        if _adb["day"] != today:
            _adb.update(day=today, used=0)
        limit = int(os.environ.get("AERODATABOX_DAILY_LIMIT") or 6)
        if _adb["used"] >= limit:
            raise Upstream(429, "Today's lookup limit for this site is used up. Try again tomorrow.")
        _adb["used"] += 1
    return fetch_json(url, ttl=ttl, gap=1.2, headers={"X-RapidAPI-Key": key, "X-RapidAPI-Host": "aerodatabox.p.rapidapi.com"})


def aircraft_records(reg):
    j = aerodatabox("/aircrafts/reg/%s/all" % urllib.parse.quote(reg))
    if j is None and not os.environ.get("AERODATABOX_KEY"):
        return {"available": False}
    keep = ("reg", "active", "serial", "airlineName", "typeName", "rolloutDate", "firstFlightDate", "deliveryDate", "registrationDate", "ageYears")
    rows = j if isinstance(j, list) else [j] if isinstance(j, dict) else []
    return {"available": True, "records": [{k: r.get(k) for k in keep} for r in rows[:15] if isinstance(r, dict)]}


def schedule(icao):
    if not os.environ.get("AERODATABOX_KEY"):
        return {"available": False}
    j = aerodatabox("/flights/airports/icao/%s?offsetMinutes=-120&durationMinutes=720&direction=Both&withCancelled=true&withCodeshared=false" % icao) or {}
    out = {"available": True, "departures": [], "arrivals": []}
    for side in ("departures", "arrivals"):
        for f in j.get(side) or []:
            move = f.get("movement") or f.get("arrival" if side == "departures" else "departure") or {}
            own = f.get("departure" if side == "departures" else "arrival") or move
            other = move.get("airport") or {}
            at = own.get("scheduledTime") or move.get("scheduledTime") or {}
            out[side].append({"number": f.get("number"), "status": f.get("status"), "airline": (f.get("airline") or {}).get("name"),
                              "place": other.get("iata") or other.get("name"),
                              "time": at.get("local") if isinstance(at, dict) else at})
    return out


def route_v2(path, q):
    if path == "/api/aircraft":
        reg = q.get("reg", "").upper()
        if not re.match(r"^[A-Z0-9-]{2,10}$", reg):
            raise ValueError("reg")
        return aircraft_records(reg)
    if path == "/api/schedule":
        icao = q.get("icao", "").upper()
        if not re.match(r"^[A-Z]{4}$", icao):
            raise ValueError("icao")
        return schedule(icao)
    if path == "/api/cyclones":
        return cyclones()
    if path == "/api/enso":
        return enso()
    if path in ("/api/routes", "/api/airlines"):
        name = "cs" if path == "/api/routes" else "codes"
        codes = [c for c in q.get(name, "").upper().split(",") if CODE.match(c)]
        if path == "/api/routes":
            return {"routes": lookup("route", codes)}
        return {"airlines": lookup("airline", codes)}
    if path == "/api/layout":
        return airport_layout(fnum(q, "lat", -90, 90), fnum(q, "lon", -180, 180))
    if path == "/api/acars":
        h = q.get("hex", "").lower()
        if not HEX.match(h):
            raise ValueError("hex")
        key = os.environ.get("AIRFRAMES_API_KEY")
        if not key:
            return {"available": False}
        j = fetch_json("https://api.airframes.io/v1/messages?limit=100&icao=" + h.upper(), ttl=10,
                       headers={"Authorization": "Bearer " + key})
        return {"available": True, "messages": j if isinstance(j, list) else j.get("messages") or j.get("data") or []}
    if path == "/api/restrictions":
        return restrictions(bbox_arg(q))
    if path == "/api/navaids":
        return {"navaids": navaids(bbox_arg(q))}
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


_navaids = []


def navaids(bbox):
    with _ap_lock:
        if not _navaids:
            text = fetch("https://davidmegginson.github.io/ourairports-data/navaids.csv", gap=0, timeout=90).decode("utf-8")
            for r in csv.DictReader(io.StringIO(text)):
                try:
                    _navaids.append((r["ident"], r["name"], r["type"], r["frequency_khz"],
                                     float(r["latitude_deg"]), float(r["longitude_deg"])))
                except ValueError:
                    pass
    s, w, n, e = (float(x) for x in bbox.split(","))
    return [x for x in _navaids if s <= x[4] <= n and w <= x[5] <= e][:600]


def airport_layout(lat, lon):
    """Runways, taxiways, terminals, gates and airport facilities mapped in OpenStreetMap."""
    dy = 0.055
    dx = dy / max(0.2, math.cos(math.radians(lat)))
    ql = ('[out:json][timeout:20][bbox:%.4f,%.4f,%.4f,%.4f];('
          'way["aeroway"~"^(runway|taxiway|taxilane|terminal|apron|hangar|parking_position|helipad|control_tower|tower|fuel|fire_station)$"];'
          'relation["aeroway"~"^(terminal|apron|hangar)$"];'
          'node["aeroway"~"^(gate|parking_position|holding_position|helipad|windsock|control_tower|tower|fuel|fire_station|terminal)$"];'
          'nwr["man_made"="tower"]["tower:type"="aircraft_control"];nwr["amenity"~"^(fire_station|fuel|police)$"];'
          'way["building"~"^(hangar|terminal)$"];'
          ');out geom 12000;' % (lat - dy, lon - dx, lat + dy, lon + dx))
    for server in ("https://overpass-api.de/api/interpreter", "https://overpass.kumi.systems/api/interpreter"):
        try:
            j = fetch_json(server + "?data=" + urllib.parse.quote(ql), ttl=86400, gap=2, timeout=12)
            break
        except (Upstream, ValueError) as e:
            problem = e
    else:
        raise Upstream(502, "Chart server is busy, try again in a minute (%s)" % problem)
    items = []
    for e in j.get("elements", []):
        t = e.get("tags", {})
        kind = t.get("aeroway")
        if t.get("man_made") == "tower" or kind == "tower":
            kind = "control_tower" if t.get("tower:type") == "aircraft_control" or t.get("service") == "aircraft_control" else None
        kind = kind or t.get("amenity") or {"hangar": "hangar", "terminal": "terminal"}.get(t.get("building"))
        if not kind:
            continue
        if e.get("type") == "relation":
            shapes = [m.get("geometry") for m in e.get("members", []) if m.get("role") != "inner" and m.get("geometry")]
        else:
            shapes = [e.get("geometry") or ([e] if "lat" in e else [])]
        for shape in shapes:
            pts = [[p["lat"], p["lon"]] for p in shape if p]
            if pts:
                items.append({"k": kind, "ref": t.get("ref"), "name": t.get("name"), "pts": pts})
    return {"items": items}


NOTAM_ID = re.compile(r"\b\d/\d{4}\b")
HAZARDS = {"VA": "Volcanic ash", "TC": "Tropical cyclone", "TS": "Thunderstorms", "CONVECTIVE": "Thunderstorms",
           "TURB": "Severe turbulence", "ICE": "Severe icing", "MTW": "Mountain waves", "DS": "Dust storm",
           "SS": "Sand storm", "RDOACT CLD": "Radioactive cloud", "IFR": "Low visibility", "MTN OBSCN": "Mountains hidden"}
OPENAIP_TYPES = {1: ("Restricted area", "#ff9100"), 2: ("Danger area", "#ffd23f"), 3: ("Prohibited area", "#ff3b30"),
                 8: ("Temporary reserved area", "#b36bff"), 9: ("Temporary segregated area", "#b36bff"),
                 31: ("Temporary flight restriction", "#ff3b30")}


def us_restrictions():
    """FAA temporary flight restrictions: boundaries from the map layer, reasons from the FAA list."""
    shapes = fetch_json("https://tfr.faa.gov/geoserver/TFR/ows?service=WFS&version=1.1.0&request=GetFeature"
                        "&typeName=TFR:V_TFR_LOC&maxFeatures=1000&outputFormat=application/json&srsname=EPSG:4326",
                        ttl=600, timeout=40)
    reasons = {}
    try:
        rows = fetch_json("https://tfr.faa.gov/tfrapi/exportTfrList", ttl=600, timeout=40)
        for row in rows if isinstance(rows, list) else []:
            low = {str(k).lower(): str(v or "") for k, v in row.items()}
            m = NOTAM_ID.search(" ".join(low.values()))
            if m:
                reasons[m.group()] = (low.get("type", ""), low.get("description", ""))
    except (Upstream, ValueError, AttributeError):
        pass
    out = []
    for f in shapes.get("features", []):
        p = f.get("properties") or {}
        m = NOTAM_ID.search(" ".join(str(v) for v in p.values()))
        kind, text = reasons.get(m.group() if m else "", ("", ""))
        title = next((str(v) for k, v in p.items() if k.upper() == "TITLE" and v), "")
        out.append({"type": "Feature", "geometry": f.get("geometry"), "properties": {
            "kind": "closure", "color": "#ff3b30", "source": "FAA (United States)",
            "title": "Flight restriction " + (m.group() if m else ""),
            "reason": kind.title() if kind else "Not given in the feed", "detail": text or title,
            "link": "https://tfr.faa.gov/"}})
    return out


def hazard_areas():
    out = []
    for u in ("isigmet?format=geojson", "airsigmet?format=geojson"):
        j = fetch_json("https://aviationweather.gov/api/data/" + u, ttl=240, gap=0.7) or {}
        for f in j.get("features", []):
            p = f.get("properties") or {}
            code = str(p.get("hazard") or "").upper()
            if f.get("geometry"):
                out.append({"type": "Feature", "geometry": f["geometry"], "properties": {
                    "kind": "hazard", "color": "#ff7ad9", "source": "aviationweather.gov",
                    "title": "Hazard warning (not a closure)", "reason": HAZARDS.get(code, code or "Weather hazard"),
                    "detail": p.get("rawSigmet") or p.get("rawAirSigmet") or "", "link": "https://aviationweather.gov/"}})
    return out


def openaip_areas(bbox, key):
    """Restricted, danger and prohibited areas worldwide from openAIP (site owner's key)."""
    s, w, n, e = (float(x) for x in bbox.split(","))
    if n - s > 40 or e - w > 60:
        return None
    url = "https://api.core.openaip.net/api/airspaces?" + urllib.parse.urlencode(
        {"bbox": "%.0f,%.0f,%.0f,%.0f" % (math.floor(w), math.floor(s), math.ceil(e), math.ceil(n)),
         "type": "1,2,3,8,9,31", "limit": 500, "apiKey": key}, safe=",")
    out = []
    for item in fetch_json(url, ttl=3600, gap=1, timeout=30).get("items", []):
        if item.get("type") in OPENAIP_TYPES and item.get("geometry"):
            label, color = OPENAIP_TYPES[item["type"]]
            out.append({"type": "Feature", "geometry": item["geometry"], "properties": {
                "kind": "closure", "color": color, "source": "openAIP.net (CC BY-NC)", "title": item.get("name") or label,
                "reason": label, "detail": "Activated by NOTAM." if item.get("byNotam") else "",
                "link": "https://www.openaip.net/"}})
    return out


def restrictions(bbox):
    features, notes = [], []
    for name, job in (("US restrictions", us_restrictions), ("Hazard warnings", hazard_areas)):
        try:
            features += job()
        except (Upstream, ValueError, AttributeError) as e:
            notes.append("%s unavailable right now." % name)
    key = os.environ.get("OPENAIP_API_KEY")
    if not key:
        notes.append("Europe and other restricted areas are not set up on this site yet.")
    else:
        try:
            areas = openaip_areas(bbox, key)
            if areas is None:
                notes.append("Zoom in to load restricted areas outside the US.")
            else:
                features += areas
        except (Upstream, ValueError, AttributeError):
            notes.append("openAIP areas unavailable right now.")
    return {"type": "FeatureCollection", "features": features, "notes": notes}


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
        out["route"] = fix_route(out["route"])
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
MANIFEST = {'name': 'FlighttrackingERT', 'short_name': 'FlighttrackingERT', 'description': 'Live flight tracker with satellite map, METAR and replay', 'start_url': '/', 'scope': '/', 'display': 'standalone', 'background_color': '#000000', 'theme_color': '#000000', 'icons': [{'src': '/icon-192.png?v=3', 'sizes': '192x192', 'type': 'image/png', 'purpose': 'any'}, {'src': '/icon-192.png?v=3', 'sizes': '192x192', 'type': 'image/png', 'purpose': 'maskable'}, {'src': '/icon-512.png?v=3', 'sizes': '512x512', 'type': 'image/png', 'purpose': 'any'}, {'src': '/icon-512.png?v=3', 'sizes': '512x512', 'type': 'image/png', 'purpose': 'maskable'}]}
ICON192 = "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"
ICON512 = "iVBORw0KGgoAAAANSUhEUgAAAgAAAAIACAIAAAB7GkOtAAEAAElEQVR42uz9eZxc51UnjJ9znucutfS+abW1y5Yty7udxE7iJE5iJgthGwYyDCEwMDPAAPMD5iVhhiGBF3jnN8zLLECAhCUJJEMgCVnIRuIlXhLbsizL1i5ZsqTet9ru8jzPef+4VdW3qm5VV7dasizf80nsdvWt6urqqu85z/d8z/cApJFGGmmkkUYaaaSRRhpppJFGGmmkkUYaaaSRRhpppJFGGmmkkUYaaaSRRhpppJFGGmmkkUYaaaSRRhpppJFGGmmkkUYaaaSRRhpppJFGGmmkkUYaaaSRRhpppJFGGmmkkUYaaaSRRhpppJFGGmmkkUYaaaSRRhpppJFGGmmkkUYaaaSRRhpppJFGGmmkkUYaaaSRRhpppJFGGmmkkUYaaaSRRhpppJFGGmmkkUYaaaSRRhpppJFGGmmkkUYaaaSRRhpppJFGGmmkkUYaaaSRRhpppJFGGmmkkUYaaaSRRhpppJFGGmmkkUYaaaSRRhpppJFGGmmkkUYaaaSRRhpppJFGGmmkkUYaaaSRRhpppJFGGmmkkUYaaaSRRhpppJFGGmmkkUYaaaSRRhpppJFGGmmkkUYaaaSRRhpppJFGGmmkkUYaaaSRRhpppJFGGmmkkUYaaaSRRhpppJFGGmmkkUYaaaSRRhpppJFGGmmkkUYaaaSRRhpppJFGGmmkkUYaaaSRRhpppJFGGq/owPQlSOPV+zbnri9II400AaSRxhX9/iXERvRGANYXgeKi9QGRmYE5TRJppAkgjTQu+1u1hvIMAN2BO2UtNtz6eGwYDAMhEnJS+c++6uqpCUzIDWliSCNNAGmksfo3JiF0rOLREVCr0VFS7p5rwKI6BCMiM9vbBpzdwxzoxmKewZbBybnKC1OZ60fsbQMQ6PpDAQMQcGhKj5xhZQBraM6AjvAPTwcn55CQDSOhKYftTg/QlBXSlJDGFRYyfQnSuFLgHhGxVtdHWKm5DptRFR9H+ehrtKh6BaIYdAGbaxoONPsKM41vdWa0JToCbYGOIFcyYdN90YG+798D1MwymWLA5RAA2DC60n9hOjg5BwBox3KD5uj0wHHUF1hNJSbNB2mkCSCNFPQJ60APvMSsU9YCxNy916BNbGJVPMVQnsGUgvhDmmJrMc5oS+pxwHDDcdcwOhZKAcqgFJSzWaqGBIAJj1//FjoSEBAAmDO3rMvetREYQNRyAyGHuvTwGQ4NOsJ/YTo4NYcApqK4mTui9HyQRkoBpfGqebtFZX4jpUOuZAB724B7/bDxlL19wNk9zKGWQ5kIlKMqvo779UejrFXlZxCBWc97caBnA+gI//hscGIWbcHc8EORAQSBQNAM2nAL+qOk3F2bUFJD8jCAOYuyVrWKR+RAsV+jj7BKHwEA5WzA2omhErIypQfPsDGguPTgi8DczB0JhPRwkEaaANJ4VYB+1gLC3D3XoCtz92xGizBjUc4G5ircA7JhFAiG0ZFoi4hQqaI8IStTeuIlViYCYqj/J2EdQJHQlAIohUCNb3YkCIy9dyT7ms3lx84GB6fAwWbYRcQBt/lYEGhnx5CzfZADDQQQaHv7oL19EALNDBTlBmYAMOUQGKrVPeFSSmBUM2W0hf/8VHhuMTgy45+Yjc4HCckgzQRppAkgjVfkOysC4pj8hrKWvbXf3jVkbep1rluq8U0pBMPA1UIbbYm2AARTDk0xIFd6x2eD47PoCg5iKG+Y572YIhMhI5catvV6XCAKZG5k+BEhUPbukczN6yrPjAdHpsCRDWiLwAygTUtWAFAMgQasXoRZi3IWQzUZVHODRbk7NqIgQBD9bpVQKofAwAYwam47Al1ZPR+EpvTwGfZU6ZEXOTBx9dESTZQmgzTSBJDGK6vYR0c4OwftnVXQR4nU47Cn2NfVIpegWuAbVrMVtIR/YjY4NkM9jndsJjg+G6FktYqPozwCSMLa11wvt6GLaS9E8JVz/UjmlvWV/Rf8F6bAlQkISwmPhkRYkxpVf1nNgAAIHBqonUio361qk+7cCAJBUO6OjUBE2SqDZCphtflBCIiUs4BBz1c40LVkcMYs+vH+M2B6LEgjTQBpXGkRYVMM96nXyb12M2Zk7nWbqc+hrM2+Yl9VwUsQZWSVH1fGPzkXnJgFgaXHXgLDphxCOQQEkAJsilfxVQXn6oawlkkAVkL+SPp8YIvQKEJ/YKiOFEQPE2UCBvYUAAMiDbig2N4+6GztZwO5OzagJUSvGzWN2VdgAAQAEeUsMGxKgXdoKnxpMTgy4x+bbRhKEJhmgjTSBJDGFYT76Ehn50BU7LvXD1PeBkJTCkEZIAAiysqIxOdQFx8/hwL9E7PhyTkTaiiGIBBcWUW3SDFpoMoL8Vq/2dc2AcSvrH83fgsBMIAygMihgUADIfW5aIncHRvAgL2t394ygBZR3mZfc6DAABCgK9GRphSYBT/5WJBmgjTSBJDGy4n7rrS3Dbg3jGTv3Ej9tWLfU3XFJEqKQL/03fNcCUvfPc+B5gUPDIMtwCIgvByCyMucABIGHQAYAbHKIClTHTY2jDkLLeFsG7A29dmbe+2tA2gJylqmHFSnIiRRzgJmUwy8w9PB4Znyt8/ohTQTpJEmgDQuZ1+3Pe6bog+KgQAIKWebUsCh8U/NBYenS8+Ms695wQNmyFh1+r5a41+29zg2JoDragngcJsEkDgEALhMaun0HLD1Ja02EgyDYvY15W20yN7S7+waytw0hrYQfS4rUyXQEDBjoUBTDL3D08Hh6YZMILAqPUozQRppAkhjzUr+mJjHvXHEub4F9xHQrRX7gS4/M+69MBWenjehhlII2SroL5H4/HK8hVeaALo5AUTCf26fAHDZR6z9O2ovawbDrAwrI/pcdERm7zpn16C9pX/pWKAYCNGNMkHgHZ4OjkyXHnzRFIOlP1maBtJIE0AaF6nqqUO/6HOyr9ls7x7M3LweLTKlYAn3BZlS4B2fDY5Ml54Z50DzXKXawiWsDltdJJWPa/p+X8ME0PCwtf/grhMAJj1y9Mpj1ElGUw4pZ6El7C39zq7BzI1j1JchV9YyAaBroUVqvFh5/Kz33JR/fLZOwcX/gmmkkSaANLor+Wv1I7nS2j7Q8/Yd9rYB0WOzNqYcImIT7pcPTOj5ClRUVOyjpCXTmyvnvXnRCWD1DQBepvxvTgBxZS0hawZmDg0rQ3nb2Tbo7IwygUOuZcoBK0MWUd4x5dAsesWvnyp967Sut4vTA0EaaQJIoyuWv9ZLpF4n9/pr8vdtpV6bLFEdbZVEjjBl5R2facZ9cXHFPl7G9/vlTwBND8dJHYFEBVHTgQwBNHNg2BjK2c7WfmfnkHvjmOxz0SKuhMyAFqErTSEITswWvngsODFbHTMWzaN5aaSf+DTSaOYK3BtH8m/bYW8bEHnb+ApCAwIpb5tyaAp+8dGzpcdeMoteM+5fse8+XLMm8JolAGgcV2565HYJoH5jNRMYDg1rI3K2fU1/z31b7M19lLNZG1MJEZFylgmMWfSK3zhV/PqpqrddygulkSaANFo1nZS3c/deY+8czNyyHgDYU6wNZS20hZoolZ++4B2ZDk7McFmBRSBpNbiPL+tbeM1PALwWCaBTasFOQqPYmQACjZKoz83cOOrsGHSvH0FJphyCZrCIslY4Xqo8dtZ7fsp7dqL1tJdGmgDSeBUT/Tkrd9/W/Ju2yNEch9qUQyRE1wKAyrPjwbGZ0tMXzEQJLAEOgaAVE8p4ZbxbLxsFxBfXAYbY3EC7PnPT3QWB4WgPAUpyrx9xtg9mbhqTQ1njKwg1WILyDgfKOzhR+NLxahpIBwjSBJDGqxn63RtHnOtGsndvlOvyphSyr9AR5EhdCoMX54tfO+EdnoZQQ8ZCa4V9Xbzy3puXIgF0HgLA+Fmhk3wIAbsjlLDT6QEBCZmZK5o1y6FM9q5Nuds3UK+LkiIKiPI2MFSePu8fmSl/67SOlKNpGkgTQBqvMugfzb9tu3vDCNoi8uShrIWWUNOl4iNnSo+9ZBY8UAayFhCsgOrBK/jNeGkTQMKIWFv+h5cr/9vxP4nlf2tWQARCCI0JNOUse3N//g3XujuG0CJTDlkbytpok5osFb92svi1E6YUpmkgTQBpvHqgf5t7wyhEdvkMlLMb2J7JMrgCJDWNgK39Wwkv7/u8OQEM1xLAdFIC4Janl8QArUkDALpLAE38Dy+XP2r9Xg4MALt7Rp3tA5kbx+Rw1pRDVgYdQVlLTZSKX0/TQJoA0rg6/8hY303bDP0AlLWBwXthsviNk94L0xBqyFogu2b58WV/0yGs/gTQOQF0cwLg1ScA7Hyw6FYUVNuk3P5Kwmg3A3uKlZFDmewdG3N3bZKDGeMp9jU6gjKWmmxJAzpNAmkCSOMV/QcWGLnzN0J/iAToWjHonwIGyFhA3TnO48vyRkNYYwqoYwJY8RgwJrhU46o7wJgwK4DYVfKIX0mxqyPFV2iMr+RgNnvnxtwdG+VApqr0tYhylposFb8aSwOUCkbTBJDGK9m4zbl+uOd7dro3jERVPwKiK42vgtNRj7cG/dhdgxcv2/sLL30P4BIlgO5+A2zP4DdhPXfU/3RuFRAmmJISQWiMp+RgJnfXpuyt6ylvI4LxFTqySgp949Ti379Q7VWkcwNpAkgDXmnebZG4s/ef7aScpRd9QKCsDQiVp87PffqQKYVVwqcb6L9MuI+Xtwl82RIAJmwpw5aHTOwndzwTdEoedezu0B5QBpRBRzo7Bvvfc73otY2v2ddoC+pzK985V/jC0aW5gTQFXHUh05fgKuz0GqaslX/T1tybtsiRnCn4etGnnA0M3vOTxa+f9A5PAyFYBLa1POHTPSavBr0vSwmCSV+0/m/ZhyFcIxDEVX4fW88E7e9SX8ucGAzAjJLAEqCN9/zU5EsLuTs3Ze/YIAcyxtN6suTuHXP3jnnPThS+WE0DdUYxjfQEkMaVSvfvGxt8/y1iwDUVxYGuQn+d6zcAWaveFl6Ddwe+3O86vEwngGS2vVWfc1ENAE4u/5NuXKb9i8tPEsR+NIIxxlNyIJO9Y2P2zo1yIGPKIWumnAWI5cfOzv3p01W76bQxkJ4A0rjSOB/W7Fw/3PPPdrp7RlgZPeehKyljec83tnmXJXyuZNy/0iqWRP6HV/BUWxh8jNuHdnsmgK434bS9L1ftnirh4ldPlL97PnvHhtydm6jHjrrB2bs3ObuGil8/ufj3L4DhlBG6OkKkL8ErHvoBgIGyVv5tOwb+5U32pt7IyEH02KYUzvzFM4uffUFNlyFjgS2WEXd2x4R0e1kz27I6i7qVsTQrwGtt5HDWWt+jxot6ugxSXNQUWLNt57KPtawDKALg0te47P6AiPNpeOg2RnLt+wcMIAgdyb72js5Wnh2XgxlrUy9K4opCV2bu2mhvGzALvpooRYfONA2kCSCNl43ziWp5d9/YyK+8Nnv7eva18RXlLFMMFr92Yu7jz4anFyAr1wb6V4bCq8LstYX7lysBtFIuTb8UdmcBHT8TtFyGnfGdkiVD1cfBNuYT0X8wgEB0BYemcnAyeHFe5G05mkUGs+Bbm/tyb9hibez1n5tkX9c6T+nHMaWA0ri8zd5WzofyNhJVnjo399cHzYIProSMhPqy9VWTKiur969kB4iWTMNd5xtcQ+dtSJJ4LvujsY2PRBtz7y7Z/3bORQwoEST5x2eDYzPu3rG+d+0Wfa4pBcw1Rugbpxb/7nkwjIJYm/RzmZ4A0rhchT9C77t2Dbx3r72pz5RDRJADmcqhqflPPlv46gk2jJGHz5pU/Wte769tmY/L/a/DCWBdj5pofwJofBBsquUTHRo627e1VvEJh4OuzgTLHB06mwu10kftH4FsgRapC8XKgQnjKXtLP2UsLoeYkZm7NtnbB81sRU0Uq+5D6VEgTQBpXFrG34Bz/fDAj+/reeuOqs4nK00pLHz1xNynnlPnC9UlLRcD/d2i82pxf22x/mIooM4JoBsKCFt4nq7VQc0gjjEOp+MAMCb0CeLTv5j0imFH87gW94im71sCQu0dmQnPF0XeliNZBDQLvr2l371jAwr0X5gCBpSUCoTSBJDGpS78b7I39uqZCjqCXFnZf2H6f33HOzABlgBXLkP4dAP9a9gIvphi/2Kw/rIlgHZN4CTk7bYDHL87YRd3RABqf2JodZ7DttNhLf2DpUsEiaxUU+XK/nE1XXF2DlLONqUAALOv2WxvHzQz6VEgTQBpXIbCvxxCqEWfY0rhzJ/vL3zxKDNjxgJYjvO5WEjvGonXBPQvQxP4YhJAlx3gZkDvbgcAtvSQadnWMQJgYsJoyBWUdFiJP2C8/G9cTw8MaAm0hJooVp66IAdda1MfEpk5z97a7965MT0KpAkgjUvg6xAv/KcrotdmzQtfPDb3iWfD0wuQkcvUXJ3xdAXQf2lw/5KCfvwHYOwLzXI4V0sAlVoCiD0VXO4A0H0CSH4uXaB/My9fXfnS8bLYS9k6iUbLWU9TrezHxudOjdIlKVgZ79BUeGaBeh1nc59ZDAAhOgro2YoaL8Ylp2mkCSCNleMWIRh2rhseeF/E+IccaDlcbfaWHzzDBGCLKwj6Xx7Q77oL3O4EMFMBSUnYHeNxsOVhW8n3i+kAd27/trtjp/ZvwiuA2LE90NwqgOQOAWLESaIUarLkHZ42gba39JFrmbmKvaU/e+cGJAyOTINJRaJpAkhj1bvaDbj7xkZ+8W65Lq/nKuRKYF780rG5Tz2nJ0rY51wUIq8J9K8IxNcA9Dvi+6opoOQE0E0DoPFgkUQbrawB0IGZ6dC/7eD92egMionS2CX2P4n8oebyP/6nQFsAgHd4OrxQkH2utS5vCgEiZl93jRzLewcmONCQzoulCSCNVdh5Dv3sHX3ffz37mn1FOdtU1OxfHCh97RRkBDiiE8d6sXR/19B/ycU/q8X6y5QAWlG+zSlhBTPAnc4EScKhuAapXfu3UTma+EOpMWlgI/mDnZRCIiPVVLny3IQ1krPW9yCAXvDtrf35+7cHLy6oCykdlCaANFZO+2RvW28KARJSzqrsvzD9B0+E5xeh147mdC4N57PcFd1D8SpBe211P+0MNS9dAmit3xPyQVcNgCRpaac7UhsXuYbyH9t6zMWaw82932W/ZkBbIGDl4ISaKjvbBygjTVlRzs7cuREFBYengVM6KE0AaayE9jELQbSpY/ojTxW+eJQBwF5t4b9W0H9JcP9SIn47aaY2cqQlAXTicladABJYI6zz650TQLu+cfJlmPRnSlo70Nq9aAT05vI/QdGECT5CBBQJhPZfkCM5Z+uAKQUIkL3nWrku7x0YT+mgNAGk0TXt4ynR73hHpuc+fsB/dgJydqfJ3mUL/8sG/XBZfOIuchh42RNAQse33Rhw++e/PP9T7x9Q8gaYdu1fWobA6UL80/hDW9n/DtZy1MacjhAAUAoOtX9s1gTa3tSHltDzXo0Omk/poDQBpNHyMZUEmp3rhgbed/MS7ZO1KvsvzPzhk3q6DHl7lX4+ywDsWkD/Kk3iVosBnfF9rSigboYAmvn31jFgbLfRBRPK//bKosTdYdiq+WnrQ5e8NjJpdAATm8OJZ4WWzFr/KSgJELwXptRcxdkxRK40ZUVZK3NXjA5KjwJpAkij+iky7N44OvJLr2mgff7kqcIXj4Ldsd/bAf4uG/Rf0mL/YrD+UieAROTtMAPcZft3WfvPJg+itvPGsfK/3X2b9Z5J5E97nWj8L4It14uMpabKlWfOy+Gss2XAlAJEyN57jVzfU/722bQlkCaA9OXHSCjd+45d/T96IyByuYH2wZzdafPGKjmfi4b+FWDxqmD7MgwDX7oE0GEGGGFlHeDGlQCIy7H/bRIA1p8JtZ/8SjhhYGedaDyXoEhSBzGgJA60f3zG+Mre3IeW0HOes2vI2T2kpit6spQODKcJAF71pP+dve/YaUoKAbqlfS6q8IfL5RS0Evy+1G3gi2wCY8tk8Oo6wPF2AiVli1Xaf2JbZ7cm9n/pt8Okya9EPwlcQgtskwDa76GMlsZ4h6f1guduH6SMNMXA2tKXu/fa4NisOl9IWwJpAoBXp7NblfS/Zb2erqArkWD6T57uivZZ88L/8pvEwVoTO5e0CQwrbwJ30wBosnvDLuw/m79o50O3HPufYBEaL+FxGeq/Ff2x/R4CAJGz1FS5/MwFayRnb+o1Cz4KzN69CanWEkhzQJoAXj0tX9bs3DAy8h9eI9flzWJAOZt9Nf3RZ/wnz2N+VbRPJxi9DNC/EiC/SNDvjO9d7oRBBBNLALMVEKttAkN3CaCbAeD2KwGwuUnQvvxvvGUZv7klmqiV/MHmKYHO1H/HXIgAKIhD7R2eloNZa30PhAYZsvdeKzf0lh87C4BpWzhNAK+mlu8v3s2auRyKgUzlwPj07z+uzi+unvZZxaFgLaEfLpM/6LJPOIIbgYCIiICIUafR8NL0XPTPsJYAxgt6qgyCqlsz65cJQsIoSFAy+wHY/tliwsmjywHgRk+IjhqeTvrRZYw/YyO+2A7o2/V+of7Dl0sAjeogRPSem1RT5cyeYSA0C75z/bC1qa/8yJm0LZwmgKsd/bmx5RtqMZAp778w85Gn2Bhw5Ippn4sp/NfAKwIvCe4vi/hxoKeqtecScAcayiEEGgINgQFPgSTKWSBFZGUc/Y8I5UhOjuT0bMUUA3AtlLR0gSRY9MFX0eNwoCE0KGgpQ1A1zcAyw1nQVN3jSue/lskZSd6lNU4GE1NLV+V/4yvfxmIasQ36dzgiEKAU4flFNVPJ7BlFS5iC7+wccq4fVlNlPVnCKBOncbkwKY3L+Urj0M/ekbtns5qpICJmZGX/hZk/exoIocP7fs0L/4t1iLs076xlnhgiAQOAZtAMBBAaCHS1P9rvRl1SDrS9fdDZNsiBjgpbDrS9bdDZPsiBXsIoZrBkcGbeOzbr7hy0r+kHZeLwysqUnjzHtRsREZQpPVW9BQlNOeRyCEQAgG5tt7YV45E4mYBaSgAM3S2ABERsZsmX4X+4BXlj9BF38H3DhB3FbfbLNzd+uc1oGCc9jiBTCt3rhvq/Zzc6wniK+mwOeepDD3oHJtINw2kCuGrRP3vXRj1bQUci4fSfPe09cwEcAdQG/VfT731FQf8yI2wIAFVoDg2EGhgga0UtkyrQ+wotkbtjI0oCZjCAOYuy1tJZCpEDzYFqKFGZ0Zb+ydnK81OZPSPOtkEOTdPSdcpaDc+HQS94VZrIEcGp2eDkHNgSQl166jwrAwAmugCxupyHEAWyWcoGCVZu0AjucX1OW/6nPfpX8wsvv2+gBtkNrp/JjBY2P3hT7R/TfTZljmq240RdKXKg0Zb979jlXjekF3x0JQic+vBD3jNpDkgTwFUTVf+GRvQXOPXHT/pPX8Beh4GTec/LVvivCfSvCe7HQZ8BPAUINJDhUNvbB93tg6YYVL/wFeXsOtCbcthWScKMtkRbNKRYZnQs7/BUef+F7C3r3etGohNDPDo9JsQeM0oMAKxM6anzoA1oLj19HjSbSsjlEGyBFlUpI0Zgbgv3DN3Nf+GypwekjorVlpW/yeQPtzGCbscataH+m88W8eOLZgDo/97r3N1DetFHR4AQUx9+MM0BaQK4isT+hEP/ror+1OOAMVN/9KS//wL2OazXiva5RIX/mkI/dgv62OeiJXK3b0BX5m7fiISYtShrAUNzOd9UrUfkTCkEQgBmBrSFf2I2ODmHtuBYDsBoEI8IjAENjA3SK5SUu712qqjaXaLoc+vzUBwoDnTz08hY0bV63gdJwanZ4KXF4Nxi8OIch4ZLAToSJYGonwyg7U5ghuYxroShAWw3fdZpaoyWsg4mA327aeGmnMRtXeESJwMSqSci0IYN9H/vdZkbRvSCDxJBUHQOqM/KpJEmgFcq+lPGGnj/zdm7N6nZiuxzK4enC1884h+exh77ZUb/i4T+i8d9QtAM2oCnW0B/A1pC9LkAYCoKmKO9mABQLb0RqkAvkJUpffdcRMKgLfyTs8GJCO4BgBHRlEMoh9UitC4D9UL7prHsXZvLT5wNnpsEx4odERio2ldYYmsk5W7bAJIiPsreOmBvG4BAA6Hoc6NznimHAACGowocbYGOMKWAtQlOzQXnFsOXFoMX51kZUwrQFmiLqvw0+tGJ/A93MfzVeCBAar9Spl3vt/OeyNa5YmgzYNHaHCZMVscuDRAgKAOSsndsyN22sfoMJU3/ziOVJ8/XkkeaBtIE8Eob9YrE/kM/czvlLFMKRH+m/MyFmT/8LhiGOEl9iWiflx36MTkpIkAE1lAOIWNRn5O7tQX0y2GVbUdER6AlwLCa99Ai/8RscGKO8pZ3ogb0hnneWyrVLQEWLeEmQ7Xi5hjQIUKg7J3DmZvWVZ4dD47PgC2XUCZC3ehEElX/hMDAnqrdwpi1KGuz4WpiEAi1LyhjU8YCw8ZTYExVMmQRutIUA1YmeHE+eGkhPF/wT86ZcoCSUBIQoiSO5KrYwYMakyE71k7ADhIjar/yhTtso0xaKkm41Oxu8QRtS/23HhFqD2UKgbtnpP/d17FmAMaMVX707Mz/82iUyFN5aJoAXnnoP/KLdzMAV0LRnynvvzDzx09GSLFG6H/ZC/9VQz/WCN9AgzLY76ItcvvW2buG3O1DlLUAwVRU9WWJuBSBphRwaPzTc8HJeSAofeccGK6W8whLQI8AkrBGobOBBp49UZCDCL5ydg9n9q2vHLjgH50BRzaUmYlrWGIEC2sGXU0P7ClgBkIacEEZe+ugs6WfmXO3bUSLRJ/bQBlx7WRQCc2iXzk06R+fCc4usDKmHGLGqmpbDa+s/ZtQ12OCCqj1Mmrzd006ajS6SsR6BR1sIVqp/1b9aI1YM6XQ2T088K7dbJiVEQOZ0sMvTv/Ot6tJIz0HpAnglYL+7t7R4V+4ixVzoEW/u4T+YoWCn5Wi/8sI/djG8C7ieUKDGWlvH3J3DWX3rUNbiD6XlWFPVSHBEShJL3gc6uJ3ziOBf3IuPD1vQg0Rpx+pLQWCQIRGoOeVm8EtmwCWdYJr3cSiDCBwyBBqIKReFy3K3b4RmO0t/fa1/WgRZW1TDqqDaRKj/+TQBGcX/OOzlecnzaLHyqAtUUZjB9ycADq0f5vKf16u/Md2nkXx+2JDac/tJgO4W+q/6cARfwKSTDF0dg0NvGs3G+BQieFs+aEz07/7bTacngPSBACvCN5fDGX6f3Sve9Mo+IZ6nSse/S8B9EczqKGp8jy9Tu6uTfm7NlGvQxnLlAIw1fKTcna10n9xPjgyXTowwYHmBQ8Mgy2gpp9hrhHBvEZuoKtOAO3GgLE+60cY/Z2VAQb2FRimvI2WsK/pc3YOZW4cQ5tEv8vKsK8AMVIloSBTCoJzC4UHT4fnFk0pQCJ0BRKy4eTN7+3EP9hJ0IkNDeGkvx20qJLiQ7+UpPqvutVxQ1Hfen2H4eGqRx5Wc8C7dwOi8ZWa9fyDE/N/up+NWYM3QBppArjUtX/2vi3BqXlrY0/uro3es5PTH1k5+q8h7XOZoT/yuPZCUIZGcrmb11d5now0gYbQAAK6slrsB7p8YMI7Mh2+WKv0s1aV0qmTOZfIDrpDAsDujKC78QdFAEJEAANgmEPDxoheF22R2Tvm7Bi0r+lDiyhrmbKKNJGYtVgZs+B5L0z6J2a9I9OsDLkSpICIDW9HDXVg/7mp/I9bgXJb4X/sHICtIiJuQ/0jQ/spgU7jY0s/gkwldHcO9b51e3BmMXxpwd0zos8XJn/7kZQLShPAFV37OzeOjPzi3WC49NSFcLxojeTm//55LofgyhXw/ld+4d+h5K+EIMm9cczZMZS9Zb0cyXGo2VPMQBmJgkw58E7MBUdrxf68B5LAJiCs8kV4Cao8XHkC4KRx1nYJALvzgBM1wSugqYSUs9AS9uY+Z+dQZs8o9TnkWqYcsGaSRBnJyniHp/1Ts5WDk2q6HHWSqweCFbH/tDQDjJh4kuAkzx9MHvqNq48SzwfAyauGE1sI3PJzCQGQA529aUz0uaLXdjb30VCm9OCLU7/77aoeLE0BaQK4gl5HQmZwbxwZ/vd3sWZQGrNW8dGXzIKvpkvlp841H4QvA/pfTujnWMl/y3p7x1DmxjGUFCkgUQrKSlam8txkcGymfHBSz1egoqJiHyUt0TuX4b28VicAXlUCiBMmAtlw7VjAlLWdrf3OjsHMjWNyOAvKsK/YAGUkSlIz5crBCf/UnHd0pnogsKgulGou/6Gt+CcG00kvGSXSSpgM09jeFqJ1SgAbJa0NcB8zqKifIAHc64at0byeKefu3kSuNJVQDGVLD52Z/v3HIDQcyavSgNQM7kqY9TUAFo194F6QxL4SfZnKgYmFTx+iHtveNkhZKzxXAECgKxv9cYXrhSPjeC8EZdwbx3L3bBl4z57sHZvkUNZUQgg0uRYgmgWv+NhLha+dKHz5eHB8lpUBSZCVyUnxUq+K7GYfQFcd4KRtwNiGF0r0gKtBKtoCHQnGqMmS9/yk98KUmffBsOx3RdbiwBhPkS3cnUOZm8bsDb2iz9ULnl70kAikSGD/sQn9oWGtcIcVkogtXtNNfFGSu1Hy8khq8yCttnHYzB8COLuH7fU9arJUOTihZyvuriEQpAtB5uZ1ZsH3Dk2iFOmMWJoArphDFOLQv7nd2ty3pPj8yJMc6nCiQFnL3jJAOSs8t7iUA1aA/m3gDVfXOsbVW0O3g/7rR/p/aG/vW3e4u4YBgL0QEEXGMqHxT87O/59Di18+5j0zrqZLkJGQkdVXgC+ZKfTlSQCJHWBodHJuZ+fQStBHF1kCXcm+8o/PeM9Pl5+5YDxlDWcpa6FNXA5ZGWt9PrNnJHPDGLmWmi7pgo9EUcukoXKnRIUodtMijpYIJ2s6sf0usPZrhDuahsbu0oT+4wXvyDQKEU6WwplKZvcwCjLFwLlhJDwxG54vpL6haQK4klze7t5kCn6D3t8WwByeK1AulgMQk6UXuEaF/6XwisD20P+De3vfvkuO5EwlZE+JrMWIpuAvfuvU3KcOlb59Rk+VWBC4Eiyx5Nh8ORH/siWA9kbQyRbQiawRAxKRKwHBeNo/NlPefyE4NS/yjuh1RM7iQJuyItfK7BrO3DhGrlRTZVP0kQgEJUyHNZX/7RJAgucPJpf2lNT4pXboTy2vXrv98tWzYBz9q6+dK9VkKZwpZ3YPAQAKyt23JTg6k+aANAFcQR6farYsB7LNik9CAAzPLS7lgPOLzVzQGqL/2hb+y0L/AxH0B6ANZWy0yTs8Pf9/Di1+6Zh/aIqVBovAFtUilwEuw76wFe0EHs5aYz1qsqhnO+0EXj4BdNMASNzHm5QP6lw5CkRbgGE1WSofnCg/O27KoTWWl30Z1oY9hY7I7B7J7B2ljFRTZV0MUFDDarNY2Y6JHhKYpPxZknW2IX+wVRoU+xVaJf/QusYyEf3Z2T3ShP7VJ28LNVEKp8uZ64ZBMzDn7tua5oA0Abz8211q6F+RfZnygfEEvT/BUg7YNkDZFi7okqP/6qyYu4D+UgDAImuZwPgnZ+c/fWjxy8f1TIUFgiOqihe+XMuBV7cTeKz9CaBph3vzo+HyAlBI6gA3LQvD9v7PNSU+2gIJja/9YzPec1PGV9ZQFnMWWsKUArKFu2vEvXGUMpaaKuuCv5QGWsmfVgKqqXiHJvIHk33iRBtpkGhoQWODlfSq0L82TYa2UJPlcLaS2T3EihGxfg5I94ilCeByoz8Soi2Gfua2yOVN9Dj+0enp//kdlJSg949ywPnF5H5Al9jcDh9XQftg1yQSVn3TkqE/b+tCsPiNk3OfPlT69hk1WYKsBTatGLJfxibw2AopoHYd4HhpD103ALCj/3McHwlQIDqSA+0dmyk/cyE4PUd5yxrLR8pasoW7azg5DUCMg2pdQE8J7dkY+YNJthPthaGxPkHbrJPQNoih/9HpKk3a0qlGV6rxkpr3MntG2NdImHvjluDYrLpQxDQHpAngMm9173n7jt537VbTZXIkIs7+1QE9XcamgdKGV7oLLqgD+q8h7dNdvkCBEBpQxt3dHvo/9Zz/7ARrAxaBU/XHvyS4v4YtAawthR+sJYDZFSaADieApmfYTQMAaz1bhE6MeU0nE+0hUNPlyoHx8KVFkbet0TzKWBq4YZRcK5wpczlESVhXCMWxHtqQP/FNvw0L4mObOHE56p/aoT9C65IAbkT/eu1P2OpOEZ0DrJGsvSFvKgotyt65ofD5o6xMeg5IE8BlNHq7cWTgvTeZckgWoaCpP34yODSJOZs7THtRYw7IJuaAtUL/iyv8o89SKaS8PfijN/e96zo5nIscOhug/8AEM0BGAnXB9qwCu9cK8ZOd6Ywcylpj+VUlgO5mgOMMEnTsACM06/Sbvhs/PUQjtbZASXq6XDkwHtTTQPU0IN1dw9mb1qs5T10ogmaKOjEdzEETRTuELTvok0SfuJzXW8P1TX4S7Fw3Ym/oURON6N9eKoqS/BOz1lDGWpc35ZByjnVtX/nbZ9tv70kjTQBrOPBlqjafURuABE195El//wXscXjZWd8mLqiaA+qftEuM/t3cI/qwlQOwRO/bdw388E32ln4uKwgNZaUphi3QD92W/C8v6DeIcqp75GMJwKsK6hmX1qy3XeK4kg5w/ASAjc3SFkRuHJSNcUoEyTsACKP99eFUuXJgopoGhnMIEI0OZG4Yta8d0AU/OF8kW0QbjJd+EdFiLh0X7CeuAkZC7CAc6jg2HO8HENU0P0m1f/xe1EyaoUBk8I7OWsNZOZY35dC5fsTa3Ft55AximgHSBHBJa3/D9vaB0V95LWvDoRE5a/pPnvKfOo/9XaB/nAtqyAGF5lbb8iu01oj2aS38FUOo3etH+n/wxp7XbwHD7BvKWmiLyjPj03/8lH/w0kD/2oB+N13glhPAeFHPVEBQi8EZ1hzOkh4Nu+oAJzQAmsRIrQmgDTvUtl2MUEsDpcqB8XC67OwYEnmbFYMyciyfuW4ELaGmSxEj1Kz8wUTqv4PqH1s6w9i2N4BJw1/UoviM0J9a0R+bHrz6+IQI6B2bsTf0yMGsWfCcG0as9fnSI2dSUVCaAC6Z7McAEA7+5C1R3SEHMuWnzhe+cBTzdrfoj+3OAYWk3UmXnvZp6sX5mjJy8L039737ejmQ0fMeWoIc8o5Mz3/6UOHrJ9kwZruA/u7RfPW4vxzKL0sBqagHsAwF1F4DWjtMLP2zKweIZIiHlgTQufyvrdZpkPpYAiWp8WL5uQn2lTWSp5xlKgoB3N1Dmb3r9LynJoqAiJISVwsk6D4psfGLLZvia/kD23R6EZqZnyb0x5YedVPh3/SHkATK6EKQ2T0ERKYU2LuGg8Mz4bnFtBmQJoBLKPvJ3LLeLPpyIFPef2HmT59CW/CK9iBCFzkAL71RRBzjBEElhFC7N68f+bd32Zv7TDkEY0SvY0rBzCcOLn7+iJopQ8YC0R30XyrcX0N6qHYCGM2ryaKeqzTL51c0BIBxljyeDBAREjA9SQ6E8RHiditf4ieQNpuB0ZYQaO/4rPfshBzIWBt6kcgUA3JkZu+YNZoLTs6Zsor21C9ZCVF8qivht0saCmtMewmt49bmcBP6F72jM83MT1IPAKnZYBUAUAo9Uwmny5ldw4AIoc7dtyU4NpOKgtIEsOayH6zLfvRMmXJ25cD4zEeeipaTrNLjs5oDIq+I/rbngEtqExR9zBY8Z8/owA/f1PuW7YDIvhZ5ixUv/OPxub95LjyzABkZTTVfLPSvBr0vTU9giQLKhZMlPVsB0ehh2c5XH1vzZztwj/V/Ex0g2vE/Hdj/+k8WLRagjec5dASEpvL8VHhmgfocZ2OvCTWExlrfk927jrJW8NICexodWR06SxKDNqj+E8AdE6bGOlD/oq74rKP/dK0l08L8QBu3iaaGsC3UVFnPVpxtA2AYBGXv2lj4/BFWBtJ2QJoA1qzxq9m5oSr7QUeCryZ+/3EwpmbRvlqPT0IAaMgBF9rkgBWhf/e0T6hBUO8DOwd+4AZ7Q68phyiQHPIOT8//7fPlh15kigwtOhb+3UP/ywL62FYGKgazcixXnQTu8gTQsky9Dbg3LZLEJbhMpoMQ280ZtJsWxoSuQOxhMNqErKbL3uFpVsYayVHOYk+hLTK7huX6Hl3w1VQJLdFQ3VMb6j+hMMcYNw/LoP+S4rMJ/VtGDRqH5rBdQ7h2JEJHBOcLZAl3x6ApBZS3rWv6Ko++lOJ/mgDWTPYTNX4jBR4RzHx0vzpfQDtJ8r8C6gabc8DWNueAFbV8u6F9oq99Ta41+N59vW/Zbioh+5oykj018/FnFz9/RM9VsNdZA1hfAYxfNOh32ReoNYHFYNYazanqCWAVCSAOwUkC0AR0rjcMaJn2b6v6M5H9b/o1m0Z/CdCWwOAdn60cnJADGWt9DzLocmiN5rI3jKnpsposocCqQIg6U/+JS4kxuTcg2jM/E8W2Xd8GZ9DGvko7ZomBbKEmSmLAlaM5Uw6dPSPW+nzp4bQhnCaAtaD+AXHw/bfIsTxXlMhZ03/ytPfkecjZa4D+8XPAhTZc0JobRVC0sUtVGf8NvXrRR0uQKyoHxqf/8LvhS4vgSrA72u0uC9QrAPPV4n43WM/t76iMGMxYIzk1UWruAUD7Ma5krE/+8Y0OEK38Tx0uW8r/OP/TchrA1tGtxI2PGJsidgSHxntuUk2XnG2DlLHYVwCQ3Ttmjeb8k7McaLJF436uNtO8yU6f2OxvgbHZ4wj9d7WiP7adEWvH/GC7FfPsHZuz1+flYMYsBvZ1I8ELU+G5QtoMSBPAxc58Df3M7ZnbN5hFT/S55acvRLKfbpc7dgnfooULOl9oJkPXCv3LISAMvf+2vrfvAgQONWWsqPAvfPk4AyzZt10M9F8K3F8W7rsKriKsNmIga41k1VRJz3pLMlDsaAXaNK2FjWkAYUnVg0kJIKFhULtn5/If24p/Wlij2jeoYWgABaIl1GS58sy4HMpY6/LAwIG2xvLZm9er2Urw0gLZMjnTQGM5j5AsG22F8uhibkF/kVjOJ/rQNYtBm1fZRNcSgdK6ELg7h4EQQpN/y1Zv/7iaKqc5IE0Aqyd/3L2j/T+4Rxd86nH8I9PTf/jkCmQ/XaI/JvUDcu16witBf2xZ3FEMnN3DA/9iX3bvmCkGiEgZq/LM+PQffjc8twiuWEZCtwbQv0L8XjXic8dbqxRQxhrJqcmSnvOWTgAY9+gHBEzW+7fKe+JLt+q8OcEy+p8l/qdRQUTJP64qtcS2lqLNUs7GqjxyMfEOTaqpkrt9kBxhPEWudHcMoyPD84usDNaM5LADrY+AIkkXhO0Vn821P7RLHtjpvBV7iRrPKCiFnvfVvOfuGuZAo2vJsVz5W6cT9h6nkSaArqj/HQMjv/xaDnQ0/1hz++mu8ds9dYNJPeGEfkB70h+7o3185d68YeRf3y6Hc6YQUN5GhOk/e7rwj7XCf9Wd3hVA/2WcC2vAEW5GHG3EQMYayampeALgJjk/JmxNSRorawH3xh1Y0LAHItH+oaX1mnBx2/K/5YdS0vmgdq5FQWqqXD4wIYeyzrX9xlMAkLl+VPRnglOzHGiyBHKnea4GXSYlmT1gTfMT1f6Tjejfxg4PEZMNRJN6AI0XAxCiLfVMWQ5m7NG8Kfr2jkFrY0/poRfTZkCaAFZF/f/ELXIsH+05mf7IU/6zE8kzX93yNNjVpi1s4YLazQl3T/tUQgAYev+tfQ/s4lCzr0Sf4x2dnvvrg/5zk5CzOs12XTbov3h6J373BnKG40U9QJ0CysihjJoq63mvKgPlNj2A+B2xvQRo6TLCREIcmxMGJs4VU/00QG3mipM1QrjUPGi8oMXzh2zBgfZPzJrQ2Bt70RK6FFgjuey+DXqmHJ5dQEe2VWfiUpO53R6YBvSPan/EFhlP0mO2ThhAkjNoEz0lqlvMkMg/MWutz8uhrCkE9u7htBmQJoA1ov5zNvOlRP8EbWg0I1ZM9g3tAv1REhQDZ+fwwI/UaB9CysjKM+Mzf/KUni5Du37GSncGXEwZvzrQb9cE5hbahxPnAFj0Z+RwLQEQtV7WsMe89VyA2AroMfjCBNOFbst/jH2zVgi3lv+NS4ATyB9sJM2xIe2gRED0Dk+rec/ZNkiONL4iW7o7h9AV4fkCGABJzevg220JbskxyV1fSM6LTbxPp9q/Ff2bjiPa6FLgbh8CAFAm/5atftoMSBPAy0r9r3BYLCEHdKkNbakl5yruLRtGfuYOOZIzizXa56P7C/94HGwBTnupz7KF/xqW/Gs4IcAdb+EYI69Z9LtyMKumS3rerzaBm6CVW/zXWuekkJoWyNQQKl7DYoKjA7R4hWLTVvfGQYGmJkETOFJS77dZRNS66RdFRqrpcuXZC3Io61zTbyohIGSuG5ED2crhKQgNWiIu7kzwCqVW9I9q/94G9G+v6VxmbWQHTwjCVgMVtISeq+h5z901BIEm15JjuVLaDEgTwBVE/XfD2gOG54sr0IY2cQKKQVDvA7v6v/d6ADSlUPY53rGZiPbBnAXYkfZZJbZ3geirWOGyemqIkzNB1APod8VQVk2VzYJfFcI3Xo3N6F9rcnJTom1oSzYParUbAE7oE7Qx6O9Q/hO2bJ3EzobP2HQLA0qK6CAOtL2xFwSZYmiv77E39epFX816GPWHEvfAJKyTrDM/harTQ5OxaLfo3ywtxaaZA8JkB1YGlKRmytbQUjNAbugpPfRiahOUJoDlDX8Gf3yfHMuzr0TWmvrIk8Gzk91S/2uF/g05oDttKDajGzAPve/W3jdvN54CZmsoU94/PvNHT+qZjrQPrm7j/Eqg/9KBfkL5j3E8b5hjUkz9GTmQVTO1BMAtVm71fia3sEDNgB7j3KnG/9QljJjcLUjgf5LL/ybtf8yRFBsX/hJ22vfStOwlfkIRiIDekRk9X8nsGUFHmHIoh7OZPWNqqhSOF8i1MA4bCbZx0QO3on/rjuIO7qFtlgdgEu2TuKm4fuKSwj85J8eqzQB397B/ZEadT63i0gTQkfrvefv2nrft1HMVytmV/RcKXzy2xtT/iu5IkDAf0Nk3NDJ4YBh6/23Zm9ermTLZApkXv3xs/nNHAABc2Yn2WT3n8zKaxMXRP/YQ9Vu46RYAQDAs+hzZn1GzZbPoN8wBMAAjMFZBkhtdP6Gx5G9qCcQYoNjAV/I24LYJoOnK5PIfG8p/aOT6Man8xxYPifi/CUVGhhOl8FxB9DnWSM6UQyDMXDeipstqooTVrTIda//dibU/Jst4IMl9OslxqAH9RcuaYmpGf4wyhDKmFDjX9kcZPHvXxsLnjrJmwBTt0gTQhvwZfN8tphKiK8FTk3/wRIMi+xJR/53PDYTL5IAm9PcVudbgj9+SvXm9nvdEr4MAMx97pvRPp8AVIHDFtM9FFv7dAPpamkK3b/zGs3jUBO51Zb+rZipmMaKAmu+DzbU/NgN6VfGCSy2CZl9PbDDWj7c9oaVaX6L4MHkct9kJp76xIKk5IbDp2IFJ+78avsWAjtSzlcrzU9Zo3rmmjz0FCJnrR9RcRU2WUIqlip6aHp+dXcP2unbMT/tBX2wvDG2ymgBYtvBfemQGtISaqaAl3G1DphxS3pYbe8sPp0RQmgA6kD8beznUaHjmLw6oc4vJ6vjLhv6dtKGNNuvRCt+C7+xdN/pzd9vre00xEL22d2xm7hMH/eensN9dJe2zOmjHlUD/xU8Dc9e8UB3QtRG9jhhw9WyUABJAARmhdVdbwmQvxot3bOJ8sPECSJwTTi7YG7u/iex/7dvthP+45DqFLbt/W54MRhabyOBFLYENvUAImjM3jFojOe/4DALXiCZs2Ooeof94wTs2s+TyljAf0LJ3rIMwlOLS0CWtZ/IbrHUyABAdqabK1GNbg1nja3fXkH84JYLSBNCB/Jkpy6HcwpeOlr92Cnu6M/xZNfXf/bAYLeMVgQJ50XduXj/y/ttAEleU6HfKz05USf+ctWLapxM0d1H1r3HJv6I7xMp/Tir/o8fTLHod2efqOc8U/MSz0RKYMLauemn+zyWIo4a1WfFucCL/kzAfkGS3AJjc+4Xler9NmNuyeLL5QRjAIgDwjs6YRS9z3TAAQGCsDT1yKOsdmcEIi+vdkVb0pzYWb4jYahyNLfu/sA3p35n2oUY7jbpASJngXCGzexglsuHs3SkRlCaAduRPOaAex3t+cv5ThzAjePVWzwhrPi6Q7BWBQDX037d+5CdvY8Psa9HvlA+Mz/zp0yARHLka9F8dui+L0ivA/TXw/Wl/CgAwLHoc2euqOc8U/XolG78keUdjA+mPSWYMcbFW3O8eW5yi27D/TeU/NJL72Dr5hQ0MVavyB9uQP5i0B6b2hchZ4XgpnCpnrhsGRFNR9roeOZLzjs4gcK1rUuv6NqF/QiqK90Y6+oA2bYCh5B01bbWhTS1iQaCMLvru9kEONOWslAhKE0Ai+dPDoQHNs399UI8X6rsy1oD8WathsUTfUCIoBFX018zKiH63/Mz4zJ89DQKh3RD8amifLjifl8Ukrlm6Dw3zwNgmGRgWeUf0Onq+YgoBEFZfqPhimMSNvtC0L7eB8GnssjaJQbGlqdvK/ncs/7FB6tMw99vwJDEZ/akN9Y8ArcY+EVo7Qk2WwplKZvcQCjIVba/rkcNZ7+gMGgZCZ2es61ut02P0TuKgb5cbYLANR9TwiWihfVpaxAiIAvVsRfRnrKGM8bV73ZD/QkoEpQmgifyZLYvezMKXjlS+dQb73NXqPteO+m+rDY2fA+zw9Lx709jIT97G2oABysjK/gszf/7MMui/GtrnkkL/qnC/CeixBee5aRQgxg5pprwlel09XzsBcGOTgJf6uDUKCFu0/9jollNLAPHzQVwOFLfr7Kz+xKTyv/Pcb2NvoFlCWveHoJYljg3yocZhMQZ0pJooqemys22QHGHKob0uL4eywYsL7o6BWu0/C9i4HY9wmWXxSU5KSI0EkWg8MRB2HKNrbBI0XoCI4fmCs30QLcGas3dvKnz+CKtXOxEkXu3kD7O9Y3DwfTebSoi2NKVg9uMHL0L2s6bUf7tzQ30+IGfbm3tpMDvwfXtQCjCMEqc/tr/w5eNg0WrQf6X4vZbQvyZzYZxc0NWRPf5dYyjviLyjFzxTDBooIAbgGGYxNKh6lp4DtTZ7GwayEiYAMPZl3Pszof3bXDInTn41DQZSs0toskYokfoXLehfY/nREmrOKz83IQez9lhelwI5lKWMRCQ9U/aOzcY2PsZPIRzxUUmCH2xtFCcu/u3AEXUaCW7lhQSxr9CV9jX9XAmpx5bre8oPv/gq94egVzsFxND7rl2YtYCZbDH7yYO84CfvBlnd+sFLMSzG1eKo/NjZ8HxRDmYrR2aAGS2a+ujT3lMXMCOBYO3QfzW9gLV0CuoM+p0Rv4HT5+a7GABjGhrF8STBsZyxdDtX0wwDsFlm50y7F6tJWgrYYICDSd1mbLPypekY1A36x9G2VSyELaO5DMCMluBAz3/pqHd8Bi1ReWFKzXuUtfyTc6xr/QCGpS3zzM12qq20T6K/UILHXEdhaHTy6Jweonzgyspzk+HZBcpYpqTyb97q3DDChpEwPQG8KnOfAfem0d537TalgLJ2Zf/5wheOQkaumep/bX3imhSfxdC9aWzg+28whSA4u8ChWfjCEX//OPYnkVdd7gzofvMMXjz0X4J2AMMKdsIYpqxNPY5Z9E0pSKCPMNGbptmCLf4FYpwRahSA1qt/TLB5aF0ajI08fgP7v8TqtPVVbh4PbkL/OinUkiGasZVrE2fMKAg0B2cW0ZV6zpN9rrtjUPa5/ul5jF7SulsGN3awq6elxHNAK0HUKU+0dJKx2aC7KZfE0wkiB9qUA+eaAQRGSWI0V3nkDGhOE8CrrvcLgJizRn/1dSAQEbnoT/2vJ5tPspeD+l8N+tc1PyhIjuU41OF4iT2l5z02ZnmviIukfS419K+uDVxv/y79nPgOgJbyXzPlbJGzzaJnSkFyP7BpOXCzUrNxCUx9sRfWztZNC0wovmUlaYwg1ipIyBN1OpuS2H9qszkSm0cZGmQ/7Zx5llY5wlJ7HBAJna39iChztrt9kD1lDeXEQCY4NQcMGM2IcVySz80u0C3uFMu5QbT3AsIuCv/GwwHaQs94KMne3GsKQWbPiC743nOTSK/ShQH0qmX/gTn/hmtFv8sVJXqcwrfP8oKHNq0ZIXjp0Z+VMdqgwPJ3z6mJonv9SObW9cAAhlt1cmtA+1xqf9BV4j4sYw7KTYeDxp5wnQLixpnhCA5MjDeK+gscY4i4yWkutnUAkhQEXNtLQ8necI0o3OR0hk3qlwb2H1scq5sWSdb/g9oqghKWCSPG0R+Yna0D1kjWzPvlJ84Fp+dQCrPgOxt6e+/ZSoxgoMGwdKnlHj0ItxgBxcp5XH79S+Pxi5bbIdzqmILAgBnhHZ8xZYWOUHNe77uvI0eyMYDpCeDV1/vlQFPWqgr/re6E/6sjf9bEJw4RCr5zc6T4NMxMkqb/bL+3/4Ka98gVXe+UXxX6wxVgEtcB9BNN/5dgBcFE3H2NwTdMGUvkHV0IuBwCxi5AbJbW1KdkoVUws6R8b6jNm7YkxiZtE2j9xqWS2L5L3ED+YMsIcV1m2iQtrSs766mldXyBkvzdIIb+2wbkSFZPloNTc6A4PFuQva7sd6EUysGs1Z8JXlpARqp7RWDjIYkgWRfUMiPdavOJCR4YMQYpgfHHhAHj2qvKvjbFwN4yyMrIfleu7yk/9CrtBr8qEwAiMAz8+D5rcx/7ilw584mD+nwBXdm6EOqyUv8d74iIECh377qR99f0/hlr+mP7vf3j2O+CMQleEWJFaL5y2mdNbIIQ4OLHwrBerkIVxw2DpyAwEBoINWiDroWCUCASoSAEpKxFrjTlEHyDAjESlROBZggNGK7+r4qSDAxAhNjiARdfZltnihqSQSx1UCOsY3PztnlkN5YGkqWf7Ypl0SwtjZFC2NR2xkR3T6797g3oP49IwhJIaM4XZV8GcxaUQ9GfcQayerLE0LgPh2vnlYYXqgPL3wz9jRbQ1LEh3GZuoPExSZKe8+RoTg66pqzc64crT15Qk6VXYQ6Qr0LSiw27N426N46agk9Zu/zU+eDINObstr3TS0EHrbz2Z6XBtYbeu48ZONCi3y0/dc47MIE9NmsDhGC4/NR5ALC39ANA+enzYDiB2sa1K/wvxhx09S8dNNAUygACBBpCA8zgWpS1WBsUmLl9EyCwZtSGAd2tA8zMgQZlWBkwHM6U1WTJ2dhLu4Y51KCBDSOBWvBMIYgklShQF31TCEAIBoZAMzAQoCXA1CZOkSPimxkQuUbxcMIC4eV/xzaTX9BmTzq0Qf+mzezYSgph87Bx/SWtJ7w6+m8fkMNV9CckkoSS0IA/X7aOzw2NbTOkWXNlwLGu6eXj8+hKrXSMF8Pq0YpqaY1boRmh1dsHWgYLOJHz4QblKLddJVbzLyIk9p6ftIaziACG+39s39R//iYHGl5lO2Pkq673awCz1uBP3crKoCXMgjf7yeeAiGGNxr5WTf13Zn60AYah9+5D1zLlQPS75WcuzPzFAXRE1aqaYfkcsFa0z8VYQ+NF4H7986wMAEAlBATsdyE09rZB+9p+LgXW5j5nU5/xQmCgjMXKgDIcGg61KQUQGhDEUY8kwg+Oky2MCGxY9Lqyz63/RMvk2TBKAoRwuhwhZjheBARWhssh2IQSgUV1sXCC6AiXKH1unVLGJsCH1kmxhnmupBYCttF9tivw48YVTacKQjAQq/0HreGMqqI/kkVCCBWEfesHb/2h12+6adv6PVsVKq302UOnxq85f6T43XCyJB2pQ2Wwxv/HAb1KsjU9eQSMWXBgfAijsf3OiYx/y2K1pEyJdYmqLcJzhcoLU9lb1ulFP3fvNd73Xb/wyYMoiLV5dalhXnVzv+/Y2f9DN+gFT/S58587XPiHIwn7Xl526j/+blYMzJG/v56viH636vMjsNnCDCGiLLK3brC39Aen58tPn2+7Q2bt0f+iob/D7Jtm0Ay+AgDsc9Gm3L714MrcvnWIiI5ER4BhU1HshWCAlWFlWBsIDSvDoUYANsCBZqU50GBATRSD8wU5lBU9DgcaDLMxYJgVL9lCRKmCCASiIHQFWgIlGWXIkXrB00VfLfh6tszM7Gu0CS0Bkpq5b6w3AAAo2jFQJ6bbiETb7fyChHXwS7U8N7pKtN7eTApxC+9fn4FgZ/ugNZxVE+Xg1BwhkhRCCB3q3W/Y98afe08232tAKQiju9pgG+Azp0594/c+XXxxFm2ptOKoQqGGZgkQAcXktvFaHtsx/knHgqXCnxNOh+2YotoRB23R99btaAsANAX/3E993hSCV9Uh4NWUAKIPWFau/9B9mLcBgAN14UMPcTkEiZeK/b/oe0Wf4sEfuyV783o1V5F9TvngRA39k7RrVCXBG3IAQRvbE1wj2ucSQH8d9w1DJQTXol4nd/N6zIjczRvQIupxAMCUQ9CGlQFA0AYIUVCE+Hre41BXDwGM4blFdaHA0XHKGAiZI3DSJkqxbKoiHzmQidXXjJZAWyDV0q1FKAgtgRahKyljMTMSqrmKmq/oBS+8UDSBRgloSRAUZ/KhaVUkJo3+1vMEtxg/UCLut6j7AZcGsrCxb8xJ6wGosRkbnVGqtX9WTZSDk7OIJKQgIUyov+c337vrzn0KlFIBEtUfxxiDiBIt5YVf+p2Pn3risHRtrRQAmLr2iWJzWwmHGETkBMsghiaDipZpYW7OJdyiNOXmjhFXVPbmscy+daYQyOHM7B8+Of/XB5FeRYcA+eoS/2jOv+FaMZrT8x5lrZk/P8gLPmRkglfwy4j+DUcW4tlyz3v25O7YGE4URa/jHZ2e+ZOnUSInoj/GuKCna1wQtusHrAT9V1f446oqEFGr94sBuJboc7KvvcbeOeRuHaCMBQSmrMAYUwqAES1CR7LWas4jRO/kXHh6ni1iX3uHJlnpOgHNvgJPLwFcaGg4Z43l1XRZT5fjZ6lwsrjUdzVMPQ712MCAEq2xfPR3QUkgiJUxlRAlgSOsDb3OzkHQYAIVnF0Izy8GF4qmEqJAtEXzeHlCQ7uFwqieFdpV/Rifb8AW9/8ah4+RG1qkYeXY7U3LvBpG29g42wet0by6UPRPziIiCSJBOlDXvfnmXXfu840XrV1sqD2IACDUgetm7vrJt4+/cEZ5AQkypjYyXXdqi7NATeAO9emB5VSeTQeF1rUNCYV/7F6G0RGVF6blSM4azZpi0Pu91y3+3QvGV6+eQwC+uqSf2wdH/n+vAWZ0Le+Fyen//gRmJa9Gwn85hsWQkEuBc9O64R+7hZlREgqc/J/fCY7PYlYu41XXgQviNaR9LqLwb+NzB8pE9b7oc7I3jlVxP2ezNlxRVY8eS4BDphBwaILT88HpOUYs7z8Pmk1FQSWsIoIllmwbTG2NSVXaz6BY9LtyMKOmS3rer0Jt9C3TiMLMYGo8viuBmQYyciCDhPY1fehK0eOgK9gASkRJ6EjK2cBsvNA/PR8lA+OpKoNEyMzVvVqICbYNLTsmMblebpgCw2YxJUZvIUky1CpQgW3ZACCEFIKYgaM3EDZu0qz9ws6OQWs0p8aL/rFZBERBAgkRe0f6f/iP/720bWbdgVfUWudFz3e/+uBDf/B5aVtKK8PMorYoAWpm/bGmSKOxT1IPg1tsghKavTEfV2phRzG+16H2EQu1vb6n5w3XGl9T3ir90+nJDz8UlVDpCQCuPtsfylq64CPw4tdPVYmR1bD/l3xYDAm5Etq7hiOTZ1AM2kx97EBwdAbz1vKCJa7K+JbOAdWeMLS1wL2cNkGt0M8AlRCUoZFc7nXX2DtiuO8pUwxAIPU4puxzaLwTs+FLi8FLi8HpeaM0RHO8kX03IuTt2gwXg6khOOLSLfUxrmgmwETJsrrbJOEZxlgLVgYQ9HRZT5WAMDgzDxY51/ajK53tg+BIytlIaMoBSqKslbtzU/bWDVwO/ZOzwdkF7/iMMYaqZk2JQvgm+q+J/GmzMgyaxp4RAIQUCFian+oZXrd3+3WHz5xgxLJXhkoRhEQnQ4IsaSEACUIiBjbGMIOzc9AezYfjRf/EbFW0ykCWCAqVHffty9m9ZVOkjn5ZQgiPK7vefPPBx55ZePJsJLHl+lkmagYsKUQBeTlr6Pa5IWlTZixlckuLmxv6xuiIYKIYjBftdXlTCvP3b1v83GHv4GS0JiRNAFfRypedg+7eUV3wKWd7hyaD56cw0wWSvkzUPxgGQX0P7AJBpuRZI7m5v3/Bf/I8DmWSCcpEzG3iggDKT18AA9C6/hbXiPZZEfRjdTcvVBQAuDeMOdsHs/vWyZEch7qK+xKpxzFeaOb94uNnvWMz4ZkFExooBmALkAQE0Ossyf+h8YtWT7cOi4Ljo7wYn/KNV6o1kCKBCKwZjKo8PwUCvWMzYAt364C9uc/a2EOuBEJTCpCQclb+7k189yb/xFxwdr5yZErNeehYGOUVZkRInDsDbPO6JawmI1gifVBKWSoXgOHH3/1jP/o9P/yGfXcdOPGCY9nPnnj+8ItHLcv5u4e/NF9cvDA7ZVirwIcwBCmFm8nsjHZ7Fb0Ts1UoZUBENsbtzW6+ZbtGhbh8TWTAuGBvum1H4dS0nq2ArImBKNZmaEJqgmWGe6klGUDrBFx7zifRKJQRALyjM/a6fPRH7v/Rm8b/49fTHsDVFr3v3FV9Kxhe/MYpqNtXXWSxfymof0T2wqGfvN29blgveLLPLT15vvjN09jvdIv+CA3a0OYcgA05YE2MIlbUPY4+lspAoChrWbuHet641d01jBaZUmgW/SXcX/CLj531js0Ep+e5FIAgkASE2OfUerZcNfNq58HQOivM3GIa2uZaTLLwjL6IPJcQAAkdBEJWGrQpHxivHJ4SecfZPmBvGbA391HGBgRTDhnJ2TGYuWEk99rN5f3j5WcndNFn31DWrh5T4goXqipimsWhmKQRijWWiTBUyl+cec0d9/349/zzf/2u90YX3r77JgDYu+266D9/+V/8W8/3v3vkAAIcPHn47PTEXGHuwflnnLG+8VNnw+OzVdGRqSYXNsYd7Fl3w7UhhN0kAGa2hTOyfvTkjSPhCzPeZAEtqhX63DA4vbSgOEnS2sYZAlr6us2mnq3X1C9r+Isz2jKcLAeTJXssrwtB9q6N7t7RV8khQL6ayv+xyPXTe75N+b+GEv6LoIMi6t+9eX32pnV60acexzs6XZX9SARe4TOq5gAoP30hOQeslU1Q9zmSEJQBL6TBTP7N23K3b6RelyTpUgAAImcbZcyC14z7FkHOrs4TAbBuMXdDaDZzrjP+bSG+CyYNod3LtPTNiEoiBETMWABgykHp6fOVQ1PUa7s7h5wtA/a1fSIrTWi0r8mRvW/cmr97c3i+UHz8rH96zgCQay39PoT1HNDWHZqbreWiMWavXLx289bvueu9/+Unf3Wkf0BrDQhE1ekHZjaGAdC1HFc6b739XgC4//Z7ASAMwDOV//yp//77n3+kJzugwNSmoGs/wrAOlMhI7q5DygA6UEjk7hz2Z0oGaz0HQqwxSw2mPbycS0Sb6YeEs0LTNZyUIRqXR3pHZu3RfJScXj2HAPlqKv+j1hAsfv1kcvl/qez+ccXU/+7h4ffdanyFEkHphS8fB8Poiq6WlEGSSU5iDmBM4ILW3CaohZKCYkCDmdybtuXv3iwHM8ZTEGijjeh1ODSVI1OFb50Ozy6YVtzvXI4xJJgCLYka27iHGuBVCD4aMgLHKIx6txkpawODLgal77xUeXaC8lbmpnXZWzdYQxnWrEshSnK2DTrbBv3Ts8UnzvmnZgGAMpJNo+Qd25g3EtTV/QiAREprFQQ7rt3xmd/6s5t27GEGpbUUomn7Y3TYUIqNAW3YaKO01lorpQbyveutQRK2IQDd/BMZQIcKMl2/SMyMzKGWI/nc7RsWv/tSVU2LjQcdbFP4txH2NK907YLzST4cLLFAjBaFE8VgsmSvy+nFV9EhQLxKyv++H9hjyiG5svL0heLXToBrXRLp58Wr/hkAYPBf7JMjOfaUyFjTH93vPzeV3PhdkekQAQCGFwqUqfkFXajulL8cNkFRxVcOwBK9b9058AM3ZG9aB4imHKIgyll6wS8+frbwzZOL/3hMz1Q4auoKakPcd5NyeJmrDZMjKSNNOWRfL9MDx0aXN4zNbS1Zni3p1uvSeyJER0YGZP6pOf/YjF7w2bC1Lo8WcUWxZmssl71xzN7Ub4p+cKFAtoisihKWJmLD9sRIMktEzOyr0BHy//nZ//Jn/9d/2zS6PlSaCAU1t2qNqVmgMgIgG6hNQ4A2RhBWQu/T3/4ixpvzAIgobasyV+zfOLR5x47A+MsuUUHAUAWP/8OD2kKjWQ5mVNE3Cx7aorW1nmz702wNDcubP1OrpSgkjIA1rQ+rGYWyp+z1eQAgR4pBt/j1U4hXuTuQfPWU/0jIgZr91KHmucE1LP8vmgXiihr6qSr1L/rc8v4L3rMTF4f+8XMAgMHy/guAYF/bHRe0FoU/CuJKCADu9aP5N23N3DBqiqFe9NEWotdRs5XFfzpZeuIlM1MGKcC1qhrWriovTmh7AHR/vONurkBMfn2w07mgoZ9PCBLJsU05LDx2Bp8852wbzN+1ydk2iAJNRQGAs2PQ3tRbfOJs+cC4XvAoY8WsmJtboLjE+YggDEwY/tg7fvQ/vvdnr9+yHRiUNlKIVqI+hv7ADFqzMVprbYzRWisVGm0XKyWjNdqCGZbM4BDYGBT00oGTN3/Pvcv2ANgYl7Jnjh2d3n82e9sGRjbG9Lz2msIjL4ZTJXQkELf1+2zahJPkEdQ8D5yoBWp12m7yn2gikRwRni94p+Yz1w3rRT9712b3pjHv2Ymr+xAgX13s/wtTUAnRIma4WOnnmpM/iOwr95YY9X94auZj+5fcflY51IHNOYCxygU15YBLYRSBCMbwvOfcMNrzpq3urmEA0LMVdGQD9M9WwJXQ4zRoeDr/pk1gy10AfGKXmOtm/9h1Qqj9ngyMrX7+8WcW6+vWZhFEzmZA78Ssf2rW3T6Uv2uzs30AEEwpRMLeN23P3rqhcmC8+PhZroSYseL0UnxWTAih2fiLc3v33Pb//sKHX3vjXY5NYWhIoEzSaC6H/spoEwRhX6Y/62ZDEyISMIOIxhZYG2Nl7JOPPX/i6ee23rInUD5Jakv9GPBD/6nPPFw5t4iOdG8bYzYoMHPjqPr2i0ANvj3YtGeNsJPAn1qGgaGd5w93B/24NBdmkZqpcJSwCft/5KbxZ78GqR30K932Wa7Lc6jRotm/PqjHi+iIZcQ/ayP9XKHhT2jAtcb+zV3M0RuYZ//6OT1dSXi2F2M6FOeCspZ9bT9lrXA8iQu6SPSPqjZfU97Ov2nrwPftsdf3mLICYJF39KK/+M1Tc5953j84wQzgyuYW7rIO09gFRx9f51u3zIuBPrmSXMtUQvYVYGd1E8b8qGMsUESF1P1tai3NJaYbqUoTUcP+QpQCLdLTlcqhyeD8osjZ1kgWJZlKSLbI7BqW63tMKVBzXnSEinvFCSEIqVKcl07md3/2Nz70U//xll172KAxRggSSeTMsuivlGJgz/NHh4Y+88SXZhbnJIlo6T1wbY0AIgC89PSJve++y5XZUPmIzQmQjWGGATn8+Oe/duCzj2YGc/5sifodOZw1obHH8swQnJlHRzZP6jYxM4mrgMWyvv+IRM09ZMLWBQMJLkMAKEkXfGswI/tcU1bOtoHKUxfURPEqtokWV3f57+wZ7vve60w5pJztPT9V+NKxtRH/rHn5D4CChn7kJmtjL4daZKypj+4Puqf+u0d/bMkBbfsBuDKH/ybGXzEExt23buT9t2X3ruNAG99EhHsy9F/ksjBsFfXH0kDiK2aiBCBNRVV9gJdNAE3LICm2JzJutU8N+4GXXIAiGIrt5EIpUIpwulx5fjI4VxB5xxrOIoAuBdZILnPTOmsoG5ye40BHXqSRwN8LKkqrB1771t94/3/8qXf/SE+mNwyNEEiElFSUd4X+zFppY0zZr/zlt/626JWklDE7nepzFpYM/XDi6Nme4f6RdRs1agA2WjMDMyORgxmD5vHPfO3Zf3gcCIxhRvbPFeRoTg5lTGissbwuh2bRQ0tgnN2KYzS17IYkQmo1gOsI/bAC6AcEjGwqNLOvnc19rJhcIYazpW+e6qo0SRPAlbf0EfJvvNa9YZQ9hZJmP3VIT5XQvgTl/0WeGATCYtDz1h29b96mF3zKWJUDFwpfOYE5i5nXbNsMtOpJMByPnQMuxPaIrdQmCFsK/4wc/NF9fW/bAYimGFDWQkdUDkxMf/Qp/9DkiqH/UlicxBPAsk1gaFyfWzsBNCSA+hdUG0aleAKgpi4l1je8WwIlhbPlysFxNVtxtg6IXod9xaGxxvLZm9frOS+cLBKRAQ5Ki9s27filH/23f/yr//XGbbsqFQ2EUlC0K2XV6K+U0lr7gd+X6TkxfvqZ08+6lsM1B//q708AhknS3IuTp75ziMn0bRi0XTdDOYtsQTKsBBdeePHBP/78gX94FAgMgDEaEI0xxlf2Nf1ICJZwNvb6J+fAmOrLJSih2RuTCWEc2BNdgKpHLuiwDTg5bdSgf0lPK1AXAjmYkf0uB1oMZwqfP2I8BZj2AF5RFkesGbNW9q5NphRQbiXa/0vhn4Qdvf4ryr5hpOcNW8OZCtlkSuHsp58Hiy6C+seutKECwLT2A2DZ9eidCn/NECj3pnWDP3gjZS1TUYAgh7LlQxPFfzrlHZ8BIszZvKym82Je5O6LNY43BnCNRv94ia7hRkSLz5HFE23kl+xIAPYOTwXnFrM3r8/ftYlcaUoBOXLgPXtyR2cnvvTcUG7gNXe/+f/9hf9728aNlYphANsS1aRz0eivlArD0CjTl+sBo5FwaQQaq/83wKCNzDrKVw9/9EtP/d1DG2/cun7ntRqUVvrYN59dnJ0PvTAzkNehNqwBwRBgRobni96Rmext600lJNfK3bWp+MiLYItOjVwCbN2K3PR+a+0GY9Ka5TY3tpsM8E7NW2N5Viz63Z537p7/xLNXq0WovJqNP9+0Ra7L63mP7K61/6uY/FrVsFjDrlXm3jdsQ1twKQSHZj/9LJcDcCUwX1rLubouaCkHYPnpCwm+oV2ifyUEQUPvuzWzd4xDY0qh6LGNp+b/4fDig6ehoiBrQc2FbG2WhcWnc5cd7k2cEoDVGktBzEQz/jRoafVV0jkGY0vToWHnV2QI4Uj21eI3TwUvLeRfe21m56AuBqQBd/Tu/MnX/+nNv3zvjbcHIRRL2pJCCFhD9FdKGcNe4A3m+oXlmKq1eC1XmSr9xcBaKRQks47v+ccffe7IQwei71kZm6SwcnYYhAzMCCyqGY5y0js6bW3osdfnTaCda/u9k3PhhQLaEpibHfwxyQAu0e6taRIwcf9dZyuIZu8NRFuGU6VwqmSN5Ew57H3PdYufP3y17gkQV+vaL+qxh37iFgCkjKwcnCj+43HMtDAql4f9xw6acoJAuzeM9tx7rSmH0VMtfO04uHK1uqOVL5tc6gfYNS6ouNQP6LSDt3EYpxw4O4cH/vne7A1jphQAgOzPVA5Pz3/m+fK3z4ArwRbAvDZsT+KVySPBLa4PGGsCO3UKqKUJzE2uO9hcy0fsT7wBQLUGAFCNAsLqfvZ6+7fWDKje2Piwdf9+kbXUVNk7NmNCk7lmILBMr3b/6s3/+XXbbiqUQgS0rE7oz8zMWM8BXaJ/NAwGgET0xQPfNFH9H1vEuLRQixAAokROtiUdWziWcCxAMGyMMYwABEyx37dqna2ca/oi2kdk7eClxQa9P8Y5nzZLg6NXVlBzN7gd4ZPE9beslMHGp4GgmQNtb+yJWDhTCLznJpEImK+6DblXJfuPkLlzoxjNcaBQCu/IDIR6+d/1Epf/S9aNiICERGgYs9bAO65jXwOiKQRzn3keLJFQwyKs5bACtswHIJafvhC8OG9f25+9df2Sj2Y3hb8B9pS7b/3IT9/h7hjSBV/kbESc/4fD0x972j82g/2ZqgjyYqB/RRvkocOxAGPfr5lFM3b7yN2cLRpgh1ufNtZ/F6pvnF86IVQJzIwFiKWHzox/6mn3nPrLN/6nuwavWygElpRSULQavRX9jWGlNAAaw1qvEP21VlqFYVAulxl5SdcU9asFAgEjskBGMMAGjUFWRisdaq20UYarE2YssIr+hCCqpTq6Mjy/WDk6TTmLPWVt6slcP8KeAomJdDwggGgZ/qo9WoOJELWwQO2gn9oMhcUvZkZJesFjX6MkXQ573rELCVmbq68TIK9K22dgcPeMcGjQlnqmVHl6HC4T+98Wf+vFHSJXJx4FsjH933MdWdL4Cl0597kXwFPoCOiG/se1QP9Er4ioH7C/jVdEMu1zS2bvGPuaPSV6nMrR6cLXTvjPT0KvA1mrE3mKa/GyJw9/xVYbtrWDuLg/fKJ5JyNQzDc0Dv8NG96x2c0tZuxZPZ6T8N1wYBb/4u5fu2t090IhcGwbEail9jfGGMNSCiIkEp4furblBxxRQN2iv1JaaQ2ERIKEAgNcXWmJHJtFiJoWAhmADSBylECrr65o6JNjfeclASBg3q4cnrZGcnJd3pRV5vqRcLocThTREs1q/gT3t46GP50M4BCpDS+U2C0AREIOtH92IXPdiPGVHM461w97z00iIl9dhwC6Woe/sretN+WAXFF4+IyZLqJFl4X9X8ZNgAQgEUkhXJt97WwZcHcMclnJjB2cnPNfmCFHNsMZXppF881N88ZzwJY25wBsPGmVQ2fH0PBP35Hdt96UQgCgnFU+MD79kSf948sV/suW8ysr+ZdU+k1LP9ZgWwO3X9qV2NhJvrBlAXxTS6AR3QQJL6gMZvv//r//9evvvKuO/nXmBxGYWRujtSEiKQUzH3zh5P/+yN+86Xv+9e/9r086DoYqgv7u0F9rZi6Uijds2r1t3TV+GJCgKhsTFeNUm2ao63Yi6aSoXSCwemgQiIRYPUBg9VvRFsZQlw9PoyAAQIuy149UFVLYhrqhVlIIkyYAEqt+REHYIhgFQcmmEVRzo2BGicGZBVMKEABd0f9j+65KJejVeAIQ1PuuXQyARKYUlh57CRxrDfL2RZT/Sz0rRCElMPgLpZ71g/33brctt+IVg5mi/+SFaMsgGsMGqiYADKtfULPSnsFKvCJQIBcCZ+/YyPtuBUHRlgXQZvrP93sHJ8CWYIu2hT+uoc4KOzbZl/ujN7mH8oreDrVqnZsFiMhJa52xbnrcfnSu9i8hpBdUhnoG/u53/+r1+25fWGxC/9qidaLI8GH/s0e/9ej+z/7jw4cOHZ9fLGZc5/EP/5FtWb/w0z84O1sBYGNMZ/RXShljgiBwpPPwC0+cnjzr2HZMqUzVYbraIBtwrbrnOkxj/TSJdRYsWv6+tOqR0ZVqsui/OO9s7jOBluvy9jV94UuLIKk7rzeE5d3fMKnNiw12Gtyydafpr09kymEwXnB3DunFIHPXpsxt6ytPXbjKnCHk1ab+NEw5y9k2yBWFrvBemDaLHsouvB/WvPxvJH8IMar92RgrY9/zyz+y71++UeQsVDg/Nf/I//i7iefGM+t7w0pQtV7hSHDRpUARYU06xu20oXEuCAEBeTFw9q0b+fFbWLMp+7LPrdI+R6cxazNwp8J/DaAfV6j3XDmLeLFvxEasx6peCDE+URw7DsQYCSGl51WGegf+7nf/6vW33NGC/kC1knaxWHr6wNHPffnhj33yC4vFsptxstnM8OgQAmS0/sX/9AcA8As//YPj4wsAHBX4HdBfKaW06snk//H5by14C73Zfm10A2hWwbfufd2oc63KW2MmpnGX/zohxgCIpSfPWyM5tAiMyd2+cWGmwkp32gbTDP1Ya660dlcSFT6QoMsCaHtx9GeySM15rE2kF8jcsaHy1AXAq0oMJK+6xb+Qu+9azNum6BPIxa+dgNCALS5WdX6RCYMQCEgQIJAQ7/6Tn7vhDa8rwTwAgMXrrtnwfb/9bz4zHx757BNObzb0AsSqNI5x7bfNLHPHBG0olJ+5AKZ27jbMgXJvXT/83n2sDWu2RrKlpy7M/MV+0AZyNl9C6F/O/4G70IyalrG1uNpnWS85bLcgpgZaXJs2Yo6R5o0jSEvoj9hYxlZr/76Bv/udRPRnIhwfnzp4+NRXv/7Y1769/+jxs34YDvT3rhvLGmOMMVppACDCkaG+X/xPf8DM//4nf+jsuUlEiCN+K/oHYdDn9n7mmX/8+tFv9+T6tNZLpj2N8L1EqcchuD4XbVpGeRvBFy3BgfZOzmb3rTOlkFzpbBusPDeOkUdv686WJoOg1iUB9aofktS3yUR/S9WPzb8RCgrHi2q6bI1kdcHPv2X7wl8f0gve1aQHFVeZ+hOIhn7qVpRE7sWoPy969Le5lEEkElIYX33fJ35hzxtesxhM12cXlQlR4I3veO25/cdmjpyTGZu14UQe+aIXzXd7xya/oIwVXihErDMYGPqxm/vetoMDE5VPi185Pv+FIwAAjlxN4d8V0d9dN2BF/qGG0ZHkWMZLsoJASHZjrmtAWweAEau314UlkYcBNk6rUvxeNbUoAiAKIbzAG+oZ+LvfS679I2+9T/7tl//Dr/z/v/KFh2Yq3vBwfz6XYWO0MfH3OTMQYTbjfvZLD/b0ZN/y+tvnFwp1Iiix9geGxbD0Rw9/YqY8J0lwA/ov2R/VKPWI7ieo6oVis7iEQFT7pRqVPIhV9p9ITVfkYEb0OhCyNZJVcxVT9NESDY3w6KESuP7GDTmESdbQbbRAVaK/5QMb9TOa7CUMQ2DsjT0YamtDT3iu4EcNjKuFBRJXmfeDvWOg5y3bONCUtQvfOh0encGMvFjvh4tIGFVNAaGwpCr7u9955+t//gcqqkCWXCo0EI3RlnB6tw698PePAQCbRqxqmwDqnMIlGBYjAMRwvECZyCvCDs8tgoGhH781e8s6Uwyj9trMx58pPXgaHAkdDLO63xizukYwrlAyVJsDQFuS2yYBJJvBJTpA4BLWYMwGjhCQqltq6+5A1GAdgRTt8gUgFCQ8vzzUN9iO+cEaK3LHrTe87W33rts0Gmr93AsnkMiyrFaBCjMQYjab+dxXHrGlvH3fdeWyp2sRR39tdBiGg/m+//nQXzx47NEet0eDaV5CEB8EqONyNcPVNnzVob/VeqGeAmv2Jxwa42t3Sz9rQ7agjBWcXUAROzQ0QT+1Nn67hn5M2h9Qf38JbDcnjIJMoJ0NPWgJJOBQl75xCiE9AVyZ3p9EA/9qn1yfB8N6rjL/d4ejNXgvb/kffQyEJVXRu/l9b95y6w0B+02uXYhowGRHep795MN+oYLUKARtY8+DSBwEQBDp9paWhKzVsBgB8NKMGDqy7207s7es1/N+tNpp6i/2+wcnsM9tOyDTAb2XAfbuSv6LGg5gdC4iAVDd3qc+0oW4BNVL7m9IUP9nLDfUGqUESIIQ/cDbOLrxUx/+2BtuTeT9lyZVmXl0eOANr7v1+99535bN6148cfrMhelQKcexKVJlxns6QrDh8+OT3/c9r0+s/bXWoVKOtF+YPPGJpz6nagt7m2j3JeykBpu2JUNQgUuUUQsFhIQIDQcplKQXfWs4KwdcDrTsc9VsRS/6KCm2Y6f9pheCZOjH5J0wydBPieNjsUcmjIyErZGcqSh315D37ER4roDiKvEHpauu/TvA5ZDydvnpC2aiiPYq1J9r3S6OAbbyw7a6FUTth2xMTWexDG2FSBz4GzdvcZwMh4EuFjgMWCkiiuyC12BUuOZaU37qnH9i1t7YB4Cm4FNGIkIV/fP2itU+Fwn9DR1UXrF8Z20VosnPmpNGwGO1cJ3CQIig0S8XP/wzH3z6z795z947FgthK/o3lwuGQ6V7stmf/lff+80v/un//r1fvWHbZu1VyhW/dQuY7/s//M/ekM24vh+0or/Wmhi80P/QV/7neHFGCsnAMaYlVvjHNug2FNRYU4K2WjQ3Te3Gjd4QkdA7OgNh9bTh7hxqFmhic76p000Jk8DUJfTXCbok6G9ynGZGgcG5IiuDjGjLzJ0bkx1GIW0Cv9zy/8wdG6jHNoWAK6F3ZAaW1f5fSvFPsy6QARAiiIc25pRGG9Y19WfU02jTbhJC6kLhdfe8+Vd+5lfPXTg3PTf98Hceeu7E8xWvMj9xHgyAJcC2iURkDFD/54qHxbC6oSW7bx0AesdmONTuzqHZTx2sov9KSX+8qBcfoYHokGgxMwJq0AwaEMHQMvkAuRGyV+W4x214OUwYUFpaCoPQKJqpoX+p8OGf+80PvO/nyyVd9kLbsjqgf+wtL5Tm0DOum/mJH3ngn7/7Lc8dPvbzH/jvzz5/vK83r2tZWWndm8/dcvOeYrHMwFrpBvQ3JgzDjJv54nNfHy9OZe2MYRPD6Nj2lUZtPsYH2bAuy4mX7Y1azCajnoj+ckU4XqgcncneOGo8ba/rscby4UQRLVoSbjbaATVrcDB5p2kHq5+Ev3iiK1z9XpJYaTXvWcNZXfRzb9wy95GnWJmroxUsr7bpX8NgkV70/eOzYMvl27+XuvzHKlQYY6RrP//VJ+/+pXdJaWmj4iyQDlXeHnniE18qnJux+7IqCBuABpvQX+hC4bX3vOkD/+4DKlSb123avnnbXfvuqviVUqX0yJOPjI+fP3Lm+OFTh025DGxAWiAEChl9Ktgwt3YX2lFYBtjA0I/fkt233hR8DrWa9xa+etx7YQpyVjL6r5Lx7yr1slF1iB2A4QzkmDUgKggCDMpcCMEDEAk+cav+uHarsYphDmGCAVyL1CRyOfZLhQ//3Ic+8L6fX1jwhJBWF+gf3+srhAgCUy4rw3znLXv+6n/+57f90M8vFMtSSmYmomKpctOebdu3bCgUS0brpto/VCpju+fmJ/7k8U9Z0oqhPy+RPlWQxQR1Zpzur04MNx4amrYpxHG81of3zyy42wbRJgBwtw+Gk6VEpX/CfkfC1lZZgqK/w9AvtpGBxtY7R/ucw+mKNZpnX1ljeef6Ee/gROQ4mfYArqDdL/0/sMeUA8paha+fDJ6fRHet27+rur62vBUIyL5jfUlVtl63g0hopdgwGwbmvDXw/EOPf/3XPo5SsDYcV3Q0JgAhhC4UX/u6N33wZz8YhmEYhsYYL/CCIGBm13Zv3LX3zn13vuk1b7r9xttuu/muweGxQrmoAcJyiX2PVQiChJCE1P7dH3thfT30YzdHvD9lpOhzywcn7fV56nXDc4td75TvzOt05HzqbA8bAOixB0bcsaHcSMbkLWUxmNr7WDrgOCLLAJpVdYKZO/qDRj0ARy7TA4hX9LX1X0sSF6qNO8VZfmr4JwqMfbf6skfEiF8uffjnq+gvpSWlXAn6131+Ivmnnl8orRsdev75Y989cDifzxrDgqhQLP+Ld7/59n27FwpFZo6jf3QCUEZ97Dt/e3LurCUkx/kZbCJMGuGSWuYDMGkxS8O3ltLe0neFYF+hRfa6HuNr2eeq+YouBNXyKPEu2NQfrjdUktie6tBys610RPUkjxrUjZaWPghkKsoey6JAyko5ki194yrZEiOuFvc3zL9hi7NnBAINysx+4iAr0270A9as/dvV9RFmcKCdLQN9r982cfzc/Mzspi3X5Nw+m1ybXCL5wjee+Pv3/w/tKyQw2jAnw2Mr+hMRIkaMf/Tx9ryK53ta67Ghse2bt9+x94777rrvgde/bef23dLNDA+NzS7OhwvzHPrVKo+IiGoudY3oXwjcm9f1v22HLoZoCQSc+cSByv4L1Ovam3spY4XjheqM2Cppny6gP/q8ssnJ3vXZTetz64QS2jOoQRsd/wAbMMSYpR4bbM+UmXnJYRjXKAFEc0bN7dyaYQ5gawLAmiQUl24HIkJCv1T88M//5gd+oor+QohVoX/V58cYo7QShCDoy//0ePRoxjAR/uz73tOTcz0/4Bj6G2NCFead7KHJ43/0xN/Y0mGERnI/tqMxurH+hhYx/84GtSi1uHg2CNYacLwG4kioi4GzsRctQkKyZXBuAWVNrYltPDsbDwdJayBpmQZvB0PQZhc5Yl9R1pLDWfa0GMoW/uFItOsiTQBXhvwfcfDH9oEkdIR/eLr06NlohR5cTvVnm+ur/9Cm7207RH/GsuTM6fGnPvzZ0sLCmadfeOmJo0985AuP/N5nIlDQWgPHSPvl0D9m/1v1mCOiKCuEYVj2yn7gSSEcy9l17c57bnvdG+9649377tp87bZt269fLBe9wNdBwF6lupNEymoyIORi4OxbN/JjN5vARIrPqOsLGSs8v1jVhsZzwGrQv7u8wCYne6/Nb3XAGZ+4MLpudO9NNwZBMDs7a1lLQx415kJb5Fho+9UccNEngBbvsIYJgJq0H7Gx/F/ygq59URNKEmEV/f/9h9YK/aPWLhtTqng37N564MALh0+czWWzswuFf/7ON77n7ffMzC0iQCP6KwKY8Rf+28MfK4TlSEW2VOM3ovzSjdRI+zQqRJck/E1KIUqG/toPIvY02sJelze+ln2OmvdMIYD6avs20L9k3dNcwrfguGgn/8c2p4RGd9Jovg/BGs2DYjmQCc8V/BemUb7iBwLkVaD+ZGZn95AYzHCo0ZWVw9NQCaHfgZUxdGtm/ZZQXHihvXPI2TFkyqHIWOHx+cVjkw/99v8BwwCMtmVnXMPaaAPMxnDrBEA36J/w1xUyukAZtVBciHBww+iG7ddsR6Lvv/8984tz56cuPPjdh069dHqhuDA/dQGUAdeGANyb1o3++K1am8hEd+rP98e7vuVnGueEl/UNXRH6N8C0zsm+LT3bAs8Hgn/1r/7VW9/61ptu2vuXf/GXv/Ebv5HJZAGamupoWLmUHZBj82pSs+60jKe53728d1CzY2U1SfPSomBobAInYBb45bVH/4jcD8Mw8IO779z7xW9+h4GlEG+4e58fBIYNa1NF/6j3q8KRnsGvPPfokamTPZkew2apEUrQDP2QtIix1bOhhe5v2NlSZ+258WIGtMh/cd7d0o8WAYK7fbAwWcK47xt37vFip4lfwiR/dWxgCLhjb4AZBKo53wSKpGBtsndvKnz+yFUwDiavhhMAobt3FLOSF7QpBZUDE2tg/rx2ZkGRoid/z7UsEW2hC37x6XPoCMdxahBntFIRji/tMeGLQn9jTPxGRBQojDFIGISB53sAIKUcHRzdOLbxjr23a2OmZ6eefn7/5MzE0wf3v5SZG/ixm4rKswwhwMLfHAoPTVGva5Su7QDg8v5aDkAo7495xl1M4Q/J6K+C0A/8X//1X3/ggQempqbGxyfvuPOO0dERPwiJWndnomaVoaxPPUU1CyhaHKFX0hHGZds8iK180RKIxOxyiAjALxc//Atrj/7MHB0fFxYK77z/dZ/98iMHXji+49qNu7dvKhTL1TvUy/8wzFruV49/+2NPfibv5hkYCZtdFuIVfdzvutHQYqnpim06vdAit6fm1xEFcUX5ZxYy1w8bT1kjOWssH06X0aotEWpn3ZNoCt25wds+VSTfpfYrsGI1VXG29BlPubeupx5bz73ibSHkVbD7Fwizt20wpRAz0ntu0sxXUBKvbTm/6nEBRPCUvXvY3T1sSiFlZeHRM+FsWeRt5QUR64oMVRSvIlmDYvPi0b/pRkQUQkS3KKU834uOxgM9Aw/c+3YprX/xQOm0fyHI4cHF489lzl34yqHK4y9Cj4ByCLYb/XQWwNpUnon5hj6T7Bu6YmP9JPQve+X/9Ov/6S1vectLL70U6Vs2btx0/Z4bHnzwwaGhYa1V69lds8rJXt9UQu3B2pC1uMwUADIwxuXzDbsACAnYLxc//Isf/sBP/Ps1R/86veN5/vBg3xvuuuk73376td93fz6XmZyajczg6vcyxhDSV44+XFZej5s1dZDFuG6hFdYRYpsvMdHqJ+YECq0lfPyIwA2nBLTIPz3vbO5FRwCiu2MwnCnH0B+xnVanXcnfDe53PiXEez+IQEbNVuxNPRCyHHBzb9q6+JkXok1naQK4ovgftfb8z8XxRb1v2AIC0SL2dXn/ebTJGNOwrBCrG/aWPIzpkqB/49ZAphjkhCr0A98YLYXc5mzAEG7IbfQsXXzj4oGxZ184efj85Pnnjx3SpSIggJBgWYDkH5hAJPvageoOGYMg2tVEF4X+b37zmycnJy3Lio5Hnud94AO/dvrUyZnZuXgnIO4MJ0HmZO+8rrT90SsScnTuCWHjJjBsmPVCQgTwi4UP/4ffunToX//PhcXCPXft/eT64Zv37vQ8zxgNAPV7BWHQ6+b/5tCXDkwe6XFzkfl4zN86Bv1QE84jNHH6zSjMtYnfpqGtduxQq/pekKmEwXjR3TlkPGUN56yRnJoqVZcGt+7+bdn6AonjWe2OCImLYjooR5mRUM37xtdk1Vigz73iWSBxNeh/7tvi7h1lX3Oo5/7P86x5eW3iqtq5K70eEcELnRvH+u7fbiqKslZweq78xEsgm993kaU8Ny7FvtTon3jajVbNhkaFrAITQmBc2915zY47b7zjjXe+8Y4bb9+5Y8+2rbvmS4thEIS+x4EXnpuHrJ3ZOixzthovMLdY73ZQ+yTfrHNWM/pPTU1JKeuf3DAMR0dH5+ZmvvWtB/v6+kzLeF1tyQqVdanFqaIKKGiLmBkctjWBiHMamOToQNjQqFyyfosUhwIJwnLxw7/04Q/85C9cUvSPvlupeKPD/ULKG3ddGykL4vciokVd/pMnP10KKoKo0eQOMF7zNq1eiZu+YaPEk2Lqz7gdXusAMLTY8mBt1QwAElnr82AYBZEjw4lisxcQtdgB1TS1iG0WQyZNAjdoVRN7wq3fJWRtRFbKoQwHWq7LFz53+JWuBRJXg/7nX+4DUdP/fPvM2ut/Vns9EkJF5++5xt05xL4mi2b/7gU9WQJbNPAknCB7R0SzUHrtvfd98Gd//TKgf60DAXWaKAoG0EZ7gReEgVJquH/ouq279+266Z7b7r3/7jdfv2MPOW4ml184NVEIS2ZDBnO2mSgCVFkmxI7Q3w79Zd+WfFv0r63rIM/zXnfPvcVi8bFHH+3t7U3c+SNQhtpX7Cf8MAPoiiUvIMJ2FP8yCYAAsQ6jFOlk6qLPCJvCcuHD/+G3LgP669qoV6lc2bVjs5AimhQxtR6A0qrHzf/+o39+aOpY1s4wcu0Xr4lkGv0eltbZU1zMgw2tgrjZAzWrPxsENsnQX9OXCtSFwBrMyF6HtSFHBOcLEJqEBV51HG+RAS3pl9rjfpfy/0YzovoUCFrDWQhZ9rvhucVXuhZIvLJ9jBicPSP5+7ZAaCgjC986HR6exqxsEYZcyvK/w+NrpoHMwPdeDwiUtbwj04WvHsdM1fS8jblNjTNQ6u1ve9cv/9Qve56ntb4M6N/6wainBKpp6JRWpUrJ8z1JIutmt2/edvfeO+9/3f2vuenu9WJg17ptYiBTtMLg/Bx75ej3ISEJCavbbZb1n+gK/ZdoqyB461vfurCw8Oi3v53JZKL2QNNDVkxRcVjzso/bQQM6a3QCqFbKVDW/JIi2ISIREoXl4of/w2994KcuE/pHCUBrHQRh/S5aa6NNqMMeK3dw6tjnDn8DBNWs02KFf9zIOlb4o0Bs7QQ0GXw2eXBic+N3aZKgBfpjhr7MgbE39EYWoayNmqtg/cSMHUv+lgfsdH3tRyafEmLbKOMXIKLxtbUuh5JQEDCUHjwNr+R5YPnKbgAA21v7MWdz6Ol5r/LMOGTXYvn7WrR/kZBLQeaea+VIXi96qMziN08lM87YamynnWx+y8ZrmSGXzS0WFoyBSO5y6dC/RSWf/LauSkuBQxX6oR+Z84wOjXzvG97Jmj0TnLtheuHe6YefePjg8YNe4C9OT4LRIC2wbBKiurel9dGxxvt3jf6IaIyZn5//tV/7NUH0hS9+sVAo5HK5KFkaY5g5GsC9JNtAGxSfvESF17qjUbEZFgof+pXfvszoX+eC4ugf6CAP7hE+9ydDD/tDhBMMggB4SevTJPDnJjFPR5+fRIVofFFMq0qq1UaDAQWp6XIwWbTHetgYZ1Of/+ICGBOH4K67u4jtLMo7NAaaHpNbWKDQhJNld0u/8bW7bww0J1gOpyeAy/X0sef+bXI0BwxcDosPvgh6uQHgi+V/ui3/EQAM9L51hxzORiaaC186vmSauAy4YKjVk48+cmrybCaTvW779YZNEPiJVcxlQ//m4ro2gYyIWutK4Pk6YG0GrZ71g+vuuunOt9z15jff/abRkfXr1212srnpxRnjlViF0ec5mliL7N1Wgf5xFYDv+2+8774HHnj7swcPTk6MF4uFiudFrqgKVEkvmmjBQtNEWPcngHpHpw4NcVt/amRORHUeD4nCUvFDv/JbH/zpX7z86N+k+QlU0GNnj8mJ/41f9XLsZDPe2fm46fESA1av4uOcT6u3M2LSzFfj1022nUvkTNN4cEMrmA1TxrZGc6wMWkLPVkw5REtiE/rXS37onuKP+UW3+267A0F92QOD7HXkYAY0oyW8AxPq/CvYHVq8ghsADJS3B350LyhDebv48IveU+cxZ11W/qd9+5c95dw41v/ATlMJKWMVvnUqeH4KI/a/u6dHGefs6ePffOTrIZihgZGNYxuDIIjTQS8j+jfdGCWD6JgdaOWHfhAEwODa7g3b99x2w22vv/WeW667+cbrblk3uqnol5Q2YaXEgcdGASIgrwL948VjpVLp7e17xzve8frXv350uH9s3YZSqaSUnldTgSpXNVXdJwBM2Oe+tOqWmiigWr+3NvGLREgYloof+pXf/uDPXAHoHwa9bu658WN/UPpCMETSAxp2QXP40iJGm3zijd9mq2dohH5KGBWGWFJshv7Ei2MOP9ho3gCAhKai7LEcSiKJ5MpwotRQWFHsT5Bk85C0JKB9Qzjysm6H+1U/jyUGCQmNr+11OdAgBjNqslT57jmkV2ob4JWaAKKUm7tvS/a2DRxoVmbxKyf0TDQ5snaAflHtX5W/d4uzYwiUgVDPfuoQKw1iBXZDzEy2g9J69sknHjv05HDfwOjI2EDvQLlSrhMgVwL6N91Y7xkAVhvInu9ppUf6h3ds3n7zrpvuueV1b33NW7Zt2YXSHhwcKQUV22S25LaqUK0U/eM94TAMtdYjIyNvvO9NGzdu+tKXvpjJuAv+XKhqHeAWKdAqE0B8ERjWfH5ENQdQpPkplT70q7/9wX/zS1cC+vc4uUPTx3/n8Y/On5/u3THKEiFgazinFiq6EFQZ9oZtl9i8z6u16qf20N9gBYqNKyETTYEawZeI/VBkbWsoy6FBRwTni6D1Uiu4zaovTHL+qf4KLfZBndQ+TeKi1o+8ZtHjUN7mQFnregqfPbyMlUiaAC6RANTdO+reMMKBAWXmPns4YcPNy8T/gGYayA685zoARNfyT852ZU/UcgszMDBl3HK58PAjX3vu+AuMsG/PzQRY9suEzefclx39E1ZWQjUfKK0qXiUIA0FkSWvnpm133njnP3v9A72id+L0FBteNfrH6QTP8wDg8OHD//iP/5jN5ucq06H2AZNO6O0SAEKCmXNrAiAAqGt+al8QEUFYKn7o//q/ryz0f+LPysazjQiLvnvtAGtDrhBZOzhXAOQGzqdpqQvGSPzaKaehbMckwgfjciCsHxKbob8JguPLXhDtdTk2HInu1ZyHTeJpbG/vQ9ix3u+I++2UQnHnolBTzrIGM6ABAAqfPcyeShPAyyEAfd/NVQHo0ZnKd8/hsgz75eF/CKEYZF93Te6OTcYLkWD204f0ZGlF/E/8JmZGIrKdqclzj3/34fGpCSeTuXHHDV7gxeWhVxr6N90Y0f7RwYWZS5VyLpN5av/+z33+S0opP/AvBv3jP8W27f/6X//rwsIiEUyVJ4zRS9bQXZ4AWvz8sMn8st4DWFr2CyhkDf1/94P/9gpB//yh6eO/8/iflbTnSJsJ9LwnBjJyIMO+lkMZMBxeKJItYv2A2GmgvsoxjqoQt0FdIsdjlNFyZnDYuu+3MT0Q6mIo+lzZ47BhkbOD88Wqdq5qvdfR1q25Cx2N1VBb6h8pMrxqoxRqbg8gAEqUg1kIjRzJhecW/eenXqFiUHqlJgAA5/phMeBCaFBS5fA0l0JY21bMqqeDDUPGyuwa4lCjFHrOC84sgiMZeNV2Q8xs2JCboWz+q1//wof/92//8V//8WK5MDo8athorbsE+pcL/eNnlOifgwMDzx469PFPfTqaMPj1D/76xaO/UmpoaOixxx47cuRINpOd9WaU9qtb1+Otv2gjDieNBDdJcpP/INiyHYyJhFZBWCx86Nd+54P/7spB/2O/80QV/aNlL2hR6clzHGq0kH3lbh2grFVzXIhNAFCdo8eGqa44uNfoL2waGohlgsZOQIupZ6vdf4TXggBRzVUAEQygLeWAC8CRK22z/Wd0PWGL+iOWaShROwRV3CdoqwUibB5qYwZCNe9zoEEghzr7ms3oCHhlaoHEK5X/YcjetTFz2wb2lamE83/7/PL73y8f/2Oo1+1/13WgDWWt4uNn/WcmMCMufjtNBN8i44YqOPjd7zxz6pBju1s2bslmshWvEq9frnD07+vrO3Dw4F/99aeA2RjzwQ9+cE3Qf3h4+MEHH/zN3/xNx3FR0vnF00YrAITQQKhBG1AGiNCiKhDZkhxpfF1tzyCAZjAABmoGHdFgETQuNI93gwGIhCClgp5c/gO/9Ou//nO//DKjvzaBqqH/d/6sHEP/6NmCNqYU2Jv72AC5UuTt4KVFEASxVb0N4p9uoJ9aFr80dQKoGfoTGKGYiT8isq+t9XlERJs41Gq6vMQCUZvRrSXgpg5Sn7bF/rJKofpP14yOtAYzrIwczs7/1bOs0wRwGfU/aIn8/dvkSBYYuBIWv7UKAejFrX/pwP/4Kn/fNnfPKAeaJC187aSeLmPTguKLGDeLsFXkM3OzU99++J+my4s9+Z5tm7ZGNi9ECLXFufG3+JWJ/lrrD3zgA2uC/iMjIw8++OB/+S//xXVcW1ovThzzvCK6NjLI0bx9bb8YyMp+19nU52wZsIZycixPknQplH2OPZaXfa7scZmQMpKyNrmSQ1MVkhuD1e0o1d0vsTRA0rLU/MI73vF9X/n4F+5/3f3lciilfBnRP9ThEvorzxa2ARPTrQIIVPOePZKX/Y4JtBzMhLMVXfBrO1haXPsboB+aoV80QH8DrGNjnwDarHSnxCVcCJrloCvyFismV4bTZdAcSxIJayPbizg74n6rFgiT28JQk3iBAZm35YALilEK/+BEeK4A9MoTg75SEwAgDr53LzBQzip867S/fxwzK10AuaJs0fX1BsCWQz+8FyWRIyuHJgtfPo6u4LVeTslsUAhynRPHn//aI1+VtrNudP360XWe5wVhIIR4taH/t771rd/8zd+0LdsgvKTO8k4nc81Q7vaN7vYhZ1OfNZqT/Rk5kEWbUDEDIwL72niKbFlNzwgiY4msJTKWyEiRt0V/hjKSbIkSWRleygRVOJCWDOcXHnjXe/76f/15Ptvv+f7Liv461NoW9vMzJ3/vux8tK8+WtkETV/hErRgAMBVlb+yN5r+EK4KzC9X6uirHTIR+aMgQjcpOxBaPhziSUksTmJKaATVSCKKNu762xnJgmDLS+FrN+yhFqxt8glEENJI8iRqhZXvCLW3hpaE4ROMraySLBuRI1j824z0z/kpsA4hXrAPEcPa1m8Aw2qLy7ERwdKZ5A/AaC0C72/6ICL5ydo/kX7MZlCFHFB45Ex6fXfl24m5PJ8xMlg0k9j/56BMv7J+dn71u+3VxqeirCv1JkC3t4fuuKd+aUeszeshiw0SEilEzhxpCDcxIBMyIaDxlyopcSXbkXASsGQwDA5ia94sjRN4WeVv0uWRLEMTKsDZIKCxLLSw+8M73/M0f/ZVANwhD27ZfLvSP5n3RQEV7H3r8jxfComM5JlL4xDiNqveyFHrBA0HOhh4OjOx1dDEwiz5IAQ2t4AYh0NK8W/xwUO8AIzSbSSSOZSUu4Yr9CIxpqTlkayyHFkXL3tR0BbC13m+n4IROqx9pOQ0oUSemCAARomEFRjblsPTQi6w4pYAuYwPg9g3sKVMJ5z51aOUNgEvG/3gq//ot7u4RDjWHZu7vD7Myl9SdNFodSW6msDj/3P4nj507RYJu3L0XAHzfr28ZSPT5uZrQXwhBiP/8B7/vh974zn25HRvF4LbMBsO8UF4Iw7A8XwBlmIHnfH2hqBd9PVcxnkJC4ylTCHQpMOWQbAHAEfpX1wECAwMCoiSRd0SfI4eyaAsypOYWH3jn9/7NRz4u0AmVtm07wo2XBf2j2/uyPV88/fATEwdd2zWRjTNh4nAsSjSl0NnYF51+rLG8f36xxrEsTbotgWBrNxg7sz0tekrEJJfQpP3sWG0Fs9IiI+VAhkOmjAgnS9H+j2Tc76DgbAL95OPCchrQuEZAICuDtrD6XVZGjubn//IAvALbAOIV2QCQlL9/mxzJAQN7a9EAWKvjgmbMOwPv2QOEaAv/6HTpsZdQ4mVwJ2VmFEJkMxfOnX70uw/NlQs9uZ6d1+6o+BWlwsib82VF/94DB5+7pOgPCD/yQz906037Zmfmeq3czvw1N/Rvf82Gm/eN7r5r3T77fDj13IvqXLF05Lw6X9JzJb3okxAyZ+vFQE2XTUWZUqiLgV709YLHgeLQaE+RJQCBLIqGCRARLXIGcxUneNc7vu+T/+2jQrih0rZtvbzoH4Zhf67vMye+9heHPu86LtdN/DFO3Cx1L1AK9hTaZK/r4dCQK1mZcKqElqjvkMMm4K6LYuPVM7Yv+bGFpUnQ/2DT2G3DozEgojWSAwC0JAe6YSAAsQuPT+zUEG7sDbRtCzd1hqOnZ1jmbdnvgmaU9AptA7wyE4AtBn70JjBMWWvxn075z1wxDQAGylk9916LhOTIwsMvhkdmLva5reR6ZkO2jbZ95OD+x59/CoDXj24YG1pXrpTrLNBlQ//6jX29lw39984tLkpLGtaBCT0dgOZhd2AsO3TnTbe/7fVvu//et266dsvYNRszfT3Ts1NaeUowez5oJluSEBipeAE40Kas2FemGOiCH219QluQJaQlFxfm3n3fOz/+W38k0An1FYP+J7/+sUOfyzkZhAbox5ZFBdVF5xJ1KXA29KJFYFjmnWC8AJqXvD9bqn4kaBAINTk/N5v/tLA0saGBFv1PQlGPRCbU9lguEoCqgq/mPZQUP14kDQDH27ntewPLgn7cQKJ1I1nkDDqcRQYxnA3PLlSePI/iFdYGeEW6gaKkaP9XZLwFy/I/azsRgO3tP4tB5p5rRZ9ryqFe8CrPTkC22aD4EmwnbkQZNsAg+noL5eKffPR/fOM7D/7Ld/3Ivl03SZKFciH63Fwe9I9ud2x7/4FnP/6pT7FhY8wlR38ZuYZVXWUQsBL6iEgKhRD9vX3vfMs7iciwOXHq+NnJc+MLkw9+8xsTp18qFQoQAhCAI4RloURjTGRcChrUXAUXfLSFPZhdNOV3fe8P/tV/+l+krdBo27pi0P+5z+bsTG3HHMZWu8SAr2HWgUxFeWfms9ePGE9RznKv7a8cnYboT9O0zr7dtqzW7bvYuvwrbuTJyVtimr03qj+FAx1Mlt1r+1gbaywfnC8kLW6s/Ys6fYgSVkUmLH/mtg3hpu1jkSFNhPjGQCoDvawWQHdvYk+xMoWvn9KzFZDYqQN8SRsA9Q8CAwjsu3+7HMqCAS6HxYfPXHp30uTrmRkBKevOzow/+NBXyiocHhzeMLpBBypkRbHRl0uH/lGZKaX45P/528WFgmVZv/qrv3r//fdfevRf2mkT7TgTkfMoERsTBEG0I2Xd6Lo9O2+4fc9t97/+/ve86/tvvOlm6VjDY2PzhQV/tmh8xVoDAREJSyIREBJScG7x7W/6nk/+/kcFOqExVwz6f+Njz30uZ2er2+Uim36KeS/XiI4G135EJNSl0Fnfg5YAw6LHCSZKYLhR+VN7h1Ej+0PQPAPcJKOsWgO17wTgchw9IhqQfY4crDItuuCbskLCBOknthNu1o9BsFxPGDpp/wmrk2h1/1cGkbMoa3GorWv6Cn//wivOFOgVeQKgrKy+25TxT86BpIvi3dboD8aaqS/jbB9kX1HeKX77RZ73sNdm8/JsJ2Zg1hotG23nH776ma8+9vX7X/vm733nD2yWI7P+gmEjSFxS9DfG5PP5x554Ynxi0ve997//Jx544IFz585Fe30vD/pTjSiIvqAoEyAikR/4gQqEELZlZ7O5d77tne942zuJ4OxLZx994ttT01OPfufRo8eP+MWiKQC4ALZlFr0Hvv/df/OxT1SZnysH/Q99Nmdnqztv4uDYvOWxpSoXgj3ln13M7B42vqKsZa/Peyfn0ImXVNjq+I8Je1dio9GEcZf/FuN+brt6t9GvHxHAJjVd4s29UeNaDmTUrNdgqshJ5Tlim29DvIndCTdqv1HDuaGxyuRAm1KIgxnWjK6FjoCKgnQhzKVrALBmzMjc664xpRAd4R2aQWWY8NLxPV0icrT+JXvfVspaphSacuAdmUnITBcJ7yvfTlNd/p7N+oXSFw59+fz92XucG+5x9/SKzOziXGRfdklq/9rm3mefO+R73o4dO+69996ZmZnLWfu3on+d9hVE0cEg+iezmV+YtyxLCHHN5mv33rBXWlahWDh37qULk+f/4Qufe/LZJycmJ+6+77VXJPp/LmJ+gOqOdU0WRjEWqP6vWuWOtvDPLTrX9KFNYFgOZenMfCMItrA9HPsuYgOgYyP7E7VPWy37IbY4unEVdiunbwKtFn056LJmaygbnF9kxc3JLFH02bqjZlkWKPE5tLOdsoTxFGsGZayxXM+7r5v/iwMoKOoYpQngkgQHGgUBM9rkHZ/lYoADDl+2rWzY6Q1BrqyeSUPjvzgPFnHnswleYrui+kfMMCCue+dt42L+Y4tfORyeuHViw+vvfH2lUi57ZUFirfrD8YGDSIFaLld839+z54Zrrrl2ampy1QlgTdA/+qcQdVqIohxQDyJSSs3OzQkhbNvetXP3LftufecD765UCmdeOrd+3TpLZnw/fPm7virsz/V95lQV/ZGqvD/EtoomQD8urf+NuyYYP/RfWsjsGjahtsfywXAujJzVm+TXTQ48TYcJSjLTj0N8IukPTXvHWvMEsAZdCq2RLIemNn3GS6DPnd/81PEz2/rkeQVZRKAuBqwZEUDSK3E3JL3yPOB2D2HOAsNgAAkTuhiXtiHcBmGVwT43d9sGU1FoC//FeYyMBC5Bt3nFyykR2VfOnlG5vR+Leqhn4KGnHvmd3//Pf/bZj700eW5kYISIIju5NUT/ugyUAYSUW7ZsDgKfiK4o9BeNEd1iWZbjOLZtSynDMFxYXFhYWGCQu3dc15PvC0J1RaB/tob+bgYJeInwiTHUAmtbbWOiIBFtaG5Y4YtSBBeKHOpo7sHZNoCC6vQ/1hf/1n9bwuZRW8IEA7UGUX/Swt5o2EK0+Ls1DGohEJpSwIqBgWxhj+aidmBb505cztQhIvQloSSMrzWG5ZoE1Jj5GFAQAZIQ4Gn3lvVoC35FqYDolbUEODIBpZwNiHquUnr8JXCtiyLZ1y49oC3QFsCMkipHprkUXCnupAgQGnf7IFqCAVSg8HQJc9nP/P1f/sb//tBXH/1KoMO+nj6tVSTbXyv0Z+bIaZEAN2zY2G7J8BWF/pGRAxHJWti2bdu2IApVyMCWlFcI+v/585/Lu1kk5BjkxSa24P9j77/j5EqvMnH8nPd9b6hbqYNa3WrlrJEsaWY0wfZ4kiPG4IzNzxgMP+xll4X9svYu2CzL7vI1GPaHWcD2EozBjOPgbI8TeOzxZI1GOWuUc0sdqyvc8L7v+f1xK9yqutVJ3Wq11PXRZ6a7uqq6+ta9zznnOc95Tt1u9yj01+8yCzc2kK9kzgPBSJHI2MwWCFQepm0ena3OiLFm7weMM+epl4ryqv1yk2a/uvUlArJMMJX3SaqyCLVpMUAZl3kLOWnNNBRRsLqIBS09f4CzmktEdIAOkTHGQzsN1EHRH740UNBefjSfvmcp2nPMFnTuUUA655eHMw02/cH2WhoAD63kGUuXZEUAaowjAMXrFBBIataVdLZ262LAkoZ7tL904DLaBrOyQyODf/G3H9vwsrve95b3rl+5AYlGC6MhI3SN6B/+QGlNAIEMnn/u+fvue9UUYsAson/1YeE94bdh02R20f/rpx//7OFvJ22nTFgw1riyOHROQIDK0ubGJnCdDB8AkaT2zgwbCxwKs+zFGffEYG1ZWLm1C40j5VU2polGr++XtuDox2gCY+RXIZDUQX/RXpIhqc0FTnA5T6q1a3eEqBm/CkcYoz2AWJYUA4HUEgF9GUglichJJBwrwWy8Z9NdImNljfTFyxdeyvkMQMN8AJiJDrAmFMy+bQF5Ci3mHhqAYhCzZPG6NQAwrgGAQIEiT11vNdIY0wmFIHHfMtGVVDkfpc49cTK85LRWyBimM0eO7f/IX3zkobvuv//uh+7fdv/g8IDneQ12cpNF/7CYCLHWNM2BwcFCoTih3to8+o+H/v90+NtJq6z3R4zsc6/2bLFeel/fCag1ACKSGGYKNewG/UVzgUNKW71p7/xobQdLcw8ACepftLZZbGzcr+1Zixf/xJ8kBDWGnTHgDLSO0X3CxFq4CM2BJ0x6wqKICKSSYRhz/VL40/ZsVkq5tnflqp5lhaC0avGyFQuXSpRtRgaATDD2G8nH711S2H4eQye7+QAwzTcCEMxav4A8xdKGe2yAigG2WbN+rCMNgIDZRu4np2jEw7RxTQXKNZYLddtpRGJNJwUaBVPDrn8+B0ZZAFqGb9MExCee/tfnDrx4+MTh1933umXdS/uH+kOp6BTQvyoDNU1z5fKlp0+ffuqpp158cfvDD7/6ypWrpmlOpBSYR/8Y9D/z+D8d+XbSKuf+ZVBmVSzDGl5jdK9vZYS+Jr+hsgiyitGIJEEOuWZXErRGk4t2Sw6U6hcxRlEeq3LPmAqgcRIMAGPuq0v2x+i7IqApgkHX7EkjR2YwoyPhXRxFg1VfcxzQx7qWb/kPJ6qOAiutlVKI6AdBoALGWDaVQQTBxYO3vUIg55zduXELB5awbAdsAghABhAI4AVd1EAgaUnnYmtbb377+bKF1HwAmIFBsMoMMCBLmeN7+EyJ0pl6A0ADcESGMePgMzqcPEZw0sSytrWynTzJUmb+ubOQDzBZF5yICIBYOuvL4Ktf/9z2gy++9eE333f7KxwrMTQ6XI0BE0f/akrled6rXvGKPfsO5EZHH3nkc7fdtimbzebzecMwxo4B8+gfj/6Hv500E1D9+2t8dz30Vwe1omwPRomOmjNoTcZjcDlQpKANEFFwo9ORg6Wm+ViM0XFW8L1RMo91ISGOFIIYiT2L44WovIqrrOsxedjCrT2LWuT4WNdCrI4mSCmrcA8Ajp1IOUlP+mtXrFyxcCkxvW3jFoECELJGmgEjIBc8AFCkRvSoVhoBkDFDGIIJAUKYTICzOts7UI6T8xTQdJuAkiLn/qW8M6Fzvi4G3vFBEGzKrcXpIuUjDQBbF3xd8L2TQ2CO98bweoSDMv/zyoUsaehCQCXpvjTQqjWttQIA3tF27sLpT/zDn+194Gdec++rt922LV8Y9Xyv2U5uXIvpcA6gvb399s2bH3/iidOnz3zoQx/6i7/4i0wmM3YMmEf/OPT/8T8d+U7ScpBhneKztqoesDq2WyNDYjSg8SwQAHLUgZY53+hMkNKi08EzwxUcx3jKPlbBiS1cGcYY0Rp7Crc8tEWq4Ik2m7Q2OhNlZ1CMn0fDcCIaagm+VgoAXN8jIIasLZ2VSq5dsXJVd5nPWdm91NN+0nIcSGjQLngARAB5VSStw7OdC85RCA4JnkRgGvRAvk9o/tLg+dOXz6XNjLm1CwQjqWGO1ABzrQIwedijp7zvHR+E5jXr190CqEyh2pXh5EB7p4cbhQrXWZvUwP+s7SRFwJka8bzTQ2CwMbrTSkk0BJqZJ59//MntP37Pm3/5Vbe/asnCxblCTikVhoGJLxhgjOXzhZ97488EMnjmuecvXrz4wQ9+sBoDYmcC5tE/Dv1/8tkjj6UsBzDU/ERBGTC6qLKBEkGKkf9HSweKCOERwVdyuGR0OaCIWVxk7WCohLzSCqY68WBTNzjOSCcyFNJi6qrlnG1jH9gnXQywM0FBxbNaU3nKrEJw1fgcrRHRl0GgJBElEwnHTjDOHrr7FQyZ4PzO27ZwZAmzjs9JgqNIjeicVhoRuBAcheBocssAkwHLw0hpJC9V8N3PfkF7Ukr59Oe+r66W+GuXmK9bqktSKESTkwzmm8Azw7a75c4M2gJtQaP+rLkZYaQB0O4k7ypPALjHBzCY6eFkmDr/U5AN/E8rbofZCSD64lc/86PtP3n/W39t4+rb2jJtw7nhMIGazHoZKpQKb3/Lm4HgmedrMSCbzY6OjlZbzeEv1VrPo39z7v/Zo99J2gkARkhRqQ8iQH3Wj3UtX4zJu7G+FIjqOAHQ5HLIpUABIgomOhLBsAuMlbvBLNJIGEPG06oNMMYsWDSuNE8IVwuUkiRJAMgsbixw/L4CF6zcsNUAAG7ga63LfE7gr1m+cnXP8oJfXLVk2YqFSyXINiMzNp/DkQsubJ7kwPOQKwyNWEZi9ws7Tj65306mDm/ffeqpg2Ax91xlWDorYERmOMtkMgp9XfDJlfNWEDMA/ZpAMGtDWQJUOniF8n6jB9xsyZMCXV4yZTD35BDlfWyzZnIeBKeT/2nx9LKMJ5250t/3J3/zR5s23PGaV7z6tfe+xi0VC5Hh4XEnBkJxRT6ff/tb3wxQiwF//uf/e8GCLt8PAimVlJZlIaLjOD/5yU8++tGPzqN/Lfc/+p2kmQDACvpjmXWpW9qFSNRQBABCuP2xzoenwainQQGJqAMlRz2jPWSBEuz8CBA0au2qIYca4LvJapbGBH2McxaKiyWAyBhSSSEhIWnSROR5rgw0A5ZNZRCAc/HQxi2kaUXvkgifEyb4QQBSAB+bzxks9IEGGQSPffbz3GfHdu47+eQB7piFwWHIKQAAA8DhUAS+IBGyUpo0JMg7ORSMuqABkoa1odM71D9PAc3EInhmbyhLgLzjg9AsAcLZeGO+ttYuQMcAqUEThgMpN8Bw8kT5nzHfqtaEnANPHDy65+CR3YdPHr7/zvvvuu3Oodyg7wchhzPuxEA0BhDAM88/39fX9x/+w398+OGH3vzmtxiG0dPTffbsuXw+/8gjjxw6eDCUtN/q6J+o5P5mhPmpLlKMcD5l9GSsRrtjVPBTx/Uji2H/Iy1TpEDLEc/odCAgZhk8a6tht7a+saG0Za3onQp2U2uTtVZSGVb9oMt/j1QKidzAl6BUKeE4TpInKOVvWrthRfdSYrTtts2CC0DIijQDFsJ9EhIxDVsuYvicf/6i9gIp5VP//H3lBQTgnR8GArAAEgLcAnDBF1pAIeATMFBS1f5Sg3nHh6gQoG2wlGltWOAd6kdEmgsRYE5RQJrIlegYQICWmLwzGs7EcDIFylrTwRKGLvhq2C28cAFsMcnWNM6YO6k1Wf6nFZQzOwEA//b4t57Z+/zbH37zA3c90Nu5aGB4gIiaDR6a//xqDHjHW9+MCD99+hnK5b7xjW9+/3vfb29vX7Z8+cGDB33f9zwv9Gf7pXe96/atW4ZGRm5B9FdSlru+ZfQHQiqLduoTf2xO+bFJpdOgCm007m/y/Te4GvZIUujTINpsOewiY3WWbbG0flR61Gomi2IyO0QkhPADJAKpVXh8Xb9EFDZsM1LKtctXrFywzEvqVYuXLkt2+yAdbjtg6zKfQwRQUEWtdbj2ucrn1Bq2o5cNMA+9uOPET/fbqfTh7btOPXUQEtw9O1Se3cqUUYV1JRCRtCZNwDlpUoFs6T9KgCaHsFOiaZ4CmrHU1qgcZQIK1AxOdU0Khol03ge68YaTi4Fz+wrmGLoY6GIwKf6nFSPEs21Ft/j5Rz/9zN7n3/X6d2xdu9UUxmhxNNoVaBX8whhQKBTe+PrXrVuz5qdPPX32wgXX886dv3D8xMlk0kHERCJx5x2337tt2+LFvSO3HvoTUSAD27C/dubH/3zkO0krAQgaodHcP6L7rzUDaow/xuTmzYNaDOtUO5FmgA6kHPVEu01Kiw6HXcqTJKhsiqynfbDFRtUWM1mR4IHhNoKwYQvoB36gAoYsm0oDgBDiwTtfzhkTQty5YXO1YatBS5ABKAd4LcGv8DmcY4JbJlga1GDhSsjnfPeRL2pPShk89cj3yVPF3CgMBQAANkDCAI94lwOAQKRVeYZXy0nCi9YkFZq8HAzmA8CMaEBftZR32DofqOFScftFSBjXz3cJW7tsOqa1uoMCjSZzDw9AUQKbveHkZnfSUC8RkHd2eHzV7HhvXCkFALy97dS543/2qf/5+te87dX3PLx++dpCsRDIoNWCgbotelorpTbetmH16pVnz57vHxgQQiACESmlVyxb1tO9UBMVi0XO+a2G/l7gm8wYDQpfO/64ZVjlcVsWoXXKQB8x5MGGvi4CK4841RkzQPhCFN21UsN9gtqAGEPytSr6xoIEaWKcoagfu5006CMSIC8rVaUMdRzk+l7YsE3ajif9NctWrOxaqhndddtmwQQwaBNpbG7Yah1+3pxxjlxww+ZOXcN2x47TTx9Sgp787PcqfM4QKABWSfA554uSoCt8DoCSaupsDQGajIbdwvMXsj+3Thf95KuWjf7gRFWuMh8AprUCCM8tDTeK47YmTJn26g7yFUsZ7vFBKvqYtWbNETCqTcpYyTsW6ZJEg5eOX0VJxKbHX1QphcLAtPmvT3/v357/t197y6++YsvLOzLto/lRpZXgYgxxUQjio6OjjLFVK1esX7emEjOQtJZSFkslwBrQ3zro7we+QE4M/uHgNwMKDGboMl5XUb6y6D10OK46U9b+S7V+QCMRRDUDhgZRUGM1gCg4lRRIQkC0mLHA8S6OImMx81xN/WSsGFSEu0eV1mHt6JY8AkJgbek0EAghHrrtFVrrlb1LVnYvixXgj7Zo2GqQBHokGAVFftF97J8/zwN2bNf+k0/u545VGBqGwQA4QNoI3zDvSgIikA4TfCJSgRwPmuvBG5skqtR0cktVaVXOVwAzhba6UcV8IzgUuZI8iQmjMpw82Q7wTA8nE1rcPz9CeR8z1nS5UxARATHT1qT/8V/+5ofP/du/f/v7Vy5embHTw7kRjNszExUFhajteV7JdTHiHhEieBT0byn0B87+cu8Xnu8/kDKTCnREuI9AEX/jcLNj886vGu5X1UHVVi0ixnV9Y9X6DFXeI6oUG4JVNaANe7Iq6v8yo0MAUklk6Es/8CUROLadsGzOWMjncM63bdgsWG3CNk6AX4X7BgH+qJTye48+6ty7WEq57/zR/m8czP/rS16uCAFAAsA2wS2B4LzXKvM5BOUEP2b0bDxMn+ytesZoAqL5ADAzFQCF1oDqhjjECOApa9OCsC+ti/4NNJxcDJwHVvCMpQuBzvv+hRyYfNrdSTVpAEAndeHyuf/+qT+8feO2V9/94IN3PlBs2jMTRf8orPN6o90oQXxLoT8P0X/X57YPHMxYSUUaCMON9BV/fyiDPgvDQY38QVbf+C2bcVaqBxZR7ETFoNERgagNAxFwJAKVL7cBzHDsVhPy6m7gCtzrMra6nktAiKw9nZEyWLN0xaruZUW/tGrx0hULl0mQ7WYmwue0bNhWBPgjZT7nxRdPPrnPTmUOv7D71NMHwBbu6YHEf9ia2NRtm6busT3p884kVBu2VEnwx1vuAtNvCKaqTBoafEp2kPMBYIxNkLZIvmqZLvrMMUZ/fKq8bndWbeAQkQJtre5gjqkLPhUD7+QwmOz6Uf7jDycjMARJ3ukpbE6euN2QRiEIcM+BF/bsf+HY2ROvuv2VG1dsGB4dllJyzluhf9Q57pZGf+DI2f958XPbr+5P2ymldcW4v7r9CuotPyshIZyKxwpJVJWKRlmdOt1n3Pauan+Yaib+FGjlSpNxrRVyLgxBkhQpDYSIrgwCKRkLG7YoOH/wzns5cs75tts2N0/YCuCjqhhy7mM3bB/73Be5z47t2nfyqf08aReGhmHABx4qMi0IkDmm0Rek70vLUS+5dsFI1lF5D1rMjl2/EaWEUdx+MfPqlWgI3mE7r1qa/8GJOeEJOkcrAB1TAcwK04JAniy/Gc7Q5FRUs7sxrdwAaEsk7+wNGwDuiak1ACZxeCtSUQcAHvvBo0/ufvo9r/+FbRu3Lch2Dg4Phng9j/4t0J8xg3/q8rd2DBxIC0eTDgl7JMTQAQ0YRXa7RFzwa14/Ya8Ysd5foX4kuH4YuEEAGnrDlctHZAwYQ09LKUETCuamoHQhl0wlk1bSk/6apStXdi2pNWwR2oy4hq3SoZ9+WYAPVT4nV03wTz9zUAl68nNVAf4gqFCfY8GgC4Lz3nRVgI8MtZZkYMjma1+SvFESbZK6WlfNoTbA3LKDpmkD8+mKFuGHXSWmbpBtcAgkNYZqEJO5p4amoQEwgQNaloqm23L5kb/93P9ZveGO977x3euWrmOIxVIxhOxm1+hbGf0FchTsUxe+sVufbOvsKPWNhqu4QkNJqij8q19S1GABIczcESl861SmdFjEY5ki9p+R4awoj18+yKC01qSByC25RMQCt3d5O5qMc37PllcGy0orlyxbuTDqmKZc8GsN2/oEvzJhi6FjmkHWoV0vnnhyn53KHNmxp5Lgj8CgCwIgbZbFqF0pJCzrc3g9n1NJ8CmIkC2CE0i4YRbWNiLVfACYfvS//hO/OEaibSfv7tVuwGxj9InTNFzCtDnLS0HD4eQ1nZgQoOj6DycrrRAZpttOnDr6v/76D978+l94+K6HFnctKrklqWRVIzSP/gI5MPbJk1/d6R5PO6nA1ogAWhNnQIDhBwfl9XdhLyW0H6BwjyNgdMNto81yOHUV2viwuhUxDFkowNdaI0df+oGWpMmxEwk7UWnYcs75XRs3cyYQIMOTHLhfnrBt0bAtJ/iYh1xpZFRq+d3Pf0n7Ukr51Od+QL4s5vIw6AIHMDGS4Geq+pyyAJ/GnElMiOKOS5kHV6ApeDbh3N2b/94xTFs3xCZenA8A10EDSjeMBjS8nkJuHSM14GyZQFQ7E7LWmVDDXmHnBbDEddqcTOWPiIiYYZBhfPvxb/zw2R9+4G2/fvemuzrbOodHRzRpjuxWZ36Qo2B//qNP71YnO5Z3q5LPkwZPWargIwPUBGHLRIcq+hD8Qx1ohfbBWlpf/imrqEURqtsCWMVuT5IKP5qi52oix04knTKfs6pnWdEvrupdtqJ7qaS6hm3oZ5DXJa0UErRu2Dq7d7548ql9dip7eMfuU88cAFu45/pBAyBA2ioL8HszQESa6hN8mirZAijYjZOhktRozjElqJifArtGuL22vhPOSLQIh5PD1FFch+Hk+P6bDkl/0/QC75Nf+KsVK9a97t7XPLDlvpRI5mSBV0D31kJ/TYEMDG4Awz//0d9vP7snk8nKko+CoUBuC5XzQBOFM2CE4YR5RKcJVPV4DtWGYZOYVVgdZOHGc02kSDNkbuBLJRnn2VQGkIQQD27bTEQrFi1d2b3EU37SLjumSZChY1qNz2HIOefIDSYSLM3AqDVsZfDY577EA3Zsz/6TT+3jTqIwNFxO8C0GCRM84l3p8P1pGRHgX3urFm+wFHsuz4LNVwDXRrX7FUEqIppshj9snOhwcsKwVrWTr9Bk7pF+KM30cDI2SqqjtQAAMI4WP33uxKcPHDjyjlOvf+PPblbLil7J037VDvoW8fmRSgJgwSt+6olHXji3L+2kpOfzUV9kTF0injCAAamKPU4I8xqBESlEBNCEgMDDmSpgIY/PGCAo0ggYSF9qRQAJJ5Fykp7vr162cmXPYkLatiF0TMM2K1N2TCOZNBJK1xq2jPFowxYBCjBa9ErA8Uff/b575Kpk9NTnf6D8gAi88/2gAWwGCQsGPRCc92arvt51Anya7iLXrDTefD1twaARrKcwC6bn3CzYfA/gmocAEpUhgBMT8NqE6zKcnDTtVe3ka5Yy3JODVAxmkCSlFvdSwxgYIDdYm7kree7Qxa/8fPIVd9vrlqa6c6VRpZQhDKgskLmJ0V9rrZXmyEb9wom+UwluklIEIHMedwQAosGYKbQnK6y9Bs0ICTUiA9CAvCwC1QRaaeDolUrAEBlm01kJanXP8hW9S4u+t7J3ycreZb70kwknaTkayJN+2P/N+3lNBASMMcM0OOOCiYRIhtFmYPSKidahXTtPPL3PyqavrtBnrlywss6pzz+vvnEKMgBJO/RwY10ZhLBhq4FhfcN2xk42hlT03RNDiY1d5CtrVXveiXTdxoHpMTF9vgcwf5v8EEB7eQigdB2GAGDifVjyFdqsYpuKMyKCmgj0Rx5GUlPKzC7rIpe+5j/5xImfvjN1/9Y77mjLtOVGcxWAvnk9PqsNABV0Om1ZO5MbvsQYA4Zq1NNtFnDOGDKLq2KAnCoWbQiEpEmRQmRKS0WaGCYStm1azBD3brpDGJwLcfu6jVyIhG0nEw4iStJKyYRpS6mG/ZFwSosbQpiCM55gtgE2gRoavQoA0g++96UvK19JKZ/+4g/IV8VcHvqLkMYFf/ha07FKXimVSee7E5gyVejDSPWOadMIeWOCOHKkvO+dHHJu79H5wF7djo5JRf+6GnDdRLf5ADCNFNCsDgFE35fgUBWQzJBtKk0gIFDkwQzBCxJ39ZJAXZQpNC/sOfjnh5/acvcr3vfmX1mxeDlp7fm+4LyK+9Vq4GZCfyKSSlqGtbxj8ckrZ2zTVJrAVzof8BSCB8IUClFLhcSIkyd9YmDbdsJJBFouXbh4SfciVwVLe3qXLlqkAdozGSYEMpRaAjLpy+FgBDQwjkxww7KQITeNhJXkwAtBPn912LKdgy/uOrP9kBL41Bd/qPxQgH+17JiWTlQatlm0uMUMYIwhIwSlFEpVrnGn00tnkql4lALy1BxKt+cDwLW1W2/A8qpuoyndEA3zYuA8uIJnE7oUqBG3uOsS2GKa+R+KCwgUFy3KMaD8UzQ4EJHWKlDycgHT6X0Hd39o3873vOW9b7j/DT1dPcVi0Q98wzRuVvQP+8BaqXtW3P7MSy+QIuRIUquChzaTgQbG/MC3LZsxxoTYtHQFMOhZ2N27sFsBJZOO4zjImQYgSUKwkdwoMmQMGefCNIRlCs4TbUkmOAAM9w0yhjKQP/jKv3DkL+06dOq5AyKZKAyNwGARRAXuAXlXtpzXVxzTNGkacEdfPJ99/RpdCpLbFo0+dYbcoDZaPL1eOlMcCcIblabG+QAwrcfWq2wDNsUNdHBvyLCEombcOJ0Nc4q9zpvyQYpjhKTGtJVYt0AVAkT0LoxAoAmAcUOj/uLXH/n+kz984/1veONDb1zeu7x/qJ9Ic26E8H1ToT8REfnS70y2GWiUXJcJJoTBJArJlma7ucFZGpct6DUsgxk8nUoJQxBDHSghhFfyfM9HxrjBuWGYtomcmQnLdGwuhFcoFgdGFNCP/uFbpLSUavs3fqLDBP9iPyiAhICE6ZUbtm1AZX0OYKVh20Tflc8fHTmp5qG2pRaoaldM5Mn5ADBj24CLfsxuk1lR/voVD9jqZ39jnIvT3zBvxfkQxjyMKl9hXQ8AiCDQYDL/wgiVAkgaIQChZQ0ND3zx8//43J7nf+nN77nvrlclbHs0n0O82dA/tM/zg6DdyW7sXd3vDnHDaMtk2rNtKJhjO1xwbgoCAEkAejQ3yjhnggtTGLbFDcaFYadsbgjG2ehgznLsEzsOXdh/3O7Mntp95PzeY2Ca3qV+0AAMIJUIhwXYgiwCktZEChgjgDpFJrU+T2obRm8o2WVVE1i5BmcbCcLFkLroAwGmzLmyGVjcnNuAx+5qTkcLtLwKpqK2LB0aKHei6EYKANdel2BTdo9jNnubfxo+JdDG4gxypgPFqm4EuvxIIkDkrCN96tRLH/3YH/zsz7/9Ta/5ubu2bCuWikEQ3Ey5P+lyG8AxnXvW3LH7wv5kIqmRdKA4QVEXmODM41yEfI7BNBfCMC2LcSwOj3LBCWDHt58E0lrT/ideJE1evgA5FxiAJcAywA1YewYRCIGULrt0hK2gqEIXGwy+J5Br0w0xbgUG804M6aIPAJgwrFXt3sE+sMVsvj0CMLl3YoiKAVpzaTPwHKGACMqe+2UKaPZ9IEATOqa9uqy29E4OQTFoXAUzS/505fHIa69LKDY3HJPzaQg5VDEwkNrsSaNg4Eo1IkvHBsDgoHU5ryQiIKU1CoNlzO/94Bvf+9dv/9b7f+cND71hyaIlo/k8INwE6K+1Dv8b/t/mdjFfRAXIGROcTINxxoFxhkIIFUi/UDKTiYvHzgyf7wPBj71wUCsNSMFArvy5JG0AAMHYgjQghNEFALVSdTNTiDFBmhqDNjTfUT6Fyi+Cgt0QYGYy7+QwlQK0DeaY1up2b88lTOAsK7DnKaBbjm0nqqktr50Cmo4ihqTGbCK5bZEuSTR56fBVKgZTVMjFNHWpUQLUAP2NAiGqCxmeIl+BJPIlBAqIQsv7aLlAWisAZiaI9Cf/+s+//YNv/bf/5w+2bNqSSqXz+dEQ5ec6+hMRAniB35vpTpkOIYRv2CuUuGkM50ZyxVE2EvSfuzJ8oQ8tMyi6UPSBA9jldUMskwwPdbg1AIh0ICOnH9U2xVP0ksHaB4RjftIUybVPDeliAEQ8azl3Lsr/63FMzbbb1Y1HAc03geGWHQe44cJSWAEQocm8U0NQapoCGzfS0FguP/V3YF0uSdE2QIMKkChQpIiqXEToadDQMyAAAk0KAFk6cfbsqd/4rfe9+nVv/L3/9OE1q9ZqrQqFQtmfgPM5iv5houoHfluyLStSO3ftMAxTB2pI5o2elJQyCAJ/xwXgDAwBQQk4Y5lE2VojzC8rndsKjRMh8msQT3XtmbIWC+uCNEbBv6nWIwCDeaeGqRigLQABBc43gWFeBjp/u/EZsylSQONCP7bgfKoCIYwZAwZFYHJjgaOLARAEl/LlfUkEDRVAxfoGAEgrQs7JZj9+/PtPPfPTX3zHL77zze966P6H+wf6pZSWZfEK/M8t9K/eAOjKsQuXd52CBINAs64kZQ2GzDQt6s7KoRJheSW8Dj0GMGIGhJX2O1Fk3wvVonK1FCCsjwF1P6+vAepLAQLQgImaBcuNv+J8/jbZG5s/BDd1JKBr1vlQI1LQGB1CAk3lx4Tsf/gARWgK0eFoVwJQ0DcKrgJA0ABEoCMPrj5XU6hFBwJm2oGUn/v0P/7qb77vU3/3yZJbWLJ4CSLDikh0LqJ/uBj5jk13Motz00THpLwPvialSWt0BIUrbYnKSyYihyWE5toRqwZOHfmQKBJfo98S1I5zbBho+Ix1NVzN3+YrgNnFsiqgMKxtO5ppFVCrB1d9eG/EdxUBX5zYu6olhtis+InhWKuJJ2GM8hQje7EJAQiU1iWJDLWurLdqBiFqqipCZ1NSAMjbE0NDA7//ex/68je+8N9/97/f/8qHQmuzOYr+iFgqlVavXMMdK/A9QAYcQWkKp/kCXT7+Ie1TJn+wVmM1UPbYJNlqIIgw8tFEl8JTZEEYNJ0J4emkAUID59iT/PrLAidy6c36u6L5ADC9R9jkaAq0BACAT+RJuD4y0NYqIOJY965KkkwGejbeVRXsFBFHNBiavPyuPEkmA0V1QWL8ZnTTZC9hHY0QvbNB9BkF9BB/tC5b2hMgIQUaAgUsPFbRS6U5M61GEVJKAyBPW/t27/mFt7/t43/9id/5D781NFKYi+gf/klKKduyFrR3Xjp3Hg1GIYFDRASkCSQBU3U7wDDay62EhDDtZ02EOMbx44h1zfyGT7whlCOAhvLpZHA0OWiAkiSD1RUlLQcFaKz6kqb6YASQzZeeIkPW3tW0/KJrfFc3Tr/kppCBkndiGC2OBgOG1su6wOZTH3eaFlwmAMG8MyPIGRocGFpbusHmY7EuMxcAoom5wb2zIygqx2rTQjCbj1W8nQs1YnElYYwy9ZGvSZdjYU3xWaNxQiQjIAStgTHZX6zstAK+MAWMgdYRRiIcCKAKlITRgihaKhAwzlXgvemdb33X29+eL/qGYcxF9A/FmkqpVCp15x33fPfKJZ4wNIDK+8gRuQQClrWAs6pgv7zvl5UdP2q7gZGFG2PKq8GqC4EZ1lYEQ/jE6k/DRZJQvrNcFmB9lRCKiAgN4Z0ZRsHQEsjQ2rgQrIaTHCdEKV4L1DZ+ls2X3kKwBNC0B4DJUKaaQHDv1AgyxKSpBkpzxM9sbiwDYM5rVqHJQWmWNlnaAk1j0RrTGACoNdmiSQ64IUvL0iZLWeNw7tfyJie+ootIDrohzrGUyVJWmZevawxCI3dfVf5VU3gd7cqGPcsaUofUcIXEJyAgReWvNZEGCIdew2+JQGmdD0hTuGQcBQNVfQUdvk7403JXIBwQ05V3QgQEnDN3cPBNP/uOL/3dIwZLeH5gGGJuoj8QkJQyk8o+u/fZf/zKpy0nqUnrim8HMzgarI7BY4gMQuv/EOvL37IK1le/DvmQ8Ivyj8qHBll1hWR5A0P4lDLcMyxXeSyyXJ5IDrnl458yWNKsGyyAZuZwSpgOkwRiTXKgVLn0jPJJPvYFO9MBgACIZH8RJGFCePv7/GODwPBG2RM+pyeBgWFiY1dYAZQOXy09d+4GqQDSD6wI05DS0aul7edvkAogfd+ysAIoHesv7TgfqQBaGnYStWj2Yi0GRPqNWM7uASvRJYratSKgBt+I5tJsWE7IgWJwpVC+NnRth2Qtg6NqMVIjhRhj7lDhjW99yxf/5p8Zma7nm6aBiHMS/SttAN/3ejq6DSWCkSIwLtpsYICMqaKvcm6lAsBqvl9e+FtlnDH6U0QGkZgRuT/mweWHYZS/jtJEWPOVSr1iKXKOJnOPD5R2XgBTVDoTDaci1vcmZrYCSD+wPHLpnbtBKoD0QyvKFUBf3j82iHij9wLEXJHbW6vb0DZYyigdvOIduAppMes9AHCMBb+8FS2DJY3S4Svevj7ImrPeAwDHWPCLm9E2WNIoHbnqHbwCaXOsNKRRuFk9Z7EuIBDGNGxbVBK1eEO1ayOxoStMVIO+vLpaAJNVioxm5WgjJ8U4U65848/83Jc+/TnOrCBQFfTHOYr+IdXi+d6SniUre1YeO3SQOQZaSWSIBlN5T496UF43jXEFaAPX31SeAtb3fpsf0OAGUcV0rDvJE0bHOzahzXnSdI9e9Q5dgbQVw7Zj8ykxg2w7OMaCX94SufSuQMac9R4AOMaCX9uKpsEyZmnnhfkewLR2AXwFDMlDAAAT0RI02wEATUG+AkQKGz4JgQ2712frXQUamKTws7UEmpV3FTvc23ig60fbQjq4blyr4gFHLYa/KDJ6WhGYI0fyJAEgR9AEPARsKqNMNFOiyNJXrPDfhKTov/7X38tk0kNDJdu25jr6V/6rBRe9i3qPHTiIyEBq4pUJXmRla6koTDdAfDP6R/P3qDCmfH9VFIT14h+sdwqqPFgTGpxcCUCaMyIAS4DJQVP8HlC6LlDLmy89Xrv0ZisAVN8VIHkMJM0HgOmeuQ3/QVUNTbMvS70R31VkaKj6PmMqAGo529Uw3gUV6h+j7JCuhIG4/jBFuaOygJ0CjRzLCEhQ43/q2ryNlxwiMkJV8P/oT/74Fffcm8t5Nw36V5U9i3oWA4uwdFXNZVW5j1QLz9FZ3yjxEn7HqFY0MKpl9FVKDSNTwbUKkupLjUo1oAmiffjqp6apcdKYmk0mZgZqx730ZiUANL8rnB8Em7/N+vxX/PQmtaZcmgaFqlR+iPk68qK6UfZT97Wuo4PIlcHlUQAgV4n2BBq8Ef2paawsRH8oo/9//8jvBwGFqv+bIvensLjxPG/Lpq2JdIpshpwBEQVajXp1zrLUpK+tTOqWP53oZwTR7kvks4i+mo58rNFnRT/3ii8HKA2aSOnGDwjrTy+C+YFhmB8Em7/N/rZig4eXNHIEbMiqW+7sbbT0gYhdT4xVAzQ1bBuU+5Ffh5XVIpJI6to4a/OzIl82oP/IiCtEKPqEmwD9sZJuSxkkEo5lWyVVoIYJamoa0YquYYhnXeqfUH1Y1Rai7CSBda+GWG/jUXODQIGgCaQGAuSs7tfpOAMJGG/BwPxtvgK4mdYCz45Veqtfx5BKgXtqCEymioFzRy9mbZC60SGgMfWO5IPUpOGBpkRSR4tuavQYCAuFaCVRsXwgqUARSU21+oDqGKRbCf2r31qWtWXjVvBcBki1PLueBWoOA0RxqTfVOz1EYomOHO2an0R97h8tIBDBU4nbFjLHIKl13vfPDEM4BUYtwlKcjcicWXk0HwDmiO/mDcS0UOjSRS0W5s0cHdnqhwyhEHinhkKhPTKs29BCrft1VI81UW8Z3YDR9aCvo0YdcTBUxSmlSREpjYAsYZRfNu7vm3b0V+oGRf/qcqGtm+9k6aTWCoBAUQyqagKtQWsg3fgx1ZkCRY6/bjJlin5q1c9R1z8musiBABBJERHogu+dHYZqEdBcCMZCPs2ppafTGZZwPgBM67ENVARq8ZoS5unAZRSMht3CjovMNrQbJO/uxbYEBXqW8xGKUEBUwW6I420gkuuN0YnVTf2Ahnwfmu5scPcMX4SxYKCoXQlaAwJLGOUx4qb0FmH6c3+tb2D0Dz0hHMdwbK00MlQFPyzasCzaISAthJmwM7aVtqw0IgPSZSkONI1hQ314qH6rqWYnB03hHGIbBkRKkySQurwWuLE/FBsGZrAUQEQoSefuRTybAAA1UiruuAgJg26AeatIWKrYns8HgGlY/sCRXFl4+ixzTF0Mki9fjG02+TqOHr2+hMy4FcB1Hper/tVK1yV0sejfnBU2Mgb1rxAl7nUk96xr9tZnlLrBhBJAEykAqUHrOh1hTe6CDG8J5qd6BiFgEHhLFy9d0r1YSlmTjxBRIEOZixBWZ/vSjuzijrbFndnFXe3L2rK9hrBBBU2cXj2ZU/Vn1Q0reuoJPWqyC612BzRBmbhTdXah1MogtnUpQDdtBYAMoRQ49/bytgQgqEG3+PS58uJYmG8Cz34FcNP1AMasUdDg1fhUi5QUp/Js1LHFdoObRUFQn2k2yUajTmHVF1Gk8z5PGiSJp62yX0Xd20AGcEuhf3i/0iopzPXL1p04fRRNmzwFpA3DaV+wMJNp54wXS64MlCYZHl/BhGlnLcMploYLpRGtZZ2QP2od2tDaja5tKGtDq4vDGraGhSZOoH0NSlOgysZBza+JEL8iFOMawdPVHL4hewBzsQIQ8z0AuAl2vzRscTo9pAs+aUJbmMvb/KP9YPKWO3sBGsWFdVwwtXBpbiE21fXyFYoYRwekiwFPGuUOMAOoX5vKOGpX/tHHPvbfP/zh4RHXuGbe/4ZmfiroH4KoUiqTzADnRFqXvK7u5R1tCy0rkcuNFDwXEYh0VThEAFJJhiyTXmiZycHhC5oUNNoOROQ9DYG5+c4GUVCoHdIaLGZ0OaokkTP/7DCVKutFG0wDEWP3CZc7yTAb1fl8D2BeBXS9zfSuvxCImqWcGgz0Tg3pQgAEzOLW0iwEujwC2iS0r1v5Qg2rGevpnapPZ3MfuJlTgrjeI0PtSR0QaEKG3DGjJtWcc13wOxct/O1//9uFghJc3CLoH4KoL/0NK9ZnMm1eodi9cMWinhVa08WLF7Ztu/MXf/Hdvb29vu+zyCEIn6tVYJlOe7aXIY/7cBtm8aBOeQV1Y3r1bWQCCtf4cNHpUCkAAP9CDtwg9ECs/9yhUdTbWGvOgB6I5iVA83MAN0LIl7pWOgtG1zPRaGVzqAEtDoigNAWaXBmvJoyRBjXIB5t6wjFuP00mEK1YptA4rhhAIIEz0sRsoSrb6hnnquS1L+j8yuceTSRs39eGYdy0Xd8G9CdCxEAGC9o7u9oXiILZ27ni6sCV5cuX/97v/e4dd2xbtmzpX3z8T//qrw46ySToBr4btZa2lWxv6x0evqhIx9CSGJ0HrqdiqtO8GFkjjJEnKyBXgi0oUMhY/QZsbOL961dkY3OViS3O4UkatJW3XgNgeAHOcwK3QgVwg62BJk2QMIo7LqqREgDwbMK5exGUJM70e6MxFzdW9B7ky7L3MmfliU1qmPWth3jd8G1ETQj1rcLGF2l4qaYXj94kyUKADEETs0RodsY41yWvvX3BN772rYcffODa0X9O8P513wIyZESUprbuTO/gUH9vb++f/dmfvvrVr5FSXrp06d57X5VMOlrG0sqotbTNVCq1ALRqYVMcSQHqGvtVp5DouEZkhBiBFEGgKFDkq7oyonmspJWoLLbcnFpnGIECjW2J5N292g2YbRR2XKRhFwWbTTFIDE1N8wFguo+tJSr8I5GvbpDSr6ECuH6cT/PG9uqPOKOcW9xzmZlcF/zExi7M2BDoGIWGbhoCquNtIrgQvdqjLgIxreA46K/ew0AX/XCslBiyhGDIyuj/jW8+eP99IyPerYb+4ReJROKnTz1bGvYK+dHunp6/+Iu/6OjovHLlihDM9/3Va9asXbchX8iz2MMBqLVM2GnDcuLFtc1Df40KsaY1wgTga2tZGxpMS1Ijnnt8oDYFFjM/CDH6YGgaPYnVCE0+DEy1Api+yZu41yZfloUqlpj3AppOsSUAeEf6dd4HAHQMa3U73CAxAGcy2sckUE3ZVl3qXa0AgKQmDeEID1XRPzqpq+t3uEPD9FD9pG4jfdwQMCKoQWM2KhDIk6TKsGekbF3yy+j/qvtGRjzLsm7aaa8W6A8AjuM8/sSTL+7eUyoVe8ro3zE6OmqaBgCGz/rTP/2TZDKplGpRYhJnIptaGFMRNqfbjWMckTBfPzdAUoPUECgIdNl9PTbGNwyLxJ+9E5gcnniiTTeA2iL6nSJwDGtNB3kKLe4e6S+PBNF8AJimQ+8dGaC8DwjMMa017RBovBH67IgYrltBIH8CycgU9mCMzfm0KgkCBVJRoFAwszcDsl4M2jg0RHXz/dEw0OAEGa0Vao3EuC3YjcGAynY0muSoBwgcuQ9B55Ker399etB/bvH+Dei/a89e0iqK/kIIqmzCKRaL3d09b3rTmwb6+znnLYoAZQhTcKtm/Nnoy9QcBprou+pHqQlNxjOWdiVJTb6MpheNxFHMr2udnYw7MobjsUC+qrqFo8lmH2QRQBE6pr2mkzyNFveO9IPUyHC+AripKSCGVPTdE0NoMvKVtaodHKNuS8G1s5AT4Xyahq3A4qX9fXKoBJqYYEZPKkIBNcE6RDwDNNTBRwPWN7u8UYvYRGMNKquCxxl3vWJntuPrX/vmQ/fPo/9erVV3d3cU/etONMby+fyHP/zhX/7lX+67fFkIEZf9EDJuWUnQutzajYJsnNlqvLdHNSHgnKct8iQgeKeGqegDYmSHT4PhR/NMeNNYeEwoijtXxp7r8rW1qg0TBgDoou+dGAKD0Y3AuRPVUUDzPYAZ8d+vXBDXtd5r5QbBEIq+d3IQTU6+tle3Y9JsXFY87Yw/tSiuKdroC/cyIklNvgKpy5dus5qT6u3eoqDfkObrpgZybGY3geOJGkrDI53tnV//u0cfuPvea0T/adH8VFH+BkT/MNMlopGRkf/2B3/w3ve+9/KlyxCuQm4csUKG9e3Q5qkOaF0NNFk6ky8p0CDDdc0NJUJTKqBb9YEopiswbtVLLXwgAm2tbmcJEwioGHgnhyIbT2+AhSXVk3U+AEx7nYWWqJAtcvyPfOZ2gTackrV3pUDpmTT7pNZXS30Shwiu8s+NAKIqBtbqDnSMij9EU1O3GfqB6q5tDTGzYDSpQf/IBkLGmIRuu+Nrf/sv999z743A+wdBEAL9jYn+1RNNaz08PPz7f/AHv/Irvzw6PFjyPM4557y62bfVCVIvzqHWYaCK1AhSG11JFIwCrUuBGiwBx0bCJ0Y4ENds0E1bP5u1Q7EpPLWggFxVfp+c4Y2C/hFiiuF8BTDtBmdAgXaP9KPFyVPWmo7pJ1uuxaOiLHFBFHym0J+oJZPbLMNgSCU/uJRDqJyXvH5fY4PxL0Xrbmq0k4Q4t0iYSOIfEwMYMuXLj//xXz5w9z3Dw7PM/IRPTCZTAHAjo3+VCCKi3MjIBz/0oUe/8tV1q1f39/cPDQ35vl9W3iNqHcBEmo/NOt3mgT4ECgiU1p5SQyVALCe2GhpVwtAQP6jJlbpFKUD19kQT6Qwj1Lpugbohcm0E8JW1uh0dAwB03veO9DecDPMB4Jq9lqT2ygFA22s6sX6O9MYYBbCdu3vBvbZRgHjah1pQQLGySwKtQXB5taDyPgUaDW4vb4fQFKjZ6VNHv40yQi3mDGjqAj4hhMp7W+6+8zWvftB1pWWZs4X+RBQEgSEMX/rf+9FjUkpN+kZG/2gdUCgUVq1a/YlPfOIv//Iv3/a2t3V2dgKAEMZQ7nKxOAKcTUJKEFsKa0KDi/YEeRII1FApsr6tXhBc9qmGOAVBc6HZfD5DnJFcixMMgaTGtkTyrl7tBixhFHZcGGsI4DoKQSDQ1pp25piAQHnfOzIwV0wv5pIVBJocdKXaumGObs2MEBH5FARqNH6mFi8MbUqmqpy+BuDoX8qTJyG08+VY3+ytT9B0fQmvm8oFgAmJfMZDfznqbrn7zh9867GuBd1KMc5xttDf930uuAb65COf/PSnPnns+NFsJuv7/o2M/rWzjPNcLicM44EHHvj4xz/+G7/xG4zzdCZV8nKTT4koXqITGj9LDQA654Ub2BsFo7EC4uaObjw71KIroBtGPmPOPRRYG1IbI8ueguLuGnCUAl0OkzhPAc1cAOAVtz1f3zijFjVTaD6FtTBjo+p4uxupRX8YAKX2L40CABV9szeDtgClG1f+NtP6tRenuN8y+YsHAQCEIeSou+WuO3/w7e92dy8qlZRhsNBc4Dp3fYnIdV0uBBL+6Sc/9sLu53ib+aWvfL6vr08IobVqDgA3DvpXb5xzpdTw8PDQ0NDQ0BBpzZAxJso+nwh1/8bxzKHGoS2leZuNHEGR9mR5QbGmGMVBVB0AkX0DGhrPMRqzFKDWS62hrqddHgELj+w0cgDXGC00lA1TCdDic8jxjs0RBdANNgtWtxamVNhxgdmGLgXJuxdj+1TXwtB4gp/Yzb0Ud3VpAkRypbxSAArbAICMNfXiaKzBzlanPrWCeRwL/XPulrvu/MF3vtu9sKdYVKbJp4b+19719X0/k84g4sc+/tGd25+xUyk0jJNHjj2745lsJhsEsoraNyz6V188lUr19/d/5StfyWSyhdKoDLyKEKU+AuCET75K+o+MgSLSGnytRz1AbLT9aCB5Gs/MOMSP9YxrniBrcZ4hILgyeXcvz9pAoEZKxRcvgD0bq2BulimwuVMBxMyCdczwLNiEU4BIJoIMpxP9ASB26SvEGTFSfV9OEwimBkq6GFCgUaDRnYJAlSE5dl4/lg2YoMC/IRBEck8hhMy5W+6eHvS/9q6vbduHjh360//zx7u2bzfSKaU1Kc0S4rHHvrn/4D4n4VS7wTc4+iNiMpn86le/ms/nueBXBy4CUlwgpsmdghqAMZG2SCpEVHmfNDRJzqAxDDRifey8IcQ1h+MIImgxKaaINFUtqW+IZZAIIAmTc3IKbK5RQJYoN7iIwvmUmVwMORkFmKoMTzrCWt1enrqa+pR5C/SvXT9lyTFnjDOOiEhYNnus1wIFV/Jq1ANN5GveZgNnjf4NzXncZLu7zWxDlPc3Kuj/7dlH/yDw27Lt3/ju13/vI//Pzp3PY8pUWgEAIQFjQ1f6n3nhKS5E+c4bG/0BoL29/a//+q+/8IUvtLe3l9xCoTgC1SGA1p/IRKxNmGOAYOFqYpnzQDXns9S4DSK6ApriOgSN51v0VB+DaaTaVaYJk4a1oo18DYg30CpgBFC6NgVmi3k30Bljgqp7wQw+/q4Jui5CINso7jivhkuAyBzTWtkG/nilyVjVbisVRPkiQUTQmnyPAqlGCypXINcjKUlJRGTAGOMMGRIgMvR1cCEHDLUb8LSFlgCtmoyaqYVby3grEFrhS4WEEIYhR9wtd2+7QdC/va3zi1///COf/TTaJjNN0hqwPL+jtUZH/OTJH1+8dCHppKSUcwL9v/jFLy5atKjkFs9deqn8t7QaUCrnDDj+50rEkyYwJAAdKD3iAmPxdE2jZiwqJaC6kcPmvXJAMRvo4tkhqqnUEsJa2a49xWxxg0iAKlQwr/MpmDs3PlfeKHKkQDPHSGzt0cXA6E4WXrxEnqq0hVssiEAY6/tpeTABCJZ5aAUwRM7clwb8Y4NoNc2n4Ni7JDGyX6kZiGvoT0qDVr/xK7/1xod/1klnNm3a6spAkxLCCPIFCgJyg3IyojUQcsZFpwMSGGdUCtSQiyKyPKSVIG8iKX/spFf5C2Scq1yI/o/dKOj/jc8/8tlPs6RZhlECNAWzOPkq9LunQA6MDGx52dbaIb/h0b9YKpy5eDTwXWAcsPUHVPuYsMW/yjnA0OxOhZI2nff1UAkYjrkKCRuzAaxz/qhrLxO2GBCsTi/EdSywbADHLJG8ZzEKxmzhnRj0DvfHXGjXVwKEHKHgJx9e6dyxiKTW+WDos3vnUAyYYwthyi5ANPPey5NxBIJi4B4fTLysW3sydc/i/E/PkCdB4OTHlSObM5qIeEQGSoFSv/3r//n1D7yhWCxsvW2rIYyR/AgQjBZGz144e/nKpbNnTyEXO/e9qLV2SyXvzJBcbKPBiTQ4CAxIKc4FABBpQAyhcPyhlXFzx8hlzDgDX935ynu+89Vv3WDob2kKl+Y0Qx+BYLt3vHDygddu2vCyXC7HOZsD6H/paBC4wHnVHy1yFtH4K7QalutqYikTTUFEgKgKPmkNjMd4tFH9OhfC+LOCqC4GVFdIUsVJF7FxdzS0qGNKgXP/ct6W0HlfFXzv1DCY0+QCdM1G0MgrcSvcnwzzG8FmqA6wBbAQWPH6beCKPTMr3yJDGvX88znnzl7yJBocDV7ewzUFRXYLzQ8iglKk1G+//z+/9r7XXbnaF1rBaNIMGSK2pdsWblmIiCEYDeeGBRdnL5w5f+Gc2ZE61P8SKLg4eOnMhf0q0P5QoVb+GQwAkHHGeYhgDUA20ZBQ8SNAjqCUZvDo577Su6hnNK+sWUf/b37hkUc+zZKWri6rovolHljRmRj8849+9kO/9eGkkwyCIDThuUHR3y2cuXw0kF4Z/Vnj2FQNVileUB+7V46nTOAIikhplfNq/E/81t/oOjkshxyKbB+rzh5Wgb62UIxqG+rrqoTIPRhdLwzMEkAEDCFQ3ukhENfFCnT8DWWI5d5kBaDmA8AMK0GJt9nOvYvz3z2KGavRE2K6IH58a9rKG7OEf25EF3wg4BkreU/v6PdeQtOkKa+qiEF/XUX//oGrIY4QEat0cQIZuL4bBgMAsAyLgNauWrd541Yt1QP6lYYQuWLe/xnX9dxd+3aapnni1ImLF86fOndKK+25JVUMalGBAwgBRFyIcPqUyrhZ/ydFSWcsEwgMmSr4//kj/2XFsqX5GwX9/54lbV2dd6viE9bbjQCh4H1nLm7f9fybXvvznjcUei/PAfSvwivW2/qX75+Y0w4BcCYydrhITo16lW3SE5hfwSiB2bSEEpu2SGLTg6OFS3M9EWhss507FumSRJO7hwYw0DTrUItAvsa2RPLli3VRos1Luy/PIQ3onKoAQiXo0QEqBJgQgDDVsVucJMJP4CUF804NQaBBMGCMNEFzTBr3d7WQ3o+B/iEuVLNUQxgRlwdNRJ7nua4LCIgMATjnqVQ6m21/+8+9Uwjh+R7n/OKli0Lwi5cvHjt62HISz7/wnO97w6MjV/suo+Bq1CtrBQQAAZgCGeOMA4DWmhomCxhwxtSw+8GP/O7H/+TPSiU95Wmva0R/pZSUQXtbxxe/9YVHPvf3zLE11CE/YCVdrafLSWvmGF/7+pfXrFi7esWafGGUMTbRzY6IAJBIJGYW/XsWFd3imb6XIujfkCxjGXBZ9X6sg+nYmgABFLGshRYnTchQFXzQBAZOyPSpOW2H+oXD0LBzGGLeBjb9gGrUIkmFDEFrNE3/fI7yPmSt8vDt7G6CBEDBQBOawjs6AFIjx2nLSucDQMMwMGmN1TZA826gFkTNTLcBMNDuqaHExi7ypb2qvZAySVWuwMkbQNQc3kP0l+q3PzAO+jfojkI8qt5Z/VprrbXveW7oKMAY617YjYiLe5e+6hUPcMbe/fb3cM5H87nLfZcMw3hm+9OGMI6fOr53/55EInH2/Fkq+TLktwwAgYDIDCO0KgMAOVT64O//7sf/+M8KRS04hlaV1xn9pZJI0N7W+cVvfeGRz/89SyY0AWhdA0oaq69BCKD0088/uXTx0gYUHhv9ici2rB//9MkXd+0m0g3bXaYN/b3imSvHAuUCFzWGHStqLqwvyGLYlSjnTvWPJ562wOAgFRGpnAecTcLyLwbNy4VVJDZQjSCqS5PrmwHN7KKnrTWdYHMg0HnPP58Dk094GR/NOPpXTmjkOLcQdS5VAMiRSrLw5NnsOzfqgp+8d8noT05TKZhQu3UmuwLIkEZc/9yIc8ciPepbK9rJYOCrSbCBFEl5aujPorz/2OgfDQCt0L/6hWEY4deMMSklY6xYLJRKRUQ0DIMxlk6luzq7GGd333m3YZh+4CulAOmlE8euXr26Y/eOhJ348VOP9129LKXO9w8Cgg4ACEL0L84S+mutAxlYhlXy3C99+4uPfOHvmZPQVaQjqEedcEq2UTFDRMw2n/nJTzas3/iqe+4fGKxbwjVG7i+EGM7lDhw6bBiip6fnYx/72Iygf/+xQLnAeKN0ErEG62EcYxC/fxHjOgCa0Bai0wEiZnCZ8yBQjRTfpArsatYfHwPqu8HQ3BCOdI8Zgq+M3jRzDMoHEOhragBMX7mADMn1k69dxdtsXZRqsFR48mxZHT4fAGYKdStjKVMfu51uyqjWBsj7gACCWcvbvENXUQgCmsrvChWfMgClf/sDH3rtfa+dRvQPOY0Q/av/DTEu9JcPbYdd3+WM+77POTcMwzAMhuKebS+3TOsdb32Xk0gM50aIguGRoV17dwshHn/yJ2tWrvhv/+XDpZLms4T+nu9lU9ldh3Z//O/+9+BQPzoJDVjek97A+0e6lfFzthb/4b99b82KNclEUipZZYFaoT8RGYbxwos7fd8vlUq/8zu/093dPTQ0NJ3o7xfPDBwLVMj8VDvXFDokRs6gsldatDFT9XiI9/RGAALRk2JJgwIFiPJKHgiAQ/nF6Vq0ErExAOrqABzzpRRBwjAXpcmVaDL3aD/KmWsA0CTCAwIoqA0nQ2X/9nwFMLMBgAg0oWNYa9q9A1dAXMNSiGmhjKptAKmBM5Yy7fWd3r6+xisnJj9qYTGEAFonTPvf/cpvPnTvwwOD/TOK/iF7U0V/xhivv4V3CsELhUKpVBJCFIp527I5Ty5f2rFx/UYh4L3vfjcAlFxibDbRf8+RvR/71P+bHx1llq21Cm2Rav3JhiIgsqgmGiOIiJni/IlTTz3307e96R0juRHO+RjoHx7YQqFw/uJF3/df97rXrV+/fmRkZLrR/6VA+cB4Dd/DN92c6ZepUWqc3qDIRvVonwAADTS604CIBidf6aJf3gCDYxlzTu4Si+0TRLn+ahEQZZAQQBJLm9bKdvIUy9rlBkDGmrbte1OODpIwaVir28nXcD3y0Vt7EjgsrIpPnlMDJeDIkoa1qh18dQ1jt9PfBkCL62LgbOnBNnuiJ0QclUlSverlDz1470P5wqgmPaPoH1YAY6A/51wIEZYCVngzLcYYIgRBMJIrDI+4udGgUFAMZxX9j+776Cf/KF8sMNvWWjeK3AFiRqVamGWSUmjzp59/cmBwwLbsUAfVCv3Du6SUQSA9z1+9enUymdRT3VVSh/5fqqD/4EuB9spWKLXh3oa/KHJn9VtWubP6MFb9AgEQGANNLGOxpEAGzOZyoESSgGHjUYIJ2EvgmGc4NXuc0HgzMQieTGzpZgkBRDrv+xfGbABcn+u90jYHx7DXdJCnWMLIP3mGXDklccp8AJhMBYAGBwJQRKEoeBY1AJH9wJT3/HMjaHLQGi2OFp/iyxEQEZrmE0/96MN/8rvIsLO9M7QpDuF7ttCfMSaEEEJEH2YYhmmapmkaInwUzCr6/69CqcAsS9dsHlq5WMQhVsP2XMZyA4NPbf9pKIQdA/3L9zBGWqfTqY0bN5ZKJTalzdVR9P/Sl77U3dVT8PJnho4H2gfGy5csRhC8EfSh8VuIxobK3tqmyGGtaGcmB4PrQAd9o5WtMvXPih38HtMMapwLJ8YHNC4eIDLLCN8GyaYGAM1OA6By4bMy7cNxznWA52AAQACp3SNX0eK6JFMvX4JZe4YrrwlxguU2wPkclQIg4Fk7saUbikFjdUITPe1I6wDo2OH9f/QX/+PxZx5PJJKGMKpZ7Y2A/uE94bfhi80O+gd+NpnZc3jvH//N/1soFZhpaq0hMt5V9RKO+xBxDNgiIDTFdx/7xvlL59LpTJjRt0J/qG3mLe9uvEb0//KXv9zW1g6cLpfOB8qFsBGNlcZ1g/VCQ01Qy/2bsL62vhyBITAEqUSXI7pTBMAcQw0UyQ3KDiss7ldM1GJ6qlDb8EipISESL+tSJYkm984OY6Br8gqa0aGv8dYUlgLnnl7engAiPep5RwfnyibIOWoGB8iQpPZPDYfrTdDg078VesrSAoN5Lw2oYRc4I6kT6xdgcry9lTTO72OOc+ylQ5/86z//2ve+IrW07YTUEupFnzcG+s/CZkettBf4GTu17+TBP/7Mn+QHh5GbmnQ9d4E1+nuCe4vrklxExr/+na/m86OcsZa5PyIAKK0BWT6fP3DgQCKRmCwFFEX/Rx99NJPNOk7il975C8uWLAOlWHOaH0YCVl8TNObjGBMMqkQQlMsIa3UHmhwNhhzlSIVoqoIsi833J5vzT4AvajYlRASprRXtPGWG+nr3pQEqyus0bTv+DDAwW5RLsUB7R+fMJsi5WgGEF4l/ajjcDMOzdvLexeAFk3TfnhFnKOQMCn5xfx9zDPKUtbyNDBYvCMOJBh6tNbNslk185Ztf+u0P//vdB3b1LFwkhKiCyy2L/kopL/DSPHE4d+oTw98y3rY69eAaTHDQAKWg3PtlkUS1DKDYkgqK+1SICAx+dP+Bo8ePJJMpKWUr9AcAwbkphGmap0+fLhaLk1pW0YD+6XQ6lXTe9vNvymYyBjcq7VBsJPGjYtYGUohBHV8EcSwQQ5BadKeMxRkAYglDDrnySh6qwvbwGDZ7vU2aAsIJXZGxNnCeMhal0DYASRcC99AVSAjQs98AIF9ju5O8d7EuSrS4d2wAGcJcI4E4zMGbGiylH16JJkeLlw5e9Y8MYEJM1H0TrtkWtMXjERC0BoaJTQvDq8s/Naz6CmjwSV0LjR0BIgJiQnjF4osHdtqG3dXVnU6mS26Jc35ron8gAwBoS2YPq/N/df6rRXAt2zaXphO3LTS6kyxhqkJAnoKyI1Moi6yS2hXvASK0BLOFdlV5521Df5gq0z0Mz1w4vX7dxmw6o5RqJQlNOk7flSsDQ8NHjhx5+ctfvmzZskKhMBEhUBz6J9/+5p9L2HaoVd1/dC+VZxGw3LmtkjCsRYs7ug6s+khqKCAANDh3LeZZCzSgyYt7L+mCD9XNpg2UUcNYQMMvghaFQjNh1VhsYf2dkW+JgPPkvYtFm40G804MFndejN96f50bAGFNSZh5eCVyxhwz/+NT/rEB5Ah6vgK4DvPASgMi+dpe04EpkyRdvzbAGJexwb0zwyA1ELCkaa/vjKGAaPJnHoHWGi3T9/1Pf/qTH/34/8gVcl0LusLYcKuhvx/4lmF50v/R84//2Vf/Ml/KJ9JJMlB7ChDMFe2p+5d3vH1j5tWrnLsWG4szyBkaHHwJngRfhp9O/AoEApAEkkDqsqsdR96RED3pfnN095n9tpVo1QlARD8I7t52p2UayVTyr/7yL/v7+9PpdOgoNwX0dxwnkNIP/FWLVhjJFGkVQ8qzaPqPjVwQq+8HNOwK5ghSid60tTQLBCxpBP1FeaUAJm9EYYwUEwxrRQZgC1KodUWAk7zOFLGMZS5vp0ChJfyLo1AK4PpMAIx7C7S1tgMdAzSB0nOxAzwnKwDkSL5mSSOxtYeKUrTZuZ+eAaUbT4vpSOonWzEgIiptruowelLkKdFm51+8EPPepsyQAnLbHL56dc+hPX7gr1u93jCMIAiqfjU3P/r7vm3ZBbf4B5/4w8f+7WuFU4P+S0MqV9KKjK4kmpw8Rb4EIJG1zd6MuShlLW8zl7WhwXm7I7ocRCRPokAEDPcBaE+RVMAAOYr2BDqC2YZos8UCR6RtnjK5YxiWffjc0eU9y5cu6HU9t6EJXwYrpVLJZLFQOn/x0tDg4HPPP//QQw+l02nXdaOzxBNEf8/zGGNaa0S256V9xUIOuagzb6hFAqrEhqbFLw04zCLDzwxAU+qVy3ibDURoisKO83rUA8HrUvtqCt+cv7O47WOtwB/HEGFh/EwGRygGiTsWJTZ2hSG58Pw5NVRqWQHMaC+wYZhaIOQD597Fia3d5CtdDIb+cc/cWgUzZwMAQyAwlrcltiwkV4Fg/ulhdTkPBovRfY+VekzfchiIeELkPWxLOJu6yZMsaXinh9XlJhbomrogGk1jZGhwz/Mv5oLC6hVr27JZ3/dDZL8V0L/olT7yV//t5ImDLJkBk2lX+qeH3KP9QV9e5X2eMpnFmSm0J8lXIIkQkYGxICk6HJG1jXZbLEwbC1NGd5IJpoqByFhmT1JkbJFNsKTJEwZ3jLLBS8WcgHGmUGup1y9Z2zgBUOnWIKJSat2a1W7JvdI/kMvlnn322WoMaFaFjov+RKS1TjupodzQqXPHmTCoOTdvxuIq1jfwNlGyiCN4yliaTd29mALNbMM/M+we6GvU10c7DdGsP/Y3wpjrQsd2Ece4eEAAnKVeuVx0JABRF7zcvx2v/F0TGducqSUwIXWGBk89vEJ0OgBAxSD/byfHUXzMB4BpvMm+QvK+pSiQpa3g4qh/4Co6opF9m842wMQeTwCcq5yXursXAFnSVCOut/8K2mNKlWhiegqsIQcKzhLGiRNH/vXx72eybffc+fLA96WSoR10M+7fTOj/e3/5kdOnjrBURitV9jkwBTBUV4v+qaHSkavB5bwuBCxpIgCYHBkDReQrCjQFKmzLh0imPaVdySxRniwJUVmHmw4JWWiiCgioSgHL67M7D7ct6NywZmOpVIwCenVKgIgCKdevW1sqlvquXg1jwIMPPtjW1ua6brVjr7XWWgshstnsJz7xiVboH7q62qadK43uO7YHuKjtj6tr52L8jFuUxK/1AxAQgQgFSz+4QmRtQCRfjfzgpbL9TrSGaAgwUE/1RMVIiDE1AYxZBGBT+h+NBwigNKbMzGtWkQaeMoq7LnkHr4It6rTUeH3FftERMIN3vHMjaGApc/SHx72DV+dcA2BuBoDKiZ56aAUmDCAgX7oHrpJu6mhMR1I/aRaIIRUDa22n0ZOmUiA6EsUDV8ibgHBtzP26zekSASHjSsmdu573pexe2NPR3um6pdDN7WZG/5NHWDKttWr01TA4CA6a1GDRPz3snhx0jw2QK4OLOZLEbEGBCg3ukTMkQIbalboYMFswU5TNx6QuK0w0yRGXXKmGS7K/qHKeKniIOJQfuXPzttAZomqw2tCHD4Jg3ZrVxVLpytX+kZHc9u3b77777vb29nA8mIhSqZRlWVrrv//7v//yl7+cyWRi0b/6YUstdx7dXZ5vaFhZgfVyzygyNvd+w7sYgieT9y51bl+kiwFPGoXdl4PTQ9CwXjE6LgBNr1klo1izHgnrAkMDidQ8n4FNGyawbACXvHeJvXYBKY2Cjz51Wg2UoGEVIE5Xgk+TgyBfWxsWOHf1giK0eGnnZf/4EDKcWxrQuVoBIEeSkTZAu5178gzIWW0DVFMZRPCVzPnJbb0UKNGRkAPF4MgA2qLFZiUc77fX52JY/zPGmOAHXtz1wr7td91574qlKzzfC7NLVrndROj/+6dPHWXJjFaq6ZhE3PA5K3saB1peHJWXR/1Lo97pYf/MsH96WI14VJJysKSGXV2SYRhQOU8XfF3w/St5NeypnKdGPCoEuhiUxwwRgCEKlhsYWNizaOWyVSHtFkX/aEEgpVy/dk2xVOq7crVYLDz2ne/0918VwlBK2bZ94MCBF1988aMf/ejevXsty0qnUrHoH55OSqnObMexcycHB/uQi0j6THGimiatJzU1chVhwsi+YQ0AoCnIU7nHT1T8RLHuKc0vCxWBaeOoHcRLfVo2hrGR+cF6OkgTGLztTetBMGYL99hA4SenwOaNlwrOjAX0RBoAL1+S2NpDvtKFObYHGOa0GVxNGFOUEO54Esxa0eYdvIKGMdYY3pQWfk341epHgs+OqKESy9gU6MS6zsLTZ8vGVTQBbVnMw7DR2IvKG/XCKVTe7ly9cvl//v/+8OH7Hn7Hz70zm2nLF0aFEGFCehOh/xGWTGulKiI8aLHvkEBX5pgsAUCgiHwJAKBR9hdkXx4AQBJrs0WHrYZ9PeJGmqhQLuQ5Ni9nRkN8+ZtfXLVs9YKOBSW30e8hVAcxxgioWCy95qEHAGHvvgOM4fe+9/3vfOexzs6OZDJ17tw5zjkACiGymfTbfv5NTiIG/au7fRiyRZ3dJ04cQAupuoanAf2p6UxpNlsOf6Z09g0beNbWpYCZbOgHJ6ngg1lZ/Fu2SK0sWmFQ5zbKoLb6Mbrzq/H8bD6NMYYvbWVPjQi+Mtd28pRJipAz//RQOBIMU3NantbEnCSBY5jLsuQpYIw8f27tAb4ZegAAIK8UUg8tBwSWstSw6+3vq8uyZ5EF4gh5ny9w7PULqBiIjkThxYtUqozXxxM747FAzTM4kaSMtEbTKORzB7fvPjNwfu3qdV0LuqSUgFgF97mI/p7vJaxEI/o3Wzs0HzuKbKYlikRNAIbAeShnREswS2hXkdIg4riO5sFgzrTnCctat3pddSageS6sTN1ItXLZ8pUrlhWLJdfzheCu6+VyOcuyhGF0tLe98t57XvWKey3L8n2/lYGEVto0zf6RwSOnDkE4FDauHRvGLVVHAMYgUNaGrsxDK8lTPGV5p4fzT5wESzQ5vmFk5gDiLSVY/dhBw1PGqQDiape6HrVMbFtsrekApUnpkR+8RDXvT7xW/oeujf+RxLJ2+9s2gNQsY+UfP+XuvzIXGwBzOQAgkNTm8jZjWZZcJToShRcvka+A3wAsUDgRJljyzkU6UMwxdSnwjw7EaIFa/bpY6n+sR4bb2DlPmefPnX7sh9+ybPuh+14NREqpEOLnFvpLpQLfTyaS+VLhI3/132q8f6sA2cpcLFbsH0YFHQ6CGdqV5Klx6jOs5dRMiJPHjqxdt3FJ79Kq6VvsZED4J2cz6fVr16xYtnT1yhWbNmx42aaNa1ev3rh+3d133tG9cCERKaVaoX9111hHW8eLx/b5XmUVTIMH3Bjdo+gXitASC967tXyZEOV+eFyNeCBYTEyNDlHXxsqwfDbGqoCwvn+AsV51Te8NmpSgiljGzrx+NSCyhOGfGynuOF8ZT8MJdICnlf9p4p+h4CcfXOFs7aZAk1S5bx9TV4uIc68BMIcpIGRIivzTw84rl1LJDd03yZPTw+Nc834YtIV34ErxwJXEpoXkqdQ9S0afOENat1gSWR1PbSqc69ZqY63vF1c3EJDSCk1La/UPn/3USD73ugdfv/W2LSOjI1UiaG6gv5SkdcJO9PX3ffQf/+zUycNlzU/dMW8B2NTacQ8nKR2h+gATFR8a/Fs//MaihT2mYWrSZQPXpq2c4Z2+HwBAezbLOjrKdwIAYhAEnudFHV5jdaKIqLSyDcs0zAJpBEbxvAqNYVlTAVbd9o6NLGXqQiDa7JF/fck/1g9Zq6JfbLL8pxa91ihZH/JRrMWWeWxyO4/2GAigeUqOIRSlva1LdDq6GICm/NNnQGowJr4Dclr5n+Z+AEPmiPJMXKC9Y3PPA25uTwJHTYGo4AMBb7MTt/dAsckU6BqHv6f8eESQyj0+gAYnqXjGMpdlwJXYquUbY4Eb90VVxjfWkVHIGSacr3z5c//5v/32i/t2trW1h95kcwX9lVLJZPoz3/rsv/ufHzh55jjWmJ9oCt+KGYvtDMNYA9jNDxhzWpuIwDDOHntp7+G9mXRGK9188VfRv3qTWnue53me7/t+EPi+XzX1GwP9q11l27DXLVkN0o+ZK6Z6wgXjmEZE8JW1qcvZ3K0DzbKWe3yg8Nw5SJug6iPHGJk7ADCKy+XrR8YQxnKRgwhfhBgfpAUzV7SBIjS5Ki8AEI1rU2eJ/yFJ4JjJu3p1UaIlvJcGq3Lh+QBwvY34vcP9asgFg5HUiQ0LMGlc6yzGNEUI0gQJo7T7srySR8HA4JnXrCqnMK18iceG/hhKt3K9scZ/RESgeVuq4BZ/6w/+4wc++Ote4Hcv7AagOYH+6VTmb77yd9/47hclMhSCxrDVpAnbtlyjG0fDr9OaJc1/ffy7x08dN01rDIvQhqUoVV1W1ERobPSvxoDbN90BpklaT8BQoT4YMASpMCE637qRtEaO5KvcT0+RK+ucU2M5z2auCeP6UnUSNYyMoTXRQQ1cU3N+4ylzXWdi/QLyJVqiuOcSFAPgeJ0S/nFlGoGy1nXyrA1So8FKB/ooUJPbmjkfAKZrRzwAFJ47zxyDXGWtbCeDk6LZgfzmU0UwfSVf3HOZOQaVAmtZlmWssd5e7Mo9hLG6cOUFsE0MKwIAKqVQCADcu+OF3/z939x/ZH86nanu/r0x0V9rXUV/5qSRIZFuVJjEcj40ni5wjLIJJ+BU0wzmjA9d6X9h3wuJhB3F61j0jw8JE0Z/QFSBTHW2Je9YWvZ/Yi3sOeOzVkCDd7zzZegYFJBoT+SfORsc6YekUSeqwRbr0qKqzWZpf+yw2LjjYK0iCgv9n9vQ5MAZubK46yIYrJb+zyr/g2F8WppBxwAGarBUeuHi3NoCf7MEgKpErhiUxaAGs1a0QTDZDZEzFiAIwGDu8QFQmoiYYybvWQxuxE8YJ1AEQGWn9hiNYoRWogsCIiTWnjx4aO8v/NrP//nf/vminkWd7R1EcCP6+2vtJJJ/85W/D9FfU5RaGZuUqb6tadL8TSAkaK1Yyn7iiX99YfcLmdbrYqYB/QEAINBBF8suX7XK3LoQq3/pRN4zQ8h5qVctd7b1ak8xxyjuvpR/5gykLdDNS9OgtaaI4lKTpqQ+Nk0Z1xCiWm0EGtsTiZd1a0+iYwSXcnq00qOONY6+zvyPahCAyjkq/4ebQAYKVTHogxUxaOi7YPFrEoNO3+PRYPJi3liaNXsz5GlzUSq/p4882VKqhBjv4dW8f6MZ91lzYV6+LImICQGGsfvFZ09eOptMJbdtucP3fIyIRGff4TkIbMv+0g8effQb/8hTmXAN8qTN5ampLGhg9huKyLIddEUFNP6KGIzOKyEiaeWpYMttW8v7zGcA/cOmsUZymDVQGDptDdiZpH8pB4SN+Rs1pQIMwVf2lu62N63XrkRLgK+u/sMO8nXkJKz39Zy4qw/Ur5yE+gG0hsq1ZXkRERcxhGKQun95YnM3BZoxHP72EdVfBHM8efd0+f/QBASgbVUBqJl//PTcFYDO/QognOYvBt7RfrQNXQicrT2QnII19HQXBbGt4EDyDif1yiXgqbFawTjeEEDDWr4Yz8UGq14ERB3urE2lvvaVL7zn/e9+9NuPJtNOKpXSWt8g213CbZeXrl5Cxidw/CdvBEOtFaLNwiGa0EetSYNpHD66/8zFM04i0bAuZrrQv1bcCDSvKv/MsLmszbm9tzzvhmPtqwKpwOadv7AZDY6IIPXgV/ZTSYHBm/7GuB4yxp3zrZoBjR4SUOcn0WwU0bDbEgGkZguc5N2LKVBoclXw/Ys5sJqGv/C6V/ORHZCJrd0saQIAFaV74MrU+0nzAQCmxRdIUenAFeQIUvM221rTAb683izQeK1g1V9AS2hXpu5ZAkkzMtLS/HRs4aNLcUlZ6ysqZmSGtNY8m0HL+Hcfev+Db73//OUzvYs6QtwPnURnEf3D/979sruIcZoQk0NTaeYiTDiXnFgKAoCIjz725eHRYUMY9Wvlpw/9ARAxkMGGpWvF8ULp1IC1vM25fVEtBsQdBtQACJ3v2owJTp4U7fboU6fdXZfQbhIjtOohw3jTBmN0IJBgrCUwEKP+dKX9soViQYICxRKisPsiFGWd+TPNTj+vZgCXEIkNC0hpEEwNlsIdkHNUAHozBICw91LacUnnfWCACcPe0AnNjdbpPzEm0wq+mh997lxoRlbWgzYXATTeKGfzRUgTh6jaL1JSEkNmWQf37HnHB9712L/9kAkwTa6U4hxnC/211korpVSpVAwHGlpq+ccqCCaN5uPN9U3kdxMIo+/82d2HdycSjiI1E+hfXTjT1dHV27mo9OIZ/+yI2RADmgdlfNn5nq3O7T3aVcwRhZ2X8k+exoxVyz9w4n83xiyjnzhTBBN4ChEIZq9uJ0VoCTXsFl64ACavpf80lYV601nYS2JtCWtNB5UkSxrFnRfLc2HzFcAss0AFf8ZZoKmeTGERkH/2nBosomAgeObVqyZgPR3rdkATWriB412HRJo0a0u9dOLYz7/rZ97/wQ8IAem0AaABaFZyfyklELieu3bZWifdRlGLhYkm+hQTDHCCDhtTa/FHNjTY1je+/7XT508lE8lqN3ga0b/KOGml2zPtQFTac8k/M1yOAboxBiBDGvXtzd3O5h414qMlyFUDj+6nQBOO2TOIOTBNFRPFVQbYIvMY47TE+u5XSZnrOhMbF4ad6vyLF2iotffnjcD/7L8CmuY0+s/9ADBxFmiyE2HTd3qhYDRYGH3uHHMMXfDt9QvM9QuoVP8O45EaJyrSmMhajHpqSGtiwmSZ9Ff+5fNv/fV3f/FbXzFNJgRSXD9rRtFfKRXutvR9P2k7GFodjJnoT+BDogkMgE3fSAoiyeC5Pc9JJcu9gWsA+lZ3EhFnfPPqTSgEARTDGLCszbmjrg5AhpT3rS3dC957u/IkGgyBBr68HzyJMdT/ZJQ/Yyf8k839Gw4ig/T9KwCRGUwPu4Xt5xvZf5znf+YDwJRZoNlrBZMmsI38s+fUQDHcM5V5eMVkrhOMN1WHMWlZgLH2tVIlo9SaZTLf/c5Xf+mX3/WXn/6E63u8yZTmeqA/kVZakyZN7akMaN0y7tFkPh9qZRBB0zcbVtFZmdYzzzx+6OShbDrbYBI3LegPAAyZH/hLFy7hph3ifXF3pA4AAk3IGeV9a3N31/vuIE3IEDlcfWSPu+8yGLz24jSBYxsL6ATjzCHXjQtMgGUKxT+uMtctsNd3alcyx8i/cD4m/Z+lBO4m5n9uigqgzALVa4FS1vgs0PVqBTcWAcXAXt8VUwRMkJlopnfGGLWfQEqmtRKZDG9L/ec/+ODG+7fs3L8ntLm/nugffiGlTDmpreu2gO+P1can1jogmp2J9LBngabxw5/+4MrQVVOYDaNh01UQKK1sK9GebgcpERkAFqNcECLlXLuC/qQ0aH31n/d4+y5jyhzHSIcmVjvihJ8Fzc3kBrVC3beZB1YAQzSYGnbzzen/LFG4Nf7HrfA/BFQMbg7+56YIABWXq9KBq2gykoq3J8zlWfDGY4GuQyu4uQgYKqIxXhEwPtHZkM7HDICNd0bXvYxUSgGwhHPq+LHXv/fN+UK+spD2+qF/OPbl+35okjOhD6saCWbFiIUaK1E0zPMnTuzYv6M6Fza96B8G5pSTvH3dVlAKK4vgwxhgrepIbFxob1204FfvIE3aV6LNzv30tLfrIqatulFVmgz6w3gNA5zYs6D1hHZJmus7rfWduiRZ0shvP0+DkfQfZyL9n+S4gCIQ3F7fSUqDwdSId3PwPzdJACizQNsvyEt5FAwEy7xhNQgG+rq3gsctAp4drwggGH/X9kQus1aXNLaQURMBETftlUuXU5lxvn7oT+UIoAlo7fK1IIzQYjOeqmn+Vk+YwqlbVDLNVy8pxVKJJ5//8YHjBxN2Itz+ON3NACJN2WSmRmUxAIDSvsvu0X7RnXLu6iUiUFpkrcKui/mfnsaMRUpP8lSZfAY2wQYAxT8982Al/R8q5Z8/D7aoE7DNdvpPrrQ2L3Q2d+tigJbIP3H65uB/bpYKgAA56rxf3H6epSwqBtbyNtaeIDmDgD71ImCwiAYDhMzDK4Fo/FRrOvYn1y0RbPX2iZTr/vF//R/pZEopDYDXDf1DrCRNUsr2dBs3rDrso/Hwvbr0qnEAeOzoAROq4WmiIvTQ7G10aPDFgzst05qJVjAABn6weEEvt+3y6xOg4JT3yVdGd9I/PVLc24e2KO67PPDPu0m2kP1M9qyebIYxEfY/1P4XAnNdp7V+gS5JljTzz5+noSIYbIz57eum4Y5WAPb6ThAMGVLRL/zkDGiau/4/N10AqHym7oGrVPSBgKXMxNZucMdzh57dImBdp33HInLVhFC+keaJdeVtvZ11vDeMjOli8f/5T//11a98UCmNyJS6rugfciau6y7pXtLZ0QVyvGk+mAxH1BxCqBG6Jwr0Y1b9WivmJJ9/4afP7nk2k8yo+g0201AQIPrS7+3qXd67EgKfISJDGvWsLT0L3ne7s7HLWJwO+vKFHRcHH90fGmSN83dNivyZ1LOgNWVU/acJHZF97apQ/KOGSoUw/dd0I1ywNf/nlOVs7dFFibbhHenXrpyL+99v5gAQXjDe0QE14oHBSGl7fScIPr4caLaKAJOToo5f2IQZC5r71VO+5MYfFovfRwNKpzoX/If3fcAwDB16yF1f9K9AHiGA53vxcUtH0ZzioW1SHyjBVFxcaPz7n9v7fMEt8IitxbTIQBGAgBiyrrYu0ApERPOjiAKdvHORWOCokVJiUzdwDmpM72iayeW5NP5OJygEqVevSrxsIRUDljTyz53Vg2Wl3KxfrRH7T2kuz/L2BEmFJisduDrOUZ0PALPoDp1/4jRaQhcDZ3O3tXkhhbH6OgtFJlIE2IJ8ybNW6pVLwVXTkO1eQ4rHhaDBwvvf82trVqzyfAnAQvLneqJ/eJNaCSbWLF0FSuLEE/xGs4dJyl0mdeyxnkBqKC8ItNZoWSdPHjl+7kTSSYZFwPSgf204jlYsWg7C0COevaWnrPnxFUuZpUNXc985IgdK5vI25/aectTEa6D+r7FjPMZDpMZOJ/3yxaoQoMXVQDH/3HmwBU1j+n/tL6AJjHJPEQWTl/Kl7RfmtP/zTRoAwo9EU+EnZyjvIyIIZq/rBDmFWD2FomGyRcBZNeKiJbSn0q9chlmLfD09RcDkSV5ElKVS18olH3jPr3HkQIxmCf3Db01hLO5aDDJAxPj1hGOEAWr9x0YfQDCxvbI0xRxTEwrxrR99s2/gimWYWutpRH9EDFSwuneVwSxz68IF77udtCalxYJEyPtrVxb3XPRPD5W1oUSgJqiXnSbyZwLPQo6QD1IvX8wXOOQrnjZGnz9PA9eW/sN0S70RSBLL2NbyNioGLGkWt5/Xef/maP/ebAGgPBDgSu/kEDqGLgTOtkW4IEmevtaBgOk98zijEW/wXw4gZxQolrU63rUJNMWMPs3Y5Re9lyHjUr3zrb+wce16PyBENlvoH646UVprrYAxig5tNSJjU/u2ygjpCHrr2PBAk1YENnBNjcEmZkAZmei/fH7n4V2WlWgOAFPP/QEQUEppG+aS993T+b7bKdAhUTH8rSMDX9gHAGByqM4JL29z7lgENJ5v6DUlE5O+ISIVpfmyhZnXrNb5gCXN0v6r+R+fxKRxTen/dFcMiAhekHzFEpY0iAgC7R68OjvjJvMBYKI3pXPfPgoyzImSqVcthWAKAwEzWAQAEdrc3X3JPdbPUpYuBs6di8x1nVQIJr1ZtFWHc6LvjhBRBz5LJT/8Hz+kiUIqftbQHwAQ/MDfsmYzS6Tq9gA3pOSt2H+KMjNUf4goplVA9RJSmuoZEf0VFNYAmiWcH/zk24dOHUon09EYcC3oH96pSNvc2rh0Q+D7jDFkMPCFfblvHwEiEAiagGHdnPCdkRhA14CM09gx1pR57SpMiHBceeRHJ6gUAMPrmv6P2/4NNFuQSt+/TLuKOWZx1yXvUD8yvGn4n5stAJQ3xZ8cVsMumlx7MvWKpeBMx1TwNJ9/CAxyPzpBpQAZkqLsa1dhQkzIxzQG8anxR3oSnC8F8k8+/Ee9C7t9HxDYbKF/dRoAAJRSWilAjHvnFEPxT3wepzlYUguEiheS1ntKx4TeeqsJghf2bXd9Fya5AXjs5WIMUWtaXmg3hEEc+j+7x913GdsTdb8fAQCLu+pjgIqlvCbGdE0XA4lAJWXfsche16kLPnPM4u5L/kv96JiznP7Hur/d2cM7k+RLNJh76Oo0KLPnA8CMt4KJ8k+cZrZBvuIZ21yeHd8b7jp3AogwYfgH+nKPn2BJU+f9xOaFqdesoqIcpwioAAs27melRq8gGv8aZogY+CvXb/id9/82ogACpcdBf9/3lVKkKfxiGtG/6qAZSLmgo6uzvROUwpip5kgADKcoaOztLjTe+uVxoa6JI6rJRqkyWkHND9NEzLR27Xx297E97Zk2qeS0oH94J4E2FIOS6v/n3e6+y5gy66a9qjNi2BQD9Hizu9M7LEYxmnrMWh3v2kSaUDCdcwe/cgCiDlTT8tuvPaXTAAa313eSVGgJdaVQ2n4BCG6m9P8mpIDCVnD+x6dlXx4FA4NlXr9qek6IaTkLqye5IkiZ+efOqREXbaFG/fQrlmDWokCP4XMcQXkMy3wEFv6rbgFDjADc2NQQY7rgf+Q3P8Q5uK4kGgv9fd/3PM+2bE264BZtyw6CYHrRP3xTUgYpO5m0k6BVfGLeeGx1XTxoqAliqyWKfDER0n+sYA4x4YFqgI2W+dQLP708cFlwoxnrp4b+CBiA7FFt/J9Pufsuli3+Y43vwhiw+5J/ethc1ioGXKuOYNK931cs4VmbSgFPWaPPnaMRN/RHmfp1NQPpPxUDc8MCZ3OPLgbMEqM/PnWTtX9v0h4AAXKkYlDcfj5Mru0NXdbm7pBsmf0ioB5/w24wMzgpYlm7412bINDxyUh5YXC4gQoREJFxzpBj+I8xZAxDgzAELMcJaimT54zrfGnLy+9942veEAQh8aIb0D9M8KWUnudZppV0Un2DV375Q+97y/vfvO/oftMwgyCYRvSvfQvaNMwmsotarmysQV40ElBE5xNXKCDEyITiC4CmRjQ16UHrmKjyPaQJhXnx9Kmndz/TFjEIuhb0r7S6yGBi1YJlyDTSmNULi+OCdIs1czSD1D8ypHxgburKvHa1yvssY5cO9uUfP4HOmL3f2Un/FIeqaAAAV6FJREFUCQyWed1qAkLGdN4v/OTMzaT+vHkDQHUq+OBV8hUAoMEnqgedwnlzLU8hApu7ey4V91xiCUOXpHN7j317D3gR+htqnE+oSkCGyBnjjAvOTcOwLcM2hW1ywRlnjCNjDKs7gcd8S4Kxf//e9y/pWeR5igiac3+llOu6RJRKpY+fPflHn/ij173ntQcP7hm4eumDH/uvRbcEAGGcmEb0V1pZwtq85mUQBFHle4sjSWNJdKjckK1rHlDki/BOmtKOSaKW+4QjXhSkNEs523c+vevwnuq6mGtE//BeqWRn+wJCNo7Jsy6nDZEY0AtEMU5ZU0b/Cd40oS2yP7MGLQEA5MmRHxwnd8ze72yk/zX154o2chUmhHdy8Gaa/r3JA0CoK/AO9bsHrrCUqQt+WQ86Ea39TKQfY2tLDD74Lwf0iIscdaA7370JHaMhXIWC+Eryj4wxYRqMMeUFXq7g5UpBrgSI3OBMCOQMGYYxAFuoPhgyVSwsWLrkPW/7/7huue9aRf8QuF3XVVJ1dXZ5vvfFb3z+53/1Zz/36D96vs8smyWSA30Xv/mjbyWdZJUFmp7cnwgBicj1PKCqNLZ+5Kqm26FGup/q6R2gJu6IpgHKWmFiQ3ugHF80IBZzuR0HdxBCA981NfQPny6lXLdkbSrbSfHNkvpwWNcPyDp39kxIGzp9w2LIkUb81KtXJl7WrXMeT1m5H53wD/Zh0rqm9H9anjKG+lNrIMh9+xgoDTfjjd+UfxUiAoHsL6YeWK49KToSuhj4B6+gJcbfCY7jfD+9T0HOaNQDx3Q29+i8xxzT6HJKOy+V7XCpmsozFub+ggvLJKXNlLn6tXfc/osPr3ho47L7bsufH/SLLgIwzqNcRC0GYC2coNYJy/nb//03mze8zPMkAFU7ulJKqWTgB53tnaPF/D/9y2f+8C//17987RHNOTMtQCwLUYTY/uxPli1fs275mtH8aCWEXCv6h2tqBBdSyReP7qZWjDw18zYEjTLQ+rGAGHqEmCnQEuRK8lTccua4TxAx5tsGJyaEWqcegAjQNPuuXFi3asOiBYtKbok1bd2cFPoTUejX7TjJ3Ud35/MjyPj4SMcAAINLo8wxzOVtzDGCS6OhIG0y6D9V8qcQmLct6HjnJu1KNLku+INf3g/RnPoaHYemL/0HSZhJdP7SZkBkjuHu6xv97ks3mfrzJg8A4VCYGigZS7PmsjZypdmbzu+8TJ4EPh464+SXh4/7lDGeRYAG908OmcuyRm9Gl6S1JONfGpUXR8HgUF3zxxAZQ85Mx/JyxQ1vuftdj/zupl945aq7tyy/e+Pye2/b/O4HeretOvr9F4mIc0Y63Kwes3WSMUau+4r7HvjzP/zjUklrXV7LLqUMgkBrbRm2bZvff+IHH/vUn/7T3//NQH4QbSdMzCOXNAetir73wD0Paq2DIKgi+7WgfxXvOLIn9z6nlWzRmKWYbxv1OBFqvqFEKDcagFkcDUGuJF/C2G4czYiPTauba2ty64MBAgKSUleG+zesuk1wfo3oH96pSVuGebrvzOVL55hhNlYV1LLgb4wBhDFEwLQOiyEBCtbx7peJnhS5itvGwOf3yjMj4Rk+nUYONB0ORUU//brVzh2LtCsRcfAf96ihUphTzgeAuVMEMAQAljKdbYt0weftji7517EImETYCA3H5VApuW1xqDNzNnTlnzsPvkIRcv8MGTDOhG16ucJtb3/5Wz7xW8IxFUlflQLtSQrQwp4VK7vvWHb0sReUVFjW1VGoHaoVE4hAmpB/4VOf613YW3I90qC0Djex2JYtBNuxb8cf/tkf/O//+79PHT8s2rPAOIXOw9iwBNE8f+alU5fO37P57mnJ/WsqF8SiW3p27zMyqOAytZD816lu6lmgBiF/nBYITc4sTp4kX8FErnBsKgIw+m09bYfVxc4ARMiN4b6L3YuWrlm2ulSqFQFTQ//wLzSEIZjY99I+aigpaKzVu411wMVKHTBZ9J/Yo5AhDXrpn12bfmCFGnJ51i7uvTz63WOQENOc/tM0p/8omB7xRr5yGG7G3P/mbQJX9aAEpRcuqCsFtIR2g/T9y7BjmjoB0ysJ1YSO4R/tv/pPu5gtSGq0RccvbsbQyzfERMa5ENpXG9/2ird84rc0aql9RGSCM8EZZ0BQkMNr79v2ln/4bTudCHvFzdMPjDHKl97282/btvX2fMEjIqlCkY+ZzWSuDPW97QPvfOsH3v7d730TDZMlU1LJmq99fYtUa82c1DPP/ujA8YOZVMYP/CrcXwv6E5EMZPeChb1diyHwGbBIak9N4p8W6K+bZ33rGwkwQR+hMYl1GG8iL/pmtGa2/a9PfvfsxbOWVd4WMGX0D4sLPwg6Mu3MsknrCcA3TV0bOtVxAUQkV9n39GYeXimHSyxjuUf6B/5pF9piknPXM3MNQszwV+pVS3lHkjzJbCP/xGkguvnUnzd/AChviRn1R398iiUM8iTvSKbuj3OGmCmmkSYZA0xvX19xz0VmC12SzrZFqQdW0IhXVX0SkZGyXv8Xv4oMNElsSPoQmBB5f2jTfa/c8ssPu8N5bvBKIziSvxIZlvOet7zbMoww6yeiTDp9+sLpP/z4/7j3Z+957rkntCaeTROpWBezOn82ImbZ//jVz5y9dNYyrVA7dI3oX5ZhaOrp7K78OARxGqsJ3NADKD+rqfdLTeqdSXnBNb8aNBBQVIs3uq5dQUDA2NCVKzsP77ITCaJrQv/wppRMOemOVBtoVeYoJpK8j60NpWlDf0AgX4EtOn9pCxgcAMmVIz94CaSuU/4QzIwV7uTFP75mXan0q5ZpN0BLqP5C/senb5rdL7dYAKiIdvM/Pq36C2gJ7QWpVywF2yQ5S0XAuD4WBht89ACVAmYLOVRKv2q5fcci8jQyxjhTXrD8VRstlghUgCz+g2Ocuzq/7L4NTkeatEZWa4oDAONCDeQffPVr3/Yzb7lydQQRF3S0eV7xS9/8wkNvf+gTf/fnxVKJJZywozuOIyZV3jMX506/9NG//9OwSaDVtaJ/uPnWNMylPUtBKRZtztYZ+zQibFMzgBoXCcRm8XpMdJuA9X+MLURjE6IcD7TWLJV84skf7tq7M51IKqWmjP4VyazOOOmNazaClOPLfmFsbWirOmBqlqgV6t/gnb+0GW1BpUB0JHI/Pukf6MOkOUnlz/VK/wtB4s4e3pUkT7KEMfr4KSoGN3H6f5MHgOpQ2Ojjp1jCIF/ztGXftgACPb6jxwxRkGOf7pxRKRj40n4dKAAAwdrfvhETnAKNgilfLrlnrW0mifQYJ7FkweK71iQ60yQ1YE3hwRjTJXf5utUf+8j/KhSL7W1ZzvlffeYTb3zfz//G7/x6vphndhKFiMv6aYy/V5NmTvrixTNP73k2nUpLLa8p968AZ+g8EYqOItl9BO51fSRoIHk0QbR0AGhSiLaicSa2hbgO3Bt2ilFEfUR1Cz4VaVcixz1XDpdYwJBdSyu4nORonU6kW5PUNGFtaJtzxyLQDTFgwugfS/0PeamHVyTvWayLAXPMwgvn8z851bijeKZ6v1Ni/9Nm4rYu8hWalfT/Zhz+umUCQEMRYDBC7HjvZsxYMJUiYOZ3ZRCBJdwdF0afOCXaE+RKZvP2t2xAwUADIEovGHeNLQJKLyCtI1oUAgRGSL7/c+99111bb+fc/O7j3/nA7/7Gf/ngfzp4YA8mk8iF1pomhSNQqwMYF//3n/9q56Fdjp0IiaCpoz8RAnq+t2nVbWYyq0nFmH3qBulnhe1p9gGt0wtRjHcbTQzdaMz6gFqEGayk24EGV6LJ7c0LO9629diSoT25YxkjqUhfSyuYIfMDf/XilUYq02SeOgH4jsaA08Pmign0AyaI/lHqf9DFhEFuMPCFfRSocXYUz5D0cwLafyr4qdevdu7s1QWfObdE+n/zB4DGIsANeNpO3b8M3GBKnYCZPxc0QdbK//R08cWLzDG0KxNbepL3LlY5FzlTvtTjZk8EygtIRSgJBNAofbf3dbd//L/8ye59B371N3/p7f/fd339q58XCzNhC3GcadIxYwARAWOk5DO7nzUNkzEWLQImi/5EhIxp0nYiQUiQ98smqQzrJ8IigKspJhlvmAloXvxLEeNonKSlNsWiTORXIwEB+AS+QgCxMJXY0pN5eJWzaSEJZpGxJ3/sqpE3UVR6AVNpBiBiIIOFHd0rFi2vrNCZ5DabqG9oYwyYqlEEAgVR6h8g0ANf2AdugAa/VuXPTHhFIFCgsTOZfuVSNerV2P+bPf2/mWWgDbfg/GjyFYsxYZDS5qLUtM0ETPtYQPhFoN0j/al7l6IpdME3ezNqsKQH3UL/yOZfvR9DYicugCmpkjyz7+tPHvzqMyJh6UAREGhAANzU8erXv+Hk3mMf/MjvbH/qGZaymWkppVqWFDj+UsS6tN0yz54+lnNLW9ZuDoIgCvSTQ/9wflkRd8xT7cOjiQAKilwJoV98aH8H1MgIUVMPoFU/IGIUgQZnBidfUaBhgls5seFrrFt3Hn6jCRQhZ7wjYS7LJm7rspa3iYVJBKBAAaJhG5cH+mDA27honeu74ej2lOkgUxhHTx/tu3KBCZPGiGNjVHdVbWjCMFe0sYQRXMpVgu6kiXUkAILOX9lq9KapFIgFzsj3jxV/dALT1gTyjOsivmip/e/VRZ+nrdx3jnkHryJH0DAfAOb8DTmSr8BgiduvfSbgusQAzsBTwZVC4raucKjNXt8lL+VL54Z7713Ts3ylr0rNfWDSmjOhST/3198aOtmHDElrrTQQJbb2JFYtOLn38A8/88XRUoFnU1qp2tWIcO0xAABQGCdOHr594x3dnd3hvOsU0L/iGawdZp1Lj1xdqtLru0V3kicMVQjIU1AKKupYqhfvj4f+TTEDDcbMawsA1TEFAlAaiIAxnrGNnrS1psPsTRudDiKSIpA6JCHJDUrH+v0dly8ePXXbuk1tmbagLnmfHPpr0qZpSSUPHz9IjE99X3RMDBitiwETS71D8qfz1253ti3WeZ85ZnHPpZFvHUFbEM04lE+Fp43R/ruDn9kTb8s4HwDmdhHw8koR0DvhIgBmZi6sFYpW7zSYPDUENnc296icx0wu0pZ7+Oqx77zYvW1Zz4qVnl/EsuknAaCSkjPBQXzrtz5x7Ds7jJSlAqm1BgWJLT3m8mxwbqSw6zy3EyBEDF88HTEg9KI+c/ncHbfdbhqWUhIr1hGTQv/wW8HFwdLpS6N9QjOetc2lWXtVu+hI8IyFglMxAE3gyhqfE5plN7A9zcxPhPdHwZnBta9ATjgAVHnTKvukATgDwYwFDs/a1rKs6EqJNhsQQANIDRyRIyiSg6XSvj730NXg4igiU4GHQqxdvjYqB5qsEIgh01qnnNSOI3uk9OJNACdI3ZRjQI4lDHNFe10MmCDxggg5376zp+2Na1XeR1uAJ/s+uR18VXehzSD5Q1OZGK2m/wWfp8zcY7dK+n8LBYBqEeDc3atzHu9wdNH3D129cYsAArBEcG6EL3CMxVnK+7zTMRYm3RODRx57YeHWpUtXbdCoCSkkEByeJqBv/tYnDn9zu5V1lBdopUFRYstCc1mbf26kuPcSICMMvTBxEliPE8yHy0rTob4LRy+efnDb/bFE0ATRHxAsZrjkHyqeNixLFwNyA1IkMpaxKG0sTFor23k2wVMmcCQ3QMbBUyB1hdON0jKVL5p7lQZHk1NsAIg+t8qVh9FFASAiR+DI2xM8bZo9adGZENkET5vlkQ1FoU03aFBDbnAhVzra758d1vkAEEOjJ8bF2VMvLVuxevniZeFs8BSbAUSM8d3H9pSKeeS8zqp6kk19YABAMXXABKIjIoKn7K3dC371Dgp0SGsNPLJHXhpFc7JDv9PEB00k/VeE2Uj6X/AHP737Fkn/b60KABn6p4fNZVljSYZK0lycyW+/QJ6aUhFwvZoBitx9l+0VbWJhShd8Y3EaAl06dPXUs4dGR4YAKdXR5geely/u+8KTz/7Nt45+Z4eVdaQXaKVJkb2p21zW5p8P0b/B9gsnB/cTKwVCi4jRkeE1K9YtXrjI9b0QDyeF/uEoQCKZfGnvwZ3/9lPmA1oCOUPOdElSSVJApIk7hliQFJ2OuShtLEoDZ7zdBkDwJXIEQJAKFIGmkJSPsfKPDQCNilIAhsAREIEjz1osYYg2WyxwRNbmaYs5BpT/Lh2KtULpiMp5si/vnRoKLufVULG8qpezuooJ8Orw1fUrbzMNk7QmmEorWJNOOamB4YFzF05W2gBjrP8db1iMYdkvqBoDLo429gMoLvcPFFii+7fvBcEpUDxh9P/TbnfXRUiYMGnqf2Z6v3F5IeT89OtWOXcu1qWAWWLg/+6Q50dbGuTNB4A5bRFKUsurxdT9y7UvWdoyuhKlnReB8/HxbuYCwLjNAF/LETd5+yJAIFeKnpQe8byzw6eePnD8B3v2P/rUnn/+8d5Hnjj4rWeHTvSZSSvM/bVU9qZuc2nGP5cr7r0ULg1rOqenKwY02uAQ6T0Hd65fdVtHpj0kuCeF/jWJiwp2P/Nc8WS/d3wwuJLX+YBZnBShgUigPUWuJKWJEABEm83TlshavNMRXY7RnkDBuWOwlMkck6XMUOxRhvLQYEMwNBhJDYrKHWZEYMjTFksIZpf/8awt2hM8ZfK0xVImd4yymgUxlJ8iA+QsjBy64Mv+kn9+RF4t6hEPiIABcF5fhZT/RibEyKWrmc6O21ZvKBQLvP5UnGBBQESGYbiBd+DYXuBiSvNQjctCazFgeVM/IBb9lQaNnb96u7EoTaWAZxPF3RdHv38Mk+Y4G5tnjvyhia392tjV8YubyZfMMd39V3LfPIrsliB/brkAULUINVe3G0uzuuhbK9rc44Pq8iia/MYigqLMg8lVXyG4PJrYuii82Ox1nUFfAUclCfByRb/gBUVP2CYylIHUSpPWZfQ/nyvuu9Ro9TXzMYBx4Y/mzGTyns13F4vFcI3BZNFfaZVyUj/d/XSgA9Sohr3gfM4/O+KdHqKSVANFZgnQBIwhAkgiX0GgSAECIQEA8qTJkiZPmtwR3DF40uBZW2RtkbFE2hJtCRRMe0okLdFRxneetnjaZI5RRX+WEBhqGSM9BgRAhtUdc7oYqJwrh0qyL69GXD3qlR/Pq4PMVDOGiyqINDGTX7p0vrd3aWdbp5Ryas0AJPADf/dL+3W054FT9fis8P7BxQlwQSH6K+r89Tud23v0qM/b7OKeywOf3YWCE1wH1f9UVxQAgqT2X9ps9ma0K9Hgg5/ZfRMbf97yASC6J+DBFeQrFJxnzOJzF1CwySXm1z0GyAu5oC/vbF1EmgghcVuXdykXnM+hWXb/14HUWpMiUE3ozxtWGF5bDJhAGCBNzDRPnjxKjG9Yud4PfBZdXDUe+kcWxAdP73jKd11kHBiCYCA1KK36CvJqMbiU9y+Mak+qgRJJhQYrU7cMQyNsHShQBGGCrzTpKn4hIABDkpoCzQyOgpclPWWUjxpHV7Sn0R9pkCMuuVINl9RASY16etSncMIcoUwqNhhHY72bdKUUQMbckbxwrC233e66bugSOrlWMILW1JZtf+nc8ZGhq9hQBOAUxztiuKBLo9X7oxIa0ND5/jud23vkkCuydnHf5YHP7CzzZtfO4cxY75cKvrmxq+3n1qm8zzPWze37Px8Aaqe1GigZi5LminZdCoyetH95VJ4bjbEmn8EAMJWGsLyQCwaKyW29OlDI0d64MOjLB315YEhKExBoTVontvSYy7IV9G+Sck9XGBhrq3h52ywyduTE4Xu23NOR6fB8rxXcx6J/uKE+nUxfvnr5/OmTzDCIdBmOAYEz4CyEdT3oquGSHCrJqwV5eVTnA/Kkynl61EOTY9gA0KEHNivv1AREBsiQAk2BYqZAK5Ljs4qrWpmxQe1KnffJk1SScrCkcr7KeVQMdDGgoGKUzTE+O45BKoxGBSJgpnHu9MmOzq6VS1e6nhsGy0k1AzTphJW4eOXi+QsnmGHV7QbAKaH/xPoBCICMdf7a7c7tPXLY5WnLe2mg/29fwPADIrgu1P+UdtRoQIN3/OLLeKcDmkjqoX/ae6ul/7deAKictu7eK6n7l4aXfeK2rvwLF8BXMWMv17MImEgMuDRq9GasFe2qJNFg9rrOwgvnyVcgGCkNmhJbF5nLshXND8T0t+H6lAIIAIxx0LJ/ZHDTmo1V35sJoj8iEoFpWHsO7rpw/iwKQVS/4KUywgocy1ijCAjIlXrE06O+LnhqxJODJTnsyiFX5VxQpEqBLgS6FOiS1MWApC6HgVJAJUlu+E/pnCeHSyrvq1Ff5T1d8KlY/mkdODJsXBAWu0CG6ouApo0CiIyULgXuxnWbEJH0pFvBRGQIo39k4NjJwyAETNkdjeK4IIDg4ihzDHNFZH8AAnJGQ276jWsyr10lB0vMEog4+IW9aqCIlhin8TtDqv8JrijgSPkg/aZ16YdWqmGXZ62Rrx0ubb+A/NZK/2/RAIAcSeqyJHTE420JXfT9vVfQEbFz7TdQDGCstP+ysShjLW/TJZ85htGdKu3vI6mBgbN1kbk8gv4MWzI/MxcDqO5LLsTlU6fQtu7etC1fyEe7wWOjf3nG1TQHhvoPHzmAghM1Wfc0jv5WsJUh8Mqfr2u7IXUxoKKkkqz8NwAEtIQuBnrEo7Cl7EoqSVIaoNIJ1JUEP0T8qRycBuofGrbHEBEzjMHzl9EyNq/b3LAzcuKt4PZs+96XDvpeqaY1opaz25PQhmJcDEAGo75156L2t27QJckMhpxd/Yed/uEr6Ixp9nktHM60hA0E8AlTZud7N5MmNLnO+4Of2Q2SxulXzweAm1QSGlhrOr1zI+pyfga7wdPyRAZAUNp7yVicMZe36WJgLm8TPSnvaH9ic4+5st0/O1zcc6nGY0zuzYyHZ+MiXdz1yQQbzg2vW7WhPdPmBd4Ym7CaiwPTMPOF0Z17tgMXMY5sRC0XRsas8YqAePlfZQ4g0KB13Y/qWZpJzAa3CgAN6t7G7cHlvCSXz21YuzFh21rrahSc0HIYRNIkhNh5eGepVETOGqc9cMK0T+z9DXVA0gxODdlberp+/c7wagrR39t7CVPWOEn0jFL/E9tRA1J1vm+ruaKDPMnMW076OR8AIpLQh1ZoT7KkOUvd4CnEAAYEpd2XqzHA6E2zlIWcBZdGi3su13L/6R70nTwdRGHVUhgd3nd03+b1W5J2MoS2cdG/zJ0QmYa5fe+OwHMRWYOTz/joP573ADM4swT5akIO4VMLA7ExIK44QM6LQyPJbHbdqg2e7yJObi5Ma52w7AtXLly+dLYyDdAcAKaE/jUuCIOLoyxpmksyrCPR/vbbUHDQhKKC/pl69J9o4/c6qf5rvd/butrffpsu+Cxtufv6bjXp563kBgotbaKRof/SYPG5c8wxdd6z13fZ2xaRp1o07mbOtnCSnotEwBkwGPjsrtKBPuaYxV2X5ECBt1mlg30QqLrmG0x1InQMpJjoS1HVLJpbicG+y8/vf6Et20akJ4L+YTNZSpl0UqyqvYE4ex9q/cZwPMiubHG/9q7SpLNaatwrQFpjwvzhjx47fvqlpJMKd/JMcDVY9bZ5zWbggij2pJoM+jcfzzCgMCw+ey64mBcdTunoQGiod/UzFfRXNFPn/3SFDU2YMLJvWE2KwjmA3LePTccZMF8BzO1usAACZ1NX/plzEM4KXQdOf7JPbBgQk9o92s/TdnC1YHSnk3cvNrpTpT2Xyz+l6Z/yHecn1PKnoSr0peOHE05y9dLVnu+Ny3GHA67hMsw9B3aNjgyXTQ6azd2uZQlUuBR+UmZwzXYROOZPYwblWtYBiAhSAmNrV65VFRZo/AMVeaTWatexfVrJmuC1eiBw6v7+lRqFQd63t3S3v2OjHvX8czkK9MhjR73dlzBrj4P+MJ2L5qdI/nCkYT/9prXph1fd4r3f+QDQ1A0e9VjSNBY6pZ0XUXCYOSLo2oMHQjgA5WxdhAJ5h5O6ZzG50lyeNRanSy9eAl9BczNj+gx/JvCTRiwgBCA4ePzQfXfel0wkAxWMwXFXQU0plU1nrvZfOXnsJWaFie246I8tIDjuoYZgpqBgwgEA6/+N++CqVGkcT+kaUDNhXDx1uqt30Zrla4ql4hgtkwb0JyLOuOM4+47uLRZHkfEYCQBOtSgMnzjk2ncuWvDrdyBnojtFgQ4uj5Ir1bBLWo/lGwrTump4SnwQMqRSYG7s6nj3y7QboMl14dbt/c4HgKZu8NK22mzwhVyMSdwNEgNYefuVs63XXNkeXMgVnjwjelLm8qwcca1lWXN1hxooqUt5tHlrXcd0lwKtrtvoUjLGQPqeH2xcvbFVJ6A5peVc7D+898ypk2iIcbQlrYC/FWoToMmZLchTFChg2PhInDziYz2mI45/PjQ2hxEZDA4NrF611jYtXVbEjnOgtNaGMJhg//K9R8+cP4mGUWaBsLWibBLojyAJGMu8cU3bWzcAIGligo08dpRcaW/oQovX5gNmHP2nOvdLAL5uf+9mozdDnuQJY+BTt27vdz4A1HeDrxScexaHRa5ot0t7+iYKgwjXOuQ1qRiA5e1XzrZec0Wbf3q4uOsi+bK0+5KxOGOtaFcjnrEonby71zufk2dymBDTFwPG7AxPiD4hzsWZo0dT7W2b1m7KF/OMsbHRPzSF5pzv2LedgI2TouLE0vXIHWhxZhnkS/LVpCmg+PCAZdBHnEQjvT4GMMFH+wbNlL3lttuLpWKDdrYF+gsmxJe/+6VDh3ejade0sYiTmApuhf5Kg4bOX7s985pVuiSRIROs/x92ursvyWGXWbymDaW4HTJTBvFppP5Dp9I7F2XesEYXfZYwSi9cHP3uS3Cr9n7nA0Ddzkg1UAKi5L1L1FDJWtWpfent7sOkEVMbzmwzYMznYjT3b/NPDxd3XgQEMDgQlHZeNBanrRXtOucBw+S2Rd7FvDwzcp1iQJ3LJsWNgFZMKhkO54a33LbVsZ2GRSgN6B8y2plM9uDRQwcO7EXOpgLK2PpnRGiFKiBZrgAm9fqtg8BYb2bscrBKBFn8St/lrq6ehQu6giBgTct/YtD/sS8eOryHOckyUYZx08g4JfRXFDo9qEEXDY4cy5qfrA1a17ShE/QNnYLw4do7xorQFt3/6V5ARM7AlVf+9Jn/f3tvGhxXdp0JnnPvW/MlEjtJAASLBNcqVnEv1qKSLEuWbLes6GlHT6vbvViOjhm3Q/ZEO2J+Tsyv6T/jibFnRl677e6wW7aiu92LFN0tO2TZkkqq4lJkrWSxuC8ASGJLILe33Xvmx8sEMhOZiQSQCYJV5wuwyCJzQ+Ll993znXO/Cxo+0Yt/FoDqZkB4Z9HakzH39Kkl30m2BUw3Col7UhpQ7fxU1v4rE59CAEDprSlztMfe268LEQjhnRkJpvPx3UW0jY1w/bpkoPWeA6qWWyO3MPP+jSsnj56yTKvc6W3E/krF/X2DPzz3wz/7d3+Mhlh56PU2a5sRMQHapkyZ2o8p1I1pGluTfqNTB9r0i1r2hFGIMFckA48fPRGGYTOZXGH/b//plQ8vCzeliepbvoiNRLqdswEQIgUak5Q3lQ3QrmL/ZOZneX+AW71PuHluaGfZH9o9oR6CePCXTpjjfRQq6RizXz8fT+WbGlYsAJ9oI4hIpExjwC1emCqfuLU1m7xa/C2W8w9W2P+tCvtD1f4AgNKlKXO0xzkwqIsRAHinRsLHhfhBDqRotcLtbCmwxueThGnnZmcHh3cdPXS0UCokKRGN2H/g9fOv/8mf/hFKBIFEtQP1G7Pp674H2xCuoQNVGf+t+kKs/5vVpI8Nt3etU4cavK9IRMI2px/c7+ntm9gzkZwb3Nj3l8na/7JwXV3t+y8v9rHllsAW7O8rYRsDXz2RsL/osRCghv3rckNTtRqA2NGxn41a/wIpH9qnRvq+fESXYuEYVeYPMfWxAKw2gsbVQtEa7zVH0sU3H4ApoKvNgDXvu9r3f2uqcdJDskfsvUfkx/a+fhACFHlnx8zRntLlh6A1GGLddtDGZICapERU5jiFIW/e/mhwcHhsx1gUR3UD7yvs/2d/iFJCcrYwNpyoWcWm7TdyCdA1RLkCqGoCt7DgWts4bT7v2gUBLv/c86XCc4eOSiHrBoEq7C+/+e0/vXL1ski5mnRN3PTq+Lk2B4EQEBGWAvv4zh2/9pI1ktFJWOb1uYVvvBtcfYw9q+b9G+YFNegHbKbxSxtk/0JkHRna8StnKVRs/rAAtGsE6Vxg7+kLp3Lx5GaMoE0PBS37/mcasX+D/QEIBMHb09FM0Ts9CgAUKHui39zlBVdmyVdgdlwD1moMNPhoEgBGQfD+9Ss/8dJPSGlUL//L7H+hwv4yOVCs+dK7jqSx+dfK0r7y7jqmcE3tRzUbABtyN7ZkfNHSC0JYh1VVdWs05NLs7MjY+N7de0t+aflYhSrn5xtXrr4tXFeTXnkUUfkWl/+LWH9UMDY3/TWAr5xTI8NfPQmGpFIs+5ziuw/nfu+8mitCyoKGe30bZ8ZVa0CX2b/hd0OAhhj4h8eMHV4y+cPmDwtAuxNBAJA6uiP3+j0IFBhbuMmr7tNYzf4Xp0A0GbarXuSlrfhuNpjOeadHQQpdDK3RjPep8fBhXt3JomNskOvbKgUadYCpwacXDUP5vrTMw/sPR1G5G6x0FfsbEgTWrv2b+zCIay+9q28sEAiEY0rPpJKiIE60c31N4AYKsRwlVKU31arTqkSoLWKS36WYnL6/f+/BdCod6zg5LNM0DCGNb377G1euVLF/WeaSwSoEwPIfROXdqc6rbtgMSEx/gsFfOtH7swcp0hRp2esU356e+8O3QApITuBpxsKtNGA92XOdsv4F0kLY8+WDSeSnSFls/rAAtG0EvTquF32RsszRtP/u4/abtR3TAIQG7N9mxqcmdI1EA9yjO4Rjaj9C2/BO7ApnKi2BFnzXjVKggQyQkPL6e+8P7dp1cO/Bol8koP7ehP3/CA0JlcOEm2ysrVvgt23OVA/buIbwLF2KyI/La9V2nJya56p7Jc11on2TqPqPUpayOTvtPXvwuSAIiKjM/t+qrP21hqplfrKNQCTFAgohEBCEwIqzUx9GV8UECH4sbHPgnxxPnR7T+QgFCtcsXZ6a+zeXyqcZE609NdSwHyCgk43f9hLfKIidUyP9P/+s9mN0DSix+cMC0LYRZAylrD19uhg6h4a0HwWXHrUbFt2RoaAa52egnv3beWoCcAz1MFf40X1jV4+9r18XIgDwXhwzxzKlSy13C7eTotORcHYUCLBYWDr5wikpZCad+dHFH//Jn/0RSgECqeGLq3Nd2rfgsTb+CgE0CNcUPbYuhlSKV/I/WpA+VFH5MuOLtYZQse1X2MhuEpZ559b1kdHRkZ1jSinDML/5rWTt7yRdXyx/U4goBEKZ+Q0pLUMYUibjs0kJUNmZjDVjTggAsOA7J0aGf+0lazSjCyHaBiLO/utLuf/+ERiiLfZvkBvaL1JmNLVUfyhptzeLIUCowTF3/vrLYBmgCDXN/d5b8cM8IJs/LABrIqbS5Uc9n9+HrqnzoTPRH80W4qncJiIi1qMBq33/i1P1Cc9taoApKVSlt6fNHZ413gtKU6DsvX3Wvj614KupXKsJ0U3JALVVDRChaWQfP7p298ZPvvq5Ny+/+ceJ8yPFykZWbGKvQ5USYHvDNqL2jhqEZ8oeWxeWKwBs+ZbWtxAam/5rNpCx5Qa6+n9FRCStYqWOHnpeGuLP/ss3rl59R7hOcsRledwmSU2SAEIIwxBSqCCKi4EKYhXEhmVKMzk6FJNgvZUhHYEQKpCY+ZlDfX/7iLANXYqFa1IQz/7x5eCtKUxbNQ2DdnNDW/cDoKubxRLrbPCrJ8zRDJUiY4e3+O+vFF+/j5LNHxaA9vIhQOvo/lLq9EgSGZZ6fkfuh/cg3EwzoO0dwtQe+7epAVIAQOniZDiZ806Pom3oXGiO9HhnRsOH+XhyLTtoI44QNUm6aXQ3IjSM7FI2u5j9zt/8N601JuyPWBeXD80mgKrX46LZ7GaVNV9Fu8KzZI+dHPhVdZDvqi9sZOLXL/yxkTHVrB29VoTcyvcFBCRM+fjBZKqn59J7b717+YLwnErXF7FyphggopDCkABEivZ/4fjzf//Tez717PirRxbvPvazRWkZSSDC8lGXKBGCWDjmwC8cy3xhQvsxKTKGUsW3p2e/fi6ezoFngaaNxAeVNWCpqg5onhXR0e0CZev/5w5mvnhALfoiZRXPPVj8D1cQgJj9O1rMf9xz4hT1fOlg/y8ejx/lRcoqvf9o/l+/Dc2CozqiAcsTn/Xsv2qYb53tBESkfGgfGer5mUPukSG1FKAh0Jaldx7N/ZvLoDR6Fim98VKAGgRBV630sTr3uC4GGQAECh36IA0QYiX5eZMX8pq5N7E2hlPmrp5wOqdmCiszsu1rYcNNtrjOROjVLdLlwAZceUREME0rDH2UstwYX/mFKCq2jyktz/6J//0rB3/2tOlaKBFQlGZy3/3f/uTmX74NUqgw1iomANJEWd85PdL/lWMyZWo/Eq5Jkcr9ze2lv74NkQJLbpD9y/20pIlFNRfzag3oLPsn1v8LOwe/eoII0JLgx5O//pcQqZZnI3MFwGjcDMh2uhnQXAPqnJ+7jXz/dbWUVx0prB7mi29NmbvS1nhfnR0U310Ex1hjPG6Tq4W6aZmq3wkIpbHChdiGu7LmtA/AGlFFmkTalr2OzoW6EK4YFNikYsEaRV1ZyK+2mKCd3V6wxhbiVSfJKBWjkAQV9qeytCMCCJGYPHZP6n/85v86emoiLgZRKYz9KA5CM2Uf+/nPxCq8+Rdv25kUEehihAJ7Pj/R+6XDwpbkx8KzdBDPf+PdwndvgmO0ZfqvSd8Caryg1VkR1NGM6ObWP/LcJwvAE2gGQNsNYdHI92828blhDbAkAJYuVOwgx9BLgTWacY/vQlsGt7NQitEx1kjHbb3BE1tXObRyG2wU7dAwvKz6XWqqDRX/BxsZOHXefcVqE2mrLADFCOrydrDJJE/dqM9qM0q0bPIKaLWhof4xa1+zqHpqwuXartz1lYJi+vz/8QsjJ/eFBV+ahjClMAxpSAJScbz79OHHV+/OfjgpIjKf6ev90iHv1XEKFGkyh1Kldx/O/Pa5aHoJMnbDsd0NHiXUIiuCNnFUPa3P+mfzhwWgo82ASDU4NGbDGtDY92/ZNNuwBghAU8b3ssHtBdmfsvf2qVwIBKkTI+Z4puulQN1mJGy0xG6Rpomwypevnb9sqBN1Nv0yq2oSPbbR56hcUKkAsFUPALDxgr1uFLVhDSHqJKT6MbHBqxUtj52p3KU83i9QGlIF0b7PHXvp1/5WXIqkYQgpQAgUiChQCtLkpr30WN+1b130zo71fmHC2OGpXCDSNhAt/uWNxW9fo1CtMem/sYPksP2siE2wvxS0ELD1zwIAHd8ZED8sAID3yrjOlncGlC5NN44J2oAGVDs/+/oaTHxiJzSgoR30zkMKlL2vX1hSLYXWaM9KKVCMwZIdGAbFJkfgIjT9Q12efv1W3uYmT2unaLUSEIiMJXsdtRTofLjSCW89+4+r5/rX2ieMzV4PNR1mhRaDpDXHJiMiCCENIy6Gz/3dV8dfORz7oTRF0hVAgZiogJSalDvYc29m0jgyQIooVkavG9yez/7HK8Uf3QVLbs72gVZHTtbNBblmNLl6Lmjjm8XKgT+nR/p//qguRWgb4MeP/sXrECrguX8WgE41A+z9Azof2BMD5s508c0HaMnNHhuw3qSHTR7dXm8HQXB5OporOc8Ni5SpizEApE6MmLszOhfGj/NAiC3ig1qM+QCuLzwDYR3j/K0eBxtM49SN/+PKrK3IOEa/qxb9sgC0GdmGtbzfgN+bzRFh/XYEaG8bc81jVv2OkGz6ElKqIBp76dD4q0dUEAnTQFmtAcmMECqtr1+9Hi6VhC3RNfwPZ+b+5G01V4Qep9736wj7d2M2tOHYTzGyDg/t+NrZ5BZCiLnfuRA/LLD1zwLQuWbAxWn7wIC5O6OXfPuZvnAyF99eaNwQblMDEEBjA+dHrmficzMaAACeGU/nCj++bwx51jN9KFFlfXOkJ/XybnNnOrg2R0sBmHLtmARso2W34oE0H3vHtk5yrykOqj33hg5McjNa9dCaZMY2+t04G+hc2PQg5VVJaU36t7VOUQsJEbUvrKwKqzKL6kNJG9RJlXuCMIQK4/GXDu/51BEVxMKQZfbHRB/KbYIoCD889x7ZQsdq4VsfLv3VTTRlu9M+6+3ZNpsNnazTgKQvstGMaERUGggG/slxY8ijUiQ9a/a33vTfe8yRDywAnSwCQFP8MO+9Ng5C6FB7Z0aDqVx8Jwu2sdGkBwKi1Jkxa29/W0kPndKABpvFdOnSVHhrXvQ59r5+lQ8p1NZ4JnVmTKTM4PYCFCOwjPVFaCG22lGF2GpgBpv47HVc38wtaeUFVRGrJtlrGwOuyvp6KQBZx7m1JUWzwInqzjA2kzRqZe+s6Wg16ytU3gUUCAjSMhcfzD77t18yPJsI0JAJ9QspktOVU07qyqX37rx33X/ncfa/fxQ+WEJbEkIbQ5kbsn0aLwKa1QEbY3+AmEDT4K+86B7dqXOBHEgV33iQ+6/Xec8XC0CnmwEC1XwpuLmQenEMiADRe3EsnMrF0+sfClrJ+UnYf6HdpIf1akCbpYBEMGQ8tVR89xEFyp4YkJ6lC5GwZerYrrIj9DAPkUa75YwQNd+3hU0csDXd8wY8iM2ptqWlXse2GmSvYwy4aqGkc0G5yql3kxpNbTZYv0ODTb+wamx0zcdcxw+xrIKY7AFGFKb0s8Xc9MLzf+9TKowBSAiJAgFRKdWT7p1+NP393/7PhR/dK1yeItIgJZDuvO2zJn2vmRXR9tARAqDAwf/pVOrkaNL4LV2YnPu9t7AuRYrBAtAZDTAwflRuCKtFHw2ZemF5KEi0S75ieYPMMvtPAop2kx660RJIYBsAELzzMHywJHpsc2caCPRSYI70pM6OWfv61WIQ310EU4Ah2jvcCmGNefwmA5ot/JO64Uismh1q4Z+s3nyLAIpkn2MMumo+qQBEY51oSv2w0suF9jYtY11VAW0drbxaTqruW/n+EAUK01i4OhWH0e6XD9uuS6CFECgwncrcv3rr+//nf5j61rs6G4AjQBNtyvbZKPuvaADW7hOuaED77L889vOFA/FcUaRM8ONH/+KHkJxVwPzPAtCloaByQ/jgoM4HwrXM0XTprenlM7nW2jsKSR5hLftDK3cFu6kBq7oCmLLih7ni+Qfho7x7ZFj2OVSKKFTWWK97bCdYMn6cp2wAorkMwKqBxbYqmBaHcGFjhx0aHfyLzQyW2hyIxALqc8zBVJwIgGgx4L/qoZDqNWk1XzcVsLqOAjbuXVd/y4SNxRIABQAKRKAgBg3OxMCjUnaxmPcynus6SoAmfemb3/vOr/6r2bduG46pkSjSmmBlT/u6F/7rnNihJssgoPo6gLDN3FCUSIuBfaY89iNMgQLnfpsbv8BREN1/wwgAcfBXX0y9OKoWfdnnFi9Pz/3+RRAIRsvpl+XN8S9Ws3/1wge7qAHtlwICgQh8JXpt75XxzOf3C9dU+QAFirQVz5XyP75X+PF9PV8CxwCzNryBmqQbbSz8C9tKlmtvl3+y55hWlCmMzWf6nIND/kez0d1FMKssEVrX8BK2Fcq03m+/rcMJEAHIjwHRmRjwzoza431SymChYLqWO5gJ7iwU3p7KXpkyHSvJgSCtSVNycDx12/Zp/Ti4qhS+UPdxaB46nQvskyPDv3yGNJHWwpAzv/Vm8P4MN365AtgKDUCA4vkp++CAuTujFn17X7851uO/87AVJ6/N/h3UgA6UAmBKilT47qOyIzSSQUPqXCgs6R7dkToxgikjfpinxUo1gC3a19g88mz9M6YNl/9tjo1WVwBKy37HGPTi+aLO+jXijS2bCjXDoI3MpTW/O1wrFpTWumPSsi7FoLS9f6D3Zw56rz1j9DsUKgIy+1xdihbfvJv93g3/4ZLpOpq0jhRpIiBK/gNdtn2gjakhATVekGdGk6uyoxud8O4c3zX8y2dIEUVKpqzZ33wzeH+GG78sAE9gKAiFUPkkKSgOLj1Cz2yw4E2WqNXsnyx2ZMMPyeas/M1oQN2/Ciw7QhcmwzsLIm2boxk0hM6HwpHucztSJysykPVBEZhy5ViV1s9K6yTuFlsH1nHaYq1po8jod83hVDxX1Fl/pQfQInSozvNpZkbRRl9YO51wgaAIChFosg8O9n75cM9n9xoDKQhjFCjTliqGhfOTS391M7gxj0KAIZRSycI/OVi4aaDhBmyfzbB/tQZMLglvlQY0GvqESIFt7vz1V0AKCmI54C6P/dScVMxgAYAtGQryXh1HgboYORMD4Uw+vpNF16j3EBLf/8VGpW5np/s3bwfVnxtOYEkwZPwwV7xYJQNSrFQDx3fJARcNGU/mIFbN9w3UudedMy/rh/HbW79rkv2uMeSpuaLK+jXZHms8AjZ+DbTOk+LX5QglU7AxQTESvY738u70Z/dlvnhADqTIV4go07bOh/k37i9+57p/bQYUoSk0aNLlRT8kvzrY791kTFDNUmCVBqzuByCC0qBh8J+eTNJ+ZL9bPPdg7nd57IcF4EmlRDwqBLcWvFfHk0+79+JYMJmr0YA65+duI6OzI2EPnbWDVjtCDWUgqQZswzkylDqxy5ro0/kofpSHYgxGlS/UsN+7AcbHOh5fHfq26u+xifsECErLAdcYTsWzJbXgl3varZfkhGvE1UGtFLV/BmSL502KKl+BH4teO/3Zff3/w3PuqRFz0CU/QgDRY6tCmHv9bvbb14Krj4kIbQkItNKbodaGf/cX/mv1jevqgNQqLyhhf0WDv3wmdWpU5wLZ7xbPTc59/WL5UZj/WQCesAZoAk3e2YoGOAZQI+dHNCpvOx7405FSoLUM3F0Q6aQ3IHQupFibI+nUmVFzd8boc+L5Ei2UQBOYonmmaZOVdsNdYLA6rG39PgtViYfSst81htPxTEEtlEDKytEFLT17XLM/jG2fjdwiMQJBIAgBiqAYAYH93LD36p6+nzucOr4LBFIxAgEybat8mP/hnex/vhp88JgIwDEqcwrt2VEb++eOB0VUa0BdPwBr2f/kSLxQNAZSxXOTc1+/wOzPArCNNCA5U6VcB9zNgmU08P0FbOl0f5tMvzEZeGsyvLMgemxzNIOmJD+mSFljGff5nannd8rBFBoyns5DKQYpQGDLvcRNYpw7NqiGq/0E2e8aO7yKAIhWO3FXvxZsuPkZNzjvVLfkVwCBglIk+tz0y3t6PjeR+cIBZ/8AIFCowBCyx1K5MPeD29n/eCV471Ed9bfrL22oEdwV9l+x0VZ5QYigqYr9S0afWzw/xezPArC9NCC8nU1/5hntxyDQe3EsnMzFU7nUK+ONR9y6Ot2/ATtoXc3hZRmQVaZQxpG9jvQsihSVIqz4QubuXqPPUUsBFSMIVPkEyg3TOrZhsree38IqARhImTvSNQLQZju6wcvAVgS35itczoCKNfgKLWkfGvQ+tafvy4dTZ0aNQVf7McQaUyYg6lyY+8Gd7J9/ELz7iDSA24j6aQsX/puPCaqKK6/vB9xfBAWD/6zM/jJjBx/MzP7WOWT2ZwHYbqnR5kiPfXhI5wO0pPPcsAqUNdYb3l9s4PvDFgb+dKMUqKsGpnPFt6cKF6d0MTKHPUxZwpK6GFGordEe9+iO1JlR++CgWgooF1A+BE0gEaRYdzOgnW1lragWV4I0ywLgxTNFNV9qvJe7nelVbJ5+2kI/KiM95Y1LiiAfghAiY6c/u6//7x31XhpzDg9BssMLUaZMinV4eyH751eWvnM9uDpDmsrU3+YRmNth4Q9t9I2rNWDfAFpG75cPpc6MqgVf2AYizP/BJTVfQomgmXp4I9j22RyASACDXzuTenlcL5ZKH8zG8yU1Vyr84A64cj0Bn10I/OmeDFTvHYs1RFqkTHO8r+enJqw9vTJl6kBBrAFAuKaOtc6Wiu8/9j+aC28tUDECouT8GZRYP6BIHTp5ptk7H8TWgUH36M7SB4/CG3OJX7f2GP6ax5+18+4lshdriDQEClKm6LW9F3ZaBwftiX7hJm+aAkThGjrWeikonH9QOD+pl3yINdgGSGxwePKmqH97sD/UHNrsnhqzxjPGsGcfGhCmBISZ33wz+GAGBR/y1RkY/BZ0qghIPo5zX7+AQoAtgxvz9oGB9KvjaqHov/0QM1aDOWVqfsIirpm1tuHHWevR1iTf1fNLyafREGBKrSi4NhPcnBO9jvfSWPrsbpGxhWPqQkixFhkn81P706/t0YtB4fI0+XHh8rReDCgXgi3BEuWVeHLuOW38x9H4O6JVfr0on0q87t257bN/Zfc4CiSlISbwI0DAlGU/P2SNZczdGefAgEhZpDT5sS5GwjXANXQh9K/P5r57K7q/qIsRmAJMUU5vrqO/raf+rrJ/ZeIzdWoXAPpXZihWqVMjs//3m8EHMzzyzxXAtn47UYjM3zlsTvRbz/QJR4KGmT+4GFyexl678YW7BTu8ulQKtFEQoGtaE/3OocHUiRFj2KNIkR8nEaTCNYFIFyP/xnz0YCl8sBTcmF8pCwBAYnKc4Wb1oIEpjxDG1sFB94WdpXcfhtdrK4C2vt+W7I9VmdixBoCaxf7JEXRN7+SI6LVEyiQ/pkABARhCuAbFuvT+4/DGXPH9xypbgqj5kr+r1P+kYoJqJj5H9FJQujJj7kwv/vsr/ruPmP1ZAJ4GDZBi8Gtn3LNjaq6EjoECZ36/pQZsfeDPFsjA8gBfqCFWYtjzToxYBwed/QMiZQKCLkUQEyCgY6AldSkqlwWluPDWFGjSxQgKEdgSTJFUGIhAeqP1ATUUgF2l96bLAtCOq9CQ/bEqnAeBFJUzKf0YAES/Q5G29w9Y4xlzrNc5mHz7qEsxxBoQ0JboGLoY6UW/+N6j4Pqc//5jiDU4Bhjlows2EhZEm8gb6vbCvx32Pzmisj7aEg0x+1vnmP1ZAJ6uNxUHf/VM6qXdar6EtoGy4xrQ8VKgOzKQREogUKShGIGbLIFH0TW8k6Oi1xaOqYshaAINIFGkTCCIsyU0ZXBzPrq/GD5YCm7Ooyn0gg+awJJgiqSGKHcOANo6zBZqLaBEAI7tqlQAsn6Jjc1PuSlbOpWnjXVZkPwYNEHKFCkTBHqnR9ExvTOjKBFdU6SrFvsC0ZIohS5G/vW56MFi+GAxuDFPhRAkJn2R5LjQjcyV0uZusU3Yf6GyePpNdn5YAJ7G9xVx8GtnvNf2xHMlFIiGmPn9i8GlaczYlZbBNgj8We8lgZu4siSCIlAaAgUImDKtiUHn8GDq2C60pOx1AEAXo4pfT2gbaEtdiKgUkab8+UkUENxeCG8uoG3oQgjFqJz94FTmYaqEoeK9VxUNy3a/QAhi+9Cg88Ku0rsP65vAzQ41i/VK6yTSEKnyqSz9DgCgIbwXx0CTNdFvTwxQpI1+BwB0ogrJd2RJdEydDyjSwd1seG2m+N5jlfWhGIJtgFlpgeiNnpD+BKi/Q+wvEEIFBMvsLzI2xJrZnwXgaQ6OFpj50sGev3Ug2QOFhpj9V5f8t6fBliBEY9N56wN/tlgGlsdgyu6Qxj4HTemdHkXX8E6PoiVlxgEEXYpB6zJfIwjXBIG6GOlCKGzDvzkf3lpAW1KkCxcmKbFTEHUxgmJUtemMwKwUDcvGESL4sf3skHt8V/Hth+GHs+AY9WVE0qvAlRF17HXKLz5U1kS/va+fQgWWTJ8ZRUMAgOx1QCJFigKdDAaAQLQl2kaZ9G8vRPcXw/uL4e0FHSkoROCaNa2OjfF+V6l/C2KCBIIfC8fs/8XjqVOj8ULJ6HNK7z3Kffuj4MM5Zn8WgKf53SVwnt8x9M9folgDAbpG6fL03B9eAoEgO6UB3SgF2rs8cHMXmkAESN4Z8GNAwF4HTemdGUXH8M6MoillxgGRsGpcZcIQWgZWfBu16CeRZ2jJIBEGUyYBYWjK4NZ8eGsBLUnV80uBsicGnOeG/Sszwc15sI3q8wDQEN6pUTBWng4M4Z0eLR//SYSJz5PE2peilX1YBCCEcA0QqAsRxaqW9DXkA7ANMAQIBNnE51nXFifa9C2e4MJ/+XSXUyODv3gi8QPLOT//3/myNvDEJwvAU/wWG4JibT8/PPzPXy4nmPc5xUvTc79/ESSCIRpf308k8KfbMtBa2xBXbJZqMTg7Bpqsff3O/gEdxMKzEualUFEYr9qCWyMMCYPoYkiJWbR8ChYBmDK8mw2uz9sHBuw9GQp11WsjQJTJer/qda8QfcUgSn4lPW0gUFkfECim/IUHKDC4tRDdqSf9Vov99W5t7Sr1bw37G4Kyfvl0FwIqRXLAXcn5SbKvGSwAT/v5AaRoRQPCWPa5xben5373QtIzbLrG2bLAH+zEpYIduvTqxCCodFY9i4LY2j/g7B/Q+dDaP2DvH6BQoUDZ61TitXFFGDTUcDpUGgDJIWWmEdya96/MOM8O2xN9FKg1tiWvED2CRCpFVIxAIMW6cHGSlAZFhYuTFGsAoGylX90O6Xee958E9a+75QtAANnQOTsy9D+fKX8u+l1OeWMB+LhrAACVYpmxSx/O5v7rteDDWeyx1jcatAWBP5u5YLBzl2HdbKWodF8JIGUKzyRF5e6rIRCAQmVNVIRheTWf2DW66sRHIrRN/8OZ4uVp98SIc2SI/Li8faFym8RWWm4IU6wLl6aSoX60ZHhrPkhsJU2U9YEIEMvbF6B2YnWzVL59qL9zMUGIEGuQIvP5fT0/NQFClCtjZn8WgI+5BhwdHvxnZ4Rn6kIk0hZoPfN7F4PL09jnJIvH7RX4s8nLBjt6PWLV/CUAqKoNsX4MRAAIRGVh0GWeKUvCxABFcfXJLUhQziNSGlQlBzrha0SIdeGtpLG80gZYIXqqaiwv030SZdGB8fwN34U2e5OtiQkSCHEy7nnaO7u7PCPnGqWLU3O/c7H8I2D2ZwH4GEIgaBKu2f9PT6ReXtkiMPsHF/3z09BntdrftJWlQLuXBnb3KsP2Rq2Wq4SEnFVtUkL1yGb1D6IUWy/sSL20u3juQfjeY3AN0HqlcV+9nF+GIZbXr+vbj7YxOqOO3rQbC/+NsX8xAoGDv/Ji6sSIWiihbaDA2a+f9995tO4zNRnAaaDwNEUGJQMtpYvT5mjaPjioixEgpk7sQkcGtxdAERhiizRgi2Vgk+sNXOuNXf5KWGb5WBVAMCQ6BlgS7eUvA000dqTNHel4rqgLAbgmWBLs5MsAS1adMVn5qnuWjjP+Ru67/ai/1cCPgHxoHx7q/8cnUkd3qMUAUyYKnPl/3gzee4ytjotgsAB8fDQAgKB0YdocSVt7+yDSpCF1ZtTY4ZUuTEKowJLr1oCnSAY6VXziOt/2OvqOtDGYMnf1xA9z8UyxPJLbPsV3iu67x/vdo/4NLPwTJ20hcE6PDH/trDHk6VwoPJOK8ezXz5e3evG4JwvAJ0UDEACgdH4qvJ31Xt4NUuhF336m3zowqOaLajKHtrERru9q0kO7hLvlSrCRyAoEpY3hlLmrJ36UV7PFZXun60S/2cekzjzmVuaDJrt8pch86WDf330OCKkUywGndGFq9jd+HE/leNifBeCTCBQYP8wHtxfcE7tE2tL50Bzp8c6OhQ/z8YPF8uFZW1kKdFIGNkTtW9eTQoirBKBcAWzhCqBL9+kq9W+M/WV5l+/AV09kvnhAF2IEEJ5ZOj859zsXKVTM/iwAn+iWgHpUKHz/rrErbR8a0IsBAHgv7zZ3Z0oXp7pjB3Uo6aFLBcHWiEFSAQylzJ098cO2K4AtZfx13nMbUn/Z9gmdUyPDv/6yNZpR2SDJd5v9f8/lvv1R9VAWgwXgE9wWDlXp4rQ5krb29UGsyY/tff3W/n41X9q4HbS9ZGDTpI7dEYB1WUCwZY0B6vBtuxQN3abt8/PPCsvQxVikTSrFs799nlu+LACMJi2BV3aja+jF0BzthB20HWWgQ3SO20kAaMtF44mHxLX4pzrbpxiTJmM4VTw3OfsbP44n2fRnAWA0awl8NC/7HWtvr86FQFV2UKDQaXlqVVeTHjYZ+raVRg92TQC6QlnUrZs/kXzQ5IjN+RrbR7gGaFr68w+zf/o+m/4sAIyWLYGZYvGNB+Zoj7W31g5aKMV3lsCRrSJrur3Fd/Ohb9tlWyJCXBGApAewlU3gjT0TwRbFRWx4eFQgFCKQIvPlQ9W2jy7G87/7VuH1e2z6swAw1tYAQCidq7GDrLEe9+QI2jK4nYVIrYQQPKmkh+4qQff1YLkCGNmSJvBmygeC7ZIURGvl9+VD+8hQ/y8cS392r/ZjUiu2TzSZA4mg+RPOAsBoY8tSjR30TK/KhQCQOjNqDKWCKzNUisEQmyL6bRX/ufV6sBUCQFt37ycbEocIMUEQO6dGh3/lRWPY01lfOGz7sAAwOmIHjfVYe/uAQC+F1u6M99qeaKYQP1gCBDS6Wgp0QQY6yeS4nQSAnoBkdCokbjOeDwEESjjGwC+d6P3yYQoUBUp4bPuwADA6age5x3aKtKX9GE3pnd1tjvUEV2dpKQRTthoQ2jIZ2Bghd8XmwW4KAD15c6iDIXGbCDVCKaAYQaicUyPD/8vL1nivLsZoCOEapYtTs7/xBts+LACMDthBgBA/LBS+f9fY6Vl7+0ATBcoa7029tFt4ZnBzAUrxGgNCWykDG6b1re0BVwQgHT/MVQSAYHu3gbcuF7qdhX82sI8O9/+j45kvHkjO4RGuQcVo7ncu5r59nSLNtg8LAAM6lSNNoSpdqJQCnkmlGC2ZOr7L3NOrFkrx3SWwBAix2cB9gG0R/9ltMXgCTeBN6MtW5kK30+wthGDIzM8d7P/K89ZoRhciNLC88P+/3ogeLK0cj8xgAWB0bLNYVSlg7u0DTToXWGMZ9+QIWDKezlM+AlOA2IQj1KWMh00SOj6FAkCw7fJBN5dijQIh0hBp57nhvq+80POT+3QpplCJ1KqFP1M/CwBjK0qBtKWLMQK4x3Z6L+2OZgvx3UVQGu3NOULbVgk6piidFoBOUR7BkwmJozUPMgIoRCJtDfziid6/85wx6Kqsj5bkhT8LAONJlgLW3j40pF4K0DG8M2PWwUGV9eM7i2AKMNba3PRkQ9+65PNgNwVgWyRCdzQkbk3qR4R8CKbMfOlQ/z86bu3r04UQFMleW+dDXvizADCeaClwY1702vaBQQoUhcranXFP7AJLxo8KtFBae0ao82k/G+L1rT6ctGon8PTW7wTesJBsZThoZc4n1s5zO/q+8kLPZ/eCIgq17LEp1ov/6drCv7zEC38WAMYTKgUSHntcLL7xgEJljvXIjK0LEQK4x3elTu0SaSu4uQDFCCxj7QVa59N+tmUQ9NPYBN7icFBMzm0nWAzto8P9/+BY5kuHjSFXZX00pbCl/8Hj7L99t/jj+7zwZwFgbIOD5gmCa3PF1+8ZwylrXx8aUi/6wjXdY7us8V6dC+KHOYg0mPJJyEAnGB2fTgEgeMrCQRPqjwgKkehz0l/c3//3n7fGMjWez+9eXPpPH6rZIkpc99mZDBYARjdYBiVSsOIIWQcGKVA6F5ijPamXxq2Jfp0POy8DTzD+E7efAND2zgelNlYSZeq301/cP/APjqVOj1CgdBDLjE1RrefDM/4sAIxt6whBqMyxHmMoRb6iMDZHM6mzu8syMJ2DSKNtdJJnt0/2J3ZZAGjb2EMdDImTAjRBvor6T44Aoi5GImWhKfz3Vnk+TP4fCyC/BfDxc4Q0AYDwTO8n96U/t1f2u1SMiEh4FhD4V2dyf3kjeOcxuBIcAxDWXsp1Pftzy69DRAhi+8iQe3KkdHk6+HAW1hycfbpCodu5ZbKrK9aQj6DHynxxv/fquDGY0qWYwhhtAw3hfzCT/4ub/vuPy1WmYuLnCoCx/UsBiRSo8KNyY8Dc14em1MWQImWN9zrHdopeG00RP1iCuD1TaOtSoLdED55IE3hrQqHbpP5lw6ffSX/6mZ6fPpD53AQQ6GKEhpBpa9nujx8XylLBng9XAIyn6GeLorxkc54fTv/0fufoDhCo8yEKFD02Rcq/OpP/q1v+1RkgANdsqxp4AvGf+NRWALSlD9CmhCNCqMGPxZDrvbYn/ak9xrBHodL5EB1DuGY8Uyh8707+e7d1MWLqZwFgPP0/ZAIAcJ7fkf7pCefoDkDUhRAQRCoxhR6vyIBtgEQg6nBBsH2CoLsoAJ1jyW7kgybeYKzBV2LQ9T69J/2pZ4xBV/sxBTFahkiZ8Uwh/707hb++rQtRtZ3IYAFgwFM+Kkr1MiBQF0KARAbIvzqT++7N6O6iLkRgSrAEQHcKgu5eethlAegaIVJ37oKVIIdiBIYQvY73yu70p58xBtwkyQdtmaz6a6hfImjiTu/HHga/BZ8IJDwuEIj89x/77z+ulgEqxaS0+9wO+9CQXvILbzzIv35PzxTAFG35QrQhTqcuicHGmqRU+YLt3wZu917LPd5cCKZ0nhtOf2G/9UyfTJvaj3UuBFPIPieeKSx966N66udmL1cAjE9ANTCc/ukD1kS/7LF0KUoawsIx4pli8dJ08NGs/+4jwHX6Qts8CLqmAhiuVAAzWzQFRFty32q3Z0fKOzViHRx0j+0CAPIjUiTTlo6UXgoLf3Mn/z1e9bMAMD7BMiAytveZPenP7TOGPV2KINIgUXgWRcq/Opv77o2KLyTAEOumCdyWF+mWCcBWhkILBABQBH684va8tscY8ihSuhihFMnBQf4HM7nv3IhuLmg/ZupnAWCwDIDwzPTn9nmf3St6LGFJlQ8BQKYtHWm95OffuF/48QO95EMpBs9EQxDB+hgTt9Nl2w0B6CCBrvehkpMXSxEoEj2Wuae354sHrGf6pGfqIKZAoW0Ix1D5MLy1kP+LG/77M6svAAYLAOOTehUITGxf4Rjm/v6enzngHB1GS+p8CEqDKYUldTH2b8yFH80WLk3rRwWwZLkmAFj3rAg+6St6MwLQJbrcwMNKBEWgCEoRGMJ5Yad9eCh1fKfoc4UhdCkiIpEy0ZTx40L+e7cLP7inl4KV9gBP+PBHn98CRk3PsEIKzvPD9rPDqZfGjF3psoGAiI6BlowfFYqXpv1rs+HNecqHIAVYG1WCJ3UNJgLwbEUArs48iZ3AG9WSZd4vRuAass9NHd9pHRp0X9iFCe/HCqUQaYsiXXp7OvxovvDDezofMvUzWAAYsA5fKG15n95jHRpwT4ygKXQhpJhQokhbuhTprF9855H/YZUS2AKkAICNGwv4cReADb4tiAJJ6XrePzzkHBgQnkVal0XaNdEU8cN88dxkcHWG3R4GCwBjQzKAsDwOWC4Izo6JPluYUhcjIABDiJSp/WolmKNCBBrAlSAFSkGaNkWs+JQLAG26JgOAWEOkIVCQMmWfU8P7SpMfl38WjqELoX9ttmbJzz1eBgsAY/PtAQAQrmHu6+/52fLkKCmiUq0SLAaFi1NUigoXp/RiAMUI7KpWQcKwtG2awB0XAOqMOFUW+xpKCgRgyrQPDVrjveZ4r3NosJb3UaRtXQz1Upj/69uF79/TuWCF9wnY7WGwADA6XBDIXjv1yrh1eMA5PCTSdUpggAZdjPxrs9H9xfD+YvDRHBUj0FTeVtZZMdhME3hjAkBdCOpYJn1Ny4t90Wt7Z0bRNb0zo6LXFq5FYVzP+9mgeH7S/2AmvDlPgeIlP4MFgLEVcdNNlKCyMgVAx0DL0KVwpSy4MEWhokUfiMA1E6pasYm28lzZJ9sExsprAIBIA0KZ9NOmMKW1v9/a02vu7nUOD4mUCQJ0MYZYgwAQQqStGt6/tUDJLD+7/AwWAMYTsYaqlGDQPjSIhhBpS+dD0Bp0pSwgUFmfIlW4MEWlqHB+EjTpUgT5ik1EAKZABNLQdT3YSgHAKm8HK41cAChFgCgGXIqUfWDAGu819/Ta+wfQEKLHpiAuMzsCOgYaQi34FKgGvM9WD4MFgLFNlECkTHNvr3N0R+rsGNpS9jsUr5QFIMtiEM+X0JTBjbno3mJ4fzG4MY+m1PMl0FTeYUAAEkEiQpUkdM5n75YA1NA9EAHEuvya/RgUgWeKlAkCvbNj6Jre2TEUiK4p0hYFMQUxUPKulkWUYh18NBdemyv86B6FmgLmfQYLAGPbKwHaBlrC+9SeSlmAoscmv4rjktvYhs6HVIpIU/6NBygxuDkf3phHx9D5EJJIekOCJcr3MkTinTTYikxbJQBY9YyIKIAIEIGS8fykdinFQAQCsd8BAJTCe2U3KLL2D9j7ByhSxoALCLoYgQbQVHZ4PBOIqhb7j6M7i7oYrTyzRGLeZ7AAMLbzhrIyG1aVBda+PuvQoLk7Yx8ZQkOIHgsU6WJUtokEggDhmiBQFyOdD4Vj+Dfmw+tzosf2r8+FN+bRlqSIsn6FqRFcY8UpWtaGirqUSbm6eljvTmDEBg9YzfIIEGqIVHl3lWcmIzpoCO/l3SAQpfBe3o1SAIDsd0Aghaq8iqeKvWNK0KSyPoWq8KP7VIoLr9+jqGqxv9zXBWCLn8ECwHh6Lq7asmDZI7IPD5Gi9Gf2oCVlnwMCKVLkqyqfh9A20JTJMpkKEUikWBfOPaBIg0SIdOHcA4p1OQRNV2tD1QrdrFQPqwXguWH39GjprangyioBWF7F191TQ5nlNaEACpR1oLyih1hb+wfsAwMUKJQo+xxABCJdikBXPaZAkTJBos6FFOvg2mx4OwtKF35wjyK1MsmzvNjnvi6DBYDx8SsLAABtiab0PrMHpLD29jnPDulACc8UngU6qQ+o+lAzQBApExAAEIhU1l8+6qCsDbFeuTEBWrJsKNmSdO3SPoytg4PO8zv89x+H1+fIqhIABNCEhvBe2g2GWP57FEihWmF5AaABE09fEwikQFEYV+ytymtwJJoSiNScD0gU6fwP7qHE4Npsnb1TXukvJ2ow7zNYABgfWzFY5WULzyRF1v5++9BguT4wJWjCRBKIgCA5xazhqTIVbaj6V4Hl6qHuyHciMI3wTtb/cM45Mmjt7YMoLs9lVt23vIpffhqCepZfGeQHIELbQEsmj6/mfdKElgw+nA3vVNb4sQYg8lXN+yGRmPQZLACMT6xNhFBfHJTrAylIkzXRbx8ZpEChKbzX9qApkraBHHBWWLtOG1aatI1YlQgtI7gxV3r3sXtsh31gkMJaAWj2+ahmeQAQqPMhFSNKqo1rs+GtBRRIoS68fo9ijQLr1/jJ7oflJjYzPoMFgMGo3iGFCATQ8GBCtCUIBAI0hPfaHjDLFk3yv2VtqLquMWWKtFU/NpMIwEdzxcsPUyd32YcaCQCRmq9pKtSwPGJ5gX9tLry1gAiAjbh+9Rqfl/kMFgAGY90z9cmfmx9Xi7asJvHEZbIm+u3DgxSqOncIpYjnS/HjgrHDMwZcUrrmBogQlVfx1TVE4xX9aq5numewADAY3b1mBVZP5G/ZUebLLI912xGY6xksAAzGNrqcK9VDIz+/Mozf6I7U7HwbZnkGg8FgMBgMBoPBYDAYDAaDwWAwGAwGg8FgMBgMBoPBYDAYDAaDwWAwGAwGg8FgMBgMBoPBYDAYDAaDwWAwGAwGg8FgMBgMBoPBYDAYDAaDwWAwGAwGg8FgMBgMBoPBYDAYDAaDwWAwGAwGg8FgMBgMBoPBYDAYDAaDwWAwGAwGg8FgMBgMBoPBYDAYDAaDwWAwGAwGg8FgMBgMBoPBYDAYDAaDwWAwGAwGg8FgMBgMBoPBYDAYDAaDwWAwGAwGg8FgMBgMBoPBYDAYDAaDwWAwGAwGg8FgMBgMBoPBYDAYDAaDwWAwGAwGg8FgMBgMBoPBYDAYDAaDwWAwGAwGg8FgMBgMBoPBYDAYDAaDwWAwGAwGg8FgbAv8/21kwJzujPd6AAAAAElFTkSuQmCC"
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
    for job in (sweeper, resolver):
        threading.Thread(target=job, daemon=True).start()
    try:
        srv.serve_forever()
    except KeyboardInterrupt:
        pass


PAGE = r'''<!doctype html>
<html lang="en"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>FlighttrackingERT - Live Flight Tracker</title>
<meta name="description" content="FlighttrackingERT: live flight tracker with satellite map, aircraft details, METAR and replay">
<meta name="theme-color" content="#000000">
<link rel="manifest" href="/manifest.webmanifest">
<link rel="icon" href="/icon-192.png?v=3">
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
#bInfo{position:fixed;left:8px;bottom:8px;width:24px;height:24px;padding:0;border-radius:50%;background:#000a;font-size:13px}
.leaflet-control-attribution{display:none}body.credits .leaflet-control-attribution{display:block;max-width:calc(100vw - 50px)}
#toast{top:74px;bottom:auto!important}#alerts{display:none!important}
#alAll{font-size:10px;padding:2px 8px;margin-left:6px}.al{display:flex;gap:10px;align-items:center;padding:7px 0}.al div{flex:1}.al small{display:block;color:#9fb0cc;font-size:11px}.al em{color:#ffcc00;font-style:normal}
.badge{width:32px;height:32px;border-radius:50%;display:flex;align-items:center;justify-content:center;font-size:11px;font-weight:700;border:2px solid #fff;flex:0 0 auto}
.atc{display:flex;gap:10px;align-items:center;padding:9px 11px;margin-bottom:7px;border-radius:12px;background:rgba(255,255,255,.06);border:1px solid var(--edge);color:#e8edf5;text-decoration:none}
.atc div{flex:1}.atc small{display:block;color:#9fb0cc;font-size:11px}.atc em{font-style:normal;font-weight:700;font-size:11px;color:#1b1400;background:#ffcc00;border-radius:999px;padding:5px 10px}
.atc.main{justify-content:center;background:linear-gradient(135deg,#ffe066,#ffb300);color:#1b1400;font-weight:700;margin:0}.atc.main.hide{display:none}.how{margin-top:8px;font-size:12px}.how summary{cursor:pointer;font-weight:700;padding:4px 0}.how div{display:flex;gap:6px}.how input{flex:1;min-width:0}
/* ---- phone-first layout, radar theme ---- */
:root{--glass:rgba(3,10,7,.9);--edge:rgba(80,255,160,.18)}
#dock{left:8px;right:8px;top:auto;bottom:calc(8px + env(safe-area-inset-bottom));max-width:600px;margin:0 auto;flex-direction:row;justify-content:safe center;gap:2px;padding:5px;max-height:none;overflow-x:auto;overflow-y:hidden;background:var(--glass);border:1px solid var(--edge);border-radius:20px;box-shadow:0 8px 28px #000a}
.fab{width:62px;height:54px;border-radius:15px;background:transparent;border:0;box-shadow:none;gap:3px}.fab span{font-size:10px}
.fab.on,#bFilter.on{background:rgba(55,226,138,.18);color:#6dffb0;box-shadow:inset 0 -3px 0 #37e28a;border:0}
.sheet{right:10px;max-height:calc(100% - 175px)}
#panel,#side{bottom:82px}#bInfo{z-index:998}#play{bottom:84px}#bStop{bottom:86px}#bInfo{bottom:82px}
body.credits .leaflet-bottom{bottom:78px}
.leaflet-top.leaflet-right{margin-top:70px}.leaflet-control-zoom{border:0!important}
.leaflet-control-zoom a{background:var(--glass)!important;color:#6dffb0!important;border:1px solid var(--edge)!important;width:40px!important;height:40px!important;line-height:40px!important}
@media(max-width:700px){.leaflet-control-zoom{display:block}#panel{top:auto!important;bottom:82px;height:55%}}
.tabs{display:flex;gap:4px;margin-bottom:10px}.tabs button{flex:1}
#types button{text-transform:none}.t-hybrid{background:linear-gradient(115deg,transparent 46%,#ffd54f 47% 52%,transparent 53%),linear-gradient(135deg,#24502f,#6b7f4a 55%,#1f5673)}
.t-satellite{background:linear-gradient(135deg,#24502f,#6b7f4a 55%,#1f5673)}.t-normal{background:linear-gradient(135deg,#f2efe6 55%,#a6d4ee 56%)}.t-terrain{background:linear-gradient(135deg,#cfe3b0,#e9dcb5 50%,#a6d4ee)}
.t-silver{background:linear-gradient(135deg,#eee,#bbb)}.t-dark{background:linear-gradient(135deg,#0c0f15,#343b49)}.t-aubergine{background:linear-gradient(135deg,#0e1c3a,#2c3f73)}.t-plain{background:linear-gradient(135deg,#1d4e6b,#2f7396)}.t-bw{background:linear-gradient(135deg,#222 50%,#999 51%)}
.leaflet-layer.aub{filter:brightness(1.35) sepia(1) hue-rotate(185deg) saturate(3)}.leaflet-layer.plain{filter:brightness(1.6) sepia(1) hue-rotate(160deg) saturate(2.4)}.leaflet-layer.bw{filter:grayscale(1) brightness(.72) contrast(1.1)}
.check{display:flex;gap:8px;align-items:center;padding:4px 0}.sheet input:not([type=checkbox]){width:100%;margin-bottom:7px}
.wx{display:block;width:100%;text-align:left;margin-bottom:8px}.wx small{display:block;font-size:11px;opacity:.75;font-weight:400}
.wxm{display:inline-block;white-space:nowrap;background:#000c;color:#fff;border:2px solid;border-radius:999px;padding:1px 7px;font-size:11px;font-weight:700}
.alogo{width:54px;height:26px;object-fit:contain;background:#fff;border-radius:6px;padding:2px;flex:0 0 auto}
.actions{position:sticky;bottom:0;display:flex;gap:4px;padding:8px;background:#04100a;border-top:1px solid var(--edge)}.actions button{flex:1;margin:0!important;padding:9px 2px;font-size:12px}
#panel.flight{background:#06110b}#panel.flight h3{margin:0;padding:10px 14px;font-size:13px;color:#06110b;background:#37e28a}
.fhead{display:flex;align-items:center;gap:10px;padding:10px 12px;background:#0b1c13;position:sticky;top:0;z-index:3}.fhead>button{font-size:20px;padding:2px 10px;background:transparent;border:0}
.fhead>div{flex:1;min-width:0}.fhead b{font-size:22px;color:#6dffb0;margin-right:6px}.fhead em{font-style:normal;font-size:11px;font-weight:700;background:#dfe8e3;color:#12201a;border-radius:5px;padding:2px 6px;margin-right:4px;vertical-align:3px}.fhead em.t{background:#14634a;color:#d8fff0}.fhead span{display:block;font-size:14px}
.fphoto{display:block;position:relative}.fphoto img{width:100%;display:block;aspect-ratio:16/9;object-fit:cover}.fphoto span{position:absolute;left:8px;bottom:8px;background:#000a;color:#fff;border-radius:6px;padding:2px 8px;font-size:11px}
.froute{display:flex;align-items:center;text-align:center;padding:12px 8px}.froute>div{flex:1;min-width:0;cursor:pointer}.froute b{display:block;font-size:42px;line-height:1.1}.froute span{display:block;font-size:13px;text-transform:uppercase}.froute small{color:#8fb3a0;font-size:11px}.froute i{width:46px;height:46px;border-radius:50%;background:#12301f;color:#f2d45c;padding:9px}.froute svg,.fprog svg{width:100%;height:100%;display:block}
.ftimes{display:grid;grid-template-columns:1fr 1fr;gap:2px}.ftimes div{display:flex;justify-content:space-between;align-items:center;background:#0f2418;padding:10px 12px}.ftimes small{font-size:11px;text-transform:uppercase;color:#8fb3a0}.ftimes b{font-size:16px;white-space:nowrap}.ftimes div{gap:4px}.ftimes b.live::before{content:"";display:inline-block;width:8px;height:8px;border-radius:50%;background:#37e28a;margin-right:6px;vertical-align:2px}
.fprog{padding:18px 14px 8px}.fprog .track{height:5px;border-radius:3px;background:#274235;position:relative;margin:0 12px}.fprog .track i{display:block;height:100%;border-radius:3px;background:#f2d45c}.fprog .track span{position:absolute;top:-10px;width:26px;height:26px;margin-left:-13px;color:#fff}.fprog .ends{display:flex;justify-content:space-between;gap:8px;font-size:12px;margin-top:14px}.fprog p,.fsec.none{font-size:11px;color:#8fb3a0;margin:8px 0 0}.fsec.none{padding:12px 14px;margin:0}
.fgrid{display:grid;grid-template-columns:1fr 1fr;gap:14px 10px;padding:12px 14px}.fgrid div{min-width:0;overflow-wrap:anywhere}.fgrid .w{grid-column:1/-1}.fgrid small{display:block;font-size:11px;text-transform:uppercase;color:#8fb3a0}.fgrid b{font-size:15px}
.fbtns{display:flex;flex-wrap:wrap;gap:6px;padding:0 14px 12px}.fbtns button{flex:1}
#panel .actions{padding:4px;gap:2px}#panel .actions button{display:flex;flex-direction:column;align-items:center;gap:2px;font-size:10px;background:transparent;border:0;color:#e8f5ee;padding:6px 0}#panel .actions button.on{background:rgba(55,226,138,.2);color:#6dffb0}.actions svg{width:22px;height:22px}
#panel.mini .full,#panel.mini .fphoto,#panel.mini .fsec.none,#panel.mini .fprog p{display:none}
#side{z-index:1006!important}#toast{z-index:1007!important}
@media(max-width:700px){#panel.flight{top:0!important;left:0;right:0;bottom:0;height:auto;border-radius:0;z-index:1004!important}#panel.flight.mini{top:auto!important;left:10px;right:10px;bottom:82px;max-height:48%;border-radius:18px}}
#panel.mini .ftimes,#panel.mini .froute small{display:none}#panel.mini .fhead{padding:6px 10px}#panel.mini .fhead b{font-size:17px}#panel.mini .fhead span{font-size:12px}
#panel.mini .froute{padding:5px 8px}#panel.mini .froute b{font-size:24px}#panel.mini .froute span{font-size:10px}#panel.mini .froute i{width:30px;height:30px;padding:6px}
#panel.mini .fprog{padding:10px 12px 5px}#panel.mini .fprog .ends{margin-top:9px;font-size:11px}#panel.mini .actions button{padding:3px 0}#panel.mini .actions svg{width:18px;height:18px}
#panel.flight.mini{top:auto!important;height:auto;bottom:82px;max-height:40%}
.gal{display:flex;gap:6px;overflow-x:auto;scroll-snap-type:x mandatory;background:#000}.gal figure{margin:0;flex:0 0 100%;scroll-snap-align:start;position:relative}.gal figure+figure{flex-basis:100%}
.gal img{width:100%;aspect-ratio:16/9;object-fit:cover;display:block}.gal figcaption{font-size:11px;color:#9fb0cc;padding:4px 12px}
#dock .fab{height:55px;gap:2px}#dock .fab svg{width:34px;height:34px;box-sizing:border-box;padding:6px;border-radius:50%;background:#000;color:#fff;box-shadow:0 0 0 1.5px #55605a}
#dock #bFilter svg{padding:0}#dock .fab.on svg{box-shadow:0 0 0 2px #37e28a}
.stats{display:grid;grid-template-columns:repeat(4,1fr);gap:5px;margin-bottom:6px}.stats div{background:#000;border-radius:10px;text-align:center;padding:6px 2px}.stats b{display:block;font-size:20px;color:#6dffb0}.stats small{font-size:10px}
.goal{background:#ffffff0d;border-radius:10px;padding:7px 10px;margin-bottom:6px}.goal small{display:block;font-size:11px;color:#9fb0cc}.goal.done{background:#37e28a26}.goal.locked b{opacity:.65}.meter{height:4px;border-radius:2px;background:#ffffff1f;margin-top:5px}.meter i{display:block;height:100%;border-radius:2px;background:#37e28a}
.apbtns{display:flex;gap:8px}.apbtns button{flex:1}#chartBar{left:10px;right:10px;bottom:90px;max-width:480px;margin:0 auto;padding:8px 10px;font-size:12px;z-index:1005}#chartBar>div+div{display:flex;gap:6px;margin-top:6px}#chartBar button{flex:1;font-size:12px;padding:7px 4px}
.chl{background:#000c;color:#fff;border:0;box-shadow:none;font-weight:700;font-size:11px;padding:1px 6px}.chl::before{display:none}
.grd{display:flex;flex-direction:column;align-items:center;gap:1px;pointer-events:none}.grd span{background:#06140dd9;color:#fff;font:700 10px system-ui;border-radius:999px;padding:2px 6px;white-space:nowrap}.grd i{display:inline-block;font-style:normal;color:#6dffb0;font-size:12px}.grd span.ts{background:#7b1fa2}
.tcm{display:flex;flex-direction:column;align-items:center}.tcm i{font-size:28px;font-style:normal;animation:spin 3s linear infinite reverse}.tcm b{font-size:11px;color:#fff;background:#000b;border-radius:6px;padding:1px 5px;white-space:nowrap}@keyframes spin{to{transform:rotate(360deg)}}
.wide.link{display:block;text-align:center;text-decoration:none;box-sizing:border-box;color:inherit;border:1px solid var(--edge);border-radius:10px;padding:9px;margin:6px 0;font-size:13px}
.ensob{display:flex;height:110px;gap:2px;margin:8px 0;background:linear-gradient(#0000 49.5%,#fff6 49.5% 50.5%,#0000 50.5%)}.ensob u{flex:1;position:relative;text-decoration:none}.ensob i{position:absolute;left:0;right:0}
.windrow{display:flex;gap:10px;align-items:center;margin:8px 0;font-size:13px}.chip{display:inline-block;border:1px solid var(--edge);border-radius:999px;padding:3px 8px;margin:3px 3px 0 0;font-size:11px;cursor:pointer}
.chips{display:flex;flex-wrap:wrap;gap:5px;margin-bottom:8px}.chips button{font-size:11px;padding:5px 9px}.chips button.on{background:#37e28a;color:#04100a;font-weight:700}
#top{top:0!important;left:0!important;right:0!important;border-radius:0!important;border:0!important;background:rgba(28,30,32,.84)!important;padding:10px 12px!important;gap:10px!important}
#logo{display:none!important}#tAr,#tUser{background:none;border:0;padding:0 2px;color:#fff}#top #tAr{font-size:27px!important;font-weight:300;letter-spacing:1px;background:none;border:0}#tUser{display:flex;flex-direction:column;align-items:center;color:#ffc933}#tUser svg{width:28px;height:28px}#tUser small{font-size:10px;font-weight:700}
#top #q{background:#f1f1f1!important;color:#16181a!important;border:0!important;border-radius:9px!important;text-align:center;padding:12px!important;font-size:15px}#q::placeholder{color:#777}
#dock{background:rgba(30,32,34,.88)!important;border:0!important;border-radius:26px!important}
#dock .fab{height:58px!important;color:#fff}#dock .fab svg{width:30px!important;height:30px!important;background:none!important;box-shadow:none!important;padding:1px!important;border-radius:0!important}#dock #bFilter svg{padding:0!important}#dock .fab span{font-size:11px}
.fab.float{position:fixed;z-index:997;width:52px;height:52px;border-radius:50%;background:rgba(30,32,34,.86);box-shadow:0 4px 14px #0007}.fab.float span{display:none}.fab.float svg{width:28px;height:28px}
#bMore.float{right:12px;bottom:calc(92px + env(safe-area-inset-bottom))}#play,#player{bottom:158px!important}#bMe.float{left:12px;bottom:calc(118px + env(safe-area-inset-bottom))}
#ctl{position:fixed;right:0;top:84px;z-index:996;display:flex;flex-direction:column;background:rgba(30,32,34,.8);border-radius:14px 0 0 14px;overflow:hidden}#ctl button{width:46px;height:44px;background:none;border:0;border-bottom:1px solid #ffffff14;border-radius:0;color:#fff;font-size:16px;padding:0}
@media(max-height:560px){#ctl [data-ctl*=","]{display:none}}
.wx{position:relative;padding-right:52px}.wx::after{content:"OFF";position:absolute;right:10px;top:50%;transform:translateY(-50%);font-size:10px;font-weight:700;border-radius:999px;padding:3px 7px;background:#0008;color:#aab}.wx.on::after{content:"ON";background:#04100a;color:#6dffb0}
.chl{position:absolute;transform:translate(-50%,-50%);white-space:nowrap}.chl.twy{background:#ffd23f;color:#000;border-radius:3px;padding:0 4px}.chl.rwy{background:#c62828}.chl.term{background:#1565c0}.chl.gate{background:#37e28a;color:#000;margin-top:-11px;font-size:9px;padding:0 3px}
.row.fresh{background:rgba(55,226,138,.16)}.obs{margin:8px 0;font-size:12px;line-height:1.5}.obs b{font-size:15px;color:#6dffb0}
#player{left:10px;right:10px;bottom:90px;max-width:520px;margin:0 auto;padding:8px 10px;font-size:12px;z-index:1005}#player>div+div{display:flex;gap:6px;align-items:center;margin-top:6px}#rSeek{flex:1;min-width:0}
.rplane{width:36px;height:36px}.rplane svg{width:100%;height:100%}
#arShot{position:absolute;bottom:calc(34px + env(safe-area-inset-bottom));left:50%;transform:translateX(-50%);width:76px;height:76px;border-radius:50%;background:rgba(0,0,0,.35);border:4px solid #fff;padding:5px;z-index:3}#arShot i{display:block;width:100%;height:100%;border-radius:50%;background:#fff}#arShot:active i{background:#6dffb0}#arShot span{position:absolute;left:0;right:0;top:100%;margin-top:6px;font-size:12px;font-weight:700;color:#fff;text-shadow:0 1px 4px #000}
#arFolder{position:absolute;right:12px;top:12px;z-index:3;font-size:12px}#arInfo{bottom:150px!important}#arFlash{position:absolute;inset:0;background:#fff;opacity:0;pointer-events:none;z-index:2;transition:opacity .15s}#arFlash.go{opacity:.85}
.pgrid{display:grid;grid-template-columns:1fr 1fr;gap:6px}.pgrid figure{margin:0;cursor:pointer;background:#000;border-radius:10px;overflow:hidden}.pgrid img{width:100%;aspect-ratio:3/4;object-fit:cover;display:block}.pgrid figcaption{font-size:10px;padding:4px 6px}
#viewer{position:fixed;inset:0;z-index:2200;background:#000;display:flex;flex-direction:column;padding:10px}#viewer img{flex:1;min-height:0;object-fit:contain;width:100%}#viewer p{font-size:12px;text-align:center;color:#fff}#viewer div{display:flex;gap:6px}#viewer button{flex:1;font-size:12px}
#dock{justify-content:space-between!important;overflow:hidden}#dock .fab{flex:1 1 0;width:auto;min-width:0}
#more{max-height:calc(100% - 175px)}.mgrid{display:grid;grid-template-columns:repeat(4,64px);gap:4px;margin-bottom:8px}.mgrid .fab{width:64px;height:62px;margin:0}.mgrid .fab svg{width:36px;height:36px;box-sizing:border-box;padding:6px;border-radius:50%;background:#000;color:#fff;box-shadow:0 0 0 1.5px #55605a}
#filters{width:min(360px,calc(100% - 20px));box-sizing:border-box}#catAll{font-size:10px;padding:2px 8px;margin-left:6px}.cat{display:flex!important;align-items:center;gap:8px;background:#ffffff0d;border-radius:12px;padding:7px 9px;margin:0 0 6px!important;color:#fff!important}.cat>span{width:30px;height:30px;border-radius:50%;background:#000;display:flex;align-items:center;justify-content:center;flex:0 0 auto}.cat div{flex:1;min-width:0}.cat b{display:block;font-size:13px}.cat small{display:block;font-size:10px;color:#9fb0cc}.cat em{font-style:normal;font-weight:700;color:#6dffb0;font-size:13px}.cat button{font-size:10px;padding:3px 8px}.cat input{width:20px!important;height:20px;margin:0;accent-color:#37e28a}.cat:has(input:not(:checked)){opacity:.5}
#chartView{position:fixed;inset:0;z-index:2150;background:#d9dde1;display:flex;flex-direction:column}#cvTop{display:flex;gap:6px;padding:8px;background:#04100a}#cvTop button{flex:1;font-size:13px;padding:8px 2px}#cvBody{flex:1;min-height:0;touch-action:none;overflow:hidden}#cvBody svg{width:100%;height:100%;display:block}#cvMine{display:flex;gap:6px;margin-top:7px}#cvMine button{flex:1;font-size:12px;padding:7px 4px}#cvMine button.hide{display:none}#cvFoot{padding:8px 10px calc(8px + env(safe-area-inset-bottom));background:#04100a;color:#fff;font-size:12px}
.hide{display:none!important}
</style></head><body>
<div id="map"></div><canvas id="sky"></canvas>
<div id="top" class="box">
 <span id="logo"><img src="/icon-192.png?v=3" alt=""><b>Flighttracking<i>ERT</i></b></span>
 <button id="tAr" aria-label="AR camera">AR</button>
 <input id="q" placeholder="Search FlighttrackingERT" autocomplete="off">
 <button id="tUser" aria-label="My collection"><svg viewBox="0 0 48 48" aria-hidden="true"><g fill="none" stroke="currentColor" stroke-width="3.6" stroke-linecap="round"><circle cx="24" cy="16" r="9"/><path d="M8 42c2-10 8-14 16-14s14 4 16 14"/></g></svg><small>ME</small></button>
 <button id="bInstall" class="on hide">Install</button>
</div>
<nav id="dock"><button id="bLayers" class="fab" aria-label="Settings"><svg viewBox="0 0 48 48" aria-hidden="true"><g fill="none" stroke="currentColor" stroke-width="3.2" stroke-linejoin="round"><path d="M21 5h6l1 6 4 2 5-4 4 4-4 5 2 4 6 1v6l-6 1-2 4 4 5-4 4-5-4-4 2-1 6h-6l-1-6-4-2-5 4-4-4 4-5-2-4-6-1v-6l6-1 2-4-4-5 4-4 5 4 4-2z"/><circle cx="24" cy="26" r="6"/></g></svg><span>Settings</span></button><button id="bWeather" class="fab" aria-label="Weather"><svg viewBox="0 0 48 48" aria-hidden="true"><circle cx="31" cy="16" r="8" fill="#ffd23f"/><path d="M13 39a9 9 0 0 1 1-18 12 12 0 0 1 22 4 7 7 0 0 1-1 14z" fill="#8fd6ff" stroke="#fff" stroke-width="2"/><path d="M17 42l-2 4M26 42l-2 4M35 42l-2 4" stroke="#4db8ff" stroke-width="3" stroke-linecap="round"/></svg><span>Weather</span></button><button id="bFilter" class="fab" aria-label="Filters"><svg viewBox="0 0 48 48" aria-hidden="true"><defs><linearGradient id="gC" x1="0" y1="0" x2="1" y2="1"><stop offset="0" stop-color="#fff3b0"/><stop offset=".5" stop-color="#ffc928"/><stop offset="1" stop-color="#c67c00"/></linearGradient></defs><circle cx="24" cy="24" r="21" fill="url(#gC)"/><circle cx="24" cy="24" r="16" fill="none" stroke="#8a5600" stroke-width="1.6" opacity=".65"/><path d="M14 16h20l-7.5 9v8l-5 3V25z" fill="#5b3800"/><path d="M10 18a15 15 0 0 1 9-9" fill="none" stroke="#fff" stroke-width="2.4" stroke-linecap="round" opacity=".8"/></svg><span>Filters</span></button><button id="bCharts" class="fab" aria-label="Airport charts"><svg viewBox="0 0 48 48" aria-hidden="true"><path d="M8 12l10-4 12 4 10-4v28l-10 4-12-4-10 4zM18 8v28M30 12v28" fill="none" stroke="currentColor" stroke-width="3.2" stroke-linejoin="round"/></svg><span>Charts</span></button><button id="bMore" class="fab" aria-label="More"><svg viewBox="0 0 48 48" aria-hidden="true"><g fill="currentColor"><rect x="9" y="9" width="12" height="12" rx="3"/><rect x="27" y="9" width="12" height="12" rx="3" fill="#6dffb0"/><rect x="9" y="27" width="12" height="12" rx="3"/><rect x="27" y="27" width="12" height="12" rx="3"/></g></svg><span>More</span></button></nav>
<div id="layers" class="box sheet hide">
 <div class="tabs"><button data-tab="map" class="on">Map</button><button data-tab="data">Visibility</button></div>
 <div data-pane="map">
  <h4>Map type</h4><div id="types"><button data-map="hybrid"><i class="t-hybrid"></i>Hybrid</button><button data-map="satellite"><i class="t-satellite"></i>Satellite</button><button data-map="normal"><i class="t-normal"></i>Normal</button><button data-map="terrain"><i class="t-terrain"></i>Terrain</button><button data-map="silver"><i class="t-silver"></i>Silver</button><button data-map="dark"><i class="t-dark"></i>Dark</button><button data-map="aubergine"><i class="t-aubergine"></i>Night blue</button><button data-map="plain"><i class="t-plain"></i>Plain</button><button data-map="bw"><i class="t-bw"></i>Black & white</button></div>
  <button data-map="google" class="wide">Google hybrid (needs your API key)</button>
  <h4>Show on map</h4><div class="chips"><button id="bAtc" class="on">ATC & airports</button><button id="bNav">Navaids</button><button id="bNight">Day / night</button><button id="bMil">Military only</button></div>
  <div class="cred" style="padding:0 0 8px">App version 24 · 1 Dec 2026</div><h4>Jump to</h4><select id="region"><option value="">Choose a region…</option><option value="25,10,1">Whole world</option><option value="14.5,121,7">Philippines</option><option value="8,108,5">Southeast Asia</option><option value="33,115,4">Asia</option><option value="50,10,5">Europe</option><option value="39,-96,4">United States</option><option value="15,-85,3">Americas</option><option value="25,52,5">Middle East</option><option value="-27,140,4">Australia</option><option value="3,22,3">Africa</option><option value="-18,-58,3">South America</option></select>
 </div>
 <div data-pane="data" class="hide"><h4>Position sources</h4><div id="srcs"><label class="check"><input type="checkbox" value="adsb" checked> ADS-B</label><label class="check"><input type="checkbox" value="mlat" checked> MLAT</label><label class="check"><input type="checkbox" value="adsc" checked> ADS-C (satellite link)</label><label class="check"><input type="checkbox" value="tisb" checked> TIS-B / ADS-R</label><label class="check"><input type="checkbox" value="other" checked> Other</label></div>
  <h4>Connection</h4><div id="conn" class="cred" style="padding:0">Connecting…</div></div>
</div>
<div id="weather" class="box sheet hide"><h4>Typhoon</h4><button id="bTyphoon" class="wx"><b>Bagyo / typhoon tracker</b><small>Live storms worldwide, past track and projected path</small></button><h4>Forecast on the map</h4><button id="bWind" class="wx"><b>Wind</b><small>Direction and speed (knots)</small></button><button id="bTemp" class="wx"><b>Temperature</b><small>Air temperature around the map</small></button><button id="bVis" class="wx"><b>Visibility</b><small>How far you can see (km)</small></button><button id="bCover" class="wx"><b>Cloud coverage</b><small>Percent of sky covered</small></button><button id="bStorm" class="wx"><b>Thunderstorms</b><small>Places where the forecast shows a thunderstorm</small></button><h4>Weather layers</h4><button id="bMetar" class="wx"><b>Airport weather</b><small>Temperature and flight category at airports</small></button><button id="bRain" class="wx"><b>Rain radar</b><small>Precipitation, where radar coverage exists</small></button><button id="bRadarUS" class="wx"><b>US radar</b><small>High-detail radar over the continental US</small></button><button id="bClouds" class="wx"><b>Satellite imagery</b><small>Infrared weather satellite: Asia-Pacific and Americas</small></button><button id="bSig" class="wx"><b>SIGMET & turbulence</b><small>Hazard areas and pilot turbulence reports</small></button><button id="bVolcano" class="wx"><b>Volcanic ash</b><small>Ash advisories, shown only when active</small></button><h4>Climate and lightning</h4><button id="bEnso" class="wide">🌊 El Niño / La Niña monitor</button><a class="wide link" href="https://www.blitzortung.org/en/live_lightning_maps.php" target="_blank" rel="noopener">⚡ Live lightning map (opens Blitzortung) ↗</a><h4>Airspace</h4><button id="bTfr" class="wx"><b>Airspace restrictions</b><small>Restricted areas and hazards, with the reason</small></button></div>
<div id="more" class="box sheet hide"><h4>Camera</h4><div class="mgrid"><button id="bAr" class="fab" aria-label="AR"><svg viewBox="0 0 48 48" aria-hidden="true"><defs><linearGradient id="gA" x1="0" y1="0" x2="1" y2="1"><stop offset="0" stop-color="#5ee7ff"/><stop offset=".55" stop-color="#5b7cff"/><stop offset="1" stop-color="#b45cff"/></linearGradient></defs><path d="M6 16a5 5 0 0 1 5-5h5l3-4h10l3 4h5a5 5 0 0 1 5 5v19a5 5 0 0 1-5 5H11a5 5 0 0 1-5-5z" fill="url(#gA)"/><circle cx="24" cy="26" r="11" fill="#0d1526" stroke="#fff" stroke-width="2"/><path d="M24 18.5c1 0 1.5 1.2 1.5 2.5v3l6.5 4v2l-6.5-2v3.5l2 1.5v1.5l-3.5-1-3.500 1V33l2-1.500V28L16 30v-2l6.500-4v-3c0-1.300.5-2.500 1.500-2.500z" fill="#ffcc00"/><circle cx="37" cy="17" r="2.200" fill="#fff"/></svg><span>AR</span></button><button id="bPhotos" class="fab" aria-label="Aircraft Photos"><svg viewBox="0 0 48 48" aria-hidden="true"><path d="M6 13a4 4 0 0 1 4-4h9l5 6h14a4 4 0 0 1 4 4v17a4 4 0 0 1-4 4H10a4 4 0 0 1-4-4z" fill="none" stroke="currentColor" stroke-width="3.2" stroke-linejoin="round"/><circle cx="18" cy="24" r="3" fill="#ffd23f"/><path d="M11 36l10-8 6 5 6-6 8 9" fill="none" stroke="#6dffb0" stroke-width="3"/></svg><span>Photos</span></button><button id="bCollect" class="fab" aria-label="Collection"><svg viewBox="0 0 48 48" aria-hidden="true"><path d="M15 8h18v8a9 9 0 0 1-18 0z" fill="#ffd23f"/><path d="M15 11H8c0 7 3 10 8 10M33 11h7c0 7-3 10-8 10M24 25v8M16 40h16M19 40c0-5 2-7 5-7s5 2 5 7" fill="none" stroke="currentColor" stroke-width="3.2" stroke-linecap="round" stroke-linejoin="round"/></svg><span>Collect</span></button></div><h4>Flights</h4><div class="mgrid"><button id="bMonitor" class="fab" aria-label="Live monitor"><svg viewBox="0 0 48 48" aria-hidden="true"><path d="M6 25h9l5-14 8 27 5-13h9" fill="none" stroke="#6dffb0" stroke-width="3.6" stroke-linecap="round" stroke-linejoin="round"/></svg><span>Monitor</span></button><button id="bAirlines" class="fab" aria-label="Airlines"><svg viewBox="0 0 48 48" aria-hidden="true"><path d="M24 4c2 0 3 3 3 6v8l17 10v4l-17-5v9l6 5v3l-9-2-9 2v-3l6-5v-9L4 32v-4l17-10v-8c0-3 1-6 3-6z" fill="currentColor"/></svg><span>Airlines</span></button><button id="bPlay" class="fab" aria-label="Replay"><svg viewBox="0 0 48 48" aria-hidden="true"><path d="M10 24a15 15 0 1 0 5-11M14 6v8h8M21 18l10 6-10 6z" fill="none" stroke="currentColor" stroke-width="3.2" stroke-linecap="round" stroke-linejoin="round"/></svg><span>Playback</span></button><button id="bDb" class="fab" aria-label="Aircraft database"><svg viewBox="0 0 48 48" aria-hidden="true"><ellipse cx="24" cy="11" rx="15" ry="6" fill="none" stroke="currentColor" stroke-width="3.2"/><path d="M9 11v26c0 3 7 6 15 6s15-3 15-6V11M9 24c0 3 7 6 15 6s15-3 15-6" fill="none" stroke="currentColor" stroke-width="3.2"/></svg><span>Database</span></button><button id="bAlerts" class="fab" aria-label="Alerts"><svg viewBox="0 0 48 48" aria-hidden="true"><path d="M12 33V21a12 12 0 0 1 24 0v12l4 4H8zM20 42h8" fill="none" stroke="currentColor" stroke-width="3.2" stroke-linecap="round" stroke-linejoin="round"/></svg><span>Alerts</span></button></div><h4>View</h4><div class="mgrid"><button id="b3d" class="fab" aria-label="3D"><svg viewBox="0 0 48 48" aria-hidden="true"><path d="M24 5 41 14.500v19L24 43 7 33.500v-19ZM7 14.500 24 24l17-9.500M24 24v19" fill="none" stroke="currentColor" stroke-width="3.2" stroke-linecap="round" stroke-linejoin="round"/></svg><span>3D</span></button><button id="bMe" class="fab" aria-label="Locate"><svg viewBox="0 0 48 48" aria-hidden="true"><path d="M24 4v8M24 36v8M4 24h8M36 24h8M24 12a12 12 0 1 0 0 24 12 12 0 1 0 0-24M24 22v4M22 24h4" fill="none" stroke="currentColor" stroke-width="3.2" stroke-linecap="round" stroke-linejoin="round"/></svg><span>Locate</span></button></div></div>
<div id="collection" class="box sheet hide"></div>
<div id="photos" class="box sheet hide"></div>
<div id="monitor" class="box sheet hide"></div>
<div id="charts" class="box sheet hide"><h4>Airport charts</h4><input id="cq" placeholder="ICAO, IATA or name (e.g. RPLL)" autocomplete="off"><div id="cList"></div><div class="cred" style="padding:6px 0">Drawn from OpenStreetMap. Detail differs per airport. Not official and not for navigation.</div></div>
<div id="airlines" class="box sheet hide"><h4>Airlines</h4><div class="chips"><button id="bIcons">Airline icons</button><button id="bCall">Airline callsign</button><button id="bCountry">Airline country</button></div><h4>In view <button id="alAll">Show all</button></h4><div id="alList"></div></div>
<div id="results" class="box hide"></div>
<div id="panel" class="box hide"></div>
<div id="filters" class="box sheet hide">
 <h4>Aircraft categories <button id="catAll">Show all</button></h4><div id="cats"><label class="cat"><span>✈</span><div><b>Commercial</b><small>Airline passenger flights</small></div><em data-count="passenger">0</em><button type="button" data-only="passenger">Only</button><input type="checkbox" value="passenger" checked></label><label class="cat"><span>📦</span><div><b>Cargo</b><small>Freight airlines (estimate)</small></div><em data-count="cargo">0</em><button type="button" data-only="cargo">Only</button><input type="checkbox" value="cargo" checked></label><label class="cat"><span>🎖</span><div><b>Military</b><small>Armed forces</small></div><em data-count="military">0</em><button type="button" data-only="military">Only</button><input type="checkbox" value="military" checked></label><label class="cat"><span>🛩</span><div><b>Private</b><small>Private and general aviation</small></div><em data-count="general">0</em><button type="button" data-only="general">Only</button><input type="checkbox" value="general" checked></label><label class="cat"><span>💼</span><div><b>Business jets</b><small>Corporate jets</small></div><em data-count="business">0</em><button type="button" data-only="business">Only</button><input type="checkbox" value="business" checked></label><label class="cat"><span>❓</span><div><b>Restricted / Unknown</b><small>Identity hidden or not known</small></div><em data-count="unknown">0</em><button type="button" data-only="unknown">Only</button><input type="checkbox" value="unknown" checked></label><label class="cat"><span>🚁</span><div><b>Helicopters</b><small></small></div><em data-count="helicopter">0</em><button type="button" data-only="helicopter">Only</button><input type="checkbox" value="helicopter" checked></label><label class="cat"><span>🪂</span><div><b>Gliders</b><small></small></div><em data-count="glider">0</em><button type="button" data-only="glider">Only</button><input type="checkbox" value="glider" checked></label><label class="cat"><span>🎈</span><div><b>Balloons & airships</b><small></small></div><em data-count="balloon">0</em><button type="button" data-only="balloon">Only</button><input type="checkbox" value="balloon" checked></label><label class="cat"><span>🛸</span><div><b>Drones</b><small></small></div><em data-count="drone">0</em><button type="button" data-only="drone">Only</button><input type="checkbox" value="drone" checked></label><label class="cat"><span>🚚</span><div><b>Ground vehicles</b><small></small></div><em data-count="ground">0</em><button type="button" data-only="ground">Only</button><input type="checkbox" value="ground" checked></label></div>
 <h4>Search filters</h4>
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
<div id="v3d" class="hide"></div><button id="b3dx" class="hide">✕ Close 3D</button><div id="player" class="box hide"><div id="rInfo"></div><div><button id="rPlay">⏸</button><input id="rSeek" type="range" step="1"><button id="rSpeed">60×</button><button id="rClose">✕</button></div></div><div id="chartView" class="hide"><div id="cvTop"><button id="cvClose">✕</button><button id="cvOut">－</button><button id="cvIn">＋</button><button id="cvSave">⬇ Save</button><button id="cvMap">🗺 On map</button></div><div id="cvBody"></div><div id="cvFoot"><span id="cvStat"></span> <button id="cvRetry" class="hide">↻ Retry</button> <span id="cvOfficial"></span><div id="cvMine"><button id="cvAdd">＋ Add my chart</button><button id="cvSwap" class="hide"></button><button id="cvDrop" class="hide">🗑 Remove mine</button><input id="cvFile" type="file" accept="image/*" hidden></div></div></div><div id="viewer" class="hide"><img id="vImg" alt="Aircraft photo"><p id="vText"></p><div><button id="vSave">⬇ Download</button><button id="vShare">Share</button><button id="vDelete">🗑 Delete</button><button id="vClose">✕ Close</button></div></div><div id="chartBar" class="box hide"><div id="chartStat"></div><div><button id="cRetry" class="hide">↻ Retry</button><button id="cInfo">ℹ Runways & taxiways</button><button id="bChartX">✕ Close chart</button></div></div>
<div id="ar" class="hide"><video id="arVideo" autoplay playsinline muted></video><canvas id="arCanvas"></canvas><button id="arClose">✕ Close AR</button><div id="arInfo"></div><div id="arFlash"></div><button id="arShot" aria-label="Take a shot"><i></i><span>Shots</span></button><button id="arFolder">📁 Aircraft Photos</button></div>
<button id="bInfo" aria-label="Map data credits">ⓘ</button>
<div id="ctl"><button data-ctl="in" aria-label="Zoom in">＋</button><button data-ctl="out" aria-label="Zoom out">－</button><button data-ctl="0,-1" aria-label="Move up">▲</button><button data-ctl="0,1" aria-label="Move down">▼</button><button data-ctl="-1,0" aria-label="Move left">◀</button><button data-ctl="1,0" aria-label="Move right">▶</button></div>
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
const map=L.map("map",{zoomControl:false,worldCopyJump:true,minZoom:1,maxZoom:18}).setView([14.5,121],6);
L.control.zoom({position:"topright"}).addTo(map);
const ESRI="https://server.arcgisonline.com/ArcGIS/rest/services/";
const esri=L.tileLayer(ESRI+"World_Imagery/MapServer/tile/{z}/{y}/{x}",{maxZoom:19,maxNativeZoom:L.Browser.retina?17:18,detectRetina:true,attribution:"Imagery © Esri, Maxar, Earthstar Geographics"});
const dark=L.tileLayer(ESRI+"Canvas/World_Dark_Gray_Base/MapServer/tile/{z}/{y}/{x}",{maxZoom:18,maxNativeZoom:16,attribution:"© Esri"});
const ref=(name,o)=>L.tileLayer(ESRI+name+"/MapServer/tile/{z}/{y}/{x}",{maxZoom:18,zIndex:6,...o});
const hybridRef=[ref("Reference/World_Transportation"),ref("Reference/World_Boundaries_and_Places")],darkRef=ref("Canvas/World_Dark_Gray_Reference",{maxNativeZoom:16});
let mapLayers=[];
function showMap(layers){for(const l of mapLayers)map.removeLayer(l);mapLayers=layers;for(const l of layers)l.addTo(map);layers[0].bringToBack()}
map.attributionControl.addAttribution('Flights: <a href="https://adsb.fi" target="_blank">adsb.fi</a>, <a href="https://adsb.lol" target="_blank">adsb.lol</a> (ODbL), <a href="https://opensky-network.org" target="_blank">OpenSky</a> · adsbdb · OurAirports · NOAA AWC');
async function googleLayer(){
  let key=store.get("gkey");
  if(!key){key=(prompt("Paste your Google Maps Platform API key (Map Tiles API must be enabled):")||"").trim();if(!key)return null}
  const r=await fetch("https://tile.googleapis.com/v1/createSession?key="+encodeURIComponent(key),{method:"POST",headers:{"Content-Type":"application/json"},body:JSON.stringify({mapType:"satellite",layerTypes:["layerRoadmap"],language:"en-US",region:"PH"})});
  const j=await r.json();
  if(!j.session){store.set("gkey","");throw new Error(j.error?.message||"The key was rejected")}
  store.set("gkey",key);
  return L.tileLayer(`https://tile.googleapis.com/v1/2dtiles/{z}/{x}/{y}?session=${j.session}&key=${encodeURIComponent(key)}`,{maxZoom:18,attribution:"Imagery © Google"});
}
const tiles=(name,o)=>L.tileLayer(ESRI+name+"/MapServer/tile/{z}/{y}/{x}",{maxZoom:18,attribution:"© Esri",...o});
const grayBase=c=>tiles("Canvas/World_Dark_Gray_Base",{maxNativeZoom:16,className:c});
const MAPS={hybrid:[esri,...hybridRef],satellite:[esri],dark:[dark,darkRef],normal:[tiles("World_Street_Map")],terrain:[tiles("World_Topo_Map")],
 silver:[tiles("Canvas/World_Light_Gray_Base",{maxNativeZoom:16}),ref("Canvas/World_Light_Gray_Reference",{maxNativeZoom:16})],
 aubergine:[grayBase("aub"),ref("Canvas/World_Dark_Gray_Reference",{maxNativeZoom:16})],plain:[grayBase("plain")],bw:[tiles("World_Street_Map",{className:"bw"})]};
async function setMap(type){
  let layers=MAPS[type]||MAPS.hybrid;
  if(type==="google"){try{const g=await googleLayer();if(!g)return;layers=[g]}catch(e){return alert("Google: "+e.message)}}
  showMap(layers);for(const b of document.querySelectorAll("[data-map]"))b.classList.toggle("on",b.dataset.map===type);
  if(type!=="google")store.set("maptype",type);
}
for(const b of document.querySelectorAll("[data-map]"))b.onclick=()=>setMap(b.dataset.map);
setTimeout(()=>setMap(MAPS[store.get("maptype")]?store.get("maptype"):"hybrid"),0);
$("region").onchange=e=>{if(e.target.value){const[a,b,z]=e.target.value.split(",").map(Number);map.setView([a,b],z)}e.target.value=""};

/* ---------- aircraft icons (original drawings, pointing up, 64x64) ---------- */
const mirrored=h=>"M"+[...h,...h.slice(1,-1).reverse().map(([x,y])=>[64-x,y])].map(p=>p.join(" ")).join("L")+"Z";
const circle=(x,y,r)=>`M${x-r} ${y}a${r} ${r} 0 1 0 ${2*r} 0a${r} ${r} 0 1 0 ${-2*r} 0Z`;
const SHAPES={
 jet:mirrored([[32,2],[34.6,5],[35.4,10],[35.4,23],[40,26],[40,23],[44,23],[44,28.6],[61,39],[61,43],[44,38.5],[35.4,37],[35,49],[44,55.5],[44,58.5],[33.8,56],[32,61]]),
 wide:mirrored([[32,1],[35.6,4],[36.8,9],[36.8,22],[41,24.5],[41,20],[47,20],[47,28],[63,40],[63,45],[45,38],[36.8,37],[36,49],[47,56],[47,60],[34.5,57],[32,63]]),
 heavy:mirrored([[32,1],[35.5,4],[36.5,10],[36.5,22],[41,24.5],[41,20.5],[45,20.5],[45,27],[50,30],[50,26],[54,26],[54,32.5],[63,38.5],[63,43],[49,38.5],[36.5,35.5],[36,49],[46,56],[46,59.5],[34,57],[32,62]]),
 regional:mirrored([[32,3],[34,6],[34.5,11],[34.5,27],[56,36],[56,39.5],[34.5,36.5],[34.5,40],[38.5,40.5],[38.5,50],[34.5,49.5],[33.5,53],[43,57],[43,60],[33,59],[32,61]]),
 biz:mirrored([[32,3],[34,7],[35,13],[35,29],[59,40],[59,43.5],[35,39],[35,41.5],[40,42],[40,51],[35,50],[33.5,53],[43,58.5],[43,61],[32.8,59.5],[32,62]]),
 turbo:mirrored([[32,4],[34.5,7],[35,12],[35,23],[41,23],[41,16],[45,16],[45,23.5],[62,25],[62,31],[45,32],[43,35],[41,32],[35,33],[33.8,50],[44,53],[44,57.5],[33,57],[32,60]]),
 prop:mirrored([[32,9],[35,12],[35.5,15],[43,14.5],[43,16.5],[35.5,17],[35.5,23],[61,24],[61,31],[35,33],[33.5,49],[43,52],[43,57],[33,56.5],[32,59]]),
 glider:mirrored([[32,8],[33.8,12],[34,25],[63,28],[63,31],[34,31.5],[33,50],[41,52],[41,55],[32,55.5]]),
 fighter:mirrored([[32,1],[34,10],[35.5,22],[54,45],[54,49],[38,47],[38,53],[45,58],[45,61],[35,59],[32,56]]),
 heli:"M9 11L12 8L32 28L52 8L55 11L35 31L38 34C39 38 37 42 34 43L33 55H39V58H25V55H31L30 43C27 42 25 38 26 34L29 31ZM26 36L9 53L12 56L29 39ZM38 36L35 39L52 56L55 53Z",
 balloon:circle(32,25,20)+"M27 44L37 44L34 51L34 57L30 57L30 51Z",
 drone:mirrored([[32,24],[37,27],[46,18],[50,22],[41,31],[41,33],[50,42],[46,46],[37,37],[32,40]])+circle(15,15,9)+circle(49,15,9)+circle(15,49,9)+circle(49,49,9),
 ground:"M23 10H41V24H23ZM21 27H43V55H21Z",
};
const PATHS={};for(const k in SHAPES)PATHS[k]=new Path2D(SHAPES[k]);
function kind(a){
  const t=a.type||"";
  if(a.cat==="C1"||a.cat==="C2"||t==="GND")return["ground",.7];
  if(a.cat==="B6")return["drone",.75];
  if(a.cat==="B2"||t==="BALL"||t==="SHIP")return["balloon",.8];
  if(a.cat==="B1"||t==="GLID")return["glider",.85];
  if(a.cat==="A7"||/^(R22|R44|R66|H1[2-9]|H47|H53|H60|H64|EC|AS3|AS5|AS6|A109|A119|A139|A169|A189|B06|B407|B412|B429|B505|S76|S92|UH|MI8)/.test(t))return["heli",.95];
  if(a.cat==="A6"||/^(F1[4-8]|F22|F35|EUFI|RFAL|SU[2-5]|MG[2-3]|HAWK|T38|F5|JAS|M2K|FA50)/.test(t))return["fighter",.85];
  if(/^(A38|A34|B74|AN12|C5M|IL76|IL96|C17|E3|K35)/.test(t))return["heavy",/^(A38|B74)/.test(t)?1.4:1.2];
  if(a.cat==="A5"||/^(B77|B78|A35|A33|B76|MD11|A30|A31)/.test(t))return["wide",1.28];
  if(/^(AT[4-7]|DH8|C130|C30J|SF34|E120|E110|D228|D328|MA60|AN2[46]|C295|CN35|BE20|B350)/.test(t))return["turbo",.95];
  if(/^(C1[0-9]{2}|C20|C21|P28|P32|P46|PA|SR2|DA[24]|BE[2-5]|PC12|C208|TBM)/.test(t)||a.cat==="A1"||a.cat==="B4")return["prop",a.cat==="A1"||/^(C1[0-9]{2}|P28|SR2)/.test(t)?.75:.9];
  if(/^(CRJ|E13|E14|E35L|MD[89]|DC9|B71|F70|F100)/.test(t))return["regional",.92];
  if(/^(GLF|GL[5-7]|CL[36]|LJ|FA[0-9]|F[29]TH|E55P|C25|C5[0-9]{2}|C6[0-9]{2}|C7[0-9]{2}|H25|PC24)/.test(t))return["biz",.82];
  return["jet",a.cat==="A2"?.85:1];
}

/* ---------- data ---------- */
const planes=new Map();
const hiddenCat=new Set(),hiddenSrc=new Set();
const LOGOS=new Map();
let airports=[],selected=null,selAirport=null,trail=[],route=null,follow=false,playback=null,showAtc=true,errors={};
function merge(list){
  for(const a of list){
    const old=planes.get(a.hex);
    if(!old){planes.set(a.hex,a);continue}
    if(a.t>=old.t+8){a.tr=[...(old.tr||[]),[old.lat,old.lon]].slice(-25)}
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
  if(hiddenSrc.has(a.pos||"adsb")||hiddenCat.size&&hiddenCat.has(category(a)))return false;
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
  const z=map.getZoom(),inside=p=>p.x>-30&&p.y>-30&&p.x<w+30&&p.y<h+30;
  drawLines();
  const at=playback?playback.t:now(),list=playback?playback.ac:planes.values();
  const scale=z<3?.26:z<4?.31:z<5?.38:z<7?.5:z<9?.64:.74;let shown=0,sel=null;
  const vis=[];
  for(const a of list){
    if(!passes(a))continue;
    const[la,lo]=pos(a,at),p=project(la,lo);if(!inside(p))continue;
    shown++;vis.push({a,p,ll:[la,lo]});if(a.hex===selected)sel={a,p}
  }
  inView=vis;drawRoutes(vis);
  for(const{a,p}of vis)if(a.hex!==selected)drawPlane(a,p,scale,false,z);
  if(sel)drawPlane(sel.a,sel.p,scale*1.2,true,z);
  drawAirlines(vis);
  const e=Object.values(errors).filter(Boolean);
  if($("conn"))$("conn").textContent=`${playback?"Replay":"Live"} · ${shown.toLocaleString()} aircraft in view${e.length?" · "+e[0].slice(0,160):""}`;
}
function drawPlane(a,p,scale,isSel,z){
  const[k,m]=kind(a),s=Math.max(scale*m,isSel?.42:0);
  ctx.save();ctx.translate(p.x,p.y);ctx.rotate(k==="balloon"||k==="drone"?0:(a.trk||0)*Math.PI/180);ctx.scale(s,s);ctx.translate(-32,-32);
  const color=isSel?"#ff2d2d":a.ground?"#c4c9d1":["7500","7600","7700"].includes(a.sq)?"#ff7a00":"#ffd324";
  ctx.drawImage(sprite(k,color),-4,-4,72,72);ctx.restore();
  if(F.tags&&(z>=8||isSel)&&a.cs&&!AL.call){ctx.font="bold 11px system-ui";ctx.lineWidth=3;ctx.strokeStyle="#000c";ctx.fillStyle="#fff";ctx.strokeText(a.cs,p.x+16,p.y+4);ctx.fillText(a.cs,p.x+16,p.y+4)}
  hits.push({x:p.x,y:p.y,r:Math.max(10,32*s*.8),a});
}
function line(pts,color,dash,width){
  if(pts.length<2)return;ctx.beginPath();ctx.setLineDash(dash||[]);let prev=null;
  for(const[la,lo]of pts){const p=project(la,lo);
    if(prev===null||Math.abs(p.x-prev)>256*2**map.getZoom()/2)ctx.moveTo(p.x,p.y);else ctx.lineTo(p.x,p.y);prev=p.x}
  ctx.strokeStyle=color;ctx.lineWidth=width||2.5;ctx.stroke();ctx.setLineDash([]);
}
function drawLines(){
  const a=selected&&(playback?playback.ac.find(x=>x.hex===selected):planes.get(selected));if(!a)return;
  const at=playback?playback.t:now(),here=pos(a,at),pts=trail.filter(q=>q[0]<=at);
  for(let i=1;i<pts.length;i++)line([[pts[i-1][1],pts[i-1][2]],[pts[i][1],pts[i][2]]],altColor(pts[i][3]));
  if(pts.length){const q=pts[pts.length-1];line([[q[1],q[2]],here],altColor(a.alt))}
  if(route&&route.origin&&route.destination){
    const o=route.origin,d=route.destination,from=[o.latitude,o.longitude],to=[d.latitude,d.longitude];
    for(const[seg,dash]of[[greatCircle(from,here),null],[greatCircle(here,to),[10,7]]]){line(seg,"#ffffffcc",dash,7);line(seg,"#1e7bff",dash,4)}
    for(const[ap,p]of[[o,from],[d,to]]){const q=project(...p),t=ap.iata_code||ap.icao_code||"";ctx.beginPath();ctx.arc(q.x,q.y,7,0,7);ctx.fillStyle="#1e7bff";ctx.fill();ctx.lineWidth=2.5;ctx.strokeStyle="#fff";ctx.stroke();
      ctx.font="bold 13px system-ui";ctx.textAlign="center";ctx.lineWidth=4;ctx.strokeStyle="#000d";ctx.fillStyle="#fff";ctx.strokeText(t,q.x,q.y-12);ctx.fillText(t,q.x,q.y-12);ctx.textAlign="start"}
  }else if(pts.length){line([...pts.map(q=>[q[1],q[2]]),here],"#1e7bff",null,4)}
}
function greatCircle(a,b,n=64){
  const R=Math.PI/180,v=([la,lo])=>[Math.cos(la*R)*Math.cos(lo*R),Math.cos(la*R)*Math.sin(lo*R),Math.sin(la*R)];
  const p=v(a),q=v(b),d=Math.acos(Math.min(1,Math.max(-1,p[0]*q[0]+p[1]*q[1]+p[2]*q[2])));
  if(d<1e-4)return[a,b];const out=[];
  for(let i=0;i<=n;i++){const f=i/n,A=Math.sin((1-f)*d)/Math.sin(d),B=Math.sin(f*d)/Math.sin(d),x=A*p[0]+B*q[0],y=A*p[1]+B*q[1],z=A*p[2]+B*q[2];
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
  if(best?.a)return selectPlane(best.a);const ap=showAtc&&airportAt(p);if(ap)selectAirport(ap);else closePanel();
});
function closePanel(){$("panel").classList.remove("flight","mini");rwLayer.clearLayers();selected=null;selAirport=null;route=null;trail=[];follow=false;$("panel").classList.add("hide");history.replaceState(null,""," ");draw()}

/* ---------- aircraft panel ---------- */
let detail={},photo=null;
async function selectPlane(a){
  $("panel").classList.remove("hide");$("panel").classList.add("flight","mini");$("panel").scrollTop=0;selected=a.hex;selAirport=null;trail=[];route=null;detail={};photo=null;history.replaceState(null,"","#"+a.hex);
  renderPlane();draw();const h=a.hex;
  if(a.lat!==undefined&&innerWidth<=700){const y=map.latLngToContainerPoint(pos(a,now())).y,top=$("panel").getBoundingClientRect().top;if(top>0&&y>top-40)map.panBy([0,Math.round(y-top*.6)])}
  loadPhoto(h,a.reg);
  api("/api/trail?hex="+encodeURIComponent(h)).then(j=>{if(selected===h){trail=j.path;draw()}}).catch(()=>{});
  await refreshDetail();
  if(selected===h&&!route&&!playback)toast("Origin and destination are unknown for this flight.");
}
async function refreshDetail(){
  const h=selected;if(!h||playback)return;
  const a=planes.get(h)||{};
  try{const j=await api(`/api/details?hex=${encodeURIComponent(h)}&cs=${encodeURIComponent(a.cs||"")}`);
    if(selected!==h)return;detail=j;
    if(j.live){merge([j.live]);const q=j.live;trail.push([q.t,q.lat,q.lon,q.alt])}
    route=j.route||routes.get(a.cs)||null;
    if(!photo&&j.aircraft?.registration)loadPhoto(h,j.aircraft.registration);
  }catch(e){detail={errors:[e.message]}}
  if(selected===h){renderPlane();collect(h)}draw();
}
async function loadPhoto(h,reg){
  const urls=["https://api.planespotters.net/pub/photos/hex/"+h.toUpperCase()];
  if(reg)urls.push("https://api.planespotters.net/pub/photos/reg/"+encodeURIComponent(reg));
  for(const u of urls){try{const j=await(await fetch(u)).json();const p=j.photos?.[0];
    if(p){if(selected===h){photo={src:p.thumbnail_large.src,link:p.link,by:p.photographer};renderPlane()}return}}catch(e){}}
}
const PLANE_SVG='<svg viewBox="0 0 64 64"><path transform="rotate(90 32 32)" d="'+SHAPES.jet+'" fill="currentColor"/></svg>';
const ico=d=>`<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.8" stroke-linecap="round" stroke-linejoin="round"><path d="${d}"/></svg>`;
const ICONS={view3d:"M12 3l8 4.5v9L12 21l-8-4.5v-9zM4 7.5l8 4.5 8-4.5M12 12v9",fit:"M6 8a2.5 2.5 0 1 0 0-5 2.5 2.5 0 0 0 0 5zM18 21a2.5 2.5 0 1 0 0-5 2.5 2.5 0 0 0 0 5zM6 8c0 6 12 2 12 8",
 less:"M6 6l6 6 6-6M6 13l6 6 6-6",more:"M6 11l6-6 6 6M6 18l6-6 6 6",follow:"M12 2v4M12 18v4M2 12h4M18 12h4M12 16a4 4 0 1 0 0-8 4 4 0 0 0 0 8z",share:"M6 14.5a2.5 2.5 0 1 0 0-5 2.5 2.5 0 0 0 0 5zM18 8a2.5 2.5 0 1 0 0-5 2.5 2.5 0 0 0 0 5zM18 21a2.5 2.5 0 1 0 0-5 2.5 2.5 0 0 0 0 5zM8.2 10.8l7.6-4M8.2 13.2l7.6 4"};
function renderPlane(){
  const a=(playback?playback.ac.find(x=>x.hex===selected):planes.get(selected))||{hex:selected};
  const ac=detail.aircraft||{},rt=route,reg=a.reg||ac.registration,type=a.type||ac.icao_type,code=airlineCode(a);
  const model=a.desc||[ac.manufacturer,ac.type].filter(Boolean).join(" ");
  const year=parseInt(a.year,10),years=year>1900?new Date().getFullYear()-year:null;
  const flight=rt?.callsign_iata||null,airline=rt?.airline?.name||airlines.get(code)?.name||a.op||ac.registered_owner;
  let img=photo;if(!img&&/^https:/.test(ac.url_photo_thumbnail||""))img={src:ac.url_photo_thumbnail,link:ac.url_photo,by:"airport-data.com"};
  const g=(k,v,wide)=>`<div${wide?' class="w"':""}><small>${k}</small><b>${v}</b></div>`;
  const clock=t=>new Date(t).toLocaleTimeString([],{hour:"2-digit",minute:"2-digit"}),hm=m=>`${Math.floor(m/60)}h ${String(m%60).padStart(2,"0")}m`;
  let r='<div class="fsec none">No route information for this flight.</div>';
  if(rt?.origin&&rt?.destination){
    const o=rt.origin,d=rt.destination,live=a.lat!==undefined,here=live?pos(a,now()):null,fromO=live?km([o.latitude,o.longitude],here):0,toD=live?km(here,[d.latitude,d.longitude]):0;
    const pct=fromO+toD?Math.round(fromO/(fromO+toD)*100):0,eta=a.gs>80&&!a.ground?Math.round(toD/(a.gs*1.852)*60):null;
    const dep=trail.length&&km([o.latitude,o.longitude],[trail[0][1],trail[0][2]])<60?trail[0][0]*1000:null;
    const end=x=>`<div data-ap="${esc(x.icao_code)}"><b>${val(x.iata_code||x.icao_code)}</b><span>${val(x.municipality)}</span><small>${val(x.country_name)}</small></div>`;
    r=`<div class="froute">${end(o)}<i>${PLANE_SVG}</i>${end(d)}</div>
    <div class="ftimes"><div><small>Departed*</small><b>${dep?clock(dep):"—"}</b></div><div><small>Est. arrival</small><b class="${eta!==null?"live":""}">${eta!==null?clock(Date.now()+eta*6e4):"—"}</b></div></div>
    <div class="fprog"><div class="track"><i style="width:${pct}%"></i><span style="left:${pct}%">${PLANE_SVG}</span></div>
    <div class="ends"><span>${Math.round(fromO/1.852).toLocaleString()} NM${dep?`, ${hm(Math.max(0,Math.round((Date.now()-dep)/6e4)))} ago`:" flown"}</span><span>${Math.round(toD/1.852).toLocaleString()} NM${eta!==null?`, in ${hm(eta)}`:" to go"}</span></div>
    <p>Times are in your time zone. *First seen near the origin. Route from a community database; it can be wrong.</p></div>`;
  }
  $("panel").classList.add("flight");
  $("panel").innerHTML=`<div class="fhead"><button data-act="close" aria-label="Close">←</button>
  <div><b>${val(a.cs||a.hex?.toUpperCase())}</b>${flight?`<em>${esc(flight)}</em>`:""}${type?`<em class="t">${esc(type)}</em>`:""}<span>${val(airline)}</span></div>
  ${code?`<img class="alogo" src="${logoUrl(code,0)}" data-n="0" alt="${esc(code)}" onerror="logoFail(this)">`:""}</div>
  ${img?`<a class="fphoto" href="${esc(img.link)}" target="_blank" rel="noopener"><img src="${esc(img.src)}" alt="Aircraft photo"><span>© ${val(img.by)}</span></a>`:'<div class="fsec none">No photo found for this aircraft.</div>'}
  ${r}
  <div class="full">
  <h3>Aircraft</h3><div class="fgrid">${g(`Aircraft type${type?` (${esc(type)})`:""}`,val(model),1)}${g("Registration",val(reg))}${g("Country of registration",val(ac.registered_owner_country_name||a.country))}
  ${g("Age",years!==null?`${years} year${years===1?"":"s"}`:"Not available")}${g("Year built",years!==null?year:"Not available")}${g("Owner / operator",val(ac.registered_owner||a.op),1)}</div>
  <div class="fbtns"><button data-act="hist">📅 Recent flights of ${val(reg||a.hex?.toUpperCase())}</button></div>
  <h3>Altitude and speed</h3><div class="fgrid">${g("Barometric altitude",a.ground?"On ground":val(a.alt?.toLocaleString?.()," ft"))}${g("Vertical speed",val(a.vr!=null?Math.round(a.vr):null," fpm"))}
  ${g("Ground speed",a.gs!=null?`${Math.round(a.gs)} kt (${Math.round(a.gs*1.852)} km/h)`:"—")}${g("Heading",a.trk!=null?Math.round(a.trk)+"°":"—")}${g("Selected altitude",val(a.nav_altitude_mcp," ft"))}${g("IAS / TAS",`${val(a.ias)} / ${val(a.tas," kt")}`)}${g("Mach",val(a.mach))}${g("Wind",a.ws!=null?`${val(a.wd,"°")} / ${val(a.ws," kt")}`:"—")}${g("Outside temp",val(a.oat," °C"))}${g("Squawk",val(a.sq))}</div>
  <h3>Signal</h3><div class="fgrid">${g("Callsign",val(a.cs))}${g("Airline callsign",val(rt?.airline?.callsign))}${g("Airline country",rt?.airline?`${flag(rt.airline.country_iso)} ${val(rt.airline.country)}`:"—")}${g("ICAO 24-bit hex",val(a.hex?.toUpperCase()))}
  ${g("Latitude",val(a.lat?.toFixed(4)))}${g("Longitude",val(a.lon?.toFixed(4)))}${g("Last signal",a.t?Math.max(0,Math.round((playback?playback.t:now())-a.t))+" s ago":"—")}${g("Source",a.src==="opensky"?"OpenSky":a.src?"ADS-B":"Recorded")}${g("Military",isMil(a)?"Yes":"—")}</div>
  <div class="fbtns"><button data-act="file">🗂 Aircraft file</button><button data-act="brief">📝 Briefing</button><button data-act="acars">💬 ACARS</button><button data-act="lock">🔔 Lock screen</button><button data-act="csv">⬇ Trail (CSV)</button></div>
  ${detail.errors?.length?`<div class="cred">⚠ ${esc(detail.errors[0])}</div>`:""}</div>
  <div class="actions">${[["view3d","3D view"],["fit","Route"],["less",$("panel").classList.contains("mini")?"More info":"Less info"],["follow","Follow"],["share","Share"]].map(([k,l])=>`<button data-act="${k}" class="${k==="follow"&&follow?"on":""}">${ico(ICONS[k==="less"&&l==="More info"?"more":k])}<span>${l}</span></button>`).join("")}</div>`;
}
const mini=v=>$("panel").classList.toggle("mini",v);
$("panel").onclick=e=>{
  const t=e.target.closest("[data-act],[data-ap],[data-hex]");if(!t)return;
  if(t.dataset.ap){const ap=airports.find(x=>x.id===t.dataset.ap);if(ap){map.setView([ap.lat,ap.lon],10);selectAirport(ap)}return}
  if(t.dataset.hex){const a=planes.get(t.dataset.hex);if(a)selectPlane(a);return}
  const act=t.dataset.act;
  if(act==="less"){mini(!$("panel").classList.contains("mini"));$("panel").scrollTop=0;renderPlane()}
  if(["view3d","hist","acars","brief","file"].includes(act)){mini(true);setTimeout(renderPlane,0)}
  if(act==="view3d"){const a=planes.get(selected);if(a){map.setView([a.lat,a.lon],9);$("b3d").click()}}
  if(act==="fit"){const a=planes.get(selected),o=route?.origin,d=route?.destination;if(a&&o&&d){mini(true);renderPlane();map.fitBounds([[o.latitude,o.longitude],[a.lat,a.lon],[d.latitude,d.longitude]],{paddingTopLeft:[40,80],paddingBottomRight:[40,innerWidth<=700?Math.round(innerHeight*.5):40]})}else toast("No route for this flight.")}
  if(act==="file")aircraftFile(selected);
  if(act==="brief")flightBrief();
  if(act==="acars")showAcars(selected);
  if(act==="hist")historyForm(selected);
  if(act==="lock")trackOnLock(selected);
  if(act==="close")closePanel();
  if(act==="follow"){follow=!follow;if(follow)mini(true);renderPlane()}
  if(act==="share"){if(navigator.share)navigator.share({title:"FlighttrackingERT",url:location.href}).catch(()=>{});else{navigator.clipboard?.writeText(location.href);toast("Link copied")}}
  if(act==="csv"){const b=new Blob(["unix_time,lat,lon,alt_ft\n"+trail.map(r=>r.join(",")).join("\n")],{type:"text/csv"}),l=document.createElement("a");l.href=URL.createObjectURL(b);l.download=selected+"_trail.csv";l.click()}
};

/* ---------- airport panel + METAR ---------- */
function decodeMetar(m){
  const g=(k,v)=>`<div><small>${k}</small>${v}</div>`,cat=m.fltCat||m.fltcat;
  const color={VFR:"#2e7d32",MVFR:"#1565c0",IFR:"#c62828",LIFR:"#8e24aa"}[cat]||"#455";
  const wind=m.wspd==null?"—":m.wspd===0?"Calm":`${m.wdir==="VRB"?"Variable":val(m.wdir,"°")} at ${esc(m.wspd)} kt${m.wgst?`, gusting ${esc(m.wgst)} kt`:""}`;
  const sky=(m.clouds||[]).map(c=>esc(c.cover)+(c.base!=null?" "+Number(c.base).toLocaleString()+" ft":"")).join(", ")||val(m.cover);
  const obs=m.obsTime?new Date(m.obsTime*1000):null,age=obs?Math.max(0,Math.round((Date.now()-obs)/6e4)):null;
  const timeLine=obs?`<div class="obs"><b>${/^SPECI/.test(m.rawOb||"")||m.metarType==="SPECI"?"SPECI (special report)":"METAR"} · observed ${obs.toISOString().slice(11,16)}Z</b> · ${obs.toISOString().slice(0,10)}<br>${obs.toLocaleString()} your time · ${age} min ago</div>`:"";
  return `${cat?`<span class="tag" style="background:${color}">${esc(cat)}</span>`:""}${timeLine}<pre>${val(m.rawOb)}</pre><div class="grid">
  ${g("Wind",wind)}${g("Visibility",val(m.visib," SM"))}${g("Temperature",val(m.temp,"°C"))}${g("Dew point",val(m.dewp,"°C"))}
  ${g("QNH",m.altim!=null?`${Math.round(m.altim)} hPa (${(m.altim*.02953).toFixed(2)} inHg)`:"—")}${g("Clouds",sky)}${g("Weather",val(m.wxString))}</div>`;
}
/* newest dated photos of the airport from Wikimedia Commons (free licences, credit shown) */
const apPics=new Map();
const plain=h=>new DOMParser().parseFromString(String(h||""),"text/html").body.textContent.trim();
async function findAirportPhotos(ap){
  const q=`https://commons.wikimedia.org/w/api.php?action=query&format=json&origin=*&generator=search&gsrnamespace=6&gsrlimit=30&gsrsort=create_timestamp_desc&prop=imageinfo&iiprop=url|extmetadata|timestamp|mime&iiurlwidth=640&gsrsearch=`;
  const r=await fetch(q+encodeURIComponent(`"${ap.name}" filetype:bitmap`));if(!r.ok)throw new Error("HTTP "+r.status);
  return Object.values((await r.json()).query?.pages||{}).map(p=>{const i=p.imageinfo?.[0],m=i?.extmetadata||{};
      return i&&i.mime==="image/jpeg"&&!/map|logo|diagram|chart|plan\b/i.test(p.title)?{src:i.thumburl,link:i.descriptionurl,by:plain(m.Artist?.value).slice(0,60)||"Unknown",lic:plain(m.LicenseShortName?.value),date:(/\d{4}-\d\d-\d\d/.exec(plain(m.DateTimeOriginal?.value))||[])[0]||"",up:i.timestamp||""}:null})
    .filter(x=>x&&/^https:/.test(x.src)).sort((a,b)=>(b.date||"").localeCompare(a.date||"")||b.up.localeCompare(a.up)).slice(0,6);
}
async function airportPhotos(ap){
  let list=apPics.get(ap.id),err="";
  if(!list)try{list=await findAirportPhotos(ap);apPics.set(ap.id,list)}catch(e){err=e.message}
  const el=$("apPhoto");if(selAirport!==ap.id||!el)return;
  if(!list?.length){el.textContent=err?"Could not load photos ("+err+").":"No free photo found for this airport.";return}
  el.className="";el.innerHTML=`<div class="gal">${list.map((p,i)=>`<figure><a href="${esc(p.link)}" target="_blank" rel="noopener"><img src="${esc(p.src)}" alt="Airport photo" loading="lazy"></a><figcaption>${i+1}/${list.length} · ${p.date?"Taken "+esc(p.date):"Date unknown"} · © ${esc(p.by)} ${esc(p.lic)} · Wikimedia Commons</figcaption></figure>`).join("")}</div>`;
}
let wxTimer=null;
async function selectAirport(ap){
  $("panel").classList.remove("flight","mini");selected=null;route=null;trail=[];follow=false;selAirport=ap.id;
  const p=$("panel");p.classList.remove("hide");
  p.scrollTop=0;p.innerHTML=`<button class="x" data-act="close">✕</button><div class="head"><b>${val(ap.iata||ap.id)} / ${esc(ap.id)}</b><br>${esc(ap.name)}<br><small>${val(ap.city)}, ${val(ap.cc)} · elev ${val(ap.elev," ft")}</small></div>
  <div id="apPhoto" class="sec">Looking for photos…</div>
  <div class="sec apbtns"><button id="bBrief">📝 Briefing</button><button id="bChart">🗺 Airport chart</button></div>
  ${atcHtml(ap)}
  <div class="sec"><h4>Airport status</h4><div id="apStat">Loading…</div></div>
  <div class="sec"><h4>METAR (live weather)</h4><div id="wx">Loading…</div></div>
  <div id="extra"></div><div class="sec"><h4>Traffic within 80 km</h4><div id="near"></div></div>`;
  renderNear(ap);draw();airportExtras(ap);airportPhotos(ap);$("bBrief").onclick=()=>airportBrief(ap);$("bChart").onclick=()=>showChart(ap);
  const loadWx=async()=>{if(selAirport!==ap.id)return clearInterval(wxTimer);
    let h;try{const j=await api("/api/weather?id="+encodeURIComponent(ap.id));
      h=j.metar[0]?decodeMetar(j.metar[0]):esc(j.metarError||"No METAR for this airport.");
      airportStatus(ap,j.metar[0]||null);
      if(j.taf[0])h+=`<h4 style="margin-top:12px">TAF (forecast)</h4><pre>${esc(j.taf[0].rawTAF)}</pre>`;
    }catch(e){h=esc(e.message);airportStatus(ap,null)}
    if(selAirport===ap.id&&$("wx"))$("wx").innerHTML=h};
  clearInterval(wxTimer);wxTimer=setInterval(loadWx,180000);await loadWx();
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
toggle("bAtc",on=>{showAtc=on;if(on)atcLayer.addTo(map);else map.removeLayer(atcLayer)});
const SHEETS={bFilter:"filters",bLayers:"layers",bAirlines:"airlines",bWeather:"weather",bCollect:"collection",bCharts:"charts",bMonitor:"monitor",bPhotos:"photos",bMore:"more"};
function openSheet(id){for(const[b,s]of Object.entries(SHEETS)){const show=b===id&&$(s).classList.contains("hide");$(s).classList.toggle("hide",!show);$(b).classList.toggle("on",show)}if(id)$("side").classList.add("hide")}
$("bAirlines").onclick=()=>{openSheet("bAirlines");renderAirlines();lookups()};$("bWeather").onclick=()=>openSheet("bWeather");$("bFilter").onclick=()=>openSheet("bFilter");$("bLayers").onclick=()=>openSheet("bLayers");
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
let meDot=null;
$("bMe").onclick=()=>navigator.geolocation?.getCurrentPosition(p=>{const ll=[p.coords.latitude,p.coords.longitude];if(meDot)map.removeLayer(meDot);meDot=L.circleMarker(ll,{radius:8,color:"#fff",weight:3,fillColor:"#2f86ff",fillOpacity:1,interactive:false}).addTo(map);map.setView(ll,9)},()=>alert("Could not get your location."));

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
  ${smartHtml()}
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
      const sky=/TS/.test(m.wxString||"")?"⛈":/RA|DZ|SH/.test(m.wxString||"")?"🌧":/FG|BR|HZ/.test(m.wxString||"")?"🌫":/OVC|BKN/.test(m.cover||m.rawOb||"")?"☁":/SCT|FEW/.test(m.cover||m.rawOb||"")?"⛅":"☀";
      L.marker([m.lat,m.lon],{icon:L.divIcon({className:"",iconSize:[58,24],html:`<span class="wxm" style="border-color:${c}">${sky} ${m.temp!=null?Math.round(m.temp)+"°":""}</span>`})}).bindPopup(`<b>${esc(m.icaoId)}</b> ${esc(m.fltCat||"")}<br>${esc(m.rawOb)}`).addTo(wxLayer)}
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
    viewer.entities.add({id:a.hex,position:p,billboard:{image:icon3d(kind(a)[0],a.hex===selected?"#ff2d2d":"#f2d45c"),scale:.4,rotation:-(a.trk||0)*Math.PI/180,alignedAxis:C.Cartesian3.normalize(C.Cartesian3.cross(C.Cartesian3.cross(p,C.Cartesian3.UNIT_Z,new C.Cartesian3()),p,new C.Cartesian3()),new C.Cartesian3())},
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

/* ---- realistic aircraft and tower sprites ---- */
const SPRITES={};
function sprite(k,color){
  const key=k+color;if(SPRITES[key])return SPRITES[key];
  const c=document.createElement("canvas");c.width=c.height=144;const x=c.getContext("2d");x.translate(8,8);x.scale(2,2);
  x.lineJoin="round";x.shadowColor="rgba(0,0,0,.45)";x.shadowBlur=5;x.shadowOffsetY=2;x.fillStyle=color;x.fill(PATHS[k]);x.shadowColor="transparent";
  x.lineWidth=2;x.strokeStyle="#2b2400";x.stroke(PATHS[k]);
  return SPRITES[key]=c;
}
let towerImg={};
function tower(atc){
  if(towerImg[atc])return towerImg[atc];
  const c=document.createElement("canvas");c.width=c.height=64;const x=c.getContext("2d");
  x.beginPath();x.arc(32,32,atc?27:18,0,7);x.fillStyle="rgba(3,12,8,.88)";x.fill();x.lineWidth=5;x.strokeStyle=atc?"#37e28a":"#9aa6b2";x.stroke();
  x.fillStyle=atc?"#6dffb0":"#c3ccd6";x.beginPath();x.arc(32,32,atc?6:5,0,7);x.fill();
  if(atc){x.lineWidth=4;x.lineCap="round";for(const r of[14]){x.beginPath();x.arc(32,32,r,-.7,.7);x.stroke();x.beginPath();x.arc(32,32,r,Math.PI-.7,Math.PI+.7);x.stroke()}}
  return towerImg[atc]=c;
}
/* airports are painted into map tiles once, so panning stays smooth with thousands of them */
const merc=(la,lo)=>{const r=Math.sin(Math.max(-85,Math.min(85,la))*Math.PI/180);return[(lo+180)/360*256,(.5-Math.log((1+r)/(1-r))/(4*Math.PI))*256]};
const apShown=(ap,z)=>ap.atc||ap.size>=3||z>=8&&ap.size>=2||z>=10;
const apSize=z=>z<4?7:z<6?10:z<8?14:19;
function paintAirports(canvas,coords){
  const z=coords.z,k=2**z,n=k,dpr=Math.min(2,window.devicePixelRatio||1),x0=((coords.x%n)+n)%n*256,y0=coords.y*256,s=apSize(z);
  canvas.width=canvas.height=256*dpr;const g=canvas.getContext("2d");g.scale(dpr,dpr);g.font="bold 11px system-ui";g.textAlign="center";g.lineWidth=3;g.strokeStyle="#000c";g.fillStyle="#9fe8ff";
  for(let i=airports.length-1;i>=0;i--){const ap=airports[i];if(!apShown(ap,z))continue;
    const m=ap.m||(ap.m=merc(ap.lat,ap.lon)),x=m[0]*k-x0,y=m[1]*k-y0;if(x<-40||y<-40||x>296||y>296)continue;
    g.drawImage(tower(ap.atc),x-s/2,y-s/2,s,s);if(z>=7){const t=ap.iata||ap.id;g.strokeText(t,x,y+s/2+11);g.fillText(t,x,y+s/2+11)}}
}
map.createPane("atc").style.zIndex=350;map.getPane("atc")&&(map.getPane("atc").style.pointerEvents="none");
const AirportTiles=L.GridLayer.extend({createTile(coords){const c=document.createElement("canvas");paintAirports(c,coords);return c}});
const atcLayer=new AirportTiles({pane:"atc",updateWhenZooming:false,keepBuffer:3});
function airportAt(p){
  const z=Math.round(map.getZoom()),s=apSize(z),b=map.getBounds().pad(.1);let best=null,bd=Math.max(14,s*.5);
  for(const ap of airports){if(!apShown(ap,z)||ap.lat<b.getSouth()||ap.lat>b.getNorth())continue;const q=project(ap.lat,ap.lon),d=Math.hypot(q.x-p.x,q.y-p.y);if(d<bd){bd=d;best=ap}}
  return best;
}

/* ---- ATC positions + LiveATC ---- */
const liveSaved=id=>{const u=store.get("live_"+id)||"";return liveOk(u)?u:""};
function liveOk(u){try{const x=new URL(u);return x.protocol==="https:"&&/^(www\.)?liveatc\.net$/.test(x.hostname)&&/\.php$/.test(x.pathname)}catch(e){return false}}
/* LiveATC always runs in its own window, so the sound keeps going while the map is used */
function openLive(url){
  const installed=matchMedia("(display-mode: standalone)").matches;
  if(/Android/i.test(navigator.userAgent)){
    if(installed){const a=document.createElement("a");a.href=`intent://${url.slice(8)}#Intent;scheme=https;package=com.android.chrome;S.browser_fallback_url=${encodeURIComponent(url)};end`;a.click()}
    else window.open(url,"_blank","noopener");
    return;
  }
  const w=Math.max(420,Math.round(screen.availWidth/2)),win=window.open(url,"liveatc",`popup=yes,width=${w},height=${screen.availHeight},left=${(screen.availLeft||0)+screen.availWidth-w},top=0`);
  if(win)win.opener=null;else toast("Chrome blocked the window. Allow pop-ups for this site.");
}
document.addEventListener("click",e=>{
  const live=e.target.closest?.("[data-live]");if(live){e.preventDefault();return openLive(live.getAttribute("href"))}
  const keep=e.target.closest?.("[data-keep]");if(!keep)return;const id=keep.dataset.keep,input=keep.parentElement.querySelector("input"),url=input.value.trim();
  if(url&&!liveOk(url))return toast("Paste a player page link that starts with https://www.liveatc.net/");
  store.set("live_"+id,url);const mine=keep.closest(".sec").querySelector("[data-mine]");mine.classList.toggle("hide",!url);if(url)mine.setAttribute("href",url);toast(url?"Channel saved. Tap Play my channel.":"Saved channel removed.");
});
const ATC_POS=[["Tower",/TWR|TOWER/],["Ground",/GND|GROUND|GRND/],["Approach",/APP|ARR|RADAR|TRACON/],["Departure",/DEP/],["Clearance",/CLD|CLNC|CLEARANCE|DEL/],["ATIS",/ATIS/]];
function atcHtml(ap){
  const url="https://www.liveatc.net/search/?icao="+encodeURIComponent(ap.id),groups=new Map(ATC_POS.map(p=>[p[0],[]]));
  for(const[type,desc,mhz]of ap.freq){const t=(type+" "+desc).toUpperCase(),hit=ATC_POS.find(p=>p[1].test(type.toUpperCase()))||ATC_POS.find(p=>p[1].test(t)),name=hit?hit[0]:"Other";
    if(!groups.has(name))groups.set(name,[]);groups.get(name).push([desc||type,mhz])}
  const cards=[...groups].filter(g=>g[1].length).map(([name,list])=>`<a class="atc" data-live href="${url}" target="_blank" rel="noopener"><span>🎧</span><div><b>${esc(name)}</b>${list.map(([d,m])=>`<small>${esc(m)} MHz · ${esc(d)}</small>`).join("")}</div><em>Listen</em></a>`).join("");
  const mine=liveSaved(ap.id);
  return `<div class="sec"><h4>ATC · LiveATC audio</h4><a class="atc main${mine?"":" hide"}" data-mine data-live href="${esc(mine||url)}" target="_blank" rel="noopener" style="margin-bottom:7px">▶ Play my ${esc(ap.id)} channel</a>${cards||'<p>No listed frequency for this airport.</p>'}<a class="atc main" data-live href="${url}" target="_blank" rel="noopener">🎧 Find ${esc(ap.id)} channels on LiveATC</a>
  <details class="how"><summary>Listen in split screen</summary><p><b>Android:</b> tap Listen and start the channel on LiveATC. Open Recent apps, tap the Chrome icon, choose Split screen, then pick FlighttrackingERT. Steps differ a little between phones. It works best when this app is installed on your home screen.</p><p><b>Computer:</b> Listen opens LiveATC in a window on the right side.</p></details>
  <details class="how"><summary>Save my channel for one-tap play</summary><p>On LiveATC, copy the link of the channel's player page and paste it here.</p><div><input type="url" placeholder="https://www.liveatc.net/…" value="${esc(mine)}"><button type="button" data-keep="${esc(ap.id)}">Save</button></div></details>
  <div class="cred" style="padding:6px 0 0">Audio plays on LiveATC.net, not inside this app (their terms do not allow that). Not every airport has a feed.</div></div>`;
}

/* ---- route lines for all aircraft ---- */
const routes=new Map(),airlines=new Map();let inView=[],showLines=true;
const airlineCode=a=>a.reg&&a.cs===a.reg.replace(/-/g,"")?undefined:(/^([A-Z]{3})\d/.exec(a.cs||"")||[])[1];
function routeFor(a){
  const r=routes.get(a.cs);if(!r?.origin||!r.destination)return null;
  const o=[r.origin.latitude,r.origin.longitude],d=[r.destination.latitude,r.destination.longitude],here=[a.lat,a.lon];
  /* skip routes that do not fit the aircraft position */
  return km(o,here)+km(here,d)>km(o,d)*1.3+250?null:{o,d};
}
function drawRoutes(list){
  if(!showLines||!$("chartBar").classList.contains("hide"))return;let full=0;const max=selected?0:350;
  ctx.lineCap="round";
  for(const{a,p,ll}of list){
    if(a.hex===selected||a.ground)continue;
    const r=full<max&&routeFor(a);
    if(r){full++;ctx.globalAlpha=map.getZoom()<5?.3:.6;ctx.lineWidth=1;line(greatCircle(r.o,ll,24),"#38e1ff",null,1.2);line(greatCircle(ll,r.d,24),"#ffe066",[5,6],1.2);ctx.globalAlpha=1;continue}
    if(a.tr?.length>1){ctx.globalAlpha=.7;line([...a.tr,ll],"#38e1ff",null,1.4);ctx.globalAlpha=1}
    if(a.trk!=null){const t=a.trk*Math.PI/180,len=map.getZoom()<5?16:46;ctx.beginPath();ctx.setLineDash([4,5]);ctx.moveTo(p.x,p.y);ctx.lineTo(p.x+Math.sin(t)*len,p.y-Math.cos(t)*len);ctx.strokeStyle="rgba(255,224,102,.75)";ctx.lineWidth=1.2;ctx.stroke();ctx.setLineDash([])}
  }
}

/* ---- airlines: icons, callsign, country ---- */
const AL={icons:store.get("alIcons")!=="0",call:store.get("alCall")==="1",country:store.get("alCountry")==="1"};
const flag=iso=>/^[A-Za-z]{2}$/.test(iso||"")?String.fromCodePoint(...[...iso.toUpperCase()].map(c=>127397+c.charCodeAt(0))):"";
const hue=s=>[...s].reduce((n,c)=>(n*31+c.charCodeAt(0))%360,7);
function drawAirlines(list){
  if(!AL.icons&&!AL.call&&!AL.country)return;const used=new Set();let n=0;
  for(const{a,p}of list){
    const code=airlineCode(a);if(!code)continue;
    const k=Math.floor(p.x/66)+","+Math.floor(p.y/46);if(used.has(k))continue;used.add(k);
    const i=airlines.get(code),y=p.y-30;
    const img=AL.icons&&logo(code);if(AL.icons)hits.push({x:p.x,y,r:18,a});
    if(img){const w=Math.min(54,img.naturalWidth*22/img.naturalHeight),h=img.naturalHeight*w/img.naturalWidth;ctx.save();ctx.shadowColor="#fff";ctx.shadowBlur=4;ctx.drawImage(img,p.x-w/2,y-h/2,w,h);ctx.drawImage(img,p.x-w/2,y-h/2,w,h);ctx.restore()}
    else if(AL.icons){const t=code;ctx.beginPath();ctx.arc(p.x,y,10,0,7);ctx.fillStyle=`hsl(${hue(code)},70%,38%)`;ctx.fill();ctx.lineWidth=1.5;ctx.strokeStyle="#fff";ctx.stroke();ctx.fillStyle="#fff";ctx.font=`bold ${t.length>2?8:10}px system-ui`;ctx.textAlign="center";ctx.fillText(t,p.x,y+3.5)}
    const text=[];if(AL.call)text.push(i?.callsign?`${i.callsign} (${a.cs})`:a.cs);if(AL.country&&(i?.country||a.country))text.push(`${flag(i?.country_iso)} ${i?.country||a.country}`.trim());
    ctx.font="bold 10px system-ui";ctx.textAlign="center";ctx.lineWidth=3;ctx.strokeStyle="#000d";ctx.fillStyle="#fff";
    text.forEach((t,j)=>{const ty=p.y+34+j*12;ctx.strokeText(t,p.x,ty);ctx.fillText(t,p.x,ty)});ctx.textAlign="start";
    if(++n>220)break;
  }
}
async function lookups(){
  if(document.hidden||!inView.length)return;
  const w=innerWidth/2,h=innerHeight/2,near=[...inView].sort((x,y)=>Math.hypot(x.p.x-w,x.p.y-h)-Math.hypot(y.p.x-w,y.p.y-h));
  if(showLines){const need=[...new Set(near.map(x=>x.a.cs).filter(c=>/^[A-Z]{3}\d[A-Z0-9]*$/.test(c||"")&&!routes.has(c)))].slice(0,80);
    if(need.length)try{const j=await api("/api/routes?cs="+need.join(","));for(const[k,v]of Object.entries(j.routes))routes.set(k,v)}catch(e){errors.routes=e.message}}
  if(AL.icons||AL.call||AL.country||!$("airlines").classList.contains("hide")){
    const need=[...new Set(near.map(x=>airlineCode(x.a)).filter(c=>c&&!airlines.has(c)))].slice(0,60);
    if(need.length)try{const j=await api("/api/airlines?codes="+need.join(","));for(const[k,v]of Object.entries(j.airlines))airlines.set(k,v)}catch(e){errors.routes=e.message}
    renderAirlines()}
}
function renderAirlines(){
  if($("airlines").classList.contains("hide"))return;const count={};for(const{a}of inView){const c=airlineCode(a);if(c)count[c]=(count[c]||0)+1}
  $("alList").innerHTML=Object.entries(count).sort((a,b)=>b[1]-a[1]).slice(0,60).map(([c,n])=>{const i=airlines.get(c);
    return `<div class="row al" data-al="${esc(c)}"><img class="alogo" src="${logoUrl(c,0)}" data-n="0" alt="${esc(c)}" onerror="logoFail(this)"><div><b>${esc(i?.name||c)}</b><small>${esc(c)}${i?.callsign?" · "+esc(i.callsign):""}${i?.country?" · "+flag(i.country_iso)+" "+esc(i.country):""}</small></div><em>${n}</em></div>`}).join("")||"No airline flights in view.";
}
for(const[id,k,s]of[["bIcons","icons","alIcons"],["bCall","call","alCall"],["bCountry","country","alCountry"]]){$(id).classList.toggle("on",AL[k]);toggle(id,v=>{AL[k]=v;store.set(s,v?"1":"0");draw();lookups()});$(id).classList.toggle("on",AL[k])}
$("airlines").addEventListener("click",e=>{const r=e.target.closest("[data-al]");if(e.target.closest("#alAll"))$("fCs").value="";else if(r)$("fCs").value=r.dataset.al;else return;$("fCs").oninput()});
$("bInfo").onclick=()=>document.body.classList.toggle("credits");
setInterval(lookups,3500);

/* ---- airline logos, keyed by the ICAO airline code in the callsign (community collection on GitHub) ---- */
const LOGO_SETS=["radarbox_logos","flightaware_logos"];
const logoUrl=(code,n)=>`https://raw.githubusercontent.com/Jxck-S/airline-logos/main/${LOGO_SETS[n]}/${code}.png`;
function logo(code){
  let l=LOGOS.get(code);
  if(!l){l={n:0,img:new Image()};const load=()=>l.img.src=logoUrl(code,l.n);l.img.onload=()=>draw();l.img.onerror=()=>{if(++l.n<LOGO_SETS.length)load();else l.bad=true};load();LOGOS.set(code,l)}
  return !l.bad&&l.img.complete&&l.img.naturalWidth?l.img:null;
}
function logoFail(img){
  const code=img.alt,n=Number(img.dataset.n)+1;
  if(n<LOGO_SETS.length){img.dataset.n=n;img.src=logoUrl(code,n)}else img.outerHTML=`<span class="badge" style="background:#34415c">${esc(code)}</span>`;
}

/* ---- aircraft categories and data sources ---- */
const CARGO=new Set("FDX UPS CLX GTI ABW CKS BOX GEC MPH SQC CKK CAO ATN ABX PAC DHK DHL BCS CJT NCA CSS CYZ AJT MXY WGN SOO KYE LCO TPA".split(" "));
function category(a){
  const t=a.type||"";
  if(a.cat==="C1"||a.cat==="C2"||t==="GND")return"ground";if(a.cat==="B6")return"drone";if(a.cat==="B1"||t==="GLID")return"glider";
  if(a.cat==="B2"||t==="BALL"||t==="SHIP")return"balloon";if(isMil(a))return"military";
  const c=airlineCode(a);if(a.blk||!t&&!a.reg&&!c)return"unknown";
  if(kind(a)[0]==="heli")return"helicopter";if(c&&CARGO.has(c))return"cargo";
  if(/^(GLF|GL[5-7]|LJ|FA[0-9]|F[29]TH|C25|C5[0-9]{2}|C6[0-9]{2}|C7[0-9]{2}|E35L|E55P|CL[36]|H25|PC24)/.test(t))return"business";
  return c?"passenger":"general";
}
for(const[box,set,key]of[["cats",hiddenCat,"cat"],["srcs",hiddenSrc,"src"]]){
  let saved=[];try{saved=JSON.parse(store.get("hide_"+key)||"[]")}catch(e){}
  for(const i of $(box).querySelectorAll("input")){if(saved.includes(i.value)){i.checked=false;set.add(i.value)}
    i.onchange=()=>{i.checked?set.delete(i.value):set.add(i.value);store.set("hide_"+key,JSON.stringify([...set]));draw()}}
}

/* ---- settings tabs ---- */
for(const t of document.querySelectorAll("[data-tab]"))t.onclick=()=>{for(const b of document.querySelectorAll("[data-tab]"))b.classList.toggle("on",b===t);for(const p of document.querySelectorAll("[data-pane]"))p.classList.toggle("hide",p.dataset.pane!==t.dataset.tab)};
try{localStorage.removeItem("oskyId");localStorage.removeItem("oskySecret")}catch(e){}

/* ---- weather: volcanic ash, North America radar ---- */
const ashLayer=L.layerGroup().addTo(map);
async function loadAsh(){
  ashLayer.clearLayers();if(!on("bVolcano"))return;
  try{const j=await api("/api/hazards?bbox=-90,-180,90,180");if(!on("bVolcano"))return;let n=0;ashLayer.clearLayers();
    for(const f of j.features){const p=f.properties||{},raw=p.rawSigmet||p.rawAirSigmet||"";if(!(p.hazard==="VA"||/VOLCAN|\bVA (ERUPTION|CLD)/.test(raw)))continue;n++;
      L.geoJSON(f,{bubblingMouseEvents:false,style:{color:"#ff6d1f",weight:2,fillOpacity:.2}}).bindPopup("<b>Volcanic ash</b><br>"+esc(raw)).addTo(ashLayer)}
    if(!n)toast("No volcanic ash advisories right now.")}catch(e){toast("Volcanic ash: "+e.message)}
}
toggle("bVolcano",()=>loadAsh());
const usRadar=L.tileLayer("https://mesonet.agron.iastate.edu/cache/tile.py/1.0.0/nexrad-n0q-900913/{z}/{x}/{y}.png",{opacity:.65,maxZoom:18,maxNativeZoom:10,zIndex:5,attribution:"US radar: Iowa Environmental Mesonet"});
toggle("bRadarUS",v=>{if(v){usRadar.addTo(map);map.setView([39,-96],4)}else map.removeLayer(usRadar)});

/* ---- navaids ---- */
const navLayer=L.layerGroup().addTo(map);
async function loadNav(){
  navLayer.clearLayers();if(!on("bNav"))return;if(map.getZoom()<7)return toast("Zoom in to see navaids.");
  try{const j=await api("/api/navaids?bbox="+box());if(!on("bNav"))return;navLayer.clearLayers();
    for(const[id,name,type,khz,la,lo]of j.navaids)L.circleMarker([la,lo],{radius:4,color:"#b39dff",weight:2,fillOpacity:.3,bubblingMouseEvents:false}).bindPopup(`<b>${esc(id)}</b> ${esc(type)}<br>${esc(name)}<br>${esc(khz)} kHz`).addTo(navLayer)}catch(e){toast("Navaids: "+e.message)}
}
toggle("bNav",()=>loadNav());map.on("moveend",()=>{if(on("bNav"))setTimeout(loadNav,700)});

/* ---- aircraft collection, achievements, daily challenges (kept on this device) ---- */
let col={};try{col=JSON.parse(store.get("col")||"{}")||{}}catch(e){col={}}
const today=()=>new Date().toDateString();
const colStats=l=>{const uniq=k=>new Set(l.map(e=>e[k]).filter(Boolean)).size;return{n:l.length,types:uniq("t"),airlines:uniq("al"),countries:uniq("c"),heli:l.filter(e=>e.k==="heli").length,jumbo:l.filter(e=>/^(A38|B74)/.test(e.t||"")).length,high:l.filter(e=>e.alt>=40000).length,fl350:l.filter(e=>e.alt>=35000).length,mil:l.filter(e=>e.mil).length}};
const ACHIEVEMENTS=[["🛩","First catch","Collect 1 aircraft","n",1],["🔭","Spotter","Collect 10 aircraft","n",10],["🏅","Collector","Collect 50 aircraft","n",50],["🏆","Expert","Collect 200 aircraft","n",200],["🧩","Type hunter","10 different aircraft types","types",10],["🎫","Airline fan","10 different airlines","airlines",10],["🌏","World traveller","Aircraft from 5 countries","countries",5],["🐘","Jumbo","Collect an A380 or 747","jumbo",1],["🚁","Rotor head","Collect a helicopter","heli",1],["☁","Mile high","One at 40,000 ft or higher","high",1],["🎖","On duty","Collect a military aircraft","mil",1]];
const CHALLENGES=[["Collect 5 aircraft","n",5],["Collect 3 different airlines","airlines",3],["Collect 3 different aircraft types","types",3],["Collect aircraft from 2 countries","countries",2],["Collect a helicopter","heli",1],["Collect an A380 or 747","jumbo",1],["Collect 2 aircraft at 35,000 ft or higher","fl350",2]];
const earned=()=>{const s=colStats(Object.values(col));return ACHIEVEMENTS.filter(a=>s[a[3]]>=a[4]).map(a=>a[1])};
function collect(hex){
  const a=planes.get(hex);if(playback||!a||!(a.cs||a.type||a.reg))return;
  const before=earned(),old=col[hex],e=old||{ts:Date.now()},ac=selected===hex?detail.aircraft||{}:{};
  Object.assign(e,{d:today(),cs:a.cs||e.cs,r:a.reg||ac.registration||e.r,t:a.type||ac.icao_type||e.t,al:airlineCode(a)||e.al,c:ac.registered_owner_country_name||a.country||e.c,alt:Math.max(e.alt||0,a.alt||0),k:kind(a)[0],mil:!!(isMil(a)||e.mil)});
  col[hex]=e;const keys=Object.keys(col);if(keys.length>2000)delete col[keys[0]];store.set("col",JSON.stringify(col));
  const fresh=earned().filter(x=>!before.includes(x));
  if(fresh.length)toast("Achievement unlocked: "+fresh.join(", "));else if(!old)toast("Added to your collection ✈");
  renderCollection();
}
function renderCollection(){
  if($("collection").classList.contains("hide"))return;
  const all=Object.entries(col),s=colStats(all.map(x=>x[1])),t=colStats(all.map(x=>x[1]).filter(e=>e.d===today())),day=Math.floor((Date.now()-new Date().getTimezoneOffset()*6e4)/864e5);
  const meter=(have,need)=>`<div class="meter"><i style="width:${Math.min(100,have/need*100)}%"></i></div>`;
  const daily=[0,1,2].map(i=>CHALLENGES[(day+i*2)%CHALLENGES.length]).map(([text,k,need])=>`<div class="goal${t[k]>=need?" done":""}"><b>${t[k]>=need?"✔ ":""}${text}</b><small>${Math.min(t[k],need)} / ${need}</small>${meter(t[k],need)}</div>`).join("");
  $("collection").innerHTML=`<h4>My collection</h4><div class="stats"><div><b>${s.n}</b><small>aircraft</small></div><div><b>${s.types}</b><small>types</small></div><div><b>${s.airlines}</b><small>airlines</small></div><div><b>${s.countries}</b><small>countries</small></div></div>
  <div class="cred" style="padding:0 0 8px">Tap any aircraft on the map to collect it. Saved on this device only.</div>
  <h4>Today's challenges</h4>${daily}<h4>Achievements</h4>${ACHIEVEMENTS.map(([i,name,text,k,need])=>`<div class="goal${s[k]>=need?" done":" locked"}"><b>${i} ${name}</b><small>${text} · ${Math.min(s[k],need)} / ${need}</small>${meter(s[k],need)}</div>`).join("")}
  <h4>Latest aircraft</h4>${all.sort((a,b)=>b[1].ts-a[1].ts).slice(0,30).map(([h,e])=>`<div class="row"><b>${val(e.r||e.cs||h.toUpperCase())}</b> ${val(e.t)} · ${val(e.cs)}<br><small>${new Date(e.ts).toLocaleDateString()} ${esc(e.c||"")}</small></div>`).join("")||"Nothing yet."}`;
}
$("bCollect").onclick=()=>{openSheet("bCollect");renderCollection()};

/* ---- automatic briefings, written from live data ---- */
function weatherText(m){
  if(!m)return"No current weather report is available.";
  const cover={FEW:"few clouds",SCT:"scattered clouds",BKN:"broken clouds",OVC:"overcast"},cat={VFR:"good visual conditions",MVFR:"marginal visual conditions",IFR:"instrument conditions",LIFR:"very poor conditions"};
  const wind=m.wspd==null?"":m.wspd===0?"Wind is calm. ":`Wind ${m.wdir==="VRB"?"is variable":"from "+m.wdir+"°"} at ${m.wspd} knots${m.wgst?", gusting "+m.wgst:""}. `;
  const sky=(m.clouds||[]).filter(c=>cover[c.cover]).map(c=>cover[c.cover]+(c.base!=null?" at "+Number(c.base).toLocaleString()+" feet":"")).join(", ");
  const text=wind+(m.visib!=null?`Visibility ${m.visib} miles. `:"")+(sky?sky[0].toUpperCase()+sky.slice(1)+". ":"")+(m.wxString?`Weather code ${m.wxString}. `:"")+(m.temp!=null?`Temperature ${Math.round(m.temp)}°C. `:"")+(cat[m.fltCat]?`Overall: ${cat[m.fltCat]} (${m.fltCat}).`:"");
  return text||m.rawOb||"The current report has no details.";
}
const compass=d=>["north","northeast","east","southeast","south","southwest","west","northwest"][Math.round(d/45)%8];
function showBrief(title,parts){
  side(`<h4>${esc(title)}</h4>${parts.map(([h,t])=>`<p><b>${esc(h)}</b><br>${esc(t)}</p>`).join("")}<button class="wide" data-v="speak">🔊 Read aloud</button><div class="cred" style="padding:0">Written automatically from live data (not an AI model). Not for flight planning.</div>`);
  $("side").dataset.speech=parts.map(p=>p[0]+". "+p[1]).join(" ");
}
$("side").addEventListener("click",e=>{if(e.target.closest('[data-v="speak"]')&&window.speechSynthesis){speechSynthesis.cancel();const u=new SpeechSynthesisUtterance($("side").dataset.speech);u.lang="en-US";speechSynthesis.speak(u)}if(e.target.closest('[data-v="close"]'))window.speechSynthesis?.cancel()});
async function flightBrief(){
  const a=planes.get(selected);if(!a)return toast("No live data for this flight.");
  const o=route?.origin,d=route?.destination,name=a.cs||a.reg||a.hex.toUpperCase();
  side("<h4>Briefing</h4>Preparing…");
  const who=`${name}${route?.airline?.name?", "+route.airline.name:""}${a.desc||a.type?", "+(a.desc||a.type):""}${a.reg?" ("+a.reg+")":""}${o&&d?`, is flying from ${o.municipality||o.iata_code} to ${d.municipality||d.iata_code}.`:". Its route is unknown."}`;
  const vs=a.vr>300?"climbing":a.vr<-300?"descending":"in level flight";
  const now_=a.ground?"It is on the ground.":`It is ${vs}${a.alt!=null?" at "+a.alt.toLocaleString()+" feet":""}${a.gs!=null?", "+Math.round(a.gs)+" knots":""}${a.trk!=null?", heading "+compass(a.trk):""}.`;
  const parts=[["Flight",who],["Right now",now_+(["7500","7600","7700"].includes(a.sq)?" Emergency squawk "+a.sq+" is active.":"")]];
  if(d){
    const left=km(pos(a,now()),[d.latitude,d.longitude]),eta=a.gs>80&&!a.ground?Math.round(left/(a.gs*1.852)*60):null;
    parts.push(["Remaining",`About ${Math.round(left/1.852).toLocaleString()} nautical miles to go${eta!==null?`, roughly ${Math.floor(eta/60)} hours ${eta%60} minutes in a straight line`:""}.`]);
    let m;try{m=(await api("/api/weather?id="+encodeURIComponent(d.icao_code))).metar[0]}catch(e){}
    parts.push(["Destination weather",weatherText(m)]);
  }
  showBrief("Flight briefing · "+name,parts);
}
async function airportBrief(ap){
  side("<h4>Briefing</h4>Preparing…");
  const[w,r]=await Promise.allSettled([api("/api/weather?id="+encodeURIComponent(ap.id)),api("/api/runways?id="+encodeURIComponent(ap.k||ap.id))]);
  const m=w.value?.metar[0],rw=r.value?.runways||[];
  const parts=[["Airport",`${ap.name} (${ap.iata||ap.id}), ${ap.city||""} ${ap.cc||""}.`],["Weather",weatherText(m)]];
  if(rw.length){
    let t=`${rw.length} runway${rw.length>1?"s":""}: ${rw.map(x=>x.a+"/"+x.b).join(", ")}.`;
    if(m&&typeof m.wdir==="number"&&m.wspd>=5){const ends=rw.flatMap(x=>[x.a,x.b]).map(n=>[n,parseInt(n,10)*10]).filter(x=>x[1]);const diff=h=>Math.abs((h-m.wdir+540)%360-180);ends.sort((x,y)=>diff(x[1])-diff(y[1]));if(ends[0])t+=` Based on wind alone, runway ${ends[0][0]} is likely favoured. The airport may be using another.`}
    parts.push(["Runways",t]);
  }
  let ground=0,up=0,down=0,all=0;for(const a of planes.values()){if(now()-a.t>300||km([ap.lat,ap.lon],[a.lat,a.lon])>80)continue;all++;if(a.ground)ground++;else if(a.alt<12000&&a.vr<-300)down++;else if(a.alt<12000&&a.vr>300)up++}
  parts.push(["Traffic within 80 km",`${all} aircraft visible: ${down} descending, ${up} climbing, ${ground} on the ground.`]);
  const f=ap.freq.filter(x=>/TWR|TOWER|ATIS/i.test(x[0])).slice(0,4);if(f.length)parts.push(["Key frequencies",f.map(x=>`${x[1]||x[0]} ${x[2]}`).join("; ")+" MHz."]);
  showBrief("Airport briefing · "+(ap.iata||ap.id),parts);
}

/* ---- airport charts: runways appear first (OurAirports), then taxiways, terminals and gates (OpenStreetMap) ---- */
const chartLayer=L.layerGroup().addTo(map);
let chartRelabel=null,chartSeq=0,chartAp=null,chartData={items:[],runways:[]},chartAbort=null;
function clearChartDrawing(){if(chartRelabel)map.off("zoomend",chartRelabel);chartRelabel=null;chartLayer.clearLayers()}
function closeChart(){chartSeq++;chartAbort?.abort();clearChartDrawing();$("chartBar").classList.add("hide")}
function chartStatus(text,retry){$("chartStat").textContent=text;$("cRetry").classList.toggle("hide",!retry)}
function drawChart(items){
  clearChartDrawing();const all=[];
  const style={apron:{color:"#4b566b",weight:1,fillColor:"#252c3a",fillOpacity:1},terminal:{color:"#fff",weight:1,fillColor:"#2f8cff",fillOpacity:.95},hangar:{color:"#fff",weight:1,fillColor:"#8e6cd9",fillOpacity:.9},taxiway:{color:"#ffd23f",weight:2.5,opacity:.9},runway:{color:"#eef2f7",weight:9,lineCap:"butt"}};
  L.rectangle([[-90,-540],[90,540]],{stroke:false,fillColor:"#05070b",fillOpacity:.96,interactive:false}).addTo(chartLayer);
  const labels=[],tag=(at,text,cls,min)=>labels.push({min,m:L.marker(at,{interactive:false,icon:L.divIcon({className:"",iconSize:[0,0],html:`<span class="chl ${cls}">${esc(text)}</span>`})})}),placed={};
  for(const k of["apron","taxiway","runway","hangar","terminal","gate"])for(const i of items){if(i.k!==k||!i.pts.length)continue;all.push(...i.pts);const mid=i.pts[Math.floor(i.pts.length/2)];
    if(k==="gate"){L.circleMarker(i.pts[0],{radius:3,color:"#000",weight:1,fillColor:"#37e28a",fillOpacity:1,bubblingMouseEvents:false}).bindPopup("Gate "+esc(i.ref||"")).addTo(chartLayer);if(i.ref)tag(i.pts[0],i.ref,"gate",16);continue}
    const area=k==="apron"||k==="terminal"||k==="hangar";(area?L.polygon:L.polyline)(i.pts,{...style[k],interactive:false}).addTo(chartLayer);
    const centre=[i.pts.reduce((t,p)=>t+p[0],0)/i.pts.length,i.pts.reduce((t,p)=>t+p[1],0)/i.pts.length];
    if(k==="runway"&&i.ref)tag(i.pts.length<3?centre:mid,"RWY "+i.ref,"rwy",11);
    if(k==="terminal"&&i.name)tag(centre,i.name,"term",13);
    const letter=k==="taxiway"&&twyRef(i);if(letter){const seen=placed[letter]||(placed[letter]=[]);if(!seen.some(p=>km(p,mid)<.35)){seen.push(mid);tag(mid,letter,"twy",14)}}}
  chartRelabel=()=>{for(const l of labels)if(map.getZoom()>=l.min)chartLayer.addLayer(l.m);else chartLayer.removeLayer(l.m)};
  map.on("zoomend",chartRelabel);chartRelabel();return all;
}
function osmItems(elements){
  const out=[];
  for(const e of elements){const t=e.tags||{};let k=t.aeroway;
    if(t.man_made==="tower"||k==="tower")k=t["tower:type"]==="aircraft_control"||t.service==="aircraft_control"?"control_tower":undefined;
    k=k||t.amenity||{hangar:"hangar",terminal:"terminal"}[t.building];if(!k)continue;
    const shapes=e.type==="relation"?(e.members||[]).filter(m=>m.role!=="inner"&&m.geometry).map(m=>m.geometry):[e.geometry||(e.lat!==undefined?[e]:[])];
    for(const g of shapes){const pts=g.filter(Boolean).map(p=>[p.lat,p.lon]);if(pts.length)out.push({k,ref:t.ref,name:t.name,pts})}}
  return out;
}
/* ask OpenStreetMap straight from the phone; shared cloud servers are often refused or slow */
async function osmLayout(ap,signal){
  const key="chart3_"+ap.id;try{const c=JSON.parse(store.get(key)||"null");if(c&&Date.now()-c.at<7*864e5)return c.items}catch(e){}
  const dy=.055,dx=dy/Math.max(.2,Math.cos(ap.lat*Math.PI/180)),bb=[ap.lat-dy,ap.lon-dx,ap.lat+dy,ap.lon+dx].map(v=>v.toFixed(4)).join(",");
  const ql=`[out:json][timeout:20][bbox:${bb}];(way["aeroway"~"^(runway|taxiway|taxilane|terminal|apron|hangar|parking_position|helipad|control_tower|tower|fuel|fire_station)$"];relation["aeroway"~"^(terminal|apron|hangar)$"];node["aeroway"~"^(gate|parking_position|holding_position|helipad|windsock|control_tower|tower|fuel|fire_station|terminal)$"];nwr["man_made"="tower"]["tower:type"="aircraft_control"];nwr["amenity"~"^(fire_station|fuel|police)$"];way["building"~"^(hangar|terminal)$"];);out geom 12000;`;
  let items=null;
  for(const server of["https://overpass-api.de/api/interpreter","https://overpass.kumi.systems/api/interpreter",null]){
    const one=new AbortController(),stop=()=>one.abort(),timer=setTimeout(stop,server?18000:25000);signal.addEventListener("abort",stop);
    try{
      if(server){const r=await fetch(server,{method:"POST",body:new URLSearchParams({data:ql}),signal:one.signal});if(!r.ok)throw new Error(r.status);const j=await r.json();
        items=osmItems(j.elements||[])}
      else{const r=await fetch(`/api/layout?lat=${ap.lat}&lon=${ap.lon}`,{signal:one.signal});if(!r.ok)throw new Error(r.status);items=(await r.json()).items}
    }catch(e){items=null}finally{clearTimeout(timer);signal.removeEventListener("abort",stop)}
    if(items||signal.aborted)break;
  }
  if(!items)throw new Error("busy");
  if(items.length){const text=JSON.stringify({at:Date.now(),items});if(text.length<600000)store.set(key,text)}
  return items;
}
async function osmBuildings(ap,signal){
  const key="bld_"+ap.id;try{const c=JSON.parse(store.get(key)||"null");if(c&&Date.now()-c.at<7*864e5)return c.items}catch(e){}
  const dy=.055,dx=dy/Math.max(.2,Math.cos(ap.lat*Math.PI/180)),bb=[ap.lat-dy,ap.lon-dx,ap.lat+dy,ap.lon+dx].map(v=>v.toFixed(4)).join(",");
  const ql=`[out:json][timeout:20][bbox:${bb}];(way["aeroway"="aerodrome"];relation["aeroway"="aerodrome"];)->.d;.d map_to_area->.a;(way(area.a)["building"];relation(area.a)["building"];);out geom 4000;`;
  for(const server of["https://overpass-api.de/api/interpreter","https://overpass.kumi.systems/api/interpreter"]){
    const one=new AbortController(),stop=()=>one.abort(),timer=setTimeout(stop,20000);signal.addEventListener("abort",stop);
    try{const r=await fetch(server,{method:"POST",body:new URLSearchParams({data:ql}),signal:one.signal});if(!r.ok)throw new Error(r.status);const items=[];
      for(const e of(await r.json()).elements||[]){const t=e.tags||{};if(!t.building||t.aeroway)continue;
        const shapes=e.type==="relation"?(e.members||[]).filter(m=>m.role!=="inner"&&m.geometry).map(m=>m.geometry):[e.geometry||[]];
        for(const g of shapes){const pts=g.filter(Boolean).map(p=>[p.lat,p.lon]);if(pts.length>2)items.push({k:/terminal/i.test(t.name||"")?"terminal":"building",name:t.name,pts})}}
      const text=JSON.stringify({at:Date.now(),items});if(items.length&&text.length<600000)store.set(key,text);return items;
    }catch(e){if(signal.aborted)break}finally{clearTimeout(timer);signal.removeEventListener("abort",stop)}
  }
  return[];
}
async function mapChart(ap){
  closeChart();closePanel();const seq=chartSeq;chartAp=ap;chartData={items:[],runways:[]};chartAbort=new AbortController();
  $("chartBar").classList.remove("hide");chartStatus(`${ap.iata||ap.id}: loading runways…`);
  map.setView([ap.lat,ap.lon],14);drawChart([]);let full=false;
  const quick=api("/api/runways?id="+encodeURIComponent(ap.k||ap.id)).then(j=>{if(seq!==chartSeq)return;chartData.runways=j.runways;
    if(full)return;const lines=j.runways.filter(r=>r.line).map(r=>({k:"runway",ref:r.a+"/"+r.b,pts:r.line}));
    if(lines.length){map.fitBounds(drawChart(lines),{padding:[20,80]})}chartStatus(`${ap.iata||ap.id}: ${lines.length} runway${lines.length===1?"":"s"} shown. Loading taxiways and terminals…`)}).catch(()=>{});
  try{const items=await osmLayout(ap,chartAbort.signal);if(seq!==chartSeq)return;
    if(!items.length){await quick;if(seq===chartSeq)chartStatus("No taxiway or terminal data mapped for this airport.");return}
    full=true;chartData.items=items;map.fitBounds(drawChart(items),{padding:[10,80]});chartRelabel();chartStatus(`${ap.iata||ap.id} chart ready. Zoom in for letters and gates. Not for navigation.`)}
  catch(e){await quick;if(seq===chartSeq)chartStatus("Taxiway and terminal data did not load.",true)}
}
function chartInfo(){
  const ap=chartAp;if(!ap)return;const of=k=>chartData.items.filter(i=>i.k===k),uniq=l=>[...new Set(l.filter(Boolean))].sort((a,b)=>a.localeCompare(b,undefined,{numeric:true}));
  const twy=uniq(of("taxiway").map(twyRef)),term=uniq(of("terminal").map(i=>i.name)),gates=uniq(of("gate").map(i=>i.ref));
  const rw=chartData.runways.map(r=>`<div class="row"><b>Runway ${val(r.a)}/${val(r.b)}</b><br><small>${val(r.len," ft")} long · ${val(r.wid," ft")} wide · surface ${val(r.surf)}</small></div>`).join("");
  const list=(title,l)=>`<h4>${title} (${l.length})</h4><p>${l.length?l.map(esc).join(" · "):"Not available."}</p>`;
  side(`<h4>${esc(ap.iata||ap.id)} · ${esc(ap.name)}</h4>${rw||"<p>No runway details.</p>"}${list("Taxiways",twy)}${list("Terminals",term)}${list("Gates",gates)}<div class="cred" style="padding:0">Sources: OurAirports and OpenStreetMap. May be incomplete. Not for navigation.</div>`);
}
$("bChartX").onclick=closeChart;$("cRetry").onclick=()=>mapChart(chartAp);$("cInfo").onclick=chartInfo;

/* ---- live monitor: a running summary of the aircraft on screen ---- */
function renderMonitor(){
  if($("monitor").classList.contains("hide"))return;
  const list=inView.map(x=>x.a),air=list.filter(a=>!a.ground),n=v=>v.toLocaleString();
  const row=(a,extra)=>`<div class="row" data-hex="${esc(a.hex)}"><b>${val(a.cs||a.reg||a.hex.toUpperCase())}</b> ${val(a.type)} · ${extra}</div>`;
  const emergencies=list.filter(a=>["7500","7600","7700"].includes(a.sq)),mil=list.filter(a=>isMil(a));
  const count={};for(const a of list){const c=airlineCode(a);if(c)count[c]=(count[c]||0)+1}
  const top=Object.entries(count).sort((a,b)=>b[1]-a[1]).slice(0,5),best=(key,k)=>air.filter(a=>a[key]!=null).sort((a,b)=>b[key]-a[key]).slice(0,k);
  const stat=(v,l)=>`<div><b>${n(v)}</b><small>${l}</small></div>`;
  $("monitor").innerHTML=`<h4>Live monitor · ${new Date().toLocaleTimeString()}</h4><div class="stats">${stat(list.length,"in view")}${stat(air.length,"airborne")}${stat(list.length-air.length,"ground")}${stat(mil.length,"military")}${stat(air.filter(a=>a.vr>300).length,"climbing")}${stat(air.filter(a=>a.vr<-300).length,"descending")}${stat(emergencies.length,"emergency")}${stat(Object.keys(count).length,"airlines")}</div>
  <h4>Emergency squawks</h4>${emergencies.map(a=>row(a,"squawk "+esc(a.sq))).join("")||"<p>None in view.</p>"}
  <h4>Busiest airlines</h4>${top.map(([c,k])=>`<div class="row"><b>${esc(airlines.get(c)?.name||c)}</b> · ${k} aircraft</div>`).join("")||"<p>None.</p>"}
  <h4>Highest</h4>${best("alt",3).map(a=>row(a,n(a.alt)+" ft")).join("")||"<p>—</p>"}
  <h4>Fastest</h4>${best("gs",3).map(a=>row(a,Math.round(a.gs)+" kt")).join("")||"<p>—</p>"}
  <div class="cred" style="padding:0">Counts cover the aircraft visible on your screen that match your filters.</div>`;
}
$("monitor").onclick=e=>{const t=e.target.closest("[data-hex]"),a=t&&planes.get(t.dataset.hex);if(a){openSheet();map.setView([a.lat,a.lon],Math.max(map.getZoom(),8));selectPlane(a)}};
$("bMonitor").onclick=()=>{openSheet("bMonitor");renderMonitor()};setInterval(renderMonitor,3000);

/* ---- airspace restrictions and hazards, each with a reason ---- */
const resLayer=L.layerGroup().addTo(map);let resTimer=null,resNoted=false,resSeq=0;
async function loadRestrictions(){
  const seq=++resSeq;if(!on("bTfr")){resLayer.clearLayers();return}
  try{const j=await api("/api/restrictions?bbox="+box());if(seq!==resSeq||!on("bTfr"))return;resLayer.clearLayers();
    L.geoJSON(j,{bubblingMouseEvents:false,style:f=>{const p=f.properties;return{color:p.color,weight:p.kind==="hazard"?1.5:2,dashArray:p.kind==="hazard"?"6 5":null,fillColor:p.color,fillOpacity:.15}},
      onEachFeature:(f,l)=>{const p=f.properties;l.bindPopup(`<b>${esc(p.title)}</b><br><b style="color:${esc(p.color)}">Reason: ${esc(p.reason)}</b>${p.detail?"<br>"+esc(p.detail):""}<br><small>Source: ${esc(p.source)}${p.link?` · <a href="${esc(p.link)}" target="_blank" rel="noopener">Official page ↗</a>`:""}</small>`)}}).addTo(resLayer);
    if(!resNoted){resNoted=true;toast(j.notes.join(" ")||"Tap a coloured area to see its reason.")}
  }catch(e){toast("Airspace restrictions: "+e.message)}
}
toggle("bTfr",()=>{resNoted=false;loadRestrictions()});
map.on("moveend",()=>{if(on("bTfr")){clearTimeout(resTimer);resTimer=setTimeout(loadRestrictions,1200)}});

/* ---- airport charts: search any airport ---- */
function chartList(){
  const q=$("cq").value.trim().toUpperCase(),c=map.getCenter().wrap();
  const list=q.length<2?airports.filter(a=>a.size>=2).sort((a,b)=>km([c.lat,c.lng],[a.lat,a.lon])-km([c.lat,c.lng],[b.lat,b.lon])).slice(0,8)
    :airports.filter(a=>a.id===q||a.iata===q||(a.name+" "+a.city).toUpperCase().includes(q)).sort((a,b)=>(b.id===q||b.iata===q)-(a.id===q||a.iata===q)||b.size-a.size).slice(0,20);
  $("cList").innerHTML=list.map(a=>`<div class="row" data-chart="${esc(a.id)}"><b>${esc(a.iata||a.id)} / ${esc(a.id)}</b><br><small>${esc(a.name)}</small></div>`).join("")||(airports.length?"No airport found.":"Airports are still loading…");
}
$("cq").oninput=chartList;
$("cList").onclick=e=>{const t=e.target.closest("[data-chart]"),ap=t&&airports.find(a=>a.id===t.dataset.chart);if(ap){openSheet();showChart(ap)}};
$("bCharts").onclick=()=>{openSheet("bCharts");chartList()};

/* ---- ACARS, refreshed live while open ---- */
let acarsTimer=null;
async function fetchAcars(hex){
  const own=await api("/api/acars?hex="+hex);if(own.available)return own.messages;
  const r=await fetch("https://api.airframes.io/v1/messages?limit=100&icao="+hex.toUpperCase());
  if(r.status===401||r.status===403)throw new Error("Airframes needs an API key, which this site has not set up yet.");
  if(!r.ok)throw new Error("HTTP "+r.status);const j=await r.json();return Array.isArray(j)?j:j.messages||j.data||[];
}
function showAcars(hex){
  clearInterval(acarsTimer);
  side(`<h4>ACARS · ${esc(hex.toUpperCase())}</h4><div id="aState" class="cred" style="padding:0 0 8px">Loading…</div><input id="aFind" placeholder="Search flight or text" style="width:100%"><p><input id="aDay" type="date" style="width:100%"></p><label class="check"><input id="aEmpty" type="checkbox"> Show messages without text</label><div id="aList"></div><div class="cred" style="padding:6px 0">Source: <a href="https://app.airframes.io" target="_blank" rel="noopener">Airframes.io ↗</a>. Messages appear when a volunteer receiver picks them up.</div>`);
  const box=$("aList"),known=new Set();let list=[],loaded=false,busy=false;
  const body=m=>String(m.text||m.data||"").trim(),stamp=m=>m.timestamp||m.createdAt||"",key=m=>m.id||stamp(m)+m.label+body(m);
  const ago=t=>{const s=(Date.now()-new Date(t))/1000;return!Number.isFinite(s)?"":s<60?"just now":s<3600?Math.floor(s/60)+" min ago":s<86400?Math.floor(s/3600)+" h ago":Math.floor(s/86400)+" d ago"};
  const when=t=>{const d=new Date(t);return isNaN(d)?String(t):d.toISOString().slice(11,19)+"Z · "+d.toLocaleString()};
  const show=()=>{if(!box.isConnected)return;const q=$("aFind").value.toUpperCase(),d=$("aDay").value,all=$("aEmpty").checked;
    const hit=list.filter(m=>(!q||JSON.stringify(m).toUpperCase().includes(q))&&(!d||String(stamp(m)).startsWith(d))),seen=hit.filter(m=>all||body(m)),hidden=hit.length-seen.length;
    box.innerHTML=(hidden?`<div class="cred" style="padding:6px 0">${hidden} with no text hidden (link or status signals).</div>`:"")+(seen.map(m=>`<div class="row${m.fresh?" fresh":""}"><small>${esc(when(stamp(m)))} · <b>${esc(ago(stamp(m)))}</b><br>${esc(m.flight?.flight||m.flightNumber||"")} label ${esc(m.label)}</small><pre>${esc(body(m)||"(no text)")}</pre></div>`).join("")||(loaded?(list.length?"No messages with text match.":"No ACARS messages received for this aircraft yet."):""))};
  const load=async()=>{
    if(!box.isConnected||$("side").classList.contains("hide"))return clearInterval(acarsTimer);if(busy||document.hidden)return;busy=true;
    try{const next=await fetchAcars(hex);if(!box.isConnected)return;
      for(const m of next){m.fresh=loaded&&!known.has(key(m));known.add(key(m))}
      list=next.sort((a,b)=>String(stamp(b)).localeCompare(String(stamp(a))));loaded=true;show();$("aState").textContent=`🟢 Live · checked ${new Date().toLocaleTimeString()} · every 15 s`}
    catch(e){if(box.isConnected)$("aState").textContent="⚠ Could not load: "+e.message}finally{busy=false}};
  $("aFind").oninput=$("aDay").oninput=$("aEmpty").onchange=show;load();acarsTimer=setInterval(load,15000);
}

/* ---- recent flights with playback ---- */
const past=L.layerGroup().addTo(map);let replay=null,historyHex=null,segments=[];
function historyForm(hex){
  clearInterval(acarsTimer);historyHex=hex;segments=[];
  const day=n=>new Date(Date.now()-n*864e5).toISOString().slice(0,10);
  side(`<h4>Recent flights · ${esc((planes.get(hex)?.reg||hex).toUpperCase())}</h4><h4>Recorded by this site (last 6 hours)</h4><div id="hNow">Loading…</div><h4>Earlier days (up to 30)</h4><input id="hDay" type="date" min="${day(30)}" max="${day(1)}" value="${day(1)}" style="width:100%"><div id="hList" style="margin-top:8px"></div>`);
  const nowBox=$("hNow"),clock=t=>new Date(t*1000).toLocaleTimeString([],{hour:"2-digit",minute:"2-digit"});
  api("/api/trail?hex="+encodeURIComponent(hex)).then(j=>{if(!nowBox.isConnected)return;
    let cur=[];for(const p of j.path){if(p[1]==null)continue;if(cur.length&&p[0]-cur[cur.length-1][0]>1200){segments.push(cur);cur=[]}cur.push(p)}if(cur.length)segments.push(cur);
    segments=segments.filter(x=>x.length>1).reverse();
    nowBox.innerHTML=segments.map((x,i)=>`<div class="row" data-seg="${i}"><b>▶ Play ${clock(x[0][0])} – ${clock(x[x.length-1][0])}</b><br><small>${new Date(x[0][0]*1000).toLocaleDateString()} · ${x.length} positions</small></div>`).join("")||"Nothing recorded for this aircraft yet. Keep the map on it for a few minutes."}).catch(e=>{if(nowBox.isConnected)nowBox.textContent=e.message});
  const load=async()=>{const list=$("hList");list.textContent="Loading…";try{const j=await api(`/api/flights?hex=${hex}&day=${$("hDay").value}`);
    list.innerHTML=j.flights.map(f=>`<div class="row" data-v="flight" data-t="${+f.firstSeen}" data-cs="${esc(f.callsign)}"><b>▶ ${val(f.callsign)}</b> ${val(f.estDepartureAirport)} → ${val(f.estArrivalAirport)}<br><small>${new Date(f.firstSeen*1000).toLocaleString()}</small></div>`).join("")||"No flights on that day."}catch(e){list.textContent=e.message}};
  $("hDay").onchange=load;load();
}
$("side").addEventListener("click",e=>{const r=e.target.closest("[data-seg]");if(r)startReplay(segments[+r.dataset.seg],planes.get(historyHex)?.cs||historyHex.toUpperCase())});
async function showTrack(t,cs){
  try{const j=await api(`/api/track?hex=${historyHex||selected}&time=${t}`);
    startReplay(j.path.filter(x=>x[1]!=null).map(x=>[x[0],x[1],x[2],Math.round((x[3]||0)*3.28084)]),cs)}catch(e){toast(e.message)}
}
function clearPast(){if(replay)clearInterval(replay.timer);replay=null;past.clearLayers();$("player").classList.add("hide")}
function startReplay(path,name){
  if(!path||path.length<2)return toast("No track for this flight.");
  clearPast();$("side").classList.add("hide");closePanel();
  const ll=path.map(x=>[x[1],x[2]]);L.polyline(ll,{color:"#7fb2ff",weight:3,dashArray:"4 6",interactive:false}).addTo(past);
  const done=L.polyline([ll[0]],{color:"#1e7bff",weight:5,interactive:false}).addTo(past);
  const marker=L.marker(ll[0],{interactive:false,icon:L.divIcon({className:"",iconSize:[36,36],html:`<div class="rplane"><svg viewBox="0 0 64 64"><path d="${SHAPES.jet}" fill="#f2d45c" stroke="#222" stroke-width="2"/></svg></div>`})}).addTo(past);
  replay={path,name,t:path[0][0],playing:true,speed:60,done,marker};
  $("rSeek").min=path[0][0];$("rSeek").max=path[path.length-1][0];$("rPlay").textContent="⏸";$("rSpeed").textContent="60×";$("player").classList.remove("hide");
  map.fitBounds(ll,{padding:[40,90]});replayFrame();
  replay.timer=setInterval(()=>{if(!replay?.playing)return;replay.t+=replay.speed/10;if(replay.t>=+$("rSeek").max){replay.t=+$("rSeek").max;replay.playing=false;$("rPlay").textContent="▶"}replayFrame()},100);
}
function replayFrame(){
  if(!replay)return;const p=replay.path,t=replay.t;let i=1;while(i<p.length-1&&p[i][0]<t)i++;
  const a=p[i-1],b=p[i],f=Math.max(0,Math.min(1,(t-a[0])/(b[0]-a[0]||1))),at=[a[1]+(b[1]-a[1])*f,a[2]+(b[2]-a[2])*f],alt=Math.round((a[3]||0)+((b[3]||0)-(a[3]||0))*f);
  const heading=Math.atan2((b[2]-a[2])*Math.cos(a[1]*Math.PI/180),b[1]-a[1])*180/Math.PI;
  replay.marker.setLatLng(at);replay.done.setLatLngs([...p.slice(0,i).map(x=>[x[1],x[2]]),at]);
  const el=replay.marker.getElement?.()?.querySelector?.(".rplane");if(el)el.style.transform=`rotate(${heading}deg)`;
  $("rSeek").value=t;$("rInfo").textContent=`${replay.name} · ${new Date(t*1000).toLocaleTimeString()} · ${alt.toLocaleString()} ft`;
}
$("rPlay").onclick=()=>{if(!replay)return;if(!replay.playing&&replay.t>=+$("rSeek").max)replay.t=+$("rSeek").min;replay.playing=!replay.playing;$("rPlay").textContent=replay.playing?"⏸":"▶"};
$("rSeek").oninput=()=>{if(replay){replay.t=+$("rSeek").value;replayFrame()}};
$("rSpeed").onclick=()=>{if(!replay)return;const s=[10,60,300,900];replay.speed=s[(s.indexOf(replay.speed)+1)%s.length];$("rSpeed").textContent=replay.speed+"×"};
$("rClose").onclick=clearPast;

/* ---- AR shots and the Aircraft Photos folder (stored on this device) ---- */
let photoDb=null;
const openPhotos=()=>photoDb||(photoDb=new Promise((ok,no)=>{const r=indexedDB.open("ertPhotos",1);r.onupgradeneeded=()=>r.result.createObjectStore("shots",{keyPath:"id"});r.onsuccess=()=>ok(r.result);r.onerror=()=>{photoDb=null;no(r.error)}}));
async function shotStore(mode,work){const db=await openPhotos();return new Promise((ok,no)=>{const tx=db.transaction("shots",mode),req=work(tx.objectStore("shots"));tx.oncomplete=()=>ok(req?.result);tx.onerror=tx.onabort=()=>no(tx.error)})}
async function takeShot(){
  const v=$("arVideo");if(!AR||!v.videoWidth)return toast("Camera is not ready yet.");
  const w=innerWidth,h=innerHeight,r=Math.min(2,devicePixelRatio||1),c=document.createElement("canvas");c.width=w*r;c.height=h*r;const x=c.getContext("2d");x.scale(r,r);
  const k=Math.max(w/v.videoWidth,h/v.videoHeight);x.drawImage(v,(w-v.videoWidth*k)/2,(h-v.videoHeight*k)/2,v.videoWidth*k,v.videoHeight*k);x.drawImage($("arCanvas"),0,0,w,h);
  const target=[...AR.hits].sort((p,q)=>Math.hypot(p.x-w/2,p.y-h/2)-Math.hypot(q.x-w/2,q.y-h/2))[0]?.a;
  const label=target?[target.cs||target.reg||target.hex.toUpperCase(),target.type,target.alt!=null?target.alt.toLocaleString()+" ft":""].filter(Boolean).join(" · "):"No aircraft tagged";
  x.fillStyle="#000a";x.fillRect(0,h-52,w,52);x.fillStyle="#6dffb0";x.font="bold 15px system-ui";x.fillText(label,12,h-30);x.fillStyle="#fff";x.font="12px system-ui";x.fillText("FlighttrackingERT · "+new Date().toLocaleString(),12,h-11);
  $("arFlash").classList.add("go");setTimeout(()=>$("arFlash").classList.remove("go"),180);
  try{const img=await new Promise((ok,no)=>c.toBlob(b=>b?ok(b):no(new Error("no image")),"image/jpeg",.85));
    await shotStore("readwrite",s=>s.put({id:Date.now(),label,img}));if(target)collect(target.hex);toast("Saved to Aircraft Photos 📸");renderPhotos()}catch(e){toast("Could not save the photo: "+(e?.message||"storage is full or blocked"))}
}
let photoUrls=[],shots=[];
async function renderPhotos(){
  if($("photos").classList.contains("hide"))return;
  try{shots=(await shotStore("readonly",s=>s.getAll())).reverse()}catch(e){$("photos").innerHTML="<h4>Aircraft Photos</h4><p>Photo storage is not available in this browser.</p>";return}
  photoUrls.forEach(URL.revokeObjectURL);photoUrls=shots.map(s=>URL.createObjectURL(s.img));
  $("photos").innerHTML=`<h4>📁 Aircraft Photos (${shots.length})</h4><button class="wide" id="pCam">📸 Open camera</button><div class="pgrid">${shots.map((s,i)=>`<figure data-shot="${i}"><img src="${photoUrls[i]}" alt="${esc(s.label)}"><figcaption>${esc(s.label)}</figcaption></figure>`).join("")}</div>${shots.length?"":"<p>No photos yet. Open the camera and press the round shutter button.</p>"}<div class="cred" style="padding:6px 0">Saved on this device inside the app. Use Download to copy one to your phone.</div>`;
}
let viewing=null;
$("photos").onclick=e=>{if(e.target.closest("#pCam")){openSheet();return $("bAr").click()}
  const f=e.target.closest("[data-shot]");if(!f)return;viewing=+f.dataset.shot;$("vImg").src=photoUrls[viewing];$("vText").textContent=shots[viewing].label+" · "+new Date(shots[viewing].id).toLocaleString();$("viewer").classList.remove("hide")};
const shotName=()=>"aircraft_"+shots[viewing].id+".jpg";
$("vClose").onclick=()=>$("viewer").classList.add("hide");
$("vSave").onclick=()=>{const a=document.createElement("a");a.href=photoUrls[viewing];a.download=shotName();a.click()};
$("vShare").onclick=async()=>{const file=new File([shots[viewing].img],shotName(),{type:"image/jpeg"});if(navigator.canShare?.({files:[file]}))navigator.share({files:[file],title:"FlighttrackingERT"}).catch(()=>{});else toast("Sharing is not supported here. Use Download.")};
$("vDelete").onclick=async()=>{if(!confirm("Delete this photo?"))return;await shotStore("readwrite",s=>s.delete(shots[viewing].id));$("viewer").classList.add("hide");renderPhotos()};
$("arShot").onclick=takeShot;
$("arFolder").onclick=()=>{closeAR();openSheet("bPhotos");renderPhotos()};
$("bPhotos").onclick=()=>{openSheet("bPhotos");renderPhotos()};

/* ---- paper-style airport chart, drawn by this app from open data ---- */
const PHONETIC="Alpha Bravo Charlie Delta Echo Foxtrot Golf Hotel India Juliett Kilo Lima Mike November Oscar Papa Quebec Romeo Sierra Tango Uniform Victor Whiskey Xray Yankee Zulu".split(" ");
function twyRef(i){
  if(i.ref)return String(i.ref).toUpperCase().slice(0,6);
  const m=/^(?:taxiway|twy)\s+([a-z]+)\s*(\d{0,2})$/i.exec(String(i.name||"").trim());if(!m)return"";
  const word=PHONETIC.findIndex(w=>w.toLowerCase()===m[1].toLowerCase().replace(/^juliet$/,"juliett"));
  return word>=0?String.fromCharCode(65+word)+m[2]:m[1].length<=2?(m[1]+m[2]).toUpperCase():"";
}
const spoken=ref=>String(ref).replace(/[A-Z]|\d+/g,c=>(/\d/.test(c)?c:PHONETIC[c.charCodeAt(0)-65])+" ").trim();
const FACILITY={control_tower:["TWR","Control tower"],fire_station:["FIRE","Fire and rescue"],fuel:["FUEL","Fuel"],police:["POL","Police"],helipad:["H","Helipad"],windsock:["WS","Windsock"],hangar:["HGR","Hangar"],cargo:["CGO","Cargo"]};
function termName(ap,i){
  const raw=String(i.name||(i.ref?"Terminal "+i.ref:"")).trim(),num=/\bterminal\s*(\d{1,2}[a-z]?|[a-z])\b/i.exec(raw)||/^t\s?(\d{1,2})$/i.exec(raw);
  if(num)return"TERMINAL "+num[1].toUpperCase();
  const short=raw.split(ap.name).join("").replace(/^[\s\-–,:()]+|[\s\-–,:()]+$/g,"")||raw;return short.toUpperCase().slice(0,40);
}
function chartSvg(ap,items,rows,zoom=1){
  const rad=Math.PI/180,k=Math.cos(ap.lat*rad),m=p=>[(p[1]-ap.lon)*111320*k,-(p[0]-ap.lat)*110540];
  const lines=rows.filter(r=>r.line).map(r=>({r,pts:r.line}));
  const osmRw=lines.length?[]:items.filter(i=>i.k==="runway").map(i=>({r:{a:(i.ref||"").split("/")[0],b:(i.ref||"").split("/")[1],len:null,wid:null},pts:i.pts}));
  const runways=[...lines,...osmRw];
  /* keep only what belongs to the airfield: city fire stations or fuel pumps nearby are left out */
  const field=[...runways.flatMap(r=>r.pts),...items.filter(i=>["taxiway","taxilane","apron","terminal"].includes(i.k)).flatMap(i=>i.pts)].map(m);
  const near=i=>{const q=m(i.pts[0]);return field.some(p=>Math.abs(p[0]-q[0])<350&&Math.abs(p[1]-q[1])<350)};
  items=items.filter(i=>!["hangar","fuel","fire_station","police"].includes(i.k)||near(i));
  const strip=runways.flatMap(r=>{const a=m(r.pts[0]),b=m(r.pts[r.pts.length-1]),n=Math.max(1,Math.ceil(Math.hypot(b[0]-a[0],b[1]-a[1])/400));return Array.from({length:n+1},(_,j)=>[a[0]+(b[0]-a[0])*j/n,a[1]+(b[1]-a[1])*j/n])});
  const close=p=>!strip.length||strip.some(q=>Math.hypot(p[0]-q[0],p[1]-q[1])<2200);
  let core=[...runways.flatMap(r=>r.pts).map(m),...items.filter(i=>["taxiway","terminal","apron","hangar","gate","parking_position"].includes(i.k)).flatMap(i=>i.pts).map(m).filter(close)];
  if(core.length<2)return null;
  const span=i=>Math.max(...core.map(p=>p[i]))-Math.min(...core.map(p=>p[i])),turn=span(0)>span(1)*1.2,rot=p=>turn?[p[1],-p[0]]:p;
  core=core.map(rot);
  const xs=core.map(p=>p[0]),ys=core.map(p=>p[1]),x0=Math.min(...xs),x1=Math.max(...xs),y0=Math.min(...ys),y1=Math.max(...ys),bw=Math.max(300,x1-x0),bh=Math.max(300,y1-y0);
  const freq=(ap.freq||[]).slice(0,12),fRows=Math.ceil(freq.length/4),top=112+fRows*50,W=1000,H=Math.round(Math.max(750,Math.min(1350,(W-140)*bh/bw+140)));
  const sc=Math.min((W-150)/bw,(H-150)/bh),xy=p=>{const q=rot(m(p));return[W/2+(q[0]-(x0+x1)/2)*sc,top+H/2+(q[1]-(y0+y1)/2)*sc]},path=pts=>pts.map((p,i)=>{const q=xy(p);return(i?"L":"M")+q[0].toFixed(1)+" "+q[1].toFixed(1)}).join("");
  const u_=1.35/Math.sqrt(zoom),sz=v=>(v*u_).toFixed(2);
  const used=[],free=(x,y,w,h)=>{w*=u_;h*=u_;if(x-w/2<6||x+w/2>W-6||y-h/2<top+4||y+h/2>top+H-4)return false;if(used.some(u=>Math.abs(u[0]-x)<(u[2]+w)/2&&Math.abs(u[1]-y)<(u[3]+h)/2))return false;used.push([x,y,w,h]);return true};
  const T=(x,y,t,size,extra="")=>`<text x="${x.toFixed(1)}" y="${y.toFixed(1)}" font-size="${(+size).toFixed(2)}" text-anchor="middle" dominant-baseline="central" ${extra}>${esc(t)}</text>`;
  const halo='font-weight="700" stroke="#fff" stroke-width="4" paint-order="stroke"';
  let shapes="",labels="";const of=n=>items.filter(i=>i.k===n&&i.pts.length);
  for(const i of of("apron"))shapes+=`<path d="${path(i.pts)}Z" fill="#d6d6d6"/>`;
  for(const i of of("taxilane"))shapes+=`<path d="${path(i.pts)}" fill="none" stroke="#c9c9c9" stroke-width="${Math.max(1.5,10*sc).toFixed(1)}"/>`;
  for(const i of of("taxiway"))shapes+=`<path d="${path(i.pts)}" fill="none" stroke="#b9b9b9" stroke-width="${Math.max(4,23*sc).toFixed(1)}" stroke-linejoin="round" stroke-linecap="round"/>`;
  for(const i of of("building"))shapes+=`<path d="${path(i.pts)}Z" fill="#4a4a4a"/>`;
  for(const i of of("hangar"))shapes+=`<path d="${path(i.pts)}Z" fill="#555"/>`;
  for(const i of of("terminal"))shapes+=`<path d="${path(i.pts)}Z" fill="#111"/>`;
  for(const{r,pts}of runways){const wid=Math.max(9,(Number(r.wid)*.3048||45)*sc);shapes+=`<path d="${path(pts)}" fill="none" stroke="#000" stroke-width="${wid.toFixed(1)}"/>`;
    const a=xy(pts[0]),b=xy(pts[pts.length-1]),len=Math.hypot(b[0]-a[0],b[1]-a[1])||1,u=[(b[0]-a[0])/len,(b[1]-a[1])/len];
    for(const[end,id,s]of[[a,r.a,-1],[b,r.b,1]]){if(!id)continue;const x=end[0]+u[0]*s*34,y=end[1]+u[1]*s*34;used.push([x,y,52,34]);labels+=`<ellipse cx="${x.toFixed(1)}" cy="${y.toFixed(1)}" rx="25" ry="16" fill="#fff" stroke="#000" stroke-width="2.5"/>`+T(x,y,id,17,'font-weight="800"')}
    if(Number(r.len)){let ang=Math.atan2(u[1],u[0])/rad;if(ang>90)ang-=180;if(ang<-90)ang+=180;const f=.38,x=a[0]+(b[0]-a[0])*f-u[1]*(wid/2+12),y=a[1]+(b[1]-a[1])*f+u[0]*(wid/2+12);used.push([x,y,90,30]);
      labels+=T(x,y,`${Number(r.len).toLocaleString()}' (${Math.round(r.len*.3048).toLocaleString()} m)`,15,`${halo} transform="rotate(${ang.toFixed(1)} ${x.toFixed(1)} ${y.toFixed(1)})"`)}}
  const centre=pts=>{const q=pts.map(xy);return[q.reduce((t,p)=>t+p[0],0)/q.length,q.reduce((t,p)=>t+p[1],0)/q.length]};
  const box=(x,y,t,size,dark=false,round=2)=>{const w=(t.length*size*.66+9),h=size+6;if(!free(x,y,w+3,h+3))return false;
    labels+=`<rect x="${(x-w*u_/2).toFixed(2)}" y="${(y-h*u_/2).toFixed(2)}" width="${sz(w)}" height="${sz(h)}" rx="${sz(round)}" fill="${dark?"#111":"#fff"}" stroke="${dark?"#fff":"#000"}" stroke-width="${sz(1.2)}"/>`+T(x,y,t,size*u_,`font-weight="800"${dark?' fill="#fff"':""}`);return true};
  /* named buildings get a call-out in open space, with a pointer line to the building itself */
  let busy=null;
  const occupied=()=>{if(busy)return busy;busy=[];for(const i of[...runways.map(r=>({pts:r.pts})),...items.filter(i=>["taxiway","apron","terminal","hangar","building"].includes(i.k))]){const q=i.pts.map(xy);
    for(let j=0;j<q.length;j++){const a=q[j],b=q[j+1]||a,n=Math.max(1,Math.ceil(Math.hypot(b[0]-a[0],b[1]-a[1])/9));for(let t=0;t<n;t++)busy.push([a[0]+(b[0]-a[0])*t/n,a[1]+(b[1]-a[1])*t/n])}}return busy};
  const callout=(x,y,t,size)=>{const w=t.length*size*.66+12,h=size+9;
    for(const r of[60,95,140,190,250,320])for(const a of[180,0,210,-30,150,30,240,-60,120,60,270,90]){
      const cx=x+Math.cos(a*Math.PI/180)*(r+w/2*Math.abs(Math.cos(a*Math.PI/180)))*u_,cy=y+Math.sin(a*Math.PI/180)*r*u_,hw=w*u_/2,hh=h*u_/2;
      if(occupied().some(p=>Math.abs(p[0]-cx)<hw+3&&Math.abs(p[1]-cy)<hh+3)||!free(cx,cy,w+4,h+4))continue;
      labels+=`<path d="M${cx.toFixed(1)} ${cy.toFixed(1)}L${x.toFixed(1)} ${y.toFixed(1)}" stroke="#000" stroke-width="${sz(1.3)}"/><circle cx="${x.toFixed(1)}" cy="${y.toFixed(1)}" r="${sz(3.2)}" fill="#fff" stroke="#000" stroke-width="${sz(1.3)}"/><rect x="${(cx-hw).toFixed(1)}" y="${(cy-hh).toFixed(1)}" width="${sz(w)}" height="${sz(h)}" fill="#fff" stroke="#000" stroke-width="${sz(1.6)}"/>`+T(cx,cy,t,size*u_,'font-weight="800"');return true}
    return box(x,y,t,size,true)};
  const termNames=new Set();
  for(const i of[...of("terminal")].sort((a,b)=>b.pts.length-a.pts.length)){const name=termName(ap,i);if(!name||termNames.has(name))continue;const[x,y]=centre(i.pts);
    if(callout(x,y,name,13))termNames.add(name)}
  const apronNames=new Set();
  for(const i of of("apron")){const name=String(i.name||"").toUpperCase().slice(0,32);if(name&&!apronNames.has(name)&&box(...centre(i.pts),name,9.5))apronNames.add(name)}
  /* facilities */
  const found={},called=new Set(),facility=(kind,i)=>{const[x,y]=centre(i.pts);(found[kind]=found[kind]||[]).push(i.name||"");
    if(kind==="helipad")return box(x,y,"H",10,true,9);
    const named=kind==="hangar"||kind==="cargo",text=String(named&&i.name?i.name:FACILITY[kind][1]).toUpperCase().slice(0,30);
    if(kind==="hangar"&&zoom<1.5&&!i.name||called.has(text)&&zoom<2.5)return;if(callout(x,y,text,10.5))called.add(text)};
  for(const kind of["control_tower","fire_station","fuel","police","helipad","windsock","hangar"])for(const i of of(kind))facility(kind,i);
  for(const i of[...of("terminal"),...of("hangar"),...of("apron")])if(/cargo/i.test(i.name||""))facility("cargo",i);
  const placed={},twyRefs=new Set();
  for(const i of[...of("taxiway")].sort((a,b)=>b.pts.length-a.pts.length)){const ref=twyRef(i);if(!ref)continue;twyRefs.add(ref);
    const seen=placed[ref]||(placed[ref]=[]),n=i.pts.length,spots=n>2?[Math.floor(n/2),Math.floor(n/4),Math.floor(n*3/4)]:[-1];
    for(const at of spots){const q=at<0?centre([i.pts[0],i.pts[n-1]]):xy(i.pts[at]);if(seen.some(p=>Math.hypot(p[0]-q[0],p[1]-q[1])<190*u_))break;if(box(q[0],q[1],ref,13)){seen.push(q);break}}}
  for(const i of of("holding_position")){const[x,y]=xy(i.pts[0]);labels+=`<circle cx="${x.toFixed(1)}" cy="${y.toFixed(1)}" r="${sz(3)}" fill="#000"/>`}
  for(const i of[...of("gate"),...of("parking_position")]){if(!i.ref||i.ref.length>5)continue;const[x,y]=xy(i.pts[i.pts.length-1]);if(!free(x,y,20,20))continue;const gate=i.k==="gate";
    labels+=`<circle cx="${x.toFixed(2)}" cy="${y.toFixed(2)}" r="${sz(9.5)}" fill="${gate?"#fff":"#eee"}" stroke="#000" stroke-width="${sz(gate?1.5:.8)}"/>`+T(x,y,i.ref,(i.ref.length>3?6.5:8.5)*u_,gate?'font-weight="800"':"")}
  /* north arrow, scale bar, frame */
  const nx=W-50,ny=top+60;labels+=`<g transform="rotate(${turn?-90:0} ${nx} ${ny})"><path d="M${nx} ${ny-32}L${nx+10} ${ny+18}L${nx} ${ny+8}L${nx-10} ${ny+18}Z" fill="#000"/></g>`+T(nx,ny+40,"TRUE N",11,halo);
  const metres=[1000,500,200,100,50].find(v=>v*sc<=220)||50,bar=metres*sc,sy=top+H-26;labels+=`<path d="M24 ${sy-7}v14M24 ${sy}h${bar}M${24+bar} ${sy-7}v14M${24+bar/2} ${sy-4}v8" stroke="#000" stroke-width="2.5" fill="none"/>`+T(24+bar/2,sy-16,`${metres} m (${Math.round(metres*3.28084).toLocaleString()} ft)`,12,halo);
  const L1=(x,y,t,s,extra="",anchor="start")=>`<text x="${x}" y="${y}" font-size="${s}" text-anchor="${anchor}" ${extra}>${esc(t)}</text>`;
  let head=L1(20,48,`${ap.id}${ap.iata?" / "+ap.iata:""}`,38,'font-weight="900"')+L1(20,76,`Apt Elev ${ap.elev||"—"}'`,17)+L1(20,98,`${Math.abs(ap.lat).toFixed(4)}°${ap.lat<0?"S":"N"}  ${Math.abs(ap.lon).toFixed(4)}°${ap.lon<0?"W":"E"}`,14)+
    L1(W-20,40,`${ap.city||""}${ap.cc?", "+ap.cc:""}`.toUpperCase(),24,'font-weight="900"',"end")+L1(W-20,66,ap.name.slice(0,52),18,"","end")+L1(W-20,94,"AIRPORT CHART",15,'font-weight="800"',"end")+`<path d="M10 110H${W-10}" stroke="#000" stroke-width="3"/>`;
  freq.forEach((f,i)=>{const x=10+(i%4)*245,y=112+Math.floor(i/4)*50;head+=`<rect x="${x}" y="${y}" width="245" height="50" fill="none" stroke="#000"/>`+L1(x+122,y+20,String(f[1]||f[0]).toUpperCase().slice(0,26),12,"","middle")+L1(x+122,y+42,f[2],19,'font-weight="800"',"middle")});
  const mainTerms=[...new Set(of("terminal").map(i=>termName(ap,i)).filter(Boolean))].sort((a,b)=>a.localeCompare(b,undefined,{numeric:true}));
  let ry=top+H+34,table=`<path d="M10 ${top+H}H${W-10}" stroke="#000" stroke-width="3"/>`+L1(20,ry,"RUNWAY",15,'font-weight="900"')+L1(230,ry,"LENGTH",15,'font-weight="900"')+L1(480,ry,"WIDTH",15,'font-weight="900"')+L1(680,ry,"SURFACE",15,'font-weight="900"');
  for(const r of rows.slice(0,10)){ry+=28;table+=L1(20,ry,`${r.a||"?"} / ${r.b||"?"}`,16,'font-weight="700"')+L1(230,ry,r.len?`${Number(r.len).toLocaleString()} ft`:"—",16)+L1(480,ry,r.wid?`${r.wid} ft`:"—",16)+L1(680,ry,String(r.surf||"—").slice(0,24),16)}
  if(!rows.length){ry+=28;table+=L1(20,ry,"No runway table available.",15)}
  ry+=30;table+=L1(20,ry,("Terminals: "+(mainTerms.join(" · ")||"none mapped")).slice(0,120),14,'font-weight="800"');
  const mainH=ry+24;
  /* written directory, so every letter and gate number can be read even when the drawing is crowded */
  const sorted=l=>[...new Set(l.filter(Boolean))].sort((a,b)=>a.localeCompare(b,undefined,{numeric:true}));
  const title=t=>{ry+=40;table+=`<path d="M10 ${ry-24}H${W-10}" stroke="#000"/>`+L1(20,ry,t,15,'font-weight="900"')};
  const para=(t,bold="")=>{const words=String(t).split(" ");let line="";const out=()=>{ry+=22;table+=L1(20,ry,line,14,bold);line=""};for(const w of words){if(line&&(line+" "+w).length>118)out();line+=(line?" ":"")+w}if(line)out()};
  title("TAXIWAYS");const twys=sorted([...twyRefs]);
  if(!twys.length)para("No taxiway letters are mapped for this airport.");
  twys.forEach((ref,i)=>{const col=i%4;if(!col)ry+=22;table+=L1(20+col*245,ry,ref,14,'font-weight="900"')+L1(78+col*245,ry,spoken(ref).slice(0,22),13)});
  title("TERMINALS AND GATES");
  const terms=of("terminal").filter(i=>i.name||i.ref).map(i=>({name:termName(ap,i),pts:i.pts.map(m),gates:[]})),loose=[];
  for(const g of of("gate")){if(!g.ref)continue;const q=m(g.pts[0]);let best=null,bd=400;for(const t of terms)for(const p of t.pts){const d=Math.hypot(p[0]-q[0],p[1]-q[1]);if(d<bd){bd=d;best=t}}(best?best.gates:loose).push(g.ref)}
  const byName=new Map();for(const t of terms)byName.set(t.name,[...(byName.get(t.name)||[]),...t.gates]);
  for(const[name,g]of[...byName].sort((a,b)=>a[0].localeCompare(b[0],undefined,{numeric:true}))){para(name,'font-weight="800"');para(g.length?"Gates: "+sorted(g).join(", "):"Gates: none mapped next to this terminal.")}
  if(loose.length){para(byName.size?"OTHER GATES":"GATES",'font-weight="800"');para(sorted(loose).join(", "))}
  if(!byName.size&&!loose.length)para("No terminal names or gate numbers are mapped for this airport.");
  const stands=sorted(of("parking_position").map(i=>i.ref));if(stands.length){para("PARKING STANDS",'font-weight="800"');para(stands.join(", "))}
  title("FACILITIES");
  for(const[kind,names]of Object.entries(found)){const named=sorted(names);para(`${FACILITY[kind][1]} (${names.length})${named.length?": "+named.slice(0,6).join(", "):""}`)}
  if(!Object.keys(found).length)para("No tower, fire station, fuel or hangar is mapped for this airport.");
  const total=ry+66;
  table+=L1(W/2,total-30,"NOT FOR NAVIGATION · Drawn by FlighttrackingERT from OurAirports and © OpenStreetMap contributors",14,'font-weight="700"',"middle")+L1(W/2,total-10,"Data may be incomplete or out of date. Use official charts for flight.",12,"","middle");
  return{w:W,h:total,main:mainH,svg:`<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 ${W} ${total}" font-family="Arial,Helvetica,sans-serif" fill="#000"><rect width="${W}" height="${total}" fill="#fff"/><g fill="none"></g>${shapes}${labels}${head}${table}<rect x="10" y="6" width="${W-20}" height="${total-12}" fill="none" stroke="#000" stroke-width="2"/></svg>`};
}
let sheet=null,view=null,sheetSeq=0,sheetAbort=null;
let sheetData=null,sheetTimer=null;
/* "My chart": a picture the user adds for an airport, kept only on this device */
let appSheet=null,mine=null,mineOn=false,chartDb=null;
const openCharts=()=>chartDb||(chartDb=new Promise((ok,no)=>{const r=indexedDB.open("ertCharts",1);r.onupgradeneeded=()=>r.result.createObjectStore("charts",{keyPath:"id"});r.onsuccess=()=>ok(r.result);r.onerror=()=>{chartDb=null;no(r.error)}}));
async function chartStore(mode,work){const db=await openCharts();return new Promise((ok,no)=>{const tx=db.transaction("charts",mode),req=work(tx.objectStore("charts"));tx.oncomplete=()=>ok(req?.result);tx.onerror=tx.onabort=()=>no(tx.error)})}
function putSheet(){$("cvBody").innerHTML=sheet?sheet.svg:"";if(sheet)fitSheet()}
function setMine(on){
  mineOn=on&&!!mine;$("cvSwap").classList.toggle("hide",!mine);$("cvDrop").classList.toggle("hide",!mineOn);$("cvSwap").textContent=mineOn?"Show app chart":"Show my chart";$("cvAdd").textContent=mine?"Replace mine":"＋ Add my chart";
  sheet=mineOn?{w:mine.w,h:mine.h,main:mine.h,zoom:1,svg:`<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 ${mine.w} ${mine.h}"><image href="${mine.data}" width="${mine.w}" height="${mine.h}"/></svg>`}:appSheet;
  view=null;putSheet();$("cvStat").textContent=mineOn?"Your chart (saved on this device). Pinch to zoom.":appSheet?"App chart. Zoom in for more gates and letters.":"App chart is not ready yet.";
}
function applyView(){const s=$("cvBody").firstElementChild;if(s&&view)s.setAttribute("viewBox",`${view.x} ${view.y} ${view.w} ${view.w*view.ratio}`)}
/* closer zoom makes the labels finer, so more gates and letters fit */
const labelZoom=()=>{const r=view&&sheet?sheet.w/view.w:1;return r>=5?6:r>=3.2?4:r>=2?2.5:r>=1.3?1.6:1};
function redetail(){clearTimeout(sheetTimer);sheetTimer=setTimeout(()=>{if(!sheetData||!view)return;const z=labelZoom();if(mineOn||z===sheet.zoom)return;
  const made=chartSvg(chartAp,sheetData.items,sheetData.rows,z);if(!made)return;sheet=appSheet={...made,zoom:z};$("cvBody").innerHTML=made.svg;applyView()},200)}
function fitSheet(){const b=$("cvBody"),ratio=Math.max(.2,b.clientHeight/Math.max(1,b.clientWidth)),w=Math.max(sheet.w,sheet.main/ratio);view={x:(sheet.w-w)/2,y:0,w,ratio};applyView()}
function zoomSheet(f,cx=.5,cy=.5){if(!view)return;const w=Math.max(120,Math.min(sheet.w*3,view.w/f)),dw=view.w-w;view.x+=dw*cx;view.y+=dw*view.ratio*cy;view.w=w;applyView();redetail()}
async function showChart(ap){
  if(!ap)return;openSheet();closeChart();const seq=++sheetSeq;sheetAbort?.abort();sheetAbort=new AbortController();sheet=null;view=null;sheetData=null;appSheet=null;mine=null;mineOn=false;chartAp=ap;
  $("cvSwap").classList.add("hide");$("cvDrop").classList.add("hide");$("cvAdd").textContent="＋ Add my chart";
  chartStore("readonly",st=>st.get(ap.id)).then(r=>{if(seq===sheetSeq&&r){mine=r;setMine(true)}}).catch(()=>{});
  $("chartView").classList.remove("hide");$("cvBody").innerHTML="";$("cvRetry").classList.add("hide");
  const status=t=>{if(seq===sheetSeq&&!mineOn)$("cvStat").textContent=t};status(`${ap.iata||ap.id}: loading chart…`);
  $("cvOfficial").innerHTML=ap.cc==="US"?'<a href="https://www.faa.gov/air_traffic/flight_info/aeronav/digital_products/dtpp/search/" target="_blank" rel="noopener">Official FAA charts ↗</a>':ap.cc==="PH"?'<a href="https://ais.caap.gov.ph/home" target="_blank" rel="noopener">Official CAAP AIS ↗</a>':"";
  let rows=[],items=[];
  const draw_=()=>{const made=chartSvg(ap,items,rows);if(!made||seq!==sheetSeq)return false;appSheet={...made,zoom:1};sheetData={items,rows};if(!mineOn){sheet=appSheet;putSheet()}return true};
  const quick=api("/api/runways?id="+encodeURIComponent(ap.k||ap.id)).then(j=>{rows=j.runways;if(draw_())status("Runways shown. Loading taxiways, stands and terminals…")}).catch(()=>{});
  try{items=await osmLayout(ap,sheetAbort.signal);await quick;if(seq!==sheetSeq)return;
    status(draw_()?(items.length?"Chart ready. Zoom in for more gates and letters. Drag up for the full list.":"No taxiway data is mapped for this airport; runways only."):"No chart data exists for this airport.");
    if(!items.length)return;const extra=await osmBuildings(ap,sheetAbort.signal);if(seq!==sheetSeq||!extra.length)return;
    items=[...items,...extra];sheetData={items,rows};const z=appSheet?.zoom||1,made=chartSvg(ap,items,rows,z);if(made){appSheet={...made,zoom:z};if(!mineOn){sheet=appSheet;$("cvBody").innerHTML=made.svg;applyView()}}}
  catch(e){await quick;if(seq!==sheetSeq)return;status(appSheet?"Taxiways and terminals did not load.":"The chart did not load.");$("cvRetry").classList.remove("hide")}
}
$("cvClose").onclick=()=>{sheetSeq++;sheetAbort?.abort();$("chartView").classList.add("hide")};
$("cvRetry").onclick=()=>showChart(chartAp);$("cvIn").onclick=()=>zoomSheet(1.5);$("cvOut").onclick=()=>zoomSheet(1/1.5);
$("cvMap").onclick=()=>{$("cvClose").click();mapChart(chartAp)};
$("cvAdd").onclick=()=>$("cvFile").click();$("cvSwap").onclick=()=>setMine(!mineOn);
$("cvDrop").onclick=async()=>{if(!confirm("Remove your chart for this airport?"))return;try{await chartStore("readwrite",st=>st.delete(chartAp.id));mine=null;setMine(false)}catch(e){toast("Could not remove it.")}};
$("cvFile").onchange=()=>{const file=$("cvFile").files[0],id=chartAp.id,seq=sheetSeq;$("cvFile").value="";if(!file)return;const img=new Image(),url=URL.createObjectURL(file);
  img.onload=async()=>{const q=Math.min(1,3200/Math.max(img.width,img.height)),c=document.createElement("canvas");c.width=Math.round(img.width*q);c.height=Math.round(img.height*q);const g=c.getContext("2d");g.fillStyle="#fff";g.fillRect(0,0,c.width,c.height);g.drawImage(img,0,0,c.width,c.height);URL.revokeObjectURL(url);
    const entry={id,w:c.width,h:c.height,data:c.toDataURL("image/jpeg",.92)};
    try{await chartStore("readwrite",st=>st.put(entry));if(seq===sheetSeq){mine=entry;setMine(true)}toast("Your chart is saved on this device.")}catch(e){toast("Could not save it: storage is full or blocked.")}};
  img.onerror=()=>{URL.revokeObjectURL(url);toast("Please choose a picture (JPG or PNG). PDF files are not supported.")};img.src=url};
$("cvSave").onclick=()=>{if(mineOn){const a=document.createElement("a");a.href=mine.data;a.download=chartAp.id+"_my_chart.jpg";return a.click()}const made=sheetData&&chartSvg(chartAp,sheetData.items,sheetData.rows,2.5);if(!made)return toast("The chart is not ready yet.");
  const q=Math.min(2.6,Math.sqrt(14e6/(made.w*made.h))),W=Math.round(made.w*q),H=Math.round(made.h*q),name=chartAp.id+"_chart.png";
  const img=new Image(),url=URL.createObjectURL(new Blob([made.svg.replace("<svg ",`<svg width="${W}" height="${H}" `)],{type:"image/svg+xml"}));
  img.onload=()=>{const c=document.createElement("canvas");c.width=W;c.height=H;c.getContext("2d").drawImage(img,0,0,W,H);URL.revokeObjectURL(url);c.toBlob(b=>{if(!b)return toast("Could not create the picture.");const a=document.createElement("a");a.href=URL.createObjectURL(b);a.download=name;a.click()},"image/png")};
  img.onerror=()=>toast("Could not create the picture.");img.src=url};
{const body=$("cvBody"),touches=new Map();
 body.onpointerdown=e=>{body.setPointerCapture?.(e.pointerId);touches.set(e.pointerId,[e.clientX,e.clientY])};
 body.onpointermove=e=>{if(!touches.has(e.pointerId)||!view)return;const before=[...touches.values()],old=touches.get(e.pointerId);touches.set(e.pointerId,[e.clientX,e.clientY]);const r=body.getBoundingClientRect();
   if(touches.size===1){const u=view.w/r.width;view.x-=(e.clientX-old[0])*u;view.y-=(e.clientY-old[1])*u;applyView()}
   else{const after=[...touches.values()],d=p=>Math.hypot(p[0][0]-p[1][0],p[0][1]-p[1][1]),a=d(before),b=d(after);if(a>10&&b>10)zoomSheet(b/a,((after[0][0]+after[1][0])/2-r.left)/r.width,((after[0][1]+after[1][1])/2-r.top)/r.height)}};
 body.onpointerup=body.onpointercancel=e=>touches.delete(e.pointerId);
 body.onwheel=e=>{e.preventDefault();const r=body.getBoundingClientRect();zoomSheet(e.deltaY<0?1.2:1/1.2,(e.clientX-r.left)/r.width,(e.clientY-r.top)/r.height)};}

/* ---- the More menu and live filter counts ---- */
$("more").addEventListener("click",e=>{if(e.target.closest("button"))openSheet()},true);
$("bMore").onclick=()=>openSheet("bMore");
function filterCounts(){
  if($("filters").classList.contains("hide"))return;const n={};for(const a of planes.values()){if(now()-a.t>300)continue;const p=project(a.lat,a.lon);if(p.x<0||p.y<0||p.x>innerWidth||p.y>innerHeight)continue;const c=category(a);n[c]=(n[c]||0)+1}
  for(const el of $("cats").querySelectorAll("[data-count]"))el.textContent=n[el.dataset.count]||0;
}
function setCats(only){for(const i of $("cats").querySelectorAll("input")){const v=!only||i.value===only;if(i.checked!==v){i.checked=v;i.onchange()}}}
$("cats").addEventListener("click",e=>{const b=e.target.closest("[data-only]");if(b){e.preventDefault();setCats(b.dataset.only)}});
$("catAll").onclick=()=>setCats();setInterval(filterCounts,2000);

/* ---------- forecast layers (Open-Meteo): wind, temperature, visibility, cloud, thunderstorm ---------- */
const gridLayer=L.layerGroup().addTo(map),GRID=["bWind","bTemp","bVis","bCover","bStorm"];let gridSeq=0,gridTimer=null,gridData=[];
const tempColor=t=>`hsl(${Math.max(0,Math.min(250,(40-t)*5))},85%,42%)`;
function drawGrid(){
  gridLayer.clearLayers();
  for(const p of gridData){const c=p.current||{},parts=[];
    if(on("bWind")&&c.wind_speed_10m!=null)parts.push(`<span><i style="transform:rotate(${(c.wind_direction_10m+180)%360}deg)">↑</i> ${Math.round(c.wind_speed_10m)} kt</span>`);
    if(on("bTemp")&&c.temperature_2m!=null)parts.push(`<span style="background:${tempColor(c.temperature_2m)}">${Math.round(c.temperature_2m)}°C</span>`);
    if(on("bVis")&&c.visibility!=null)parts.push(`<span>👁 ${c.visibility>=10000?Math.round(c.visibility/1000):(c.visibility/1000).toFixed(1)} km</span>`);
    if(on("bCover")&&c.cloud_cover!=null)parts.push(`<span>☁ ${Math.round(c.cloud_cover)}%</span>`);
    if(on("bStorm")&&c.weather_code>=95)parts.push('<span class="ts">⛈ Storm</span>');
    if(parts.length)L.marker([p.latitude,p.longitude],{interactive:false,keyboard:false,icon:L.divIcon({className:"",iconSize:[64,18*parts.length],html:`<div class="grd">${parts.join("")}</div>`})}).addTo(gridLayer)}
}
async function loadGrid(){
  const seq=++gridSeq;if(!GRID.some(on)){gridData=[];return gridLayer.clearLayers()}
  const b=map.getBounds(),s=Math.max(-80,b.getSouth()),n=Math.min(80,b.getNorth()),w=b.getWest(),e=Math.min(b.getEast(),w+360),lat=[],lon=[];
  const cols=innerWidth<700?4:7,rows=innerWidth<700?6:5;
  for(let r=0;r<rows;r++)for(let c=0;c<cols;c++){lat.push((s+(n-s)*(r+.5)/rows).toFixed(2));lon.push((((w+(e-w)*(c+.5)/cols)+540)%360-180).toFixed(2))}
  try{const res=await fetch(`https://api.open-meteo.com/v1/forecast?latitude=${lat}&longitude=${lon}&current=temperature_2m,wind_speed_10m,wind_direction_10m,cloud_cover,visibility,weather_code&wind_speed_unit=kn`);
    if(!res.ok)throw new Error("HTTP "+res.status);const j=await res.json();if(seq!==gridSeq)return;
    gridData=[].concat(j).map((p,i)=>({...p,latitude:+lat[i],longitude:+lon[i]}));drawGrid();
    if(on("bStorm")&&!gridData.some(p=>p.current?.weather_code>=95))toast("No thunderstorm in the forecast points on this view.")
  }catch(err){if(seq===gridSeq)toast("Weather forecast: "+err.message)}
}
for(const id of GRID)toggle(id,v=>{if(v){toast("Forecast model values from Open-Meteo.com, not measurements.");loadGrid()}else if(GRID.some(on))drawGrid();else{gridSeq++;gridData=[];gridLayer.clearLayers()}});
map.on("moveend",()=>{if(GRID.some(on)){clearTimeout(gridTimer);gridTimer=setTimeout(loadGrid,1200)}});
setInterval(()=>{if(GRID.some(on)&&!document.hidden)loadGrid()},900000);

/* ---------- tropical cyclones (GDACS) ---------- */
const tcLayer=L.layerGroup().addTo(map);let storms=[],stormsAt=0;
async function fetchStorms(){if(Date.now()-stormsAt<9e5)return storms;storms=(await api("/api/cyclones")).storms;stormsAt=Date.now();return storms}
const stormIcon=name=>L.divIcon({className:"",iconSize:[34,34],html:`<div class="tcm"><i>🌀</i><b>${esc(String(name||"").replace(/^Tropical Cyclone /i,""))}</b></div>`});
function drawStorms(){
  tcLayer.clearLayers();const t=Date.now()/1000;
  for(const s of storms){
    for(const a of s.areas)L.geoJSON(a.geometry,{interactive:false,style:{color:{Red:"#ff3b30",Orange:"#ff9100",Green:"#37e28a",Cones:"#ffffff"}[a.kind]||"#fff",weight:1,fillOpacity:.12}}).addTo(tcLayer);
    const past=s.points.filter(p=>!p.t||p.t<=t),next=s.points.filter(p=>p.t&&p.t>t),ll=p=>[p.lat,p.lon];
    if(past.length>1)L.polyline(past.map(ll),{color:"#fff",weight:3,interactive:false}).addTo(tcLayer);
    if(next.length)L.polyline([...past.slice(-1),...next].map(ll),{color:"#ff3b30",weight:3,dashArray:"7 7",interactive:false}).addTo(tcLayer);
    const info=p=>`<b>${esc(s.name)}</b><br>${p.t?new Date(p.t*1000).toLocaleString():""}<br>${esc(p.status||"")} ${p.wind?Math.round(p.wind)+" km/h":""}`;
    for(const p of s.points)L.circleMarker(ll(p),{radius:4,color:"#000",weight:1,fillColor:p.t>t?"#ff3b30":"#fff",fillOpacity:1,bubblingMouseEvents:false}).bindPopup(info(p)).addTo(tcLayer);
    if(s.lat!=null)L.marker([s.lat,s.lon],{icon:stormIcon(s.name)}).bindPopup(`<b>${esc(s.name)}</b><br>Alert: ${esc(s.alert||"—")}<br>${esc(s.text||"")}<br><small>Updated ${esc(s.updated||"—")} UTC · Source: GDACS${/^https:/.test(s.link||"")?` · <a href="${esc(s.link)}" target="_blank" rel="noopener">Report ↗</a>`:""}<br>Official Philippine warnings: <a href="https://www.pagasa.dost.gov.ph/" target="_blank" rel="noopener">PAGASA ↗</a></small>`).addTo(tcLayer);
  }
}
async function loadStorms(){
  if(!on("bTyphoon"))return tcLayer.clearLayers();
  try{await fetchStorms();if(!on("bTyphoon"))return;drawStorms();
    toast(storms.length?`${storms.length} active storm${storms.length>1?"s":""}: ${storms.map(s=>String(s.name).replace(/^Tropical Cyclone /i,"")).join(", ")}. White = past track, red dashes = projected.`:"No active tropical cyclone is reported right now.")
  }catch(e){toast("Typhoon tracker: "+e.message)}
}
toggle("bTyphoon",v=>{loadStorms();if(v){openSheet();map.setView([15,128],4)}});
setInterval(()=>{if(on("bTyphoon")&&!document.hidden)loadStorms()},900000);

/* ---------- El Niño / La Niña ---------- */
$("bEnso").onclick=async()=>{
  openSheet();side('<h4>El Niño / La Niña</h4><div id="enso">Loading…</div>');
  try{const rows=(await api("/api/enso")).rows,box=$("enso");if(!box)return;const last=rows[rows.length-1],v=last.value;
    const state=v>=.5?["🔴 El Niño conditions","Warmer than usual central Pacific. In the Philippines this often means drier weather."]:v<=-.5?["🔵 La Niña conditions","Cooler than usual central Pacific. In the Philippines this often means wetter weather."]:["⚪ Neutral","Neither El Niño nor La Niña level."];
    const strength=Math.abs(v)>=2?"very strong":Math.abs(v)>=1.5?"strong":Math.abs(v)>=1?"moderate":Math.abs(v)>=.5?"weak":"";
    const show=rows.slice(-24),max=Math.max(1,...show.map(r=>Math.abs(r.value)));
    box.innerHTML=`<div class="row"><b style="font-size:17px">${state[0]}${strength?" ("+strength+")":""}</b><br>Index <b>${v>0?"+":""}${v.toFixed(2)}</b> for ${esc(last.season)} ${last.year}<br><small>${state[1]}</small></div>
    <div class="ensob">${show.map(r=>`<i title="${esc(r.season)} ${r.year}: ${r.value}" style="height:${Math.abs(r.value)/max*48}%;${r.value>=0?"bottom:50%":"top:50%"};background:${r.value>=.5?"#ff5a4d":r.value<=-.5?"#4d9bff":"#889"}"></i>`).map(i=>`<u>${i}</u>`).join("")}</div>
    <div class="cred" style="padding:4px 0">${esc(show[0].season)} ${show[0].year} to ${esc(last.season)} ${last.year}. Red is warm (+0.5 or more), blue is cool (-0.5 or less). Source: NOAA CPC Relative Oceanic Niño Index. An official El Niño or La Niña declaration also needs the pattern to last.</div><a href="https://www.cpc.ncep.noaa.gov/products/analysis_monitoring/enso_advisory/ensodisc.shtml" target="_blank" rel="noopener">Official NOAA advisory ↗</a>`;
  }catch(e){if($("enso"))$("enso").textContent=e.message}
};

/* ---------- airport status: weather category, wind indicator, runway, ground traffic, storms ---------- */
let notams={};try{notams=JSON.parse(store.get("notams")||"{}")}catch(e){}
function closedRunways(text){
  const out=new Set();for(const line of String(text).toUpperCase().split(/\n\s*\n|(?=\b[A-Z]\d{4}\/\d{2}\b)/)){
    for(const m of line.replace(/\s+/g," ").matchAll(/\b(?:RWY|RUNWAY) ?(\d{2}[LRC]?(?: ?\/ ?\d{2}[LRC]?)?)(?: [A-Z0-9]+){0,3}? (?:CLSD|CLOSED)\b/g))out.add(m[1].replace(/ /g,""))}
  return[...out];
}
function notamHtml(id){const n=notams[id];if(!n)return'<small>Nothing saved yet.</small>';const shut=closedRunways(n.text);
  return(shut.length?`<span class="tag" style="background:#c62828">Runway closure mentioned: ${shut.map(esc).join(", ")}</span>`:'<small>No runway closure wording found.</small>')+`<br><small>Pasted by you ${new Date(n.at).toLocaleString()}. Read the NOTAM for dates and times; partial closures may be missed.</small>`}
let watched=[];try{watched=JSON.parse(store.get("watch")||"[]")}catch(e){}
const turnTo=(a,b)=>((a-b+540)%360)-180;
async function airportStatus(ap,m){
  if(!$("apStat")||selAirport!==ap.id)return;
  let rows=[];try{rows=(await api("/api/runways?id="+encodeURIComponent(ap.k||ap.id))).runways}catch(e){}
  if(!$("apStat")||selAirport!==ap.id)return;
  const near=[...planes.values()].filter(a=>now()-a.t<120&&km([ap.lat,ap.lon],[a.lat,a.lon])<9),ground=near.filter(a=>a.ground);
  const ends=rows.flatMap(r=>[r.a,r.b].map((id,i)=>{const num_=parseInt(id,10);let hdg=num_>=1&&num_<=36?num_*10:null;
    if(r.line){const p=r.line[i?r.line.length-1:0],q=r.line[i?0:r.line.length-1];hdg=(Math.atan2((q[1]-p[1])*Math.cos(p[0]*Math.PI/180),q[0]-p[0])*180/Math.PI+360)%360}
    return{id,hdg,pair:r.a+"/"+r.b}})).filter(x=>x.id&&x.hdg!=null);
  const moving=near.filter(a=>a.trk!=null&&a.gs>40&&(a.ground||a.alt<(Number(ap.elev)||0)+2500));
  const used=[...new Set(moving.flatMap(a=>{const best=ends.map(x=>[Math.abs(turnTo(a.trk,x.hdg)),x]).sort((p,q)=>p[0]-q[0])[0];return best&&best[0]<14?[best[1].id]:[]}))];
  const windy=m&&m.wspd>2&&typeof m.wdir==="number";
  const favour=windy?ends.map(x=>({...x,head:Math.cos(turnTo(m.wdir,x.hdg)*Math.PI/180)*m.wspd,cross:Math.abs(Math.sin(turnTo(m.wdir,x.hdg)*Math.PI/180)*m.wspd)})).sort((a,b)=>b.head-a.head)[0]:null;
  const cat=m?.fltCat||m?.fltcat,ts=/TS/.test(m?.wxString||""),gale=(m?.wgst||m?.wspd||0)>=34;
  const state=!m?["#667","No current weather report"]:ts||gale?["#c62828","Severe weather at the airport"]:cat==="IFR"||cat==="LIFR"?["#ef6c00","Low visibility operations likely"]:["#2e7d32","No weather problem reported"];
  const dial=`<svg viewBox="0 0 120 120" width="112" height="112" aria-label="Wind direction"><circle cx="60" cy="60" r="52" fill="#0006" stroke="#6dffb0" stroke-width="2"/>${["N","E","S","W"].map((d,i)=>`<text x="${60+Math.sin(i*Math.PI/2)*42}" y="${64-Math.cos(i*Math.PI/2)*42}" fill="#cfe" font-size="11" text-anchor="middle">${d}</text>`).join("")}
    ${favour?`<g transform="rotate(${favour.hdg} 60 60)"><rect x="55" y="28" width="10" height="64" fill="#555" stroke="#ccc"/></g>`:""}
    ${windy?`<g transform="rotate(${m.wdir} 60 60)"><path d="M60 52L51 24h6V8h6v16h6Z" fill="#ffd23f"/></g>`:""}<text x="60" y="64" fill="#fff" font-size="12" font-weight="700" text-anchor="middle">${m?.wspd!=null?m.wspd+" kt":"—"}</text></svg>`;
  const close=(storms||[]).map(s=>{const pts=[s,...(s.points||[]).filter(p=>p.t>now())].filter(p=>p.lat!=null);return[Math.min(...pts.map(p=>km([ap.lat,ap.lon],[p.lat,p.lon]))),s.name]}).filter(x=>x[0]<600).sort((a,b)=>a[0]-b[0]);
  $("apStat").innerHTML=`<span class="tag" style="background:${state[0]}">${state[1]}</span>${close.length?`<div class="row">🌀 <b>${esc(close[0][1])}</b>: current or projected position within ${Math.round(close[0][0])} km</div>`:""}
  <div class="windrow">${dial}<div>${windy?`Wind from <b>${m.wdir}°</b><br>`:m?.wspd===0?"Calm wind<br>":"Wind direction varies or not reported<br>"}${favour?`Into-wind runway: <b>${esc(favour.id)}</b><br><small>headwind ${Math.round(favour.head)} kt · crosswind ${Math.round(favour.cross)} kt (estimate)</small><br>`:""}${used.length?`Traffic seen using: <b>${used.map(esc).join(", ")}</b>`:"<small>No take-off or landing seen right now.</small>"}</div></div>
  <div class="row"><b>Runways:</b> ${rows.map(r=>esc(r.a+"/"+r.b)).join(" · ")||"not available"}<br><small>Closures are not loaded automatically. Get NOTAMs: ${ap.cc==="PH"?'<a href="https://ais.caap.gov.ph/home" target="_blank" rel="noopener">CAAP AIS ↗</a>':'<a href="https://notams.aim.faa.gov/notamSearch/" target="_blank" rel="noopener">FAA NOTAM search ↗</a>'}</small></div>
  <div class="row"><b>Ground traffic (${ground.length})</b><br>${ground.slice(0,15).map(a=>`<span data-hex="${esc(a.hex)}" class="chip">${val(a.cs||a.reg||a.hex)} ${a.gs>3?Math.round(a.gs)+" kt":"stopped"}</span>`).join("")||"<small>None received. Many airports have little ground coverage.</small>"}</div>
  <div class="row"><b>NOTAM monitor</b><div id="ntOut">${notamHtml(ap.id)}</div><textarea id="ntText" rows="3" style="width:100%;box-sizing:border-box" placeholder="Paste this airport's current NOTAMs from the official site">${esc(notams[ap.id]?.text||"")}</textarea><button class="wide" id="ntSave">Save and check for runway closures</button></div>
  <button class="wide" id="bSched">🕑 Scheduled flights and cancellations</button><div id="sched"></div>
  <button class="wide" id="bWatch">${watched.includes(ap.id)?"★ Watching (tap to stop)":"☆ Watch this airport (typhoon and severe weather alerts)"}</button>`;
  $("ntSave").onclick=()=>{const text=$("ntText").value.trim().slice(0,20000);if(text)notams[ap.id]={text,at:Date.now()};else delete notams[ap.id];store.set("notams",JSON.stringify(notams));$("ntOut").innerHTML=notamHtml(ap.id);
    const shut=closedRunways(text);if(shut.length)tell("n"+ap.id+shut,"Runway closure in NOTAM at "+(ap.iata||ap.id),"Runway "+shut.join(", ")+". Check the dates in the NOTAM.")};
  $("bSched").onclick=async()=>{const box=$("sched");box.textContent="Loading…";
    try{const j=await api("/api/schedule?icao="+encodeURIComponent(ap.id));if(!box.isConnected)return;
      if(!j.available){box.textContent="Not set up yet. The site owner must add an AERODATABOX_KEY in Render.";return}
      const part=(title,l)=>{const bad=f=>/cancel|divert/i.test(f.status||""),sorted=[...l.filter(bad),...l.filter(f=>!bad(f))];return`<h4>${title}</h4>`+(sorted.slice(0,40).map(f=>`<div class="row"${bad(f)?' style="color:#ff8a80"':""}><b>${val(f.number)}</b> ${val(f.place)} · ${val(String(f.time||"").slice(11,16))}<br><small>${val(f.airline)} · ${val(f.status)}</small></div>`).join("")||"<p>None listed.</p>")};
      box.innerHTML=part("Departures",j.departures)+part("Arrivals",j.arrivals)+'<div class="cred" style="padding:0">Source: AeroDataBox. Updated at most every 3 hours. Confirm with the airline.</div>'}
    catch(e){if(box.isConnected)box.textContent=e.message}};
  $("bWatch").onclick=()=>{watched=watched.includes(ap.id)?watched.filter(x=>x!==ap.id):[...watched,ap.id].slice(-6);store.set("watch",JSON.stringify(watched));if(watched.includes(ap.id)){allowNotify();smart.weather=true;store.set("smart",JSON.stringify(smart))}airportStatus(ap,m);smartSlow()};
  if(!stormsAt)fetchStorms().then(()=>{if(storms.length)airportStatus(ap,m)}).catch(()=>{stormsAt=Date.now()});
}

/* ---------- aircraft file: identity, age and history ---------- */
let opLog={};try{opLog=JSON.parse(store.get("oplog")||"{}")}catch(e){}
function noteOperator(hex,reg,op){
  if(!hex||!reg&&!op)return[];const list=opLog[hex]||[],last=list[list.length-1];
  if(!last||reg&&last.reg&&last.reg!==reg||op&&last.op&&last.op!==op){list.push({reg,op,d:new Date().toISOString().slice(0,10)});opLog[hex]=list.slice(-8);
    const keys=Object.keys(opLog);if(keys.length>600)delete opLog[keys[0]];store.set("oplog",JSON.stringify(opLog))}
  return opLog[hex]||[];
}
function aircraftFile(hex){
  clearInterval(acarsTimer);const a=planes.get(hex)||{},ac=detail?.aircraft||{},reg_=ac.registration||a.reg,op=ac.registered_owner||a.op,year=+a.year||null,log=noteOperator(hex,reg_,op);
  const row=(k,v)=>`<div class="row"><small>${k}</small><br><b>${v}</b></div>`,q=encodeURIComponent(reg_||"");
  side(`<h4>Aircraft file · ${val(reg_||hex.toUpperCase())}</h4>${row("ICAO 24-bit address",esc(hex.toUpperCase()))}${row("Registration",val(reg_))}${row("Callsign",val(a.cs))}${row("Type",val(ac.type||a.desc||a.type)+(a.type?` (${esc(a.type)})`:""))}${row("Operator / owner",val(op))}
  <h4>Age calculator</h4><input id="ageY" type="number" min="1920" max="${new Date().getFullYear()}" value="${year||""}" placeholder="Year built" style="width:100%"><div class="row" id="ageOut"></div>
  <h4>Changes seen by this app</h4>${log.map(x=>`<div class="row">${esc(x.d)}: ${val(x.reg)} · ${val(x.op)}</div>`).join("")||"<p>Nothing recorded.</p>"}<div class="cred" style="padding:0 0 8px">Only changes noticed on this device since version 22.</div>
  ${reg_?`<h4>History on other sites</h4><a href="https://www.planespotters.net/search?q=${q}" target="_blank" rel="noopener">Planespotters: registration, delivery and operator history ↗</a><br><a href="https://www.jetphotos.com/registration/${q}" target="_blank" rel="noopener">JetPhotos: photos over the years ↗</a>`:""}
  <h4>Official-style records</h4>${reg_?'<button class="wide" id="bRec">First flight, delivery, status and past registrations</button><div id="recBox"></div>':"<p>Needs a registration.</p>"}`);
  if($("bRec"))$("bRec").onclick=async()=>{const box=$("recBox");box.textContent="Loading…";
    try{const j=await api("/api/aircraft?reg="+q);if(!box.isConnected)return;
      if(!j.available){box.textContent="Not set up yet. The site owner must add an AERODATABOX_KEY in Render.";return}
      box.innerHTML=j.records.map(r=>`<div class="row"><b>${val(r.reg)}</b> · ${r.active===false?"Retired or not active":r.active?"Active":"Status unknown"}<br>${val(r.airlineName)} · ${val(r.typeName)}<br><small>Serial ${val(r.serial)} · Rolled out ${val(r.rolloutDate)}<br>First flight ${val(r.firstFlightDate)} · Delivered ${val(r.deliveryDate)}<br>Registered ${val(r.registrationDate)}</small></div>`).join("")+'<div class="cred" style="padding:0">Source: AeroDataBox. Records can be incomplete.</div>'||"No record found."}
    catch(e){if(box.isConnected)box.textContent=e.message}};
  const age=()=>{const y=+$("ageY").value,n=new Date().getFullYear();$("ageOut").textContent=y>=1920&&y<=n?`About ${n-y} year${n-y===1?"":"s"} old (built ${y})`:"Enter the year built."};$("ageY").oninput=age;age();
}

/* ---------- aircraft database: live lists ---------- */
const RARE=new Set("A388 B748 B74S A124 AN12 AN22 IL76 IL96 T154 C5M B52 A3ST A337 BLCF MD11 DC10 L101 CONC DC3 U2 E3TF B2 AN26 YK42".split(" "));
const isVip=a=>/^(SAM\d|AF1\b|AF2\b|EXEC[12]F|VENUS)/.test(a.cs||"")||/government|presiden|royal flight|state of |ministry|police|coast guard/i.test(a.op||"");
const DB=[["mil","Military",a=>isMil(a)],["gov","Government / VIP",isVip],["special","Special interest",a=>a.special],["rare","Rare types",a=>RARE.has(a.type)],["cargo","Cargo operators",a=>CARGO.has(airlineCode(a))],["fleet","Airline fleets",a=>!!airlineCode(a)&&!isMil(a)]];
let dbTab="mil",dbFind="";
function renderDb(){
  if(!$("dbList"))return;const test=DB.find(d=>d[0]===dbTab)[2],q=dbFind.toUpperCase();
  const list=[...planes.values()].filter(a=>now()-a.t<300&&test(a)&&(!q||[a.cs,a.reg,a.type,a.op,airlines.get(airlineCode(a))?.name,airlineCode(a)].join(" ").toUpperCase().includes(q)));
  const groups=new Map();for(const a of list){const c=airlineCode(a),g=dbTab==="fleet"||dbTab==="cargo"?airlines.get(c)?.name||c||"Other":a.type||"Unknown type";if(!groups.has(g))groups.set(g,[]);groups.get(g).push(a)}
  let n=0;$("dbList").innerHTML=`<div class="cred" style="padding:4px 0">${list.length} aircraft seen now</div>`+[...groups].sort((a,b)=>b[1].length-a[1].length).map(([g,l])=>n>150?"":`<h4>${esc(g)} (${l.length})</h4>`+l.slice(0,dbTab==="fleet"&&!q?4:40).map(a=>(n++,`<div class="row" data-db="${esc(a.hex)}"><b>${val(a.reg||a.cs||a.hex.toUpperCase())}</b> ${val(a.type)} · ${val(a.cs)}</div>`)).join("")).join("");
}
function showDb(){
  side(`<h4>Aircraft database (live)</h4><div class="chips">${DB.map(d=>`<button data-dbt="${d[0]}" class="${d[0]===dbTab?"on":""}">${d[1]}</button>`).join("")}</div><input id="dbQ" placeholder="Search airline, registration or type" value="${esc(dbFind)}" style="width:100%"><div id="dbList"></div><div class="cred" style="padding:8px 0">Lists show aircraft the app is receiving now, not a full register. Military and special flags come from the community database; government and VIP are estimates. Zoom around the map to load more.</div>`);
  $("dbQ").oninput=()=>{dbFind=$("dbQ").value;renderDb()};renderDb();if(dbTab==="mil")loadMil().then(renderDb);
}
$("bDb").onclick=()=>{openSheet();showDb()};
$("side").addEventListener("click",e=>{
  const t=e.target.closest("[data-dbt]");if(t){dbTab=t.dataset.dbt;return showDb()}
  const r=e.target.closest("[data-db]"),a=r&&planes.get(r.dataset.db);if(a){$("side").classList.add("hide");map.setView([a.lat,a.lon],Math.max(map.getZoom(),8));selectPlane(a)}
});

/* ---------- smart alerts ---------- */
const SMART=[["emg","Emergency squawk (7500, 7600, 7700) among loaded aircraft"],["rare","Rare aircraft in the area on screen"],["fresh","Aircraft this phone has never seen, in the area on screen"],["unusual","Unusual activity: circling or very fast descent on screen"],["divert","Possible diversion of the flight you selected or track"],["weather","Typhoon or severe weather at watched airports"],["cancel","Cancelled flights at watched airports (needs AERODATABOX_KEY)"]];
let smart={};try{smart=JSON.parse(store.get("smart")||"{}")}catch(e){}
let known=new Set();try{known=new Set(JSON.parse(store.get("known")||"[]"))}catch(e){}
const told=new Map(),turns=new Map(),flew=new Set();
function tell(key,title,msg,hex){
  if(Date.now()-(told.get(key)||0)<36e5)return;told.set(key,Date.now());
  alertLog.unshift({t:new Date().toLocaleTimeString(),rule:title,msg,hex:hex||""});alertLog=alertLog.slice(0,30);toast("🔔 "+title+": "+msg);notify("🔔 "+title,msg,key);
}
const onScreen=a=>{const p=project(a.lat,a.lon);return p.x>=0&&p.y>=0&&p.x<=innerWidth&&p.y<=innerHeight};
function smartLive(){
  if(playback)return;const t=now(),fresh=[];
  for(const a of planes.values()){if(t-a.t>120)continue;const name=a.cs||a.reg||a.hex.toUpperCase(),here=onScreen(a);
    if(smart.emg&&isEmg(a)&&!a.ground)tell("e"+a.hex+a.sq,"Emergency squawk "+a.sq,`${name} ${a.type||""}`,a.hex);
    if(smart.rare&&here&&RARE.has(a.type))tell("r"+a.hex,"Rare aircraft",`${name} (${a.type})`,a.hex);
    if(smart.fresh&&here&&!known.has(a.hex))fresh.push(a);
    if(smart.unusual&&here&&!a.ground){
      if(a.vr<=-5500&&a.alt<35000)tell("d"+a.hex,"Very fast descent",`${name} ${Math.round(a.vr)} fpm`,a.hex);
      if(a.trk!=null&&a.alt>1500){let h=turns.get(a.hex)||[];if(!h.length||a.t>h[h.length-1][0])h.push([a.t,a.trk]);h=h.filter(x=>a.t-x[0]<600);turns.set(a.hex,h);
        let sum=0;for(let i=1;i<h.length;i++)sum+=turnTo(h[i][1],h[i-1][1]);if(Math.abs(sum)>=700)tell("c"+a.hex,"Circling aircraft",`${name} at ${a.alt} ft`,a.hex)}}
  }
  if(fresh.length){const first=!known.size;for(const a of fresh)known.add(a.hex);if(known.size>4000)known=new Set([...known].slice(-3000));store.set("known",JSON.stringify([...known]));
    if(!first)tell("f"+Math.floor(t/60),`${fresh.length} new aircraft`,fresh.slice(0,4).map(a=>a.reg||a.cs||a.hex.toUpperCase()).join(", "),fresh[0].hex)}
  if(smart.divert){const a=planes.get(tracked||selected),d=route?.destination,key=a&&a.hex+"|"+(a.cs||"");
    if(a&&d&&selected===a.hex){if(a.alt>10000)flew.add(key);
      if(flew.has(key)&&(a.ground||a.alt<4000&&a.vr<-300)&&km([d.latitude,d.longitude],[a.lat,a.lon])>150)tell("v"+key,"Possible diversion",`${a.cs||a.hex} is ${a.ground?"on the ground":"descending"} far from ${d.iata_code||d.icao_code||"its listed destination"}. The route data may also be wrong.`,a.hex)}}
}
let cancelAt=0;
async function checkCancels(){
  if(!smart.cancel||!watched.length||Date.now()-cancelAt<216e5)return;cancelAt=Date.now();
  for(const id of watched.slice(0,2))try{const j=await api("/api/schedule?icao="+encodeURIComponent(id));if(!j.available)return toast("Cancellation alerts are not set up on this site yet.");
    const bad=[...j.departures,...j.arrivals].filter(f=>/cancel/i.test(f.status||""));if(bad.length)tell("x"+id,`${bad.length} cancelled flight${bad.length>1?"s":""} at ${id}`,bad.slice(0,4).map(f=>f.number).join(", "))}catch(e){}
}
async function smartSlow(){
  checkCancels();
  if(!smart.weather||!watched.length||!airports.length)return;
  try{await fetchStorms()}catch(e){}
  for(const id of watched){const ap=airports.find(x=>x.id===id);if(!ap)continue;const code=ap.iata||ap.id;
    for(const s of storms){const d=Math.min(...[s,...(s.points||[]).filter(p=>p.t>now())].filter(p=>p.lat!=null).map(p=>km([ap.lat,ap.lon],[p.lat,p.lon])));if(d<500)tell("t"+id+s.name,"Typhoon near "+code,`${s.name}: current or projected position within ${Math.round(d)} km`)}
    try{const m=(await api("/api/weather?id="+encodeURIComponent(id))).metar[0];if(m&&(/TS/.test(m.wxString||"")||(m.wgst||m.wspd||0)>=34))tell("w"+id,"Severe weather at "+code,m.rawOb)}catch(e){}}
}
setInterval(smartLive,10000);setInterval(smartSlow,600000);setTimeout(smartSlow,20000);
function smartHtml(){return`<h4 style="margin-top:12px">Smart alerts</h4>${SMART.map(([k,t])=>`<label class="check"><input type="checkbox" data-smart="${k}"${smart[k]?" checked":""}> ${t}</label>`).join("")}<div class="cred" style="padding:4px 0">Watched airports: ${watched.map(esc).join(", ")||"none (open an airport and tap Watch)"}. Alerts work only while the app is open. Runway closures are only detected from NOTAMs you paste on an airport.</div>`}
$("side").addEventListener("change",e=>{const k=e.target.dataset?.smart;if(!k)return;smart[k]=e.target.checked;store.set("smart",JSON.stringify(smart));if(e.target.checked){allowNotify();k==="weather"?smartSlow():smartLive()}});

/* ---------- screen layout: bottom bar, floating buttons and map controls ---------- */
{const dock=$("dock"),flights=$("more").querySelectorAll(".mgrid")[1];
 flights.prepend($("bCharts"));dock.append($("bLayers"),$("bWeather"),$("bFilter"),$("bAlerts"),$("bPlay"));
 for(const[id,name]of[["bMore","More"],["bMe","Locate"]]){const b=$(id);document.body.append(b);b.classList.add("float");b.setAttribute("aria-label",name)}
 for(const id of["bAlerts","bPlay"])$(id).addEventListener("click",()=>{if(id==="bPlay")openSheet()},true);
 $("tAr").onclick=()=>{openSheet();$("bAr").click()};$("tUser").onclick=()=>$("collection").classList.contains("hide")?$("bCollect").click():openSheet();
 $("ctl").onclick=e=>{const v=e.target.closest("[data-ctl]")?.dataset.ctl;if(!v)return;
   if(v==="in")map.zoomIn();else if(v==="out")map.zoomOut();else{const[x,y]=v.split(",").map(Number);follow=false;map.panBy([x*innerWidth/3,y*innerHeight/4])}};}

/* ---------- live loop ---------- */
async function loadWorld(){
  if(playback||document.hidden)return;
  try{const j=await api("/api/world");merge(j.ac);errors.world=j.error?"OpenSky: "+j.error:null;draw()}
  catch(e){errors.world=e.message}
}
let busy=false;
async function tick(){
  if(busy||playback||document.hidden)return;busy=true;
  try{
    let c=map.getCenter().wrap(),dist;
    if(map.getZoom()>=6){const b=map.getBounds();dist=Math.min(250,Math.ceil(map.distance(b.getCenter(),b.getNorthEast())/1852))}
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
api("/api/airports").then(j=>{airports=j.sort((a,b)=>(b.atc*4+b.size)-(a.atc*4+a.size));if(showAtc)atcLayer.addTo(map).redraw();draw()}).catch(e=>{errors.ap="Airports: "+e.message});
loadWorld().then(async()=>{await tick();
  const h=location.hash.slice(1);
  if(/^[0-9a-f]{6}$/.test(h)){if(!planes.get(h)){try{merge((await api("/api/find?q="+h)).ac)}catch(e){}}
    const a=planes.get(h);if(a){map.setView([a.lat,a.lon],8);$("panel").classList.remove("hide");selectPlane(a)}}
});
</script></body></html>
'''


if __name__ == "__main__":
    main()
