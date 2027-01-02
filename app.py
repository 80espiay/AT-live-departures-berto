import csv
import datetime as dt
import io
import json
import os
import shutil
import subprocess
import tempfile
import urllib.request
import zipfile
from zoneinfo import ZoneInfo

import threading
import time

from flask import Flask, jsonify, render_template, request


#use %env if running this on jupyter, use os.environ if running this in a python app for testing
#%env AT_API_KEY = "[INSERT API KEY HERE]"
#%env RT_TRIP_UPDATES_URL = "https://api.at.govt.nz/realtime/legacy/tripupdates"
#os.environ["AT_API_KEY"] = "[INSERT API KEY HERE]"

# Default the GTFS-RT URL if unset; systemd supplies AT_API_KEY from /etc/at-board.env.
os.environ.setdefault(
    "RT_TRIP_UPDATES_URL", "https://api.at.govt.nz/realtime/legacy/tripupdates"
)


STOP_CODE_TARGET = "7445"
#useful bus stop numbers:
#- 7445: WQ-bound, home
#- 7438: GI-bound, home
#- 7401: WQ-bound, Newmarket Station
#- 7400: GI-bound, Newmarket Station
#- 7021: GI-bound, Te Wai Horotiu Station
#- 1061: GI-bound, Wynyard Quarter

# Relative path resolves against Gunicorn/systemd WorkingDirectory (/opt/at-board).
CACHE_DIR = "gtfs_cache"
GTFS_ZIP_URL = "https://gtfs.at.govt.nz/gtfs.zip"
GTFS_ZIP_PATH = os.path.join(CACHE_DIR, "gtfs.zip")


# Strip accidental quotes/whitespace from env files; enforce HTTPS for RT requests.
# set AT_API_KEY in your environment for live GTFS-RT Trip Updates.
# Check https://dev-portal.at.govt.nz/ for current endpoint paths and headers.
AT_API_KEY = os.environ.get("AT_API_KEY", "").strip().strip('"').strip("'")
_raw_rt_url = os.environ.get(
    "AT_RT_TRIP_UPDATES_URL",
    "https://api.at.govt.nz/realtime/legacy/tripupdates",
).strip()
if _raw_rt_url.startswith("http://"):
    _raw_rt_url = "https://" + _raw_rt_url[len("http://") :]
RT_TRIP_UPDATES_URL = _raw_rt_url

# Use IANA zoneinfo rather than fixed UTC+12/+13 offsets so NZ daylight saving stays accurate.
NZ_TZ = ZoneInfo("Pacific/Auckland")

# Memoized stop lookups keyed by gtfs.zip mtime_ns so reloads only happen on zip swaps.
_STOPS_CACHE_LOCK = threading.Lock()
_STOPS_CACHE: dict[str, object] = {"mtime_ns": None, "by_code": {}, "by_id": {}}

# Network-wide GTFS-RT cache (30s TTL) to stay well under AT API rate limits across workers.
_RT_CACHE_LOCK = threading.Lock()
_RT_CACHE: dict[str, object] = {"expires_at": 0.0, "data": ({}, set())}


# Memoized GTFS schedule tables keyed by gtfs.zip mtime_ns so polls don't re-scan stop_times.txt.
_SCHEDULE_CACHE_LOCK = threading.Lock()
_SCHEDULE_CACHE: dict[str, object] = {
    "mtime_ns": None,
    "routes": {},
    "trips": {},
    "calendar_rows": [],
    "calendar_dates_rows": [],
    "stop_times_by_stop_id": {},
}


# Track the latest mtime_ns already warmed or in-flight so polls don't spawn duplicate threads.
_WARMUP_LOCK = threading.Lock()
_WARMING_MTIME_NS: int | None = None
_WARMED_MTIME_NS: int | None = None


# ---------------------------------------------------------------------------
# Static GTFS & zipfile helpers
# ---------------------------------------------------------------------------
def ensure_gtfs_zip(max_age_hours: int = 24) -> str:
    """Download/reuse the cached GTFS static zip using an atomic temp-file swap."""
    os.makedirs(CACHE_DIR, exist_ok=True)
    cache_exists = os.path.exists(GTFS_ZIP_PATH)

    if cache_exists:
        age = dt.datetime.now().timestamp() - os.path.getmtime(GTFS_ZIP_PATH)
        if age <= max_age_hours * 3600:
            return GTFS_ZIP_PATH

    req = urllib.request.Request(
        GTFS_ZIP_URL, headers={"User-Agent": "auckland-departures-script/1.0"}
    )

    tmp_path: str | None = None
    try:
        # Stage in CACHE_DIR (same filesystem) so os.replace() is atomic and avoids half-written zips.
        with tempfile.NamedTemporaryFile(
            mode="wb",
            dir=CACHE_DIR,
            prefix=".gtfs_",
            suffix=".tmp",
            delete=False,
        ) as tmp_file:
            tmp_path = tmp_file.name
            with urllib.request.urlopen(req, timeout=60) as resp:
                while True:
                    chunk = resp.read(1024 * 256)
                    if not chunk:
                        break
                    tmp_file.write(chunk)
            tmp_file.flush()
            os.fsync(tmp_file.fileno())

        # Verify every archive entry before swapping out the serving copy.
        with zipfile.ZipFile(tmp_path, "r") as zf:
            if zf.testzip() is not None:
                raise zipfile.BadZipFile("Corrupt entry inside GTFS zip.")

        os.replace(tmp_path, GTFS_ZIP_PATH)
        tmp_path = None
    except Exception as exc:
        if tmp_path and os.path.exists(tmp_path):
            try:
                os.remove(tmp_path)
            except OSError:
                pass
        # Fall back to the existing zip if present so transient AT downloads don't take down the board.        
        if cache_exists:
            print(f"[warn] GTFS refresh failed ({exc}); reusing cached {GTFS_ZIP_PATH}.")
            return GTFS_ZIP_PATH
        raise
    finally:
        if tmp_path and os.path.exists(tmp_path):
            try:
                os.remove(tmp_path)
            except OSError:
                pass

    return GTFS_ZIP_PATH


def read_csv_from_zip(zf: zipfile.ZipFile, filename: str) -> list[dict[str, str]]:
    """Read a UTF-8 (BOM-safe) CSV from an open GTFS zip into row dicts."""
    with zf.open(filename) as raw:
        text = io.TextIOWrapper(raw, encoding="utf-8-sig", newline="")
        return list(csv.DictReader(text))


def get_valid_stops(zip_path: str) -> tuple[dict[str, list[dict[str, str]]], dict[str, dict[str, str]]]:
    """Return cached (by_code, by_id) stop lookups, invalidated by zip mtime."""
    mtime_ns = os.stat(zip_path).st_mtime_ns
    with _STOPS_CACHE_LOCK:
        if _STOPS_CACHE["mtime_ns"] == mtime_ns:
            return _STOPS_CACHE["by_code"], _STOPS_CACHE["by_id"]

    by_code: dict[str, list[dict[str, str]]] = {}
    by_id: dict[str, dict[str, str]] = {}
    with zipfile.ZipFile(zip_path, "r") as zf:
        for s in read_csv_from_zip(zf, "stops.txt"):
            # Filter out parent stations (1) and entrances/exits (2) which don't have direct boarding times.
            if s.get("location_type") in {"1", "2"}:
                continue
            stop_id = s.get("stop_id", "").strip()
            stop_code = s.get("stop_code", "").strip()
            if stop_id:
                by_id[stop_id] = s
            if stop_code:
                by_code.setdefault(stop_code, []).append(s)

    with _STOPS_CACHE_LOCK:
        _STOPS_CACHE.update({"mtime_ns": mtime_ns, "by_code": by_code, "by_id": by_id})
    return by_code, by_id


def get_schedule_index(zip_path: str) -> dict[str, object]:
    """Return cached GTFS schedule tables and stop_times grouped by stop_id."""
    mtime_ns = os.stat(zip_path).st_mtime_ns
    with _SCHEDULE_CACHE_LOCK:
        # Reuse the in-memory index until gtfs.zip is atomically replaced on disk.
        if _SCHEDULE_CACHE["mtime_ns"] == mtime_ns:
            return _SCHEDULE_CACHE

    stop_times_by_stop_id: dict[str, list[dict[str, str]]] = {}
    with zipfile.ZipFile(zip_path, "r") as zf:
        routes = {r["route_id"]: r for r in read_csv_from_zip(zf, "routes.txt")}
        trips = {t["trip_id"]: t for t in read_csv_from_zip(zf, "trips.txt")}
        calendar_rows = (
            read_csv_from_zip(zf, "calendar.txt") if "calendar.txt" in zf.namelist() else []
        )
        calendar_dates_rows = (
            read_csv_from_zip(zf, "calendar_dates.txt")
            if "calendar_dates.txt" in zf.namelist()
            else []
        )
        # Stream once and bucket by stop_id so lookups in /api/departures are O(1).
        with zf.open("stop_times.txt") as raw:
            for row in csv.DictReader(io.TextIOWrapper(raw, encoding="utf-8-sig", newline="")):
                stop_id = row.get("stop_id", "").strip()
                if stop_id:
                    stop_times_by_stop_id.setdefault(stop_id, []).append(row)

    with _SCHEDULE_CACHE_LOCK:
        _SCHEDULE_CACHE.update({
            "mtime_ns": mtime_ns,
            "routes": routes,
            "trips": trips,
            "calendar_rows": calendar_rows,
            "calendar_dates_rows": calendar_dates_rows,
            "stop_times_by_stop_id": stop_times_by_stop_id,
        })
        return _SCHEDULE_CACHE

def _warm_schedule_index(zip_path: str, mtime_ns: int) -> None:
    """Build the stop_times schedule index off the request path."""
    global _WARMING_MTIME_NS, _WARMED_MTIME_NS
    try:
        get_schedule_index(zip_path)
        with _WARMUP_LOCK:
            _WARMED_MTIME_NS = mtime_ns
    except Exception as exc:
        print(f"[warn] Schedule pre-warm failed ({exc}); falling back to on-demand load.")
    finally:
        with _WARMUP_LOCK:
            if _WARMING_MTIME_NS == mtime_ns:
                _WARMING_MTIME_NS = None


def schedule_warmup_if_needed(zip_path: str) -> None:
    """Start a single background warm-up when gtfs.zip changes."""
    global _WARMING_MTIME_NS
    mtime_ns = os.stat(zip_path).st_mtime_ns
    with _SCHEDULE_CACHE_LOCK:
        if _SCHEDULE_CACHE["mtime_ns"] == mtime_ns:
            return

    with _WARMUP_LOCK:
        if _WARMED_MTIME_NS == mtime_ns or _WARMING_MTIME_NS == mtime_ns:
            return
        _WARMING_MTIME_NS = mtime_ns

    # Daemon thread lets Gunicorn workers exit cleanly on reload/shutdown.
    threading.Thread(
        target=_warm_schedule_index,
        args=(zip_path, mtime_ns),
        name="gtfs-schedule-warmup",
        daemon=True,
    ).start()

# ---------------------------------------------------------------------------
# Schedule & NZ time math helpers
# ---------------------------------------------------------------------------

def active_service_ids(
    calendar_rows: list[dict[str, str]],
    calendar_dates_rows: list[dict[str, str]],
    target_date: dt.date,
) -> set[str]:
    """Compute active GTFS service_ids for target_date including calendar exceptions."""
    ymd = target_date.strftime("%Y%m%d")
    weekday_cols = [
        "monday",
        "tuesday",
        "wednesday",
        "thursday",
        "friday",
        "saturday",
        "sunday",
    ]
    day_col = weekday_cols[target_date.weekday()]
    active: set[str] = set()

    # Baseline weekly service from calendar.txt.
    for row in calendar_rows:
        if row["start_date"] <= ymd <= row["end_date"] and row.get(day_col) == "1":
            active.add(row["service_id"])

    # Apply holiday/special overrides (1 = added service, 2 = removed service).
    for row in calendar_dates_rows:
        if row["date"] == ymd:
            exc = row.get("exception_type")
            if exc == "1":
                active.add(row["service_id"])
            elif exc == "2":
                active.discard(row["service_id"])
    return active


def gtfs_time_to_seconds(t: str) -> int:
    """Parse GTFS HH:MM:SS (including >=24h overnight trips) into seconds."""
    parts = t.strip().split(":")
    h, m, s = int(parts[0]), int(parts[1]), int(parts[2])
    return h * 3600 + m * 60 + s



def service_day_midnight(service_date: dt.date) -> dt.datetime:
    """Return timezone-aware Pacific/Auckland midnight for a GTFS service date."""
    return dt.datetime.combine(service_date, dt.time.min, tzinfo=NZ_TZ)


def format_seconds_as_nz_time(seconds_since_midnight: int, service_date: dt.date) -> str:
    """Format GTFS seconds-from-midnight as HH:MM in Pacific/Auckland time."""
    base_midnight = dt.datetime(
        service_date.year,
        service_date.month,
        service_date.day,
        tzinfo=NZ_TZ,
    )
    departure_dt = base_midnight + dt.timedelta(seconds=seconds_since_midnight)
    return departure_dt.strftime("%H:%M")


# ---------------------------------------------------------------------------
# Realtime GTFS-RT fetch & TTL cache
# ---------------------------------------------------------------------------

def fetch_realtime_updates(
    stop_ids: set[str] | None = None,
    timeout: int = 30,
) -> tuple[dict[tuple[str, str], int], set[tuple[str, str]]]:
    """Fetch AT GTFS-RT trip updates via curl; returns (delays, canceled)."""
    if not AT_API_KEY:
        return {}, set()

    # Uses curl for reliable compressed HTTP/TLS handling; redact key in any error logs.
    curl_bin = shutil.which("curl")
    if not curl_bin:
        print("[warn] curl not found; showing scheduled times.")
        return {}, set()

    target_stops = set(stop_ids) if stop_ids else None

    cmd = [
        curl_bin,
        "-fsSL",
        "--compressed",
        "--connect-timeout",
        "10",
        "--max-time",
        str(timeout),
        "-H",
        f"Ocp-Apim-Subscription-Key: {AT_API_KEY}",
        "-H",
        "Accept: application/json",
        RT_TRIP_UPDATES_URL,
    ]

    try:
        proc = subprocess.run(
            cmd,
            capture_output=True,
            text=True,
            check=True,
        )
        payload = json.loads(proc.stdout)
    except Exception as exc:
        msg = str(exc).replace(AT_API_KEY, "***")
        print(f"[warn] Realtime lookup failed ({msg}); showing scheduled times.")
        return {}, set()

    delays: dict[tuple[str, str], int] = {}
    canceled: set[tuple[str, str]] = set()

    for entity in payload.get("entity", []):
        tu = entity.get("trip_update") or {}
        trip = tu.get("trip") or {}
        trip_id = trip.get("trip_id")
        if not trip_id:
            continue

        trip_canceled = trip.get("schedule_relationship") == "CANCELED"

        for stu in tu.get("stop_time_update", []):
            stop_id = stu.get("stop_id")
            if not stop_id or (target_stops is not None and stop_id not in target_stops):
                continue

            if trip_canceled or stu.get("schedule_relationship") == "CANCELED":
                canceled.add((trip_id, stop_id))
                continue

            # Departure delay is preferred for boarding boards; arrival is the fallback.
            dep = stu.get("departure") or {}
            arr = stu.get("arrival") or {}
            delay_val = dep.get("delay") if "delay" in dep else arr.get("delay")
            if delay_val is not None:
                delays[(trip_id, stop_id)] = int(delay_val)

    return delays, canceled



def get_cached_realtime(stop_ids: set[str] | None = None, ttl_seconds: int = 30):
    """Return cached GTFS-RT (delays, canceled) within TTL, else refresh once."""
    # Monotonic clock avoids TTL jumps when NTP adjusts wall-clock time on Debian.
    now = time.monotonic()
    with _RT_CACHE_LOCK:
        if now < _RT_CACHE["expires_at"]:
            return _RT_CACHE["data"]

    fresh = fetch_realtime_updates(stop_ids=stop_ids)
    with _RT_CACHE_LOCK:
        _RT_CACHE["data"] = fresh
        _RT_CACHE["expires_at"] = time.monotonic() + ttl_seconds
    return fresh




# ---------------------------------------------------------------------------
# CLI smoke-test helper
# ---------------------------------------------------------------------------

def main(limit: int = 15, window_hours: int = 4) -> None:
    """Print upcoming departures for STOP_CODE_TARGET to stdout (CLI debugging).
    
    Pulls up to [limit] entries up to [window_hours] hours from now"""
    

    #small misc delay
    time.sleep(0.2)

    zip_path = ensure_gtfs_zip()
    now_nz = dt.datetime.now(NZ_TZ)
    window_start = now_nz - dt.timedelta(seconds=60)
    window_end = now_nz + dt.timedelta(hours=window_hours)

    with zipfile.ZipFile(zip_path, "r") as zf:
        stops = read_csv_from_zip(zf, "stops.txt")
        routes = {r["route_id"]: r for r in read_csv_from_zip(zf, "routes.txt")}
        trips = {t["trip_id"]: t for t in read_csv_from_zip(zf, "trips.txt")}
        calendar_rows = (
            read_csv_from_zip(zf, "calendar.txt")
            if "calendar.txt" in zf.namelist()
            else []
        )
        calendar_dates_rows = (
            read_csv_from_zip(zf, "calendar_dates.txt")
            if "calendar_dates.txt" in zf.namelist()
            else []
        )

        # Exclude stations (1) and entrances/exits (2) to avoid ID collisions.
        matched_stops = [
            s
            for s in stops
            if s.get("location_type") not in {"1", "2"}
            and (s.get("stop_code") == STOP_CODE_TARGET or s.get("stop_id") == STOP_CODE_TARGET)
        ]
        if not matched_stops:
            print(f"Stop {STOP_CODE_TARGET} not found in GTFS stops.txt.")
            return

        stop_ids = {s["stop_id"] for s in matched_stops}
        stop_label = matched_stops[0].get("stop_name", f"Stop {STOP_CODE_TARGET}")

        # Include yesterday's service day so trips running past midnight (e.g. 25:10) match.
        candidate_dates = [now_nz.date() - dt.timedelta(days=1), now_nz.date()]
        services_by_date = {
            d: active_service_ids(calendar_rows, calendar_dates_rows, d)
            for d in candidate_dates
        }
        delays, canceled = fetch_realtime_updates(stop_ids=stop_ids)

        departures: list[tuple[dt.datetime, str, str, str]] = []
        with zf.open("stop_times.txt") as raw:
            reader = csv.DictReader(io.TextIOWrapper(raw, encoding="utf-8-sig", newline=""))
            for row in reader:
                if row.get("stop_id") not in stop_ids:
                    continue
                trip = trips.get(row.get("trip_id", ""))
                if not trip:
                    continue
                dep_str = row.get("departure_time") or row.get("arrival_time")
                if not dep_str:
                    continue
                sched_sec = gtfs_time_to_seconds(dep_str)
                key = (trip["trip_id"], row["stop_id"])
                is_canceled = key in canceled
                delay_sec = 0 if is_canceled else delays.get(key, 0)

                for service_date in candidate_dates:
                    if trip.get("service_id") not in services_by_date[service_date]:
                        continue
                    est_dt = service_day_midnight(service_date) + dt.timedelta(
                        seconds=sched_sec + delay_sec
                    )
                    if window_start <= est_dt <= window_end:
                        route = routes.get(trip.get("route_id", ""), {})
                        route_short = route.get("route_short_name") or route.get("route_id", "?")
                        headsign = trip.get("trip_headsign") or route.get("route_long_name") or ""
                        status = ""
                        if is_canceled:
                            status = "CANCELLED"
                        elif AT_API_KEY and key in delays:
                            mins = round(delay_sec / 60)
                            status = "on time" if mins == 0 else f"{mins:+d} min"
                        departures.append((est_dt, route_short, headsign, status))

    departures.sort(key=lambda x: x[0])
    print(f"Upcoming departures for {stop_label} (#{STOP_CODE_TARGET}) — {now_nz:%a %d %b %Y %H:%M %Z}\n")
    if not departures:
        print("No departures found in the selected window.")
        return

    print(f"{'Time':<10} {'Route':<8} {'Destination':<36} {'Realtime'}")
    print("-" * 70)
    for est_dt, route_short, headsign, status in departures[:limit]:
        time_str = est_dt.astimezone(NZ_TZ).strftime("%I:%M %p").lstrip("0")
        print(f"{time_str:<10} {route_short:<8} {headsign[:36]:<36} {status}")




# ---------------------------------------------------------------------------
# Flask web app & JSON API routes
# ---------------------------------------------------------------------------


app = Flask(__name__)


@app.get("/")
def index():
    """Render the departures dashboard."""
    return render_template("index.html", stop_code=STOP_CODE_TARGET)


@app.get("/api/departures")
def api_departures():
    """Return upcoming departures merged with cached GTFS-RT delays/cancellations."""
    stop_code = request.args.get("stop", STOP_CODE_TARGET).strip()
    if not stop_code.isalnum() or len(stop_code) > 20:
        return jsonify({"error": "Invalid stop code format"}), 400

    zip_path = ensure_gtfs_zip()
    by_code, by_id = get_valid_stops(zip_path)
    matched_stops = by_code.get(stop_code) or ([by_id[stop_code]] if stop_code in by_id else [])
    if not matched_stops:
        return jsonify({"error": f"Stop {stop_code} not found"}), 404

    stop_ids = {s["stop_id"] for s in matched_stops}
    stop_label = matched_stops[0].get("stop_name", f"Stop {stop_code}")
    delays, canceled = get_cached_realtime()

    # Clamp query params server-side to bound CPU/memory work per request.
    # Sets max number of departures to display, and size of time window to select from
    limit = max(1, min(int(request.args.get("limit", 15)), 50))
    window_hours = max(1, min(int(request.args.get("window_hours", 4)), 12))

    now_nz = dt.datetime.now(NZ_TZ)
    today = now_nz.date()
    now_sec = now_nz.hour * 3600 + now_nz.minute * 60 + now_nz.second
    max_sec = now_sec + window_hours * 3600

    schedule = get_schedule_index(zip_path)
    routes = schedule["routes"]
    trips = schedule["trips"]
    services = active_service_ids(
        schedule["calendar_rows"],
        schedule["calendar_dates_rows"],
        today,
    )
    stop_times_by_stop_id = schedule["stop_times_by_stop_id"]

    rows = []
    # Only iterate the rows belonging to this stop's stop_id(s), not the whole network.
    for stop_id in stop_ids:
        for row in stop_times_by_stop_id.get(stop_id, ()):
            trip = trips.get(row.get("trip_id", ""))
            if not trip or trip.get("service_id") not in services:
                continue
            dep_str = row.get("departure_time") or row.get("arrival_time")
            if not dep_str:
                continue
            sched_sec = gtfs_time_to_seconds(dep_str)
            key = (trip["trip_id"], stop_id)
            is_canceled = key in canceled
            delay_sec = 0 if is_canceled else delays.get(key, 0)
            est_sec = sched_sec + delay_sec
            # Keep buses visible for 60s past departure so late boarders don't miss them.
            if now_sec - 60 <= est_sec <= max_sec:
                route = routes.get(trip.get("route_id", ""), {})
                status = "CANCELLED" if is_canceled else ""
                if not is_canceled and AT_API_KEY and key in delays:
                    mins = round(delay_sec / 60)
                    status = "on time" if mins == 0 else f"{mins:+d} min"
                rows.append({
                    "est_sec": est_sec,
                    "time": format_seconds_as_nz_time(est_sec, today),
                    "route": route.get("route_short_name") or route.get("route_id", "?"),
                    "destination": trip.get("trip_headsign") or route.get("route_long_name") or "",
                    "status": status,
                })

    rows.sort(key=lambda r: r["est_sec"])
    return jsonify({
        "stop_code": stop_code,
        "stop_name": stop_label,
        "updated_at": now_nz.isoformat(),
        "departures": rows[:limit],
    })


@app.get("/api/stops")
def api_stops():
    """Search cached GTFS stops by code, name, or ID with simple rank ordering."""
    query = request.args.get("q", "").strip().lower()
    limit = max(1, min(int(request.args.get("limit", 25)), 100))

    zip_path = ensure_gtfs_zip()
    schedule_warmup_if_needed(zip_path)
    by_code, by_id = get_valid_stops(zip_path)

    if not query:
        return jsonify({"query": "", "stops": []})

    zip_path = ensure_gtfs_zip()
    by_code, by_id = get_valid_stops(zip_path)

    # Deduplicate by stop_id in case a stop is indexed under both code and id.
    candidates: dict[str, dict[str, str]] = dict(by_id)
    for rows in by_code.values():
        for row in rows:
            sid = row.get("stop_id", "").strip()
            if sid:
                candidates[sid] = row

    # Rank exact code matches ahead of prefix and substring hits for snappy typeahead.
    scored: list[tuple[tuple[int, str, str], dict[str, str]]] = []
    for stop_id, row in candidates.items():
        code = (row.get("stop_code") or "").strip()
        name = (row.get("stop_name") or "").strip()
        code_l = code.lower()
        name_l = name.lower()
        id_l = stop_id.lower()

        if code_l == query:
            rank = 0
        elif code_l.startswith(query):
            rank = 1
        elif name_l.startswith(query):
            rank = 2
        elif query in code_l or query in name_l or query in id_l:
            rank = 3
        else:
            continue

        scored.append(((rank, code or id_l, name), row))

    scored.sort(key=lambda item: item[0])

    results = [
        {
            "stop_id": row.get("stop_id", "").strip(),
            "stop_code": (row.get("stop_code") or "").strip(),
            "stop_name": (row.get("stop_name") or "").strip(),
            "zone_id": (row.get("zone_id") or "").strip(),
        }
        for _, row in scored[:limit]
    ]

    return jsonify({
        "query": query,
        "count": len(results),
        "stops": results,
    })

@app.get("/healthz")
def healthz():
    """Return lightweight cache and configuration status for uptime/deploy checks."""
    now_mono = time.monotonic()

    # Check the on-disk GTFS archive without forcing a download.
    zip_exists = os.path.exists(GTFS_ZIP_PATH)
    gtfs_mtime_ns = os.stat(GTFS_ZIP_PATH).st_mtime_ns if zip_exists else None

    # Read schedule cache and background warm-up state under their existing locks.
    with _SCHEDULE_CACHE_LOCK:
        cached_mtime_ns = _SCHEDULE_CACHE.get("mtime_ns")
        stop_index_count = len(_SCHEDULE_CACHE.get("stop_times_by_stop_id") or {})

    with _WARMUP_LOCK:
        warming_mtime_ns = _WARMING_MTIME_NS
        warmed_mtime_ns = _WARMED_MTIME_NS

    if gtfs_mtime_ns is None:
        schedule_status = "missing_zip"
    elif cached_mtime_ns == gtfs_mtime_ns:
        schedule_status = "ready"
    elif warming_mtime_ns == gtfs_mtime_ns:
        schedule_status = "warming"
    else:
        schedule_status = "cold"

    # Compute remaining TTL from the 30-second realtime cache without hitting AT's API.
    with _RT_CACHE_LOCK:
        expires_at = float(_RT_CACHE.get("expires_at") or 0.0)
        delays, canceled = _RT_CACHE.get("data") or ({}, set())
        has_rt_data = bool(delays or canceled)
        remaining = max(0.0, expires_at - now_mono)
        ttl_remaining_sec = round(remaining, 1)
        age_sec = round(max(0.0, 30.0 - remaining), 1) if expires_at > now_mono else None

    # Return 200 for live/warming/cold-but-present; 503 only if the archive is missing.
    http_status = 200 if zip_exists else 503
    return jsonify({
        "ok": zip_exists,
        "at_api_key_set": bool(AT_API_KEY),
        "gtfs": {
            "exists": zip_exists,
            "mtime_ns": gtfs_mtime_ns,
        },
        "schedule_cache": {
            "status": schedule_status,
            "cached_mtime_ns": cached_mtime_ns,
            "in_sync": gtfs_mtime_ns is not None and cached_mtime_ns == gtfs_mtime_ns,
            "indexed_stops": stop_index_count,
            "warming_mtime_ns": warming_mtime_ns,
            "warmed_mtime_ns": warmed_mtime_ns,
        },
        "realtime_cache": {
            "has_data": has_rt_data,
            "age_sec": round(age_sec, 1) if age_sec is not None else None,
            "ttl_remaining_sec": ttl_remaining_sec,
        },
    }), http_status


if __name__ == "__main__":
    # Keep debug off by default; opt in explicitly for local troubleshooting.
    debug_enabled = os.environ.get("FLASK_DEBUG", "").lower() in {"1", "true", "yes"}
    app.run(host="127.0.0.1", port=5000, debug=debug_enabled)
    