"""Koulubussi LIVE: direct Oravamäki -> Taavinkylä GTFS + GTFS-RT service."""
import csv
import io
import logging
import os
import sqlite3
import shutil
import tempfile
import threading
import time
import zipfile
from datetime import datetime, timedelta, time as dt_time
from pathlib import Path
from zoneinfo import ZoneInfo

import requests
from flask import Flask, jsonify, send_from_directory
from google.transit import gtfs_realtime_pb2

TZ = ZoneInfo("Europe/Helsinki")
GTFS_URL = os.getenv("GTFS_URL", "https://infopalvelut.storage.hsldev.com/gtfs/hsl.zip")
RT_URL = os.getenv("GTFS_RT_URL", "https://realtime.hsl.fi/realtime/trip-updates/v2/hsl")
DB = Path(os.getenv("GTFS_DB", "/tmp/koulubussi-tapiola.sqlite3"))
SEED_DB = Path(__file__).resolve().parent / "seed.sqlite3"
ORIGIN = os.getenv("ORIGIN_STOP_NAME", "Oravamäki")
DESTINATION = "Tapiola"
REFRESH_INTERVAL = 15
MAX_RT_AGE = 120

app = Flask(__name__, static_folder="static", static_url_path="")
log = logging.getLogger("koulubussi")
state_lock = threading.Lock()
rt_state = {"updates": {}, "fetched": None, "feed_timestamp": None, "error": None}
gtfs_state = {"error": None, "loading": True, "updated": None}


def as_seconds(value):
    try:
        h, m, s = map(int, value.split(":"))
        return h * 3600 + m * 60 + s
    except (ValueError, AttributeError):
        return None


def read_csv(zf, name):
    if name not in zf.namelist():
        return iter(())
    def iterator():
        with zf.open(name) as stream:
            yield from csv.DictReader(io.TextIOWrapper(stream, encoding="utf-8-sig", newline=""))
    return iterator()


def build_database_from_zip(zip_path, db_path, origin=ORIGIN, destination=DESTINATION):
    """Store only stop-times used by the school route, avoiding a huge SQLite database."""
    db_path = Path(db_path)
    db_path.parent.mkdir(parents=True, exist_ok=True)
    with zipfile.ZipFile(zip_path) as zf:
        stops = {}
        for row in read_csv(zf, "stops.txt"):
            if row.get("stop_name", "").casefold() == origin.casefold():
                stops[row["stop_id"]] = {"name": row["stop_name"], "code": row.get("stop_code", "")}
        origins = {k for k, v in stops.items() if v["name"].casefold() == origin.casefold()}
        destinations = {k for k, v in stops.items() if v["name"].casefold() == destination.casefold()}
        if not origins:
            raise ValueError(f"Pysäkkiä ei löytynyt HSL:n aineistosta: {origin} tai {destination}.")

        all_stop_times = {}
        for row in read_csv(zf, "stop_times.txt"):
            stop_id = row["stop_id"]
            if stop_id in stops:
                trip_id = row["trip_id"]
                seq = int(row.get("stop_sequence") or 0)
                all_stop_times.setdefault(trip_id, []).append({
                    "stop_id": stop_id, "seq": seq,
                    "departure": row.get("departure_time", ""),
                    "arrival": row.get("arrival_time", ""),
                    "pickup": row.get("pickup_type", "0"),
                    "dropoff": row.get("drop_off_type", "0"),
                })
        candidate_pairs = []
        for trip_id, values in all_stop_times.items():
            for first in values:
                if first["stop_id"] not in origins or first["pickup"] == "1":
                    continue
                if as_seconds(first["departure"]) is not None:
                    candidate_pairs.append((trip_id, first, first))
        if not candidate_pairs:
            raise ValueError("Oravamäen pysäkiltä ei löydy bussivuoroja.")
        candidate_ids = {row[0] for row in candidate_pairs}
        # Second streaming pass avoids keeping every HSL trip in memory on a free instance.
        trip_starts = {}
        for row in read_csv(zf, "stop_times.txt"):
            trip_id = row["trip_id"]
            if trip_id not in candidate_ids:
                continue
            seq = int(row.get("stop_sequence") or 0)
            departure = row.get("departure_time") or row.get("arrival_time") or ""
            if trip_id not in trip_starts or seq < trip_starts[trip_id][0]:
                trip_starts[trip_id] = (seq, departure)
        trips = {row["trip_id"]: row for row in read_csv(zf, "trips.txt") if row["trip_id"] in candidate_ids}
        routes_needed = {r["route_id"] for r in trips.values()}
        routes = {r["route_id"]: r for r in read_csv(zf, "routes.txt") if r["route_id"] in routes_needed}
        services = {r["service_id"] for r in trips.values()}
        calendar = [row for row in read_csv(zf, "calendar.txt") if row["service_id"] in services]
        calendar_dates = [row for row in read_csv(zf, "calendar_dates.txt") if row["service_id"] in services]

    if db_path.exists():
        db_path.unlink()
    conn = sqlite3.connect(db_path)
    try:
        conn.executescript("""
            CREATE TABLE journeys (
                trip_id TEXT, route_id TEXT, route_short_name TEXT, route_type TEXT,
                service_id TEXT, direction_id TEXT, headsign TEXT, trip_start TEXT,
                from_stop TEXT, to_stop TEXT, from_code TEXT, to_code TEXT,
                from_sequence INTEGER, to_sequence INTEGER, dep_seconds INTEGER, arr_seconds INTEGER
            );
            CREATE TABLE calendar (service_id TEXT, monday TEXT, tuesday TEXT, wednesday TEXT,
                thursday TEXT, friday TEXT, saturday TEXT, sunday TEXT, start_date TEXT, end_date TEXT);
            CREATE TABLE calendar_dates (service_id TEXT, date TEXT, exception_type TEXT);
            CREATE INDEX ix_calendar_dates ON calendar_dates(date, service_id);
        """)
        for trip_id, first, last in candidate_pairs:
            trip = trips.get(trip_id)
            if not trip:
                continue
            if "tapiola" not in trip.get("trip_headsign", "").casefold():
                continue
            route = routes.get(trip["route_id"], {})
            route_type = route.get("route_type", "")
            if not (route_type == "3" or (route_type.isdigit() and 700 <= int(route_type) < 800)):
                continue
            conn.execute("INSERT INTO journeys VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)", (
                trip_id, trip["route_id"], route.get("route_short_name", ""), route.get("route_type", ""),
                trip["service_id"], trip.get("direction_id", "0"), trip.get("trip_headsign", ""),
                trip_starts[trip_id][1], first["stop_id"], last["stop_id"],
                stops[first["stop_id"]]["code"], stops[last["stop_id"]]["code"],
                first["seq"], last["seq"], as_seconds(first["departure"]), as_seconds(first["departure"]),
            ))
        for row in calendar:
            conn.execute("INSERT INTO calendar VALUES (?,?,?,?,?,?,?,?,?,?)", tuple(row.get(k, "") for k in (
                "service_id", "monday", "tuesday", "wednesday", "thursday", "friday", "saturday", "sunday", "start_date", "end_date")))
        for row in calendar_dates:
            conn.execute("INSERT INTO calendar_dates VALUES (?,?,?)", (row["service_id"], row["date"], row["exception_type"]))
        conn.commit()
        count = conn.execute("SELECT COUNT(*) FROM journeys").fetchone()[0]
        if count == 0:
            raise ValueError("Oravamäeltä ei löydy Tapiolan suuntaan lähteviä busseja.")
        return count
    finally:
        conn.close()


def download_gtfs():
    with requests.get(GTFS_URL, stream=True, timeout=(15, 180)) as response:
        response.raise_for_status()
        with tempfile.NamedTemporaryFile(suffix=".zip") as temp:
            for chunk in response.iter_content(chunk_size=1024 * 512):
                temp.write(chunk)
            temp.flush()
            temp.seek(0)
            new_db = DB.with_suffix(".new")
            try:
                count = build_database_from_zip(temp.name, new_db)
                new_db.replace(DB)
                return count
            finally:
                new_db.unlink(missing_ok=True)


def gtfs_worker():
    if DB.exists() and time.time() - DB.stat().st_mtime < 86400:
        with state_lock:
            gtfs_state.update(error=None, loading=False, updated=DB.stat().st_mtime)
        time.sleep(max(0, 86400 - (time.time() - DB.stat().st_mtime)))
    while True:
        try:
            with state_lock:
                gtfs_state["loading"] = True
            count = download_gtfs()
            with state_lock:
                gtfs_state.update(error=None, loading=False, updated=time.time())
            log.info("HSL GTFS ready: %s candidate journeys", count)
            time.sleep(24 * 3600)
        except Exception as exc:
            log.exception("GTFS refresh failed")
            with state_lock:
                gtfs_state.update(error=str(exc), loading=False)
            time.sleep(300)


def rt_key(route_id, day, start_time, direction):
    return (str(route_id), str(day), str(start_time), str(direction))


def parse_realtime(payload):
    feed = gtfs_realtime_pb2.FeedMessage()
    feed.ParseFromString(payload)
    result = {}
    for entity in feed.entity:
        if not entity.HasField("trip_update"):
            continue
        update = entity.trip_update
        descriptor = update.trip
        if not (descriptor.route_id and descriptor.start_date and descriptor.start_time):
            continue
        direction = str(descriptor.direction_id) if descriptor.HasField("direction_id") else None
        key = rt_key(descriptor.route_id, descriptor.start_date, descriptor.start_time, direction)
        stops = {}
        for s in update.stop_time_update:
            def estimated(event):
                if event is None:
                    return None
                if event.HasField("time"):
                    return {"time": event.time}
                if event.HasField("delay"):
                    return {"delay": event.delay}
                return None
            stops[s.stop_id or str(s.stop_sequence)] = {
                "departure": estimated(s.departure) if s.HasField("departure") else None,
                "arrival": estimated(s.arrival) if s.HasField("arrival") else None,
                "skipped": s.schedule_relationship == gtfs_realtime_pb2.TripUpdate.StopTimeUpdate.SKIPPED,
            }
        result[key] = {
            "cancelled": descriptor.schedule_relationship == gtfs_realtime_pb2.TripDescriptor.CANCELED,
            "stops": stops,
        }
    timestamp = feed.header.timestamp if feed.header.HasField("timestamp") else None
    return result, timestamp


def rt_worker():
    while True:
        try:
            response = requests.get(RT_URL, timeout=(10, 20))
            response.raise_for_status()
            data, feed_ts = parse_realtime(response.content)
            with state_lock:
                rt_state.update(updates=data, fetched=time.time(), feed_timestamp=feed_ts, error=None)
        except Exception as exc:
            log.warning("GTFS-RT unavailable: %s", exc)
            with state_lock:
                rt_state["error"] = str(exc)
        time.sleep(REFRESH_INTERVAL)


def service_ids(conn, date):
    ds = date.strftime("%Y%m%d")
    weekday = date.strftime("%A").lower()
    active = {r[0] for r in conn.execute(
        f"SELECT service_id FROM calendar WHERE start_date<=? AND end_date>=? AND {weekday}='1'", (ds, ds))}
    for service_id, ex in conn.execute("SELECT service_id,exception_type FROM calendar_dates WHERE date=?", (ds,)):
        if ex == "1":
            active.add(service_id)
        if ex == "2":
            active.discard(service_id)
    return active


def event_time(scheduled, value):
    if not value:
        return scheduled, False
    if "time" in value:
        return datetime.fromtimestamp(value["time"], TZ), True
    if "delay" in value:
        return scheduled + timedelta(seconds=value["delay"]), True
    return scheduled, False


def find_next(now=None, conn=None, realtime=None, feed_timestamp=None, limit=1):
    now = now or datetime.now(TZ)
    close_conn = conn is None
    if conn is None:
        conn = sqlite3.connect(DB)
    conn.row_factory = sqlite3.Row
    try:
        result = []
        journeys = conn.execute("SELECT * FROM journeys").fetchall()
        realtime = realtime or {}
        for offset in (-1, 0, 1):
            day = now.date() + timedelta(days=offset)
            valid_services = service_ids(conn, day)
            date_code = day.strftime("%Y%m%d")
            base = datetime.combine(day, dt_time.min, TZ)
            for r in journeys:
                if r["service_id"] not in valid_services:
                    continue
                dep = base + timedelta(seconds=r["dep_seconds"])
                arr = base + timedelta(seconds=r["arr_seconds"])
                if dep < now - timedelta(minutes=45) or dep > now + timedelta(hours=25):
                    continue
                start = r["trip_start"]
                match = None
                for key in (rt_key(r["route_id"], date_code, start, r["direction_id"]),
                            rt_key(r["route_id"], date_code, start, None)):
                    match = realtime.get(key)
                    if match is not None:
                        break
                if match and match["cancelled"]:
                    continue
                live_dep = live_arr = False
                if match:
                    from_update = match["stops"].get(r["from_stop"]) or match["stops"].get(str(r["from_sequence"]))
                    to_update = match["stops"].get(r["to_stop"]) or match["stops"].get(str(r["to_sequence"]))
                    if from_update and from_update["skipped"]:
                        continue
                    if from_update:
                        dep, live_dep = event_time(dep, from_update["departure"] or from_update["arrival"])
                    if to_update:
                        arr, live_arr = event_time(arr, to_update["arrival"] or to_update["departure"])
                if dep < now:
                    continue
                result.append({
                    "line": r["route_short_name"], "headsign": r["headsign"],
                    "departure": dep.isoformat(), "arrival": arr.isoformat(),
                    "departure_realtime": live_dep, "arrival_realtime": live_arr,
                    "live": bool(live_dep or live_arr),
                    "from_code": r["from_code"], "to_code": r["to_code"],
                    "source": "HSL GTFS-RT" if live_dep or live_arr else "HSL GTFS (aikataulu)",
                })
        result.sort(key=lambda t: t["departure"])
        return result[:limit] if limit > 1 else (result[0] if result else None)
    finally:
        if close_conn:
            conn.close()


@app.get("/")
def home():
    return send_from_directory("static", "index.html")


@app.get("/healthz")
def healthz():
    return jsonify(service="ok", gtfs_ready=DB.exists())


@app.get("/api/next")
def next_departure():
    with state_lock:
        gtfs_status = gtfs_state.copy()
        rt = rt_state.copy()
    if not DB.exists():
        return jsonify(error=gtfs_status["error"] or "Ladataan HSL-aikatauluja…", loading=gtfs_status["loading"]), 202 if gtfs_status["loading"] else 503
    now = datetime.now(TZ)
    feed_age = time.time() - (rt["feed_timestamp"] or rt["fetched"] or 0)
    live_fresh = 0 <= feed_age < MAX_RT_AGE
    try:
        departures = find_next(now, realtime=rt["updates"] if live_fresh else {}, limit=6)
    except sqlite3.Error as exc:
        log.exception("Database query failed")
        return jsonify(error="Aikataulujen lukeminen epäonnistui."), 503
    return jsonify(
        trip=departures[0] if departures else None,
        departures=departures,
        route=f"{ORIGIN} → {DESTINATION}",
        realtime_available=live_fresh,
        realtime_feed_updated=datetime.fromtimestamp(rt["feed_timestamp"], TZ).isoformat() if rt["feed_timestamp"] else None,
        gtfs_updated=datetime.fromtimestamp(gtfs_status["updated"], TZ).isoformat() if gtfs_status["updated"] else None,
        warning=None if live_fresh else "Reaaliaikainen tietolähde ei ole käytettävissä. Näytetään suunniteltu aikataulu.",
    )


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    if not DB.exists() and SEED_DB.exists():
        DB.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(SEED_DB, DB)
    threading.Thread(target=gtfs_worker, daemon=True).start()
    threading.Thread(target=rt_worker, daemon=True).start()
    app.run(host="0.0.0.0", port=int(os.environ.get("PORT", "8000")))
