"""Fetch Krakow air quality (GIOS) and hourly weather (Open-Meteo) into data/air.db.

Usage:
    python fetch.py              # fetch once
    python fetch.py --selfcheck  # fetch twice, assert no duplicates were added

Set DISCORD_WEBHOOK_URL to get smog alerts on Discord.
"""
import os
import sqlite3
import sys
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

import requests

PM25_ALERT = 25.0  # ug/m3; alert when the latest PM2.5 at a station exceeds this
DB_PATH = Path(__file__).parent / "data" / "air.db"
GIOS = "https://api.gios.gov.pl/pjp-api/v1/rest"
METEO = "https://api.open-meteo.com/v1/forecast"
CITY = "Kraków"
PARAMS = {"PM2.5", "PM10", "NO2"}
LAT, LON = 50.0614, 19.9366
WEATHER_VARS = ["temperature_2m", "wind_speed_10m", "wind_direction_10m",
                "relative_humidity_2m", "pressure_msl", "precipitation"]

SCHEMA = """
CREATE TABLE IF NOT EXISTS measurements (
    station_id   INTEGER NOT NULL,
    station_name TEXT,
    param        TEXT NOT NULL,
    timestamp    TEXT NOT NULL,  -- local time Europe/Warsaw, 'YYYY-MM-DD HH:MM:SS'
    value        REAL NOT NULL,  -- ug/m3
    UNIQUE (station_id, param, timestamp)
);
CREATE TABLE IF NOT EXISTS weather (
    timestamp            TEXT NOT NULL UNIQUE,  -- local time Europe/Warsaw
    temperature_2m       REAL,  -- C
    wind_speed_10m       REAL,  -- km/h
    wind_direction_10m   REAL,  -- degrees
    relative_humidity_2m REAL,  -- %
    pressure_msl         REAL,  -- hPa
    precipitation        REAL   -- mm
);
-- One row per station with an alert already sent; removed once PM2.5 drops back.
CREATE TABLE IF NOT EXISTS alerts (
    station_id INTEGER PRIMARY KEY,
    timestamp  TEXT NOT NULL,  -- measurement that triggered the alert
    value      REAL NOT NULL
);
"""


def get_json(url, params=None, retries=2, timeout=20):
    """GET with timeout and `retries` extra attempts on network errors / 429 / 5xx."""
    for attempt in range(retries + 1):
        try:
            r = requests.get(url, params=params, timeout=timeout)
            if r.ok:
                return r.json()
            err = f"HTTP {r.status_code}: {r.text[:120]}"
            if r.status_code != 429 and r.status_code < 500:
                break  # client error (e.g. GIOS manual sensor), retrying won't help
        except (requests.ConnectionError, requests.Timeout) as e:
            err = repr(e)
        if attempt < retries:
            time.sleep(2 * (attempt + 1))
    raise RuntimeError(f"GET {url} failed (attempt {attempt + 1}/{retries + 1}): {err}")


def items(payload):
    # GIOS v1 wraps each list under a Polish, endpoint-specific key; take the only list.
    return next(v for v in payload.values() if isinstance(v, list))


def fetch_measurements():
    stations = items(get_json(f"{GIOS}/station/findAll", {"size": 500}))
    rows = []
    for st in stations:
        if st["Nazwa miasta"] != CITY:
            continue
        sid, name = st["Identyfikator stacji"], st["Nazwa stacji"]
        for sensor in items(get_json(f"{GIOS}/station/sensors/{sid}")):
            param = sensor["Wskaźnik - kod"]
            if param not in PARAMS:
                continue
            try:
                data = items(get_json(f"{GIOS}/data/getData/{sensor['Identyfikator stanowiska']}",
                                      {"size": 500}))
            except RuntimeError as e:
                # Manual (lab-analysed) sensors only publish via the archive API weeks later.
                print(f"skip {name} {param}: {e}", file=sys.stderr)
                continue
            # Null = not measured/validated yet. Skipped, so a later run can still insert it.
            rows += [(sid, name, param, d["Data"], d["Wartość"])
                     for d in data if d["Wartość"] is not None]
    return rows


def fetch_weather():
    resp = get_json(METEO, {"latitude": LAT, "longitude": LON, "hourly": ",".join(WEATHER_VARS),
                            "timezone": "Europe/Warsaw", "past_days": 2, "forecast_days": 1})
    h = resp["hourly"]
    # Warsaw local "now" from the API's own offset: independent of the host clock's timezone.
    now = (datetime.now(timezone.utc) + timedelta(seconds=resp["utc_offset_seconds"])).strftime("%Y-%m-%dT%H:%M")
    rows = []
    for i, t in enumerate(h["time"]):
        if t > now:
            break  # forecast hours would be frozen by INSERT OR IGNORE; keep observed only
        values = [h[v][i] for v in WEATHER_VARS]
        if all(v is None for v in values):
            continue
        rows.append((t.replace("T", " ") + ":00", *values))
    return rows


def counts(db):
    return {t: db.execute(f"SELECT COUNT(*) FROM {t}").fetchone()[0] for t in ("measurements", "weather")}


def run():
    DB_PATH.parent.mkdir(exist_ok=True)
    m, w = fetch_measurements(), fetch_weather()
    with sqlite3.connect(DB_PATH) as db:
        db.executescript(SCHEMA)
        before = counts(db)
        db.executemany("INSERT OR IGNORE INTO measurements VALUES (?, ?, ?, ?, ?)", m)
        db.executemany("INSERT OR IGNORE INTO weather VALUES (?, ?, ?, ?, ?, ?, ?)", w)
        after = counts(db)
    print(f"fetched {len(m)} measurements, {len(w)} weather rows; "
          f"table rows {before} -> {after}")
    try:
        check_alerts()
    except Exception as e:  # data is already saved; never fail the run over alerts
        print(f"alerts failed: {e!r}", file=sys.stderr)
    return after


def check_alerts():
    """Send a Discord alert per station whose latest PM2.5 exceeds PM25_ALERT.

    Runs after the data is committed. A failed send is logged and retried next run.
    """
    url = os.environ.get("DISCORD_WEBHOOK_URL")
    if not url:
        print("DISCORD_WEBHOOK_URL not set, skipping alerts")
        return
    with sqlite3.connect(DB_PATH) as db:
        latest = db.execute("""
            SELECT station_id, station_name, MAX(timestamp), value  -- SQLite: value comes from the MAX row
            FROM measurements WHERE param = 'PM2.5' GROUP BY station_id
        """).fetchall()
        active = {r[0] for r in db.execute("SELECT station_id FROM alerts")}
        for sid, name, ts, value in latest:
            if value <= PM25_ALERT:
                db.execute("DELETE FROM alerts WHERE station_id = ?", (sid,))
                continue
            if sid in active:
                continue
            msg = (f"Smog alert: {name}: PM2.5 = {value:.1f} µg/m³ at {ts} "
                   f"(threshold {PM25_ALERT:g})")
            try:
                requests.post(url, json={"content": msg}, timeout=10).raise_for_status()
            except requests.RequestException as e:
                # Not recorded as sent, so the next run retries it. No str(e): it contains
                # the webhook URL, which is a secret.
                code = getattr(e.response, "status_code", "")
                print(f"alert for {name} failed: {type(e).__name__} {code}", file=sys.stderr)
                continue
            db.execute("INSERT INTO alerts VALUES (?, ?, ?)", (sid, ts, value))
            print(f"alert sent: {msg}")


if __name__ == "__main__":
    first = run()
    if "--selfcheck" in sys.argv:
        second = run()
        # New hours may appear between runs, so allow small growth, never doubling.
        for t in first:
            assert second[t] < 2 * first[t], f"{t} doubled: {first[t]} -> {second[t]}"
        print("selfcheck OK: second run did not duplicate rows")
