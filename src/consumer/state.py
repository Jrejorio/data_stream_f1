"""Current state of the race (latest values only), stored in SQLite."""
import sqlite3
from pathlib import Path

DB_PATH = Path("data/state.db")

CREATE_TABLES = """
CREATE TABLE IF NOT EXISTS race (
    session_key  INTEGER PRIMARY KEY,
    name         TEXT,
    year         INTEGER,
    now_ts       REAL,      -- replay time
    current_lap  INTEGER,
    track_status TEXT,
    rainfall     INTEGER,
    air_temp     REAL,
    track_temp   REAL
);
CREATE TABLE IF NOT EXISTS drivers (
    session_key    INTEGER,
    driver_number  INTEGER,
    acronym        TEXT,
    full_name      TEXT,
    team           TEXT,
    position       INTEGER,
    gap_to_leader,          -- no type: 18.2 or "+1 LAP"
    interval,
    compound       TEXT,
    stint_number   INTEGER,
    stint_lap      INTEGER, -- lap at which the tyres were fitted
    tyre_age_start INTEGER,
    PRIMARY KEY (session_key, driver_number)
);
"""


def open_db(path=DB_PATH):
    """Open the SQLite file and create the tables if needed."""
    Path(path).parent.mkdir(parents=True, exist_ok=True)
    db = sqlite3.connect(path)
    db.row_factory = sqlite3.Row
    db.executescript(CREATE_TABLES)
    return db


def set_race(db, session_key, column, value):
    """Write one value in the row of this race."""
    db.execute("INSERT OR IGNORE INTO race (session_key) VALUES (?)", (session_key,))
    db.execute(f"UPDATE race SET {column} = ? WHERE session_key = ?", (value, session_key))


def set_driver(db, session_key, driver_number, column, value):
    """Write one value in the row of this driver."""
    db.execute("INSERT OR IGNORE INTO drivers (session_key, driver_number) VALUES (?, ?)",
               (session_key, driver_number))
    db.execute(f"UPDATE drivers SET {column} = ? WHERE session_key = ? AND driver_number = ?",
               (value, session_key, driver_number))


def track_status(payload):
    """New track status announced by a message, or None."""
    message = payload["message"]
    if message == "VIRTUAL SAFETY CAR DEPLOYED":
        return "VIRTUAL SAFETY CAR"
    if message == "SAFETY CAR DEPLOYED":
        return "SAFETY CAR"
    if payload["flag"] == "RED":
        return "RED FLAG"
    if payload["flag"] == "CHEQUERED":
        return "FINISHED"
    if message == "SESSION STARTED" or (payload["flag"] == "CLEAR" and payload["scope"] == "Track"):
        return "GREEN"
    return None


def update_state(db, event):
    """Update the race state with one event."""
    key = event["session_key"]
    number = event["driver_number"]
    endpoint = event["endpoint"]
    payload = event["payload"]

    if endpoint == "sessions":
        set_race(db, key, "name", f"{payload['location']} {payload['year']}")
        set_race(db, key, "year", payload["year"])

    elif endpoint == "drivers":
        set_driver(db, key, number, "acronym", payload["name_acronym"])
        set_driver(db, key, number, "full_name", payload["full_name"])
        set_driver(db, key, number, "team", payload["team_name"])

    elif endpoint == "clock":
        set_race(db, key, "now_ts", event["ts"])

    elif endpoint == "laps":
        race = get_race(db, key)
        if race is None or race["current_lap"] is None or event["lap"] > race["current_lap"]:
            set_race(db, key, "current_lap", event["lap"])

    elif endpoint == "race_control":
        status = track_status(payload)
        if status is not None:
            set_race(db, key, "track_status", status)

    elif endpoint == "weather":
        set_race(db, key, "rainfall", payload["rainfall"])
        set_race(db, key, "air_temp", payload["air_temperature"])
        set_race(db, key, "track_temp", payload["track_temperature"])

    elif endpoint == "position":
        set_driver(db, key, number, "position", payload["position"])

    elif endpoint == "intervals":
        set_driver(db, key, number, "gap_to_leader", payload["gap_to_leader"])
        set_driver(db, key, number, "interval", payload["interval"])

    elif endpoint == "stints":
        set_driver(db, key, number, "compound", payload["compound"])
        set_driver(db, key, number, "stint_number", payload["stint_number"])
        set_driver(db, key, number, "stint_lap", payload["lap_start"])
        set_driver(db, key, number, "tyre_age_start", payload["tyre_age_at_start"])


def get_race(db, session_key):
    return db.execute("SELECT * FROM race WHERE session_key = ?", (session_key,)).fetchone()


def get_drivers(db, session_key):
    """All the drivers of this race, in race order."""
    return db.execute("SELECT * FROM drivers WHERE session_key = ? "
                      "ORDER BY position IS NULL, position", (session_key,)).fetchall()


def get_races(db):
    """All the races already received, for the menu of the app."""
    return db.execute("SELECT * FROM race WHERE now_ts IS NOT NULL").fetchall()


def reset_race(db, session_key):
    """Forget the state of a race, before replaying it from the start."""
    db.execute("DELETE FROM race WHERE session_key = ?", (session_key,))
    db.execute("DELETE FROM drivers WHERE session_key = ?", (session_key,))
    db.commit()


def tyre_age(race, driver):
    """Number of laps done by the current tyres, or None."""
    if driver["compound"] is None or race["current_lap"] is None:
        return None
    return driver["tyre_age_start"] + race["current_lap"] - driver["stint_lap"]


def get_driver_names(db, session_key):
    """{16: "#16 LEC (Ferrari)", ...}"""
    names = {}
    for driver in get_drivers(db, session_key):
        if driver["acronym"] is not None:
            number = driver["driver_number"]
            names[number] = f"#{number} {driver['acronym']} ({driver['team']})"
    return names
