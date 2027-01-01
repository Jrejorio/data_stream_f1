"""Replay a past race into Kafka, in the original order and at a chosen speed."""
import hashlib
import json
import math
import statistics
import time
from datetime import datetime, timezone
from pathlib import Path

from confluent_kafka import Producer
from confluent_kafka.admin import AdminClient, NewTopic

RESULTS_DIR = Path("eval/results")
REPORT_EVERY_S = 5.0  # seconds between two progress lines

ENDPOINTS = ["race_control", "laps", "pit", "stints", "overtakes", "position",
             "intervals", "weather", "drivers", "sessions", "session_result", "clock"]
EVENT_ENDPOINTS = ["race_control", "laps", "pit", "overtakes", "position", "intervals", "weather"]

# Field that gives the time of each event.
DATE_TYPES = {
    "sessions": "stream_start",
    "drivers": "date_start",
    "race_control": "date",
    "laps": "date_start",
    "pit": "date",
    "overtakes": "date",
    "position": "date",
    "intervals": "date",
    "weather": "date",
    "stints": "date_start",
    "session_result": "date_end",
    "clock": "date",
}

# A lap is sent when it starts, so its results are removed: they would leak the future.
LAP_RESULTS = ["lap_duration", "duration_sector_1", "duration_sector_2", "duration_sector_3",
               "segments_sector_1", "segments_sector_2", "segments_sector_3",
               "i1_speed", "i2_speed", "st_speed"]


def create_topics():
    """Create one topic per endpoint. Topics that already exist are left as they are."""
    admin = AdminClient({"bootstrap.servers": "localhost:9092"})
    topics = [NewTopic(f"f1.{endpoint}", num_partitions=3, replication_factor=1,
                       config={"retention.ms": str(6 * 3600 * 1000)})
              for endpoint in ENDPOINTS]
    return admin, admin.create_topics(topics)


def add_dates(stints, laps, sessions, drivers, session_result, date_start, date_end):
    """Give a time to the records that have none, and create the replay clock (one tick per second)."""
    lap_starts = {}
    for lap in laps:
        lap_starts[(lap["driver_number"], lap["lap_number"])] = lap.get("date_start")
        for field in LAP_RESULTS:
            lap.pop(field, None)
    for stint in stints:
        stint["date_start"] = lap_starts[(stint["driver_number"], stint["lap_start"])]
        del stint["lap_end"]
    sessions[0]["stream_start"], sessions[0]["stream_end"] = date_start, date_end
    for driver in drivers:
        driver["date_start"] = date_start
    for position in session_result:
        position["date_end"] = date_end
    start_ts = datetime.fromisoformat(date_start).timestamp()
    end_ts = datetime.fromisoformat(date_end).timestamp()
    session_key = sessions[0]["session_key"]
    return [{"date": datetime.fromtimestamp(start_ts + i, tz=timezone.utc).isoformat(),
             "session_key": session_key}
            for i in range(math.ceil(end_ts - start_ts))]


def stream_bounds(lists):
    """Dates of the first and last events of the race."""
    dated = [
        (datetime.fromisoformat(record[DATE_TYPES[endpoint]]).timestamp(), record[DATE_TYPES[endpoint]])
        for endpoint in EVENT_ENDPOINTS
        for record in lists[endpoint]
        if record.get(DATE_TYPES[endpoint]) is not None
    ]
    return min(dated)[1], max(dated)[1]


def merge(session_key):
    """Read all the files of a race and return one list of events, sorted by time."""
    lists = {}
    for endpoint in ENDPOINTS:
        if endpoint != "clock":
            with open(f"data/raw/{session_key}/{endpoint}.json") as f:
                lists[endpoint] = json.load(f)
    date_start, date_end = stream_bounds(lists)
    lists["clock"] = add_dates(lists["stints"], lists["laps"], lists["sessions"], lists["drivers"],
                               lists["session_result"], date_start, date_end)
    events = []
    for endpoint, date_type in DATE_TYPES.items():
        for payload in lists[endpoint]:
            if payload[date_type] is None:
                continue
            events.append({
                "event_id": hashlib.sha1(json.dumps(payload, sort_keys=True).encode()).hexdigest(),
                "session_key": session_key,
                "endpoint": endpoint,
                "ts": datetime.fromisoformat(payload[date_type]).timestamp(),
                "date": payload[date_type],
                "lap": payload.get("lap_number"),
                "driver_number": payload.get("driver_number"),
                "payload": payload,
            })
    return sorted(events, key=lambda event: event["ts"])


def percentile(values, p):
    """p-th percentile of a list, or None if it is empty."""
    if not values:
        return None
    if len(values) == 1:  # quantiles() needs at least 2 values
        return values[0]
    return statistics.quantiles(values, n=100, method="inclusive")[p - 1]


def to_ms(seconds):
    """Seconds -> rounded milliseconds, None stays None."""
    return None if seconds is None else round(seconds * 1000, 2)


def replay(events, speed):
    """Send the events to Kafka with their original spacing divided by `speed`, and save measurements."""
    stats = {"delivered": 0, "failed": 0, "ack_latencies": []}

    def on_delivery(err, msg):
        if err:
            stats["failed"] += 1
            print("FAILED:", err)
        else:
            stats["delivered"] += 1
            latency = msg.latency()  # seconds from produce() to the broker's answer
            if latency is not None:
                stats["ack_latencies"].append(latency)

    producer = Producer({
        "bootstrap.servers": "localhost:9092",
        "enable.idempotence": True,  # no duplicates from producer retries; implies acks=all
        "linger.ms": 5,              # wait a bit to send messages in batches
        "compression.type": "lz4",
    })
    session_key = events[0]["session_key"]
    first_ts = previous_ts = events[0]["ts"]
    started_at = datetime.now(timezone.utc)
    wall_start = time.monotonic()
    schedule_lags = []  # how late each event is sent, compared with a perfect replay
    last_report_time, last_report_count = wall_start, 0

    for event in events:
        time.sleep((event["ts"] - previous_ts) / speed)
        previous_ts = event["ts"]
        now = time.monotonic()
        schedule_lags.append(now - wall_start - (event["ts"] - first_ts) / speed)
        event["produced_at"] = datetime.now(timezone.utc).timestamp()
        producer.produce(f"f1.{event['endpoint']}", key="global",
                         value=json.dumps(event).encode(), on_delivery=on_delivery)
        producer.poll(0)  # runs on_delivery for the messages already received by Kafka
        if now - last_report_time >= REPORT_EVERY_S:
            rate = (stats["delivered"] - last_report_count) / (now - last_report_time)
            print(f"[replay {session_key}] {stats['delivered']}/{len(events)} delivered"
                  f" | {rate:.0f} msg/s | race time {event['date']}"
                  f" | behind schedule {schedule_lags[-1]:.2f} s")
            last_report_time, last_report_count = now, stats["delivered"]
    producer.flush()  # waits until everything is delivered

    duration = time.monotonic() - wall_start
    acks = stats["ack_latencies"]
    summary = {
        "session_key": session_key,
        "speed": speed,
        "started_at": started_at.isoformat(),
        "messages": len(events),
        "delivered": stats["delivered"],
        "failed": stats["failed"],
        "duration_s": round(duration, 3),
        "throughput_msg_s": round(stats["delivered"] / duration, 1) if duration > 0 else None,
        "ack_latency_ms": {
            "p50": to_ms(percentile(acks, 50)),
            "p95": to_ms(percentile(acks, 95)),
            "max": to_ms(max(acks, default=None)),
        },
        "schedule_lag_s": {
            "p50": round(percentile(schedule_lags, 50), 3),
            "p95": round(percentile(schedule_lags, 95), 3),
            "max": round(max(schedule_lags), 3),
            "final": round(schedule_lags[-1], 3),
        },
    }
    print(f"[replay {session_key}] done: {summary['delivered']}/{summary['messages']} delivered, "
          f"{summary['failed']} failed, {summary['duration_s']} s, {summary['throughput_msg_s']} msg/s, "
          f"ack p50/p95 {summary['ack_latency_ms']['p50']}/{summary['ack_latency_ms']['p95']} ms, "
          f"behind schedule at end {summary['schedule_lag_s']['final']} s")
    RESULTS_DIR.mkdir(parents=True, exist_ok=True)
    path = RESULTS_DIR / f"producer_{session_key}_x{speed}_{started_at:%Y%m%d-%H%M%S}.json"
    path.write_text(json.dumps(summary, indent=2))
    print(f"[replay {session_key}] metrics saved to {path}")
    return summary
