from confluent_kafka.admin import AdminClient, NewTopic
from confluent_kafka import Producer
import json
from datetime import datetime, timezone
import time
import hashlib
import math
import statistics            # [metrics] added: percentiles (p50 / p95)
from pathlib import Path     # [metrics] added: results folder

RESULTS_DIR = Path("eval/results")   # [metrics] added: where each run's summary JSON is written
REPORT_EVERY_S = 5.0                 # [metrics] added: wall-clock seconds between two progress lines

ENDPOINTS = ["race_control", "laps", "pit", "stints", "overtakes", "position", 
             "intervals", "weather", "drivers", "sessions", "session_result", "clock"]
EVENT_ENDPOINTS = ["race_control", "laps", "pit", "overtakes", "position", "intervals", "weather"]
DATE_TYPES = {"sessions" : "stream_start",
               "drivers" : "date_start",
               "race_control" : "date", 
               "laps" : "date_start", 
               "pit" : "date", 
               "overtakes" : "date", 
               "position" : "date", 
               "intervals" : "date", 
               "weather" : "date",
               "stints" : "date_start",
               "session_result" : "date_end",
               "clock" : "date"}
# A lap is sent when it starts, so its results are removed: they would leak the future.
LAP_RESULTS = ["lap_duration", "duration_sector_1", "duration_sector_2", "duration_sector_3",
               "segments_sector_1", "segments_sector_2", "segments_sector_3",
               "i1_speed", "i2_speed", "st_speed"]

def create_topics():
    a = AdminClient({"bootstrap.servers": "localhost:9092"})
    futures = a.create_topics([NewTopic(f"f1.{endpoint}", num_partitions=3, 
                                        replication_factor=1,
                                        config={"retention.ms": str(6 * 3600 * 1000)}) for endpoint in ENDPOINTS])
    return a, futures

def add_dates(stints, laps, sessions, drivers, session_result, date_start, date_end):
    lookup = {}
    for lap in laps:
        lookup[(lap["driver_number"], lap["lap_number"])] = lap.get("date_start")
        for field in LAP_RESULTS:
            lap.pop(field, None)
    for stint in stints:
        stint["date_start"] = lookup[(stint["driver_number"], stint["lap_start"])]
        del stint["lap_end"]
    sessions[0]["stream_start"], sessions[0]["stream_end"] = date_start, date_end
    for driver in drivers:
        driver["date_start"] = date_start
    for position in session_result:
        position["date_end"] = date_end
    start_ts = datetime.fromisoformat(date_start).timestamp()
    end_ts = datetime.fromisoformat(date_end).timestamp()
    session_duration = end_ts - start_ts
    session_key = sessions[0]["session_key"]
    clock = [{"date": datetime.fromtimestamp(start_ts + i, tz=timezone.utc).isoformat(),
              "session_key": session_key}
             for i in range(math.ceil(session_duration))]
    return stints, drivers, session_result, clock

def stream_bounds(lists):
    dated = [
        (datetime.fromisoformat(record[DATE_TYPES[endpoint]]).timestamp(), record[DATE_TYPES[endpoint]])
        for endpoint in EVENT_ENDPOINTS
        for record in lists[endpoint]
        if record.get(DATE_TYPES[endpoint]) is not None
    ]
    return min(dated)[1], max(dated)[1]

def merge(session_key):
    lists = {}
    for endpoint in ENDPOINTS:
        if endpoint != "clock":
            with open(f"data/raw/{session_key}/{endpoint}.json") as f:
                lists[endpoint] = json.load(f)
    date_start, date_end = stream_bounds(lists)
    lists["stints"], lists["drivers"], lists["session_result"], lists["clock"] = add_dates(lists["stints"], lists["laps"], lists["sessions"], 
                                                                                           lists["drivers"], lists["session_result"], date_start, date_end)
    events = []
    for endpoint, date_type in DATE_TYPES.items():
        for event in lists[endpoint]:
            if event[date_type] is None:
                continue
            else :
                ts = datetime.fromisoformat(event[date_type]).timestamp()
            events.append((ts, endpoint, event))
    static_replay = sorted(events, key=lambda item: item[0])
    data_contract = []
    for i, event in enumerate(static_replay):
        data_contract.append({"event_id": hashlib.sha1(json.dumps(event[2], sort_keys=True).encode()).hexdigest(),
        "session_key": session_key,
        "endpoint": f"{event[1]}",
        "ts": event[0],    
        "date": event[2][DATE_TYPES[event[1]]],
        "lap": event[2].get("lap_number"),
        "driver_number": event[2].get("driver_number"),
        "payload": event[2],
        })
    return data_contract

def percentile(values, p):                       # [metrics] added: p-th percentile of a list (None if empty)
    if not values:                               # [metrics]
        return None                              # [metrics]
    if len(values) == 1:                         # [metrics] quantiles() needs at least 2 values
        return values[0]                         # [metrics]
    return statistics.quantiles(values, n=100, method="inclusive")[p - 1]   # [metrics] 99 cut points → index p-1

def replay(static_replay, speed):
    stats = {"delivered": 0, "failed": 0, "ack_latencies": []}   # [metrics] added: filled by on_delivery
    def on_delivery(err, msg):
        if err:
            stats["failed"] += 1                                   # [metrics] added: count lost messages
            print("FAILED:", err)
        else:                                                      # [metrics] added: successful delivery
            stats["delivered"] += 1                                # [metrics] throughput counter
            latency = msg.latency()                                # [metrics] seconds from produce() to broker ack
            if latency is not None:                                # [metrics]
                stats["ack_latencies"].append(latency)             # [metrics]
    p = Producer({
    "bootstrap.servers": "localhost:9092",
    "enable.idempotence": True,   # no duplicates from producer retries; implies acks=all
    "linger.ms": 5,               # wait a bit to batch messages (throughput ↑)
    "compression.type": "lz4",    # optional
    })
    session_key = static_replay[0]["session_key"]                  # [metrics] added: for the summary / file name
    first_ts = static_replay[0]["ts"]                              # [metrics] added: race time of the first event
    started_at = datetime.now(timezone.utc)                        # [metrics] added: wall-clock start (for the file name)
    wall_start = time.monotonic()                                  # [metrics] added: monotonic start (for durations)
    schedule_lags = []                                             # [metrics] added: how late each send was vs. the ideal schedule
    last_report_time, last_report_count = wall_start, 0            # [metrics] added: for the progress line rate
    prev = static_replay[0]["ts"]
    for event in static_replay:
        pres = event["ts"]
        delay = pres - prev
        prev = pres
        time.sleep(delay/speed)
        now = time.monotonic()                                     # [metrics] added
        planned = wall_start + (pres - first_ts) / speed           # [metrics] added: when this event should be sent at ×speed
        schedule_lags.append(now - planned)                        # [metrics] added: > 0 = replay is behind schedule
        event["produced_at"] = datetime.now(timezone.utc).timestamp()
        p.produce(
            f"f1.{event['endpoint']}",
            key="global",
            value=json.dumps(event).encode(),
            on_delivery=on_delivery)
        p.poll(0)      # serve delivery callbacks — call regularly in your loop!
        if now - last_report_time >= REPORT_EVERY_S:               # [metrics] added: periodic progress line
            rate = (stats["delivered"] - last_report_count) / (now - last_report_time)   # [metrics] msg/s since last line
            print(f"[replay {session_key}] {stats['delivered']}/{len(static_replay)} delivered"   # [metrics]
                  f" | {rate:.0f} msg/s | race time {event['date']}"                              # [metrics]
                  f" | behind schedule {schedule_lags[-1]:.2f} s")                                # [metrics]
            last_report_time, last_report_count = now, stats["delivered"]                        # [metrics]
    p.flush()      # block until everything is delivered — call before exiting
    duration = time.monotonic() - wall_start                       # [metrics] added: total wall time incl. flush

    def ms(value):                                                 # [metrics] added: seconds → rounded ms (or None)
        return None if value is None else round(value * 1000, 2)   # [metrics]

    acks = stats["ack_latencies"]                                  # [metrics] added
    summary = {                                                    # [metrics] added: one record per replay run
        "session_key": session_key,
        "speed": speed,
        "started_at": started_at.isoformat(),
        "messages": len(static_replay),
        "delivered": stats["delivered"],
        "failed": stats["failed"],
        "duration_s": round(duration, 3),
        "throughput_msg_s": round(stats["delivered"] / duration, 1) if duration > 0 else None,
        "ack_latency_ms": {"p50": ms(percentile(acks, 50)), "p95": ms(percentile(acks, 95)),
                           "max": ms(max(acks) if acks else None)},
        "schedule_lag_s": {"p50": round(percentile(schedule_lags, 50), 3),
                           "p95": round(percentile(schedule_lags, 95), 3),
                           "max": round(max(schedule_lags), 3),
                           "final": round(schedule_lags[-1], 3)},
    }
    print(f"[replay {session_key}] done: {summary['delivered']}/{summary['messages']} delivered, "   # [metrics] added
          f"{summary['failed']} failed, {summary['duration_s']} s, {summary['throughput_msg_s']} msg/s, "
          f"ack p50/p95 {summary['ack_latency_ms']['p50']}/{summary['ack_latency_ms']['p95']} ms, "
          f"behind schedule at end {summary['schedule_lag_s']['final']} s")
    RESULTS_DIR.mkdir(parents=True, exist_ok=True)                 # [metrics] added: save the summary as JSON
    out = RESULTS_DIR / f"producer_{session_key}_x{speed}_{started_at:%Y%m%d-%H%M%S}.json"   # [metrics]
    out.write_text(json.dumps(summary, indent=2))                  # [metrics]
    print(f"[replay {session_key}] metrics saved to {out}")        # [metrics]
    return summary                                                 # [metrics] added: lets main.py compare runs


