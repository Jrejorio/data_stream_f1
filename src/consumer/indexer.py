"""Read the race events from Kafka, store them in ChromaDB and SQLite.

Run from the repository root: python -m src.consumer.indexer
"""
import json
import time
from datetime import datetime, timezone

import chromadb
from confluent_kafka import Consumer

from src.consumer.state import get_driver_names, get_race, open_db, update_state
from src.consumer.templates import TEMPLATES, event_lap, event_to_text
from src.producer.replay import ENDPOINTS, RESULTS_DIR, create_topics, percentile

# Hyperparameters
BATCH_SIZE = 200  # maximum number of messages handled together
BATCH_WAIT_SECONDS = 0.1  # maximum time spent waiting to fill a batch
RETRY_SECONDS = 2  # waiting time before a new try when ChromaDB does not answer


def connect_kafka():
    """Create the topics if needed, then subscribe to them."""
    admin, futures = create_topics()
    for future in futures.values():
        try:
            future.result()
        except Exception:
            pass  # the topic already exists

    consumer = Consumer({
        "bootstrap.servers": "localhost:9092",
        "group.id": "indexer",
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
        "session.timeout.ms": 6000,  # fast takeover after a crash
    })
    consumer.subscribe([f"f1.{endpoint}" for endpoint in ENDPOINTS])
    return consumer


def read_batch(consumer):
    """Read some messages and return them as a list of events."""
    events = []
    for message in consumer.consume(num_messages=BATCH_SIZE, timeout=BATCH_WAIT_SECONDS):
        if message.error():
            print("Kafka error:", message.error())
        else:
            events.append(json.loads(message.value()))
    # Kafka gives no order between topics: sort by time, drivers first (names are needed).
    events.sort(key=lambda event: (event["ts"], event["endpoint"] not in ("sessions", "drivers")))
    return events


def should_index(db, event):
    """True if this event must be stored in ChromaDB."""
    if event["endpoint"] not in TEMPLATES:
        return False
    if event["endpoint"] == "weather":
        # Keep the weather only when the rain starts or stops.
        race = get_race(db, event["session_key"])
        before = race["rainfall"] if race is not None else None
        return before is not None and before != event["payload"]["rainfall"]
    return True


def build_metadata(event):
    """Labels stored with the sentence, used to filter the search."""
    payload = event["payload"]
    metadata = {
        "ts": event["ts"],
        "session_key": event["session_key"],
        "endpoint": event["endpoint"],
        "lap": event_lap(event),
        "driver_number": event["driver_number"],
        "category": payload.get("category"),
        "flag": payload.get("flag"),
    }
    # ChromaDB refuses None values.
    return {name: value for name, value in metadata.items() if value is not None}


def save_to_chroma(collection, documents):
    """Write the sentences in ChromaDB, and retry while it is down."""
    while True:
        try:
            collection.upsert(
                ids=[document["id"] for document in documents],
                documents=[document["text"] for document in documents],
                metadatas=[document["metadata"] for document in documents],
            )
            return
        except Exception as error:
            print(f"ChromaDB unavailable ({type(error).__name__}), new try in {RETRY_SECONDS} s")
            time.sleep(RETRY_SECONDS)


def process_batch(events, db, collection):
    """Store a list of events and return the latency of each indexed one."""
    documents = {}
    for event in events:
        if should_index(db, event):
            names = get_driver_names(db, event["session_key"])
            documents[event["event_id"]] = {
                "id": event["event_id"],
                "text": event_to_text(event, names),
                "metadata": build_metadata(event),
                "produced_at": event["produced_at"],
            }
        update_state(db, event)

    if documents:
        save_to_chroma(collection, list(documents.values()))
    db.commit()

    indexed_at = time.time()
    return [indexed_at - document["produced_at"] for document in documents.values()]


def save_latency_summary(latencies):
    """Write the produced → indexed latency to eval/results/."""
    if not latencies:
        return
    now = datetime.now(timezone.utc)
    summary = {
        "finished_at": now.isoformat(),
        "indexed_events": len(latencies),
        "latency_ms": {
            "p50": round(percentile(latencies, 50) * 1000, 1),
            "p95": round(percentile(latencies, 95) * 1000, 1),
            "max": round(max(latencies) * 1000, 1),
        },
    }
    RESULTS_DIR.mkdir(parents=True, exist_ok=True)
    path = RESULTS_DIR / f"indexer_{now:%Y%m%d-%H%M%S}.json"
    path.write_text(json.dumps(summary, indent=2))
    print(f"{summary}\nsaved to {path}")


def main():
    """Repeat: read -> write -> confirm to Kafka."""
    consumer = connect_kafka()
    collection = chromadb.HttpClient(host="localhost", port=8000).get_or_create_collection("f1_events")
    db = open_db()
    latencies = []
    print("Indexer ready, waiting for events (Ctrl+C to stop)")
    try:
        while True:
            events = read_batch(consumer)
            if not events:
                continue
            new_latencies = process_batch(events, db, collection)
            # Commit after writing: a crash can cause a re-read, never a loss.
            consumer.commit(asynchronous=False)
            latencies.extend(new_latencies)
            if new_latencies:
                print(f"{len(new_latencies)} events indexed ({len(latencies)} in total)")
    except KeyboardInterrupt:
        print("Stopping")
    finally:
        consumer.close()
        db.close()
        save_latency_summary(latencies)


if __name__ == "__main__":
    main()
