# data_stream_f1 — Live F1 Play-by-Play Analyst

Streaming RAG system that follows a Formula 1 race "live" and answers questions about it.
Historical race data from the [OpenF1 API](https://openf1.org) is replayed through **Kafka** as if the race were happening now; events are indexed into **ChromaDB** and a RAG app answers questions such as *"Why was there a safety car on lap 34?"* using only what has happened so far in the replay.

> **Why a replay?** OpenF1 live data requires a paid tier and only exists during race weekends. Replaying historical sessions with their original timestamps produces the same kind of stream: the rest of the system cannot tell the difference, and a live producer could replace the replay without changing anything downstream.

```
OpenF1 REST API (historical)
        │  scripts/download_session.py   (once, cached in data/raw/<session_key>/)
        ▼
data/raw/<session_key>/<endpoint>.json
        │  src/producer/replay.py        (merge all endpoints, sort by time, emit at speed ×N)
        ▼
Kafka (KRaft, 1 broker)  ── topics f1.<endpoint> + f1.clock
        │
        ├──► indexer (Member B) ──► ChromaDB
        └──► RAG app (Member C)
```

---

## Prerequisites

| Tool | Version used | Notes |
|---|---|---|
| Docker Engine + Compose plugin | Docker 29, Compose v5 | Linux: install Docker Engine from Docker's apt repository, then add your user to the `docker` group (`sudo usermod -aG docker $USER`, then log out and back in). |
| Python | 3.11 | conda or venv |
| Disk | ~2 GB | Docker images (Kafka ≈ 240 MB, Chroma ≈ 190 MB compressed) + race data (tens of MB per race) |

## Setup

```bash
git clone https://github.com/Jrejorio/data_stream_f1.git
cd data_stream_f1
```

Python environment — **either** conda:
```bash
conda create -n f1stream -c conda-forge python=3.11 requests python-confluent-kafka python-dotenv tqdm pandas -y
conda activate f1stream
```
**or** venv + pip:
```bash
python3.11 -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
```

## Run

All commands are run **from the repository root** (paths such as `data/raw/` are relative to it).

**1. Start the infrastructure** (Kafka + Chroma) and wait until Kafka is healthy:
```bash
docker compose up -d --wait
```
| Service | Address (from your machine) | Address (from another container) |
|---|---|---|
| Kafka | `localhost:9092` | `kafka:29092` |
| Chroma | `http://localhost:8000` | `http://chroma:8000` |
| Kafka UI (optional) | `http://localhost:8080` | — |

Kafka UI is not started by default; start it with `docker compose --profile ui up -d`.

**2. Download the data and replay the races:**
```bash
python main.py
```
`main.py`:
1. creates the Kafka topics (an "already exists" error on a second run is harmless),
2. downloads every endpoint of each session in `SESSION_KEYS` that is not already in `data/raw/` (OpenF1 is rate-limited: if an endpoint prints `429`, simply run the script again, already-downloaded files are skipped),
3. replays each session into Kafka, one after the other, at `REPLAY_SPEED` × real time.

Settings are constants at the top of `main.py`:

| Constant | Meaning | Value |
|---|---|---|
| `SESSION_KEYS` | OpenF1 sessions to download and replay | `[9636, 9877, 9947]` |
| `REPLAY_SPEED` | 1 = real time, 10 = ten times faster | `2000` (fast test run; use `10` for the demo) |

**3. Stop:**
```bash
docker compose down        # stop and remove containers — topics and Chroma data are KEPT (named volumes)
docker compose down -v     # same, and DELETE all Kafka topics/offsets and Chroma data (clean slate)
```
Every run of `main.py` appends a full copy of the races to the topics. To start from empty topics, use `docker compose down -v` then `docker compose up -d --wait`.

## Check what is in Kafka

```bash
# list topics
docker exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list

# number of messages per partition (sum = messages in the topic)
docker exec kafka /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server localhost:9092 --topic f1.race_control

# read the first 5 messages of a topic, with key and partition
docker exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 \
  --topic f1.race_control --from-beginning --max-messages 5 \
  --formatter-property print.key=true --formatter-property print.partition=true

# watch the replay clock live (start before main.py)
docker exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic f1.clock
```

---

## Races

| Role | Race | `session_key` | Why |
|---|---|---|---|
| **Demo** | 2024 São Paulo GP | **9636** | Wet race, red flag, safety cars + VSC, penalties; all endpoints have data |
| Eval 1 | 2025 Mexico City GP | **9877** | Many penalties and investigations, VSC, most overtakes |
| Eval 2 | 2025 British GP | **9947** | Wet, safety cars + VSCs, penalties, most race-control messages |

The 2023 Australian GP (7787) was considered first but OpenF1 has **no `pit` data** for it.

Data checks and message counts per race: [`docs/PLAN.md` §2 "Sessions"](docs/PLAN.md).

---


## Repository layout
```
data_stream_f1/
├── docker-compose.yml          Kafka (KRaft) + Chroma + optional Kafka UI
├── requirements.txt
├── main.py                     entry point: create topics, download, replay
├── scripts/
│   └── download_session.py     OpenF1 downloader (cached, rate-limited)
├── src/
│   └── producer/
│       └── replay.py           topic creation, merge into timeline, Kafka replay
└── data/raw/<session_key>/     downloaded JSON (not committed)
```

## Indexing — Member B

Run from the repository root, with the infrastructure started:
```bash
python rules/index_rules.py         # once: FIA Sporting Regulations → collection f1_rules
python -m src.consumer.indexer      # leave it running, then start main.py in another terminal
```
The indexer reads all `f1.*` topics and writes in two places:

| Destination | Content | Answers |
|---|---|---|
| ChromaDB, collection `f1_events` | one sentence per event (race control, pit stops, overtakes, tyres, rain changes, final result) | "What happened?" |
| SQLite, `data/state.db` | latest values only: position, gaps, tyres, lap, track status, weather | "Where do things stand?" |

- `src/consumer/templates.py`: event → sentence
- `src/consumer/state.py`: race state (SQLite)
- `src/consumer/indexer.py`: main loop

Kafka offsets are committed after writing, and the document id is the `event_id`: after a crash the indexer resumes where it stopped, without loss or duplicates. If ChromaDB is down, it retries every 2 s. Ctrl+C writes the produced → indexed latency to `eval/results/`.

For a clean slate, also delete the state file: `docker compose down -v && rm -f data/state.db` (this also deletes `f1_rules`, so run `index_rules.py` again).

## RAG app and evaluation — Member C
*To be completed.*

## Known limitations
- Data source: OpenF1 historical API; coverage varies by race (e.g. no `pit` data for 7787).
- `lap` is only set when OpenF1 provides `lap_number` (race_control, laps, pit).
- One message key for all events: simple and ordered per topic, but only one of the three partitions is used.
- The downloader does not retry rate-limited requests automatically; re-running it fetches only the missing files.
