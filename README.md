# data_stream_f1 — Live F1 Play-by-Play Analyst

A streaming RAG system that follows a Formula 1 race "live" and answers questions about it, in English or French.

Past races from the [OpenF1 API](https://openf1.org) are replayed through **Kafka** as if they were happening now. Each event is indexed in **ChromaDB**, and a **Streamlit** page answers questions such as *"Why did Piastri get a penalty?"*, using only what has already happened in the replay and the FIA Sporting Regulations.

> **Why a replay?** OpenF1 live data requires a paid plan and only exists during race weekends. Replaying a past race with its original timestamps produces the same kind of stream. A live producer could replace the replay without any change in the rest of the system.

```
OpenF1 API (past races)          FIA Sporting Regulations (PDF)
   │ scripts/download_session.py           │ rules/index_rules.py
   ▼                                       │
data/raw/<session_key>/*.json              │
   │ src/producer/replay.py                │
   ▼                                       │
Kafka: topics f1.<endpoint> + f1.clock     │
   │ src/consumer/indexer.py               │
   ├──► SQLite: current race state         │
   └──► ChromaDB: race events  ◄───────────┘ + regulations
                 │ src/rag/ (retriever → prompt → LLM)
                 ▼
        app.py: Streamlit page
```

## Team

| Member | Work |
|---|---|
| **Grégory** | Streaming: OpenF1 download, Kafka infrastructure, replay producer and its measurements |
| **Paul** | RAG base: indexing of the FIA regulations, prompt, LLM client |
| **Clovis** | Kafka indexer, retriever, evaluation, Streamlit app and live demo |

---

## Installation

Run every command **from the repository root**.

**1. Prerequisites**
- **Docker** with the Compose plugin. Linux: Docker Engine. macOS: Docker Desktop, or Colima (`colima start`).
- **Python 3.11**.
- About 4 GB of disk space, and the ports 8000, 8501 and 9092 free.
- An **LLM API key**. We use [Groq](https://console.groq.com/keys), which has a free plan.

**2. Get the code and install the packages**
```bash
git clone https://github.com/Jrejorio/data_stream_f1.git
cd data_stream_f1
```
With conda:
```bash
conda create -n f1stream python=3.11 -y
conda activate f1stream
pip install -r requirements.txt
```
Or with venv:
```bash
python3.11 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
```

**3. Add your API key**
```bash
cp .env.example .env
```
Open `.env` and write your key after `LLM_API_KEY=`. This file is never committed. Any API compatible with OpenAI's Chat Completions works: change `LLM_BASE_URL` and `LLM_MODEL`.

**4. Start Kafka and ChromaDB**
```bash
docker compose up -d --wait
```

**5. Index the FIA regulations** (once, about 1 minute)
```bash
python rules/index_rules.py
```
The first run also downloads the embedding model (about 80 MB).

---

## Live demo

The demo replays the **2024 São Paulo Grand Prix**: rain, safety cars, a red flag, penalties and a disqualification.

### Launch it

Use three terminals, each with the Python environment activated. Start them in this order.

**Terminal 1: the indexer.** Wait for `Indexer ready`.
```bash
python -m src.consumer.indexer
```
**Terminal 2: the app**, on http://localhost:8501
```bash
streamlit run app.py
```
**Terminal 3: the replay**
```bash
python demo.py
```
`demo.py` downloads the race if needed, jumps to lap 25 in about 10 seconds, then replays the rest at ×10. The first time, the app says "No race yet": reload the page once the replay has started, then choose *São Paulo 2024*.

- **Start again:** press `Ctrl+C` in terminal 3 and run `python demo.py` again. The other two keep running.
- **Stop:** press `Ctrl+C` in the three terminals, then run `docker compose stop`.
- **`Connect to ipv6#[::1]:9092 failed`** at the start is harmless: the Kafka client then connects through IPv4.

### Questions to ask

Follow the **Race time** and the **Lap** shown in the app. Lap 33 lasts for the whole red flag, so only the race time is useful there.

| Race time (UTC) | Lap | Question | Expected answer |
|---|---|---|---|
| 16:31:10 – 16:36 | 29–31 | Why did Piastri get a penalty? | 10 seconds for causing a collision with Lawson at turn 1 (Article 54.3) |
| 16:33 – 16:36 | 30–31 | When was the safety car deployed, and what does the rule say? | At 16:32:53, on lap 30 (Article 55) |
| 16:37:30 – 16:39:30 | 32–33 | Pourquoi la course a-t-elle été arrêtée ? | Red flag at 16:37:22, just after a double yellow flag in sector 14 (Article 57.1) |
| 16:40 – 17:00 | 33 | Who is leading the race and on which tyres? | Ocon, on intermediate tyres |
| 16:48 – 17:01 | 33 | Why was Hulkenberg disqualified? | Black flag at 16:47:33: he continued on track after receiving assistance |
| 16:53 – 17:01 | 33 | Who won the race? | **It does not know**: the race is not finished |
| 17:13:30 – 17:18 | 40–42 | What is happening on track right now? | Second safety car, deployed at 17:13:14 |
| 17:20:30 – 17:25 | 43–46 | Who is leading the race, and by how much? | Verstappen, who has just passed Ocon |
| after 17:57 | 69 | Who won the race? | Verstappen |

- The red flag comes a little more than 1 minute after lap 25, and the end of the race after about 10 minutes.
- The wording of the answers changes from one run to the next, but the facts should not.
- "Who won the race?" is asked twice on purpose: the system cannot see the future of the replay.
- The free Groq plan is limited (we observed 100 requests per day and 8,000 tokens per minute). A question uses one request, or two if it is in French, because it is translated first.

---

## Evaluation

20 questions on 3 races (`eval/questions.json`), each one asked at a precise moment of the race.

To run it again, index the three races first. With the indexer running in another terminal:
```bash
python main.py
```
This downloads the races that are not in `data/raw/` and replays them at ×2000 (about 1 minute in total). When the indexer prints nothing more:
```bash
python -m eval.evaluate_retrieval    # 1 minute, LLM used only to translate the French questions
python -m eval.evaluate_answers      # 7 minutes, with pauses to respect the free Groq plan
```

| Version of the search | Expected event found | Events from the future |
|---|---|---|
| Similarity only | 13/16 | 61/194 |
| + time filter | 13/16 | 0/194 |
| **+ recency (ours)** | **15/16** | **0/194** |

When an article of the regulations is expected, it is found 8 times out of 8. The median answer time is 1.6 s (search + LLM). The details are in `eval/results/retrieval.json` and `eval/results/answers.json`. The translation of the French questions can change the count of future events slightly in the first row.

| Race | `session_key` | Why this race |
|---|---|---|
| 2024 São Paulo GP (demo) | 9636 | Rain, red flag, safety cars, penalties |
| 2025 Mexico City GP | 9877 | Many penalties and investigations, virtual safety car |
| 2025 British GP | 9947 | Rain, safety cars, most race control messages |

---

## How it works

**1. Producer.** `replay.py` merges the OpenF1 files of a race into one list sorted by time, and sends each event to the topic `f1.<endpoint>` with its original spacing divided by the speed. It also sends one `f1.clock` message per second of race: this is the "now" of the whole system. Lap times are removed, because a lap is sent when it starts and they would leak the future.

**2. Indexer.** `indexer.py` reads all the topics and writes in two places:

| Destination | Content | Answers |
|---|---|---|
| ChromaDB, collection `f1_events` | one sentence per event (race control, pit stops, overtakes, tyres, rain, final result) | "What happened?" |
| SQLite, `data/state.db` | latest values only (positions, gaps, tyres, lap, track status, weather) | "Where do things stand?" |

Kafka offsets are committed after writing, and the document id is the `event_id`: after a crash, the indexer resumes without loss or duplicates.

**3. RAG.** For each question:
1. `retriever.py` finds 10 events and 3 extracts of the regulations of the right year. Events are ranked by `0.5 × similarity + 0.5 × exp(-age / 300 s)`, and only those with `ts <= replay clock` are allowed.
2. `prompt.py` builds the prompt: race state, events, regulations, question.
3. `llm.py` calls the LLM, and `answer.py` chains the three steps.

## Repository layout

```
data_stream_f1/
├── app.py                      Streamlit page: live standings, questions and answers
├── demo.py                     live demo: jump to lap 25, then replay at ×10
├── main.py                     download the 3 races and replay them at ×2000
├── docker-compose.yml          Kafka, ChromaDB, optional Kafka UI
├── requirements.txt            Python packages
├── .env.example                LLM settings, to copy to .env
├── scripts/
│   └── download_session.py     download a race from OpenF1 to data/raw/
├── rules/
│   ├── index_rules.py          FIA regulations: PDF → articles → ChromaDB
│   └── *.pdf                   2024 and 2025 Sporting Regulations
├── src/
│   ├── producer/
│   │   └── replay.py           create the topics, merge the files, replay into Kafka
│   ├── consumer/
│   │   ├── indexer.py          main loop: Kafka → ChromaDB + SQLite
│   │   ├── templates.py        event (JSON) → sentence
│   │   └── state.py            current race state in SQLite
│   └── rag/
│       ├── retriever.py        find the events, the regulations and the race state
│       ├── prompt.py           instructions and data given to the LLM
│       ├── llm.py              LLM call, translation of French questions
│       └── answer.py           whole chain: question → answer, sources, timings
├── eval/
│   ├── questions.json          20 questions with the expected events and answers
│   ├── evaluate_retrieval.py   compare three versions of the search
│   ├── evaluate_answers.py     answer the 20 questions with the whole chain
│   └── results/                results of the evaluation and of the replays
└── data/                       downloaded races and race state (not committed)
```

## Useful commands

```bash
# Kafka UI on http://localhost:8080
docker compose --profile ui up -d

# list the topics
docker exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list

# read the first 5 race control messages
docker exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 \
  --topic f1.race_control --from-beginning --max-messages 5

# delete everything (Kafka, ChromaDB, race state), then start again from step 4 of the installation
docker compose --profile ui down -v && rm -f data/state.db
```
Each replay and each indexer run writes its measurements (throughput, latency) in `eval/results/`. These files are not committed, except the three reference replays at ×2000.

## Known limitations
- The data rarely states the cause of an event, and the LLM sometimes guesses it from nearby events. "Why is the safety car out?" is a typical example.
- Overtakes have no lap number in OpenF1, so they are missing from answers to "What happened on lap 30?".
- Retired drivers keep their last known position and gap in the standings.
- The small delays of the replay add up: a ×10 replay runs at about ×9 in practice.
- All the events have the same Kafka key. This keeps them in order within a topic, but only one of the three partitions is used.
