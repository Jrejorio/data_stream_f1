"""Find the context needed to answer a question about the race, at the current replay time."""
import math
import re

import chromadb

from src.consumer.state import get_drivers, get_race
from src.rag.llm import translate_query_to_english

#HYPERPARAMETERS
SIMILAR_EVENTS = 30   # candidates close to the question, over the whole race so far
RECENT_EVENTS = 10    # candidates that just happened
RECENT_SECONDS = 120  # what "just happened" means, in race time
MAX_EVENTS = 10       # events finally given to the LLM, half of them from race control
MAX_RULES = 3         # articles of the FIA regulations given to the LLM
ALPHA = 0.5           # 1 = only similarity, 0 = only recency
TAU = 300             # seconds after which the recency score is divided by e (about 2.7)

# One of these words in the question = it is in French, and has to be translated.
FRENCH_WORDS = {"le", "les", "est", "qui", "que", "quel", "quelle", "quels", "quelles",
                "pourquoi", "comment", "quand", "combien", "où"}

# The regulations do not use the same words as the race messages.
RULE_WORDS = {
    "RED FLAG": "suspending the race, red flags",
    "VIRTUAL SAFETY CAR": "VSC procedure initiated",
    "TRACK LIMITS": "drivers must use the track and may not leave the track without a justifiable reason",
    "COLLISION": "incident caused a collision, penalty imposed by the stewards",
}


def connect_chroma():
    """Return the two collections: race events and FIA rules."""
    client = chromadb.HttpClient(host="localhost", port=8000)
    return client.get_or_create_collection("f1_events"), client.get_or_create_collection("f1_rules")


def to_english(question):
    """Translate a French question, because the events and the rules are in English."""
    words = re.findall(r"\w+", question.lower())
    if FRENCH_WORDS.intersection(words):
        return translate_query_to_english(question)
    return question


def add_driver_codes(question, drivers):
    """Add "CAR 16 (LEC)" when the question says "Leclerc", because events use this code."""
    for driver in drivers:
        for word in (driver["full_name"] or "").split():
            if word.isupper() and word.lower() in question.lower():
                question += f" CAR {driver['driver_number']} ({driver['acronym']})"
    return question


def find_lap(question):
    """"What happened on lap 30?" -> 30, or None."""
    match = re.search(r"\blap (\d+)", question.lower())
    return int(match.group(1)) if match else None


def query_events(collection, question, count, filters):
    """Events that respect all the filters, the closest to the question first."""
    result = collection.query(query_texts=[question], n_results=count, where={"$and": filters})
    events = []
    for text, metadata, distance in zip(result["documents"][0], result["metadatas"][0], result["distances"][0]):
        events.append({"text": text, "ts": metadata["ts"], "endpoint": metadata["endpoint"],
                       "similarity": 1 - distance / 2})
    return events


def event_score(event, now, alpha):
    """Mix of similarity (close to the question) and recency (close to now)."""
    recency = math.exp(-(now - event["ts"]) / TAU)
    return alpha * event["similarity"] + (1 - alpha) * recency


def search_events(collection, question, session_key, now, alpha=ALPHA):
    """The best events for this question, never later than `now`."""
    past = [{"session_key": session_key}, {"ts": {"$lte": now}}]
    lap = find_lap(question)
    if lap is not None:
        return query_events(collection, question, MAX_EVENTS, past + [{"lap": lap}])

    race_control = {"endpoint": "race_control"}
    other = {"endpoint": {"$ne": "race_control"}}
    recent = {"ts": {"$gte": now - RECENT_SECONDS}}
    best = []
    # Half of the places for race control: these messages explain the "why".
    for kind in (race_control, other):
        candidates = query_events(collection, question, SIMILAR_EVENTS, past + [kind])
        candidates += query_events(collection, question, RECENT_EVENTS, past + [kind, recent])
        candidates = {event["text"]: event for event in candidates}  # removes duplicates
        ranked = sorted(candidates.values(), key=lambda event: event_score(event, now, alpha), reverse=True)
        best += ranked[:MAX_EVENTS // 2]
    return best


def search_rules(collection, question, events, year):
    """Articles of the right year, close to the question and to its best event."""
    query = question
    if events:
        query += " " + events[0]["text"].split("] ")[1]  # without "[Lap 30 | 16:32:53 UTC]"
    for race_word, rule_word in RULE_WORDS.items():
        if race_word in query.upper():
            query += " " + rule_word
    result = collection.query(query_texts=[query], n_results=MAX_RULES, where={"year": year})
    return [f"[{year}] {text}" for text in result["documents"][0]]


def describe_gap(gap):
    """18.2049 -> "18.2 s", "+1 LAP" stays the same."""
    return gap if isinstance(gap, str) else f"{gap:.1f} s"


def describe_state(race, drivers):
    """Text version of the race state: track, weather, then one line per driver."""
    weather = "rain" if race["rainfall"] else "dry"
    lines = [f"{race['name']} | Track status: {race['track_status']} | Weather: {weather}, "
             f"track {race['track_temp']} C"]
    for driver in drivers:
        line = (f"P{driver['position']} #{driver['driver_number']} {driver['acronym']} "
                f"= {driver['full_name']} ({driver['team']})")
        if driver["gap_to_leader"]:
            line += f", {describe_gap(driver['gap_to_leader'])} behind the leader"
        if driver["compound"] is not None and race["current_lap"] is not None:
            age = driver["tyre_age_start"] + race["current_lap"] - driver["stint_lap"]
            line += f", {driver['compound']} tyres ({age} laps old)"
        lines.append(line)
    return "\n".join(lines)


def retrieve(question, session_key, db):
    """Everything build_messages() of prompt.py needs, except the question itself."""
    events_collection, rules_collection = connect_chroma()
    race = get_race(db, session_key)
    drivers = get_drivers(db, session_key)

    now = race["now_ts"]
    query = add_driver_codes(to_english(question), drivers)
    events = search_events(events_collection, query, session_key, now)
    rules = search_rules(rules_collection, query, events, race["year"])
    events.sort(key=lambda event: event["ts"])  # the LLM reads them in race order
    return {
        "now_ts": now,
        "current_lap": race["current_lap"],
        "state_snapshot": describe_state(race, drivers),
        "event_docs": [event["text"] for event in events],
        "rule_docs": rules,
    }
