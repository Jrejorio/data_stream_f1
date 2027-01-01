"""Does the retriever find the right events and rules? Three versions are compared, without the LLM."""
import json
from datetime import datetime
from pathlib import Path

from src.consumer.state import get_drivers, get_race, open_db, update_state
from src.producer.replay import merge
from src.rag.retriever import add_driver_codes, connect_chroma, search_events, search_rules, to_english

QUESTIONS_FILE = Path("eval/questions.json")
RESULTS_FILE = Path("eval/results/retrieval.json")
END_OF_TIME = 9e9  # no event is later: this disables the time filter

# alpha = 1 ranks by similarity only, 0.5 is our mix of similarity and recency.
VERSIONS = {
    "1. similarity only": {"time_filter": False, "alpha": 1},
    "2. + time filter": {"time_filter": True, "alpha": 1},
    "3. + recency (ours)": {"time_filter": True, "alpha": 0.5},
}


def state_at(session_key, now):
    """Race state at a given moment, rebuilt in memory from the raw files, without Kafka."""
    db = open_db(":memory:")
    for event in merge(session_key):
        if event["ts"] > now:
            break
        update_state(db, event)
    return db


def check_question(question, query, race, version, collections):
    """Search with one version, and compare with what was expected."""
    events_collection, rules_collection = collections
    now = datetime.fromisoformat(question["now"]).timestamp()
    search_time = now if version["time_filter"] else END_OF_TIME
    events = search_events(events_collection, query, question["session_key"], search_time, version["alpha"])
    rules = search_rules(rules_collection, query, events, race["year"])

    event_found = rule_found = None  # None = nothing was expected
    if question["expected_event"]:
        event_found = any(question["expected_event"] in event["text"] for event in events)
    if question["expected_rules"]:
        rule_found = any(f"Article {number}" in rule for rule in rules for number in question["expected_rules"])
    return {
        "id": question["id"],
        "session_key": question["session_key"],
        "event_found": event_found,
        "rule_found": rule_found,
        "events": len(events),
        "future_events": sum(event["ts"] > now for event in events),
    }


def summarize(checks):
    """Totals of one version over all the questions."""
    event_checks = [check["event_found"] for check in checks if check["event_found"] is not None]
    rule_checks = [check["rule_found"] for check in checks if check["rule_found"] is not None]
    return {
        "events_found": f"{sum(event_checks)}/{len(event_checks)}",
        "rules_found": f"{sum(rule_checks)}/{len(rule_checks)}",
        "future_events": f"{sum(check['future_events'] for check in checks)}/{sum(check['events'] for check in checks)}",
        "questions_with_future": f"{sum(check['future_events'] > 0 for check in checks)}/{len(checks)}",
    }


def main():
    questions = json.loads(QUESTIONS_FILE.read_text())
    collections = connect_chroma()
    checks = {name: [] for name in VERSIONS}
    for question in questions:
        db = state_at(question["session_key"], datetime.fromisoformat(question["now"]).timestamp())
        race = get_race(db, question["session_key"])
        query = add_driver_codes(to_english(question["question"]), get_drivers(db, question["session_key"]))
        for name, version in VERSIONS.items():
            checks[name].append(check_question(question, query, race, version, collections))
        print(f"question {question['id']}/{len(questions)}: {query}")

    summary = {name: summarize(checks[name]) for name in VERSIONS}
    for name, numbers in summary.items():
        print(name, numbers)
    RESULTS_FILE.write_text(json.dumps({"summary": summary, "details": checks}, indent=2))


if __name__ == "__main__":
    main()
