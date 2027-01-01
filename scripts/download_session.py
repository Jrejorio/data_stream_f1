"""Download the races from the OpenF1 API, once: the files are kept in data/raw/."""
import json
import time
from pathlib import Path

import requests

ENDPOINTS = ["race_control", "laps", "pit", "stints", "overtakes", "position",
             "intervals", "weather", "drivers", "sessions", "session_result"]
RETRY_SECONDS = 10  # waiting time when OpenF1 answers "too many requests"


def get_raw_data(session_key):
    """Download every file of a race that is not already there."""
    for endpoint in ENDPOINTS:
        path = Path(f"data/raw/{session_key}/{endpoint}.json")
        if path.exists():
            continue
        url = f"https://api.openf1.org/v1/{endpoint}?session_key={session_key}"
        response = requests.get(url, timeout=30)
        while response.status_code == 429:
            print(f"{endpoint}: rate limit, new try in {RETRY_SECONDS} s")
            time.sleep(RETRY_SECONDS)
            response = requests.get(url, timeout=30)
        response.raise_for_status()
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(json.dumps(response.json()))
        print(f"{session_key}/{endpoint} downloaded")
        time.sleep(0.5)
