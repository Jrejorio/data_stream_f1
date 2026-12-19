import requests
import json
from pathlib import Path
import time

ENDPOINTS = ["race_control", "laps", "pit", "stints", "overtakes", "position", "intervals", "weather", "drivers", "sessions", "session_result"]

def get_raw_data(session_key):
    status_codes = {}
    for endpoint in ENDPOINTS:
        path = Path(f"data/raw/{session_key}/{endpoint}.json")
        if path.exists():
            continue
        else:
            path.parent.mkdir(parents=True, exist_ok=True)
            response = requests.get(f"https://api.openf1.org/v1/{endpoint}?session_key={session_key}", timeout=10)
            value = response.status_code
            if value == 200:
                path.write_text(json.dumps(response.json()))
                print(f"{value} : {endpoint} downloaded succesfully !")
            elif value == 404:
                print(f"{value} : {endpoint} not found")
            elif value == 422:
                print(f"{value} : bad params for {endpoint}")
            elif value == 429:
                print(f"{value} : {endpoint} rate limit")
            time.sleep(0.5)

