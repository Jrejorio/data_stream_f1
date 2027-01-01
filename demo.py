"""Live demo: jump to an interesting moment of the race, then replay it slowly. Run: python demo.py"""
from datetime import datetime

from scripts.download_session import get_raw_data
from src.consumer.state import open_db, reset_race
from src.producer.replay import create_topics, merge, replay

SESSION_KEY = 9636                         # São Paulo 2024
START = "2024-11-03T16:25:00+00:00"        # lap 25: VSC, safety car and red flag in the next 12 minutes
SPEED = 10                                 # 1 real minute = 10 race minutes
FAST = 2000                                # speed used to reach START

start_ts = datetime.fromisoformat(START).timestamp()
get_raw_data(SESSION_KEY)  # does nothing if the files are already there
events = merge(SESSION_KEY)
reset_race(open_db(), SESSION_KEY)
create_topics()
replay([event for event in events if event["ts"] < start_ts], FAST)
replay([event for event in events if event["ts"] >= start_ts], SPEED)
