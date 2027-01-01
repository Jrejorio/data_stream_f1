"""Download the races, then replay them into Kafka one after the other. Run: python main.py"""
from scripts.download_session import get_raw_data
from src.producer.replay import create_topics, merge, replay

SESSION_KEYS = [9636, 9877, 9947]
REPLAY_SPEED = 2000

create_topics()
for session_key in SESSION_KEYS:
    get_raw_data(session_key)
    replay(merge(session_key), REPLAY_SPEED)
