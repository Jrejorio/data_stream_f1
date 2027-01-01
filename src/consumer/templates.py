"""Turn race events (JSON) into short sentences that can be embedded."""
from datetime import datetime, timezone


def driver_name(number, names):
    """16 -> "#16 LEC (Ferrari)"."""
    return names.get(number, f"#{number}")


def event_lap(event):
    """Lap of the event, or None if unknown."""
    if event["endpoint"] == "stints":
        return event["payload"]["lap_start"]
    return event["lap"]


def prefix(event):
    """Start of every sentence: "[Lap 30 | 16:32:53 UTC]"."""
    time_text = datetime.fromtimestamp(event["ts"], tz=timezone.utc).strftime("%H:%M:%S")
    lap = event_lap(event)
    if lap is None:
        return f"[{time_text} UTC]"
    return f"[Lap {lap} | {time_text} UTC]"


def race_control_text(event, names):
    return f"RACE CONTROL: {event['payload']['message']}"


def pit_text(event, names):
    payload = event["payload"]
    text = f"PIT STOP: {driver_name(event['driver_number'], names)} pitted"
    if payload.get("stop_duration") is not None:
        text += f", stationary for {payload['stop_duration']} s"
    if payload.get("lane_duration") is not None:
        text += f", {payload['lane_duration']} s in the pit lane"
    return text


def overtake_text(event, names):
    payload = event["payload"]
    overtaking = driver_name(payload["overtaking_driver_number"], names)
    overtaken = driver_name(payload["overtaken_driver_number"], names)
    return f"OVERTAKE: {overtaking} passed {overtaken}, now P{payload['position']}"


def stint_text(event, names):
    payload = event["payload"]
    return (f"TYRES: {driver_name(event['driver_number'], names)} starts stint "
            f"{payload['stint_number']} on {payload['compound']} tyres "
            f"({payload['tyre_age_at_start']} laps old)")


def weather_text(event, names):
    if event["payload"]["rainfall"]:
        return "WEATHER: rain has started"
    return "WEATHER: rain has stopped"


def result_text(event, names):
    payload = event["payload"]
    driver = driver_name(event["driver_number"], names)
    if payload.get("dsq"):
        return f"FINAL RESULT: {driver} was disqualified"
    if payload.get("dns"):
        return f"FINAL RESULT: {driver} did not start"
    if payload.get("dnf"):
        return f"FINAL RESULT: {driver} did not finish"
    return f"FINAL RESULT: {driver} finished P{payload['position']}"


# Endpoints that are not listed here only update the race state.
TEMPLATES = {
    "race_control": race_control_text,
    "pit": pit_text,
    "overtakes": overtake_text,
    "stints": stint_text,
    "weather": weather_text,
    "session_result": result_text,
}


def event_to_text(event, names):
    """Full sentence for one event."""
    template = TEMPLATES[event["endpoint"]]
    return f"{prefix(event)} {template(event, names)}"
