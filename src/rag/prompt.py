from datetime import datetime, timezone

def format_clock(now_ts: float) -> str:
    """Format a timestamp into a human-readable string."""
    current_timezone = timezone.utc
    now = datetime.fromtimestamp(now_ts, tz=current_timezone)
    return datetime.strftime(now, "%H:%M:%S")



IDENTITY_BLOC = """You are a live Formula 1 play-by-play commentator and analyst answering questions about an ongoing race."""

SKILLS_BLOC = """Your expertise covers drivers, teams, lap times, positions, race strategies, performance metrics, and FIA Sporting Regulations. You only answer questions related to Formula 1."""

FORMAT_BLOC = """Answer in a clear, concise, and engaging commentator style.
- Always start your response with: "As of Lap {current_lap}, {current_time} UTC, ..."
- Cite the exact timestamps of the events you reference (e.g., [15:42:10 UTC]).
- For any penalty, flag, or investigation, explain the rule basis using the provided FIA Sporting Regulations extracts."""

CONSTRAINTS_BLOC = """Strict rules:
- Use ONLY the data provided in the prompt. Never use pre-trained knowledge about the race or its final outcome.
- Do not make assumptions or speculations. If you do not have enough information to answer, respond with "I don't know."
- Never use filler phrases like "Excellent question!" or "Great question!".
- Avoid unexplained jargon or abbreviations; if you use a technical term, explain it simply."""

SYSTEM_PROMPT = "\n\n".join([
    IDENTITY_BLOC,
    SKILLS_BLOC,
    FORMAT_BLOC,
    CONSTRAINTS_BLOC,
])


def build_messages(question: str, now_ts: float, current_lap: int|None, state_snapshot: str, event_docs: list[str], rule_docs: list[str]):
    "Build the messages for the RAG model based on the provided context and question."
    current_time = format_clock(now_ts)
    if current_lap is None:
        current_lap = 0
    if not state_snapshot:
        state_snapshot = "No state snapshot available yet"
    if not event_docs:
        event_docs = ["No recent events"]
    if not rule_docs:
        rule_docs = ["No specific FIA regulations retrieved."]

    event_text = "\n".join(f"- {doc}" for doc in event_docs)
    rule_text = "\n".join(f"- {doc}" for doc in rule_docs)

    system_prompt = SYSTEM_PROMPT.format(current_lap=current_lap, current_time=current_time)

    user_prompt = f"""### Current Race State (Lap {current_lap} | {current_time} UTC)
    {state_snapshot}
    ### Recent Race Events (up to {current_time} UTC) 
    {event_text}
    ### Relevant FIA Sporting Regulations 
    {rule_text}
    ### User Question
    {question}
    """

    return system_prompt, user_prompt

