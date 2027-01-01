"""Write the two messages sent to the LLM: its instructions, then the race data and the question."""
from datetime import datetime, timezone


def format_clock(now_ts: float) -> str:
    """Format a Unix timestamp (in seconds) as an HH:MM:SS UTC string."""
    now = datetime.fromtimestamp(now_ts, tz=timezone.utc)
    return now.strftime("%H:%M:%S")


IDENTITY_BLOC = (
    "You are a live Formula 1 play-by-play commentator and analyst "
    "answering questions about an ongoing race."
)

SKILLS_BLOC = (
    "Your expertise covers drivers, teams, lap times, positions, race strategies, "
    "performance metrics, and FIA Sporting Regulations. "
    "You only answer questions related to Formula 1."
)

FORMAT_BLOC = """Answer in a clear, concise, and engaging commentator style.
- Reply in the same language as the user's question (French or English).
- Start your response with:
  - English: "{opener_en} ..."
  - French: "{opener_fr} ..."
- Cite the exact timestamps of the events you reference (e.g., [15:42:10 UTC]).
- For any penalty, flag, or investigation, explain the rule basis using the provided FIA Sporting Regulations extracts and explicitly cite the article number and regulation year when provided (e.g., "Article 57.1 (2024)"). Never invent an article number or year absent from the extracts."""

CONSTRAINTS_BLOC = """Strict rules:
- Use ONLY the data provided in the prompt. Never use pre-trained knowledge about the race or its final outcome.
- Do not make assumptions or speculations. If the provided data is not enough to answer, keep the required opening timestamp and say you do not know (English: "{opener_en} I don't know based on the available data." / French: "{opener_fr} je ne dispose pas d'assez d'informations pour répondre.").
- If the question is not about Formula 1, briefly decline and state that you only answer Formula 1 questions.
- Never use filler phrases like "Excellent question!" or "Great question!".
- Avoid unexplained jargon or abbreviations; if you use a technical term, explain it simply."""

SYSTEM_PROMPT = "\n\n".join([
    IDENTITY_BLOC,
    SKILLS_BLOC,
    FORMAT_BLOC,
    CONSTRAINTS_BLOC,
])


def _format_race_moment(current_lap: int | None, current_time: str) -> tuple[str, str, str]:
    """Return header label plus English and French opening prefixes."""
    if current_lap is None or current_lap <= 0:
        return (
            f"Pre-race | {current_time} UTC",
            f"Before race start, {current_time} UTC,",
            f"Avant le départ, {current_time} UTC,",
        )
    return (
        f"Lap {current_lap} | {current_time} UTC",
        f"As of Lap {current_lap}, {current_time} UTC,",
        f"Au tour {current_lap}, {current_time} UTC,",
    )


def build_messages(
    question: str,
    now_ts: float,
    current_lap: int | None,
    state_snapshot: str,
    event_docs: list[str],
    rule_docs: list[str],
) -> tuple[str, str]:
    """Build the (system_prompt, user_prompt) pair for the RAG model."""
    current_time = format_clock(now_ts)
    race_moment, opener_en, opener_fr = _format_race_moment(current_lap, current_time)

    clean_snapshot = state_snapshot.strip() if state_snapshot else ""
    if not clean_snapshot:
        clean_snapshot = "No state snapshot available yet."

    clean_events = [doc.strip() for doc in event_docs if doc and doc.strip()]
    clean_rules = [doc.strip() for doc in rule_docs if doc and doc.strip()]

    event_text = (
        "\n".join(f"- {doc}" for doc in clean_events)
        if clean_events
        else "No recent events."
    )
    rule_text = (
        "\n".join(f"- {doc}" for doc in clean_rules)
        if clean_rules
        else "No specific FIA regulations retrieved."
    )

    system_prompt = SYSTEM_PROMPT.format(
        opener_en=opener_en,
        opener_fr=opener_fr,
    )

    user_prompt = "\n\n".join([
        f"### Current Race State ({race_moment})\n{clean_snapshot}",
        f"### Recent Race Events (up to {current_time} UTC)\n{event_text}",
        f"### Relevant FIA Sporting Regulations\n{rule_text}",
        f"### User Question\n{question.strip()}",
    ])

    return system_prompt, user_prompt
