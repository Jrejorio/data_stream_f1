"""Web page: live race on the right, questions on the left. Run: streamlit run app.py"""
import streamlit as st

from src.consumer.state import get_drivers, get_race, get_races, open_db, tyre_age
from src.rag.answer import answer
from src.rag.prompt import format_clock
from src.rag.retriever import describe_gap

REFRESH_SECONDS = 2


@st.fragment(run_every=REFRESH_SECONDS)
def show_race(session_key):
    """Race status and standings. Streamlit runs only this function again, every 2 seconds."""
    db = open_db()
    race = get_race(db, session_key)
    drivers = get_drivers(db, session_key)
    db.close()
    if race is None or race["now_ts"] is None:
        st.info("Waiting for the replay...")
        return

    st.subheader(f"Track status: {race['track_status'] or 'not started'}")
    lap, clock, weather = st.columns(3)
    lap.metric("Lap", race["current_lap"])
    clock.metric("Race time (UTC)", format_clock(race["now_ts"]))
    weather.metric("Weather", "Rain" if race["rainfall"] else "Dry")

    st.dataframe([{
        "Pos": driver["position"],
        "Driver": driver["full_name"],
        "Team": driver["team"],
        "Gap": describe_gap(driver["gap_to_leader"]) if driver["gap_to_leader"] else "",
        "Tyres": driver["compound"],
        "Age (laps)": tyre_age(race, driver),
    } for driver in drivers], hide_index=True, height=740)


def show_answer(result):
    """The answer, the time it took, and the sources given to the LLM."""
    st.markdown(result["text"])
    st.caption(f"Search {result['retrieval_seconds']:.1f} s, LLM {result['llm_seconds']:.1f} s")
    with st.expander("Sources"):
        st.markdown("**Race events**")
        for event in result["context"]["event_docs"]:
            st.text(event)
        st.markdown("**FIA regulations**")
        for rule in result["context"]["rule_docs"]:
            st.text(rule)


def ask(question, session_key):
    """Send the question to the RAG chain. An error is shown on the page, without stopping it."""
    db = open_db()
    try:
        with st.spinner("Searching the race data..."):
            return answer(question, session_key, db)
    except Exception as error:
        st.error(f"No answer: {error}")
    finally:
        db.close()


st.set_page_config(page_title="F1 live analyst", layout="wide")
st.title("F1 live analyst")

db = open_db()
races = {race["session_key"]: race["name"] for race in get_races(db)}
db.close()
if not races:
    st.info("No race yet: start the indexer and the replay, then reload the page.")
    st.stop()

session_key = st.selectbox("Race", races, format_func=races.get)
questions, live = st.columns(2)

with live:
    show_race(session_key)

with questions:
    with st.form("question", clear_on_submit=True):
        question = st.text_input("Your question, in English or French", placeholder="Why is the safety car out?")
        sent = st.form_submit_button("Ask")

    # Streamlit runs the whole file again at each click: session_state keeps the past answers.
    history = st.session_state.setdefault("history", [])
    if sent and question:
        result = ask(question, session_key)
        if result:
            history.insert(0, (question, result))
    for past_question, result in history:
        st.subheader(past_question)
        show_answer(result)
