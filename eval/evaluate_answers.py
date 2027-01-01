"""Ask the 20 questions to the whole RAG chain, and save the answers so that we can grade them."""
import json
import re
import statistics
import time
from datetime import datetime
from pathlib import Path

from eval.evaluate_retrieval import QUESTIONS_FILE, state_at
from src.rag.answer import answer
from src.rag.prompt import format_clock

RESULTS_FILE = Path("eval/results/answers.json")
PAUSE_SECONDS = 20  # the free Groq plan accepts 8,000 tokens per minute


def invented_citations(text, context):
    """Times and article numbers quoted in the answer but absent from the context."""
    events = " ".join(context["event_docs"]) + format_clock(context["now_ts"])
    rules = " ".join(context["rule_docs"])
    times = re.findall(r"\d{2}:\d{2}:\d{2}", text)
    articles = re.findall(r"Article\s(\d+\.\d+)", text)
    return [t for t in times if t not in events] + [a for a in articles if a not in rules]


def main():
    answers = []
    for question in json.loads(QUESTIONS_FILE.read_text()):
        db = state_at(question["session_key"], datetime.fromisoformat(question["now"]).timestamp())
        result = answer(question["question"], question["session_key"], db)
        answers.append({
            "id": question["id"],
            "question": question["question"],
            "reference": question["reference"],
            "answer": result["text"],
            "invented_citations": invented_citations(result["text"], result["context"]),
            "retrieval_seconds": round(result["retrieval_seconds"], 2),
            "llm_seconds": round(result["llm_seconds"], 2),
        })
        RESULTS_FILE.write_text(json.dumps(answers, indent=2, ensure_ascii=False))
        print(f"question {question['id']}: {result['text']}\n", flush=True)
        time.sleep(PAUSE_SECONDS)

    totals = [item["retrieval_seconds"] + item["llm_seconds"] for item in answers]
    print(f"answer time: median {statistics.median(totals):.1f} s, max {max(totals):.1f} s")
    print(f"answers with an invented citation: {sum(bool(item['invented_citations']) for item in answers)}")


if __name__ == "__main__":
    main()
