"""The whole RAG chain: question -> retriever -> prompt -> LLM -> answer."""
import time

from src.rag.llm import generate
from src.rag.prompt import build_messages
from src.rag.retriever import retrieve


def answer(question, session_key, db):
    """Answer a question at the current replay time, and keep the sources and the timings."""
    start = time.time()
    context = retrieve(question, session_key, db)
    retrieved = time.time()
    system_prompt, user_prompt = build_messages(question, **context)
    text = generate(system_prompt, user_prompt)
    return {"text": text, "context": context,
            "retrieval_seconds": retrieved - start, "llm_seconds": time.time() - retrieved}
