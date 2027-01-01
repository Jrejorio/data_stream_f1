import logging
import math
import os
import re
from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any

import chromadb
from dotenv import load_dotenv

from src.rag.llm import translate_query_to_english
from src.rag.prompt import format_clock

load_dotenv()
logger = logging.getLogger(__name__)

_TIMESTAMP_PREFIX_RE = re.compile(r"^\[\d{2}:\d{2}:\d{2}\s+UTC\]\s*")


@dataclass(frozen=True)
class RetrieverConfig:
    """Paramètres de connexion ChromaDB et de recherche/re-ranking."""

    chroma_host: str = "localhost"
    chroma_port: int = 8000
    rules_collection: str = "f1_rules"
    events_collection: str = "f1_events"
    rules_k: int = 5
    events_k: int = 5
    events_fetch_k: int = 15
    recency_weight: float = 0.25
    recency_window_sec: float = 3600.0
    max_rule_distance: float | None = None


@dataclass(frozen=True)
class RetrievalResult:
    """Résultat prêt à injecter dans prompt.build_messages()."""

    search_query: str
    event_docs: list[str]
    rule_docs: list[str]


def _load_config() -> RetrieverConfig:
    """Construit la config ChromaDB depuis l'environnement."""
    chroma_host = os.getenv("CHROMA_HOST", "localhost").strip() or "localhost"
    port_str = os.getenv("CHROMA_PORT", "8000").strip()
    try:
        chroma_port = int(port_str)
    except ValueError as e:
        raise ValueError(f"Invalid CHROMA_PORT value: {port_str!r}") from e
    if not (1 <= chroma_port <= 65535):
        raise ValueError(f"CHROMA_PORT must be between 1 and 65535, got {chroma_port}.")

    rules_collection = (
        os.getenv("CHROMA_RULES_COLLECTION", "f1_rules").strip() or "f1_rules"
    )
    events_collection = (
        os.getenv("CHROMA_EVENTS_COLLECTION", "f1_events").strip() or "f1_events"
    )
    return RetrieverConfig(
        chroma_host=chroma_host,
        chroma_port=chroma_port,
        rules_collection=rules_collection,
        events_collection=events_collection,
    )


def _is_valid_number(value: Any) -> bool:
    """Vérifie qu'une valeur est un nombre fini (en excluant les booléens)."""
    return (
        isinstance(value, (int, float))
        and not isinstance(value, bool)
        and math.isfinite(float(value))
    )


def _get_collection(client: Any, name: str) -> Any | None:
    """Ouvre une collection ChromaDB existante ou retourne None si indisponible."""
    try:
        return client.get_collection(name=name)
    except Exception as e:
        logger.warning("Collection '%s' unavailable (%s).", name, e)
        return None


def _extract_batch(
    results: dict[str, Any],
) -> tuple[list[Any], list[Any], list[Any]]:
    """Extrait proprement (documents, metadatas, distances) de la première requête."""
    raw_docs = results.get("documents") or []
    if not raw_docs or not raw_docs[0]:
        return [], [], []
    docs = raw_docs[0]
    raw_metas = results.get("metadatas") or []
    metas = (
        raw_metas[0]
        if raw_metas and raw_metas[0] is not None
        else [{} for _ in docs]
    )
    raw_dists = results.get("distances") or []
    dists = (
        raw_dists[0]
        if raw_dists and raw_dists[0] is not None
        else [0.0 for _ in docs]
    )
    return docs, metas, dists


def _compute_recency_score(
    distance: float,
    event_ts: float,
    now_ts: float,
    *,
    recency_weight: float,
    recency_window_sec: float,
) -> float:
    """Combine distance sémantique et âge normalisé (plus petit = meilleur)."""
    age_sec = max(0.0, now_ts - event_ts)
    if recency_window_sec <= 0:
        normalized_age = 0.0
    else:
        normalized_age = min(age_sec / recency_window_sec, 1.0)
    return distance + recency_weight * normalized_age


def _format_rule_doc(doc: str, meta: dict[str, Any]) -> str:
    """Formate un extrait réglementaire en '[YYYY] texte'."""
    clean_doc = doc.strip()
    year = meta.get("year")
    if year is not None:
        return f"[{year}] {clean_doc}"
    return clean_doc


def _format_event_doc(doc: str, event_ts: float) -> str:
    """Formate un événement en '[HH:MM:SS UTC] texte' sans dupliquer un préfixe existant."""
    clean_doc = doc.strip()
    if _TIMESTAMP_PREFIX_RE.match(clean_doc):
        return clean_doc
    return f"[{format_clock(event_ts)} UTC] {clean_doc}"


def retrieve_rules(
    collection: Any | None,
    search_query: str,
    *,
    year: int | None = None,
    k: int = 5,
    max_distance: float | None = None,
) -> list[str]:
    """Récupère les extraits de f1_rules filtrés par année et formatés '[YYYY] texte'."""
    clean_query = search_query.strip()
    if collection is None or k <= 0 or not clean_query:
        return []

    try:
        total = collection.count()
    except Exception as e:
        logger.warning("Failed to count rules collection (%s).", e)
        return []
    if total <= 0:
        return []

    query_kwargs: dict[str, Any] = {
        "query_texts": [clean_query],
        "n_results": min(k, total),
        "include": ["documents", "metadatas", "distances"],
    }
    if year is not None:
        query_kwargs["where"] = {"year": year}

    try:
        results = collection.query(**query_kwargs)
    except Exception as e:
        logger.warning("Rules query failed (%s).", e)
        return []

    docs, metas, dists = _extract_batch(results)
    formatted: list[str] = []
    for doc, meta, dist in zip(docs, metas, dists):
        if not isinstance(doc, str) or not doc.strip():
            continue
        if max_distance is not None:
            if not _is_valid_number(dist) or float(dist) > max_distance:
                continue
        formatted.append(_format_rule_doc(doc, meta or {}))
    return formatted


def retrieve_events(
    collection: Any | None,
    search_query: str,
    now_ts: float,
    *,
    k: int = 5,
    fetch_k: int = 15,
    recency_weight: float = 0.25,
    recency_window_sec: float = 3600.0,
) -> list[str]:
    """Récupère les événements passés (ts <= now_ts) re-rankés par pertinence et récence."""
    clean_query = search_query.strip()
    if collection is None or k <= 0 or not clean_query:
        return []

    try:
        total = collection.count()
    except Exception as e:
        logger.warning("Failed to count events collection (%s).", e)
        return []
    if total <= 0:
        return []

    n_fetch = min(max(fetch_k, k), total)
    try:
        results = collection.query(
            query_texts=[clean_query],
            n_results=n_fetch,
            where={"ts": {"$lte": float(now_ts)}},
            include=["documents", "metadatas", "distances"],
        )
    except Exception as e:
        logger.warning("Events query failed (%s).", e)
        return []

    docs, metas, dists = _extract_batch(results)
    candidates: list[tuple[float, float, str]] = []
    for doc, meta, dist in zip(docs, metas, dists):
        if not isinstance(doc, str) or not doc.strip():
            continue
        meta_dict = meta or {}
        raw_ts = meta_dict.get("ts")
        if not _is_valid_number(raw_ts) or not _is_valid_number(dist):
            continue
        event_ts = float(raw_ts)
        if event_ts > now_ts:
            continue
        score = _compute_recency_score(
            float(dist),
            event_ts,
            now_ts,
            recency_weight=recency_weight,
            recency_window_sec=recency_window_sec,
        )
        candidates.append((score, event_ts, doc))

    candidates.sort(key=lambda item: (item[0], -item[1]))
    top_k = candidates[:k]
    top_k.sort(key=lambda item: item[1])
    return [_format_event_doc(doc, event_ts) for _, event_ts, doc in top_k]


def retrieve_context(
    question: str,
    now_ts: float,
    *,
    rule_year: int | None = None,
    config: RetrieverConfig | None = None,
    client: Any | None = None,
    translate_fn: Callable[..., str] = translate_query_to_english,
) -> RetrievalResult:
    """Point d'entrée RAG : traduit la question puis interroge f1_events et f1_rules."""
    cfg = config if config is not None else _load_config()
    if not question.strip():
        return RetrievalResult(search_query="", event_docs=[], rule_docs=[])

    search_query = translate_fn(question).strip()
    if not search_query:
        return RetrievalResult(search_query="", event_docs=[], rule_docs=[])

    if client is None:
        try:
            client = chromadb.HttpClient(host=cfg.chroma_host, port=cfg.chroma_port)
        except Exception as e:
            logger.warning(
                "Could not connect to ChromaDB at %s:%s (%s).",
                cfg.chroma_host,
                cfg.chroma_port,
                e,
            )
            return RetrievalResult(
                search_query=search_query, event_docs=[], rule_docs=[]
            )

    events_col = _get_collection(client, cfg.events_collection)
    rules_col = _get_collection(client, cfg.rules_collection)

    event_docs = retrieve_events(
        events_col,
        search_query,
        now_ts,
        k=cfg.events_k,
        fetch_k=cfg.events_fetch_k,
        recency_weight=cfg.recency_weight,
        recency_window_sec=cfg.recency_window_sec,
    )
    rule_docs = retrieve_rules(
        rules_col,
        search_query,
        year=rule_year,
        k=cfg.rules_k,
        max_distance=cfg.max_rule_distance,
    )
    return RetrievalResult(
        search_query=search_query,
        event_docs=event_docs,
        rule_docs=rule_docs,
    )


if __name__ == "__main__":
    class _FakeCollection:
        def __init__(
            self,
            items: list[tuple[str, dict[str, Any], float]],
            *,
            ignore_where: bool = False,
        ) -> None:
            self._items = items
            self._ignore_where = ignore_where

        def count(self) -> int:
            return len(self._items)

        def _matches(self, meta: dict[str, Any], where: dict[str, Any] | None) -> bool:
            if not where or self._ignore_where:
                return True
            for key, condition in where.items():
                val = meta.get(key)
                if isinstance(condition, dict) and "$lte" in condition:
                    if not _is_valid_number(val) or float(val) > float(condition["$lte"]):
                        return False
                elif val != condition:
                    return False
            return True

        def query(
            self,
            *,
            query_texts: list[str],
            n_results: int,
            where: dict[str, Any] | None = None,
            include: list[str] | None = None,
        ) -> dict[str, Any]:
            matched = [
                item for item in self._items if self._matches(item[1], where)
            ]
            matched.sort(key=lambda item: item[2])
            selected = matched[:n_results]
            return {
                "documents": [[item[0] for item in selected]],
                "metadatas": [[item[1] for item in selected]],
                "distances": [[item[2] for item in selected]],
            }

    class _FakeClient:
        def __init__(self, collections: dict[str, Any]) -> None:
            self._collections = collections

        def get_collection(self, *, name: str) -> Any:
            if name not in self._collections:
                raise KeyError(f"Collection '{name}' does not exist")
            return self._collections[name]

    now_ts = datetime(2024, 11, 3, 16, 42, 10, tzinfo=timezone.utc).timestamp()
    old_ts = now_ts - 3300
    mid_ts = now_ts - 1800
    recent_ts = now_ts - 120
    future_ts = now_ts + 60

    fake_events = _FakeCollection(
        [
            ("Safety car deployed.", {"ts": old_ts}, 0.60),
            (
                f"[{format_clock(recent_ts)} UTC] Red flag deployed.",
                {"ts": recent_ts},
                0.65,
            ),
            ("Driver boxed for slicks.", {"ts": mid_ts}, 1.10),
            ("Future race restart.", {"ts": future_ts}, 0.01),
            ("Invalid string timestamp.", {"ts": "bad"}, 0.10),
            ("Invalid bool timestamp.", {"ts": True}, 0.10),
            ("Missing timestamp.", {}, 0.10),
        ],
        ignore_where=True,
    )
    fake_rules = _FakeCollection(
        [
            ("Article 57.1 — Red flag 2024.", {"year": 2024, "article": "57.1"}, 0.95),
            ("Article 10.1 — Too far 2024.", {"year": 2024, "article": "10.1"}, 1.35),
            ("Article 57.1 — Red flag 2025.", {"year": 2025, "article": "57.1"}, 0.50),
        ]
    )

    events = retrieve_events(
        fake_events,
        "red flag safety car",
        now_ts,
        k=2,
        fetch_k=10,
        recency_weight=0.25,
        recency_window_sec=3600.0,
    )
    assert len(events) == 2
    assert "Future race restart." not in " ".join(events)
    assert "Safety car deployed." in events[0]
    assert "Red flag deployed." in events[1]
    assert events[1].count("UTC]") == 1

    rules = retrieve_rules(
        fake_rules,
        "red flag",
        year=2024,
        k=5,
        max_distance=1.20,
    )
    assert rules == ["[2024] Article 57.1 — Red flag 2024."]

    empty_res = retrieve_context("   ", now_ts, client=_FakeClient({}))
    assert empty_res == RetrievalResult("", [], [])

    no_events_res = retrieve_context(
        "drapeau rouge",
        now_ts,
        rule_year=2024,
        client=_FakeClient({"f1_rules": fake_rules}),
        translate_fn=lambda _: "red flag session suspended",
    )
    assert no_events_res.event_docs == []
    assert len(no_events_res.rule_docs) == 2
    assert all(doc.startswith("[2024] ") for doc in no_events_res.rule_docs)

    print("Tests hors ligne : OK")

    cfg = _load_config()
    try:
        live_client = chromadb.HttpClient(host=cfg.chroma_host, port=cfg.chroma_port)
        live_client.heartbeat()
    except Exception as e:
        print(f"Test ChromaDB ignoré (serveur non joignable sur {cfg.chroma_host}:{cfg.chroma_port}) : {e}")
    else:
        for year in (2024, 2025):
            live_res = retrieve_context(
                "Pourquoi un drapeau rouge vient-il d'être sorti ?",
                now_ts,
                rule_year=year,
                config=cfg,
                client=live_client,
                translate_fn=lambda _: "red flag session suspended",
            )
            assert live_res.rule_docs, f"Aucun extrait récupéré pour {year}"
            assert all(doc.startswith(f"[{year}] ") for doc in live_res.rule_docs)
            if year == 2024:
                assert any("Article 57.1" in doc for doc in live_res.rule_docs)
            print(f"\nChromaDB f1_rules ({year}) — {len(live_res.rule_docs)} extraits :")
            for doc in live_res.rule_docs[:3]:
                print(f"  - {doc[:140]!r}...")
        print("\nTests ChromaDB réels : OK")
