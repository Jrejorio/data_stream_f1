import os
from dataclasses import dataclass
from typing import Any

import requests
from dotenv import load_dotenv
from collections.abc import Callable
import logging 
logger = logging.getLogger(__name__)

load_dotenv()


class LLMError(RuntimeError):
    """Exception dédiée aux erreurs de configuration, d'appel HTTP ou de réponse LLM."""


@dataclass(frozen=True)
class LLMConfig:
    """Regroupe les paramètres lus depuis les variables d'environnement."""

    base_url: str
    api_key: str
    model: str
    timeout_sec: float
    temperature: float


def _load_config() -> LLMConfig:
    """Lit et valide la configuration LLM depuis l'environnement."""
    base_url = os.getenv("LLM_BASE_URL", "").strip().rstrip("/")
    api_key = os.getenv("LLM_API_KEY", "").strip()
    model = os.getenv("LLM_MODEL", "").strip()

    if not base_url or not model:
        raise LLMError("LLM_BASE_URL and LLM_MODEL must be set in the environment.")

    timeout_sec_str = os.getenv("LLM_TIMEOUT_SEC", "30").strip()
    temperature_str = os.getenv("LLM_TEMPERATURE", "0.2").strip()
    try:
        timeout_sec = float(timeout_sec_str)
        temperature = float(temperature_str)
    except ValueError as e:
        raise LLMError("Invalid value for LLM_TIMEOUT_SEC or LLM_TEMPERATURE.") from e

    if timeout_sec <= 0:
        raise LLMError("LLM_TIMEOUT_SEC must be a positive number.")

    return LLMConfig(
        base_url=base_url,
        api_key=api_key,
        model=model,
        timeout_sec=timeout_sec,
        temperature=temperature,
    )


def _extract_content(payload: dict[str, Any]) -> str:
    """Extrait le texte de réponse depuis le JSON d'une API compatible Chat Completions."""
    try:
        answer = payload["choices"][0]["message"]["content"]
    except (KeyError, IndexError, TypeError) as e:
        raise LLMError(f"Unexpected JSON structure in LLM response: {e}") from e

    if not isinstance(answer, str):
        raise LLMError("Extracted content is not a string.")

    answer = answer.strip()
    if not answer:
        raise LLMError("Extracted content is empty.")

    return answer


def generate(
    system_prompt: str,
    user_prompt: str,
    *,
    temperature: float | None = None,
    max_tokens: int | None = None,
    timeout_sec: float | None = None,
) -> str:
    """Envoie (system_prompt, user_prompt) au LLM et retourne le texte généré."""
    config = _load_config()
    effective_temperature = (
        temperature if temperature is not None else config.temperature
    )
    effective_timeout = (
        timeout_sec if timeout_sec is not None else config.timeout_sec
    )

    if effective_timeout <= 0:
        raise LLMError("timeout_sec must be a positive number.")

    url = f"{config.base_url}/chat/completions"
    headers = {"Content-Type": "application/json"}
    if config.api_key:
        headers["Authorization"] = f"Bearer {config.api_key}"

    payload: dict[str, Any] = {
        "model": config.model,
        "temperature": effective_temperature,
        "messages": [
            {"role": "system", "content": system_prompt},
            {"role": "user", "content": user_prompt},
        ],
    }
    if max_tokens is not None:
        payload["max_tokens"] = max_tokens

    try:
        response = requests.post(
            url, headers=headers, json=payload, timeout=effective_timeout
        )
    except requests.Timeout as e:
        raise LLMError("Request to LLM timed out.") from e
    except requests.RequestException as e:
        raise LLMError(f"Request to LLM failed: {e}") from e

    if not response.ok:
        preview = response.text[:300].strip()
        raise LLMError(f"LLM API returned HTTP {response.status_code}: {preview}")

    try:
        data = response.json()
    except ValueError as e:
        raise LLMError(f"Failed to parse JSON from LLM response: {e}") from e

    if not isinstance(data, dict):
        raise LLMError("LLM response JSON must be an object.")

    return _extract_content(data)


TRANSLATION_SYSTEM_PROMPT = (
    "You convert Formula 1 user questions into concise English keywords "
    "for semantic search over FIA Sporting Regulations and race events. "
    "Output ONLY content words and standard FIA operational terms "
    "(e.g., red flag, race suspended, session suspended, blue flag, "
    "safety car, virtual safety car, time penalty, drive-through, "
    "stop-and-go, pit lane, lapped car, sprint session). "
    "Do NOT include generic words like 'FIA', 'Sporting Regulations', "
    "'regulation', 'rule', 'rules', 'article', or 'Formula 1'. "
    "Keep driver names, team names, lap numbers, and years intact. "
    "Reply with ONLY the search keywords on one line, without quotes or explanations."
)



def translate_query_to_english(
    question: str,
    *,
    llm_fn: Callable[..., str] = generate,
    timeout_sec: float | None = 20.0,
) -> str:
    """Traduit/reformule une question utilisateur en courte requête de recherche anglaise.

    En cas d'erreur LLM ou de sortie vide, retourne la question originale nettoyée.
    """

    clean_question = question.strip()
    if not clean_question:
        return ""

    try:
        llm_response = llm_fn(
            TRANSLATION_SYSTEM_PROMPT,
            clean_question,
            temperature=0.0,
            timeout_sec=timeout_sec,
        )
    except LLMError as e:
        logger.warning(
            "Query translation failed (%s); falling back to original question.", e
        )
        return clean_question

    first_line = next(
        (line.strip() for line in llm_response.splitlines() if line.strip()),
        "",
    )
    cleaned = first_line.strip("\"'` ")
    if not cleaned:
        logger.warning(
            "Query translation returned empty output; falling back to original question."
        )
        return clean_question
    return cleaned




if __name__ == "__main__":
    def _failing_llm(*args: Any, **kwargs: Any) -> str:
        raise LLMError("Simulated failure")

    sample = "drapeau rouge interruption de course et pénalité"
    assert translate_query_to_english(sample, llm_fn=_failing_llm) == sample
    assert translate_query_to_english("   ", llm_fn=_failing_llm) == ""
    print("Tests hors ligne : OK")

    translated = translate_query_to_english(sample)
    print(f"FR : {sample}")
    print(f"EN : {translated}")

