"""Transcription (transcriber service of the airflow3 stack) and summary (Gemini, OpenAI-compatible API)."""

from __future__ import annotations

import json
import logging
import re
import unicodedata
from pathlib import Path

import requests

from devocionales import biblia

log = logging.getLogger(__name__)

UNCLEAR = "[no claro]"

SYSTEM_PROMPT = (
    "Resumes devocionales cristianos de la iglesia evangélica Paz y Esperanza de Albacete. "
    "Escribes en español de España, con frases claras y breves. "
    "Usa solo lo que se dice en la transcripción: no añadas versículos, datos, nombres ni ideas que no "
    "aparezcan en ella. Si una parte no se entiende bien (la transcripción automática puede tener errores), "
    f"no la adivines: escríbela marcada con {UNCLEAR}."
)


def transcribe(audio: Path, transcriber_url: str, language: str = "es") -> dict:
    """Send the audio to the transcriber and return {"text", "segments", "duration", ...}."""
    with open(audio, "rb") as f:
        r = requests.post(
            f"{transcriber_url.rstrip('/')}/transcribe",
            params={"language": language},
            data=f,
            headers={"Content-Type": "application/octet-stream"},
            timeout=(15, 6 * 3600),
        )
    if r.status_code >= 400:
        raise RuntimeError(f"transcriber {r.status_code}: {r.text[:300]}")
    return r.json()


def _parse_json(content: str):
    content = content.strip()
    fenced = re.search(r"```(?:json)?\s*(.*?)```", content, re.S)
    if fenced:
        content = fenced.group(1)
    return json.loads(content)


def _parse_points(content: str) -> list[str]:
    data = _parse_json(content)
    points = data.get("puntos") if isinstance(data, dict) else data
    if not isinstance(points, list):
        raise ValueError("LLM answer has no 'puntos' list")
    return [re.sub(r"\s+", " ", str(p)).strip(" -•\t") for p in points if str(p).strip()]


class LLMUnavailable(Exception):
    """The LLM cannot answer now (rate limit, server error, network): try again in a later run."""


def summarize(
    transcript: str, title: str, base_url: str, model: str, api_key: str, n_min: int = 5, n_max: int = 8
) -> list[str]:
    """Key points only (kept for callers that do not need the metadata)."""
    return summarize_full(transcript, title, base_url, model, api_key, n_min, n_max)["points"]


def summarize_full(
    transcript: str, title: str, base_url: str, model: str, api_key: str, n_min: int = 5, n_max: int = 8
) -> dict:
    """{"points", "books", "topics"}: books and topics are validated against fixed lists."""
    prompt = (
        f"Título del devocional: {title}\n\n"
        f"1. Escribe entre {n_min} y {n_max} puntos clave de este devocional (frases breves).\n"
        "2. Lista los libros de la Biblia que se citan o leen en la transcripción, con su nombre en español "
        "(por ejemplo «Isaías», «1 Corintios»). Solo los que se nombran; si no se nombra ninguno, lista vacía.\n"
        f"3. Elige de 1 a 4 temas de esta lista, solo de esta lista: {', '.join(biblia.TOPICS)}.\n"
        'Responde solo con JSON de la forma {"puntos": ["..."], "libros": ["..."], "temas": ["..."]}.\n\n'
        f"Transcripción:\n{transcript}"
    )
    try:
        r = requests.post(
            f"{base_url.rstrip('/')}/chat/completions",
            headers={"Authorization": f"Bearer {api_key}"},
            json={
                "model": model,
                "temperature": 0.2,
                "response_format": {"type": "json_object"},
                "messages": [{"role": "system", "content": SYSTEM_PROMPT}, {"role": "user", "content": prompt}],
            },
            timeout=(15, 300),
        )
    except (requests.ConnectionError, requests.Timeout) as exc:
        raise LLMUnavailable(f"LLM unreachable: {type(exc).__name__}") from exc
    if r.status_code in (404, 429) or r.status_code >= 500:
        # 404: the model was retired (Gemini renames them often); the next fallback model is tried.
        # Free tier quota or a Gemini outage: not the episode's fault.
        raise LLMUnavailable(f"LLM {r.status_code}: {r.text[:300]}")
    if r.status_code >= 400:
        # The body never contains the key; keep it short anyway.
        raise RuntimeError(f"LLM {r.status_code}: {r.text[:300]}")
    content = r.json()["choices"][0]["message"]["content"]
    data = _parse_json(content)
    return {
        "points": _parse_points(content),
        "books": biblia.books_in(data.get("libros") or [] if isinstance(data, dict) else [], transcript),
        "topics": biblia.topics_in(data.get("temas") or [] if isinstance(data, dict) else []),
    }


# --- simple grounding check -------------------------------------------------------------------------

_STOP = set(
    """
    sobre entre desde hasta hacia porque cuando donde mientras aunque tambien todos todas nuestro nuestra
    nuestros nuestras vuestro vuestra ellos ellas estos estas esos esas aquel aquella cada otro otra otros
    otras mismo misma mucho mucha muchos muchas puede pueden debe deben hacer tiene tienen tenemos siempre
    nunca segun antes despues ademas habla hablar explica destaca senala menciona invita recuerda subraya
    afirma devocional mensaje oyente oyentes importancia importante manera forma través traves vida
    """.split()
)


def _words(text: str) -> list[str]:
    text = unicodedata.normalize("NFKD", text.lower())
    text = "".join(c for c in text if not unicodedata.combining(c))
    return re.findall(r"[a-zñ]+", text)


def point_support(point: str, transcript_words: set[str]) -> float:
    """Share of the point's content words (5+ letters, not stopwords) that appear in the transcript.

    Words match on their first 5 letters, so "perdonar" is supported by "perdón"/"perdonamos".
    """
    words = [w for w in _words(point.replace(UNCLEAR, " ")) if len(w) >= 5 and w not in _STOP]
    if not words:
        return 1.0
    stems = {w[:5] for w in transcript_words}
    return sum(w[:5] in stems for w in words) / len(words)


def check_summary(points: list[str], transcript: str, n_min: int, n_max: int, min_support: float) -> list[str]:
    """Problems that should stop the automatic merge (empty list = looks fine)."""
    problems = []
    if not n_min <= len(points) <= n_max:
        problems.append(f"{len(points)} puntos (se esperaban {n_min}-{n_max})")
    tw = set(_words(transcript))
    for i, p in enumerate(points, 1):
        s = point_support(p, tw)
        if s < min_support:
            problems.append(f"punto {i} con poco apoyo en la transcripción ({s:.0%})")
    return problems


def check_transcript(text: str, min_words: int) -> list[str]:
    n = len(text.split())
    return [] if n >= min_words else [f"transcripción vacía o muy corta ({n} palabras, mínimo {min_words})"]
