"""Transcription (transcriber service of the airflow3 stack) and summary (Gemini, OpenAI-compatible API)."""

from __future__ import annotations

import difflib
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
    "no la adivines ni la menciones. Nunca escribas marcas como «[no claro]», corchetes ni huecos."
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


class LLMUnavailable(Exception):
    """The LLM cannot answer now (rate limit, server error, network): try again in a later run."""

    def __init__(self, msg: str, daily_quota: bool = False):
        super().__init__(msg)
        # 429 for the requests-per-day quota (free tier): the model is out until midnight Pacific time.
        self.daily_quota = daily_quota


def _chat_body(prompt: str, model: str, temperature: float) -> dict:
    if "gemma" in model:
        # Gemma on the Gemini API takes neither system instructions nor JSON mode: both go in the prompt.
        return {
            "model": model,
            "temperature": temperature,
            "messages": [{"role": "user", "content": f"{SYSTEM_PROMPT}\n\n{prompt}"}],
        }
    return {
        "model": model,
        "temperature": temperature,
        "response_format": {"type": "json_object"},
        "messages": [{"role": "system", "content": SYSTEM_PROMPT}, {"role": "user", "content": prompt}],
    }


def chat_json(prompt: str, base_url: str, model: str, api_key: str, temperature: float = 0.2):
    """One chat completion asking for JSON. Raises LLMUnavailable when the LLM cannot answer now."""
    try:
        r = requests.post(
            f"{base_url.rstrip('/')}/chat/completions",
            headers={"Authorization": f"Bearer {api_key}"},
            json=_chat_body(prompt, model, temperature),
            timeout=(15, 300),
        )
    except (requests.ConnectionError, requests.Timeout) as exc:
        raise LLMUnavailable(f"LLM unreachable: {type(exc).__name__}") from exc
    if r.status_code in (404, 429) or r.status_code >= 500:
        # 404: the model was retired (Gemini renames them often); the next fallback model is tried.
        # Free tier quota or a Gemini outage: not the episode's fault.
        # A missing model counts as out for the day too, so later runs do not ask for it again.
        daily = r.status_code == 404 or (r.status_code == 429 and "perday" in r.text.lower())
        raise LLMUnavailable(f"LLM {r.status_code}: {r.text[:300]}", daily_quota=daily)
    if r.status_code >= 400:
        # The body never contains the key; keep it short anyway.
        raise RuntimeError(f"LLM {r.status_code}: {r.text[:300]}")
    return _parse_json(r.json()["choices"][0]["message"]["content"])


# --- 1. transcript correction ---------------------------------------------------------------------------

CORRECTION_PROMPT = (
    "Esta es la transcripción automática de un devocional cristiano en español. Corrige SOLO las palabras "
    "que estén mal transcritas: nombres propios, nombres y libros de la Biblia, lugares y palabras que "
    "claramente se oyeron mal (por ejemplo «Osías» en vez de «Uzías» si el contexto es Isaías 6). "
    "Los nombres bíblicos van como en la Nueva Versión Internacional (NVI), que es la que suele usar el "
    "predicador (por ejemplo «Finés»); si el texto sigue claramente la Reina-Valera 1960 (por ejemplo "
    "«Finees»), respeta esa forma. Cuando cite un pasaje de la Biblia, las palabras mal oídas se corrigen "
    "con la redacción de la NVI (por ejemplo, en Isaías 6:1 «excelso y sublime»: «Excerso» → «excelso», "
    "«grime» → «sublime»). Solo puedes cambiar una palabra por otra palabra real: si dudas, deja la "
    "original. Nunca pongas «[no claro]», corchetes ni marcas, y no quites palabras (solo puedes juntar "
    "dos en una cuando Whisper partió una palabra: «su grime» → «sublime»). "
    "No reformules, no resumas, no cambies el orden, no añadas ni quites frases y no corrijas el estilo "
    "oral. Si no hay nada que corregir, devuelve el texto igual.\n"
    'Responde solo con JSON de la forma {{"texto": "...", "cambios": ["antes -> después", ...]}}.\n\n'
    "Título: {title}\n\nTranscripción:\n{text}"
)


def correction_ok(original: str, corrected: str, min_similarity: float = 0.9, max_length_change: float = 0.05):
    """(ok, reason): the correction may only swap a few words, never rewrite the transcript."""
    a, b = original.split(), corrected.split()
    if not b:
        return False, "corrección vacía"
    if corrected.count("[") > original.count("["):
        return False, "añade marcas entre corchetes"
    # Words may only disappear when Whisper split one word in two («su grime» → «sublime»): a replace of
    # several words by fewer, never a plain deletion, and only a few in the whole transcript.
    ops = difflib.SequenceMatcher(None, a, b, autojunk=False).get_opcodes()
    if any(tag == "delete" for tag, *_ in ops):
        return False, "quita palabras"
    merged = sum((i2 - i1) - (j2 - j1) for tag, i1, i2, j1, j2 in ops if tag == "replace" and i2 - i1 > j2 - j1)
    if merged > 3:
        return False, f"junta {merged} palabras"
    change = abs(len(b) - len(a)) / max(len(a), 1)
    if change > max_length_change:
        return False, f"la longitud cambia un {change:.0%}"
    sim = difflib.SequenceMatcher(None, a, b, autojunk=False).ratio()
    if sim < min_similarity:
        return False, f"parecido {sim:.2f} < {min_similarity}"
    return True, f"parecido {sim:.2f}"


def correct_transcript(text: str, title: str, base_url: str, model: str, api_key: str) -> tuple[str, list[str]]:
    """(corrected text, changes). Returns the original text when the answer is not a light correction."""
    data = chat_json(CORRECTION_PROMPT.format(title=title, text=text), base_url, model, api_key, temperature=0)
    corrected = re.sub(r"\s+", " ", str(data.get("texto") or "")).strip() if isinstance(data, dict) else ""
    ok, why = correction_ok(text, corrected)
    if not ok:
        log.warning("Transcript correction rejected (%s): keeping the Whisper text", why)
        return text, []
    changes = [str(c) for c in (data.get("cambios") or []) if str(c).strip()][:50]
    log.info("Transcript corrected (%s): %s", why, "; ".join(changes) or "no changes")
    return corrected, changes


# --- 2. summary -----------------------------------------------------------------------------------------


def summarize(
    transcript: str, title: str, base_url: str, model: str, api_key: str, n_min: int = 5, n_max: int = 8
) -> list[str]:
    """Key points only (kept for callers that do not need the metadata)."""
    return summarize_full(transcript, title, base_url, model, api_key, n_min, n_max)["points"]


def _metadata(data, transcript: str) -> dict:
    """Points, books and topics of an LLM answer, validated against the fixed lists and the transcript."""
    if not isinstance(data, dict) or not isinstance(data.get("puntos"), list):
        raise ValueError("LLM answer has no 'puntos' list")
    # A placeholder like «[no claro]» never reaches the web: such a point is dropped.
    points = [re.sub(r"\s+", " ", str(p)).strip(" -•\t") for p in data["puntos"] if str(p).strip()]
    points = [p for p in points if "[" not in p and "]" not in p]
    books = biblia.books_in(data.get("libros") or [], transcript)
    # Books quoted with a chapter («Josué 22», «Isaías capítulo 6») count even if the LLM missed them.
    books += [b for b in biblia.books_cited(transcript) if b not in books]
    summary = re.sub(r"\s+", " ", str(data.get("resumen") or "")).strip()
    # The one-sentence summary is shown above the points: a point that repeats it is dropped.
    if summary:
        points = [p for p in points if _similar(p, summary) < 0.8]
    return {"summary": summary, "points": points, "books": books, "topics": biblia.topics_in(data.get("temas") or [])}


def _similar(a: str, b: str) -> float:
    return difflib.SequenceMatcher(None, a.lower().split(), b.lower().split()).ratio()


def summarize_full(
    transcript: str, title: str, base_url: str, model: str, api_key: str, n_min: int = 5, n_max: int = 8
) -> dict:
    """{"points", "books", "topics"}: books and topics are validated against fixed lists."""
    prompt = (
        f"Título del devocional: {title}\n\n"
        "1. Escribe un resumen de UNA frase con la idea central del devocional.\n"
        f"2. Escribe entre {n_min} y {n_max} puntos clave (frases breves) que desarrollen el devocional. "
        "Usa en cada punto las mismas palabras y expresiones que dice el predicador en la transcripción "
        "(cambia lo mínimo para que la frase sea correcta): sin sinónimos ni términos teológicos que él no "
        "diga. Ningún punto puede repetir el resumen ni decir lo mismo con otras palabras.\n"
        "3. Lista TODOS los libros de la Biblia de los que se habla, que se citan o que se leen en la "
        "transcripción, con su nombre en español (por ejemplo «Isaías», «1 Corintios»). Si se habla de "
        "varios libros, inclúyelos todos. Solo los que se nombran; si no se nombra ninguno, lista vacía.\n"
        f"4. Elige de 1 a 4 temas de esta lista, solo de esta lista: {', '.join(biblia.TOPICS)}.\n"
        'Responde solo con JSON de la forma {"resumen": "...", "puntos": ["..."], "libros": ["..."], '
        '"temas": ["..."]}.\n\n'
        f"Transcripción:\n{transcript}"
    )
    return _metadata(chat_json(prompt, base_url, model, api_key), transcript)


# --- 3. self-review -------------------------------------------------------------------------------------


def review_summary(
    summary: dict, transcript: str, title: str, base_url: str, model: str, api_key: str, n_min: int = 5, n_max: int = 8
) -> tuple[dict, str]:
    """A second prompt checks the summary against the transcript. Returns (summary, reason of the change)."""
    current = {
        "resumen": summary.get("summary", ""),
        "puntos": summary["points"],
        "libros": summary["books"],
        "temas": summary["topics"],
    }
    prompt = (
        f"Título del devocional: {title}\n\n"
        "Revisa este resumen generado a partir de la transcripción de abajo:\n"
        f"{json.dumps(current, ensure_ascii=False)}\n\n"
        f"Comprueba que: el resumen y los {n_min}-{n_max} puntos dicen solo lo que dice la transcripción; "
        "cada punto usa las palabras y expresiones del predicador (no sinónimos ni términos que él no diga); "
        "ningún punto repite el resumen (ni lo dice con otras palabras); están todos los "
        "libros de la Biblia de los que se habla (y ninguno que no se nombre); los temas son de esta lista y "
        f"encajan: {', '.join(biblia.TOPICS)}.\n"
        'Si todo está bien responde {"ok": true}. Si no, responde {"ok": false, "motivo": "...", '
        '"resumen": "...", "puntos": [...], "libros": [...], "temas": [...]} con todo corregido.\n\n'
        f"Transcripción:\n{transcript}"
    )
    data = chat_json(prompt, base_url, model, api_key, temperature=0)
    if not isinstance(data, dict) or data.get("ok") is not False:
        return summary, ""
    reason = str(data.get("motivo") or "sin motivo")[:300]
    try:
        fixed = _metadata(data, transcript)
    except ValueError:
        log.warning("Review asked for changes but gave no valid summary (%s): keeping the first one", reason)
        return summary, ""
    log.info("Summary corrected by the review: %s", reason)
    return fixed, reason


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


# Light Spanish stemmer (suffix stripping, longest first): "perseverar"/"persevera"/"perseverancia" and
# "reconoció"/"reconocer" share a stem. Words are lowercase without accents.
_SUFFIXES = sorted(
    """
    amientos imientos aciones iciones amiento imiento ancias encias adoras adores ación ición mente ancia
    encia ables ibles istas adora ador able ible ista osos osas ando iendo aron ieron aban abas ados idos
    adas idas amos emos imos aba ada ado ida ido ara era ira aste iste ar er ir an en as es os ia io a e o s
    """.split(),
    key=len,
    reverse=True,
)


def _stem(word: str) -> str:
    for suf in _SUFFIXES:
        if word.endswith(suf) and len(word) - len(suf) >= 4:
            return word[: -len(suf)]
    return word


def point_support(point: str, transcript_words: set[str]) -> float:
    """Share of the point's content words (5+ letters, not stopwords) that the transcript also uses.

    A word counts when its stem or its first 5 letters match a word of the transcript, so "perdonar" is
    supported by "perdón"/"perdonamos" and "perseverancia" by "persevera".
    """
    words = [w for w in _words(point.replace(UNCLEAR, " ")) if len(w) >= 5 and w not in _STOP]
    if not words:
        return 1.0
    prefixes = {w[:5] for w in transcript_words}
    stems = {_stem(w) for w in transcript_words}
    return sum(w[:5] in prefixes or _stem(w) in stems for w in words) / len(words)


def weak_points(points: list[str], transcript: str, min_support: float) -> list[int]:
    """Indexes of the points whose words are not the preacher's (support below min_support)."""
    tw = set(_words(transcript))
    return [i for i, p in enumerate(points) if point_support(p, tw) < min_support]


FIX_POINTS_PROMPT = (
    "Estos puntos clave de un devocional no usan las palabras del predicador. Reescribe SOLO estos puntos "
    "usando las mismas palabras y expresiones que él dice en la transcripción (cambia lo mínimo para que la "
    "frase sea correcta), sin sinónimos ni términos que él no diga. Si un punto no está en la transcripción, "
    "devuelve una cadena vacía en su lugar.\n"
    'Responde solo con JSON de la forma {{"puntos": ["...", ...]}}, en el mismo orden.\n\n'
    "Puntos:\n{points}\n\nTranscripción:\n{text}"
)


def fix_points(points: list[str], transcript: str, base_url: str, model: str, api_key: str) -> list[str]:
    """Rewrite the given points with the preacher's own words. Same length as the input ("" = drop)."""
    data = chat_json(
        FIX_POINTS_PROMPT.format(points="\n".join(f"- {p}" for p in points), text=transcript),
        base_url,
        model,
        api_key,
        temperature=0,
    )
    out = [re.sub(r"\s+", " ", str(p)).strip(" -•\t") for p in (data or {}).get("puntos") or []]
    return out if len(out) == len(points) else points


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
