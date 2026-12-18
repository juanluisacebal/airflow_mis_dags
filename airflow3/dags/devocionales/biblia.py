"""Fixed vocabularies for the article metadata: the 66 books of the Bible and the topics."""

from __future__ import annotations

import re
import unicodedata

BOOKS = [
    "Génesis", "Éxodo", "Levítico", "Números", "Deuteronomio", "Josué", "Jueces", "Rut", "1 Samuel", "2 Samuel",
    "1 Reyes", "2 Reyes", "1 Crónicas", "2 Crónicas", "Esdras", "Nehemías", "Ester", "Job", "Salmos", "Proverbios",
    "Eclesiastés", "Cantares", "Isaías", "Jeremías", "Lamentaciones", "Ezequiel", "Daniel", "Oseas", "Joel", "Amós",
    "Abdías", "Jonás", "Miqueas", "Nahúm", "Habacuc", "Sofonías", "Hageo", "Zacarías", "Malaquías",
    "Mateo", "Marcos", "Lucas", "Juan", "Hechos", "Romanos", "1 Corintios", "2 Corintios", "Gálatas", "Efesios",
    "Filipenses", "Colosenses", "1 Tesalonicenses", "2 Tesalonicenses", "1 Timoteo", "2 Timoteo", "Tito", "Filemón",
    "Hebreos", "Santiago", "1 Pedro", "2 Pedro", "1 Juan", "2 Juan", "3 Juan", "Judas", "Apocalipsis",
]  # fmt: skip

TOPICS = [
    "fe", "oración", "ayuno", "gracia", "santidad", "perdón", "familia", "amor", "esperanza", "paz",
    "obediencia", "adoración", "Espíritu Santo", "salvación", "arrepentimiento", "sabiduría", "fidelidad de Dios",
    "prueba y sufrimiento", "servicio", "iglesia", "Palabra de Dios", "humildad", "gratitud", "generosidad",
    "identidad en Cristo", "tentación", "consuelo", "propósito", "temor de Dios", "victoria espiritual",
]  # fmt: skip


def norm(s: str) -> str:
    s = unicodedata.normalize("NFKD", s.lower())
    return re.sub(r"\s+", " ", "".join(c for c in s if not unicodedata.combining(c))).strip()


_ORDINALS = {"primera": "1", "primer": "1", "primero": "1", "i": "1", "segunda": "2", "segundo": "2", "ii": "2",
             "tercera": "3", "tercero": "3", "iii": "3"}  # fmt: skip
_ALIASES = {"salmo": "Salmos", "cantar de los cantares": "Cantares", "cantico de los canticos": "Cantares",
            "hechos de los apostoles": "Hechos", "apocalipsis de juan": "Apocalipsis", "revelacion": "Apocalipsis",
            "eclesiastico": "Eclesiastés", "jacobo": "Santiago"}  # fmt: skip
_BY_NORM = {norm(b): b for b in BOOKS}
_TOPIC_BY_NORM = {norm(t): t for t in TOPICS}


def canonical_book(name: str) -> str | None:
    n = re.sub(r"\s+\d+(?:\s*[:.,]\s*\d+.*)?$", "", norm(name))  # «Juan 3:16» -> «juan»
    n = re.sub(r"^(?:el |la |libro de |evangelio de |san |carta a los |carta de |epistola a los )+", "", n)
    parts = n.split(" ", 1)
    if len(parts) == 2 and parts[0] in _ORDINALS:
        n = f"{_ORDINALS[parts[0]]} {re.sub(r'^de ', '', parts[1])}"
    n = re.sub(r"^(\d)\s*", r"\1 ", n)
    if n in _ALIASES:
        return _ALIASES[n]
    return _BY_NORM.get(n)


def books_in(names: list, transcript: str) -> list[str]:
    """Canonical books from the LLM answer that are really named in the transcript (no invented books)."""
    text = f" {norm(transcript)} "
    out: list[str] = []
    for raw in names:
        book = canonical_book(str(raw))
        if not book or book in out:
            continue
        base = norm(re.sub(r"^\d ", "", book))
        stems = {
            base,
            base.rstrip("s"),
            "salmo" if base == "salmos" else base,
            "cantar" if base == "cantares" else base,
        }
        if any(re.search(rf"\b{re.escape(s)}\b", text) for s in stems):
            out.append(book)
    return out


_COMMON_WORDS = {"numeros", "hechos", "job", "jueces", "reyes", "cantares", "lamentaciones"}


def books_cited(transcript: str) -> list[str]:
    """Books quoted with a chapter in the transcript («Josué 22», «Isaías capítulo 6», «primera de Corintios 13»).

    Requiring the chapter avoids false hits on ordinary words that are also book names («hechos», «números»).
    """
    text = norm(transcript)
    out: list[str] = []
    for book in BOOKS:
        m = re.match(r"(\d) (.+)", norm(book))
        if m:
            n, base = m.groups()
            ords = {"1": "primera|primero|1", "2": "segunda|segundo|2", "3": "tercera|tercero|3"}[n]
            pat = rf"\b(?:{ords})\s+(?:de\s+|a\s+)?(?:los\s+)?{re.escape(base)}[\s,.:;]+(?:capitulo\s+\w|\d)"
        else:
            base = norm(book)
            alt = "salmos?" if base == "salmos" else re.escape(base)
            if base in _COMMON_WORDS:  # «los números 5», «los hechos 3»: only «libro de Números 5»
                alt = rf"libro de {alt}"
            pat = rf"(?<!\d )(?<!primera de )(?<!segunda de )\b{alt}[\s,.:;]+(?:capitulo\s+\w|\d)"
        if re.search(pat, text) and book not in out:
            out.append(book)
    return out


def topics_in(names: list, limit: int = 5) -> list[str]:
    out: list[str] = []
    for raw in names:
        t = _TOPIC_BY_NORM.get(norm(str(raw)))
        if t and t not in out:
            out.append(t)
    return out[:limit]


_EPISODE = re.compile(r"^\s*(\d{1,4})\s*[-.–:)]\s*")


def episode_number(title: str) -> int | None:
    m = _EPISODE.match(title)
    return int(m.group(1)) if m else None


def clean_title(title: str, suffix_pattern: str) -> str:
    """Title without the leading episode number and the show's repeated tagline."""
    t = _EPISODE.sub("", title)
    if suffix_pattern:
        t = re.sub(suffix_pattern, "", t, flags=re.I)
    t = t.strip(" .-–")
    return t or title.strip()
