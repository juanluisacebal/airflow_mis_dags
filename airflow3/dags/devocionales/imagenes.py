"""Illustrations of the devotionals: a simple comic image per published devotional, a few per day.

Gemini writes the scene from the title and key points; Cloudflare Workers AI (FLUX.1 schnell, free daily
allowance) draws it; Pillow crops it to 4:5 (vertical, for phones) and saves WebP. The images and the
front matter of the articles go to the web repo in one pull request.
"""

from __future__ import annotations

import base64
import io
import json
import logging
import re
from datetime import UTC, datetime

import requests

from devocionales import ai

log = logging.getLogger(__name__)

IMG_DIR = "public/devocionales/img"
WIDTH, HEIGHT = 1080, 1350  # 4:5
THUMB = (240, 300)


class ImageUnavailable(Exception):
    """The image model cannot answer now (quota, outage): try again in the next run."""

    def __init__(self, msg: str, quota: bool = False):
        super().__init__(msg)
        self.quota = quota  # daily allowance used up: no more images until 00:00 UTC


SCENE_PROMPT = (
    "Vas a encargar una ilustración para un devocional cristiano titulado «{title}». Sus ideas clave:\n"
    "{points}\n\n"
    "{extra}"
    "Describe UNA escena sencilla y concreta que represente la idea central: personas corrientes (de hoy o "
    "de tiempos bíblicos), objetos o paisajes. Reglas: nada de texto, letras, números ni carteles en la "
    "imagen; no muestres la cara de Dios ni de Jesús (si hace falta, solo luz, unas manos o una figura de "
    "espaldas); respetuosa y cálida, nada violento ni triste en exceso; encuadre vertical con el motivo "
    "en el centro. Responde SOLO con JSON: "
    '{{"scene": "<descripción en inglés para el generador de imágenes, 1-2 frases>", '
    '"alt": "<texto alternativo en español, una frase de 8-20 palabras>"}}'
)

STYLE = (
    "Simple flat comic illustration, clean bold outlines, flat colors, warm palette of mustard yellow, "
    "cream and charcoal, soft light, friendly and hopeful mood, minimal background, vertical composition, "
    "no text, no letters, no words, no captions, no speech bubbles, no watermark. Scene: "
)


EXTRA_PROMPT = (
    "Quien lleva la web pide además esto para la imagen (tenlo en cuenta en la escena y el ambiente, pero las "
    "reglas de abajo mandan siempre): «{text}»\n\n"
)


def clean_wish(text: str | None, limit: int = 300) -> str:
    """Free text from the admin («Describe cómo quieres las imágenes»): no URLs, markup or brackets, one line."""
    t = re.sub(r"https?://\S+|www\.\S+", " ", str(text or ""))
    t = re.sub(r"<[^>]*>|[{}\[\]<>`*_#|\\]", " ", t)
    return re.sub(r"\s+", " ", t).strip()[:limit]


def scene(title: str, points: list[str], base_url: str, model: str, api_key: str, wish: str = "") -> dict:
    wish = clean_wish(wish)
    if wish:
        log.info("Image wish from the admin: %s", wish)
    data = ai.chat_json(
        SCENE_PROMPT.format(
            title=title,
            points="\n".join(f"- {p}" for p in points[:8]),
            extra=EXTRA_PROMPT.format(text=wish) if wish else "",
        ),
        base_url,
        model,
        api_key,
        temperature=0.6,
    )
    sc, alt = str(data.get("scene", "")).strip(), str(data.get("alt", "")).strip()
    if not sc or not alt:
        raise RuntimeError(f"Scene without text: {json.dumps(data)[:200]}")
    return {"scene": sc[:600], "alt": re.sub(r"\s+", " ", alt)[:200]}


def draw(prompt: str, account_id: str, token: str, model: str, steps: int = 4, api: str = "") -> bytes:
    """Image bytes (JPEG/PNG) from Cloudflare Workers AI (see draw_measured for the neurons)."""
    return draw_measured(prompt, account_id, token, model, steps, api)[0]


def draw_measured(
    prompt: str, account_id: str, token: str, model: str, steps: int = 4, api: str = ""
) -> tuple[bytes, float | None]:
    """(image bytes, neurons used if Workers AI reports them)."""
    from devocionales import estilos

    kind = estilos.MODELS.get(model, {}).get("kind") or ("multipart" if "flux-2" in model else "schnell")
    api = (api or "https://api.cloudflare.com/client/v4").rstrip("/")
    url = f"{api}/accounts/{account_id}/ai/run/{model}"
    auth = {"Authorization": f"Bearer {token}"}
    try:
        if kind == "multipart":
            # FLUX.2 models take multipart form fields and draw the 4:5 size natively (multiples of 16).
            form = {"prompt": (None, prompt[:2000]), "width": (None, "864"), "height": (None, "1080")}
            r = requests.post(url, headers=auth, files=form, timeout=(15, 180))
        elif kind == "sized":  # Leonardo models: JSON with the size
            r = requests.post(
                url, headers=auth, json={"prompt": prompt[:2000], "width": 864, "height": 1080}, timeout=(15, 180)
            )
        else:  # FLUX.1 schnell: JSON, always square (cropped to 4:5 afterwards)
            r = requests.post(url, headers=auth, json={"prompt": prompt[:2000], "steps": steps}, timeout=(15, 180))
    except (requests.ConnectionError, requests.Timeout) as exc:
        raise ImageUnavailable(f"Workers AI unreachable: {type(exc).__name__}") from exc
    if r.status_code == 429 or r.status_code >= 500 or "neuron" in r.text.lower() and r.status_code >= 400:
        quota = r.status_code == 429 or "neuron" in r.text.lower()
        raise ImageUnavailable(f"Workers AI {r.status_code}: {r.text[:300]}", quota=quota)
    if r.status_code >= 400:
        raise RuntimeError(f"Workers AI {r.status_code}: {r.text[:300]}")
    if r.headers.get("content-type", "").startswith("image/"):
        return r.content, None
    data = r.json()
    usage = data.get("usage") or (data.get("result") or {}).get("usage") or {}
    if usage:
        log.info("Workers AI usage: %s", usage)
    img = (data.get("result") or {}).get("image")
    if not img:
        raise RuntimeError(f"Workers AI returned no image: {r.text[:200]}")
    neurons = usage.get("neurons")
    return base64.b64decode(img), float(neurons) if neurons is not None else None


def to_webp(raw: bytes) -> tuple[bytes, bytes]:
    """(main, thumbnail) WebP, centre-cropped to 4:5. Main at most 1080x1350 (never upscaled)."""
    from PIL import Image  # in the Airflow image; imported here so the DAG parses without it

    im = Image.open(io.BytesIO(raw)).convert("RGB")
    w, h = im.size
    if w / h > 4 / 5:  # too wide: crop the sides
        nw = round(h * 4 / 5)
        im = im.crop(((w - nw) // 2, 0, (w - nw) // 2 + nw, h))
    else:
        nh = round(w * 5 / 4)
        im = im.crop((0, (h - nh) // 2, w, (h - nh) // 2 + nh))
    if im.width > WIDTH:
        im = im.resize((WIDTH, HEIGHT), Image.LANCZOS)
    out, thumb = io.BytesIO(), io.BytesIO()
    im.save(out, "WEBP", quality=80, method=6)
    im.resize(THUMB, Image.LANCZOS).save(thumb, "WEBP", quality=75, method=6)
    return out.getvalue(), thumb.getvalue()


_IMAGE_KEYS = ("image", "image_thumb", "image_alt", "image_at")


def with_image(markdown: str, fields: dict[str, str]) -> str:
    """Front matter of an article with the image fields set (any previous ones replaced)."""
    if not markdown.startswith("---\n") or "\n---\n" not in markdown[4:]:
        raise ValueError("Article without front matter")
    head, body = markdown[4:].split("\n---\n", 1)
    lines = [ln for ln in head.split("\n") if ln.split(":", 1)[0] not in _IMAGE_KEYS]
    lines += [f"{k}: {json.dumps(fields[k], ensure_ascii=False)}" for k in _IMAGE_KEYS]
    return "---\n" + "\n".join(lines) + "\n---\n" + body


def stamp(now: datetime | None = None) -> tuple[str, str]:
    """(file name stamp, ISO time): a new image gets a new URL, so no cache shows the old one."""
    now = (now or datetime.now(UTC)).replace(microsecond=0)
    return now.strftime("%Y%m%d%H%M%S"), now.isoformat()
