"""Catalogue of image styles (prompt presets) and Workers AI models offered in the web admin.

The admin chooses a drawing style and a model («calidad»); the images DAG reads the choice from the web
control API. Labels are in Spanish because they are shown in the admin (they reach it through
src/lib/estilos-imagen.json in the web repo, written by the samples run of the images DAG).
"""

from __future__ import annotations

# Rules every style keeps, whatever the drawing technique.
RULES = (
    "vertical composition, respectful, warm and hopeful mood, no text, no letters, no words, no captions, "
    "no speech bubbles, no watermark, no visible face of God or Jesus. Scene: "
)

STYLES: dict[str, dict] = {
    "comic": {
        "nombre": "Cómic sencillo",
        "prompt": "Simple flat comic illustration, clean bold outlines, flat colors, warm palette of mustard "
        "yellow, cream and charcoal, soft light, minimal background, ",
    },
    "acuarela": {
        "nombre": "Acuarela",
        "prompt": "Soft watercolor painting on textured paper, gentle washes of color, loose brush strokes, "
        "light and airy, ",
    },
    "vidriera": {
        "nombre": "Vidriera",
        "prompt": "Stained glass window artwork, bold lead lines, jewel-toned translucent glass, light shining "
        "through, ",
    },
    "infantil": {
        "nombre": "Libro ilustrado infantil",
        "prompt": "Children's picture book illustration, rounded friendly shapes, soft pastel colors, gentle "
        "crayon and gouache texture, ",
    },
    "grabado": {
        "nombre": "Grabado (linóleo)",
        "prompt": "Linocut print, carved black lines on cream paper with one warm accent color, strong "
        "contrast, handmade texture, ",
    },
    "plana": {
        "nombre": "Ilustración plana minimalista",
        "prompt": "Minimalist flat vector illustration, simple geometric shapes, limited palette of three "
        "warm colors, lots of empty space, ",
    },
    "oleo": {
        "nombre": "Pintura al óleo clásica",
        "prompt": "Classical oil painting, rich textured brushwork, warm golden light, chiaroscuro, museum quality, ",
    },
    "lapiz": {
        "nombre": "Lápiz y tinta",
        "prompt": "Pencil and ink drawing, fine cross-hatching, sepia ink on cream paper, light watercolor tint, ",
    },
}
DEFAULT_STYLE = "comic"

# kind: how the model takes its input. neurons: per 4:5 image, measured on 2026-12-18 in the Workers AI
# analytics (lucid-origin is not reported there: estimated from its price). FLUX.2 and Leonardo answer with
# the image alone, without usage, so the daily budget relies on these numbers for them.
MODELS: dict[str, dict] = {
    "@cf/black-forest-labs/flux-2-klein-4b": {
        "nombre": "Klein 4B, limpio y rápido",
        "kind": "multipart",
        "neurons": 104,
        "measured": True,
    },
    "@cf/black-forest-labs/flux-1-schnell": {
        "nombre": "Schnell, el más rápido",
        "kind": "schnell",
        "neurons": 173,
        "measured": True,
    },
    "@cf/black-forest-labs/flux-2-klein-9b": {
        "nombre": "Klein 9B, más detalle",
        "kind": "multipart",
        "neurons": 1364,
        "measured": True,
    },
    "@cf/black-forest-labs/flux-2-dev": {
        "nombre": "FLUX.2 dev, máximo detalle",
        "kind": "multipart",
        "neurons": 6674,
        "measured": True,
    },
    "@cf/leonardo/lucid-origin": {
        "nombre": "Lucid Origin (Leonardo)",
        "kind": "sized",
        "neurons": 3300,
        "measured": False,
    },
    "@cf/leonardo/phoenix-1.0": {
        "nombre": "Phoenix (Leonardo)",
        "kind": "sized",
        "neurons": 2776,
        "measured": True,
    },
}
DEFAULT_MODEL = "@cf/black-forest-labs/flux-2-klein-4b"

FREE_NEURONS = 10_000  # Workers AI free allowance a day (reset 00:00 UTC)


def style_prompt(style: str) -> str:
    return STYLES.get(style, STYLES[DEFAULT_STYLE])["prompt"] + RULES


def pick(choices: list[str | None], options: dict, default: str) -> str:
    """First of `choices` that exists in `options` (per devotional, then the admin's choice), else default."""
    return next((c for c in choices if c in options), default)


def slug(model: str) -> str:
    return model.rsplit("/", 1)[-1].replace(".", "-")
