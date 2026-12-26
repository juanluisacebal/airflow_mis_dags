"""Default configuration of the AI router and its validation.

The live one is the Airflow Variable `ai_router_config` (JSON, created with these defaults on the first run and
edited in the UI). This repository is public: here go only the NAMES of the Variables that hold the keys.

providers.<name>
    kind           "openai" (any OpenAI-compatible chat API: text) or "cloudflare" (Workers AI: images)
    base_url       https address of the API (http only for this same machine)
    key_variable   Airflow Variable with the API key
    free           true = free tier. Anything else is a paid provider and is skipped unless allow_paid is true
    reset_tz       time zone whose midnight resets the daily quota (default UTC)
    rpm, rpd       requests per minute / per day of the whole provider (optional)
    units_per_day  daily allowance in the provider's own unit, such as Cloudflare neurons (optional)
    models.<model> rpm and rpd of that model, units per call, and how it takes its input: plain (no system message
                   or JSON mode) or input ("multipart", "sized" or "steps", for images). A model that is not
                   listed works too, without limits of its own.
aliases.<name>
    type           "text" or "image"
    routes         "provider/model" in order of preference
    max_wait_s     how long a call may wait in all when no route is free (default 90)
    busy_retries   times a call asks a busy model (5xx, no answer) again before the next route (default 0)
    busy_wait_s    seconds before asking it again
"""

from __future__ import annotations

import copy
import logging
from zoneinfo import ZoneInfo

log = logging.getLogger(__name__)

CONFIG_VARIABLE = "ai_router_config"
USAGE_VARIABLE = "ai_router_usage"

KIND_TYPES = {"openai": "text", "cloudflare": "image"}
IMAGE_INPUTS = ("multipart", "sized", "steps")

DEFAULTS: dict = {
    "providers": {
        "gemini": {
            "kind": "openai",
            "base_url": "https://generativelanguage.googleapis.com/v1beta/openai",
            "key_variable": "devocionales_gemini_api_key",
            "free": True,
            "reset_tz": "America/Los_Angeles",
            # Free tier of the account (AI Studio, 18/12/2026), the same figures as devocionales/config.py.
            "models": {
                "gemini-flash-latest": {"rpd": 20},
                "gemini-3.6-flash": {"rpd": 20},
                "gemini-3-flash-preview": {"rpd": 20},
                "gemini-flash-lite-latest": {"rpd": 500},
                "gemini-3.5-flash-lite": {"rpd": 500},
                "gemini-3.1-flash-lite": {"rpd": 500},
                "gemma-4-31b-it": {"rpm": 3, "plain": True},  # 16K tokens a minute
            },
        },
        "cloudflare": {
            "kind": "cloudflare",
            # The account id is not secret (it is in every dashboard URL).
            "base_url": "https://api.cloudflare.com/client/v4/accounts/c42d2799af380a0124477ac3cb8904f3",
            "key_variable": "devocionales_cf_ai_token",
            "free": True,
            "reset_tz": "UTC",
            "units_per_day": 10_000,  # neurons of the free allowance
            # Neurons per 4:5 image, measured on 2026-12-18 in the Workers AI analytics (lucid-origin: estimated
            # from its price). FLUX.2 and Leonardo do not report what they spend, so these figures count.
            "models": {
                "@cf/black-forest-labs/flux-2-klein-4b": {"units": 104, "input": "multipart"},
                "@cf/black-forest-labs/flux-1-schnell": {"units": 173, "input": "steps"},
                "@cf/black-forest-labs/flux-2-klein-9b": {"units": 1364, "input": "multipart"},
                "@cf/black-forest-labs/flux-2-dev": {"units": 6674, "input": "multipart"},
                "@cf/leonardo/lucid-origin": {"units": 3300, "input": "sized"},
                "@cf/leonardo/phoenix-1.0": {"units": 2776, "input": "sized"},
            },
        },
    },
    "aliases": {
        # Summaries, reviews and image scenes: the 20/day Flash models first, then the 500/day Lite ones.
        "text-summary": {
            "type": "text",
            "busy_retries": 1,
            "busy_wait_s": 300,
            "routes": [
                "gemini/gemini-flash-latest",
                "gemini/gemini-3.6-flash",
                "gemini/gemini-3-flash-preview",
                "gemini/gemini-flash-lite-latest",
                "gemini/gemini-3.5-flash-lite",
                "gemini/gemini-3.1-flash-lite",
                "gemini/gemma-4-31b-it",
            ],
        },
        # Fixing misheard words of a transcript: long input and output, mechanical task.
        "text-correction": {
            "type": "text",
            "busy_retries": 1,
            "busy_wait_s": 300,
            "routes": [
                "gemini/gemini-flash-lite-latest",
                "gemini/gemini-3.5-flash-lite",
                "gemini/gemini-3.1-flash-lite",
                "gemini/gemma-4-31b-it",
            ],
        },
        "image-comic": {
            "type": "image",
            "routes": [
                "cloudflare/@cf/black-forest-labs/flux-2-klein-4b",
                "cloudflare/@cf/black-forest-labs/flux-1-schnell",
            ],
        },
    },
}


def split_route(route: str) -> tuple[str, str]:
    """("provider", "model"): the model may have slashes of its own."""
    provider, _, model = str(route).partition("/")
    return provider, model


def validate(cfg: dict) -> dict:
    """The same configuration, or ValueError with everything that is wrong in it (it is edited by hand)."""
    if not isinstance(cfg, dict):
        raise ValueError(f"{CONFIG_VARIABLE}: not a JSON object")
    bad = []
    providers, aliases = cfg.get("providers") or {}, cfg.get("aliases") or {}
    for name, p in providers.items():
        if p.get("kind") not in KIND_TYPES:
            bad.append(f"provider {name}: kind must be one of {', '.join(KIND_TYPES)}")
        if not str(p.get("base_url", "")).startswith(("https://", "http://127.0.0.1:")):
            bad.append(f"provider {name}: base_url must start with https://")
        if not p.get("key_variable"):
            bad.append(f"provider {name}: key_variable is missing")
        try:
            ZoneInfo(p.get("reset_tz", "UTC"))
        except (KeyError, ValueError, OSError):
            bad.append(f"provider {name}: unknown reset_tz {p.get('reset_tz')!r}")
        for limits, where in [(p, name), *((m, f"{name}/{k}") for k, m in (p.get("models") or {}).items())]:
            for k in ("rpm", "rpd", "units_per_day", "units"):
                v = limits.get(k)
                if v is not None and (isinstance(v, bool) or not isinstance(v, (int, float)) or v < 0):
                    bad.append(f"{where}: {k} must be a number")
            if limits.get("input", "steps") not in IMAGE_INPUTS:
                bad.append(f"{where}: input must be one of {', '.join(IMAGE_INPUTS)}")
    for name, a in aliases.items():
        for k in ("max_wait_s", "busy_retries", "busy_wait_s"):
            v = a.get(k, 0)
            if isinstance(v, bool) or not isinstance(v, (int, float)) or v < 0:
                bad.append(f"alias {name}: {k} must be a number")
        if not a.get("routes"):
            bad.append(f"alias {name}: routes is empty")
        for route in a.get("routes") or []:
            provider, model = split_route(route)
            if provider not in providers or not model:
                bad.append(f"alias {name}: route {route!r} is not «provider/model» with a known provider")
            elif KIND_TYPES.get(providers[provider].get("kind")) != a.get("type"):
                bad.append(f"alias {name}: {provider} does not do type {a.get('type')!r}")
    if bad:
        raise ValueError(f"{CONFIG_VARIABLE}: " + "; ".join(bad))
    return cfg


def first_config(old: dict | None) -> dict:
    """DEFAULTS with the models and limits that devocionales_config had before the router existed, so the first
    run behaves as the last one without it. Used once, when the Variable is created."""
    cfg, old = copy.deepcopy(DEFAULTS), old or {}
    gemini, cloudflare = cfg["providers"]["gemini"], cfg["providers"]["cloudflare"]
    aliases = cfg["aliases"]

    def routes(provider: str, models: list) -> list[str]:
        return list(dict.fromkeys(f"{provider}/{m}" for m in models if m))

    try:
        if old.get("llm_model"):
            # A Variable from before the fallback list existed has no such key: the default models follow.
            default = [split_route(r)[1] for r in aliases["text-summary"]["routes"]]
            fallback = old.get("llm_fallback_models", default) or []
            aliases["text-summary"]["routes"] = routes("gemini", [old["llm_model"], *fallback])
        if "llm_correct_models" in old:  # empty = the same models as the summary
            fix = routes("gemini", old["llm_correct_models"] or [])
            aliases["text-correction"]["routes"] = fix or list(aliases["text-summary"]["routes"])
        if old.get("image_model"):
            first = f"cloudflare/{old['image_model']}"
            rest = [r for r in aliases["image-comic"]["routes"] if r != first]
            aliases["image-comic"]["routes"] = [first, *rest]
        gemini["base_url"] = old.get("llm_base_url") or gemini["base_url"]
        cloudflare["units_per_day"] = old.get("image_daily_neurons", cloudflare["units_per_day"])
        if old.get("cf_api") and old.get("cf_account_id"):
            cloudflare["base_url"] = f"{old['cf_api'].rstrip('/')}/accounts/{old['cf_account_id']}"
        return validate(cfg)
    except (TypeError, ValueError, AttributeError) as exc:
        log.warning("devocionales_config not used for the router, default models instead: %s", exc)
        return copy.deepcopy(DEFAULTS)
