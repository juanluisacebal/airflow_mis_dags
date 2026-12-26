"""One function per kind of API. Each makes a single HTTP call and turns failures into ProviderError."""

from __future__ import annotations

import base64
import json
import re

import requests


class ProviderError(Exception):
    """A failed call. `reason` tells the router what to do next:

    daily   out of daily quota, or the model no longer exists: skip it until the quota resets
    rate    per-minute limit: skip it for a short while
    busy    server error or no answer in time: worth asking again a bit later
    auth    the key is missing or refused: skip the whole provider in this call
    bad     the request or the answer is not valid for this model: skip the model in this call
    """

    def __init__(self, msg: str, reason: str, retry_after: float | None = None, sent: bool = True):
        super().__init__(msg)
        self.reason, self.retry_after = reason, retry_after
        self.sent = sent  # False: the provider rejected it, so it spent no units


def _post(url: str, key: str, timeout: float, **kw) -> requests.Response:
    try:
        r = requests.post(url, headers={"Authorization": f"Bearer {key}"}, timeout=(15, timeout), **kw)
    except (requests.ConnectionError, requests.Timeout) as exc:
        raise ProviderError(f"unreachable: {type(exc).__name__}", "busy") from exc
    if r.status_code < 400:
        return r
    text = r.text.replace(key, "***")
    msg, low = f"{r.status_code}: {re.sub(r'\s+', ' ', text)[:300]}", text.lower()
    daily = "perday" in low or "daily" in low or "neuron" in low
    if r.status_code == 404 or (daily and r.status_code < 500):
        raise ProviderError(msg, "daily", sent=False)
    if r.status_code == 429 or r.status_code >= 500:
        after = r.headers.get("retry-after", "")
        reason = "rate" if r.status_code == 429 else "busy"
        raise ProviderError(msg, reason, retry_after=float(after) if after.isdigit() else None, sent=False)
    auth = r.status_code in (401, 403) or "api key" in low  # Gemini answers 400 to a wrong key
    raise ProviderError(msg, "auth" if auth else "bad", sent=False)


def _json(r: requests.Response):
    try:
        return r.json()
    except ValueError as exc:
        raise ProviderError("the answer is not JSON", "bad") from exc


def openai_chat(base_url: str, key: str, model: str, opts: dict, prompt: str, **params) -> tuple[str, None]:
    """Text from an OpenAI-compatible chat API. params: system, json_mode, temperature, timeout."""
    system, json_mode = params.get("system") or "", params.get("json_mode")
    body: dict = {"model": model}
    if params.get("temperature") is not None:
        body["temperature"] = params["temperature"]
    if opts.get("plain"):  # Gemma on the Gemini API takes neither system messages nor JSON mode
        body["messages"] = [{"role": "user", "content": f"{system}\n\n{prompt}".strip()}]
    else:
        body["messages"] = [{"role": "system", "content": system}] if system else []
        body["messages"].append({"role": "user", "content": prompt})
        if json_mode:
            body["response_format"] = {"type": "json_object"}
    url = f"{base_url.rstrip('/')}/chat/completions"
    data = _json(_post(url, key, params.get("timeout") or 300, json=body))
    try:
        text = data["choices"][0]["message"]["content"]
    except (KeyError, IndexError, TypeError):
        text = None
    if not isinstance(text, str) or not text.strip():
        raise ProviderError("empty answer", "bad")
    if json_mode:
        parse_json(text)  # a model that ignores JSON mode is skipped for the next one
    return text, None


def parse_json(text: str):
    """JSON of an answer, with or without a ```json fence."""
    fenced = re.search(r"```(?:json)?\s*(.*?)```", text, re.S)
    try:
        return json.loads(fenced.group(1) if fenced else text)
    except ValueError as exc:
        raise ProviderError("the text is not valid JSON", "bad") from exc


def cloudflare_image(
    base_url: str, key: str, model: str, opts: dict, prompt: str, **params
) -> tuple[bytes, float | None]:
    """(image bytes, neurons if Workers AI reports them). params: width, height, steps, timeout."""
    width, height = params.get("width") or 864, params.get("height") or 1080
    prompt = prompt[:2000]
    kind = opts.get("input", "steps")
    if kind == "multipart":  # FLUX.2
        kw = {"files": {"prompt": (None, prompt), "width": (None, str(width)), "height": (None, str(height))}}
    elif kind == "sized":  # Leonardo
        kw = {"json": {"prompt": prompt, "width": width, "height": height}}
    else:  # FLUX.1 schnell: always square
        kw = {"json": {"prompt": prompt, "steps": params.get("steps") or 4}}
    r = _post(f"{base_url.rstrip('/')}/ai/run/{model}", key, params.get("timeout") or 180, **kw)
    if r.headers.get("content-type", "").startswith("image/"):
        return r.content, None
    data = _json(r)
    result = data.get("result") or {}
    usage = data.get("usage") or result.get("usage") or {}
    try:
        image = base64.b64decode(result.get("image") or "")
    except ValueError:
        image = b""
    if not image:
        raise ProviderError("no image in the answer", "bad")
    neurons = usage.get("neurons")
    return image, float(neurons) if neurons is not None else None


KINDS = {"openai": openai_chat, "cloudflare": cloudflare_image}
