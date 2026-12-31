"""The client of the AI router service gives the DAGs the same as the local router."""

from __future__ import annotations

import base64
from datetime import UTC, datetime

import pytest
import requests

from ai_router import remote
from ai_router.core import RouterError, Unavailable

ME = {
    "aliases": {"image-comic": {"type": "image", "ready": True}},
    "out_today": {"text": {"m": "2027-01-01T08:00:00+00:00"}, "image": {}},
    "units_per_day": {"cloudflare": 10000},
}


class Reply:
    def __init__(self, status, data):
        self.status_code, self.data = status, data

    def json(self):
        if isinstance(self.data, Exception):
            raise self.data
        return self.data


@pytest.fixture
def service(monkeypatch):
    calls, box = [], {"reply": Reply(200, ME)}

    def request(method, url, headers=None, timeout=None, json=None):
        assert headers == {"Authorization": "Bearer token"} and timeout
        calls.append((method, url, json))
        if isinstance(box["reply"], Exception):
            raise box["reply"]
        return box["reply"]

    monkeypatch.setattr(remote.requests, "request", request)
    return remote.RemoteRouter("http://ai-router:8080/", "token"), box, calls


def test_text_and_image(service):
    router, box, calls = service
    box["reply"] = Reply(200, {"route": "a/org/m", "text": '{"x": 1}', "units": 0, "measured": False})
    out = router.run("text-summary", "p", system="s", json_mode=True, temperature=0.2)
    assert out.json() == {"x": 1} and out.model == "org/m"
    sent = {"alias": "text-summary", "prompt": "p", "route": "", "system": "s", "json_mode": True, "temperature": 0.2}
    assert calls == [("POST", "http://ai-router:8080/v1/run", sent)]
    img = base64.b64encode(b"img").decode()
    box["reply"] = Reply(200, {"route": "cloudflare/m", "image": img, "units": 104, "measured": True})
    out = router.run("image-comic", "p", route="cloudflare/m")
    assert (out.image, out.units, out.measured, out.text) == (b"img", 104, True, "")


def test_what_the_dags_read_of_the_configuration(service):
    router, _, calls = service
    assert router.cfg["providers"]["cloudflare"]["units_per_day"] == 10000
    assert router.cfg["aliases"]["image-comic"]["type"] == "image" and len(calls) == 1
    assert router.out_today("text") == ME["out_today"]["text"]


def test_out_of_quota_keeps_the_time(service):
    router, box, _ = service
    body = {"error": "unavailable", "detail": "x", "retry_at": "2027-01-01T08:00:00+00:00", "daily": True}
    box["reply"] = Reply(503, body)
    with pytest.raises(Unavailable) as e:
        router.run("text-summary", "p")
    assert e.value.daily and e.value.retry_at == datetime(2027, 1, 1, 8, tzinfo=UTC)


@pytest.mark.parametrize("reply", [requests.ConnectionError("x"), Reply(502, ValueError("not JSON"))])
def test_service_down_is_not_a_failed_attempt(service, reply):
    router, box, _ = service
    box["reply"] = reply
    with pytest.raises(Unavailable) as e:
        router.run("text-summary", "p")
    assert not e.value.daily and e.value.retry_at > datetime.now(UTC)


@pytest.mark.parametrize("status", [401, 403, 502])
def test_refusals_are_errors(service, status):
    router, box, _ = service
    box["reply"] = Reply(status, {"error": "no_route", "detail": "key missing"})
    with pytest.raises(RouterError, match="key missing"):
        router.run("text-summary", "p")
