"""AI router: order of the routes, free limits, failures and the calls to each kind of API."""

from __future__ import annotations

import base64
import copy
import json
from datetime import UTC, datetime, timedelta

import pytest

from ai_router import providers
from ai_router.config import DEFAULTS, first_config, validate
from ai_router.core import Router, RouterError, Unavailable
from ai_router.stats import Stats

KEY = "secret-key-value"


class Reply:
    def __init__(self, status=200, data=None, text=None, headers=None, content=b""):
        self.status_code, self.headers, self.content = status, headers or {}, content
        self.text = text if text is not None else json.dumps(data)

    def json(self):
        return json.loads(self.text)


def chat(text="hola"):
    return Reply(data={"choices": [{"message": {"content": text}}]})


class World:
    """Fake HTTP, clock and storage. `replies[model]` is a Reply, an exception or a list of them in order."""

    def __init__(self, cfg):
        self.cfg, self.replies, self.calls, self.usage = cfg, {}, [], {}
        self.keys = {"k_a": KEY, "k_b": KEY, "devocionales_gemini_api_key": KEY, "devocionales_cf_ai_token": KEY}
        self.time = datetime(2026, 12, 22, 12, 0, tzinfo=UTC)
        self.slept = []

    def post(self, url, headers=None, timeout=None, **kw):
        assert headers == {"Authorization": f"Bearer {KEY}"}
        model = kw["json"]["model"] if url.endswith("/chat/completions") else url.split("/ai/run/")[1]
        self.calls.append((model, url, kw))
        reply = self.replies.get(model) or chat()
        if isinstance(reply, list):
            reply = reply.pop(0)
        if isinstance(reply, Exception):
            raise reply
        return reply

    def sleep(self, s):
        self.slept.append(s)
        self.time += timedelta(seconds=s)

    def save(self, usage):
        self.usage = json.loads(json.dumps(usage))

    def run(self, alias="t", prompt="p", **kw):
        r = Router(
            self.cfg,
            lambda n: self.keys.get(n, ""),
            lambda: copy.deepcopy(self.usage),
            self.save,
            now=lambda: self.time,
            sleep=self.sleep,
        )
        return r.run(alias, prompt, **kw)

    @property
    def models(self):
        return [c[0] for c in self.calls]


@pytest.fixture
def w(monkeypatch):
    p = {"kind": "openai", "free": True}
    world = World(
        {
            "providers": {
                "a": {**p, "base_url": "https://a.test/v1", "key_variable": "k_a", "models": {"m1": {}, "m2": {}}},
                "b": {**p, "base_url": "https://b.test/v1/", "key_variable": "k_b"},
            },
            "aliases": {"t": {"type": "text", "routes": ["a/m1", "a/m2", "b/org/m3"]}},
        }
    )
    monkeypatch.setattr(providers.requests, "post", world.post)
    return world


def test_first_route_answers(w):
    out = w.run(system="s", json_mode=False, temperature=0)
    assert (out.text, out.route, w.models) == ("hola", "a/m1", ["m1"])
    body = w.calls[0][2]["json"]
    assert body["temperature"] == 0 and [m["role"] for m in body["messages"]] == ["system", "user"]


@pytest.mark.parametrize("status", [429, 500, 503])
def test_busy_route_falls_back_and_rests_a_minute(w, status):
    w.replies["m1"] = [Reply(status, text="overloaded"), chat("back")]
    assert w.run().route == "a/m2"
    assert w.run().route == "a/m2"
    w.time += timedelta(seconds=61)
    assert w.run().text == "back"


def test_network_error_falls_back(w):
    w.replies["m1"] = providers.requests.ConnectionError("x")
    assert w.run().route == "a/m2"


@pytest.mark.parametrize("reply", [Reply(429, text="quotaId: GenerateRequestsPerDay"), Reply(404, text="gone")])
def test_daily_quota_and_retired_model_rest_until_the_reset(w, reply):
    w.cfg["providers"]["a"]["reset_tz"] = "America/Los_Angeles"
    w.replies["m1"] = reply
    w.run()
    assert w.usage["rest"]["a/m1"] == "2026-12-23T08:00:00+00:00"  # midnight Pacific time


def test_refused_key_skips_the_provider_and_is_never_shown(w, caplog):
    w.replies["m1"] = Reply(400, text=f"API key not valid: {KEY}")
    assert w.run().route == "b/org/m3"
    assert w.models == ["m1", "org/m3"]
    assert KEY not in caplog.text


def test_only_permanent_failures_do_not_wait(w):
    w.keys["k_b"] = ""
    w.replies.update(m1=Reply(400, text="bad"), m2=chat(" "))
    with pytest.raises(RouterError) as e:
        w.run()
    assert "k_b is empty" in str(e.value) and not w.slept


def test_paid_provider_needs_allow_paid(w):
    w.cfg["aliases"]["t"]["routes"] = ["b/x", "a/m1"]
    del w.cfg["providers"]["b"]["free"]
    assert w.run().route == "a/m1"
    w.cfg["providers"]["b"]["allow_paid"] = True
    assert w.run().route == "b/x"


def test_requests_per_day(w):
    w.cfg["providers"]["a"]["models"]["m1"]["rpd"] = 2
    assert [w.run().route for _ in range(3)] == ["a/m1", "a/m1", "a/m2"]
    w.time += timedelta(days=1)
    assert w.run().route == "a/m1"


def test_requests_per_minute_waits_when_nothing_else_is_left(w):
    w.cfg["aliases"]["t"]["routes"] = ["a/m1"]
    w.cfg["providers"]["a"]["models"]["m1"]["rpm"] = 1
    w.run()
    w.time += timedelta(seconds=20)
    w.run()
    assert w.slept == [40]


def test_unavailable_says_when_to_retry(w):
    w.cfg["aliases"]["t"]["routes"] = ["a/m1"]
    w.cfg["providers"]["a"]["rpd"] = 0
    with pytest.raises(Unavailable) as e:
        w.run()
    assert e.value.retry_at == datetime(2026, 12, 23, tzinfo=UTC) and e.value.daily and not w.calls and not w.slept


def test_always_busy_gives_up_after_max_wait(w):
    w.cfg["aliases"]["t"]["routes"] = ["a/m1"]
    w.replies["m1"] = Reply(503, text="busy")
    with pytest.raises(Unavailable):
        w.run()
    assert sum(w.slept) <= 90


def test_busy_model_is_asked_again_once_per_call(w):
    w.cfg["aliases"]["t"].update(busy_retries=1, busy_wait_s=300)
    w.replies.update(m1=Reply(503, text="high demand"), m2=Reply(500, text="x"))
    assert w.run().route == "b/org/m3"
    assert w.models == ["m1", "m1", "m2", "org/m3"] and w.slept == [300]
    w.calls.clear()
    assert w.run().route == "b/org/m3" and w.models == ["org/m3"]  # both rest for a while


def test_out_today_lists_only_the_daily_quota(w):
    w.replies.update(m1=Reply(429, text="PerDay"), m2=Reply(429, text="per minute"))
    w.run()
    assert w.models == ["m1", "m2", "org/m3"]
    r = Router(w.cfg, lambda n: KEY, lambda: w.usage, w.save, now=lambda: w.time)
    assert r.out_today("text") == {"m1": "2026-12-23T00:00:00+00:00"} and r.out_today("image") == {}


def test_json_mode_skips_a_model_that_does_not_answer_json(w):
    w.replies.update(m1=chat("nope"), m2=chat('```json\n{"a": 1}\n```'))
    out = w.run(json_mode=True)
    assert out.route == "a/m2" and out.json() == {"a": 1}


def test_plain_model_gets_everything_in_the_prompt(w):
    w.cfg["providers"]["a"]["models"]["m1"]["plain"] = True
    w.replies["m1"] = chat("{}")
    w.run(system="sys", json_mode=True)
    body = w.calls[0][2]["json"]
    assert body == {"model": "m1", "messages": [{"role": "user", "content": "sys\n\np"}]}


def test_new_text_provider_is_only_configuration(w):
    w.cfg["providers"]["nvidia"] = {
        "kind": "openai",
        "base_url": "https://integrate.api.nvidia.com/v1",
        "key_variable": "k_a",
        "free": True,
        "rpm": 40,
    }
    w.cfg["aliases"]["t"]["routes"].insert(0, "nvidia/meta/some-model")
    assert w.run().route == "nvidia/meta/some-model"
    assert w.calls[0][1] == "https://integrate.api.nvidia.com/v1/chat/completions"


# --- images (default configuration) ------------------------------------------------------------------------

KLEIN, SCHNELL = "@cf/black-forest-labs/flux-2-klein-4b", "@cf/black-forest-labs/flux-1-schnell"


def image(neurons=None):
    data = {"result": {"image": base64.b64encode(b"img").decode()}}
    return Reply(data=data | ({"usage": {"neurons": neurons}} if neurons else {}))


@pytest.fixture
def cf(monkeypatch):
    world = World(copy.deepcopy(DEFAULTS))
    world.replies = {KLEIN: image(), SCHNELL: image(150)}
    monkeypatch.setattr(providers.requests, "post", world.post)
    return world


def test_image_counts_neurons_and_stops_at_the_allowance(cf):
    out = cf.run("image-comic", "a tree")
    assert out.image == b"img" and "files" in cf.calls[0][2]
    assert cf.usage["day"]["cloudflare"]["units"] == 104
    cf.cfg["providers"]["cloudflare"]["units_per_day"] = 250
    cf.run("image-comic", "a tree")
    with pytest.raises(Unavailable):
        cf.run("image-comic", "a tree")
    assert len(cf.calls) == 2


def test_measured_neurons_replace_the_estimate_and_rejected_calls_are_free(cf):
    cf.replies[KLEIN] = Reply(429, text="you have used up your daily free allocation of 10,000 neurons")
    out = cf.run("image-comic", "a tree")
    assert out.route == f"cloudflare/{SCHNELL}"
    assert cf.usage["day"]["cloudflare"] == {"date": "2026-12-22", "requests": 1, "units": 150}


def test_pinned_route_never_changes_model(cf):
    cf.replies[KLEIN] = Reply(503, text="busy")
    with pytest.raises(Unavailable):
        cf.run("image-comic", "a tree", route=f"cloudflare/{KLEIN}")
    assert set(cf.models) == {KLEIN}


# --- configuration -----------------------------------------------------------------------------------------


def test_defaults_are_valid_and_reuse_the_keys_of_the_devotionals():
    from devocionales.config import SECRET_VARIABLES

    names = {p["key_variable"] for p in validate(DEFAULTS)["providers"].values()}
    assert names == {SECRET_VARIABLES["llm_api_key"], SECRET_VARIABLES["cf_ai_token"]}
    assert all(p["free"] is True for p in DEFAULTS["providers"].values())


def test_validation_reports_every_mistake():
    cfg = copy.deepcopy(DEFAULTS)
    cfg["providers"]["gemini"].update(base_url="http://x", reset_tz="Mars", rpm="40")
    cfg["aliases"]["image-comic"]["routes"].append("gemini/m")
    cfg["aliases"]["text-summary"]["routes"].append("nobody/m")
    with pytest.raises(ValueError) as e:
        validate(cfg)
    for part in ("https://", "Mars", "rpm must be", "does not do type 'image'", "nobody/m"):
        assert part in str(e.value)


def test_first_config_keeps_the_models_of_devocionales_config():
    old = {
        "llm_model": "main",
        "llm_fallback_models": ["b", "main"],
        "llm_correct_models": [],
        "image_model": "@cf/black-forest-labs/flux-1-schnell",
        "image_daily_neurons": 5000,
    }
    cfg = first_config(old)
    assert cfg["aliases"]["text-summary"]["routes"] == ["gemini/main", "gemini/b"]
    assert cfg["aliases"]["text-correction"]["routes"] == ["gemini/main", "gemini/b"]
    assert cfg["aliases"]["image-comic"]["routes"] == [f"cloudflare/{SCHNELL}", f"cloudflare/{KLEIN}"]
    assert cfg["providers"]["cloudflare"]["units_per_day"] == 5000
    assert first_config(None) == DEFAULTS
    # The Variable of the server only has the main model: the default fallbacks stay.
    assert first_config({"llm_model": "gemini-flash-latest"}) == DEFAULTS
    routes = first_config({"llm_model": "main"})["aliases"]["text-summary"]["routes"]
    assert routes == ["gemini/main", *DEFAULTS["aliases"]["text-summary"]["routes"]]
    assert first_config({"llm_model": "x", "llm_base_url": "nonsense"}) == DEFAULTS


def test_every_image_model_of_the_admin_is_configured():
    from devocionales import estilos

    models = DEFAULTS["providers"]["cloudflare"]["models"]
    assert {m: v["neurons"] for m, v in estilos.MODELS.items()} == {m: v["units"] for m, v in models.items()}


# --- statistics ---------------------------------------------------------------------------------------------


def test_stats_have_every_call_and_nothing_private(cf, tmp_path):
    w = cf
    w.replies["gemini-flash-latest"] = Reply(429, text=f"PerDay quota of {KEY}")
    stats = Stats(tmp_path / "ai_router", "my_dag")

    def save(usage):
        w.save(usage)
        stats.state(w.cfg, usage)

    r = Router(w.cfg, lambda n: w.keys.get(n, ""), lambda: copy.deepcopy(w.usage), save, record=stats.call)
    r.run("text-summary", "a private prompt")
    files = {f.name: f for f in (tmp_path / "ai_router").iterdir()}
    assert len(files) == 2
    (log_name,) = [n for n in files if n.startswith("usage-")]
    rows = [json.loads(line) for line in files[log_name].read_text().splitlines()]
    assert [(x["route"], x["result"]) for x in rows] == [
        ("gemini/gemini-flash-latest", "daily"),
        ("gemini/gemini-3.6-flash", "ok"),
    ]
    assert set(rows[0]) == {"at", "dag", "alias", "route", "result", "s", "units"} and rows[0]["dag"] == "my_dag"
    state = json.loads(files["state.json"].read_text())
    assert state["day"]["gemini"]["requests"] == 1 and "gemini/gemini-flash-latest" in state["rest"]
    assert state["providers"]["cloudflare"]["units_per_day"] == 10000
    everything = "".join(f.read_text() for f in files.values())
    for private in (KEY, "a private prompt", "hola", "http", "accounts", "key_variable", "api_key", "cf_ai_token"):
        assert private not in everything


def test_stats_never_stop_a_call(tmp_path):
    (tmp_path / "file").write_text("")
    for folder in (None, tmp_path / "missing" / "ai_router", tmp_path / "file"):
        stats = Stats(folder)
        stats.call("t", "a/b", "ok", 1, 0)
        stats.state(DEFAULTS, {})
