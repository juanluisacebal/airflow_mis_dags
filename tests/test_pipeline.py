"""End-to-end run of the pipeline steps against the fake services of conftest.py."""

from __future__ import annotations

import pytest
from conftest import HAS_ESPEAK, HAS_WHISPER

from ai_router.config import first_config
from ai_router.core import Router, Unavailable
from devocionales import pipeline, publish, sources
from devocionales.config import Secrets, Settings
from devocionales.sources import Episode


@pytest.fixture(autouse=True)
def private_tmp(tmp_path, monkeypatch):
    # The transcript cache lives in the temp dir: keep each test's cache apart.
    monkeypatch.setattr(pipeline.tempfile, "tempdir", str(tmp_path))


def settings(world, **over) -> Settings:
    cfg = Settings(
        rss_url="",
        inbox_url=f"{world.url}/inbox",
        transcriber_url=world.url,
        github_api=f"{world.url}/gh",
        min_transcript_words=8 if (HAS_ESPEAK or not HAS_WHISPER) else 0,
        min_point_support=0.6,
        control_url=f"{world.url}/control",
        github_repo="owner/web",
        llm_pause_s=0,
    )
    for k, v in over.items():
        setattr(cfg, k, v)
    return cfg


def router(world, *summary: str, correct: tuple = (), usage: dict | None = None, neurons: float = 10_000, busy=None):
    """The real router against the fake services, with these text models. busy: list that collects the waits."""
    cfg = first_config({"llm_base_url": f"{world.url}/llm", "cf_api": f"{world.url}/cf", "cf_account_id": "acc"})
    aliases = cfg["aliases"]
    if summary:
        aliases["text-summary"]["routes"] = [f"gemini/{m}" for m in summary]
    aliases["text-correction"]["routes"] = [f"gemini/{m}" for m in correct] or aliases["text-summary"]["routes"]
    if busy is None:
        for a in aliases.values():
            a.update(busy_retries=0, max_wait_s=0)
    cfg["providers"]["cloudflare"]["units_per_day"] = neurons
    usage = {} if usage is None else usage
    keys = {"devocionales_gemini_api_key": "llm-key", "devocionales_cf_ai_token": "cf-token"}
    sleep = busy.append if busy is not None else lambda s: None
    return Router(cfg, keys.get, lambda: usage, usage.update, sleep=sleep)


SECRETS = Secrets(llm_api_key="llm-key", github_token="gh-token", inbox_token="inbox-token", cf_ai_token="cf-token")


def test_discover_without_rss_reads_the_inbox(world, caplog):
    caplog.set_level("INFO")
    eps = pipeline.discover(settings(world), SECRETS, processed={})
    assert [e.key for e in eps] == ["inbox:abc123"]
    assert "No RSS feed configured" in caplog.text
    assert pipeline.discover(settings(world), SECRETS, processed={"inbox:abc123": {}}) == []


def test_discover_skips_inbox_without_token(world, caplog):
    assert pipeline.discover(settings(world), Secrets(), processed={}) == []
    assert "devocionales_inbox_token" in caplog.text


def test_full_run_publishes_with_auto_merge(world):
    cfg = settings(world)
    [ep] = pipeline.discover(cfg, SECRETS, {})
    entry = pipeline.process(ep, cfg, SECRETS, router(world))

    if HAS_ESPEAK and HAS_WHISPER:  # real Whisper tiny on synthetic Spanish speech
        text = world.transcripts[-1].lower()
        assert any(w in text for w in ("paz", "dios", "esperanza", "oremos", "jesús")), text
    assert entry["status"] == "auto-merge", entry["problems"]
    assert ("POST", "/gh/graphql") in world.calls
    [(path, md)] = world.files.items()
    assert path.startswith("src/content/devocionales/2026-12-18-la-paz-de-dios") and path.endswith(".md")
    assert md.startswith('---\ntitle: "La paz de Dios"\ndate: 2026-12-18\n')
    assert "\npoints: [" in md and "<summary>Transcripción completa</summary>" in md
    assert [r["estado"] for r in world.inbox_reports] == ["procesando", "publicado"]
    assert world.inbox_reports[-1]["pr_url"] == entry["pr"]


def test_unsupported_summary_leaves_pr_open(world):
    cfg = settings(world)
    world.llm_points = ["Punto inventado sobre astronautas marcianos"] * 5
    [ep] = pipeline.discover(cfg, SECRETS, {})
    entry = pipeline.process(ep, cfg, SECRETS, router(world))
    assert entry["status"] == "review"
    assert any("poco apoyo" in p for p in entry["problems"])
    assert ("POST", "/gh/graphql") not in world.calls
    assert "Sin merge automático" in world.prs[0]["body"]
    assert world.inbox_reports[-1]["estado"] == "revisar"


def test_short_transcript_leaves_pr_open_without_calling_the_llm(world):
    cfg = settings(world, min_transcript_words=10_000)
    [ep] = pipeline.discover(cfg, SECRETS, {})
    entry = pipeline.process(ep, cfg, SECRETS, router(world))
    assert entry["status"] == "review"
    assert "muy corta" in entry["problems"][0]
    assert ("POST", "/llm/chat/completions") not in world.calls


def test_missing_llm_key_leaves_pr_open(world):
    cfg = settings(world)
    secrets = Secrets(github_token="gh-token", inbox_token="inbox-token")
    [ep] = pipeline.discover(cfg, secrets, {})
    entry = pipeline.process(ep, cfg, secrets, router(world))
    assert entry["status"] == "review"
    assert "devocionales_gemini_api_key" in entry["problems"][0]


def test_rate_limited_llm_defers_without_opening_a_pr(world):
    cfg = settings(world)
    [ep] = pipeline.discover(cfg, SECRETS, {})
    world.llm_status = 429
    with pytest.raises(Unavailable):
        pipeline.process(ep, cfg, SECRETS, router(world))
    assert world.prs == [] and world.files == {}
    assert [r["estado"] for r in world.inbox_reports] == ["procesando", "pendiente"]

    # Next run: the transcript is reused and the article is published.
    world.llm_status = 200
    n = len(world.transcripts)
    entry = pipeline.process(ep, cfg, SECRETS, router(world))
    assert len(world.transcripts) == n
    assert entry["status"] == "auto-merge", entry["problems"]


def test_discover_puts_inbox_first_and_newest_rss_first(world, monkeypatch):
    rss = [
        Episode(key=f"rss:{i}", source="rss", title=f"Ep {i}", date=f"2026-09-0{i}", audio_url="x") for i in (1, 2, 3)
    ]
    monkeypatch.setattr(sources, "fetch_rss", lambda url, since="": rss)
    cfg = settings(world, rss_url="https://feed/rss", max_episodes_per_run=3)
    assert [e.key for e in pipeline.discover(cfg, SECRETS, {})] == ["inbox:abc123", "rss:3", "rss:2"]


def test_overloaded_model_falls_back(world):
    cfg = settings(world)
    [ep] = pipeline.discover(cfg, SECRETS, {})
    world.llm_status, world.llm_ok_models = 503, {"backup-2"}
    entry = pipeline.process(ep, cfg, SECRETS, router(world, "main", "backup-1", "backup-2"))
    # Once backup-2 answers, the next prompts of the episode go straight to it.
    assert world.llm_models == ["main", "backup-1", "backup-2", "backup-2", "backup-2"]
    assert entry["status"] == "auto-merge", entry["problems"]


def test_busy_model_is_asked_again_after_a_wait(world):
    waits = []
    cfg = settings(world)
    [ep] = pipeline.discover(cfg, SECRETS, {})
    world.llm_status, world.llm_ok_models = 503, {"backup"}
    entry = pipeline.process(ep, cfg, SECRETS, router(world, "main", "backup", busy=waits))
    # main gets a second chance 5 minutes later; then backup answers and keeps the rest of the episode.
    assert world.llm_models[:3] == ["main", "main", "backup"]
    assert set(world.llm_models[3:]) == {"backup"}
    assert waits == [300]
    assert entry["status"] == "auto-merge", entry["problems"]


def test_quota_errors_do_not_wait(world):
    waits = []
    cfg = settings(world)
    [ep] = pipeline.discover(cfg, SECRETS, {})
    world.llm_status, world.llm_ok_models = 429, {"backup"}
    pipeline.process(ep, cfg, SECRETS, router(world, "main", "backup", busy=waits))
    assert world.llm_models[:2] == ["main", "backup"]
    assert waits == []


def test_repo_without_auto_merge_merges_directly(world):
    cfg = settings(world)
    [ep] = pipeline.discover(cfg, SECRETS, {})
    world.automerge_error = "Auto merge is not allowed for this repository"
    entry = pipeline.process(ep, cfg, SECRETS, router(world))
    assert entry["status"] == "merged"
    assert ("PUT", "/gh/repos/owner/web/pulls/7/merge") in world.calls


def test_retired_model_falls_back(world):
    cfg = settings(world)
    [ep] = pipeline.discover(cfg, SECRETS, {})
    world.llm_status, world.llm_ok_models = 404, {"ok"}
    assert pipeline.process(ep, cfg, SECRETS, router(world, "retired", "ok"))["status"] == "auto-merge"
    assert world.llm_models == ["retired", "ok", "ok", "ok"]


def test_direct_merge_waits_until_mergeable(world, monkeypatch):
    monkeypatch.setattr(publish.time, "sleep", lambda s: None)
    cfg = settings(world)
    [ep] = pipeline.discover(cfg, SECRETS, {})
    world.automerge_error = "Auto merge is not allowed for this repository"
    world.not_mergeable_times = 2
    assert pipeline.process(ep, cfg, SECRETS, router(world))["status"] == "merged"
    merges = [c for c in world.calls if c == ("PUT", "/gh/repos/owner/web/pulls/7/merge")]
    assert len(merges) == 3


def test_three_prompts_correction_summary_review(world):
    cfg = settings(world)
    [ep] = pipeline.discover(cfg, SECRETS, {})
    entry = pipeline.process(ep, cfg, SECRETS, router(world))
    assert world.llm_prompts == ["correct", "summary", "review"]
    assert entry["status"] == "auto-merge", entry["problems"]
    [md] = world.files.values()
    assert "automática" not in md and "\ngenerated: " in md


def test_light_correction_is_published(world):
    cfg = settings(world)
    [ep] = pipeline.discover(cfg, SECRETS, {})
    original = pipeline.cached_transcription(ep, cfg, sources.Inbox(cfg.inbox_url, "inbox-token"), None)["text"]
    words = original.split()
    words[3] = "Uzías"
    world.llm_correction = " ".join(words)
    pipeline.process(ep, cfg, SECRETS, router(world))
    [md] = world.files.values()
    assert "Uzías" in md


def test_rewritten_transcript_is_rejected(world):
    cfg = settings(world)
    [ep] = pipeline.discover(cfg, SECRETS, {})
    world.llm_correction = "Un texto completamente distinto que resume el devocional con otras palabras."
    pipeline.process(ep, cfg, SECRETS, router(world))
    [md] = world.files.values()
    assert "completamente distinto" not in md


def test_review_corrects_the_summary(world):
    cfg = settings(world)
    [ep] = pipeline.discover(cfg, SECRETS, {})
    pipeline.process(ep, cfg, SECRETS, router(world))  # first run to know the transcript words
    pts = world.default_points()
    world.files.clear()
    world.llm_review = {"ok": False, "motivo": "faltaba un tema", "puntos": pts, "libros": [], "temas": ["fe"]}
    entry = pipeline.process(ep, cfg, SECRETS, router(world))
    [md] = world.files.values()
    assert 'topics: ["fe"]' in md
    assert entry["status"] == "auto-merge"


def test_web_control(world):
    cfg = settings(world)
    world.control = {"ocultos": ["a"], "eliminados": {"b": "2026-12-18T20:00:00+00:00"}}
    c = pipeline.web_control(cfg, SECRETS)
    assert c == {
        "ocultos": {"a"},
        "eliminados": {"b": "2026-12-18T20:00:00+00:00"},
        "regenerar": {},
        "imagen_estilo": {},
        "ajustes": {},
        "sin_imagen": None,
        "sin_audio": [],
    }
    assert pipeline.web_control(settings(world, control_url=f"{world.url}/nope"), SECRETS) is None


def test_daily_quota_model_is_skipped_until_reset(world):
    cfg = settings(world)
    usage: dict = {}  # the Variable that keeps the usage between runs
    [ep] = pipeline.discover(cfg, SECRETS, {})
    world.llm_status, world.llm_ok_models, world.llm_daily = 429, {"lite"}, True
    pipeline.process(ep, cfg, SECRETS, router(world, "flash", "lite", usage=usage))
    assert world.llm_models[:2] == ["flash", "lite"]
    assert list(router(world, "flash", "lite", usage=usage).out_today("text")) == ["flash"]
    world.llm_models.clear()
    world.files.clear()
    pipeline.process(
        ep, cfg, SECRETS, router(world, "flash", "lite", usage=usage)
    )  # next hourly run: flash is not tried again
    assert "flash" not in world.llm_models


ARTICLE = '---\ntitle: "Ver al Dios santo"\ndate: 2026-09-07\npoints: ["a"]\n---\n\n<details>x</details>\n'


def test_illustrate_draws_newest_without_image_in_one_pr(world):
    cfg = settings(world, content_dir="src/content/devocionales")
    world.control = {
        "ocultos": ["oculto"],
        "eliminados": {},
        "sin_imagen": [{"id": i, "titulo": i, "puntos": ["p"]} for i in ("oculto", "a", "b", "c", "d")],
    }
    for i in "abcd":
        world.repo_files[f"src/content/devocionales/{i}.md"] = ARTICLE
    done, quota_out = pipeline.illustrate(cfg, SECRETS, router(world), 3)
    assert not quota_out
    assert [d["id"] for d in done] == ["a", "b", "c"]  # hidden skipped, capped at 3
    assert len(world.cf_prompts) == 3 and "no text" in world.cf_prompts[0]
    paths = [t["path"] for t in world.tree]
    assert len(paths) == 9 and len(world.prs) == 1
    md = world.blobs[paths.index("src/content/devocionales/a.md")].decode()
    assert 'image: "/devocionales/img/a.' in md and 'image_alt: "Una familia comparte pan en la mesa"' in md
    import io

    from PIL import Image

    img = Image.open(io.BytesIO(world.blobs[0]))
    assert img.format == "WEBP" and abs(img.size[0] * 5 - img.size[1] * 4) <= 5  # 4:5


def test_illustrate_skips_devotionals_waiting_in_an_open_images_pr(world):
    cfg = settings(world, content_dir="src/content/devocionales")
    world.control = {
        "ocultos": [],
        "eliminados": {},
        "sin_imagen": [{"id": i, "titulo": i, "puntos": ["p"]} for i in "abcd"],
    }
    for i in "abcd":
        world.repo_files[f"src/content/devocionales/{i}.md"] = ARTICLE
    world.open_prs = [{"number": 121, "head": {"ref": "imagenes/20261224100755"}}, {"number": 5, "head": {"ref": "x"}}]
    world.pr_files = {
        121: ["public/devocionales/img/a.1.webp", "src/content/devocionales/a.md", "src/content/devocionales/b.md"],
        5: ["src/content/devocionales/c.md"],  # not an images PR: c still needs its image
    }
    done, _ = pipeline.illustrate(cfg, SECRETS, router(world), 4)
    assert [d["id"] for d in done] == ["c", "d"]


def test_illustrate_reads_every_page_of_the_files_of_an_open_images_pr(world):
    cfg = settings(world, content_dir="src/content/devocionales")
    ids = [f"d{i:02d}" for i in range(40)]
    world.control = {
        "ocultos": [],
        "eliminados": {},
        "sin_imagen": [{"id": i, "titulo": i, "puntos": ["p"]} for i in ids],
    }
    for i in ids:
        world.repo_files[f"src/content/devocionales/{i}.md"] = ARTICLE
    world.open_prs = [{"number": 123, "head": {"ref": "imagenes/1"}}]
    # 3 files per devotional, the article last: the last ones are on the second page.
    world.pr_files = {
        123: [f for i in ids[:38] for f in (f"img/{i}.webp", f"img/{i}.thumb.webp", f"src/content/devocionales/{i}.md")]
    }
    done, _ = pipeline.illustrate(cfg, SECRETS, router(world), 5)
    assert [d["id"] for d in done] == ["d38", "d39"]


def test_illustrate_publishes_what_is_drawn_when_time_runs_out(world, monkeypatch):
    cfg = settings(world, content_dir="src/content/devocionales")
    world.control = {
        "ocultos": [],
        "eliminados": {},
        "sin_imagen": [{"id": i, "titulo": i, "puntos": ["p"]} for i in "abcd"],
    }
    for i in "abcd":
        world.repo_files[f"src/content/devocionales/{i}.md"] = ARTICLE
    # The clock reaches the deadline once three images are drawn.
    monkeypatch.setattr(pipeline.time, "monotonic", lambda: 100 if len(world.cf_prompts) >= 3 else 0)
    done, quota_out = pipeline.illustrate(cfg, SECRETS, router(world), 4, deadline=100)
    assert [d["id"] for d in done] == ["a", "b", "c"] and not quota_out
    assert len(world.prs) == 1  # what was drawn is not lost


def test_illustrate_stops_when_workers_ai_is_out(world):
    cfg = settings(world)
    world.control = {"ocultos": [], "eliminados": {}, "sin_imagen": [{"id": "a", "titulo": "a", "puntos": []}]}
    world.cf_status = 429
    assert pipeline.illustrate(cfg, SECRETS, router(world), 3) == ([], True)
    assert world.prs == []
    world.cf_status, world.cf_error = 503, "busy"  # an outage is not the daily quota: the next run tries again
    assert pipeline.illustrate(cfg, SECRETS, router(world), 3) == ([], False)
    assert pipeline.illustrate(cfg, SECRETS, router(world), 0) == ([], False)


def test_sample_images_publishes_nothing(world):
    cfg = settings(world)
    world.control = {"ocultos": [], "eliminados": {}}
    fallback = {"id": "muestra", "titulo": "Ver al Dios santo", "puntos": ["Isaías vio al Señor"]}
    out = pipeline.sample_images(cfg, SECRETS, router(world), ["m1", "m2"], fallback)
    assert out["id"] == "muestra" and set(out["images"]) == {"m1", "m2"}
    assert world.prs == [] and len(world.cf_prompts) == 2


def test_regenerate_requests_go_before_the_backlog(world, monkeypatch):
    rss = [
        sources.Episode(key=f"rss:{n}", source="rss", title=f"Ep {n}", date="2026-05-0" + str(n), audio_url="")
        for n in (1, 2, 3)
    ]
    monkeypatch.setattr(sources, "fetch_rss", lambda url, since="": rss)
    cfg = settings(world, rss_url="https://feed/rss", max_episodes_per_run=2, inbox_url="")
    keys = [e.key for e in pipeline.discover(cfg, SECRETS, {}, first={"rss:1"})]
    assert keys == ["rss:1", "rss:3"]


def test_weak_points_are_rewritten_or_dropped(world):
    cfg = settings(world)
    [ep] = pipeline.discover(cfg, SECRETS, {})
    pipeline.cached_transcription(ep, cfg, sources.Inbox(cfg.inbox_url, SECRETS.inbox_token), None)
    good = world.default_points()
    world.llm_points = good + ["Punto inventado sobre astronautas marcianos", "Otro sobre cohetes lunares"]
    entry = pipeline.process(ep, cfg, SECRETS, router(world))
    assert "fix" in world.llm_prompts
    assert entry["status"] == "auto-merge", entry["problems"]
    assert not any("marcianos" in md for md in world.files.values())


def test_correction_has_its_own_model_chain(world):
    cfg = settings(world)
    [ep] = pipeline.discover(cfg, SECRETS, {})
    pipeline.process(ep, cfg, SECRETS, router(world, "flash", "lite", correct=("lite-fix",)))
    assert world.llm_models[:3] == ["lite-fix", "flash", "flash"]


def test_existing_branch_is_reset_to_main(world):
    cfg = settings(world)
    world.branch_exists = True
    [ep] = pipeline.discover(cfg, SECRETS, {})
    pipeline.process(ep, cfg, SECRETS, router(world))
    assert any(m == "PATCH" and "/git/refs/heads/devocional/" in p for m, p in world.calls)


def test_illustrate_uses_the_style_chosen_in_the_web_and_budgets_neurons(world):
    from devocionales import estilos

    cfg = settings(world, content_dir="src/content/devocionales")
    world.control = {
        "ocultos": [],
        "eliminados": {},
        "imagen_estilo": {"dibujo": "acuarela", "modelo": "@cf/black-forest-labs/flux-1-schnell"},
        "sin_imagen": [
            {"id": "a", "titulo": "a", "puntos": ["p"]},
            {"id": "b", "titulo": "b", "puntos": ["p"], "estilo": "vidriera", "modelo": "@cf/x/no-existe"},
            {"id": "c", "titulo": "c", "puntos": ["p"]},
        ],
    }
    for i in "abc":
        world.repo_files[f"src/content/devocionales/{i}.md"] = ARTICLE
    world.cf_neurons = 400.0
    budget = {"neurons": 100.0, "per_model": {}}
    done, out = pipeline.illustrate(cfg, SECRETS, router(world, neurons=900), 3, budget)
    assert [d["id"] for d in done] == ["a", "b"] and out  # a third image would go over 900 neurons
    assert world.cf_prompts[0].startswith(estilos.STYLES["acuarela"]["prompt"])
    assert world.cf_prompts[1].startswith(estilos.STYLES["vidriera"]["prompt"])  # per-devotional style
    assert world.cf_models == ["@cf/black-forest-labs/flux-1-schnell"] * 2  # unknown model: the chosen one
    assert budget["neurons"] == 900.0
    assert budget["per_model"]["@cf/black-forest-labs/flux-1-schnell"] == 400.0


def test_default_model_is_klein_and_takes_multipart(world):
    cfg = settings(world, content_dir="src/content/devocionales")
    world.control = {"ocultos": [], "eliminados": {}, "sin_imagen": [{"id": "a", "titulo": "a", "puntos": []}]}
    world.repo_files["src/content/devocionales/a.md"] = ARTICLE
    done, _ = pipeline.illustrate(cfg, SECRETS, router(world), 1)
    assert world.cf_models == ["@cf/black-forest-labs/flux-2-klein-4b"] and "no text" in world.cf_prompts[0]
    assert len(done) == 1


def test_style_samples_publish_previews_and_catalog(world):
    import json as _json

    from devocionales import estilos

    cfg = settings(world)
    budget = {"neurons": 0.0, "per_model": {}}
    catalog = pipeline.style_samples(cfg, SECRETS, router(world), budget)
    assert len(world.cf_prompts) == len(estilos.STYLES) + len(estilos.MODELS)
    paths = [t["path"] for t in world.tree]
    assert pipeline.CATALOG_PATH in paths and "public/devocionales/estilos/dibujo-acuarela.webp" in paths
    saved = _json.loads(world.blobs[paths.index(pipeline.CATALOG_PATH)])
    assert saved == catalog and all(m["medido"] and m["al_dia"] == 66 for m in catalog["modelos"])


def test_illustrate_fails_when_the_web_sends_no_image_queue(world):
    cfg = settings(world)
    world.control = {"ocultos": [], "eliminados": {}}
    with pytest.raises(RuntimeError, match="sin_imagen"):
        pipeline.illustrate(cfg, SECRETS, router(world), 1)


def test_web_settings_only_change_tunable_keys_in_range(world):
    cfg = settings(world)
    control = {"ajustes": {"images_per_run": "3", "points_overlap_min": 0.99, "github_repo": "otro/repo", "x": 1}}
    pipeline.apply_web_settings(cfg, control)
    assert cfg.images_per_run == 3
    assert cfg.points_overlap_min == 0.7  # 0.99 is out of range
    assert cfg.github_repo != "otro/repo"
    pipeline.apply_web_settings(cfg, None)  # web down: nothing changes
    assert cfg.images_per_run == 3


def test_report_status_posts_next_to_the_control_api(world):
    cfg = settings(world)
    pipeline.report_status(cfg, SECRETS, "imagenes", {"count": 2})
    [r] = world.status_reports
    assert r["seccion"] == "imagenes" and r["datos"]["count"] == 2 and r["datos"]["at"]
    pipeline.report_status(settings(world, control_url=f"{world.url}/nope/x"), SECRETS, "x", {})  # no raise


def test_batch_due_every_n_days_until_the_end_date():
    from datetime import UTC, datetime

    cfg = Settings(batch_every_days=3, batch_until="2027-01-01")
    now = datetime(2026, 12, 20, 10, tzinfo=UTC)
    assert pipeline.batching(cfg, now)
    assert pipeline.batch_due(cfg, "", now)
    assert not pipeline.batch_due(cfg, "2026-12-18T10:00:00+00:00", now)
    assert pipeline.batch_due(cfg, "2026-12-17T10:00:00+00:00", now)
    after = datetime(2027, 1, 1, 0, 30, tzinfo=UTC)
    assert not pipeline.batching(cfg, after) and pipeline.batch_due(cfg, "2026-12-31T23:00:00+00:00", after)
    assert not pipeline.batching(Settings(batch_every_days=0), now)


def test_batch_commits_each_devotional_and_opens_one_pr(world):
    cfg = settings(world)
    world.inbox.append({"id": "def456", "titulo": "La esperanza", "fecha": "2026-12-19", "spotify": ""})
    eps = pipeline.discover(cfg, SECRETS, {})
    entries = [pipeline.process(ep, cfg, SECRETS, router(world), batch="devocionales/lote-x") for ep in eps]
    assert [e["status"] for e in entries] == ["lote", "lote"]
    assert world.prs == [] and len(world.files) == 2
    pr, status = pipeline.publish_batch(cfg, SECRETS, "devocionales/lote-x", entries)
    assert status == "auto-merge" and len(world.prs) == 1
    assert world.prs[0]["title"] == "Devocionales: 2 nuevos"
    assert [r["estado"] for r in world.inbox_reports][-2:] == ["publicado", "publicado"]
    assert not any(m == "PATCH" and "/git/refs/heads/" in p for m, p in world.calls)  # the batch branch is kept


def test_convert_audios_uploads_an_aac_copy_and_skips_failures(world):
    cfg = settings(world, audio_upload_url=f"{world.url}/audio")
    world.control["sin_audio"] = [
        {"id": "roto", "audio": f"{world.url}/rss-audio.m4a"},
        {"id": "2026-12-18-la-paz", "audio": f"{world.url}/rss-audio.m4a"},
        {"id": "sin-url", "audio": "ftp://example.com/a.m4a"},
    ]
    done = pipeline.convert_audios(cfg, SECRETS, limit=5)
    assert [d["id"] for d in done] == ["2026-12-18-la-paz"]
    assert world.audio_uploads["2026-12-18-la-paz"].startswith(b"\x00\x00\x00\x1cftypM4A ")
    assert pipeline.convert_audios(cfg, SECRETS, limit=0) == []
