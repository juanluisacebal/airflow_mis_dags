"""End-to-end run of the pipeline steps against the fake services of conftest.py."""

from __future__ import annotations

from conftest import HAS_ESPEAK, HAS_WHISPER

from devocionales import pipeline
from devocionales.config import Secrets, Settings


def settings(world, **over) -> Settings:
    cfg = Settings(
        inbox_url=f"{world.url}/inbox",
        transcriber_url=world.url,
        llm_base_url=f"{world.url}/llm",
        github_api=f"{world.url}/gh",
        min_transcript_words=8 if (HAS_ESPEAK or not HAS_WHISPER) else 0,
        min_point_support=0.6,
    )
    for k, v in over.items():
        setattr(cfg, k, v)
    return cfg


SECRETS = Secrets(llm_api_key="llm-key", github_token="gh-token", inbox_token="inbox-token")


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
    entry = pipeline.process(ep, cfg, SECRETS)

    if HAS_ESPEAK and HAS_WHISPER:  # real Whisper tiny on synthetic Spanish speech
        text = world.transcripts[-1].lower()
        assert any(w in text for w in ("paz", "dios", "esperanza", "oremos", "jesús")), text
    assert entry["status"] == "auto-merge", entry["problems"]
    assert ("POST", "/gh/graphql") in world.calls
    [(path, md)] = world.files.items()
    assert path.startswith("src/content/devocionales/2026-12-18-la-paz-de-dios") and path.endswith(".md")
    assert md.startswith('---\ntitle: "La paz de Dios"\ndate: 2026-12-18\n')
    assert "## Puntos clave" in md and "<summary>Transcripción completa</summary>" in md
    assert [r["estado"] for r in world.inbox_reports] == ["procesando", "publicado"]
    assert world.inbox_reports[-1]["pr_url"] == entry["pr"]


def test_unsupported_summary_leaves_pr_open(world):
    cfg = settings(world)
    world.llm_points = ["Punto inventado sobre astronautas marcianos"] * 5
    [ep] = pipeline.discover(cfg, SECRETS, {})
    entry = pipeline.process(ep, cfg, SECRETS)
    assert entry["status"] == "review"
    assert any("poco apoyo" in p for p in entry["problems"])
    assert ("POST", "/gh/graphql") not in world.calls
    assert "Sin merge automático" in world.prs[0]["body"]
    assert world.inbox_reports[-1]["estado"] == "revisar"


def test_short_transcript_leaves_pr_open_without_calling_the_llm(world):
    cfg = settings(world, min_transcript_words=10_000)
    [ep] = pipeline.discover(cfg, SECRETS, {})
    entry = pipeline.process(ep, cfg, SECRETS)
    assert entry["status"] == "review"
    assert "muy corta" in entry["problems"][0]
    assert ("POST", "/llm/chat/completions") not in world.calls


def test_missing_llm_key_leaves_pr_open(world):
    cfg = settings(world)
    secrets = Secrets(github_token="gh-token", inbox_token="inbox-token")
    [ep] = pipeline.discover(cfg, secrets, {})
    entry = pipeline.process(ep, cfg, secrets)
    assert entry["status"] == "review"
    assert "devocionales_gemini_api_key" in entry["problems"][0]
