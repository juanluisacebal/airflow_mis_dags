"""Configuration of the devotionals pipeline.

This repository is public and the Airflow UI shows DAG code to any GitHub login, so nothing here is
sensitive. Settings live in the Airflow Variable `devocionales_config` (JSON, created with these defaults
on the first run so it can be edited in the UI); secrets come from masked Variables set through the
server environment (AIRFLOW_VAR_DEVOCIONALES_*), never from this code.
Settings changed for a while go under "temporary" with an end date (see apply_temporary), so they switch
back by themselves.
"""

from __future__ import annotations

import logging
from dataclasses import dataclass, field, fields
from datetime import UTC, datetime

log = logging.getLogger(__name__)

CONFIG_VARIABLE = "devocionales_config"
STATE_VARIABLE = "devocionales_state"

# Names contain api_key/token: Airflow masks their values in logs and in the UI.
SECRET_VARIABLES = {
    "llm_api_key": "devocionales_gemini_api_key",
    "github_token": "devocionales_github_token",
    "inbox_token": "devocionales_inbox_token",
    # Cloudflare API token with only «Workers AI: Read» (images of the devotionals).
    "cf_ai_token": "devocionales_cf_ai_token",
}
IMAGES_STATE_VARIABLE = "devocionales_imagenes_state"
# Open batch of devotionals: {"branch": "devocionales/lote-YYYY-MM-DD" or "", "last": ISO time of the last batch PR}.
BATCH_VARIABLE = "devocionales_lote"


@dataclass
class Settings:
    # Spotify for Creators RSS of «Un principio aplicable para hoy» (Pastor Emilio Parra).
    # Empty = no RSS: the DAG then only reads the inbox.
    rss_url: str = "https://anchor.fm/s/10eb9ea10/podcast/rss"
    # Addresses of the web and its repository: only in the Variable, never here (this repo is public).
    # Audio uploaded from the web admin («Subir devocional»): https://<web>/api/devocionales/buzon
    inbox_url: str = ""
    # Hidden and deleted devotionals, from the web admin (same token as the inbox). Hidden ones are never
    # reprocessed; deleted ones are processed again from scratch. Empty = /control next to inbox_url.
    control_url: str = ""
    transcriber_url: str = "http://transcriber:9000"
    language: str = "es"
    # The models, their order and their limits are in the Variable ai_router_config (see ai_router/config.py).
    github_api: str = "https://api.github.com"
    github_repo: str = ""  # owner/name of the repository of the web
    github_base: str = "main"
    content_dir: str = "src/content/devocionales"
    auto_merge: bool = True
    # Batches (to spend fewer GitHub Actions minutes: every PR on the web runs its CI): while active, new
    # devotionals wait and go out together in ONE pull request every `batch_every_days` days, and the images
    # in one PR every `batch_every_days` days too (up to `images_per_batch`). Active until `batch_until`
    # (YYYY-MM-DD, exclusive; empty = no end). 0 = one PR per devotional and per image run, as before.
    batch_every_days: int = 3
    batch_until: str = "2027-01-01"
    images_per_batch: int = 10
    # Guards: below these the PR is opened but left for a human to review and merge.
    min_transcript_words: int = 150
    min_points: int = 5
    max_points: int = 8
    min_point_support: float = 0.6  # old name, kept for Variables that still have it; see points_overlap_min
    # Share of a key point's words (stemmed) that must come from the transcript. Points below it get one
    # rewrite with the preacher's words; those still below are dropped. Held for review only if fewer than
    # min_points_kept remain.
    points_overlap_min: float = 0.7
    min_points_kept: int = 3
    max_episodes_per_run: int = 3
    # Gemini calls per episode: transcript correction, summary and self-review. Pause between them
    # (free tier: few requests per minute).
    llm_pause_s: float = 4.0
    correct_transcript: bool = True
    review_summary: bool = True
    max_audio_mb: int = 400
    # RSS items older than this date (YYYY-MM-DD) are ignored, so enabling the feed does not
    # republish the whole back catalogue at once. Empty = no limit.
    rss_since: str = ""
    # Removed from RSS titles («107- X. Un principio aplicable para hoy por el pastor Emilio Parra.» -> «X»);
    # the episode number goes to its own field.
    title_suffix_pattern: str = r"[.\s]*[\"“”]?Un principio aplicable para hoy.*$"
    # Recorded in each registry entry. Published devotionals are NOT regenerated when it changes: only
    # deleting one in the web admin makes the DAG process it again.
    metadata_version: int = 3
    # Browser-friendly audio: the m4a of the Spotify for Creators RSS is ALAC, which only Safari plays. Each
    # hourly run of devocionales_pipeline has the transcriber turn up to `audios_per_run` published devotionals
    # into AAC (mono, `audio_bitrate` bit/s) and uploads them to the web volume (not to Git: no PR, no CI).
    # Empty = /audio next to inbox_url.
    audio_upload_url: str = ""
    audios_per_run: int = 20
    audio_bitrate: int = 64000
    # Illustrations (DAG devocionales_imagenes, every hour at :30): Cloudflare Workers AI, free allowance of
    # 10,000 neurons a day (reset 00:00 UTC); FLUX.1 schnell at 4 steps is about 70 neurons an image.
    images_enabled: bool = True
    images_per_run: int = 1
    images_per_day: int = 24
    # Defaults when the web admin has not chosen (admin → Devocionales → «Estilo de las imágenes»).
    # image_model is the one of the style samples; for the devotionals, the order is that of ai_router_config.
    image_model: str = "@cf/black-forest-labs/flux-2-klein-4b"
    image_style: str = "comic"
    extra: dict = field(default_factory=dict)

    @classmethod
    def from_dict(cls, data: dict | None) -> Settings:
        data = dict(data or {})
        known = {f.name for f in fields(cls)} - {"extra"}
        kwargs = {k: data.pop(k) for k in list(data) if k in known}
        return cls(**kwargs, extra=data)

    def fill_unset(self, keys: tuple[str, ...]) -> list[str]:
        """Give empty `keys` their code default (for Variables created before a default existed)."""
        defaults = Settings()
        filled = []
        for k in keys:
            if getattr(self, k) in ("", None) and getattr(defaults, k):
                setattr(self, k, getattr(defaults, k))
                filled.append(k)
        return filled

    def fill_addresses(self) -> None:
        """The other addresses of the web API, from inbox_url, when they are not set."""
        if self.inbox_url:
            api = self.inbox_url.rsplit("/", 1)[0]
            self.control_url = self.control_url or f"{api}/control"
            self.audio_upload_url = self.audio_upload_url or f"{api}/audio"

    def missing(self) -> list[str]:
        """Settings with no default in the code, without which nothing can be published."""
        return [k for k in ("github_repo", "control_url") if not getattr(self, k)]

    def to_dict(self) -> dict:
        out = {f.name: getattr(self, f.name) for f in fields(self) if f.name != "extra"}
        out.update(self.extra)
        return out


def apply_temporary(cfg: Settings, now: datetime | None = None) -> Settings:
    """Overlay the temporary settings of the Variable while they last.

    devocionales_config may hold {"temporary": {"until": "YYYY-MM-DD", "values": {setting: value}}}: those
    values replace the normal ones (the top-level keys) until that day (UTC, like batch_until), then the normal
    ones apply again with no one editing the Variable. The Variable itself is never rewritten here.
    """
    temp = cfg.extra.get("temporary") or {}
    values = temp.get("values") or {}
    if not values:
        return cfg
    until = str(temp.get("until") or "")
    today = (now or datetime.now(UTC)).date().isoformat()
    if until and today >= until:
        log.info("Temporary settings ended on %s: using the normal ones", until)
        return cfg
    known = {f.name for f in fields(Settings)} - {"extra"}
    applied = {k: v for k, v in values.items() if k in known}
    for k, v in applied.items():
        setattr(cfg, k, v)
    ignored = sorted(set(values) - set(applied))
    log.info(
        "Temporary settings until %s: %s%s",
        until or "further notice",
        applied,
        f" (unknown: {ignored})" if ignored else "",
    )
    return cfg


@dataclass
class Secrets:
    llm_api_key: str = ""
    github_token: str = ""
    inbox_token: str = ""
    cf_ai_token: str = ""

    def missing(self) -> list[str]:
        return [SECRET_VARIABLES[k] for k in SECRET_VARIABLES if not getattr(self, k)]
