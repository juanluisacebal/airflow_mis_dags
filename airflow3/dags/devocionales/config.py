"""Configuration of the devotionals pipeline.

This repository is public and the Airflow UI shows DAG code to any GitHub login, so nothing here is
sensitive. Settings live in the Airflow Variable `devocionales_config` (JSON, created with these defaults
on the first run so it can be edited in the UI); secrets come from masked Variables set through the
server environment (AIRFLOW_VAR_DEVOCIONALES_*), never from this code.
"""

from __future__ import annotations

from dataclasses import dataclass, field, fields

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
    # Audio uploaded from admin.pazyesperanzaalbacete.es («Subir devocional»).
    inbox_url: str = "https://pazyesperanzaalbacete.es/api/devocionales/buzon"
    # Hidden and deleted devotionals, from the web admin (same token as the inbox). Hidden ones are never
    # reprocessed; deleted ones are processed again from scratch.
    control_url: str = "https://pazyesperanzaalbacete.es/api/devocionales/control"
    transcriber_url: str = "http://transcriber:9000"
    language: str = "es"
    # Gemini through its OpenAI-compatible endpoint.
    llm_base_url: str = "https://generativelanguage.googleapis.com/v1beta/openai/"
    llm_model: str = "gemini-flash-latest"
    # Tried in order when llm_model is overloaded or rate limited (503/429).
    # Free tier of the account (AI Studio, 18/12/2026): Flash 20 requests/day, the Flash Lite models 500/day
    # each. With 3 calls per episode and 3 episodes per hourly run (216 calls/day) the Lite models carry the
    # day once Flash runs out. A model that does not exist for the account (404) is skipped.
    # Summary and review: the 20/day Flash models first, then the 500/day Flash Lite ones, Gemma last
    # (14.4K/day but 16K tokens/minute, so calls to it are paced with llm_pause_gemma_s).
    llm_fallback_models: list = field(
        default_factory=lambda: [
            "gemini-3.6-flash",
            "gemini-3-flash-preview",
            "gemini-4-hydrogen",
            "gemini-helium",
            "gemini-flash-lite-latest",
            "gemini-3.5-flash-lite",
            "gemini-3.1-flash-lite",
            "gemma-4-31b-it",
        ]
    )
    # Transcript correction (long input and output, mechanical task): Flash Lite, then Gemma.
    llm_correct_models: list = field(
        default_factory=lambda: [
            "gemini-flash-lite-latest",
            "gemini-3.5-flash-lite",
            "gemini-3.1-flash-lite",
            "gemma-4-31b-it",
        ]
    )
    llm_pause_gemma_s: float = 20
    github_api: str = "https://api.github.com"
    github_repo: str = "juanluisacebal/es.pazyesperanzaalbacete"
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
    # Illustrations (DAG devocionales_imagenes, every hour at :30): Cloudflare Workers AI, free allowance of
    # 10,000 neurons a day (reset 00:00 UTC); FLUX.1 schnell at 4 steps is about 70 neurons an image.
    # The account id is not secret (it is in every dashboard URL); the token is a masked Variable.
    images_enabled: bool = True
    images_per_run: int = 1
    images_per_day: int = 24
    cf_account_id: str = "c42d2799af380a0124477ac3cb8904f3"
    # Defaults when the web admin has not chosen (admin → Devocionales → «Estilo de las imágenes»).
    image_model: str = "@cf/black-forest-labs/flux-2-klein-4b"
    image_style: str = "comic"
    # Free Workers AI neurons a day: the DAG stops when the next image would go over (images_per_day caps too).
    image_daily_neurons: int = 10_000
    image_steps: int = 4
    cf_api: str = "https://api.cloudflare.com/client/v4"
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

    def to_dict(self) -> dict:
        out = {f.name: getattr(self, f.name) for f in fields(self) if f.name != "extra"}
        out.update(self.extra)
        return out


@dataclass
class Secrets:
    llm_api_key: str = ""
    github_token: str = ""
    inbox_token: str = ""
    cf_ai_token: str = ""

    def missing(self) -> list[str]:
        return [SECRET_VARIABLES[k] for k in SECRET_VARIABLES if not getattr(self, k)]
