"""Where new devotionals come from: the show's RSS feed and the web admin inbox.

Only official channels: the RSS that Spotify for Creators publishes for the show, and audio that the
church uploads itself from its admin panel. No scraping and no unofficial Spotify APIs.
"""

from __future__ import annotations

import logging
import re
import xml.etree.ElementTree as ET
from dataclasses import asdict, dataclass
from datetime import date, datetime
from email.utils import parsedate_to_datetime
from pathlib import Path
from zoneinfo import ZoneInfo

import requests

log = logging.getLogger(__name__)
MADRID = ZoneInfo("Europe/Madrid")
SPOTIFY_EPISODE = re.compile(r"https://open\.spotify\.com/episode/[A-Za-z0-9]+")
ITUNES = "{http://www.itunes.com/dtds/podcast-1.0.dtd}"


@dataclass
class Episode:
    key: str  # stable id used in the processed registry: "rss:<guid>" or "inbox:<id>"
    source: str  # "rss" | "inbox"
    title: str
    date: str  # YYYY-MM-DD (Europe/Madrid)
    audio_url: str
    spotify_url: str = ""
    inbox_id: str = ""

    def to_dict(self) -> dict:
        return asdict(self)

    @classmethod
    def from_dict(cls, d: dict) -> Episode:
        return cls(**d)


def spotify_link(*texts: str) -> str:
    for t in texts:
        m = SPOTIFY_EPISODE.search(t or "")
        if m:
            return m.group(0)
    return ""


def parse_rss(xml_text: str, since: str = "") -> list[Episode]:
    """Episodes of a podcast RSS (oldest first). Items without an audio enclosure are skipped."""
    root = ET.fromstring(xml_text)
    out = []
    for item in root.iter("item"):
        enclosure = item.find("enclosure")
        audio = enclosure.get("url", "") if enclosure is not None else ""
        if not audio:
            continue
        guid = (item.findtext("guid") or audio).strip()
        title = (item.findtext("title") or item.findtext(f"{ITUNES}title") or "Devocional").strip()
        try:
            when = parsedate_to_datetime(item.findtext("pubDate") or "").astimezone(MADRID).date()
        except (TypeError, ValueError):
            when = datetime.now(MADRID).date()
        if since and when < date.fromisoformat(since):
            continue
        link = (item.findtext("link") or "").strip()
        out.append(
            Episode(
                key=f"rss:{guid}",
                source="rss",
                title=title,
                date=when.isoformat(),
                audio_url=audio,
                spotify_url=spotify_link(link, item.findtext("description") or "") or link,
            )
        )
    return sorted(out, key=lambda e: e.date)


def fetch_rss(url: str, since: str = "") -> list[Episode]:
    r = requests.get(url, timeout=60, headers={"User-Agent": "devocionales-pipeline/1.0"})
    r.raise_for_status()
    return parse_rss(r.text, since)


class Inbox:
    """Client of the private inbox API of the church web (bearer token)."""

    def __init__(self, url: str, token: str, session: requests.Session | None = None):
        self.url = url.rstrip("/")
        self.http = session or requests.Session()
        self.http.headers["Authorization"] = f"Bearer {token}"

    def pending(self) -> list[Episode]:
        r = self.http.get(self.url, timeout=60)
        r.raise_for_status()
        out = []
        for it in r.json().get("pendientes", []):
            out.append(
                Episode(
                    key=f"inbox:{it['id']}",
                    source="inbox",
                    title=it.get("titulo") or "Devocional",
                    date=it.get("fecha") or datetime.now(MADRID).date().isoformat(),
                    audio_url=f"{self.url}/{it['id']}/audio",
                    spotify_url=spotify_link(it.get("spotify") or ""),
                    inbox_id=it["id"],
                )
            )
        return out

    def report(self, inbox_id: str, estado: str, pr_url: str = "", nota: str = "") -> None:
        r = self.http.post(
            f"{self.url}/{inbox_id}/estado", json={"estado": estado, "pr_url": pr_url, "nota": nota}, timeout=60
        )
        r.raise_for_status()


def download(url: str, dest: Path, max_bytes: int, session: requests.Session | None = None) -> Path:
    """Stream an audio file to `dest`, refusing anything bigger than max_bytes."""
    http = session or requests
    with http.get(url, stream=True, timeout=(15, 600)) as r:
        r.raise_for_status()
        size = 0
        with open(dest, "wb") as f:
            for chunk in r.iter_content(1 << 20):
                size += len(chunk)
                if size > max_bytes:
                    raise ValueError(f"audio larger than {max_bytes // (1 << 20)} MB: {url}")
                f.write(chunk)
    log.info("Downloaded %.1f MB", size / (1 << 20))
    return dest
