"""Markdown article for the church web and the pull request that publishes it."""

from __future__ import annotations

import base64
import html
import json
import logging
import re
import time
import unicodedata

import requests

from devocionales import biblia
from devocionales.sources import Episode

log = logging.getLogger(__name__)
API = "https://api.github.com"


def slugify(text: str, max_len: int = 60) -> str:
    text = unicodedata.normalize("NFKD", text.lower())
    text = "".join(c for c in text if not unicodedata.combining(c))
    text = re.sub(r"[^a-z0-9]+", "-", text).strip("-")
    return text[:max_len].rstrip("-") or "devocional"


def paragraphs(segments: list[dict], text: str, max_chars: int = 700) -> list[str]:
    """Group Whisper segments into readable paragraphs (falls back to the plain text)."""
    if not segments:
        return [text.strip()] if text.strip() else []
    out, cur = [], ""
    for s in segments:
        t = (s.get("text") or "").strip()
        if not t:
            continue
        cur = f"{cur} {t}".strip()
        if len(cur) >= max_chars and cur[-1:] in ".?!":
            out.append(cur)
            cur = ""
    if cur:
        out.append(cur)
    return out


def sentence_paragraphs(text: str, max_chars: int = 700) -> list[str]:
    """Plain text split into paragraphs of whole sentences."""
    return paragraphs([{"text": s} for s in re.split(r"(?<=[.?!])\s+", text.strip())], text, max_chars)


_MD_SPECIAL = re.compile(r"([\\`*_\[\]#|~])")


def md_text(s: str) -> str:
    """Plain text safe inside Markdown: HTML escaped and Markdown syntax neutralized."""
    s = _MD_SPECIAL.sub(r"\\\1", html.escape(s.strip()))
    return re.sub(r"^(\d+)([.)])", r"\1\\\2", re.sub(r"^([>+-])", r"\\\1", s))


def _yaml_str(s: str) -> str:
    return json.dumps(s, ensure_ascii=False)  # a JSON string is a valid YAML double-quoted scalar


def display_title(title: str, suffix: str = "") -> str:
    return biblia.clean_title(title, suffix)


def _yaml_list(xs: list[str]) -> str:
    return "[" + ", ".join(_yaml_str(x) for x in xs) + "]"


def render_markdown(
    ep: Episode,
    points: list[str],
    transcription: dict,
    books: list[str] | None = None,
    topics: list[str] | None = None,
    suffix: str = "",
    text: str | None = None,
    generated: str = "",
    summary: str = "",
) -> str:
    """Article in the format of src/content/devocionales of the web (Astro content collection).

    Title, points, books and topics go in the front matter (the web renders them and lets an admin
    override them); the body only holds the transcript.
    """
    esc = md_text  # transcript is plain text: no HTML/Markdown injection
    title = display_title(ep.title, suffix)
    lines = ["---", f"title: {_yaml_str(title)}", f"date: {ep.date}"]
    if (n := biblia.episode_number(ep.title)) is not None:
        lines.append(f"episode: {n}")
    if ep.spotify_url:
        lines.append(f"spotify: {_yaml_str(ep.spotify_url)}")
    if ep.source == "rss" and ep.audio_url.startswith("https://"):
        lines.append(f"audio: {_yaml_str(ep.audio_url)}")  # public enclosure of the RSS feed
    if generated:
        lines.append(f"generated: {_yaml_str(generated)}")
    lines += [
        f"source: {ep.source}",
        f"description: {_yaml_str(summary or (points[0] if points else title))}",
        f"points: {_yaml_list(points)}",
        f"books: {_yaml_list(books or [])}",
        f"topics: {_yaml_list(topics or [])}",
        "---",
        "",
    ]
    lines += ["<details>", "<summary>Transcripción completa</summary>", ""]
    if text is None or text == transcription.get("text", ""):
        paras = paragraphs(transcription.get("segments") or [], transcription.get("text", ""))
    else:  # corrected by the LLM: the Whisper segments no longer match the text
        paras = sentence_paragraphs(text)
    lines += [f"{esc(p)}\n" for p in paras]
    lines += ["</details>", ""]
    return "\n".join(lines)


class GitHub:
    def __init__(self, token: str, repo: str, session: requests.Session | None = None, api: str = API):
        self.repo = repo
        self.api = api.rstrip("/")
        self.sleep = time.sleep
        self.http = session or requests.Session()
        self.http.headers.update(
            {
                "Authorization": f"Bearer {token}",
                "Accept": "application/vnd.github+json",
                "X-GitHub-Api-Version": "2022-11-28",
            }
        )

    def _req(self, method: str, path: str, ok=(200, 201), **kw) -> requests.Response:
        r = self.http.request(method, f"{self.api}{path}", timeout=60, **kw)
        if r.status_code not in ok:
            raise RuntimeError(f"GitHub {method} {path}: {r.status_code} {r.text[:300]}")
        return r

    def open_pr(self, branch: str, base: str, path: str, content: str, title: str, body: str) -> dict:
        """Create (or reuse) the branch, write the file and open (or reuse) the PR. Idempotent."""
        self.write_file(branch, base, path, content, f"Devocional: {title}")
        return self.open_or_update_pr(branch, base, f"Devocional: {title}", body)

    def write_file(self, branch: str, base: str, path: str, content: str, message: str, reset: bool = True) -> None:
        """Commit one file on `branch`, created from `base` if missing. reset=True starts an existing branch
        again from the current base (a branch left by an earlier attempt may conflict); reset=False adds the
        file to what the branch already has (a batch of several devotionals)."""
        repo = f"/repos/{self.repo}"
        base_sha = self._req("GET", f"{repo}/git/ref/heads/{base}").json()["object"]["sha"]
        r = self._req("POST", f"{repo}/git/refs", ok=(201, 422), json={"ref": f"refs/heads/{branch}", "sha": base_sha})
        if r.status_code == 422 and reset:
            # The PR, if open, follows the branch.
            self._req("PATCH", f"{repo}/git/refs/heads/{branch}", json={"sha": base_sha, "force": True})
            log.info("Branch %s already existed: reset to %s %s", branch, base, base_sha[:7])
        existing = self._req("GET", f"{repo}/contents/{path}", ok=(200, 404), params={"ref": branch})
        put = {"message": message, "content": base64.b64encode(content.encode()).decode(), "branch": branch}
        if existing.status_code == 200:
            put["sha"] = existing.json()["sha"]
        self._req("PUT", f"{repo}/contents/{path}", json=put)

    def open_or_update_pr(self, branch: str, base: str, title: str, body: str) -> dict:
        """Open the PR of `branch`, or reuse the open one (its description must match the new content)."""
        repo = f"/repos/{self.repo}"
        owner = self.repo.split("/")[0]
        prs = self._req("GET", f"{repo}/pulls", params={"head": f"{owner}:{branch}", "state": "open"}).json()
        if prs:
            self._req("PATCH", f"{repo}/pulls/{prs[0]['number']}", json={"body": body})
            return prs[0]
        return self._req(
            "POST", f"{repo}/pulls", json={"title": title, "head": branch, "base": base, "body": body}
        ).json()

    def read_file(self, path: str, ref: str) -> str:
        r = self._req("GET", f"/repos/{self.repo}/contents/{path}", params={"ref": ref})
        return base64.b64decode(r.json()["content"]).decode()

    def pending_ids(self, base: str, branch_prefix: str, content_dir: str) -> set[str]:
        """Ids of the articles under content_dir that open PRs from branches starting with branch_prefix
        change: work already done but not on the web yet."""
        repo = f"/repos/{self.repo}"
        prs = self._req("GET", f"{repo}/pulls", params={"state": "open", "base": base, "per_page": 100}).json()
        ids: set[str] = set()
        prefix = content_dir.rstrip("/") + "/"
        for pr in prs:
            if not (pr.get("head") or {}).get("ref", "").startswith(branch_prefix):
                continue
            files, page = [], 1
            while True:  # an images PR has 3 files per devotional: more than one page from 34 images on
                chunk = self._req(
                    "GET", f"{repo}/pulls/{pr['number']}/files", params={"per_page": 100, "page": page}
                ).json()
                files += chunk
                if len(chunk) < 100:
                    break
                page += 1
            for f in files:
                name = f.get("filename", "")
                if name.startswith(prefix) and name.endswith(".md"):
                    ids.add(name[len(prefix) : -len(".md")])
        return ids

    def open_pr_files(self, branch: str, base: str, files: dict[str, bytes], title: str, body: str) -> dict:
        """One commit with several files (text or binary) on a new branch from base, and its PR."""
        repo = f"/repos/{self.repo}"
        base_sha = self._req("GET", f"{repo}/git/ref/heads/{base}").json()["object"]["sha"]
        base_tree = self._req("GET", f"{repo}/git/commits/{base_sha}").json()["tree"]["sha"]
        tree = []
        for path, data in files.items():
            blob = self._req(
                "POST", f"{repo}/git/blobs", json={"content": base64.b64encode(data).decode(), "encoding": "base64"}
            ).json()
            tree.append({"path": path, "mode": "100644", "type": "blob", "sha": blob["sha"]})
        tree_sha = self._req("POST", f"{repo}/git/trees", json={"base_tree": base_tree, "tree": tree}).json()["sha"]
        commit = self._req(
            "POST", f"{repo}/git/commits", json={"message": title, "tree": tree_sha, "parents": [base_sha]}
        ).json()["sha"]
        r = self._req("POST", f"{repo}/git/refs", ok=(201, 422), json={"ref": f"refs/heads/{branch}", "sha": commit})
        if r.status_code == 422:  # rerun: move the branch to the new commit
            self._req("PATCH", f"{repo}/git/refs/heads/{branch}", json={"sha": commit, "force": True})
        owner = self.repo.split("/")[0]
        prs = self._req("GET", f"{repo}/pulls", params={"head": f"{owner}:{branch}", "state": "open"}).json()
        if prs:
            self._req("PATCH", f"{repo}/pulls/{prs[0]['number']}", json={"body": body})
            return prs[0]
        return self._req(
            "POST", f"{repo}/pulls", json={"title": title, "head": branch, "base": base, "body": body}
        ).json()

    def enable_auto_merge(self, pr: dict) -> str:
        """Squash-merge once the required checks pass. Returns "auto-merge" or "merged"."""
        q = """mutation($id: ID!) {
          enablePullRequestAutoMerge(input: {pullRequestId: $id, mergeMethod: SQUASH}) { clientMutationId }
        }"""
        r = self._req("POST", "/graphql", json={"query": q, "variables": {"id": pr["node_id"]}}).json()
        if not r.get("errors"):
            return "auto-merge"
        msg = json.dumps(r["errors"])[:300]
        # No required checks on the base branch (GitHub refuses auto-merge on a PR that is already clean) or
        # auto-merge disabled in the repo settings: merge now. CI on main still gates the deploy.
        if "clean status" in msg.lower() or "auto merge is not allowed" in msg.lower():
            self.merge(pr)
            return "merged"
        raise RuntimeError(f"auto-merge: {msg}")

    def merge(self, pr: dict, tries: int = 8, pause: float = 5.0) -> None:
        """Squash-merge now. Right after a push GitHub is still computing mergeability and answers 405,
        so wait and retry a few times before giving up."""
        path = f"/repos/{self.repo}/pulls/{pr['number']}/merge"
        for attempt in range(tries):
            r = self._req("PUT", path, ok=(200, 405), json={"merge_method": "squash"})
            if r.status_code == 200:
                return
            log.info("PR #%s not mergeable yet (try %d/%d), waiting", pr["number"], attempt + 1, tries)
            self.sleep(pause)
        state = self._req("GET", f"/repos/{self.repo}/pulls/{pr['number']}").json().get("mergeable_state", "?")
        raise RuntimeError(f"GitHub PUT {path}: still not mergeable after {tries} tries (state: {state})")

    def comment(self, pr: dict, text: str) -> None:
        self._req("POST", f"/repos/{self.repo}/issues/{pr['number']}/comments", json={"body": text})


def pr_body(
    ep: Episode, transcription: dict, problems: list[str], changes: list[str] | None = None, review: str = ""
) -> str:
    mins = round((transcription.get("duration") or 0) / 60)
    lines = [
        f"Devocional del {ep.date} ({'RSS del programa' if ep.source == 'rss' else 'buzón del admin'}), "
        f"{mins} min de audio, transcrito con Whisper ({transcription.get('model', '?')}) y resumido con IA.",
        "",
    ]
    if ep.spotify_url:
        lines += [f"Spotify: {ep.spotify_url}", ""]
    if changes:
        lines += ["Palabras corregidas en la transcripción:", ""] + [f"- {md_text(c)}" for c in changes] + [""]
    if review:
        lines += [f"La revisión del resumen lo corrigió: {md_text(review)}", ""]
    if problems:
        lines += ["**Sin merge automático: revisar antes de publicar.**", ""] + [f"- {p}" for p in problems]
    else:
        lines.append("Pasa las comprobaciones: se publica solo cuando el CI esté en verde.")
    lines += ["", "_PR abierto por el DAG `devocionales_pipeline` de airflow3._"]
    return "\n".join(lines)
