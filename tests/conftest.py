"""Fake services for the pipeline test: inbox, transcriber, LLM and GitHub on one local HTTP server.

The audio is synthetic (espeak-ng speech when available, otherwise a tone): no real recordings of the
church. When faster-whisper is installed (CI), the fake transcriber really transcribes with Whisper tiny.
"""

from __future__ import annotations

import json
import math
import os
import re
import shutil
import struct
import subprocess
import threading
import wave
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs, urlparse

import pytest

SPEECH = (
    "Buenos días. Hoy hablamos de la paz que Dios nos da. Jesús dijo: la paz os dejo, mi paz os doy. "
    "Esa paz no depende de las circunstancias. Cuando tenemos miedo podemos orar y confiar. "
    "La esperanza cristiana descansa en las promesas de Dios. Oremos juntos esta mañana."
)
HAS_ESPEAK = shutil.which("espeak-ng") is not None
try:
    import faster_whisper  # noqa: F401

    HAS_WHISPER = True
except ImportError:
    HAS_WHISPER = False


def make_audio(path: Path) -> Path:
    if HAS_ESPEAK:
        subprocess.run(["espeak-ng", "-v", "es", "-s", "140", "-w", str(path), SPEECH], check=True)
        return path
    rate = 16000
    with wave.open(str(path), "wb") as w:
        w.setnchannels(1)
        w.setsampwidth(2)
        w.setframerate(rate)
        w.writeframes(b"".join(struct.pack("<h", int(6000 * math.sin(i / 8))) for i in range(rate * 2)))
    return path


class FakeWorld:
    def __init__(self, audio: Path):
        self.audio = audio
        self.inbox = [{"id": "abc123", "titulo": "La paz de Dios", "fecha": "2026-12-18", "spotify": ""}]
        self.inbox_reports: list[dict] = []
        self.files: dict[str, str] = {}
        self.prs: list[dict] = []
        self.calls: list[tuple[str, str]] = []
        self.llm_points: list[str] | None = None
        self.llm_status = 200
        self.automerge_error = ""
        self.not_mergeable_times = 0
        self.llm_ok_models: set[str] = set()
        self.llm_correction: str | None = None  # None: the correction prompt returns the text unchanged
        self.llm_review: dict | None = None  # None: the review prompt answers {"ok": true}
        self.llm_prompts: list[str] = []
        self.llm_daily = False
        self.control = {"ocultos": [], "eliminados": {}}
        self.llm_models: list[str] = []
        self.repo_files: dict[str, str] = {}  # files on the base branch of the web repo
        self.open_prs: list[dict] = []  # open PRs of the web repo
        self.pr_files: dict[int, list[str]] = {}  # files each open PR changes
        self.blobs: list[bytes] = []
        self.tree: list[dict] = []
        self.cf_status = 200
        self.cf_error = "you have used up your daily free allocation of 10,000 neurons"
        self.cf_prompts: list[str] = []
        self.cf_models: list[str] = []
        self.status_reports: list[dict] = []
        self.cf_neurons = 150.0
        self.transcripts: list[str] = []
        self.audio_uploads: dict[str, bytes] = {}
        self._model = None

    def transcribe(self, data: bytes) -> dict:
        if not HAS_WHISPER:
            text = SPEECH
            return {"language": "es", "duration": 10.0, "model": "fake", "text": text, "segments": []}
        from faster_whisper import WhisperModel

        if self._model is None:
            root = os.environ.get("WHISPER_MODEL_DIR", str(Path(__file__).parent.parent / ".models"))
            self._model = WhisperModel("tiny", device="cpu", compute_type="int8", download_root=root)
        tmp = self.audio.with_suffix(".upload")
        tmp.write_bytes(data)
        segs, info = self._model.transcribe(str(tmp), language="es", vad_filter=True)
        segs = [{"start": s.start, "end": s.end, "text": s.text.strip()} for s in segs]
        return {
            "language": info.language,
            "duration": info.duration,
            "model": "tiny",
            "text": " ".join(s["text"] for s in segs),
            "segments": segs,
        }

    def default_points(self) -> list[str]:
        # Points built only from words of the transcript, so they pass the grounding check.
        words = [w for w in re.findall(r"\w+", self.transcripts[-1]) if len(w) > 2] or ["paz"]
        return [" ".join(words[i : i + 6]) for i in range(0, 30, 6)]


@pytest.fixture
def world(tmp_path):
    w = FakeWorld(make_audio(tmp_path / "speech.wav"))

    class Handler(BaseHTTPRequestHandler):
        def _send(self, status: int, body=None, raw: bytes | None = None):
            data = raw if raw is not None else json.dumps(body).encode()
            self.send_response(status)
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)

        def _body(self) -> bytes:
            return self.rfile.read(int(self.headers.get("Content-Length") or 0))

        def do_GET(self):  # noqa: N802
            u = urlparse(self.path)
            w.calls.append(("GET", u.path))
            if u.path.startswith("/inbox"):
                assert self.headers["Authorization"] == "Bearer inbox-token"
                if u.path == "/inbox":
                    return self._send(200, {"pendientes": w.inbox})
                return self._send(200, raw=w.audio.read_bytes())
            if u.path == "/rss-audio.m4a":  # public audio of an RSS episode (no token)
                return self._send(200, raw=w.audio.read_bytes())
            if u.path == "/control":
                assert self.headers["Authorization"] == "Bearer inbox-token"
                return self._send(200, w.control)
            if u.path.endswith("/git/ref/heads/main"):
                return self._send(200, {"object": {"sha": "base"}})
            if "/contents/" in u.path:
                path = u.path.split("/contents/")[1]
                if path in w.repo_files:
                    import base64

                    return self._send(200, {"content": base64.b64encode(w.repo_files[path].encode()).decode()})
                return self._send(404, {"message": "Not Found"})
            if "/git/commits/" in u.path:
                return self._send(200, {"tree": {"sha": "base-tree"}})
            if u.path.endswith("/pulls"):
                if "head=" in u.query:
                    return self._send(200, [])
                return self._send(200, w.open_prs)
            if "/pulls/" in u.path and u.path.endswith("/files"):
                n = int(u.path.split("/pulls/")[1].split("/")[0])
                q = parse_qs(u.query)
                size, page = int(q.get("per_page", ["30"])[0]), int(q.get("page", ["1"])[0])
                names = w.pr_files.get(n, [])[(page - 1) * size : page * size]
                return self._send(200, [{"filename": f} for f in names])
            return self._send(404, {})

        def do_POST(self):  # noqa: N802
            u = urlparse(self.path)
            w.calls.append(("POST", u.path))
            body = self._body()
            if u.path == "/estado":
                w.status_reports.append(json.loads(body))
                return self._send(200, {"ok": True})
            if u.path.startswith("/inbox/"):
                w.inbox_reports.append(json.loads(body))
                return self._send(200, {"ok": True})
            if u.path == "/convert":
                assert parse_qs(u.query)["bitrate"] == ["64000"] and body
                return self._send(200, raw=b"\x00\x00\x00\x1cftypM4A " + body[:16])
            if u.path.startswith("/audio/"):
                assert self.headers["Authorization"] == "Bearer inbox-token"
                if u.path.endswith("/roto"):
                    return self._send(404, {})
                w.audio_uploads[u.path.removeprefix("/audio/")] = body
                return self._send(200, {"ok": True})
            if u.path == "/transcribe":
                assert parse_qs(u.query)["language"] == ["es"]
                result = w.transcribe(body)
                w.transcripts.append(result["text"])
                return self._send(200, result)
            if u.path == "/llm/chat/completions":
                assert self.headers["Authorization"] == "Bearer llm-key"
                req = json.loads(body)
                model, prompt = req["model"], req["messages"][-1]["content"]
                w.llm_models.append(model)
                if w.llm_status != 200 and model not in w.llm_ok_models:
                    msg = "quota exceeded"
                    if w.llm_status == 429 and w.llm_daily:
                        msg += " quotaId: GenerateRequestsPerDayPerProjectPerModel-FreeTier"
                    return self._send(w.llm_status, {"error": {"message": msg}})
                if '"scene"' in prompt:
                    w.llm_prompts.append("scene")
                    answer = {
                        "scene": "A family sharing bread at a table",
                        "alt": "Una familia comparte pan en la mesa",
                    }
                elif "no usan las palabras del predicador" in prompt:
                    w.llm_prompts.append("fix")
                    n = prompt.split("Puntos:\n", 1)[1].split("\n\nTranscripción", 1)[0].count("\n") + 1
                    answer = {"puntos": [""] * n}
                elif '{"texto"' in prompt:
                    w.llm_prompts.append("correct")
                    text = prompt.split("Transcripción:\n", 1)[1]
                    answer = {"texto": w.llm_correction if w.llm_correction is not None else text, "cambios": []}
                elif '{"ok": true}' in prompt:
                    w.llm_prompts.append("review")
                    answer = w.llm_review or {"ok": True}
                else:
                    w.llm_prompts.append("summary")
                    points = w.llm_points if w.llm_points is not None else w.default_points()
                    answer = {"puntos": points, "libros": ["Juan"], "temas": ["paz", "nada"]}
                content = json.dumps(answer, ensure_ascii=False)
                return self._send(200, {"choices": [{"message": {"content": content}}]})
            if "/ai/run/" in u.path:
                assert self.headers["Authorization"] == "Bearer cf-token"
                w.cf_models.append(u.path.split("/ai/run/", 1)[1])
                if self.headers.get("Content-Type", "").startswith("multipart/"):  # FLUX.2: form fields
                    text = body.decode() if isinstance(body, bytes) else body
                    w.cf_prompts.append(text.split('name="prompt"', 1)[1].split("\r\n\r\n", 1)[1].split("\r\n--", 1)[0])
                else:
                    w.cf_prompts.append(json.loads(body)["prompt"])
                if w.cf_status != 200:
                    return self._send(w.cf_status, {"errors": [{"message": w.cf_error}]})
                import base64
                import io

                from PIL import Image

                buf = io.BytesIO()
                Image.new("RGB", (1024, 1024), (230, 180, 60)).save(buf, "JPEG")
                return self._send(
                    200,
                    {
                        "result": {"image": base64.b64encode(buf.getvalue()).decode()},
                        "usage": {"neurons": w.cf_neurons},
                        "success": True,
                    },
                )
            if u.path.endswith("/git/blobs"):
                import base64

                w.blobs.append(base64.b64decode(json.loads(body)["content"]))
                return self._send(201, {"sha": f"blob{len(w.blobs)}"})
            if u.path.endswith("/git/trees"):
                w.tree = json.loads(body)["tree"]
                return self._send(201, {"sha": "tree1"})
            if u.path.endswith("/git/commits"):
                return self._send(201, {"sha": "commit1"})
            if u.path.endswith("/git/refs"):
                return self._send(422 if getattr(w, "branch_exists", False) else 201, {})
            if u.path.endswith("/pulls"):
                pr = {"number": 7, "node_id": "PR_7", "html_url": "https://github.example/pr/7", **json.loads(body)}
                w.prs.append(pr)
                return self._send(201, pr)
            if u.path.endswith("/graphql"):
                if w.automerge_error:
                    return self._send(200, {"errors": [{"type": "UNPROCESSABLE", "message": w.automerge_error}]})
                return self._send(200, {"data": {"enablePullRequestAutoMerge": {"clientMutationId": None}}})
            return self._send(404, {})

        def do_PATCH(self):  # noqa: N802
            u = urlparse(self.path)
            w.calls.append(("PATCH", u.path))
            self._body()
            return self._send(200, {})

        def do_PUT(self):  # noqa: N802
            u = urlparse(self.path)
            w.calls.append(("PUT", u.path))
            body = json.loads(self._body())
            if "/contents/" in u.path:
                import base64

                w.files[u.path.split("/contents/")[1]] = base64.b64decode(body["content"]).decode()
                return self._send(201, {})
            if u.path.endswith("/merge"):
                if w.not_mergeable_times > 0:
                    w.not_mergeable_times -= 1
                    return self._send(405, {"message": "Pull Request is not mergeable"})
                return self._send(200, {"merged": True})
            return self._send(404, {})

        def log_message(self, *args):
            pass

    httpd = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    threading.Thread(target=httpd.serve_forever, daemon=True).start()
    w.url = f"http://127.0.0.1:{httpd.server_address[1]}"
    yield w
    httpd.shutdown()
