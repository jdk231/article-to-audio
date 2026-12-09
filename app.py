#!/usr/bin/env python3
"""
Article-to-Audio pipeline + Web UI for Unraid + Speaches + Audiobookshelf.

Runs:
  - A dark-mode Web UI (default port 8090) for pasting article URLs, managing
    Substack/Ghost RSS feeds, picking voices, testing Speaches TTS, and watching
    live conversion progress.
  - A serialized background worker + RSS scheduler so TTS jobs never overload GPU.
  - CLI modes (--once, --url) remain supported.
"""

from __future__ import annotations

import argparse
import calendar
import datetime as dt
import hashlib
import logging
import os
import queue
import re
import shutil
import sqlite3
import subprocess
import sys
import tempfile
import threading
import time
import uuid
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Callable
from urllib.parse import urlparse

import feedparser
import httpx
import trafilatura
import uvicorn
import yaml
from bs4 import BeautifulSoup
from fastapi import FastAPI, HTTPException
from fastapi.responses import HTMLResponse, Response
from mutagen.id3 import APIC, COMM, ID3, TALB, TDRC, TIT2, TPE1, TPE2, ID3NoHeaderError
from pydantic import BaseModel, Field

# ---------------------------------------------------------------------------
# Configuration & Logging
# ---------------------------------------------------------------------------

logging.basicConfig(
    level=os.environ.get("LOG_LEVEL", "INFO").upper(),
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
log = logging.getLogger("article-to-audio")

SPEACHES_URL = os.environ.get("SPEACHES_URL", "http://speaches:8000").rstrip("/")
SPEACHES_API_KEY = os.environ.get("SPEACHES_API_KEY", "not-needed")
TTS_MODEL_ENV = os.environ.get("TTS_MODEL", "").strip()
CONFIG_PATH = Path(os.environ.get("CONFIG_PATH", "/config/feeds.yaml"))
URLS_QUEUE_PATH = Path(os.environ.get("URLS_QUEUE_PATH", "/config/urls.txt"))
OUTPUT_DIR = Path(os.environ.get("OUTPUT_DIR", "/podcasts"))
DATA_DIR = Path(os.environ.get("DATA_DIR", "/data"))
DB_PATH = DATA_DIR / "state.db"
POLL_INTERVAL_MINUTES = int(os.environ.get("POLL_INTERVAL_MINUTES", "60"))
WEB_PORT = int(os.environ.get("WEB_PORT", "8090"))

# Optional Audiobookshelf scan webhook
ABS_URL = os.environ.get("ABS_URL", "").rstrip("/")
ABS_API_TOKEN = os.environ.get("ABS_API_TOKEN", "")
ABS_LIBRARY_ID = os.environ.get("ABS_LIBRARY_ID", "")

USER_AGENT = (
    "Mozilla/5.0 (compatible; ArticleToAudio/1.0; +https://audiobookshelf.org)"
)

KOKORO_VOICES = [
    {"id": "af_heart", "label": "Heart (US Female — Default)"},
    {"id": "af_bella", "label": "Bella (US Female)"},
    {"id": "af_alloy", "label": "Alloy (US Female)"},
    {"id": "af_nova", "label": "Nova (US Female)"},
    {"id": "af_sarah", "label": "Sarah (US Female)"},
    {"id": "am_michael", "label": "Michael (US Male)"},
    {"id": "am_adam", "label": "Adam (US Male)"},
    {"id": "am_echo", "label": "Echo (US Male)"},
    {"id": "am_eric", "label": "Eric (US Male)"},
    {"id": "bf_emma", "label": "Emma (UK Female)"},
    {"id": "bf_isabella", "label": "Isabella (UK Female)"},
    {"id": "bm_george", "label": "George (UK Male)"},
    {"id": "bm_lewis", "label": "Lewis (UK Male)"},
]

BOILERPLATE_PATTERNS = [
    re.compile(r"^\s*(subscribe now|subscribe|share|leave a comment|share this post)\s*$", re.I),
    re.compile(r"^\s*thanks for reading .+?!\s*subscribe for free.*$", re.I),
    re.compile(r"^\s*this post is public so feel free to share it\.?\s*$", re.I),
    re.compile(r"^\s*upgrade to paid\s*$", re.I),
    re.compile(r"^\s*get the app\s*$", re.I),
    re.compile(r"^\s*discussion about this post\s*$", re.I),
]

URL_RE = re.compile(r"https?://\S+")
MULTI_SPACE_RE = re.compile(r"[ \t]+")
FOOTNOTE_BRACKET_RE = re.compile(r"\[\d+\]")

config_lock = threading.Lock()
db_lock = threading.Lock()


@dataclass
class Article:
    guid: str
    feed_name: str
    title: str
    author: str
    published: dt.date
    url: str
    summary: str
    paragraphs: list[str]
    cover_url: str | None = None


# ---------------------------------------------------------------------------
# State Database (SQLite)
# ---------------------------------------------------------------------------


def init_db() -> None:
    DATA_DIR.mkdir(parents=True, exist_ok=True)
    with db_lock, sqlite3.connect(DB_PATH) as conn:
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS processed_articles (
                guid TEXT PRIMARY KEY,
                feed_name TEXT NOT NULL,
                title TEXT,
                url TEXT,
                status TEXT NOT NULL,
                output_path TEXT,
                created_at TEXT NOT NULL
            )
            """
        )
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS initialized_feeds (
                feed_url TEXT PRIMARY KEY,
                initialized_at TEXT NOT NULL
            )
            """
        )
        conn.commit()


def is_processed(guid: str) -> bool:
    with db_lock, sqlite3.connect(DB_PATH) as conn:
        row = conn.execute(
            "SELECT 1 FROM processed_articles WHERE guid = ?", (guid,)
        ).fetchone()
        return row is not None


def mark_processed(
    guid: str,
    feed_name: str,
    title: str,
    url: str,
    status: str,
    output_path: str | None = None,
) -> None:
    with db_lock, sqlite3.connect(DB_PATH) as conn:
        conn.execute(
            """
            INSERT OR REPLACE INTO processed_articles
                (guid, feed_name, title, url, status, output_path, created_at)
            VALUES (?, ?, ?, ?, ?, ?, ?)
            """,
            (
                guid,
                feed_name,
                title,
                url,
                status,
                output_path,
                dt.datetime.now(dt.timezone.utc).isoformat(),
            ),
        )
        conn.commit()


def delete_processed_record(guid: str) -> None:
    with db_lock, sqlite3.connect(DB_PATH) as conn:
        conn.execute("DELETE FROM processed_articles WHERE guid = ?", (guid,))
        conn.commit()


def list_recent_articles(limit: int = 50) -> list[dict[str, Any]]:
    with db_lock, sqlite3.connect(DB_PATH) as conn:
        conn.row_factory = sqlite3.Row
        rows = conn.execute(
            """
            SELECT guid, feed_name, title, url, status, output_path, created_at
            FROM processed_articles
            ORDER BY created_at DESC
            LIMIT ?
            """,
            (limit,),
        ).fetchall()
    result = []
    for r in rows:
        item = dict(r)
        p = Path(item["output_path"]) if item.get("output_path") else None
        item["size_mb"] = round(p.stat().st_size / (1024 * 1024), 1) if p and p.exists() else None
        result.append(item)
    return result


def is_feed_initialized(feed_url: str) -> bool:
    with db_lock, sqlite3.connect(DB_PATH) as conn:
        row = conn.execute(
            "SELECT 1 FROM initialized_feeds WHERE feed_url = ?", (feed_url,)
        ).fetchone()
        return row is not None


def mark_feed_initialized(feed_url: str) -> None:
    with db_lock, sqlite3.connect(DB_PATH) as conn:
        conn.execute(
            "INSERT OR REPLACE INTO initialized_feeds (feed_url, initialized_at) VALUES (?, ?)",
            (feed_url, dt.datetime.now(dt.timezone.utc).isoformat()),
        )
        conn.commit()


# ---------------------------------------------------------------------------
# Config Loading / Saving
# ---------------------------------------------------------------------------


DEFAULT_SETTINGS = {
    "model": "speaches-ai/Kokoro-82M-v1.0-ONNX",
    "voice": "af_heart",
    "speed": 1.0,
    "max_initial_episodes": 2,
    "max_chunk_chars": 700,
    "audio_bitrate": "96k",
}


def load_config() -> tuple[dict[str, Any], list[dict[str, Any]]]:
    with config_lock:
        if not CONFIG_PATH.exists():
            defaults = dict(DEFAULT_SETTINGS)
            if TTS_MODEL_ENV:
                defaults["model"] = TTS_MODEL_ENV
            return defaults, []
        raw = yaml.safe_load(CONFIG_PATH.read_text(encoding="utf-8")) or {}
        defaults = dict(DEFAULT_SETTINGS)
        defaults.update(raw.get("defaults") or {})
        if TTS_MODEL_ENV:
            defaults["model"] = TTS_MODEL_ENV
        feeds = raw.get("feeds") or []
        return defaults, feeds


def save_config(defaults: dict[str, Any], feeds: list[dict[str, Any]]) -> None:
    with config_lock:
        CONFIG_PATH.parent.mkdir(parents=True, exist_ok=True)
        payload = {"defaults": defaults, "feeds": feeds}
        CONFIG_PATH.write_text(
            yaml.safe_dump(payload, sort_keys=False, allow_unicode=True),
            encoding="utf-8",
        )


def normalize_feed_url(url: str) -> str:
    """Auto-expand bare Substack or wheresyoured.at URLs into their RSS feed URLs."""
    u = url.strip()
    if not u.startswith(("http://", "https://")):
        u = "https://" + u
    parsed = urlparse(u)
    host = parsed.netloc.lower()
    path = parsed.path.rstrip("/")

    if not path:
        if host.endswith("substack.com"):
            return f"{parsed.scheme}://{parsed.netloc}/feed"
        if "wheresyoured.at" in host:
            return f"{parsed.scheme}://{parsed.netloc}/rss/"
    return u


# ---------------------------------------------------------------------------
# HTML / Text Extraction & Word-for-Word Cleaning
# ---------------------------------------------------------------------------


def sanitize_filename(name: str, max_len: int = 120) -> str:
    cleaned = re.sub(r'[<>:"/\\|?*\x00-\x1f]', "", name)
    cleaned = re.sub(r"\s+", " ", cleaned).strip(" .")
    if len(cleaned) > max_len:
        cleaned = cleaned[:max_len].rstrip(" .")
    return cleaned or "Untitled"


def normalize_spoken_text(text: str) -> str:
    text = URL_RE.sub("", text)
    text = FOOTNOTE_BRACKET_RE.sub("", text)
    replacements = {
        "\u00a0": " ",
        "\u2018": "'",
        "\u2019": "'",
        "\u201c": '"',
        "\u201d": '"',
        "\u2014": " — ",
        "\u2013": " - ",
        "\u2026": "...",
    }
    for src, dst in replacements.items():
        text = text.replace(src, dst)
    text = MULTI_SPACE_RE.sub(" ", text).strip()
    return text


def is_boilerplate(line: str) -> bool:
    if not line:
        return True
    for pat in BOILERPLATE_PATTERNS:
        if pat.match(line):
            return True
    return False


def extract_paragraphs_from_html(html: str) -> list[str]:
    soup = BeautifulSoup(html, "lxml")

    for tag in soup.select(
        "script, style, noscript, iframe, svg, button, form, nav, footer, "
        ".subscription-widget-wrap, .subscribe-widget, .button-wrapper, "
        ".captioned-button-wrap, .footnote-backref, .kg-signup-card, "
        ".kg-bookmark-card, .share-dialog"
    ):
        tag.decompose()

    for a in soup.find_all("a"):
        txt = a.get_text(" ", strip=True).lower()
        if txt in {"subscribe", "subscribe now", "share", "leave a comment", "upgrade to paid"}:
            a.decompose()

    paragraphs: list[str] = []
    block_tags = soup.find_all(["h1", "h2", "h3", "h4", "p", "li", "blockquote"])

    if not block_tags:
        raw_text = soup.get_text("\n", strip=True)
        for line in raw_text.splitlines():
            cleaned = normalize_spoken_text(line)
            if cleaned and not is_boilerplate(cleaned):
                paragraphs.append(cleaned)
        return paragraphs

    for tag in block_tags:
        if tag.find_parent(["blockquote", "li"]):
            continue
        text = normalize_spoken_text(tag.get_text(" ", strip=True))
        if not text or is_boilerplate(text):
            continue
        if tag.name in {"h1", "h2", "h3", "h4"} and text[-1] not in ".!?:":
            text += "."
        if not paragraphs or text != paragraphs[-1]:
            paragraphs.append(text)

    return paragraphs


def fetch_full_article_fallback(url: str) -> tuple[list[str], str | None, str | None, str | None]:
    """Fetch full webpage text, title, author, and cover/og:image."""
    log.info("Fetching full webpage: %s", url)
    with httpx.Client(
        timeout=30.0,
        follow_redirects=True,
        headers={"User-Agent": USER_AGENT},
    ) as client:
        resp = client.get(url)
        resp.raise_for_status()
        html = resp.text

    extracted = trafilatura.extract(
        html,
        include_comments=False,
        include_tables=False,
        no_fallback=False,
        favor_recall=True,
    )
    meta = trafilatura.extract_metadata(html)
    title = meta.title if meta else None
    author = meta.author if meta else None
    cover_url = meta.image if meta else None

    if not extracted:
        return extract_paragraphs_from_html(html), title, author, cover_url

    paragraphs = []
    for block in re.split(r"\n{2,}", extracted):
        cleaned = normalize_spoken_text(block.replace("\n", " "))
        if cleaned and not is_boilerplate(cleaned):
            paragraphs.append(cleaned)
    return paragraphs, title, author, cover_url


def chunk_paragraphs(paragraphs: list[str], max_chars: int = 700) -> list[str]:
    chunks: list[str] = []
    current = ""

    def flush() -> None:
        nonlocal current
        if current.strip():
            chunks.append(current.strip())
            current = ""

    def split_long_sentence(sentence: str) -> list[str]:
        if len(sentence) <= max_chars:
            return [sentence]
        parts = re.split(r"(?<=[;,—])\s+", sentence)
        out: list[str] = []
        buf = ""
        for part in parts:
            if len(part) > max_chars:
                if buf:
                    out.append(buf.strip())
                    buf = ""
                words = part.split()
                wbuf = ""
                for w in words:
                    if len(wbuf) + len(w) + 1 > max_chars and wbuf:
                        out.append(wbuf.strip())
                        wbuf = w
                    else:
                        wbuf = f"{wbuf} {w}".strip()
                if wbuf:
                    out.append(wbuf.strip())
            elif len(buf) + len(part) + 1 > max_chars and buf:
                out.append(buf.strip())
                buf = part
            else:
                buf = f"{buf} {part}".strip()
        if buf:
            out.append(buf.strip())
        return out

    for para in paragraphs:
        if len(para) <= max_chars:
            if current and len(current) + len(para) + 2 > max_chars:
                flush()
            current = f"{current}\n\n{para}".strip() if current else para
        else:
            flush()
            sentences = re.split(r"(?<=[.!?])\s+", para)
            for sent in sentences:
                for sub in split_long_sentence(sent):
                    if current and len(current) + len(sub) + 1 > max_chars:
                        flush()
                    current = f"{current} {sub}".strip() if current else sub
            flush()

    flush()
    return chunks


# ---------------------------------------------------------------------------
# RSS Parsing
# ---------------------------------------------------------------------------


def parse_entry_date(entry: Any) -> dt.date:
    parsed = entry.get("published_parsed") or entry.get("updated_parsed")
    if parsed:
        ts = calendar.timegm(parsed)
        return dt.datetime.fromtimestamp(ts, tz=dt.timezone.utc).date()
    return dt.date.today()


def entry_guid(entry: Any) -> str:
    raw = entry.get("id") or entry.get("guid") or entry.get("link") or entry.get("title", "")
    return hashlib.sha256(str(raw).encode("utf-8")).hexdigest()


def extract_feed_cover_url(parsed_feed: Any) -> str | None:
    feed_info = parsed_feed.get("feed", {})
    if isinstance(feed_info.get("image"), dict) and feed_info["image"].get("href"):
        return feed_info["image"]["href"]
    if feed_info.get("icon"):
        return feed_info["icon"]
    if feed_info.get("logo"):
        return feed_info["logo"]
    return None


def build_article_from_entry(
    entry: Any,
    feed_name: str,
    default_author: str | None,
    cover_url: str | None,
) -> Article:
    title = normalize_spoken_text(entry.get("title", "Untitled"))
    url = entry.get("link", "")
    author = (
        default_author
        or entry.get("author")
        or (entry.get("authors", [{}])[0].get("name") if entry.get("authors") else None)
        or feed_name
    )
    published = parse_entry_date(entry)

    html = ""
    if entry.get("content"):
        html = entry["content"][0].get("value", "")
    if not html:
        html = entry.get("summary", "")

    paragraphs = extract_paragraphs_from_html(html)
    total_chars = sum(len(p) for p in paragraphs)

    if total_chars < 800 and url:
        try:
            fetched_paras, _, _, fallback_cover = fetch_full_article_fallback(url)
            if sum(len(p) for p in fetched_paras) > total_chars:
                paragraphs = fetched_paras
            if not cover_url and fallback_cover:
                cover_url = fallback_cover
        except Exception as exc:
            log.warning("Fallback webpage fetch failed for %s: %s", url, exc)

    summary_raw = BeautifulSoup(entry.get("summary", ""), "lxml").get_text(" ", strip=True)
    summary = normalize_spoken_text(summary_raw)[:600]

    return Article(
        guid=entry_guid(entry),
        feed_name=feed_name,
        title=title,
        author=author,
        published=published,
        url=url,
        summary=summary,
        paragraphs=paragraphs,
        cover_url=cover_url,
    )


# ---------------------------------------------------------------------------
# Speaches TTS + FFmpeg Assembly + ID3 Tagging
# ---------------------------------------------------------------------------


def synthesize_chunk(
    client: httpx.Client,
    text: str,
    model: str,
    voice: str,
    speed: float,
    dest_wav: Path,
    retries: int = 3,
) -> None:
    payload = {
        "model": model,
        "input": text,
        "voice": voice,
        "response_format": "wav",
        "speed": speed,
    }
    headers = {
        "Authorization": f"Bearer {SPEACHES_API_KEY}",
        "Content-Type": "application/json",
    }

    last_err: Exception | None = None
    for attempt in range(1, retries + 1):
        try:
            resp = client.post(
                f"{SPEACHES_URL}/v1/audio/speech",
                json=payload,
                headers=headers,
            )
            resp.raise_for_status()
            if len(resp.content) < 100:
                raise RuntimeError(f"TTS returned empty/tiny audio ({len(resp.content)} bytes)")
            dest_wav.write_bytes(resp.content)
            return
        except Exception as exc:
            last_err = exc
            wait_s = attempt * 3
            log.warning(
                "TTS chunk attempt %d/%d failed (%s). Retrying in %ds...",
                attempt,
                retries,
                exc,
                wait_s,
            )
            time.sleep(wait_s)

    raise RuntimeError(f"TTS chunk failed after {retries} attempts: {last_err}")


def stitch_wavs_to_mp3(wav_files: list[Path], output_mp3: Path, bitrate: str = "96k") -> None:
    with tempfile.NamedTemporaryFile("w", suffix=".txt", delete=False, encoding="utf-8") as f:
        concat_list = Path(f.name)
        for wav in wav_files:
            escaped = str(wav).replace("'", "'\\''")
            f.write(f"file '{escaped}'\n")

    try:
        cmd = [
            "ffmpeg",
            "-y",
            "-hide_banner",
            "-loglevel",
            "error",
            "-f",
            "concat",
            "-safe",
            "0",
            "-i",
            str(concat_list),
            "-ac",
            "1",
            "-c:a",
            "libmp3lame",
            "-b:a",
            bitrate,
            str(output_mp3),
        ]
        subprocess.run(cmd, check=True)
    finally:
        concat_list.unlink(missing_ok=True)


def ensure_cover_art(show_dir: Path, cover_url: str | None) -> Path | None:
    for existing in ("cover.jpg", "cover.png", "cover.webp"):
        p = show_dir / existing
        if p.exists() and p.stat().st_size > 0:
            return p

    if not cover_url:
        return None

    try:
        with httpx.Client(
            timeout=20.0,
            follow_redirects=True,
            headers={"User-Agent": USER_AGENT},
        ) as client:
            resp = client.get(cover_url)
            resp.raise_for_status()
            ctype = resp.headers.get("content-type", "").lower()
            ext = ".png" if "png" in ctype else ".jpg"
            cover_path = show_dir / f"cover{ext}"
            cover_path.write_bytes(resp.content)
            log.info("Saved podcast cover art: %s", cover_path)
            return cover_path
    except Exception as exc:
        log.warning("Could not download cover art from %s: %s", cover_url, exc)
        return None


def write_id3_tags(mp3_path: Path, article: Article, cover_path: Path | None) -> None:
    try:
        tags = ID3(mp3_path)
    except ID3NoHeaderError:
        tags = ID3()

    tags.add(TIT2(encoding=3, text=article.title))
    tags.add(TALB(encoding=3, text=article.feed_name))
    tags.add(TPE1(encoding=3, text=article.author))
    tags.add(TPE2(encoding=3, text=article.author))
    tags.add(TDRC(encoding=3, text=article.published.isoformat()))

    desc_parts = []
    if article.summary:
        desc_parts.append(article.summary)
    if article.url:
        desc_parts.append(f"Source: {article.url}")
    if desc_parts:
        tags.add(COMM(encoding=3, lang="eng", desc="", text="\n\n".join(desc_parts)))

    if cover_path and cover_path.exists():
        mime = "image/png" if cover_path.suffix.lower() == ".png" else "image/jpeg"
        tags.add(
            APIC(
                encoding=3,
                mime=mime,
                type=3,
                desc="Cover",
                data=cover_path.read_bytes(),
            )
        )

    tags.save(mp3_path, v2_version=3)


def render_article_to_audio(
    article: Article,
    settings: dict[str, Any],
    progress_cb: Callable[[int, int, str], None] | None = None,
) -> Path:
    if not article.paragraphs:
        raise ValueError(f"No readable text found for article: {article.title}")

    intro = f"{article.title}, by {article.author}. Published {article.published.strftime('%B %d, %Y')}."
    all_paragraphs = [intro] + article.paragraphs
    chunks = chunk_paragraphs(all_paragraphs, max_chars=int(settings["max_chunk_chars"]))

    total_words = sum(len(p.split()) for p in article.paragraphs)
    est_minutes = max(1, round(total_words / 160))
    log.info(
        "Rendering [%s] '%s' (~%d words, ~%d min, %d TTS chunks, voice=%s)",
        article.feed_name,
        article.title,
        total_words,
        est_minutes,
        len(chunks),
        settings["voice"],
    )

    if progress_cb:
        progress_cb(0, len(chunks), f"Synthesizing (~{total_words:,} words, ~{est_minutes} min)")

    show_dir = OUTPUT_DIR / sanitize_filename(article.feed_name, max_len=80)
    show_dir.mkdir(parents=True, exist_ok=True)
    cover_path = ensure_cover_art(show_dir, article.cover_url)

    filename = f"{article.published.isoformat()} - {sanitize_filename(article.title)}.mp3"
    final_mp3 = show_dir / filename

    started = time.monotonic()
    with tempfile.TemporaryDirectory(prefix="a2a_") as tmp:
        tmp_dir = Path(tmp)
        wav_files: list[Path] = []
        with httpx.Client(timeout=180.0) as client:
            for idx, chunk_text in enumerate(chunks, start=1):
                wav_path = tmp_dir / f"chunk_{idx:05d}.wav"
                synthesize_chunk(
                    client=client,
                    text=chunk_text,
                    model=settings["model"],
                    voice=settings["voice"],
                    speed=float(settings["speed"]),
                    dest_wav=wav_path,
                )
                wav_files.append(wav_path)
                if progress_cb:
                    progress_cb(idx, len(chunks), f"Synthesizing chunk {idx} / {len(chunks)}")
                if idx % 20 == 0 or idx == len(chunks):
                    log.info("  Progress: %d / %d chunks", idx, len(chunks))

        if progress_cb:
            progress_cb(len(chunks), len(chunks), "Encoding final MP3 & writing ID3 tags...")
        tmp_mp3 = tmp_dir / "output.mp3"
        stitch_wavs_to_mp3(wav_files, tmp_mp3, bitrate=str(settings["audio_bitrate"]))
        write_id3_tags(tmp_mp3, article, cover_path)
        shutil.move(str(tmp_mp3), str(final_mp3))

    elapsed = time.monotonic() - started
    size_mb = final_mp3.stat().st_size / (1024 * 1024)
    log.info(
        "Completed '%s' -> %s (%.1f MB in %.1fs)",
        article.title,
        final_mp3,
        size_mb,
        elapsed,
    )
    return final_mp3


# ---------------------------------------------------------------------------
# Audiobookshelf Scan Webhook & Service Health
# ---------------------------------------------------------------------------


def trigger_audiobookshelf_scan() -> bool:
    if not (ABS_URL and ABS_API_TOKEN and ABS_LIBRARY_ID):
        return False
    try:
        with httpx.Client(timeout=15.0) as client:
            resp = client.post(
                f"{ABS_URL}/api/libraries/{ABS_LIBRARY_ID}/scan",
                headers={"Authorization": f"Bearer {ABS_API_TOKEN}"},
            )
            resp.raise_for_status()
            log.info("Triggered Audiobookshelf scan for library %s", ABS_LIBRARY_ID)
            return True
    except Exception as exc:
        log.warning("Audiobookshelf scan webhook failed: %s", exc)
        return False


_health_cache: dict[str, Any] = {"ts": 0.0, "model": "", "data": None}


def check_speaches_health(expected_model: str, force: bool = False) -> dict[str, Any]:
    now = time.monotonic()
    if (
        not force
        and _health_cache["data"] is not None
        and _health_cache["model"] == expected_model
        and (now - _health_cache["ts"]) < 20.0
    ):
        return _health_cache["data"]

    try:
        with httpx.Client(timeout=5.0) as client:
            resp = client.get(
                f"{SPEACHES_URL}/v1/models",
                headers={"Authorization": f"Bearer {SPEACHES_API_KEY}"},
            )
            resp.raise_for_status()
            data = resp.json()
            models = [m.get("id", "") for m in data.get("data", []) if isinstance(m, dict)]
            has_model = any(
                expected_model == m or expected_model in m for m in models
            )
            result = {
                "ok": True,
                "url": SPEACHES_URL,
                "model_loaded": has_model,
                "expected_model": expected_model,
                "models_count": len(models),
                "models": models[:20],
            }
    except Exception as exc:
        result = {
            "ok": False,
            "url": SPEACHES_URL,
            "model_loaded": False,
            "expected_model": expected_model,
            "error": str(exc),
        }

    _health_cache.update({"ts": now, "model": expected_model, "data": result})
    return result


# ---------------------------------------------------------------------------
# Feed & Manual URL Processing
# ---------------------------------------------------------------------------


def process_feed(
    feed_cfg: dict[str, Any],
    defaults: dict[str, Any],
    status_cb: Callable[[dict[str, Any]], None] | None = None,
) -> int:
    feed_url = feed_cfg["url"]
    feed_name = feed_cfg.get("name") or urlparse(feed_url).netloc
    settings = {**defaults, **{k: v for k, v in feed_cfg.items() if k in defaults and v is not None}}

    log.info("Checking feed: %s (%s)", feed_name, feed_url)
    try:
        with httpx.Client(
            timeout=30.0,
            follow_redirects=True,
            headers={"User-Agent": USER_AGENT},
        ) as client:
            resp = client.get(feed_url)
            resp.raise_for_status()
            parsed = feedparser.parse(resp.content)
    except Exception as exc:
        log.error("Failed to fetch feed %s: %s", feed_url, exc)
        return 0

    if not parsed.entries:
        log.warning("No entries found in feed: %s", feed_url)
        return 0

    cover_url = feed_cfg.get("cover_url") or extract_feed_cover_url(parsed)
    first_run = not is_feed_initialized(feed_url)
    max_initial = int(settings["max_initial_episodes"])

    entries = list(parsed.entries)
    new_entries = [e for e in entries if not is_processed(entry_guid(e))]

    if first_run:
        to_render = new_entries[:max_initial]
        to_skip = new_entries[max_initial:]
        for entry in to_skip:
            mark_processed(
                guid=entry_guid(entry),
                feed_name=feed_name,
                title=entry.get("title", ""),
                url=entry.get("link", ""),
                status="skipped_initial_backfill",
            )
        if to_skip:
            log.info(
                "First run for '%s': rendering newest %d episode(s), skipping %d older post(s).",
                feed_name,
                len(to_render),
                len(to_skip),
            )
    else:
        to_render = new_entries

    generated = 0
    for entry in reversed(to_render):
        guid = entry_guid(entry)
        try:
            article = build_article_from_entry(
                entry=entry,
                feed_name=feed_name,
                default_author=feed_cfg.get("author"),
                cover_url=cover_url,
            )

            def _prog(cur: int, tot: int, msg: str) -> None:
                if status_cb:
                    status_cb(
                        {
                            "title": article.title,
                            "show": article.feed_name,
                            "url": article.url,
                            "chunk_current": cur,
                            "chunk_total": tot,
                            "message": msg,
                        }
                    )

            out_path = render_article_to_audio(article, settings, progress_cb=_prog)
            mark_processed(
                guid=guid,
                feed_name=feed_name,
                title=article.title,
                url=article.url,
                status="done",
                output_path=str(out_path),
            )
            generated += 1
        except Exception as exc:
            log.exception("Failed converting '%s': %s", entry.get("title", guid), exc)
            mark_processed(
                guid=guid,
                feed_name=feed_name,
                title=entry.get("title", "Untitled"),
                url=entry.get("link", ""),
                status="failed",
            )

    if first_run:
        mark_feed_initialized(feed_url)

    return generated


def process_single_url(
    url: str,
    defaults: dict[str, Any],
    show_name: str = "Saved Articles",
    voice: str | None = None,
    speed: float | None = None,
    force: bool = False,
    status_cb: Callable[[dict[str, Any]], None] | None = None,
) -> int:
    clean_url = url.strip()
    guid = hashlib.sha256(clean_url.encode("utf-8")).hexdigest()
    if not force and is_processed(guid):
        log.info("URL already processed, skipping: %s", clean_url)
        return 0

    settings = dict(defaults)
    if voice:
        settings["voice"] = voice
    if speed is not None:
        settings["speed"] = float(speed)

    if status_cb:
        status_cb(
            {
                "title": clean_url,
                "show": show_name,
                "url": clean_url,
                "chunk_current": 0,
                "chunk_total": 0,
                "message": "Fetching article text...",
            }
        )

    paragraphs, title, author, cover_url = fetch_full_article_fallback(clean_url)
    article = Article(
        guid=guid,
        feed_name=show_name or "Saved Articles",
        title=title or urlparse(clean_url).path.strip("/") or "Saved Article",
        author=author or urlparse(clean_url).netloc,
        published=dt.date.today(),
        url=clean_url,
        summary="",
        paragraphs=paragraphs,
        cover_url=cover_url,
    )

    def _prog(cur: int, tot: int, msg: str) -> None:
        if status_cb:
            status_cb(
                {
                    "title": article.title,
                    "show": article.feed_name,
                    "url": article.url,
                    "chunk_current": cur,
                    "chunk_total": tot,
                    "message": msg,
                }
            )

    try:
        out_path = render_article_to_audio(article, settings, progress_cb=_prog)
        mark_processed(
            guid=guid,
            feed_name=article.feed_name,
            title=article.title,
            url=clean_url,
            status="done",
            output_path=str(out_path),
        )
        return 1
    except Exception:
        mark_processed(
            guid=guid,
            feed_name=article.feed_name,
            title=article.title,
            url=clean_url,
            status="failed",
        )
        raise


def process_url_queue(
    defaults: dict[str, Any],
    status_cb: Callable[[dict[str, Any]], None] | None = None,
) -> int:
    if not URLS_QUEUE_PATH.exists():
        return 0

    lines = URLS_QUEUE_PATH.read_text(encoding="utf-8").splitlines()
    remaining: list[str] = []
    generated = 0

    for line in lines:
        stripped = line.strip()
        if not stripped or stripped.startswith("#"):
            remaining.append(line)
            continue
        try:
            generated += process_single_url(stripped, defaults, status_cb=status_cb)
            remaining.append(f"# [DONE {dt.date.today().isoformat()}] {stripped}")
        except Exception as exc:
            log.exception("Failed one-off URL %s: %s", stripped, exc)
            remaining.append(line)

    if generated > 0:
        URLS_QUEUE_PATH.write_text("\n".join(remaining) + "\n", encoding="utf-8")
    return generated


def run_cycle(
    only_feed_url: str | None = None,
    status_cb: Callable[[dict[str, Any]], None] | None = None,
) -> int:
    defaults, feeds = load_config()
    total_generated = 0

    for feed_cfg in feeds:
        if only_feed_url and feed_cfg.get("url") != only_feed_url:
            continue
        if status_cb:
            status_cb(
                {
                    "title": f"Checking {feed_cfg.get('name', feed_cfg.get('url'))}",
                    "show": feed_cfg.get("name", ""),
                    "url": feed_cfg.get("url", ""),
                    "chunk_current": 0,
                    "chunk_total": 0,
                    "message": "Fetching RSS feed...",
                }
            )
        total_generated += process_feed(feed_cfg, defaults, status_cb=status_cb)

    if not only_feed_url:
        total_generated += process_url_queue(defaults, status_cb=status_cb)

    if total_generated > 0:
        log.info("Cycle complete: generated %d new episode(s).", total_generated)
        trigger_audiobookshelf_scan()
    else:
        log.info("Cycle complete: no new articles.")
    return total_generated


# ---------------------------------------------------------------------------
# Background Job Manager & Scheduler (for Web UI mode)
# ---------------------------------------------------------------------------


@dataclass
class Job:
    id: str
    kind: str  # "url" | "poll_all" | "poll_feed"
    label: str
    payload: dict[str, Any] = field(default_factory=dict)
    created_at: str = field(default_factory=lambda: dt.datetime.now(dt.timezone.utc).isoformat())


class WorkerManager:
    def __init__(self) -> None:
        self._q: queue.Queue[Job] = queue.Queue()
        self._lock = threading.Lock()
        self.active: dict[str, Any] | None = None
        self.pending: list[dict[str, Any]] = []
        self.last_poll_at: str | None = None
        self.last_error: str | None = None
        self._started = False

    def start(self) -> None:
        if self._started:
            return
        self._started = True
        threading.Thread(target=self._worker_loop, daemon=True, name="tts-worker").start()
        threading.Thread(target=self._scheduler_loop, daemon=True, name="rss-scheduler").start()

    def enqueue(self, kind: str, label: str, payload: dict[str, Any] | None = None) -> dict[str, Any]:
        job = Job(id=uuid.uuid4().hex[:8], kind=kind, label=label, payload=payload or {})
        with self._lock:
            self.pending.append({"id": job.id, "kind": job.kind, "label": job.label, "created_at": job.created_at})
        self._q.put(job)
        return {"id": job.id, "kind": job.kind, "label": job.label}

    def snapshot(self) -> dict[str, Any]:
        with self._lock:
            return {
                "active": dict(self.active) if self.active else None,
                "pending": list(self.pending),
                "last_poll_at": self.last_poll_at,
                "last_error": self.last_error,
                "poll_interval_minutes": POLL_INTERVAL_MINUTES,
            }

    def _update_active(self, patch: dict[str, Any]) -> None:
        with self._lock:
            if self.active is not None:
                self.active.update(patch)

    def _worker_loop(self) -> None:
        while True:
            job = self._q.get()
            with self._lock:
                self.pending = [p for p in self.pending if p["id"] != job.id]
                self.last_error = None
                self.active = {
                    "id": job.id,
                    "kind": job.kind,
                    "title": job.label,
                    "show": job.payload.get("show_name", ""),
                    "url": job.payload.get("url", ""),
                    "chunk_current": 0,
                    "chunk_total": 0,
                    "message": "Starting...",
                    "started_at": dt.datetime.now(dt.timezone.utc).isoformat(),
                }
            try:
                if job.kind == "url":
                    defaults, _ = load_config()
                    generated = process_single_url(
                        url=job.payload["url"],
                        defaults=defaults,
                        show_name=job.payload.get("show_name") or "Saved Articles",
                        voice=job.payload.get("voice"),
                        speed=job.payload.get("speed"),
                        force=bool(job.payload.get("force", True)),
                        status_cb=self._update_active,
                    )
                    if generated:
                        trigger_audiobookshelf_scan()
                elif job.kind == "poll_all":
                    run_cycle(status_cb=self._update_active)
                    with self._lock:
                        self.last_poll_at = dt.datetime.now(dt.timezone.utc).isoformat()
                elif job.kind == "poll_feed":
                    run_cycle(only_feed_url=job.payload["feed_url"], status_cb=self._update_active)
            except Exception as exc:
                log.exception("Job %s (%s) failed: %s", job.id, job.label, exc)
                with self._lock:
                    self.last_error = f"{job.label}: {exc}"
            finally:
                with self._lock:
                    self.active = None
                self._q.task_done()

    def _scheduler_loop(self) -> None:
        # Short delay so Uvicorn is responsive immediately, then kick off initial poll
        time.sleep(3)
        while True:
            self.enqueue("poll_all", "Scheduled RSS poll")
            time.sleep(max(1, POLL_INTERVAL_MINUTES) * 60)


worker = WorkerManager()


# ---------------------------------------------------------------------------
# FastAPI Web UI & REST API
# ---------------------------------------------------------------------------

app = FastAPI(title="Article-to-Audio")


class ConvertUrlRequest(BaseModel):
    url: str
    show_name: str = "Saved Articles"
    voice: str | None = None
    speed: float | None = Field(default=None, ge=0.5, le=2.0)
    force: bool = True


class FeedItemRequest(BaseModel):
    name: str
    url: str
    author: str | None = None
    voice: str | None = None
    speed: float | None = Field(default=None, ge=0.5, le=2.0)
    max_initial_episodes: int | None = Field(default=None, ge=0, le=50)


class DefaultsUpdateRequest(BaseModel):
    model: str | None = None
    voice: str | None = None
    speed: float | None = Field(default=None, ge=0.5, le=2.0)
    max_initial_episodes: int | None = Field(default=None, ge=0, le=50)
    audio_bitrate: str | None = None


class VoicePreviewRequest(BaseModel):
    voice: str = "af_heart"
    speed: float = Field(default=1.0, ge=0.5, le=2.0)


@app.get("/", response_class=HTMLResponse)
def index_page() -> str:
    return WEB_UI_HTML


@app.get("/api/state")
def api_state() -> dict[str, Any]:
    defaults, feeds = load_config()
    speaches = check_speaches_health(defaults.get("model", DEFAULT_SETTINGS["model"]))
    return {
        "defaults": defaults,
        "feeds": feeds,
        "voices": KOKORO_VOICES,
        "worker": worker.snapshot(),
        "articles": list_recent_articles(limit=60),
        "health": {
            "speaches": speaches,
            "audiobookshelf_configured": bool(ABS_URL and ABS_API_TOKEN and ABS_LIBRARY_ID),
            "output_dir": str(OUTPUT_DIR),
        },
    }


@app.post("/api/convert")
def api_convert_url(req: ConvertUrlRequest) -> dict[str, Any]:
    url = req.url.strip()
    if not url.startswith(("http://", "https://")):
        raise HTTPException(status_code=400, detail="Please enter a valid http:// or https:// URL.")
    job = worker.enqueue(
        kind="url",
        label=url,
        payload={
            "url": url,
            "show_name": req.show_name.strip() or "Saved Articles",
            "voice": req.voice or None,
            "speed": req.speed,
            "force": req.force,
        },
    )
    return {"queued": True, "job": job}


@app.post("/api/feeds")
def api_add_feed(req: FeedItemRequest) -> dict[str, Any]:
    defaults, feeds = load_config()
    feed_url = normalize_feed_url(req.url)
    name = req.name.strip() or urlparse(feed_url).netloc

    entry: dict[str, Any] = {"name": name, "url": feed_url}
    if req.author and req.author.strip():
        entry["author"] = req.author.strip()
    if req.voice:
        entry["voice"] = req.voice
    if req.speed is not None:
        entry["speed"] = req.speed
    if req.max_initial_episodes is not None:
        entry["max_initial_episodes"] = req.max_initial_episodes

    # Replace existing feed if same URL, otherwise append
    updated = False
    for i, existing in enumerate(feeds):
        if existing.get("url") == feed_url:
            feeds[i] = entry
            updated = True
            break
    if not updated:
        feeds.append(entry)

    save_config(defaults, feeds)
    return {"saved": True, "feed": entry}


@app.delete("/api/feeds/{index}")
def api_delete_feed(index: int) -> dict[str, Any]:
    defaults, feeds = load_config()
    if index < 0 or index >= len(feeds):
        raise HTTPException(status_code=404, detail="Feed not found.")
    removed = feeds.pop(index)
    save_config(defaults, feeds)
    return {"deleted": True, "feed": removed}


@app.put("/api/defaults")
def api_update_defaults(req: DefaultsUpdateRequest) -> dict[str, Any]:
    defaults, feeds = load_config()
    for field_name, val in req.model_dump(exclude_none=True).items():
        defaults[field_name] = val
    save_config(defaults, feeds)
    _health_cache["ts"] = 0.0
    return {"saved": True, "defaults": defaults}


@app.post("/api/poll")
def api_poll_now(feed_url: str | None = None) -> dict[str, Any]:
    if feed_url:
        job = worker.enqueue("poll_feed", f"Check feed: {feed_url}", {"feed_url": feed_url})
    else:
        job = worker.enqueue("poll_all", "Manual RSS poll (all feeds)")
    return {"queued": True, "job": job}


@app.post("/api/articles/{guid}/reconvert")
def api_reconvert_article(guid: str) -> dict[str, Any]:
    items = [a for a in list_recent_articles(limit=500) if a["guid"] == guid]
    if not items:
        raise HTTPException(status_code=404, detail="Article not found.")
    art = items[0]
    if not art.get("url"):
        raise HTTPException(status_code=400, detail="Article has no URL to re-fetch.")

    # Pick matching feed voice if available
    _, feeds = load_config()
    voice = None
    speed = None
    for f in feeds:
        if f.get("name") == art["feed_name"]:
            voice = f.get("voice")
            speed = f.get("speed")
            break

    delete_processed_record(guid)
    job = worker.enqueue(
        kind="url",
        label=art.get("title") or art["url"],
        payload={
            "url": art["url"],
            "show_name": art["feed_name"],
            "voice": voice,
            "speed": speed,
            "force": True,
        },
    )
    return {"queued": True, "job": job}


@app.post("/api/preview-voice")
def api_preview_voice(req: VoicePreviewRequest) -> Response:
    defaults, _ = load_config()
    payload = {
        "model": defaults.get("model", DEFAULT_SETTINGS["model"]),
        "input": "Here is how your Substack and blog articles will sound in Audiobookshelf.",
        "voice": req.voice,
        "response_format": "mp3",
        "speed": req.speed,
    }
    try:
        with httpx.Client(timeout=30.0) as client:
            resp = client.post(
                f"{SPEACHES_URL}/v1/audio/speech",
                json=payload,
                headers={"Authorization": f"Bearer {SPEACHES_API_KEY}"},
            )
            resp.raise_for_status()
            return Response(content=resp.content, media_type="audio/mpeg")
    except Exception as exc:
        raise HTTPException(status_code=502, detail=f"Speaches preview failed: {exc}")


@app.post("/api/abs/scan")
def api_abs_scan() -> dict[str, Any]:
    ok = trigger_audiobookshelf_scan()
    if not ok:
        raise HTTPException(status_code=400, detail="Audiobookshelf API webhook not configured or scan failed.")
    return {"triggered": True}


# ---------------------------------------------------------------------------
# Embedded Dark-Mode Web UI (Zero external CDN dependencies, mobile-friendly)
# ---------------------------------------------------------------------------

WEB_UI_HTML = r"""<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="utf-8" />
<meta name="viewport" content="width=device-width, initial-scale=1" />
<title>Article to Audio</title>
<style>
  :root {
    --bg: #0f1117;
    --card: #181c26;
    --card-2: #1f2533;
    --border: #2a3142;
    --text: #e8ecf4;
    --muted: #93a0b8;
    --accent: #f59e0b;
    --accent-hover: #fbbf24;
    --green: #22c55e;
    --red: #ef4444;
    --blue: #3b82f6;
    --radius: 12px;
  }
  * { box-sizing: border-box; }
  body {
    margin: 0;
    font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, Inter, sans-serif;
    background: var(--bg);
    color: var(--text);
    line-height: 1.5;
  }
  .wrap {
    max-width: 980px;
    margin: 0 auto;
    padding: 20px 16px 60px;
  }
  header {
    display: flex;
    flex-wrap: wrap;
    align-items: center;
    justify-content: space-between;
    gap: 12px;
    margin-bottom: 20px;
  }
  h1 {
    font-size: 1.45rem;
    margin: 0;
    display: flex;
    align-items: center;
    gap: 10px;
  }
  .badges {
    display: flex;
    flex-wrap: wrap;
    gap: 8px;
    align-items: center;
  }
  .badge {
    font-size: 0.78rem;
    padding: 5px 10px;
    border-radius: 999px;
    background: var(--card);
    border: 1px solid var(--border);
    display: inline-flex;
    align-items: center;
    gap: 6px;
    color: var(--muted);
  }
  .dot {
    width: 8px;
    height: 8px;
    border-radius: 50%;
    background: var(--muted);
  }
  .dot.ok { background: var(--green); }
  .dot.err { background: var(--red); }
  .dot.warn { background: var(--accent); }
  .card {
    background: var(--card);
    border: 1px solid var(--border);
    border-radius: var(--radius);
    padding: 18px;
    margin-bottom: 18px;
  }
  .card-head {
    display: flex;
    flex-wrap: wrap;
    align-items: center;
    justify-content: space-between;
    gap: 10px;
    margin-bottom: 14px;
  }
  h2 {
    font-size: 1.05rem;
    margin: 0;
  }
  .grid {
    display: grid;
    grid-template-columns: repeat(auto-fit, minmax(190px, 1fr));
    gap: 10px;
  }
  .field {
    display: flex;
    flex-direction: column;
    gap: 5px;
  }
  .field.full { grid-column: 1 / -1; }
  label {
    font-size: 0.78rem;
    color: var(--muted);
    font-weight: 500;
  }
  input, select {
    width: 100%;
    background: var(--card-2);
    border: 1px solid var(--border);
    color: var(--text);
    padding: 10px 12px;
    border-radius: 8px;
    font-size: 0.92rem;
    outline: none;
  }
  input:focus, select:focus { border-color: var(--accent); }
  .row {
    display: flex;
    flex-wrap: wrap;
    gap: 8px;
    align-items: center;
    margin-top: 12px;
  }
  button {
    background: var(--accent);
    color: #111;
    border: none;
    padding: 10px 16px;
    border-radius: 8px;
    font-weight: 600;
    font-size: 0.9rem;
    cursor: pointer;
    transition: opacity 0.15s, background 0.15s;
  }
  button:hover { background: var(--accent-hover); }
  button:disabled { opacity: 0.5; cursor: not-allowed; }
  button.secondary {
    background: var(--card-2);
    color: var(--text);
    border: 1px solid var(--border);
  }
  button.secondary:hover { background: #283044; }
  button.danger {
    background: transparent;
    color: var(--red);
    border: 1px solid rgba(239, 68, 68, 0.35);
    padding: 6px 10px;
    font-size: 0.8rem;
  }
  button.danger:hover { background: rgba(239, 68, 68, 0.12); }
  button.sm {
    padding: 6px 11px;
    font-size: 0.8rem;
  }
  .progress-box {
    background: var(--card-2);
    border: 1px solid var(--border);
    border-radius: 10px;
    padding: 12px 14px;
  }
  .bar-bg {
    height: 8px;
    border-radius: 999px;
    background: #0f1117;
    overflow: hidden;
    margin-top: 8px;
  }
  .bar-fill {
    height: 100%;
    background: var(--accent);
    transition: width 0.3s ease;
  }
  .list {
    display: flex;
    flex-direction: column;
    gap: 10px;
  }
  .item {
    background: var(--card-2);
    border: 1px solid var(--border);
    border-radius: 10px;
    padding: 12px 14px;
    display: flex;
    flex-wrap: wrap;
    align-items: center;
    justify-content: space-between;
    gap: 10px;
  }
  .item-info { min-width: 220px; flex: 1; }
  .item-title { font-weight: 600; font-size: 0.95rem; word-break: break-word; }
  .item-meta { font-size: 0.8rem; color: var(--muted); margin-top: 2px; word-break: break-all; }
  .pill {
    font-size: 0.72rem;
    font-weight: 600;
    padding: 3px 8px;
    border-radius: 999px;
    text-transform: uppercase;
    letter-spacing: 0.03em;
  }
  .pill.done { background: rgba(34, 197, 94, 0.15); color: #4ade80; }
  .pill.failed { background: rgba(239, 68, 68, 0.15); color: #f87171; }
  .pill.skipped_initial_backfill { background: rgba(147, 160, 184, 0.15); color: var(--muted); }
  .toast {
    position: fixed;
    bottom: 20px;
    right: 20px;
    background: #1f2937;
    border: 1px solid var(--border);
    color: var(--text);
    padding: 12px 16px;
    border-radius: 10px;
    font-size: 0.88rem;
    box-shadow: 0 10px 30px rgba(0,0,0,0.45);
    display: none;
    z-index: 100;
  }
  .empty { color: var(--muted); font-size: 0.88rem; padding: 8px 0; }
  a { color: #93c5fd; text-decoration: none; }
  a:hover { text-decoration: underline; }
</style>
</head>
<body>
<div class="wrap">
  <header>
    <h1>🎙️ Article to Audio</h1>
    <div class="badges" id="statusBadges"></div>
  </header>

  <!-- Active Worker / Queue -->
  <div class="card" id="workerCard" style="display:none;">
    <div class="card-head">
      <h2>Now Converting</h2>
      <span class="item-meta" id="queueCount"></span>
    </div>
    <div class="progress-box" id="activeBox"></div>
  </div>

  <!-- Quick Convert URL -->
  <div class="card">
    <div class="card-head">
      <h2>Paste an Article Link</h2>
      <span class="item-meta">Converts full article word-for-word straight into Audiobookshelf</span>
    </div>
    <div class="grid">
      <div class="field full">
        <label for="urlInput">Article URL (Substack, Where's Your Ed At, or any blog post)</label>
        <input id="urlInput" type="url" placeholder="https://www.wheresyoured.at/..." />
      </div>
      <div class="field">
        <label for="showInput">Podcast Folder / Show Name</label>
        <input id="showInput" list="showSuggestions" value="Saved Articles" />
        <datalist id="showSuggestions"></datalist>
      </div>
      <div class="field">
        <label for="urlVoice">Voice</label>
        <select id="urlVoice"></select>
      </div>
      <div class="field">
        <label for="urlSpeed">Speed (0.8 – 1.5)</label>
        <input id="urlSpeed" type="number" step="0.05" min="0.5" max="2.0" value="1.0" />
      </div>
    </div>
    <div class="row">
      <button id="convertBtn" onclick="convertUrl()">Convert to Audio</button>
      <button class="secondary" id="previewBtn" onclick="previewVoice('urlVoice', 'urlSpeed')">🔊 Test Voice</button>
      <audio id="previewAudio" style="height:34px; display:none;" controls></audio>
    </div>
  </div>

  <!-- Subscriptions / RSS Feeds -->
  <div class="card">
    <div class="card-head">
      <h2>Subscriptions (RSS Feeds)</h2>
      <div style="display:flex; gap:8px;">
        <button class="secondary sm" onclick="pollAll()">Check All Feeds Now</button>
      </div>
    </div>
    <div class="list" id="feedsList"></div>

    <div style="margin-top:16px; padding-top:16px; border-top:1px solid var(--border);">
      <div class="grid">
        <div class="field">
          <label for="feedName">Publication Name</label>
          <input id="feedName" placeholder="e.g. Astral Codex Ten" />
        </div>
        <div class="field">
          <label for="feedUrl">Substack or RSS URL</label>
          <input id="feedUrl" placeholder="https://example.substack.com (auto-adds /feed)" />
        </div>
        <div class="field">
          <label for="feedAuthor">Author (optional)</label>
          <input id="feedAuthor" placeholder="Author name" />
        </div>
        <div class="field">
          <label for="feedVoice">Voice</label>
          <select id="feedVoice"></select>
        </div>
      </div>
      <div class="row">
        <button onclick="addFeed()">Add Subscription</button>
        <button class="secondary sm" onclick="previewVoice('feedVoice')">🔊 Test Voice</button>
      </div>
    </div>
  </div>

  <!-- Recent Episodes & History -->
  <div class="card">
    <div class="card-head">
      <h2>Recent Episodes & History</h2>
      <span class="item-meta" id="pollInfo"></span>
    </div>
    <div class="list" id="articlesList"></div>
  </div>

  <!-- TTS Settings -->
  <div class="card">
    <div class="card-head">
      <h2>TTS Settings</h2>
      <span class="item-meta" id="ttsEndpointLabel"></span>
    </div>
    <div class="grid">
      <div class="field">
        <label for="cfgModel">TTS Model Name (use <code>kokoro</code> for kokoro-gpu)</label>
        <input id="cfgModel" list="modelSuggestions" placeholder="kokoro" />
        <datalist id="modelSuggestions">
          <option value="kokoro"></option>
          <option value="speaches-ai/Kokoro-82M-v1.0-ONNX"></option>
        </datalist>
      </div>
      <div class="field">
        <label for="cfgBitrate">MP3 Bitrate</label>
        <select id="cfgBitrate">
          <option value="64k">64k (Smaller files)</option>
          <option value="96k">96k (Balanced — Default)</option>
          <option value="128k">128k (Higher quality)</option>
        </select>
      </div>
      <div class="field">
        <label for="cfgInitial">Initial Episodes per New Feed</label>
        <input id="cfgInitial" type="number" min="0" max="50" value="2" />
      </div>
    </div>
    <div class="row">
      <button class="secondary sm" onclick="saveSettings()">Save Settings</button>
    </div>
  </div>
</div>

<div class="toast" id="toast"></div>

<script>
let state = null;
let voicesPopulated = false;
let settingsPopulated = false;

function showToast(msg) {
  const el = document.getElementById("toast");
  el.textContent = msg;
  el.style.display = "block";
  clearTimeout(window._toastTimer);
  window._toastTimer = setTimeout(() => { el.style.display = "none"; }, 3500);
}

function esc(s) {
  return String(s ?? "").replace(/[&<>"']/g, c => ({
    "&":"&amp;","<":"&lt;",">":"&gt;","\"":"&quot;","'":"&#39;"
  }[c]));
}

function populateVoices(voices, defaultVoice) {
  if (voicesPopulated) return;
  voicesPopulated = true;
  for (const id of ["urlVoice", "feedVoice"]) {
    const sel = document.getElementById(id);
    sel.innerHTML = voices.map(v =>
      `<option value="${esc(v.id)}" ${v.id === defaultVoice ? "selected" : ""}>${esc(v.label)}</option>`
    ).join("");
  }
}

async function fetchState() {
  try {
    const res = await fetch("/api/state");
    state = await res.json();
    render();
  } catch (e) {
    console.error("Failed to fetch state:", e);
  }
}

function render() {
  if (!state) return;
  populateVoices(state.voices, state.defaults.voice || "af_heart");

  // Status badges
  const sp = state.health.speaches;
  let spDot = "err", spText = "TTS Unreachable";
  if (sp.ok && sp.model_loaded) { spDot = "ok"; spText = `TTS Ready (${sp.expected_model})`; }
  else if (sp.ok) { spDot = "warn"; spText = `TTS Connected (model "${sp.expected_model}" not listed)`; }

  document.getElementById("ttsEndpointLabel").textContent = sp.url || "";
  if (!settingsPopulated) {
    settingsPopulated = true;
    document.getElementById("cfgModel").value = state.defaults.model || "kokoro";
    document.getElementById("cfgBitrate").value = state.defaults.audio_bitrate || "96k";
    document.getElementById("cfgInitial").value = state.defaults.max_initial_episodes ?? 2;
  }

  const absBadge = state.health.audiobookshelf_configured
    ? `<span class="badge"><span class="dot ok"></span>ABS Auto-Scan On <button class="secondary sm" style="padding:2px 7px;margin-left:4px;" onclick="scanAbs()">Scan</button></span>`
    : `<span class="badge"><span class="dot ok"></span>ABS Folder Watcher Mode</span>`;

  document.getElementById("statusBadges").innerHTML = `
    <span class="badge" title="${esc(sp.error || sp.url)}"><span class="dot ${spDot}"></span>${esc(spText)}</span>
    ${absBadge}
  `;

  // Show suggestions datalist
  const shows = new Set(["Saved Articles"]);
  state.feeds.forEach(f => shows.add(f.name));
  document.getElementById("showSuggestions").innerHTML =
    [...shows].map(s => `<option value="${esc(s)}"></option>`).join("");

  // Active Worker Card
  const w = state.worker;
  const workerCard = document.getElementById("workerCard");
  if (w.active || (w.pending && w.pending.length > 0) || w.last_error) {
    workerCard.style.display = "block";
    document.getElementById("queueCount").textContent =
      w.pending.length ? `${w.pending.length} more queued` : "";
    if (w.active) {
      const a = w.active;
      const pct = a.chunk_total > 0 ? Math.round((a.chunk_current / a.chunk_total) * 100) : 10;
      document.getElementById("activeBox").innerHTML = `
        <div class="item-title">${esc(a.title)}</div>
        <div class="item-meta">${esc(a.show ? a.show + " • " : "")}${esc(a.message)} ${a.chunk_total ? `(${pct}%)` : ""}</div>
        <div class="bar-bg"><div class="bar-fill" style="width:${pct}%"></div></div>
      `;
    } else if (w.last_error) {
      document.getElementById("activeBox").innerHTML = `
        <div class="item-title" style="color:var(--red);">Last job failed</div>
        <div class="item-meta">${esc(w.last_error)}</div>
      `;
    }
  } else {
    workerCard.style.display = "none";
  }

  // Feeds List
  const feedsEl = document.getElementById("feedsList");
  if (!state.feeds.length) {
    feedsEl.innerHTML = `<div class="empty">No RSS feeds configured yet. Add one below!</div>`;
  } else {
    feedsEl.innerHTML = state.feeds.map((f, idx) => `
      <div class="item">
        <div class="item-info">
          <div class="item-title">${esc(f.name)}</div>
          <div class="item-meta">
            ${esc(f.url)} • Voice: <strong>${esc(f.voice || state.defaults.voice)}</strong>
            ${f.author ? ` • Author: ${esc(f.author)}` : ""}
          </div>
        </div>
        <div style="display:flex; gap:6px;">
          <button class="secondary sm" onclick="pollFeed(${idx})">Check Now</button>
          <button class="danger" onclick="deleteFeed(${idx})">Remove</button>
        </div>
      </div>
    `).join("");
  }

  // Poll info
  document.getElementById("pollInfo").textContent =
    w.last_poll_at
      ? `Auto-checks every ${w.poll_interval_minutes}m • Last check: ${new Date(w.last_poll_at).toLocaleTimeString()}`
      : `Auto-checks every ${w.poll_interval_minutes}m`;

  // Articles List
  const artEl = document.getElementById("articlesList");
  if (!state.articles.length) {
    artEl.innerHTML = `<div class="empty">No articles converted yet. Paste a link above or click "Check All Feeds Now".</div>`;
  } else {
    artEl.innerHTML = state.articles.map(a => `
      <div class="item">
        <div class="item-info">
          <div class="item-title">
            ${a.url ? `<a href="${esc(a.url)}" target="_blank" rel="noopener">${esc(a.title || a.url)}</a>` : esc(a.title)}
          </div>
          <div class="item-meta">
            ${esc(a.feed_name)}
            ${a.size_mb ? ` • ${a.size_mb} MB` : ""}
            • ${new Date(a.created_at).toLocaleString()}
          </div>
        </div>
        <div style="display:flex; gap:8px; align-items:center;">
          <span class="pill ${esc(a.status)}">${esc(a.status.replace(/_/g, " "))}</span>
          ${a.url ? `<button class="secondary sm" onclick="reconvert('${esc(a.guid)}')">${a.status === "done" ? "Re-run" : "Convert"}</button>` : ""}
        </div>
      </div>
    `).join("");
  }
}

async function convertUrl() {
  const url = document.getElementById("urlInput").value.trim();
  if (!url) return showToast("Paste an article URL first.");
  const show_name = document.getElementById("showInput").value.trim() || "Saved Articles";
  const voice = document.getElementById("urlVoice").value;
  const speed = parseFloat(document.getElementById("urlSpeed").value) || 1.0;

  const btn = document.getElementById("convertBtn");
  btn.disabled = true;
  try {
    const res = await fetch("/api/convert", {
      method: "POST",
      headers: {"Content-Type": "application/json"},
      body: JSON.stringify({url, show_name, voice, speed, force: true})
    });
    const data = await res.json();
    if (!res.ok) throw new Error(data.detail || "Failed to queue URL");
    document.getElementById("urlInput").value = "";
    showToast("Queued for conversion!");
    fetchState();
  } catch (e) {
    showToast("Error: " + e.message);
  } finally {
    btn.disabled = false;
  }
}

async function addFeed() {
  const name = document.getElementById("feedName").value.trim();
  const url = document.getElementById("feedUrl").value.trim();
  const author = document.getElementById("feedAuthor").value.trim();
  const voice = document.getElementById("feedVoice").value;
  if (!url) return showToast("Enter a Substack or RSS URL.");

  const res = await fetch("/api/feeds", {
    method: "POST",
    headers: {"Content-Type": "application/json"},
    body: JSON.stringify({name: name || url, url, author: author || null, voice})
  });
  const data = await res.json();
  if (!res.ok) return showToast("Error: " + (data.detail || "Could not add feed"));
  document.getElementById("feedName").value = "";
  document.getElementById("feedUrl").value = "";
  document.getElementById("feedAuthor").value = "";
  showToast(`Added "${data.feed.name}"`);
  fetchState();
}

async function deleteFeed(idx) {
  if (!confirm("Remove this RSS subscription?")) return;
  await fetch(`/api/feeds/${idx}`, {method: "DELETE"});
  showToast("Feed removed");
  fetchState();
}

async function pollAll() {
  await fetch("/api/poll", {method: "POST"});
  showToast("Queued check of all feeds");
  fetchState();
}

async function pollFeed(idx) {
  const f = state && state.feeds && state.feeds[idx];
  if (!f) return;
  await fetch("/api/poll?feed_url=" + encodeURIComponent(f.url), {method: "POST"});
  showToast(`Queued check for "${f.name}"`);
  fetchState();
}

async function reconvert(guid) {
  const res = await fetch(`/api/articles/${encodeURIComponent(guid)}/reconvert`, {method: "POST"});
  if (!res.ok) return showToast("Could not re-queue article");
  showToast("Article queued for conversion!");
  fetchState();
}

async function previewVoice(selectId, speedId) {
  const voice = document.getElementById(selectId).value;
  const speed = speedId ? (parseFloat(document.getElementById(speedId).value) || 1.0) : 1.0;
  showToast(`Generating sample with ${voice}...`);
  try {
    const res = await fetch("/api/preview-voice", {
      method: "POST",
      headers: {"Content-Type": "application/json"},
      body: JSON.stringify({voice, speed})
    });
    if (!res.ok) {
      const err = await res.json().catch(() => ({}));
      throw new Error(err.detail || "Preview failed");
    }
    const blob = await res.blob();
    const audio = document.getElementById("previewAudio");
    audio.src = URL.createObjectURL(blob);
    audio.style.display = "inline-block";
    audio.play();
  } catch (e) {
    showToast("Error: " + e.message);
  }
}

async function scanAbs() {
  const res = await fetch("/api/abs/scan", {method: "POST"});
  showToast(res.ok ? "Triggered Audiobookshelf scan!" : "ABS scan failed");
}

async function saveSettings() {
  const model = document.getElementById("cfgModel").value.trim();
  const audio_bitrate = document.getElementById("cfgBitrate").value;
  const max_initial_episodes = parseInt(document.getElementById("cfgInitial").value, 10);
  const res = await fetch("/api/defaults", {
    method: "PUT",
    headers: {"Content-Type": "application/json"},
    body: JSON.stringify({model, audio_bitrate, max_initial_episodes})
  });
  if (!res.ok) return showToast("Failed to save settings");
  showToast("Settings saved!");
  fetchState();
}

fetchState();
setInterval(fetchState, 3000);
</script>
</body>
</html>
"""


# ---------------------------------------------------------------------------
# Entrypoint
# ---------------------------------------------------------------------------


def main() -> int:
    parser = argparse.ArgumentParser(description="RSS/Substack Article-to-Audio Worker & Web UI")
    parser.add_argument("--once", action="store_true", help="Run a single poll cycle and exit")
    parser.add_argument("--url", help="Convert a single article URL immediately and exit")
    parser.add_argument("--show", default="Saved Articles", help="Show folder name for --url")
    parser.add_argument("--force", action="store_true", help="Re-render even if already processed (--url)")
    parser.add_argument("--no-web", action="store_true", help="Run headless polling daemon without Web UI")
    args = parser.parse_args()

    init_db()

    if args.url:
        defaults, _ = load_config()
        generated = process_single_url(args.url, defaults, show_name=args.show, force=args.force)
        if generated:
            trigger_audiobookshelf_scan()
        return 0

    if args.once:
        run_cycle()
        return 0

    if args.no_web:
        log.info(
            "Starting headless Article-to-Audio daemon (Speaches=%s, poll every %d min)",
            SPEACHES_URL,
            POLL_INTERVAL_MINUTES,
        )
        while True:
            try:
                run_cycle()
            except Exception as exc:
                log.exception("Unhandled error in poll cycle: %s", exc)
            time.sleep(POLL_INTERVAL_MINUTES * 60)

    log.info(
        "Starting Article-to-Audio Web UI on port %d (Speaches=%s, poll every %d min)",
        WEB_PORT,
        SPEACHES_URL,
        POLL_INTERVAL_MINUTES,
    )
    worker.start()
    uvicorn.run(app, host="0.0.0.0", port=WEB_PORT, log_level="warning")
    return 0


if __name__ == "__main__":
    sys.exit(main())
