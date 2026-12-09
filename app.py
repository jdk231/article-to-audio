#!/usr/bin/env python3
"""
Article-to-Audio pipeline for Unraid + Speaches + Audiobookshelf.

Polls RSS feeds (Substack, Ghost/wheresyoured.at, standard blogs) and an optional
one-off URL queue file, extracts full word-for-word article text, converts it to
spoken audio via a local OpenAI-compatible TTS server (Speaches / Chatterbox),
tags the resulting MP3 for Audiobookshelf's Podcast library, and optionally
triggers an Audiobookshelf library scan.
"""

from __future__ import annotations

import argparse
import calendar
import datetime as dt
import hashlib
import logging
import os
import re
import shutil
import sqlite3
import subprocess
import sys
import tempfile
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any
from urllib.parse import urlparse

import feedparser
import httpx
import trafilatura
import yaml
from bs4 import BeautifulSoup
from mutagen.id3 import APIC, COMM, ID3, TALB, TDRC, TIT2, TPE1, TPE2, ID3NoHeaderError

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
CONFIG_PATH = Path(os.environ.get("CONFIG_PATH", "/config/feeds.yaml"))
URLS_QUEUE_PATH = Path(os.environ.get("URLS_QUEUE_PATH", "/config/urls.txt"))
OUTPUT_DIR = Path(os.environ.get("OUTPUT_DIR", "/podcasts"))
DATA_DIR = Path(os.environ.get("DATA_DIR", "/data"))
DB_PATH = DATA_DIR / "state.db"
POLL_INTERVAL_MINUTES = int(os.environ.get("POLL_INTERVAL_MINUTES", "60"))

# Optional Audiobookshelf scan webhook
ABS_URL = os.environ.get("ABS_URL", "").rstrip("/")
ABS_API_TOKEN = os.environ.get("ABS_API_TOKEN", "")
ABS_LIBRARY_ID = os.environ.get("ABS_LIBRARY_ID", "")

USER_AGENT = (
    "Mozilla/5.0 (compatible; ArticleToAudio/1.0; +https://audiobookshelf.org)"
)

# Common boilerplate phrases in Substack / Ghost newsletters that sound awful in TTS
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


def init_db() -> sqlite3.Connection:
    DATA_DIR.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(DB_PATH)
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
    return conn


def is_processed(conn: sqlite3.Connection, guid: str) -> bool:
    row = conn.execute(
        "SELECT 1 FROM processed_articles WHERE guid = ?", (guid,)
    ).fetchone()
    return row is not None


def mark_processed(
    conn: sqlite3.Connection,
    guid: str,
    feed_name: str,
    title: str,
    url: str,
    status: str,
    output_path: str | None = None,
) -> None:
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


def is_feed_initialized(conn: sqlite3.Connection, feed_url: str) -> bool:
    row = conn.execute(
        "SELECT 1 FROM initialized_feeds WHERE feed_url = ?", (feed_url,)
    ).fetchone()
    return row is not None


def mark_feed_initialized(conn: sqlite3.Connection, feed_url: str) -> None:
    conn.execute(
        "INSERT OR REPLACE INTO initialized_feeds (feed_url, initialized_at) VALUES (?, ?)",
        (feed_url, dt.datetime.now(dt.timezone.utc).isoformat()),
    )
    conn.commit()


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
    """Clean punctuation/URLs so TTS reads word-for-word prose naturally."""
    # Remove raw URLs so TTS doesn't read out "https colon slash slash..."
    text = URL_RE.sub("", text)
    # Remove inline numeric footnote markers like [1], [23]
    text = FOOTNOTE_BRACKET_RE.sub("", text)
    # Normalize unicode typography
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
    """Extract readable word-for-word paragraphs from RSS HTML."""
    soup = BeautifulSoup(html, "lxml")

    # Strip non-content / interactive newsletter widgets
    for tag in soup.select(
        "script, style, noscript, iframe, svg, button, form, nav, footer, "
        ".subscription-widget-wrap, .subscribe-widget, .button-wrapper, "
        ".captioned-button-wrap, .footnote-backref, .kg-signup-card, "
        ".kg-bookmark-card, .share-dialog"
    ):
        tag.decompose()

    # Remove standalone "Subscribe" / "Share" anchor buttons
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
        # Skip nested blocks inside blockquotes/list items to avoid repeating parent text
        if tag.find_parent(["blockquote", "li"]):
            continue
        text = normalize_spoken_text(tag.get_text(" ", strip=True))
        if not text or is_boilerplate(text):
            continue
        # Ensure headings end with terminal punctuation so TTS pauses naturally
        if tag.name in {"h1", "h2", "h3", "h4"} and text[-1] not in ".!?:":
            text += "."
        if not paragraphs or text != paragraphs[-1]:
            paragraphs.append(text)

    return paragraphs


def fetch_full_article_fallback(url: str) -> tuple[list[str], str | None, str | None]:
    """Fallback to fetching the live web page if RSS only includes a short excerpt."""
    log.info("RSS content looks short; fetching full webpage: %s", url)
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

    if not extracted:
        return extract_paragraphs_from_html(html), title, author

    paragraphs = []
    for block in re.split(r"\n{2,}", extracted):
        cleaned = normalize_spoken_text(block.replace("\n", " "))
        if cleaned and not is_boilerplate(cleaned):
            paragraphs.append(cleaned)
    return paragraphs, title, author


def chunk_paragraphs(paragraphs: list[str], max_chars: int = 700) -> list[str]:
    """
    Split paragraphs into TTS-safe chunks (<= max_chars) along paragraph,
    sentence, clause, and word boundaries without dropping a single word.
    """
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
        # Try splitting on semicolons, em-dashes, or commas first
        parts = re.split(r"(?<=[;,—])\s+", sentence)
        out: list[str] = []
        buf = ""
        for part in parts:
            if len(part) > max_chars:
                if buf:
                    out.append(buf.strip())
                    buf = ""
                # Hard word-boundary split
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
            # Flush before adding if combining would exceed max_chars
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

    # Prefer full content:encoded over summary
    html = ""
    if entry.get("content"):
        html = entry["content"][0].get("value", "")
    if not html:
        html = entry.get("summary", "")

    paragraphs = extract_paragraphs_from_html(html)
    total_chars = sum(len(p) for p in paragraphs)

    # If the RSS item only gave a teaser/excerpt, fetch the full article page
    if total_chars < 800 and url:
        try:
            fetched_paras, _, _ = fetch_full_article_fallback(url)
            if sum(len(p) for p in fetched_paras) > total_chars:
                paragraphs = fetched_paras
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
    """Concatenate WAV chunks into a single clean MP3 using ffmpeg."""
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
    """Download feed artwork once into the show directory as cover.jpg for Audiobookshelf."""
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


def render_article_to_audio(article: Article, settings: dict[str, Any]) -> Path:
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
                if idx % 20 == 0 or idx == len(chunks):
                    log.info("  Progress: %d / %d chunks", idx, len(chunks))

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
# Audiobookshelf Scan Webhook (Optional)
# ---------------------------------------------------------------------------


def trigger_audiobookshelf_scan() -> None:
    if not (ABS_URL and ABS_API_TOKEN and ABS_LIBRARY_ID):
        return
    try:
        with httpx.Client(timeout=15.0) as client:
            resp = client.post(
                f"{ABS_URL}/api/libraries/{ABS_LIBRARY_ID}/scan",
                headers={"Authorization": f"Bearer {ABS_API_TOKEN}"},
            )
            resp.raise_for_status()
            log.info("Triggered Audiobookshelf scan for library %s", ABS_LIBRARY_ID)
    except Exception as exc:
        log.warning("Audiobookshelf scan webhook failed: %s", exc)


# ---------------------------------------------------------------------------
# Feed & Manual URL Processing
# ---------------------------------------------------------------------------


def load_config() -> tuple[dict[str, Any], list[dict[str, Any]]]:
    if not CONFIG_PATH.exists():
        raise FileNotFoundError(f"Config file not found at {CONFIG_PATH}")
    raw = yaml.safe_load(CONFIG_PATH.read_text(encoding="utf-8")) or {}
    defaults = {
        "model": "speaches-ai/Kokoro-82M-v1.0-ONNX",
        "voice": "af_heart",
        "speed": 1.0,
        "max_initial_episodes": 2,
        "max_chunk_chars": 700,
        "audio_bitrate": "96k",
    }
    defaults.update(raw.get("defaults") or {})
    feeds = raw.get("feeds") or []
    return defaults, feeds


def process_feed(
    conn: sqlite3.Connection,
    feed_cfg: dict[str, Any],
    defaults: dict[str, Any],
) -> int:
    feed_url = feed_cfg["url"]
    feed_name = feed_cfg.get("name") or urlparse(feed_url).netloc
    settings = {**defaults, **{k: v for k, v in feed_cfg.items() if k in defaults}}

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
    first_run = not is_feed_initialized(conn, feed_url)
    max_initial = int(settings["max_initial_episodes"])

    # Entries are typically newest-first in RSS
    entries = list(parsed.entries)
    new_entries = [e for e in entries if not is_processed(conn, entry_guid(e))]

    if first_run:
        to_render = new_entries[:max_initial]
        to_skip = new_entries[max_initial:]
        for entry in to_skip:
            mark_processed(
                conn,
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
    # Render oldest-to-newest among new items so timestamps are clean
    for entry in reversed(to_render):
        guid = entry_guid(entry)
        try:
            article = build_article_from_entry(
                entry=entry,
                feed_name=feed_name,
                default_author=feed_cfg.get("author"),
                cover_url=cover_url,
            )
            out_path = render_article_to_audio(article, settings)
            mark_processed(
                conn,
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

    if first_run:
        mark_feed_initialized(conn, feed_url)

    return generated


def process_single_url(
    conn: sqlite3.Connection,
    url: str,
    defaults: dict[str, Any],
    show_name: str = "Saved Articles",
    force: bool = False,
) -> int:
    guid = hashlib.sha256(url.strip().encode("utf-8")).hexdigest()
    if not force and is_processed(conn, guid):
        log.info("URL already processed, skipping: %s", url)
        return 0

    paragraphs, title, author = fetch_full_article_fallback(url)
    article = Article(
        guid=guid,
        feed_name=show_name,
        title=title or urlparse(url).path.strip("/") or "Saved Article",
        author=author or urlparse(url).netloc,
        published=dt.date.today(),
        url=url,
        summary="",
        paragraphs=paragraphs,
    )
    out_path = render_article_to_audio(article, defaults)
    mark_processed(
        conn,
        guid=guid,
        feed_name=show_name,
        title=article.title,
        url=url,
        status="done",
        output_path=str(out_path),
    )
    return 1


def process_url_queue(conn: sqlite3.Connection, defaults: dict[str, Any]) -> int:
    """Process any one-off URLs dropped into /config/urls.txt."""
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
            generated += process_single_url(conn, stripped, defaults)
            remaining.append(f"# [DONE {dt.date.today().isoformat()}] {stripped}")
        except Exception as exc:
            log.exception("Failed one-off URL %s: %s", stripped, exc)
            remaining.append(line)

    if generated > 0:
        URLS_QUEUE_PATH.write_text("\n".join(remaining) + "\n", encoding="utf-8")
    return generated


def run_cycle(conn: sqlite3.Connection) -> None:
    defaults, feeds = load_config()
    total_generated = 0

    for feed_cfg in feeds:
        total_generated += process_feed(conn, feed_cfg, defaults)

    total_generated += process_url_queue(conn, defaults)

    if total_generated > 0:
        log.info("Cycle complete: generated %d new episode(s).", total_generated)
        trigger_audiobookshelf_scan()
    else:
        log.info("Cycle complete: no new articles.")


def main() -> int:
    parser = argparse.ArgumentParser(description="RSS/Substack Article-to-Audio Worker")
    parser.add_argument("--once", action="store_true", help="Run a single poll cycle and exit")
    parser.add_argument("--url", help="Convert a single article URL immediately and exit")
    parser.add_argument("--show", default="Saved Articles", help="Show folder name for --url")
    parser.add_argument("--force", action="store_true", help="Re-render even if already processed (--url)")
    args = parser.parse_args()

    conn = init_db()

    if args.url:
        defaults, _ = load_config()
        generated = process_single_url(conn, args.url, defaults, show_name=args.show, force=args.force)
        if generated:
            trigger_audiobookshelf_scan()
        return 0

    if args.once:
        run_cycle(conn)
        return 0

    log.info(
        "Starting Article-to-Audio daemon (Speaches=%s, poll every %d min)",
        SPEACHES_URL,
        POLL_INTERVAL_MINUTES,
    )
    while True:
        try:
            run_cycle(conn)
        except Exception as exc:
            log.exception("Unhandled error in poll cycle: %s", exc)
        time.sleep(POLL_INTERVAL_MINUTES * 60)


if __name__ == "__main__":
    sys.exit(main())
