#!/usr/bin/env python3
"""Beeg Scraper & Bot Pipeline Adapter.

Queries Beeg's public SPA backend (``store.externulls.com`` and ``video.beeg.com``)
for creator/tag/homepage listings and single videos:
- Creator / tag / multi-tag pages (e.g. ``https://beeg.com/AnnyWalker``)
- Homepage feed (``https://beeg.com/``)
- Single videos (``https://beeg.com/-0607475819055914``, ``https://beeg.com/607475819055914``)

Can be used both:
1. Imported by ``scraper.py`` and ``bot.py``.
2. Run directly as a standalone CLI tool:
       .venv/bin/python beeg_scraper.py "https://beeg.com/AnnyWalker" --json beeg.json
"""

from __future__ import annotations

import argparse
import asyncio
import json
import logging
import re
from typing import Any, Dict, List, Optional, Tuple
from urllib.parse import urljoin, urlparse

import httpx

from ai_caption import sanitize_filename as _ai_sanitize_filename

DEFAULT_DOMAIN = "beeg.com"
STORE_API_BASE = "https://store.externulls.com"
VIDEO_CDN_BASE = "https://video.beeg.com"
THUMBS_CDN_BASE = "https://thumbs.externulls.com"
PAGE_LIMIT = 24
MAX_DEFAULT_PAGES = 20

BEEG_HOST_RE = re.compile(r"^(?:[a-z0-9-]+\.)?beeg\.(?:com|porn)$", re.I)
_VIDEO_ID_SEG_RE = re.compile(r"^-?0*(\d{5,})$")

logger = logging.getLogger(__name__)


def is_beeg_domain(domain: str) -> bool:
    """Return True if ``domain`` belongs to Beeg."""
    host = (domain or "").split(":", 1)[0].strip().lower()
    return bool(BEEG_HOST_RE.match(host))


def _beeg_headers(
    domain: str = DEFAULT_DOMAIN,
    referer: Optional[str] = None,
    is_media: bool = False,
) -> Dict[str, str]:
    host = (domain or DEFAULT_DOMAIN).strip()
    origin = f"https://{host}"
    return {
        "User-Agent": (
            "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
            "AppleWebKit/537.36 (KHTML, like Gecko) "
            "Chrome/129.0.0.0 Safari/537.36"
        ),
        "Accept": "*/*" if is_media else "application/json, text/plain, */*",
        "Accept-Language": "en-US,en;q=0.9",
        "Origin": origin,
        "Referer": referer or f"{origin}/",
        "Connection": "keep-alive",
    }


def _extract_beeg_file_id(url_or_id: str) -> Optional[str]:
    """Extract normalized numeric Beeg file ID (without ``-0`` prefix) from a URL or ID."""
    raw = str(url_or_id or "").strip()
    if not raw:
        return None
    m = _VIDEO_ID_SEG_RE.match(raw)
    if m:
        return m.group(1)
    parsed = urlparse(raw if "://" in raw else f"https://{DEFAULT_DOMAIN}/{raw.lstrip('/')}")
    parts = [p for p in parsed.path.rstrip("/").split("/") if p]
    for seg in reversed(parts):
        m = _VIDEO_ID_SEG_RE.match(seg)
        if m:
            return m.group(1)
    return None


def parse_beeg_url(url: str) -> Tuple[str, str, str, Optional[str]]:
    """Parse a Beeg URL into ``(domain, service, user_id, post_id)``."""
    raw = (url or "").strip()
    if not raw.startswith(("http://", "https://")):
        raw = "https://" + raw

    parsed = urlparse(raw)
    domain = parsed.netloc or DEFAULT_DOMAIN
    parts = [p for p in parsed.path.rstrip("/").split("/") if p]

    if parts and parts[0].lower() in ("tag", "tags"):
        parts = parts[1:]

    if parts:
        last_match = _VIDEO_ID_SEG_RE.match(parts[-1])
        if last_match:
            post_id = last_match.group(1)
            prefix_parts = [p for p in parts[:-1] if p.lower() != "video"]
            creator = "/".join(prefix_parts) if prefix_parts else "video"
            return domain, "beeg", creator, post_id

    if not parts:
        return domain, "beeg", "index", None

    return domain, "beeg", "/".join(parts[:2]), None


def _beeg_item_to_video_dict(
    raw: Dict[str, Any],
    domain: str = DEFAULT_DOMAIN,
    service: str = "beeg",
    fallback_creator: str = "",
) -> Optional[Dict[str, Any]]:
    """Convert a Beeg ``facts`` JSON item into the bot's standard video dictionary."""
    if not isinstance(raw, dict):
        return None
    file_obj = raw.get("file") or {}
    file_id = str(file_obj.get("id") or "").strip()
    if not file_id:
        return None

    data_rows = file_obj.get("data") or []
    stuff = file_obj.get("stuff") or {}
    title = ""
    description = ""
    for row in data_rows:
        if not isinstance(row, dict):
            continue
        col = row.get("cd_column")
        val = str(row.get("cd_value") or "").strip()
        if col == "sf_name" and val and not title:
            title = val
        elif col == "sf_story" and val and not description:
            description = val

    title = title or str(stuff.get("sf_name") or "").strip() or f"Beeg Video {file_id}"
    description = description or str(stuff.get("sf_story") or "").strip()

    try:
        duration = max(0, int(file_obj.get("fl_duration") or 0))
    except (TypeError, ValueError):
        duration = 0

    thumb_idx = 0
    for fact in raw.get("fc_facts") or ():
        if isinstance(fact, dict) and fact.get("fc_thumbs"):
            try:
                thumb_idx = int(fact["fc_thumbs"][0])
                break
            except (TypeError, ValueError, IndexError):
                pass
    thumbnail = f"{THUMBS_CDN_BASE}/videos/{file_id}/{thumb_idx}.jpg"

    actors: List[str] = []
    tag_names: List[str] = []
    for tag in raw.get("tags") or ():
        if not isinstance(tag, dict):
            continue
        tg_name = str(tag.get("tg_name") or "").strip()
        if not tg_name:
            continue
        if tg_name not in tag_names:
            tag_names.append(tg_name)
        if (tag.get("is_person") or tag.get("is_owner")) and tg_name not in actors:
            actors.append(tg_name)

    creator = (
        (actors[0] if actors else "")
        or fallback_creator
        or (tag_names[0] if tag_names else "")
        or "beeg"
    )
    content = description or ", ".join(tag_names[:10])
    webpage_url = f"https://{domain}/-0{file_id}"
    filename = _ai_sanitize_filename(title, ext=".mp4")

    return {
        "id": file_id,
        "service": service,
        "name": filename,
        "title": title,
        "content": content[:300],
        "url": webpage_url,
        "webpage_url": webpage_url,
        "beeg_url": webpage_url,
        "thumbnail": thumbnail,
        "poster": thumbnail,
        "actors": actors,
        "platform": "beeg",
        "duration": duration,
        "user": creator,
        "file": {"path": webpage_url, "name": filename},
    }


def _select_best_hls_variant(
    master_text: str,
    base_url: str = VIDEO_CDN_BASE,
    duration_s: int = 0,
    max_bytes: int = 1900 * 1024 * 1024,
) -> str:
    """Pick the highest compatible H.264 HLS playlist from a Beeg master ``.m3u8``."""
    variants: List[Tuple[bool, int, int, int, str]] = []
    lines = [ln.strip() for ln in (master_text or "").splitlines() if ln.strip()]

    for idx, line in enumerate(lines):
        if not line.upper().startswith("#EXT-X-STREAM-INF:"):
            continue
        uri = ""
        for next_line in lines[idx + 1:]:
            if not next_line.startswith("#"):
                uri = next_line
                break
        if not uri:
            continue

        height = 0
        res_m = re.search(r"RESOLUTION=\d+x(\d+)", line, re.I)
        if res_m:
            height = int(res_m.group(1))
        avg_bw = 0
        avg_m = re.search(r"AVERAGE-BANDWIDTH=(\d+)", line, re.I)
        if avg_m:
            avg_bw = int(avg_m.group(1))
        bw = 0
        bw_m = re.search(r"(?<![A-Z-])BANDWIDTH=(\d+)", line, re.I)
        if bw_m:
            bw = int(bw_m.group(1))
        codecs_m = re.search(r'CODECS="([^"]+)"', line, re.I)
        codecs = (codecs_m.group(1) if codecs_m else "").lower()

        is_h264 = (
            ("avc1" in codecs)
            or (
                "hvc1" not in codecs
                and "hev1" not in codecs
                and "av01" not in codecs
                and "/av1_" not in uri.lower()
                and "/h265_" not in uri.lower()
            )
        )
        eff_bw = avg_bw or bw
        est_bytes = int((eff_bw * duration_s) / 8) if (duration_s > 0 and eff_bw > 0) else 0
        fits_limit = est_bytes == 0 or est_bytes <= max_bytes
        abs_uri = urljoin(f"{base_url.rstrip('/')}/", uri)
        variants.append((is_h264, fits_limit, height, eff_bw, abs_uri))

    if not variants:
        return ""

    h264_only = [v for v in variants if v[0]]
    pool = h264_only or variants
    fitting = [v for v in pool if v[1]]
    if fitting:
        best = max(fitting, key=lambda v: (v[2], v[3]))
    else:
        # Everything exceeds max_bytes: pick smallest height/bitrate so Telegram upload has best chance.
        best = min(pool, key=lambda v: (v[2], v[3]))
    return best[4]


async def resolve_beeg_direct_url(
    raw_url: str,
    client: Optional[httpx.AsyncClient] = None,
    max_bytes: int = 1900 * 1024 * 1024,
) -> Tuple[str, str, Dict[str, Any]]:
    """Resolve a Beeg video page URL/ID into an HLS ``.m3u8`` URL and metadata."""
    file_id = _extract_beeg_file_id(raw_url)
    if not file_id:
        raise ValueError(f"Could not determine Beeg video ID from {raw_url}")

    parsed = urlparse(raw_url if "://" in raw_url else f"https://{DEFAULT_DOMAIN}")
    domain = parsed.netloc or DEFAULT_DOMAIN
    headers = _beeg_headers(domain=domain)
    close_client = client is None
    if close_client:
        client = httpx.AsyncClient(headers=headers, follow_redirects=True, timeout=30.0)

    meta: Dict[str, Any] = {}
    try:
        facts_resp, play_resp = await asyncio.gather(
            client.get(f"{STORE_API_BASE}/facts/file/{file_id}", headers=headers),
            client.get(f"{STORE_API_BASE}/video/play_url/{file_id}", headers=headers),
        )
        if facts_resp.status_code == 200:
            vdict = _beeg_item_to_video_dict(facts_resp.json(), domain=domain)
            if vdict:
                meta = vdict

        play_resp.raise_for_status()
        play_path = (play_resp.text or "").strip().strip('"').lstrip("/")
        if not play_path:
            raise ValueError(f"Empty play_url returned for Beeg video {file_id}")

        master_url = urljoin(f"{VIDEO_CDN_BASE}/", play_path)
        selected_url = master_url
        try:
            master_resp = await client.get(master_url, headers=_beeg_headers(domain, is_media=True))
            if master_resp.status_code == 200 and "#EXT-X-STREAM-INF" in master_resp.text:
                picked = _select_best_hls_variant(
                    master_resp.text,
                    base_url=VIDEO_CDN_BASE,
                    duration_s=int(meta.get("duration") or 0),
                    max_bytes=max_bytes,
                )
                if picked:
                    selected_url = picked
        except Exception as exc:
            logger.debug(f"Beeg master playlist inspection skipped for {file_id}: {exc}")

        resolved_name = meta.get("name") or f"Beeg_Video_{file_id}.mp4"
        return selected_url, resolved_name, meta
    finally:
        if close_client:
            await client.aclose()


async def fetch_beeg_all_posts(
    url: str,
    page_range: Optional[Tuple[int, int]] = None,
    service: str = "beeg",
    client: Optional[httpx.AsyncClient] = None,
) -> List[Dict[str, Any]]:
    """Fetch Beeg single video or creator/tag listing items via ``store.externulls.com``."""
    domain, _, user_id, post_id = parse_beeg_url(url)
    headers = _beeg_headers(domain=domain)
    close_client = client is None
    if close_client:
        client = httpx.AsyncClient(headers=headers, follow_redirects=True, timeout=30.0)

    try:
        if post_id:
            resp = await client.get(f"{STORE_API_BASE}/facts/file/{post_id}", headers=headers)
            if resp.status_code in (400, 404):
                return []
            resp.raise_for_status()
            item = _beeg_item_to_video_dict(resp.json(), domain=domain, service=service)
            return [item] if item else []

        slug_parts = [s.strip().lower() for s in (user_id or "index").split("/") if s.strip()]
        slug_param = ",".join(slug_parts) if slug_parts else "index"
        fallback_creator = "" if slug_param == "index" else slug_parts[0]
        start_p, end_p = page_range if page_range else (1, MAX_DEFAULT_PAGES)

        items: List[Dict[str, Any]] = []
        seen_ids: set[str] = set()
        for page_num in range(start_p, end_p + 1):
            offset = (page_num - 1) * PAGE_LIMIT
            resp = await client.get(
                f"{STORE_API_BASE}/tag/videos/{slug_param}",
                params={"offset": offset, "limit": PAGE_LIMIT},
                headers=headers,
            )
            if resp.status_code in (400, 404):
                if page_num == start_p:
                    logger.warning(f"Beeg listing HTTP {resp.status_code} for {slug_param}")
                break
            resp.raise_for_status()
            raw_list = resp.json()
            if not isinstance(raw_list, list) or not raw_list:
                break

            added = 0
            for raw in raw_list:
                item = _beeg_item_to_video_dict(
                    raw, domain=domain, service=service, fallback_creator=fallback_creator
                )
                if item and item["id"] not in seen_ids:
                    seen_ids.add(item["id"])
                    items.append(item)
                    added += 1

            if added == 0 or (not page_range and len(raw_list) < PAGE_LIMIT):
                break

        return items
    finally:
        if close_client:
            await client.aclose()


__all__ = [
    "DEFAULT_DOMAIN",
    "is_beeg_domain",
    "parse_beeg_url",
    "resolve_beeg_direct_url",
    "fetch_beeg_all_posts",
]


def _cli() -> None:
    parser = argparse.ArgumentParser(description="Scrape Beeg listings or single videos.")
    parser.add_argument("url", help="Beeg URL (e.g. https://beeg.com/AnnyWalker)")
    parser.add_argument("--pages", help="Optional page range (e.g. 1-2)")
    parser.add_argument("--json", dest="json_out", help="Write extracted items to JSON file")
    args = parser.parse_args()

    pr = None
    if args.pages:
        parts = args.pages.split("-", 1)
        pr = (int(parts[0]), int(parts[-1]))
    results = asyncio.run(fetch_beeg_all_posts(args.url, page_range=pr))
    print(f"Fetched {len(results)} Beeg item(s).")
    if args.json_out:
        with open(args.json_out, "w", encoding="utf-8") as fh:
            json.dump(results, fh, indent=2, ensure_ascii=False)
        print(f"Saved to {args.json_out}")


if __name__ == "__main__":
    _cli()
