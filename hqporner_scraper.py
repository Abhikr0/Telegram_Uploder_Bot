#!/usr/bin/env python3
"""HQPorner Scraper & Bot Pipeline Adapter.

Scrapes listings (search, categories, actresses, studios, top, homepage) and
resolves direct progressive MP4 streams (1080p/720p/360p) via mydaddy.cc embeds
so Telegram RAM streaming works cleanly without disk buffering.

Usage:
    .venv/bin/python hqporner_scraper.py "https://hqporner.com/?q=digital+playground" --pages 1 --json hq.json
"""

from __future__ import annotations

import argparse
import asyncio
import json
import logging
import re
from typing import Any, Dict, List, Optional, Tuple
from urllib.parse import parse_qs, quote_plus, urljoin, urlparse

import httpx
from bs4 import BeautifulSoup

from ai_caption import sanitize_filename as _ai_sanitize_filename

DEFAULT_DOMAIN = "hqporner.com"
MAX_DEFAULT_PAGES = 10
MAX_TELEGRAM_FILE_BYTES = 2000 * 1024 * 1024

HQPORNER_HOST_RE = re.compile(r"^(?:[a-z0-9-]+\.)?hqporner\.(?:com|xxx)$", re.I)
_VIDEO_PATH_RE = re.compile(r"^/hdporn/(\d+)-[^/]+?\.html$", re.I)
_VIDEO_ID_RE = re.compile(r"/hdporn/(\d+)(?:-|/)", re.I)

logger = logging.getLogger(__name__)


def is_hqporner_domain(domain: str) -> bool:
    """Return True if ``domain`` belongs to HQPorner."""
    host = (domain or "").split(":", 1)[0].strip().lower()
    return bool(HQPORNER_HOST_RE.match(host))


def _hqporner_headers(
    domain: str = DEFAULT_DOMAIN,
    referer: Optional[str] = None,
    is_media: bool = False,
) -> Dict[str, str]:
    host = (domain or DEFAULT_DOMAIN).strip()
    return {
        "User-Agent": (
            "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
            "AppleWebKit/537.36 (KHTML, like Gecko) "
            "Chrome/129.0.0.0 Safari/537.36"
        ),
        "Accept": (
            "*/*"
            if is_media
            else "text/html,application/xhtml+xml,application/xml;q=0.9,image/avif,image/webp,*/*;q=0.8"
        ),
        "Accept-Language": "en-US,en;q=0.9",
        "Referer": referer or f"https://{host}/",
        "Connection": "keep-alive",
    }


def _normalize_url(raw: str, base_url: str) -> str:
    val = (raw or "").strip().rstrip("\\")
    if not val:
        return ""
    if val.startswith("//"):
        return "https:" + val
    return urljoin(base_url, val)


def _parse_hqporner_duration(raw: str) -> int:
    text = (raw or "").strip()
    if not text:
        return 0
    if re.search(r"(?:h|m|s)", text, re.I):
        h = re.search(r"(\d+)\s*h", text, re.I)
        m = re.search(r"(\d+)\s*m(?:in)?", text, re.I)
        s = re.search(r"(\d+)\s*s(?:ec)?", text, re.I)
        total = (int(h.group(1)) * 3600 if h else 0) + (int(m.group(1)) * 60 if m else 0) + (int(s.group(1)) if s else 0)
        if total > 0:
            return total
    colon = re.match(r"^(?:(\d+):)?(\d{1,2}):(\d{2})$", text)
    if colon:
        hh = int(colon.group(1) or 0)
        mm = int(colon.group(2))
        ss = int(colon.group(3))
        return hh * 3600 + mm * 60 + ss
    return 0


def parse_hqporner_url(url: str) -> Tuple[str, str, str, Optional[str]]:
    """Parse an HQPorner URL into ``(domain, service, user_id, post_id)``."""
    raw = (url or "").strip()
    if not raw.startswith(("http://", "https://")):
        raw = "https://" + raw
    parsed = urlparse(raw)
    domain = parsed.netloc or DEFAULT_DOMAIN
    clean_path = "/" + parsed.path.strip("/") if parsed.path.strip("/") else "/"
    qs = parse_qs(parsed.query)

    vid_m = _VIDEO_PATH_RE.match(clean_path)
    if vid_m:
        slug_file = clean_path.rsplit("/", 1)[-1]
        return domain, "hqporner", vid_m.group(1), slug_file

    if qs.get("q") and qs["q"][0].strip():
        query_term = qs["q"][0].strip()
        return domain, "hqporner", f"search/{query_term}", None

    parts = [p for p in clean_path.split("/") if p]
    if len(parts) >= 2 and parts[-1].isdigit():
        parts = parts[:-1]

    if not parts:
        return domain, "hqporner", "home", None

    return domain, "hqporner", "/".join(parts), None


def _build_hqporner_page_url(domain: str, user_id: str, page_num: int) -> str:
    clean_uid = (user_id or "home").strip("/")
    if clean_uid.startswith("search/"):
        term = clean_uid.split("/", 1)[1]
        base = f"https://{domain}/?q={quote_plus(term)}"
        return f"{base}&p={page_num}" if page_num > 1 else base
    if clean_uid in ("home", ""):
        return f"https://{domain}/top/{page_num}" if page_num > 1 else f"https://{domain}/"
    return f"https://{domain}/{clean_uid}/{page_num}" if page_num > 1 else f"https://{domain}/{clean_uid}"


def parse_hqporner_listing_html(
    page_url: str,
    html: str,
    service: str = "hqporner",
    fallback_creator: str = "",
) -> Tuple[List[Dict[str, Any]], set[int], Optional[str]]:
    """Parse an HQPorner search/category/actress HTML page into video dicts + pagination."""
    soup = BeautifulSoup(html, "html.parser")
    parsed_page = urlparse(page_url)
    domain = parsed_page.netloc or DEFAULT_DOMAIN
    items: List[Dict[str, Any]] = []
    seen_urls: set[str] = set()

    cards = soup.select("section.box.feature")
    if not cards:
        cards = [a.parent for a in soup.find_all("a", href=_VIDEO_ID_RE) if a.parent]

    for card in cards:
        link = card.select_one("h3.meta-data-title a[href*='/hdporn/']") or card.find("a", href=_VIDEO_ID_RE)
        if not link or not link.get("href"):
            continue
        full_url = _normalize_url(link["href"], page_url)
        if not full_url or "/hdporn/" not in full_url or full_url in seen_urls:
            continue
        seen_urls.add(full_url)

        id_m = _VIDEO_ID_RE.search(full_url)
        vid_id = id_m.group(1) if id_m else full_url.rstrip("/").rsplit("/", 1)[-1].split("-")[0]

        img = card.find("img", src=True)
        title = (link.get_text(" ", strip=True) or link.get("title") or "").strip()
        if not title and img and img.get("alt"):
            title = img["alt"].strip()
        if not title:
            slug = urlparse(full_url).path.rsplit("/", 1)[-1]
            title = re.sub(r"^\d+-", "", slug).replace(".html", "").replace("_", " ").strip() or f"HQPorner {vid_id}"

        thumb = _normalize_url(img.get("src") or img.get("data-src") or "", page_url) if img else None

        duration = 0
        for span in card.select("span.meta-data"):
            dur = _parse_hqporner_duration(span.get_text(" ", strip=True))
            if dur > 0:
                duration = dur
                break

        filename = _ai_sanitize_filename(title, ext=".mp4")
        creator = fallback_creator or "hqporner"
        items.append({
            "id": vid_id,
            "service": service,
            "name": filename,
            "title": title,
            "content": "",
            "url": full_url,
            "webpage_url": full_url,
            "hqporner_url": full_url,
            "thumbnail": thumb or None,
            "poster": thumb or None,
            "actors": [],
            "platform": "hqporner",
            "duration": duration,
            "user": creator,
            "file": {"path": full_url, "name": filename},
        })

    available_pages: set[int] = set()
    next_url: Optional[str] = None
    for a in soup.select("ul.pagination a[href]"):
        txt = a.get_text(" ", strip=True)
        href = _normalize_url(a["href"], page_url)
        if txt.isdigit():
            available_pages.add(int(txt))
        elif txt.lower() == "next" and href:
            next_url = href

    return items, available_pages, next_url


def _extract_embed_url(video_html: str, page_url: str) -> str:
    soup = BeautifulSoup(video_html, "html.parser")
    for iframe in soup.find_all("iframe", src=True):
        src = _normalize_url(iframe["src"], page_url)
        if any(host in src.lower() for host in ("mydaddy", "bigcdn", "/video/")):
            return src
    m = re.search(r"((?:https?:)?//mydaddy\.cc/video/[^\"'\s<>\\]+)", video_html, re.I)
    if m:
        return _normalize_url(m.group(1), page_url)
    return ""


def _extract_video_page_meta(video_html: str, page_url: str) -> Dict[str, Any]:
    soup = BeautifulSoup(video_html, "html.parser")
    h1 = soup.find("h1")
    title = h1.get_text(" ", strip=True) if h1 else ""
    if not title:
        og = soup.find("meta", property="og:title")
        if og and og.get("content"):
            title = og["content"].strip()

    desc_meta = soup.find("meta", attrs={"name": "description"})
    desc = (desc_meta.get("content") or "").strip() if desc_meta else ""
    duration = 0
    dur_m = re.search(r"duration is\s+([^.]+)", desc, re.I)
    if dur_m:
        duration = _parse_hqporner_duration(dur_m.group(1))

    actors: List[str] = []
    for a in soup.find_all("a", href=re.compile(r"/actress/", re.I)):
        name = a.get_text(" ", strip=True)
        if name and name not in actors:
            actors.append(name)

    return {
        "title": title,
        "duration": duration,
        "actors": actors,
        "content": desc[:300],
        "thumbnail": None,
        "embed_url": _extract_embed_url(video_html, page_url),
    }


def _extract_mp4_candidates(embed_html: str, embed_url: str) -> Tuple[List[Tuple[int, str]], Optional[str]]:
    """Extract ordered (height, mp4_url) candidates (highest first) and optional poster from mydaddy HTML."""
    raw_urls = re.findall(r"((?:https?:)?//[^\"'\s<>\\]+?\.mp4(?:\?[^\"'\s<>\\]*)?)", embed_html, re.I)
    best_by_height: Dict[int, str] = {}
    for raw in raw_urls:
        full = _normalize_url(raw, embed_url)
        if not full:
            continue
        hm = re.search(r"/(\d{3,4})\.mp4", full, re.I)
        if hm:
            height = int(hm.group(1))
        elif re.search(r"/4k\.mp4", full, re.I):
            height = 2160
        else:
            height = 0
        best_by_height.setdefault(height, full)

    poster = None
    pm = re.search(r'poster=["\\\']*([^"\\\'\s>]+?\.(?:jpg|jpeg|webp|png))', embed_html, re.I)
    if pm:
        poster = _normalize_url(pm.group(1), embed_url)

    ordered = sorted(best_by_height.items(), key=lambda item: item[0], reverse=True)
    return ordered, poster


async def resolve_hqporner_direct_url(
    raw_url: str,
    client: Optional[httpx.AsyncClient] = None,
    max_bytes: int = MAX_TELEGRAM_FILE_BYTES,
) -> Tuple[str, str, Dict[str, Any]]:
    """Resolve an HQPorner ``/hdporn/...html`` page into a progressive MP4 URL and metadata."""
    full_url = raw_url if raw_url.startswith(("http://", "https://")) else f"https://{DEFAULT_DOMAIN}/{raw_url.lstrip('/')}"
    domain = urlparse(full_url).netloc or DEFAULT_DOMAIN
    headers = _hqporner_headers(domain)
    close_client = client is None
    if close_client:
        client = httpx.AsyncClient(headers=headers, follow_redirects=True, timeout=30.0)

    try:
        page_resp = await client.get(full_url, headers=headers)
        page_resp.raise_for_status()
        meta = _extract_video_page_meta(page_resp.text, str(page_resp.url))
        embed_url = meta.get("embed_url")
        if not embed_url:
            raise ValueError(f"Could not locate player iframe on {full_url}")

        embed_parsed = urlparse(embed_url)
        embed_origin = f"{embed_parsed.scheme}://{embed_parsed.netloc}/"
        embed_headers = _hqporner_headers(embed_parsed.netloc, referer=str(page_resp.url))
        embed_resp = await client.get(embed_url, headers=embed_headers)
        embed_resp.raise_for_status()

        candidates, poster = _extract_mp4_candidates(embed_resp.text, str(embed_resp.url))
        if not candidates:
            raise ValueError(f"No MP4 sources found inside embed {embed_url}")
        if poster and not meta.get("thumbnail"):
            meta["thumbnail"] = poster

        media_headers = _hqporner_headers(embed_parsed.netloc, referer=embed_origin, is_media=True)
        meta["media_headers"] = media_headers

        selected_url = candidates[0][1]
        for _, cand_url in candidates:
            try:
                async with client.stream(
                    "GET",
                    cand_url,
                    headers={**media_headers, "Range": "bytes=0-1024"},
                    timeout=15.0,
                ) as probe_resp:
                    if probe_resp.status_code not in (200, 206):
                        continue
                    total_size = 0
                    cr = probe_resp.headers.get("Content-Range", "")
                    if cr and "/" in cr:
                        tail = cr.split("/")[-1].strip()
                        if tail.isdigit():
                            total_size = int(tail)
                    elif probe_resp.headers.get("Content-Length", "").isdigit():
                        total_size = int(probe_resp.headers["Content-Length"])
                    selected_url = cand_url
                    if total_size == 0 or total_size <= max_bytes:
                        break
            except Exception as exc:
                logger.debug(f"HQPorner quality probe failed for {cand_url}: {exc}")

        title = meta.get("title") or urlparse(full_url).path.rsplit("/", 1)[-1].replace(".html", "")
        resolved_name = _ai_sanitize_filename(title, ext=".mp4")
        return selected_url, resolved_name, meta
    finally:
        if close_client:
            await client.aclose()


async def fetch_hqporner_all_posts(
    url: str,
    page_range: Optional[Tuple[int, int]] = None,
    service: str = "hqporner",
    client: Optional[httpx.AsyncClient] = None,
) -> List[Dict[str, Any]]:
    """Fetch HQPorner single video or search/category/actress listing items."""
    domain, _, user_id, post_id = parse_hqporner_url(url)
    headers = _hqporner_headers(domain)
    close_client = client is None
    if close_client:
        client = httpx.AsyncClient(headers=headers, follow_redirects=True, timeout=30.0)

    try:
        if post_id:
            if post_id.endswith(".html"):
                video_url = f"https://{domain}/hdporn/{post_id.lstrip('/')}"
            else:
                video_url = f"https://{domain}/hdporn/{post_id}/"
            resp = await client.get(video_url, headers=headers)
            if resp.status_code == 404:
                return []
            resp.raise_for_status()
            meta = _extract_video_page_meta(resp.text, str(resp.url))
            id_m = _VIDEO_ID_RE.search(str(resp.url))
            vid_id = id_m.group(1) if id_m else user_id
            title = meta.get("title") or f"HQPorner {vid_id}"
            filename = _ai_sanitize_filename(title, ext=".mp4")
            return [{
                "id": vid_id,
                "service": service,
                "name": filename,
                "title": title,
                "content": meta.get("content", ""),
                "url": str(resp.url),
                "webpage_url": str(resp.url),
                "hqporner_url": str(resp.url),
                "thumbnail": meta.get("thumbnail"),
                "poster": meta.get("thumbnail"),
                "actors": meta.get("actors", []),
                "platform": "hqporner",
                "duration": meta.get("duration", 0),
                "user": (meta["actors"][0] if meta.get("actors") else "hqporner"),
                "file": {"path": str(resp.url), "name": filename},
            }]

        fallback_creator = ""
        if user_id.startswith("search/"):
            fallback_creator = user_id.split("/", 1)[1]
        elif user_id not in ("home", "top", "hdporn"):
            fallback_creator = user_id.split("/")[-1].replace("-", " ").title()

        start_p, end_p = page_range if page_range else (1, MAX_DEFAULT_PAGES)
        items: List[Dict[str, Any]] = []
        seen_ids: set[str] = set()
        next_override: Optional[str] = None

        for page_num in range(start_p, end_p + 1):
            page_url = next_override or _build_hqporner_page_url(domain, user_id, page_num)
            resp = await client.get(page_url, headers=headers)
            if resp.status_code == 404:
                if page_num == start_p:
                    resp.raise_for_status()
                break
            resp.raise_for_status()

            page_items, available_pages, next_url = parse_hqporner_listing_html(
                str(resp.url), resp.text, service=service, fallback_creator=fallback_creator
            )
            added = 0
            for itm in page_items:
                if itm["id"] not in seen_ids:
                    seen_ids.add(itm["id"])
                    items.append(itm)
                    added += 1

            if added == 0:
                break
            has_next = bool(next_url) or ((page_num + 1) in available_pages)
            if not has_next:
                break
            next_override = next_url if (next_url and page_num + 1 not in available_pages) else None

        return items
    finally:
        if close_client:
            await client.aclose()


__all__ = [
    "DEFAULT_DOMAIN",
    "is_hqporner_domain",
    "parse_hqporner_url",
    "parse_hqporner_listing_html",
    "resolve_hqporner_direct_url",
    "fetch_hqporner_all_posts",
]


def _cli() -> None:
    parser = argparse.ArgumentParser(description="Scrape HQPorner listings or single videos.")
    parser.add_argument("url", help="HQPorner URL (e.g. https://hqporner.com/?q=digital+playground)")
    parser.add_argument("--pages", help="Optional page range (e.g. 1-2)")
    parser.add_argument("--json", dest="json_out", help="Write extracted items to JSON file")
    args = parser.parse_args()

    pr = None
    if args.pages:
        parts = args.pages.split("-", 1)
        pr = (int(parts[0]), int(parts[-1]))
    results = asyncio.run(fetch_hqporner_all_posts(args.url, page_range=pr))
    print(f"Fetched {len(results)} HQPorner item(s).")
    if args.json_out:
        with open(args.json_out, "w", encoding="utf-8") as fh:
            json.dump(results, fh, indent=2, ensure_ascii=False)
        print(f"Saved to {args.json_out}")


if __name__ == "__main__":
    _cli()
