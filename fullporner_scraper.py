#!/usr/bin/env python3
"""FullPorner Scraper & Bot Pipeline Adapter.

Scrapes FullPorner watch pages, pornstar/category/search/home listings, and
resolves player iframe embeds (/player/<rev_id>/<quality_mask>) into progressive
xiaoshenke.net MP4 streams (1080p/720p/480p/360p) with Referer headers so
Telegram RAM streaming and disk fallback both work reliably.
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

DEFAULT_DOMAIN = "fullporner.com"
MAX_DEFAULT_PAGES = 10
MAX_TELEGRAM_FILE_BYTES = 2000 * 1024 * 1024

FULLPORNER_HOST_RE = re.compile(r"^(?:[a-z0-9-]+\.)?fullporner\.com$", re.I)
_WATCH_PATH_RE = re.compile(r"^/watch/([a-z0-9_-]+)$", re.I)
_PLAYER_PATH_RE = re.compile(r"/player/([a-z0-9]+)/(\d+)", re.I)
_QUALITY_BITS = ((8, 1080), (4, 720), (2, 480), (1, 360))

logger = logging.getLogger(__name__)


def is_fullporner_domain(domain: str) -> bool:
    """Return True if ``domain`` belongs to FullPorner."""
    host = (domain or "").split(":", 1)[0].strip().lower()
    return bool(FULLPORNER_HOST_RE.match(host))


def _fullporner_headers(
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


def _parse_duration_str(raw: str) -> int:
    text = (raw or "").strip()
    colon = re.search(r"\b(?:(\d+):)?(\d{1,2}):(\d{2})\b", text)
    if not colon:
        return 0
    hh = int(colon.group(1) or 0)
    mm = int(colon.group(2))
    ss = int(colon.group(3))
    return hh * 3600 + mm * 60 + ss


def parse_fullporner_url(url: str) -> Tuple[str, str, str, Optional[str]]:
    """Parse a FullPorner URL into ``(domain, service, user_id, post_id)``."""
    raw = (url or "").strip()
    if not raw.startswith(("http://", "https://")):
        raw = "https://" + raw
    parsed = urlparse(raw)
    domain = parsed.netloc or DEFAULT_DOMAIN
    clean_path = "/" + parsed.path.strip("/") if parsed.path.strip("/") else "/"
    qs = parse_qs(parsed.query)

    watch_m = _WATCH_PATH_RE.match(clean_path)
    if watch_m:
        vid_id = watch_m.group(1)
        return domain, "fullporner", vid_id, vid_id

    if qs.get("q") and qs["q"][0].strip():
        return domain, "fullporner", f"search/{qs['q'][0].strip()}", None

    parts = [p for p in clean_path.split("/") if p]
    if len(parts) >= 2 and parts[0].lower() == "search":
        term = parts[1]
        return domain, "fullporner", f"search/{term}", None

    if len(parts) >= 2 and parts[-1].isdigit():
        parts = parts[:-1]

    if not parts:
        return domain, "fullporner", "home", None

    return domain, "fullporner", "/".join(parts), None


def _build_fullporner_page_url(domain: str, user_id: str, page_num: int) -> str:
    clean_uid = (user_id or "home").strip("/")
    if clean_uid.startswith("search/"):
        term = clean_uid.split("/", 1)[1]
        if page_num > 1:
            return f"https://{domain}/search?q={quote_plus(term)}&p={page_num}"
        return f"https://{domain}/search?q={quote_plus(term)}"
    if clean_uid in ("home", ""):
        return f"https://{domain}/?p={page_num}" if page_num > 1 else f"https://{domain}/"
    return f"https://{domain}/{clean_uid}/{page_num}" if page_num > 1 else f"https://{domain}/{clean_uid}"


def _extract_watch_meta(watch_html: str, page_url: str) -> Dict[str, Any]:
    """Extract title, duration, actors, description, and player iframe URL from a FullPorner watch page."""
    soup = BeautifulSoup(watch_html, "html.parser")

    title = ""
    for tag in soup.find_all(["h1", "h2"]):
        cand = tag.get_text(" ", strip=True)
        if cand and cand.lower() not in ("more", "comments", "related videos"):
            title = cand
            break
    if not title and soup.title:
        title = re.sub(r"\s*-\s*fullporner\.com.*$", "", soup.title.get_text(strip=True), flags=re.I).strip()

    desc = ""
    desc_el = soup.find("meta", attrs={"name": re.compile(r"^(?:og:)?description$", re.I)})
    if desc_el and desc_el.get("content"):
        desc = desc_el["content"].strip()

    duration = 0
    vinfo = soup.select_one(".video-info")
    if vinfo:
        for child in vinfo.find_all("div"):
            if child.find(class_="create"):
                continue
            d = _parse_duration_str(child.get_text(" ", strip=True))
            if d > 0:
                duration = d
                break
        if duration == 0:
            duration = _parse_duration_str(vinfo.get_text(" ", strip=True))

    actors: List[str] = []
    seen_actors: set[str] = set()
    for a in soup.find_all("a", href=re.compile(r"^/pornstar/[^/?#]+", re.I)):
        name = a.get_text(" ", strip=True)
        if name and name.lower() not in seen_actors:
            seen_actors.add(name.lower())
            actors.append(name.title() if name.islower() else name)

    embed_url = ""
    iframe = soup.find("iframe", src=re.compile(r"/player/|embed|mydaddy", re.I))
    if iframe and iframe.get("src"):
        embed_url = _normalize_url(iframe["src"], page_url)

    return {
        "title": title,
        "duration": duration,
        "actors": actors,
        "content": desc[:300],
        "thumbnail": None,
        "embed_url": embed_url,
    }


def _decode_quality_mask(mask_val: int) -> List[int]:
    """Decode FullPorner's bitmask into sorted quality heights (highest first)."""
    return [height for bit, height in _QUALITY_BITS if mask_val & bit]


def _extract_player_candidates(player_html: str, player_url: str) -> Tuple[List[str], Optional[str]]:
    """Extract ordered xiaoshenke.net MP4 candidate URLs and poster from a FullPorner player page."""
    vid_id = ""
    rev_m = re.search(
        r"var\s+id\s*=\s*['\"]([a-z0-9]+)['\"]\.split\(['\"]{2}\)\.reverse\(\)\.join\(['\"]{2}\)",
        player_html,
        re.I,
    )
    if rev_m:
        vid_id = rev_m.group(1)[::-1]
    else:
        plain_m = re.search(r"var\s+id\s*=\s*['\"]([a-z0-9]+)['\"]", player_html, re.I)
        if plain_m:
            vid_id = plain_m.group(1)

    path_m = _PLAYER_PATH_RE.search(player_url or "")
    if not vid_id and path_m:
        vid_id = path_m.group(1)[::-1]

    quality_mask = 0
    q_m = re.search(r"var\s+quality\s*=\s*parseInt\(\s*['\"](\d+)['\"]\s*\)", player_html, re.I) or re.search(
        r"var\s+quality\s*=\s*(\d+)", player_html, re.I
    )
    if q_m:
        quality_mask = int(q_m.group(1))
    elif path_m:
        quality_mask = int(path_m.group(2))

    base_m = re.search(r"let\s+base\s*=\s*[`'\"]([a-z0-9.-]+)[`'\"]", player_html, re.I)
    base_host = base_m.group(1) if base_m else "xiaoshenke.net"

    heights = _decode_quality_mask(quality_mask) if quality_mask > 0 else []
    if not heights:
        heights = [720, 480]

    candidates: List[str] = []
    if vid_id:
        for h in heights:
            candidates.append(f"https://{base_host}/vid/{vid_id}/{h}")
            candidates.append(f"https://{base_host}/vid/{vid_id}/{h}/b")

    poster = f"https://{base_host}/vid/{vid_id}/720/i" if vid_id else None
    return candidates, poster


async def _get_fp_html(
    client: httpx.AsyncClient,
    url: str,
    headers: Dict[str, str],
    *,
    allow_404: bool = False,
) -> Tuple[int, str, str]:
    """Fetch FullPorner HTML with IPv4 retry, transient backoff, and Scrapling fallback."""
    import scraper

    last_resp = None
    last_err = None
    for attempt in range(2):
        try:
            resp = await scraper._http_get_with_ipv4_fallback(client, url, headers=headers)
            last_resp = resp
            if allow_404 and resp.status_code == 404:
                return 404, str(getattr(resp, "url", None) or url), resp.text
            body = resp.text
            final_url = str(getattr(resp, "url", None) or url)
            is_cf = resp.status_code in (403, 429, 503) or any(
                m in body.lower() for m in ("just a moment", "cf-browser-verification", "bunny-shield")
            )
            if resp.status_code == 200 and not is_cf:
                return 200, final_url, body
            if not is_cf and resp.status_code not in (500, 502, 504):
                resp.raise_for_status()
        except httpx.HTTPError as exc:
            last_err = exc
        if attempt == 0:
            await asyncio.sleep(1.0)

    if scraper.HAS_SCRAPLING:
        s_status, s_url, s_html = await scraper.scrapling_fetch_html(url, stealth=True)
        if s_status == 200 and s_html:
            return 200, s_url or url, s_html

    if last_resp is not None:
        last_resp.raise_for_status()
    if last_err is not None:
        raise last_err
    raise ValueError(f"Failed to fetch FullPorner page: {url}")


async def resolve_fullporner_direct_url(
    raw_url: str,
    client: Optional[httpx.AsyncClient] = None,
    max_bytes: int = MAX_TELEGRAM_FILE_BYTES,
) -> Tuple[str, str, Dict[str, Any]]:
    """Resolve a FullPorner ``/watch/<id>`` page into a direct signed MP4 URL and metadata."""
    full_url = raw_url if raw_url.startswith(("http://", "https://")) else f"https://{DEFAULT_DOMAIN}/{raw_url.lstrip('/')}"
    domain = urlparse(full_url).netloc or DEFAULT_DOMAIN
    headers = _fullporner_headers(domain)
    close_client = client is None
    if close_client:
        client = httpx.AsyncClient(headers=headers, follow_redirects=True, timeout=30.0)

    try:
        _, final_watch_url, watch_html = await _get_fp_html(client, full_url, headers)
        meta = _extract_watch_meta(watch_html, final_watch_url)
        embed_url = meta.get("embed_url")
        if not embed_url:
            raise ValueError(f"Could not locate player iframe on {full_url}")

        embed_headers = _fullporner_headers(domain, referer=final_watch_url)
        _, final_embed_url, embed_html = await _get_fp_html(client, embed_url, embed_headers)

        candidates, poster = _extract_player_candidates(embed_html, final_embed_url)
        if not candidates:
            raise ValueError(f"No stream candidates found inside player {embed_url}")
        if poster and not meta.get("thumbnail"):
            meta["thumbnail"] = poster

        media_referer = f"https://{domain}/"
        media_headers = _fullporner_headers(domain, referer=media_referer, is_media=True)
        meta["media_headers"] = media_headers

        selected_url = ""
        fallback_urls: List[str] = []
        for idx, cand_url in enumerate(candidates):
            try:
                async with client.stream(
                    "GET",
                    cand_url,
                    headers={**media_headers, "Range": "bytes=0-1024"},
                    timeout=15.0,
                ) as probe_resp:
                    if probe_resp.status_code not in (200, 206):
                        continue
                    ctype = probe_resp.headers.get("Content-Type", "").lower()
                    if "text/html" in ctype:
                        continue
                    total_size = 0
                    cr = probe_resp.headers.get("Content-Range", "")
                    if cr and "/" in cr:
                        tail = cr.split("/")[-1].strip()
                        if tail.isdigit():
                            total_size = int(tail)
                    elif probe_resp.headers.get("Content-Length", "").isdigit():
                        total_size = int(probe_resp.headers["Content-Length"])
                    final_cand_url = str(getattr(probe_resp, "url", None) or cand_url)
                    if total_size == 0 or total_size <= max_bytes:
                        selected_url = final_cand_url
                        fallback_urls = candidates[idx + 1 :]
                        break
                    if not selected_url:
                        selected_url = final_cand_url
            except Exception as exc:
                logger.debug(f"FullPorner quality probe failed for {cand_url}: {exc}")

        if not selected_url:
            selected_url = candidates[0]
            fallback_urls = candidates[1:]
        if fallback_urls:
            meta["fallback_urls"] = fallback_urls

        title = meta.get("title") or urlparse(full_url).path.rsplit("/", 1)[-1]
        resolved_name = _ai_sanitize_filename(title, ext=".mp4")
        return selected_url, resolved_name, meta
    finally:
        if close_client:
            await client.aclose()


def parse_fullporner_listing_html(
    page_url: str,
    html: str,
    service: str = "fullporner",
    fallback_creator: str = "",
) -> Tuple[List[Dict[str, Any]], set[int], Optional[str]]:
    """Parse a FullPorner pornstar/category/search HTML page into video dicts + pagination."""
    soup = BeautifulSoup(html, "html.parser")
    parsed_page = urlparse(page_url)
    domain = parsed_page.netloc or DEFAULT_DOMAIN
    items: List[Dict[str, Any]] = []
    seen_urls: set[str] = set()

    for card in soup.select(".video-card"):
        a_tag = card.select_one(".video-title a[href]") or card.select_one("a[href*='/watch/']")
        if not a_tag:
            continue
        href = (a_tag.get("href") or "").strip()
        if "/watch/" not in href:
            continue
        full_url = _normalize_url(href, page_url)
        if not full_url or full_url in seen_urls:
            continue
        seen_urls.add(full_url)

        img = card.select_one("img")
        thumb_url = None
        if img:
            raw_thumb = img.get("data-src") or img.get("src") or ""
            if raw_thumb and "blank.gif" not in raw_thumb:
                thumb_url = _normalize_url(raw_thumb, page_url)

        title = a_tag.get_text(" ", strip=True) or (img.get("alt", "").strip() if img else "")
        vid_id = urlparse(full_url).path.rstrip("/").rsplit("/", 1)[-1]
        title = title or f"FullPorner {vid_id}"
        filename = _ai_sanitize_filename(title, ext=".mp4")

        dur_el = card.select_one(".time")
        duration = _parse_duration_str(dur_el.get_text(" ", strip=True)) if dur_el else 0

        items.append({
            "id": vid_id,
            "service": service,
            "name": filename,
            "title": title,
            "content": "",
            "url": full_url,
            "webpage_url": full_url,
            "fullporner_url": full_url,
            "thumbnail": thumb_url,
            "poster": thumb_url,
            "actors": [fallback_creator] if fallback_creator else [],
            "platform": "fullporner",
            "duration": duration,
            "user": fallback_creator or "fullporner",
            "file": {"path": full_url, "name": filename},
        })

    available_pages: set[int] = set()
    next_url: Optional[str] = None
    for a in soup.select(".pagination a[href], ul.pagination a[href]"):
        txt = a.get_text(strip=True)
        p_href = _normalize_url(a.get("href", ""), page_url)
        if txt.isdigit():
            available_pages.add(int(txt))
        elif txt.lower() in ("next", "next »", "»", ">") and p_href:
            next_url = p_href

    return items, available_pages, next_url


async def fetch_fullporner_all_posts(
    url: str,
    page_range: Optional[Tuple[int, int]] = None,
    service: str = "fullporner",
    client: Optional[httpx.AsyncClient] = None,
) -> List[Dict[str, Any]]:
    """Fetch FullPorner single watch video or listing pages."""
    domain, _, user_id, post_id = parse_fullporner_url(url)
    headers = _fullporner_headers(domain)
    close_client = client is None
    if close_client:
        client = httpx.AsyncClient(headers=headers, follow_redirects=True, timeout=30.0)

    try:
        if post_id:
            video_url = f"https://{domain}/watch/{post_id.lstrip('/')}"
            status, final_watch_url, watch_html = await _get_fp_html(
                client, video_url, headers, allow_404=True
            )
            if status == 404:
                return []
            meta = _extract_watch_meta(watch_html, final_watch_url)
            title = meta.get("title") or f"FullPorner {post_id}"
            filename = _ai_sanitize_filename(title, ext=".mp4")
            return [{
                "id": post_id,
                "service": service,
                "name": filename,
                "title": title,
                "content": meta.get("content", ""),
                "url": final_watch_url,
                "webpage_url": final_watch_url,
                "fullporner_url": final_watch_url,
                "thumbnail": meta.get("thumbnail"),
                "poster": meta.get("thumbnail"),
                "actors": meta.get("actors", []),
                "platform": "fullporner",
                "duration": meta.get("duration", 0),
                "user": (meta["actors"][0] if meta.get("actors") else "fullporner"),
                "file": {"path": final_watch_url, "name": filename},
            }]

        fallback_creator = ""
        if user_id.startswith("search/"):
            fallback_creator = user_id.split("/", 1)[1]
        elif user_id not in ("home", "top", "latest"):
            fallback_creator = user_id.split("/")[-1].replace("-", " ").title()

        start_p, end_p = page_range if page_range else (1, MAX_DEFAULT_PAGES)
        items: List[Dict[str, Any]] = []
        seen_ids: set[str] = set()
        next_override: Optional[str] = None

        for page_num in range(start_p, end_p + 1):
            page_url = next_override or _build_fullporner_page_url(domain, user_id, page_num)
            status, final_page_url, page_html = await _get_fp_html(
                client, page_url, headers, allow_404=(page_num > start_p)
            )
            if status == 404:
                break

            page_items, available_pages, next_url = parse_fullporner_listing_html(
                final_page_url, page_html, service=service, fallback_creator=fallback_creator
            )
            added = 0
            for itm in page_items:
                if itm["id"] not in seen_ids:
                    seen_ids.add(itm["id"])
                    items.append(itm)
                    added += 1

            if added == 0:
                break
            has_next = ((page_num + 1) in available_pages) or (not available_pages and bool(next_url))
            if not has_next:
                break
            next_override = next_url if (not available_pages and next_url) else None

        return items
    finally:
        if close_client:
            await client.aclose()


__all__ = [
    "DEFAULT_DOMAIN",
    "is_fullporner_domain",
    "parse_fullporner_url",
    "parse_fullporner_listing_html",
    "resolve_fullporner_direct_url",
    "fetch_fullporner_all_posts",
]


def _cli() -> None:
    parser = argparse.ArgumentParser(description="Scrape FullPorner listings or single videos.")
    parser.add_argument("url", help="FullPorner URL (e.g. https://fullporner.com/watch/...)")
    parser.add_argument("--pages", help="Optional page range (e.g. 1-2)")
    parser.add_argument("--json", dest="json_out", help="Write extracted items to JSON file")
    args = parser.parse_args()

    pr = None
    if args.pages:
        parts = args.pages.split("-", 1)
        pr = (int(parts[0]), int(parts[-1]))
    results = asyncio.run(fetch_fullporner_all_posts(args.url, page_range=pr))
    print(f"Fetched {len(results)} FullPorner item(s).")
    if args.json_out:
        with open(args.json_out, "w", encoding="utf-8") as fh:
            json.dump(results, fh, indent=2, ensure_ascii=False)
        print(f"Saved to {args.json_out}")


if __name__ == "__main__":
    _cli()
