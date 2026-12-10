#!/usr/bin/env python3
"""PornHub Scraper & Bot Pipeline Adapter.

Supports scraping metadata, video lists, and playable stream URLs from PornHub
(pornhub.org, pornhub.com, pornhub.net, pornhubpremium.*) for:
- Model / Pornstar / User / Channel pages (e.g. https://www.pornhub.org/model/sweetfantassy)
- Playlists, categories, search results, and listing pages
- Single videos (/view_video.php?viewkey=..., /video/show?viewkey=..., /embed/...)

Can be used both:
1. Imported by ``scraper.py`` and ``bot.py`` for Telegram downloading/uploading.
2. Run directly as a standalone CLI tool:
       python pornhub_scraper.py "https://www.pornhub.org/model/sweetfantassy" --json videos.json
"""

from __future__ import annotations

import argparse
import asyncio
import csv
import html as html_lib
import json
import logging
import os
import re
import ssl
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple
from urllib.parse import parse_qs, urlencode, urljoin, urlparse, urlunparse

import httpx
from bs4 import BeautifulSoup

from ai_caption import sanitize_filename as _ai_sanitize_filename

try:
    import yt_dlp

    HAS_YTDLP = True
except ImportError:
    HAS_YTDLP = False

DEFAULT_DOMAIN = "www.pornhub.org"
PORNHUB_HOST_RE = re.compile(
    r"^(?:[a-z0-9-]+\.)?pornhub(?:premium)?\.(?:com|net|org)$",
    re.I,
)
PORNHUB_CDN_RE = re.compile(r"(?:pornhub|phncdn)", re.I)

AGE_COOKIES: Dict[str, str] = {
    "age_verified": "1",
    "accessAgeDisclaimerPH": "1",
    "accessAgeDisclaimerUK": "1",
    "accessPH": "1",
    "platform": "pc",
}

logger = logging.getLogger(__name__)


def is_pornhub_domain(domain: str) -> bool:
    """Return True if ``domain`` belongs to a PornHub site."""
    host = (domain or "").split(":", 1)[0].strip().lower()
    return bool(PORNHUB_HOST_RE.match(host))


def _pornhub_headers(
    domain: str = DEFAULT_DOMAIN,
    referer: Optional[str] = None,
    is_media: bool = False,
) -> Dict[str, str]:
    host = domain or DEFAULT_DOMAIN
    origin = f"https://{host}"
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
        "Origin": origin,
        "Referer": referer or f"{origin}/",
        "Connection": "keep-alive",
        "Sec-Fetch-Dest": "video" if is_media else "document",
        "Sec-Fetch-Mode": "cors" if is_media else "navigate",
        "Sec-Fetch-Site": "cross-site" if is_media else "same-origin",
    }


def _default_ssl_context() -> ssl.SSLContext:
    cafile: Optional[str] = None
    try:
        import certifi

        cafile = certifi.where()
    except ImportError:
        pass
    ctx = ssl.create_default_context(cafile=cafile)
    ctx.options |= getattr(ssl, "OP_IGNORE_UNEXPECTED_EOF", 0)
    return ctx


def _build_client(
    domain: str = DEFAULT_DOMAIN,
    proxy: Optional[str] = None,
) -> httpx.AsyncClient:
    kwargs: Dict[str, Any] = {
        "headers": _pornhub_headers(domain),
        "cookies": dict(AGE_COOKIES),
        "follow_redirects": True,
        "timeout": 30.0,
        "verify": _default_ssl_context(),
    }
    proxy_url = proxy or os.getenv("PORNHUB_PROXY") or os.getenv("HTTPS_PROXY") or os.getenv("HTTP_PROXY")
    if proxy_url:
        kwargs["proxy"] = proxy_url
    return httpx.AsyncClient(**kwargs)


async def _get_with_retry(
    client: httpx.AsyncClient,
    url: str,
    headers: Optional[Dict[str, str]] = None,
    retries: int = 4,
) -> Optional[httpx.Response]:
    """Perform GET with backoff retries for transient TLS/connection EOF resets."""
    last_exc: Optional[Exception] = None
    for attempt in range(max(1, retries)):
        try:
            return await client.get(url, headers=headers)
        except (httpx.ConnectError, httpx.ReadTimeout, httpx.RemoteProtocolError) as exc:
            last_exc = exc
            if attempt + 1 < retries:
                await asyncio.sleep(0.4 * (2 ** attempt))
    if last_exc:
        logger.warning(f"PornHub GET failed after {retries} attempts for {url}: {last_exc}")
    return None


def _is_challenge_response(status_code: int, html: str) -> bool:
    low = (html or "").lower()
    if status_code in (403, 429, 503):
        return True
    return any(
        marker in low
        for marker in (
            "document.cookie=\"rnkey=",
            "document.cookie='rnkey=",
            "cf-browser-verification",
            "challenge-platform",
        )
    )


def _sanitize_filename(name: str, ext: str = ".mp4") -> str:
    return _ai_sanitize_filename(name, ext=ext)


def _parse_duration_seconds(value: Any) -> int:
    if isinstance(value, (int, float)):
        return max(0, int(value))
    if not isinstance(value, str):
        return 0
    txt = value.strip()
    if not txt:
        return 0
    if txt.isdigit():
        return int(txt)
    iso = re.match(r"^PT(?:(\d+)H)?(?:(\d+)M)?(?:(\d+)S)?$", txt, re.I)
    if iso:
        return (
            int(iso.group(1) or 0) * 3600
            + int(iso.group(2) or 0) * 60
            + int(iso.group(3) or 0)
        )
    parts = txt.split(":")
    if all(p.isdigit() for p in parts) and 2 <= len(parts) <= 3:
        nums = [int(p) for p in parts]
        if len(nums) == 2:
            return nums[0] * 60 + nums[1]
        return nums[0] * 3600 + nums[1] * 60 + nums[2]
    return 0


def _extract_json_object_after(pattern: str, text: str) -> Optional[Dict[str, Any]]:
    """Locate ``pattern`` and decode the JSON object that immediately follows it."""
    m = re.search(pattern, text)
    if not m:
        return None
    idx = text.find("{", m.end())
    if idx == -1:
        return None
    try:
        obj, _ = json.JSONDecoder().raw_decode(text, idx)
        return obj if isinstance(obj, dict) else None
    except Exception:
        return None


def _slug_to_display(slug: str) -> str:
    clean = (slug or "").strip().strip("/")
    if not clean:
        return "pornhub"
    return re.sub(r"[-_]+", " ", clean).strip().title()


# ---------------------------------------------------------------------------
# URL parsing
# ---------------------------------------------------------------------------

def parse_pornhub_url(url: str) -> Tuple[str, str, str, Optional[str]]:
    """Parse a PornHub URL into ``(domain, service, user_id, post_id)``."""
    raw = (url or "").strip()
    if not raw.startswith(("http://", "https://")):
        raw = "https://" + raw

    parsed = urlparse(raw)
    domain = parsed.netloc or DEFAULT_DOMAIN
    clean_path = parsed.path.rstrip("/") or "/"
    parts = [p for p in clean_path.split("/") if p]
    qs = parse_qs(parsed.query)

    # Single video: /view_video.php?viewkey=... or /video/show?viewkey=...
    if clean_path in ("/view_video.php", "/video/show") and qs.get("viewkey"):
        viewkey = qs["viewkey"][0].strip()
        if viewkey:
            return domain, "pornhub", viewkey, viewkey

    # Embed URL: /embed/<viewkey>
    if len(parts) >= 2 and parts[0].lower() == "embed":
        viewkey = parts[1].strip()
        if viewkey:
            return domain, "pornhub", viewkey, viewkey

    # Creator / playlist / category / listing
    if parts:
        user_id = "/".join(parts)
    elif qs.get("search"):
        user_id = f"search/{qs['search'][0]}"
    else:
        user_id = "home"

    return domain, "pornhub", user_id, None


# ---------------------------------------------------------------------------
# HTML & JS extractors
# ---------------------------------------------------------------------------

def _extract_js_concat_vars(html: str) -> List[Dict[str, Any]]:
    """Fallback extractor for PornHub's concatenated ``var media_...`` / ``quality_...`` JS."""
    pattern = re.compile(
        r"<script[^>]*>([\s\S]{0,12000}?var\s+(?:media|quality|qualityItems)_\S+[\s\S]{0,8000}?)</script>",
        re.I,
    )
    m = pattern.search(html)
    if not m:
        return []

    block = m.group(1)
    js_vars: Dict[str, str] = {}

    def _eval_expr(expr: str) -> str:
        cleaned = re.sub(r"/\*.*?\*/", "", expr, flags=re.S)
        chunks = cleaned.split("+")
        out: List[str] = []
        for chunk in chunks:
            tok = chunk.strip()
            if not tok:
                continue
            if tok in js_vars:
                out.append(js_vars[tok])
            elif (tok.startswith('"') and tok.endswith('"')) or (
                tok.startswith("'") and tok.endswith("'")
            ):
                out.append(tok[1:-1])
        return "".join(out)

    for stmt in block.split(";"):
        stmt = stmt.strip()
        if "=" not in stmt:
            continue
        stmt = re.sub(r"^var\s+", "", stmt)
        lhs, rhs = stmt.split("=", 1)
        lhs = lhs.strip()
        if not re.match(r"^[A-Za-z_$][\w$]*$", lhs):
            continue
        js_vars[lhs] = _eval_expr(rhs)

    candidates: List[Dict[str, Any]] = []
    seen: set[str] = set()
    for key, val in js_vars.items():
        if key.startswith("qualityItems") and val.startswith("["):
            try:
                q_items = json.loads(val)
            except Exception:
                q_items = []
            for item in q_items:
                if isinstance(item, dict) and item.get("url"):
                    u = str(item["url"]).strip()
                    if u.startswith("http") and u not in seen:
                        seen.add(u)
                        hm = re.search(r"(\d{3,4})p?", str(item.get("text", "")))
                        h = int(hm.group(1)) if hm else 0
                        candidates.append(
                            {
                                "quality": f"{h}p" if h else "default",
                                "url": u,
                                "height": h,
                                "format": "hls" if ".m3u8" in u.lower() else "mp4",
                                "ext": "mp4",
                            }
                        )
        elif key.startswith(("media_", "quality_")) and val.startswith("http"):
            if val not in seen:
                seen.add(val)
                hm = re.search(r"(\d{3,4})[pP]?", key) or re.search(r"(\d{3,4})[pP]?_\d+[kK]", val)
                h = int(hm.group(1)) if hm else 0
                candidates.append(
                    {
                        "quality": f"{h}p" if h else key,
                        "url": val,
                        "height": h,
                        "format": "hls" if ".m3u8" in val.lower() else "mp4",
                        "ext": "mp4",
                    }
                )
    return candidates


def _infer_height(url: str, raw_quality: Any = None) -> int:
    if isinstance(raw_quality, int):
        return raw_quality
    if isinstance(raw_quality, str):
        m = re.search(r"(\d{3,4})", raw_quality)
        if m:
            return int(m.group(1))
    m = re.search(r"(?:^|[/_-])(\d{3,4})[pP]?(?:_\d+[kK]|_|\.mp4|\.m3u8)", url)
    return int(m.group(1)) if m else 0


def _rank_formats(candidates: List[Dict[str, Any]], prefer_mp4: bool = False) -> List[Dict[str, Any]]:
    def sort_key(item: Dict[str, Any]) -> Tuple[int, int]:
        height = int(item.get("height") or 0)
        fmt = str(item.get("format") or "").lower()
        u = str(item.get("url") or "").lower()
        is_hls = 1 if (fmt == "hls" or ".m3u8" in u) else 0
        # When MP4 reachability is verified via Range probe, prefer progressive MP4
        # so the bot can stream directly in RAM without disk HLS muxing.
        proto_pref = (0 if is_hls else 1) if prefer_mp4 else is_hls
        return (height, proto_pref)

    return sorted(candidates, key=sort_key, reverse=True)


def _pick_best_format(candidates: List[Dict[str, Any]]) -> Optional[Dict[str, Any]]:
    if not candidates:
        return None
    return _rank_formats(candidates)[0]


def parse_pornhub_video_html(
    url: str,
    html: str,
    service: str = "pornhub",
) -> Dict[str, Any]:
    """Parse a single PornHub video page HTML into a pipeline video dict."""
    soup = BeautifulSoup(html, "html.parser")
    parsed = urlparse(url)
    qs = parse_qs(parsed.query)
    viewkey = (
        (qs.get("viewkey") or [None])[0]
        or (parsed.path.rstrip("/").split("/")[-1] if "/embed/" in parsed.path else None)
        or "video"
    )

    title = ""
    description = ""
    thumbnail: Optional[str] = None
    duration = 0
    uploader = ""
    actors: List[str] = []
    tags: List[str] = []

    # 1. JSON-LD
    for script in soup.find_all("script", type="application/ld+json"):
        txt = (script.string or script.text or "").strip()
        if not txt:
            continue
        try:
            data = json.loads(txt)
        except Exception:
            continue
        items = data if isinstance(data, list) else [data]
        for item in items:
            if isinstance(item, dict) and "video" in str(item.get("@type", "")).lower():
                title = title or str(item.get("name") or "").strip()
                th = item.get("thumbnailUrl")
                if not thumbnail and th:
                    thumbnail = th[0] if isinstance(th, list) else str(th)
                if not duration and item.get("duration"):
                    duration = _parse_duration_seconds(item.get("duration"))

    # 2. Meta tags / headings
    meta_title = soup.find("meta", attrs={"name": "twitter:title"}) or soup.find(
        "meta", property="og:title"
    )
    if meta_title and meta_title.get("content"):
        title = meta_title["content"].strip()
    if not title:
        h1 = soup.select_one("h1.title") or soup.find("h1")
        if h1:
            title = h1.get_text(" ", strip=True)
    if not title and soup.title:
        title = soup.title.get_text(" ", strip=True)
    title = re.sub(r"\s*[-|]\s*Pornhub(?:\.(?:com|org|net))?$", "", title, flags=re.I).strip()

    if not thumbnail:
        og_img = soup.find("meta", property="og:image")
        if og_img and og_img.get("content"):
            thumbnail = urljoin(url, og_img["content"].strip())

    # 3. Flashvars
    flashvars = _extract_json_object_after(r"var\s+flashvars_\d+\s*=", html) or {}
    if flashvars:
        if not thumbnail and flashvars.get("image_url"):
            thumbnail = str(flashvars["image_url"]).strip()
        if not duration and flashvars.get("video_duration"):
            duration = _parse_duration_seconds(flashvars["video_duration"])
        if not title and flashvars.get("video_title"):
            title = str(flashvars["video_title"]).strip()

    # 4. Uploader & actors
    model_profile = _extract_json_object_after(r"var\s+MODEL_PROFILE\s*=", html) or {}
    if model_profile.get("username"):
        uploader = str(model_profile["username"]).strip()

    if not uploader:
        user_link = soup.select_one(
            '.video-info-row .usernameBadgesWrapper a, a[href*="/model/"], a[href*="/pornstar/"], a[href*="/users/"], a[href*="/channels/"]'
        )
        if user_link:
            uploader = user_link.get_text(" ", strip=True)

    for star in soup.select('[data-label="pornstar"], .pornstarsWrapper a.pstar-list-btn'):
        name = star.get_text(" ", strip=True)
        if name and name not in actors:
            actors.append(name)
    if uploader and uploader not in actors:
        actors.insert(0, uploader)

    for tag_el in soup.select('[data-label="tag"]'):
        t = tag_el.get_text(" ", strip=True)
        if t and t not in tags:
            tags.append(t)

    # 5. Media definitions & format candidates
    download_urls: List[Dict[str, Any]] = []
    media_api_urls: List[str] = []
    seen_urls: set[str] = set()

    for defn in flashvars.get("mediaDefinitions") or []:
        if not isinstance(defn, dict):
            continue
        v_url = str(defn.get("videoUrl") or "").strip()
        if not v_url or v_url in seen_urls:
            continue
        seen_urls.add(v_url)
        if "/video/get_media" in v_url:
            media_api_urls.append(urljoin(url, v_url))
            continue
        fmt = str(defn.get("format") or ("hls" if ".m3u8" in v_url.lower() else "mp4")).lower()
        if fmt == "mpd" or ".mpd" in v_url.lower():
            continue
        h = _infer_height(v_url, defn.get("quality"))
        download_urls.append(
            {
                "quality": f"{h}p" if h else fmt,
                "url": v_url,
                "height": h,
                "format": fmt,
                "ext": "mp4",
            }
        )

    if not download_urls and not media_api_urls:
        download_urls.extend(_extract_js_concat_vars(html))

    for dl_btn in soup.select("a.downloadBtn[href]"):
        href = dl_btn["href"].strip()
        if href.startswith("http") and href not in seen_urls:
            seen_urls.add(href)
            h = _infer_height(href)
            download_urls.append(
                {
                    "quality": f"{h}p" if h else "download",
                    "url": href,
                    "height": h,
                    "format": "mp4",
                    "ext": "mp4",
                }
            )

    best = _pick_best_format(download_urls)
    clean_title = title or f"pornhub_{viewkey}"
    fname = _sanitize_filename(clean_title)
    if not fname.lower().endswith(".mp4"):
        fname = f"{fname}.mp4"

    return {
        "id": str(viewkey),
        "service": service,
        "name": fname,
        "title": clean_title,
        "content": description[:300],
        "url": best["url"] if best else url,
        "webpage_url": url,
        "thumbnail": thumbnail,
        "poster": thumbnail,
        "actors": actors,
        "platform": "pornhub",
        "duration": duration,
        "user": uploader or (actors[0] if actors else "pornhub"),
        "tags": tags,
        "download_urls": download_urls,
        "media_api_urls": media_api_urls,
        "file": {"path": best["url"] if best else url, "name": fname},
    }


def _scope_listing_container(soup: BeautifulSoup) -> BeautifulSoup:
    """Return the main video-grid container when present to skip header dropdown links."""
    for selector in (
        "#mostRecentVideosSection",
        "#pornstarsVideoSection",
        "#moreData",
        ".videoUList",
        "#videoCategory",
        "ul.videos",
        "div.sectionWrapper",
        "div.container",
    ):
        for found in soup.select(selector):
            if _is_inside_nav(found):
                continue
            if found.find("a", href=re.compile(r"viewkey=|/video/show", re.I)):
                return found
    return soup


def _is_inside_nav(tag: Any) -> bool:
    for parent in tag.parents:
        name = getattr(parent, "name", "")
        if name in ("header", "nav"):
            return True
        classes = " ".join(parent.get("class") or []).lower()
        pid = str(parent.get("id") or "").lower()
        if any(k in classes for k in ("dropdown", "mainmenu", "header", "navbar")) or pid in (
            "header",
            "headermenucontainer",
        ):
            return True
    return False


def parse_pornhub_listing_html(
    base_url: str,
    html: str,
    service: str = "pornhub",
    fallback_model: str = "",
) -> Tuple[List[Dict[str, Any]], bool, set[int]]:
    """Parse a PornHub listing page into ``(items, has_next, page_numbers)``."""
    soup = BeautifulSoup(html, "html.parser")
    parsed_base = urlparse(base_url)
    scheme = parsed_base.scheme or "https"
    netloc = parsed_base.netloc or DEFAULT_DOMAIN

    profile_name = ""
    for sel in (
        ".title-container h1",
        ".nameSubscribe h1",
        'h1[itemprop="name"]',
        ".profileUserName",
    ):
        el = soup.select_one(sel)
        if el:
            profile_name = el.get_text(" ", strip=True)
            if profile_name:
                break
    resolved_model = profile_name or fallback_model

    container = _scope_listing_container(soup)
    items: List[Dict[str, Any]] = []
    seen_keys: set[str] = set()

    for a in container.find_all("a", href=True):
        if _is_inside_nav(a):
            continue
        href = a["href"].strip()
        full_href = urljoin(base_url, href)
        p_href = urlparse(full_href)
        qs = parse_qs(p_href.query)
        viewkey = (qs.get("viewkey") or [None])[0]
        if not viewkey:
            continue
        if viewkey in seen_keys:
            continue

        card = (
            a.find_parent("li", class_=re.compile(r"pcVideoListItem|videoblock", re.I))
            or a.find_parent(attrs={"data-video-vkey": True})
            or a.find_parent(attrs={"data-vkey": True})
            or a.find_parent("li")
            or a.parent
        )

        # Skip if this link is just the thumbnail anchor and a richer title exists inside the card
        title = (a.get("title") or "").strip()
        if not title and card:
            title_el = card.select_one("span.title a, .videoTitle a, .title a")
            if title_el:
                title = (title_el.get("title") or title_el.get_text(" ", strip=True)).strip()
        img = a.find("img") or (card.find("img") if card else None)
        if not title and img and img.get("alt"):
            title = img["alt"].strip()
        if not title:
            title = a.get_text(" ", strip=True)
        if not title:
            title = f"pornhub_{viewkey}"

        thumb: Optional[str] = None
        if img:
            for attr in ("data-mediumthumb", "data-thumb_url", "data-image", "data-src", "data-original", "src"):
                raw_t = img.get(attr)
                if raw_t and not str(raw_t).startswith("data:") and "blank" not in str(raw_t).lower():
                    thumb = urljoin(base_url, str(raw_t).strip())
                    break

        duration = 0
        if card:
            dur_el = card.select_one("var.duration, .duration")
            if dur_el:
                duration = _parse_duration_seconds(dur_el.get_text(" ", strip=True))

        actor = resolved_model
        if not actor and card:
            u_el = card.select_one(
                '.usernameWrap a, a[href*="/model/"], a[href*="/pornstar/"], a[href*="/users/"], a[href*="/channels/"]'
            )
            if u_el:
                actor = u_el.get_text(" ", strip=True)

        seen_keys.add(viewkey)
        canonical_url = f"{scheme}://{netloc}/view_video.php?viewkey={viewkey}"
        fname = _sanitize_filename(title)
        if not fname.lower().endswith(".mp4"):
            fname = f"{fname}.mp4"

        items.append(
            {
                "id": viewkey,
                "service": service,
                "name": fname,
                "title": title,
                "content": "",
                "url": canonical_url,
                "webpage_url": canonical_url,
                "thumbnail": thumb,
                "poster": thumb,
                "actors": [actor] if actor else [],
                "platform": "pornhub",
                "duration": duration,
                "user": actor or "pornhub",
                "file": {"path": canonical_url, "name": fname},
            }
        )

    has_next = bool(
        soup.select_one("li.page_next a, link[rel='next'], button#moreDataBtn")
    )
    page_nums: set[int] = set()
    for pa in soup.find_all("a", href=True):
        p_qs = parse_qs(urlparse(urljoin(base_url, pa["href"])).query)
        if p_qs.get("page") and p_qs["page"][0].isdigit():
            page_nums.add(int(p_qs["page"][0]))

    return items, has_next, page_nums


# ---------------------------------------------------------------------------
# Async network resolution & yt-dlp fallbacks
# ---------------------------------------------------------------------------

async def _resolve_media_api_formats(
    media_api_urls: List[str],
    referer: str,
    domain: str,
    client: httpx.AsyncClient,
) -> List[Dict[str, Any]]:
    formats: List[Dict[str, Any]] = []
    seen: set[str] = set()
    headers = _pornhub_headers(domain, referer=referer)
    headers["X-Requested-With"] = "XMLHttpRequest"
    headers["Accept"] = "application/json, text/javascript, */*; q=0.01"

    for api_url in media_api_urls:
        try:
            resp = await _get_with_retry(client, api_url, headers=headers)
            if resp is None or resp.status_code != 200:
                continue
            data = resp.json()
            if not isinstance(data, list):
                continue
            for entry in data:
                if not isinstance(entry, dict):
                    continue
                v_url = str(entry.get("videoUrl") or "").strip()
                if not v_url or v_url in seen:
                    continue
                seen.add(v_url)
                fmt = str(entry.get("format") or ("hls" if ".m3u8" in v_url.lower() else "mp4")).lower()
                if fmt == "mpd" or ".mpd" in v_url.lower():
                    continue
                h = _infer_height(v_url, entry.get("quality"))
                formats.append(
                    {
                        "quality": f"{h}p" if h else fmt,
                        "url": v_url,
                        "height": h,
                        "format": fmt,
                        "ext": "mp4",
                    }
                )
        except Exception as e:
            logger.debug(f"Failed to fetch PornHub media API {api_url}: {e}")
    return formats


def _ytdlp_extract_single_sync(page_url: str, proxy: Optional[str] = None) -> Dict[str, Any]:
    ydl_opts: Dict[str, Any] = {
        "skip_download": True,
        "quiet": True,
        "no_warnings": True,
    }
    if proxy:
        ydl_opts["proxy"] = proxy
    with yt_dlp.YoutubeDL(ydl_opts) as ydl:
        return ydl.extract_info(page_url, download=False) or {}


def _ytdlp_extract_flat_sync(page_url: str, proxy: Optional[str] = None) -> Dict[str, Any]:
    ydl_opts: Dict[str, Any] = {
        "skip_download": True,
        "quiet": True,
        "no_warnings": True,
        "extract_flat": True,
    }
    if proxy:
        ydl_opts["proxy"] = proxy
    with yt_dlp.YoutubeDL(ydl_opts) as ydl:
        return ydl.extract_info(page_url, download=False) or {}


def _ytdlp_info_to_video_dict(info: Dict[str, Any], page_url: str) -> Dict[str, Any]:
    formats = info.get("formats") or []
    candidates: List[Dict[str, Any]] = []
    for f in formats:
        u = f.get("url")
        if not u:
            continue
        ext = str(f.get("ext") or "").lower()
        proto = str(f.get("protocol") or "").lower()
        if ext == "mpd" or "dash" in proto:
            continue
        is_hls = ".m3u8" in u.lower() or "m3u8" in proto
        candidates.append(
            {
                "url": u,
                "height": int(f.get("height") or 0),
                "format": "hls" if is_hls else "mp4",
                "quality": f.get("format_note") or f"{f.get('height') or 0}p",
                "ext": "mp4",
            }
        )
    best = _pick_best_format(candidates)
    direct_url = (best["url"] if best else None) or info.get("url") or page_url
    title = str(info.get("title") or f"pornhub_{info.get('id') or 'video'}").strip()
    fname = _sanitize_filename(title)
    if not fname.lower().endswith(".mp4"):
        fname = f"{fname}.mp4"
    uploader = info.get("uploader") or "pornhub"
    cast = list(info.get("cast") or [])
    if uploader and uploader != "pornhub" and uploader not in cast:
        cast.insert(0, uploader)

    return {
        "id": str(info.get("id") or "video"),
        "service": "pornhub",
        "name": fname,
        "title": title,
        "content": str(info.get("description") or "")[:300],
        "url": direct_url,
        "webpage_url": info.get("webpage_url") or page_url,
        "thumbnail": info.get("thumbnail"),
        "poster": info.get("thumbnail"),
        "actors": cast,
        "platform": "pornhub",
        "duration": int(info.get("duration") or 0),
        "user": uploader,
        "download_urls": candidates,
        "file": {"path": direct_url, "name": fname},
    }


async def _select_playable_format(
    candidates: List[Dict[str, Any]],
    domain: str,
    client: httpx.AsyncClient,
    verify_mp4: bool = False,
) -> Optional[Dict[str, Any]]:
    """Return the highest-resolution playable format, falling back to HLS if MP4 rejects."""
    ranked = _rank_formats(candidates, prefer_mp4=verify_mp4)
    if not ranked:
        return None
    if not verify_mp4:
        return ranked[0]

    media_hdrs = _pornhub_headers(domain, is_media=True)
    for fmt in ranked:
        u = fmt.get("url") or ""
        if not u:
            continue
        is_hls = fmt.get("format") == "hls" or ".m3u8" in u.lower()
        if is_hls:
            return fmt
        probe_hdrs = dict(media_hdrs)
        probe_hdrs["Range"] = "bytes=0-64"
        try:
            r = await _get_with_retry(client, u, headers=probe_hdrs, retries=2)
            if r is not None and r.status_code < 400 and "text/html" not in (r.headers.get("content-type") or "").lower():
                return fmt
            logger.debug(
                f"PornHub MP4 candidate returned HTTP {r.status_code if r else 'ERR'}; trying next format"
            )
        except Exception:
            continue
    return ranked[0]


async def resolve_pornhub_direct_url(
    page_url: str,
    headers: Optional[Dict[str, str]] = None,
    client: Optional[httpx.AsyncClient] = None,
    proxy: Optional[str] = None,
    verify_mp4: Optional[bool] = None,
) -> Tuple[str, str, Dict[str, Any]]:
    """Resolve a PornHub video page URL into ``(direct_stream_url, filename, meta_dict)``."""
    domain = urlparse(page_url).netloc or DEFAULT_DOMAIN
    close_client = False
    if client is None:
        client = _build_client(domain, proxy=proxy)
        close_client = True
    else:
        for k, v in AGE_COOKIES.items():
            client.cookies.set(k, v)

    should_verify_mp4 = close_client if verify_mp4 is None else verify_mp4
    req_headers = headers or _pornhub_headers(domain, referer=f"https://{domain}/")
    try:
        resp = await _get_with_retry(client, page_url, headers=req_headers)
        if resp is not None and resp.status_code == 200 and not _is_challenge_response(resp.status_code, resp.text):
            meta = parse_pornhub_video_html(str(resp.url), resp.text)
            candidates = list(meta.get("download_urls") or [])
            if meta.get("media_api_urls"):
                api_formats = await _resolve_media_api_formats(
                    meta["media_api_urls"],
                    referer=str(resp.url),
                    domain=domain,
                    client=client,
                )
                candidates.extend(api_formats)
            best = await _select_playable_format(
                candidates, domain=domain, client=client, verify_mp4=should_verify_mp4
            )
            if best and best.get("url"):
                meta["download_urls"] = candidates
                meta["url"] = best["url"]
                meta["file"] = {"path": best["url"], "name": meta["name"]}
                return best["url"], meta["name"], meta

        if HAS_YTDLP and close_client:
            try:
                info = await asyncio.to_thread(_ytdlp_extract_single_sync, page_url, proxy)
                if info:
                    meta = _ytdlp_info_to_video_dict(info, page_url)
                    if meta.get("url") and meta["url"] != page_url:
                        return meta["url"], meta["name"], meta
            except Exception as e:
                logger.debug(f"yt-dlp PornHub single extract failed for {page_url}: {e}")

        raise RuntimeError(f"Could not extract playable stream URL from {page_url}")
    finally:
        if close_client:
            await client.aclose()


def _page_url_with_num(base_url: str, page_num: int) -> str:
    parsed = urlparse(base_url)
    qs = parse_qs(parsed.query, keep_blank_values=True)
    if page_num <= 1:
        qs.pop("page", None)
    else:
        qs["page"] = [str(page_num)]
    new_query = urlencode(qs, doseq=True)
    return urlunparse(parsed._replace(query=new_query))


def _listing_candidate_urls(domain: str, user_id: str, original_url: str) -> List[str]:
    """Build ordered base listing URLs (trying ``/videos`` first for creator profiles)."""
    parsed = urlparse(original_url)
    scheme = parsed.scheme or "https"
    clean_uid = user_id.strip("/")
    qs = parse_qs(parsed.query, keep_blank_values=True)
    qs.pop("page", None)
    query_str = urlencode(qs, doseq=True)
    suffix = f"?{query_str}" if query_str else ""

    if clean_uid == "home":
        return [f"{scheme}://{domain}/video{suffix}", f"{scheme}://{domain}/{suffix}"]

    if clean_uid.startswith("search/"):
        term = clean_uid.split("/", 1)[1]
        return [f"{scheme}://{domain}/video/search?search={term}"]

    parts = clean_uid.split("/")
    if len(parts) == 2 and parts[0] in ("model", "pornstar", "users", "channels"):
        profile_base = f"{scheme}://{domain}/{clean_uid}"
        return [f"{profile_base}/videos{suffix}", f"{profile_base}{suffix}"]

    return [f"{scheme}://{domain}/{clean_uid}{suffix}"]


async def fetch_pornhub_all_posts(
    url: str,
    page_range: Optional[Tuple[int, int]] = None,
    service: str = "pornhub",
    client: Optional[httpx.AsyncClient] = None,
    proxy: Optional[str] = None,
) -> List[Dict[str, Any]]:
    """Fetch single video or paginated listing from PornHub into bot-compatible dicts."""
    domain, service_name, user_id, post_id = parse_pornhub_url(url)
    norm_url = url if url.startswith(("http://", "https://")) else f"https://{domain}/{url.lstrip('/')}"

    close_client = False
    if client is None:
        client = _build_client(domain, proxy=proxy)
        close_client = True
    else:
        for k, v in AGE_COOKIES.items():
            client.cookies.set(k, v)

    try:
        if post_id:
            _, _, meta = await resolve_pornhub_direct_url(
                norm_url,
                headers=_pornhub_headers(domain),
                client=client,
                proxy=proxy,
            )
            return [meta]

        fallback_model = ""
        uid_parts = user_id.strip("/").split("/")
        if len(uid_parts) >= 2 and uid_parts[0] in ("model", "pornstar", "users", "channels"):
            fallback_model = _slug_to_display(uid_parts[1])

        start_p, end_p = page_range if page_range else (1, 50)
        candidates = _listing_candidate_urls(domain, user_id, norm_url)

        items: List[Dict[str, Any]] = []
        seen_ids: set[str] = set()
        active_base = candidates[0]

        for page_num in range(start_p, end_p + 1):
            resp = None
            page_url = _page_url_with_num(active_base, page_num)

            if page_num == start_p and len(candidates) > 1:
                for cand in candidates:
                    cand_url = _page_url_with_num(cand, page_num)
                    r = await _get_with_retry(
                        client,
                        cand_url,
                        headers=_pornhub_headers(domain),
                    )
                    if r is not None and r.status_code == 200 and not _is_challenge_response(r.status_code, r.text):
                        test_items, _, _ = parse_pornhub_listing_html(
                            str(r.url), r.text, service=service_name, fallback_model=fallback_model
                        )
                        if test_items or cand == candidates[-1]:
                            active_base = cand
                            resp = r
                            page_url = str(r.url)
                            break
                    elif cand == candidates[-1]:
                        resp = r
            else:
                resp = await _get_with_retry(
                    client,
                    page_url,
                    headers=_pornhub_headers(domain),
                )

            if resp is None or _is_challenge_response(resp.status_code, resp.text):
                if items:
                    break
                break

            if resp.status_code != 200:
                if page_num == start_p and not items:
                    break
                break

            page_items, has_next, page_nums = parse_pornhub_listing_html(
                page_url, resp.text, service=service_name, fallback_model=fallback_model
            )
            added = 0
            for item in page_items:
                if item["id"] not in seen_ids:
                    seen_ids.add(item["id"])
                    items.append(item)
                    added += 1

            if added == 0:
                break
            if not page_range and not has_next and (page_num + 1) not in page_nums:
                break

        if not items and HAS_YTDLP and close_client:
            try:
                info = await asyncio.to_thread(_ytdlp_extract_flat_sync, norm_url, proxy)
                entries = list(info.get("entries") or [])
                scheme = urlparse(norm_url).scheme or "https"
                for idx, ent in enumerate(entries):
                    if not ent:
                        continue
                    ent_id = str(ent.get("id") or f"vid_{idx + 1}")
                    ent_url = ent.get("url") or ent.get("webpage_url")
                    if not ent_url:
                        continue
                    if not str(ent_url).startswith("http"):
                        ent_url = f"{scheme}://{domain}/view_video.php?viewkey={ent_id}"
                    if ent_id in seen_ids:
                        continue
                    seen_ids.add(ent_id)
                    title = str(ent.get("title") or f"pornhub_{ent_id}").strip()
                    fname = _sanitize_filename(title)
                    if not fname.lower().endswith(".mp4"):
                        fname = f"{fname}.mp4"
                    thumb = ent.get("thumbnail") or (
                        ent["thumbnails"][0].get("url") if ent.get("thumbnails") else None
                    )
                    items.append(
                        {
                            "id": ent_id,
                            "service": service_name,
                            "name": fname,
                            "title": title,
                            "content": "",
                            "url": ent_url,
                            "webpage_url": ent_url,
                            "thumbnail": thumb,
                            "poster": thumb,
                            "actors": [fallback_model] if fallback_model else [],
                            "platform": "pornhub",
                            "duration": int(ent.get("duration") or 0),
                            "user": fallback_model or "pornhub",
                            "file": {"path": ent_url, "name": fname},
                        }
                    )
            except Exception as e:
                logger.debug(f"yt-dlp flat extraction failed for {norm_url}: {e}")

        return items
    finally:
        if close_client:
            await client.aclose()


# ---------------------------------------------------------------------------
# Export & standalone CLI
# ---------------------------------------------------------------------------

def export_json(videos: List[Dict[str, Any]], path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(videos, indent=2, ensure_ascii=False), encoding="utf-8")


def export_csv(videos: List[Dict[str, Any]], path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    fieldnames = ["id", "title", "user", "duration", "webpage_url", "url", "thumbnail"]
    with path.open("w", newline="", encoding="utf-8") as fh:
        writer = csv.DictWriter(fh, fieldnames=fieldnames)
        writer.writeheader()
        for v in videos:
            writer.writerow({k: v.get(k, "") for k in fieldnames})


async def _cli_main(args: argparse.Namespace) -> int:
    page_range: Optional[Tuple[int, int]] = None
    if args.pages:
        if "-" in args.pages:
            s, e = map(int, args.pages.split("-", 1))
            page_range = (s, e)
        else:
            p = int(args.pages)
            page_range = (p, p)

    videos = await fetch_pornhub_all_posts(
        args.url,
        page_range=page_range,
        proxy=args.proxy,
    )
    if not videos:
        print("No videos found.")
        return 1

    if args.resolve:
        async with _build_client(urlparse(args.url).netloc or DEFAULT_DOMAIN, proxy=args.proxy) as client:
            for vid in videos:
                page_u = vid.get("webpage_url") or vid.get("url")
                if page_u and "viewkey=" in page_u:
                    try:
                        direct_u, fname, meta = await resolve_pornhub_direct_url(
                            page_u, client=client, proxy=args.proxy
                        )
                        vid["url"] = direct_u
                        vid["name"] = fname
                        vid["download_urls"] = meta.get("download_urls", [])
                    except Exception as exc:
                        logger.warning(f"Failed to resolve {page_u}: {exc}")

    print(f"Found {len(videos)} video(s):")
    for idx, v in enumerate(videos, 1):
        dur = v.get("duration") or 0
        mins, secs = divmod(int(dur), 60)
        print(f"  {idx:3d}. [{mins}:{secs:02d}] {v.get('title')} -> {v.get('url')}")

    if args.json:
        export_json(videos, Path(args.json))
        print(f"Saved JSON to {args.json}")

    if args.csv:
        export_csv(videos, Path(args.csv))
        print(f"Saved CSV to {args.csv}")

    if args.download:
        import scraper

        domain, service, user_id, _ = parse_pornhub_url(args.url)
        out_dir = Path(args.output or f"downloads/{service}_{user_id.replace('/', '_')}")
        out_dir.mkdir(parents=True, exist_ok=True)
        sem = asyncio.Semaphore(max(1, args.threads))

        async def _dl(vid: Dict[str, Any], pos: int) -> bool:
            async with sem:
                res = await scraper.download_video(domain, vid, out_dir, pos=pos)
                return bool(res is True)

        results = await asyncio.gather(*(_dl(v, i + 1) for i, v in enumerate(videos)))
        ok = sum(1 for r in results if r)
        print(f"Downloaded {ok}/{len(videos)} video(s) into {out_dir}")

    return 0


def main() -> None:
    parser = argparse.ArgumentParser(description="PornHub video & model scraper")
    parser.add_argument("url", help="PornHub model, playlist, search, or video URL")
    parser.add_argument("--pages", help="Page range (e.g. 1-3 or 2)")
    parser.add_argument("--json", help="Export scraped metadata to JSON file")
    parser.add_argument("--csv", help="Export scraped metadata to CSV file")
    parser.add_argument("--resolve", action="store_true", help="Resolve direct stream URLs for listing items")
    parser.add_argument("--download", action="store_true", help="Download all scraped videos")
    parser.add_argument("--output", help="Download output directory")
    parser.add_argument("--threads", type=int, default=3, help="Concurrent downloads")
    parser.add_argument("--proxy", help="Optional HTTP/SOCKS proxy URL")
    args = parser.parse_args()

    logging.basicConfig(level=logging.INFO, format="%(levelname)s: %(message)s")
    raise SystemExit(asyncio.run(_cli_main(args)))


__all__ = [
    "AGE_COOKIES",
    "DEFAULT_DOMAIN",
    "is_pornhub_domain",
    "parse_pornhub_url",
    "parse_pornhub_video_html",
    "parse_pornhub_listing_html",
    "resolve_pornhub_direct_url",
    "fetch_pornhub_all_posts",
    "export_json",
    "export_csv",
]

if __name__ == "__main__":
    main()
