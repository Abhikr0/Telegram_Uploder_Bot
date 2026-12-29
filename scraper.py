#!/usr/bin/env python3
"""
Coomer.st Video Scraper (Asynchronous & Enhanced)
=================================================
Downloads videos from any coomer.st creator profile.
Features: Crawler, Async downloading, Resume/Auto-retry, Gzip support.

Usage:
    python scraper.py --url "https://coomer.st/onlyfans/user/12345"
"""

import argparse
import os
import re
import sys
import time
import asyncio
import logging
import gzip
import json
from pathlib import Path
from urllib.parse import urlparse, urljoin, quote, unquote, parse_qs
from typing import List, Optional, Tuple, Dict, Any, Callable

import httpx
from bs4 import BeautifulSoup
from tqdm.asyncio import tqdm

# ── Constants ────────────────────────────────────────────────────────────────

DEFAULT_DOMAIN = "coomer.st"
POSTS_PER_PAGE = 50  # coomer.st returns 50 posts per API page
VIDEO_EXTENSIONS = {".mp4", ".mov", ".avi", ".mkv", ".wmv", ".webm", ".m4v", ".flv", ".ts", ".m2ts"}
STREAM_EXTENSIONS = VIDEO_EXTENSIONS | {".m3u8", ".mpd"}

try:
    import yt_dlp
    HAS_YTDLP = True
except ImportError:
    HAS_YTDLP = False

try:
    from scrapling.fetchers import AsyncFetcher as _ScraplingAsyncFetcher, StealthyFetcher as _ScraplingStealthyFetcher
    HAS_SCRAPLING = True
except ImportError:
    _ScraplingAsyncFetcher = None
    _ScraplingStealthyFetcher = None
    HAS_SCRAPLING = False

def is_direct_media_url(url: str) -> bool:
    """Check if URL points directly to a video/stream file."""
    clean = urlparse(url).path.rstrip("/").lower()
    return any(clean.endswith(ext) for ext in STREAM_EXTENSIONS) or bool(re.search(r'\.(?:mp4|m3u8|mpd|webm|mov|mkv|avi|flv)(?:[/?&#]|$)', url, re.I))

MAX_RETRIES = 10
RETRY_DELAY = 10        # seconds between retries
API_DELAY = 1.0        # seconds between API calls
CHUNK_SIZE = 256 * 1024  # 256KB chunks for better throughput
MAX_FILE_SIZE = 2000 * 1024 * 1024  # 2000MB limit for Telegram MTProto
MIN_FILE_SIZE = 5000  # 5KB minimum to skip small error pages

# Bunkr API Endpoints (adapted from Lysagxra/BunkrDownloader)
BUNKR_PAGE_HOSTS = ("bunkr", "balbums")
BUNKR_MEDIA_HOSTS = ("bunkr", "balbums", "cdn.cr", "scdn.st")
BUNKR_SIGN_API = "https://glb-apisign.cdn.cr/sign"
BUNKR_DL_API = "https://dl.bunkr.cr/api/_001_v2"
BUNKR_DL_REFERER = "https://dl.bunkrr.cr/"


def _is_bunkr_host(host_or_url: str, *, include_cdn: bool = True) -> bool:
    lower = (host_or_url or "").lower()
    tokens = BUNKR_MEDIA_HOSTS if include_cdn else BUNKR_PAGE_HOSTS
    return any(tok in lower for tok in tokens)


def _apply_bunkr_media_headers(headers: dict, origin: str = "https://bunkr.cr") -> dict:
    headers["Referer"] = BUNKR_DL_REFERER
    headers["Origin"] = origin
    headers["Sec-Fetch-Site"] = "cross-site"
    headers["Accept"] = "*/*"
    return headers


def _extract_bunkr_sign_urls(html: str) -> list[str]:
    """Extract dynamic Bunkr signing endpoints from page HTML, falling back to BUNKR_SIGN_API."""
    candidates: list[str] = []
    patterns = (
        r'(?:var|let|const)\s+(?:signUrl|SIGN_SERVICE_URL)\s*=\s*["\']([^"\']+)["\']',
        r'["\']?(?:signUrl|sign_url)["\']?\s*:\s*["\']([^"\']+)["\']',
        r'(https?://sign-[a-z0-9.-]+/sign)',
    )
    for pat in patterns:
        for match in re.findall(pat, html, flags=re.I):
            cleaned = match.replace("\\/", "/").strip()
            if cleaned.startswith("http") and cleaned not in candidates:
                candidates.append(cleaned)
    if BUNKR_SIGN_API not in candidates:
        candidates.append(BUNKR_SIGN_API)
    return candidates


async def _fetch_bunkr_html(url: str, client: httpx.AsyncClient) -> tuple[str, str]:
    """Fetch a Bunkr HTML page with retries and Scrapling fallback on anti-bot blocks."""
    last_resp = None
    last_err = None
    for attempt in range(2):
        try:
            resp = await client.get(url)
            last_resp = resp
            html = resp.text
            final_url = str(getattr(resp, "url", None) or url)
            is_cf = resp.status_code in (403, 429, 503) or (
                "just a moment" in html.lower() or "cf-browser-verification" in html.lower()
            )
            if resp.status_code == 200 and not is_cf:
                return html, final_url
            if not is_cf and resp.status_code not in (500, 502, 504):
                resp.raise_for_status()
        except httpx.HTTPError as exc:
            last_err = exc
        if attempt == 0:
            await asyncio.sleep(1.0)

    if HAS_SCRAPLING:
        s_status, s_url, s_html = await scrapling_fetch_html(url, stealth=True)
        if s_status == 200 and s_html:
            return s_html, s_url or url

    if last_resp is not None:
        last_resp.raise_for_status()
    if last_err is not None:
        raise last_err
    raise ValueError(f"Failed to fetch Bunkr page: {url}")

logger = logging.getLogger(__name__)

def decode_cf_email(cf_hex: str) -> str:
    """Decode Cloudflare email-protection XOR obfuscated string."""
    try:
        raw = bytes.fromhex(cf_hex)
        key = raw[0]
        return bytes(b ^ key for b in raw[1:]).decode('utf-8', errors='ignore')
    except Exception:
        return ""

def get_headers(domain=DEFAULT_DOMAIN, referer=None, is_media: bool = False):
    is_bunkr = _is_bunkr_host(domain, include_cdn=True)
    is_viralchut = any(x in domain.lower() for x in ["viralchut", "desibp"])
    is_uxseries = any(x in domain.lower() for x in ["uxseries", "azmaal"])
    is_hdmaal = any(x in domain.lower() for x in ["hdmaal", "pmaal", "maalcdn"])
    is_xmovies = any(x in domain.lower() for x in ["xmoviesforyou", "eternalslumber", "bestcdnfree"])
    is_pornhub = any(x in domain.lower() for x in ["pornhub", "phncdn"])
    is_hqporner = any(x in domain.lower() for x in ["hqporner", "mydaddy", "bigcdn"])
    is_fullporner = any(x in domain.lower() for x in ["fullporner", "xiaoshenke"])
    is_beeg = "beeg" in domain.lower()
    is_gofile = "gofile.io" in domain.lower()
    is_coomer = any(x in domain.lower() for x in ["coomer", "kemono"])

    if is_bunkr:
        accept_val = "*/*"
        default_referer = BUNKR_DL_REFERER if is_media else f"https://{domain}/"
    elif is_viralchut:
        accept_val = "*/*" if is_media else "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8"
        default_referer = "https://viralchut.com/"
    elif is_uxseries:
        accept_val = "*/*" if is_media else "text/html,application/xhtml+xml,application/xml;q=0.9,image/avif,image/webp,*/*;q=0.8"
        default_referer = "https://uxseries.co/"
    elif is_hdmaal:
        accept_val = "*/*" if is_media else "text/html,application/xhtml+xml,application/xml;q=0.9,image/avif,image/webp,*/*;q=0.8"
        default_referer = "https://hdmaal.movie/"
    elif is_xmovies:
        accept_val = "*/*" if is_media else "text/html,application/xhtml+xml,application/xml;q=0.9,image/avif,image/webp,*/*;q=0.8"
        default_referer = "https://xmoviesforyou.com/"
    elif is_pornhub:
        accept_val = "*/*" if is_media else "text/html,application/xhtml+xml,application/xml;q=0.9,image/avif,image/webp,*/*;q=0.8"
        default_referer = "https://www.pornhub.org/" if "pornhub.org" in (referer or domain).lower() else "https://www.pornhub.com/"
    elif is_hqporner:
        accept_val = "*/*" if is_media else "text/html,application/xhtml+xml,application/xml;q=0.9,image/avif,image/webp,*/*;q=0.8"
        default_referer = "https://mydaddy.cc/" if is_media else "https://hqporner.com/"
    elif is_fullporner:
        accept_val = "*/*" if is_media else "text/html,application/xhtml+xml,application/xml;q=0.9,image/avif,image/webp,*/*;q=0.8"
        default_referer = "https://fullporner.com/"
    elif is_beeg:
        accept_val = "*/*" if is_media else "application/json, text/plain, */*"
        default_referer = f"https://{domain}/"
    elif is_gofile:
        accept_val = "*/*" if is_media else "text/html,application/xhtml+xml,application/xml;q=0.9,image/avif,image/webp,*/*;q=0.8"
        default_referer = "https://gofile.io/"
    elif is_coomer:
        accept_val = "text/css" if not is_media else "*/*"
        default_referer = f"https://{domain}/"
    else:
        accept_val = "*/*" if is_media else "text/html,application/xhtml+xml,application/xml;q=0.9,image/avif,image/webp,*/*;q=0.8"
        default_referer = f"https://{domain}/"

    headers = {
        "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/129.0.0.0 Safari/537.36",
        "Accept": accept_val,
        "Accept-Language": "en-US,en;q=0.9",
        "Referer": referer or default_referer,
        "Connection": "keep-alive",
        "Sec-Fetch-Dest": "video" if is_media else ("empty" if is_coomer else "document"),
        "Sec-Fetch-Mode": "navigate" if (not is_media and not is_coomer) else "cors",
        "Sec-Fetch-Site": "cross-site" if (is_bunkr or is_viralchut or is_uxseries or is_hdmaal or is_xmovies or not is_coomer) else "same-origin",
    }
    if is_bunkr:
        headers["Origin"] = "https://bunkr.cr"
    elif is_xmovies:
        headers["Origin"] = "https://xmoviesforyou.com"
    elif is_pornhub:
        ref_parsed = urlparse(headers["Referer"])
        headers["Origin"] = f"{ref_parsed.scheme}://{ref_parsed.netloc}" if ref_parsed.netloc else "https://www.pornhub.org"
    elif is_beeg:
        headers["Origin"] = f"https://{domain}"
    elif is_gofile:
        headers["Origin"] = "https://gofile.io"
    elif is_coomer:
        headers["Origin"] = f"https://{domain}"
    return headers

# ── URL Parsing ──────────────────────────────────────────────────────────────

def parse_media_url(url: str) -> Tuple[Optional[str], Optional[str], Optional[str], Optional[str]]:
    """Parse any URL (coomer, kemono, bunkr, viralchut, direct media, or ANY generic website)."""
    if not url.startswith("http"):
        url = "https://" + url

    parsed = urlparse(url)
    domain = parsed.netloc or DEFAULT_DOMAIN
    clean_path = parsed.path.rstrip("/")
    query_params = parse_qs(parsed.query)
    domain_lower = domain.lower()

    # 1. Support Viralchut URLs
    if "viralchut" in domain_lower:
        if "s" in query_params:
            q = query_params["s"][0].strip()
            return domain, "viralchut", f"search/{q}", None

        cat_match = re.match(r"^/categor(?:y|ies)/([^/?#]+)", clean_path)
        if cat_match:
            cat_name = cat_match.group(1)
            return domain, "viralchut", f"category/{cat_name}", None

        tag_match = re.match(r"^/tags?/([^/?#]+)", clean_path)
        if tag_match:
            tag_name = tag_match.group(1)
            return domain, "viralchut", f"tag/{tag_name}", None

        if re.match(r"^/page/\d+", clean_path) or clean_path in ("", "/"):
            return domain, "viralchut", "latest", None

        slug = clean_path.strip("/")
        if slug and slug not in ("categories", "tags"):
            return domain, "viralchut", slug, slug

    # 2. Support UXSeries URLs (Actresses, Series, Episodes, Platforms, Tags, Catalogs)
    if "uxseries" in domain_lower:
        if "s" in query_params:
            q = query_params["s"][0].strip()
            return domain, "uxseries", f"search/{q}", None

        # Episode: /episode/slug (single video post)
        ep_match = re.match(r"^/episode/([^/?#]+)", clean_path)
        if ep_match:
            ep_slug = ep_match.group(1)
            return domain, "uxseries", ep_slug, ep_slug

        # Actress: /actress/bharti-jha or /actress/bharti-jha/page/2
        actress_match = re.match(r"^/actress/([^/?#]+)", clean_path)
        if actress_match:
            actress_slug = actress_match.group(1)
            return domain, "uxseries", f"actress/{actress_slug}", None

        # Series: /series/shatir or /series/shatir/page/2
        series_match = re.match(r"^/series/([^/?#]+)", clean_path)
        if series_match:
            series_slug = series_match.group(1)
            return domain, "uxseries", f"series/{series_slug}", None

        # Platform: /platform/ullu
        platform_match = re.match(r"^/platform/([^/?#]+)", clean_path)
        if platform_match:
            platform_slug = platform_match.group(1)
            return domain, "uxseries", f"platform/{platform_slug}", None

        # Tag: /tags?/name
        tag_match = re.match(r"^/tags?/([^/?#]+)", clean_path)
        if tag_match:
            tag_slug = tag_match.group(1)
            return domain, "uxseries", f"tag/{tag_slug}", None

        # Category: /categor(y|ies)/name
        cat_match = re.match(r"^/categor(?:y|ies)/([^/?#]+)", clean_path)
        if cat_match:
            cat_slug = cat_match.group(1)
            return domain, "uxseries", f"category/{cat_slug}", None

        # Catalog: /episodes, /popular, /latest, /page/\d+, or root
        if re.search(r"^/(episodes|popular|series|actress|platform)", clean_path) or re.match(r"^/page/\d+", clean_path) or clean_path in ("", "/"):
            sub = clean_path.strip("/").split("/")[0] or "episodes"
            return domain, "uxseries", sub, None

        # Fallback slug: single video post
        slug = clean_path.strip("/")
        if slug:
            return domain, "uxseries", slug, slug

    # 3. Support HDMaal URLs (Models, OTT, Web Series, Topics, Single Videos)
    if "hdmaal" in domain_lower:
        if "s" in query_params:
            q = query_params["s"][0].strip()
            return domain, "hdmaal", f"search/{q}", None

        # Model: /model/bharti-jha or /model/bharti-jha/page/2
        model_match = re.match(r"^/model/([^/?#]+)", clean_path)
        if model_match:
            model_slug = model_match.group(1)
            return domain, "hdmaal", f"model/{model_slug}", None

        # OTT: /ott/voovi or /ott/ullu
        ott_match = re.match(r"^/ott/([^/?#]+)", clean_path)
        if ott_match:
            ott_slug = ott_match.group(1)
            return domain, "hdmaal", f"ott/{ott_slug}", None

        # Topic: /topic/name
        topic_match = re.match(r"^/topic/([^/?#]+)", clean_path)
        if topic_match:
            topic_slug = topic_match.group(1)
            return domain, "hdmaal", f"topic/{topic_slug}", None

        # Catalog / Latest / Web-Series: /web-series, /page/\d+, or root
        if re.search(r"^/(web-series|model|ott|topic)", clean_path) or re.match(r"^/page/\d+", clean_path) or clean_path in ("", "/"):
            sub = clean_path.strip("/").split("/")[0] or "web-series"
            return domain, "hdmaal", sub, None

        # Single video post
        slug = clean_path.strip("/")
        if slug:
            return domain, "hdmaal", slug, slug

    # 4. Support XMoviesForYou URLs (Studios, Pornstars, Categories, Tags, Pages, Search, Single Videos)
    if "xmoviesforyou" in domain_lower:
        if "s" in query_params or "q" in query_params:
            q = (query_params.get("s") or query_params.get("q"))[0].strip()
            return domain, "xmoviesforyou", f"search/{q}", None

        # Studio: /studio/name or /studio/name?page=2
        studio_match = re.match(r"^/studio/([^/?#]+)", clean_path)
        if studio_match:
            slug = studio_match.group(1)
            return domain, "xmoviesforyou", f"studio/{slug}", None

        # Pornstar: /pornstar/name
        star_match = re.match(r"^/pornstar/([^/?#]+)", clean_path)
        if star_match:
            slug = star_match.group(1)
            return domain, "xmoviesforyou", f"pornstar/{slug}", None

        # Category: /category/name
        cat_match = re.match(r"^/category/([^/?#]+)", clean_path)
        if cat_match:
            slug = cat_match.group(1)
            return domain, "xmoviesforyou", f"category/{slug}", None

        # Tag: /tag/name
        tag_match = re.match(r"^/tag/([^/?#]+)", clean_path)
        if tag_match:
            slug = tag_match.group(1)
            return domain, "xmoviesforyou", f"tag/{slug}", None

        # Catalog / Latest / Pages: /page/\d+, /most-viewed, or root
        if re.match(r"^/page/\d+", clean_path) or clean_path in ("", "/", "/most-viewed"):
            sub = clean_path.strip("/") or "browse"
            return domain, "xmoviesforyou", sub, None

        # Single video post
        slug = clean_path.strip("/")
        if slug:
            return domain, "xmoviesforyou", slug, slug

    # 2. Support Bunkr URLs (albums and single items across all mirrors)
    is_bunkr = _is_bunkr_host(domain_lower, include_cdn=False)
    if is_bunkr:
        bunkr_album_match = re.match(r"^/a/([^/?#]+)", clean_path)
        if bunkr_album_match:
            return domain, "bunkr", bunkr_album_match.group(1), None

        bunkr_item_match = re.match(r"^/(v|f|d|i)/([^/?#]+)", clean_path)
        if bunkr_item_match:
            item_type, item_id = bunkr_item_match.group(1), bunkr_item_match.group(2)
            return domain, "bunkr", item_id, f"{item_type}_{item_id}"

    # 3. Support Coomer / Kemono URLs
    is_coomer = any(x in domain_lower for x in ["coomer", "kemono"])
    if is_coomer:
        single_post_match = re.match(r"^/([^/]+)/user/([^/]+)/post/([^/?#]+)", clean_path)
        if single_post_match:
            return domain, single_post_match.group(1), single_post_match.group(2), single_post_match.group(3)

        profile_match = re.match(r"^/([^/]+)/user/([^/?#]+)", clean_path)
        if profile_match:
            return domain, profile_match.group(1), profile_match.group(2), None

    # 4. Support PimpBunny URLs (let direct .mp4/.m3u8 URLs fall through to direct media handler)
    if "pimpbunny" in domain_lower and not is_direct_media_url(url):
        from pimpbunny_adapter import parse_pimpbunny_url

        return parse_pimpbunny_url(url)

    # 4b. Support PornHub URLs (pornhub.org / pornhub.com / pornhub.net / pornhubpremium.*)
    if "pornhub" in domain_lower and not is_direct_media_url(url):
        from pornhub_scraper import is_pornhub_domain, parse_pornhub_url

        if is_pornhub_domain(domain_lower):
            return parse_pornhub_url(url)

    # 4c. Support Gofile URLs (gofile.io/d/<id>)
    if "gofile.io" in domain_lower and not is_direct_media_url(url):
        from gofile_scraper import is_gofile_domain, parse_gofile_url

        if is_gofile_domain(domain_lower):
            return parse_gofile_url(url)

    # 4d. Support Beeg URLs (creator/tag/homepage & single videos)
    if "beeg" in domain_lower and not is_direct_media_url(url):
        from beeg_scraper import is_beeg_domain, parse_beeg_url

        if is_beeg_domain(domain_lower):
            return parse_beeg_url(url)

    # 4e. Support HQPorner URLs (search, category, actress, top, single videos)
    if "hqporner" in domain_lower and not is_direct_media_url(url):
        from hqporner_scraper import is_hqporner_domain, parse_hqporner_url

        if is_hqporner_domain(domain_lower):
            return parse_hqporner_url(url)

    # 4f. Support FullPorner URLs (watch videos, pornstar, category, search, homepage)
    if "fullporner" in domain_lower and not is_direct_media_url(url):
        from fullporner_scraper import is_fullporner_domain, parse_fullporner_url

        if is_fullporner_domain(domain_lower):
            return parse_fullporner_url(url)

    # 5. Direct Media File on ANY domain
    if is_direct_media_url(url):
        filename = unquote(Path(clean_path).name)
        rel_path = clean_path.lstrip("/")
        if parsed.query:
            rel_path += f"?{parsed.query}"
        return domain, "direct", rel_path, filename

    # 5. Universal Fallback for ANY Other Website
    srv = domain.replace("www.", "").split(".")[0] or "generic"
    listing_patterns = re.compile(r'(/categor(y|ies)/|/tags?/|/models?/|/channels?/|/users?/|/search|/browse|/gallery|/albums?|/playlists?|/page/\d+)', re.I)
    has_search_q = any(k in query_params for k in ("s", "q", "query", "search"))

    rel_path = clean_path.lstrip("/")
    if parsed.query:
        rel_path += f"?{parsed.query}"

    if listing_patterns.search(clean_path) or has_search_q or clean_path in ("", "/"):
        cur_id = rel_path or "browse"
        return domain, srv, cur_id, None

    # Single video post / page
    slug = clean_path.strip("/").split("/")[-1] if clean_path else "video"
    return domain, srv, rel_path, slug


def parse_profile_url(url: str) -> Tuple[Optional[str], Optional[str], Optional[str]]:
    """Backwards-compatible wrapper returning (domain, service, user_id)."""
    domain, service, user_id, _ = parse_media_url(url)
    return domain, service, user_id


def parse_page_range(pages_str: str) -> tuple[int, int] | None:
    """Parse page range string like '1-5' or '3'."""
    if not pages_str:
        return None
    pages_str = str(pages_str).strip()
    if "-" in pages_str:
        try:
            start, end = map(int, pages_str.split("-", 1))
            if start < 1 or end < start:
                return None
            return start, end
        except ValueError:
            return None
    else:
        try:
            p = int(pages_str)
            if p < 1:
                return None
            return p, p
        except ValueError:
            return None

# ── Crawler & API Fetching ───────────────────────────────────────────────────

async def fetch_creators(domain: str, service_filter: str = None, name_filter: str = None) -> list[dict]:
    """Fetch all creators and filter by service/name."""
    url = f"https://{domain}/api/v1/creators"
    print(f"\n🕷️  Crawling creator list on {domain}...")
    headers = get_headers(domain)
    try:
        async with httpx.AsyncClient(headers=headers, follow_redirects=True, timeout=30) as client:
            resp = await client.get(url)
            resp.raise_for_status()
            
            content = resp.content
            if content.startswith(b'\x1f\x8b'):
                content = gzip.decompress(content)
            
            creators = json.loads(content)
            
            filtered = []
            for c in creators:
                s_match = not service_filter or c.get("service") == service_filter
                n_match = not name_filter or name_filter.lower() in c.get("name", "").lower()
                if s_match and n_match:
                    filtered.append(c)
            return filtered
    except Exception as e:
        print(f"❌ Failed to crawl creators on {domain}: {e}")
        return []

async def fetch_posts(domain: str, service: str, user_id: str, offset: int = 0, client: httpx.AsyncClient = None) -> list[dict]:
    """Fetch a page of posts from the API."""
    url = f"https://{domain}/api/v1/{service}/user/{user_id}/posts"
    params = {"o": offset}
    referer = f"https://{domain}/{service}/user/{user_id}"
    
    headers = get_headers(domain, referer)
    
    # Internal helper to handle the request
    async def _fetch(c: httpx.AsyncClient):
        for attempt in range(1, MAX_RETRIES + 1):
            try:
                resp = await c.get(url, params=params, timeout=30)
                if resp.status_code == 404:
                    return []
                resp.raise_for_status()
                
                content = resp.content
                if content.startswith(b'\x1f\x8b'):
                    content = gzip.decompress(content)
                
                return json.loads(content)
            except (httpx.HTTPError, json.JSONDecodeError) as e:
                if attempt < MAX_RETRIES:
                    await asyncio.sleep(RETRY_DELAY)
                else:
                    logger.error(f"API Error after {MAX_RETRIES} attempts: {e}")
        return []

    if client:
        return await _fetch(client)
    else:
        async with httpx.AsyncClient(headers=headers, follow_redirects=True) as c:
            return await _fetch(c)

async def fetch_bunkr_album(domain: str, album_id: str, page_range: tuple[int, int] | None = None) -> list[dict]:
    """Scrape all items from a Bunkr album across all pages (modern Tailwind & legacy)."""
    all_items = []
    headers = get_headers(domain, f"https://{domain}/a/{album_id}")
    
    async with httpx.AsyncClient(headers=headers, follow_redirects=True, timeout=30) as client:
        url_p1 = f"https://{domain}/a/{album_id}?page=1"
        html_p1, final_p1 = await _fetch_bunkr_html(url_p1, client)
        effective_domain = urlparse(final_p1).netloc or domain

        soup = BeautifulSoup(html_p1, 'html.parser')
        max_page = 1

        # Check <nav class="pagination"> or pagination navigation
        pagination_nav = soup.find('nav', class_=re.compile(r'pagination', re.I))
        if pagination_nav:
            p_nums = [int(p) for p in re.findall(r'\b\d+\b', pagination_nav.text)]
            if p_nums:
                max_page = max(p_nums)

        for a in soup.find_all('a', href=True):
            m = re.search(r'[?&]page=(\d+)', a['href'])
            if m:
                p = int(m.group(1))
                if p > max_page:
                    max_page = p
                    
        start_p = 1
        end_p = max_page
        if page_range:
            start_p, end_p = page_range
            end_p = min(end_p, max_page)
            
        seen_slugs = set()
        for p in range(start_p, end_p + 1):
            if p == 1:
                page_soup = soup
            else:
                print(f"   Fetching page {p}/{max_page}...", end="\r")
                page_html, _ = await _fetch_bunkr_html(
                    f"https://{effective_domain}/a/{album_id}?page={p}", client
                )
                page_soup = BeautifulSoup(page_html, 'html.parser')

            # Decode Cloudflare email obfuscation on any filenames
            for cf in page_soup.find_all(class_=re.compile(r'__cf_email__')):
                cf_hex = cf.get("data-cfemail")
                if cf_hex:
                    cf.replace_with(decode_cf_email(cf_hex))

            items_found = 0
            # Strategy A: Modern Tailwind layout (links to /v/, /f/, /d/, /i/)
            for a_link in page_soup.find_all('a', href=re.compile(r'/(?:v|f|d|i)/([^/?#]+)')):
                href = a_link['href']
                m = re.search(r'/(v|f|d|i)/([^/?#]+)', href)
                if not m:
                    continue
                item_type, slug = m.group(1), m.group(2)
                if slug in seen_slugs:
                    continue
                seen_slugs.add(slug)
                items_found += 1

                card = a_link.find_parent('div') or a_link
                item_box = a_link.find_parent(class_=re.compile(r'theItem|group/item')) or (card.find_parent('div') if card else None)
                thumb_url = None
                if item_box:
                    thumb_img = item_box.find('img', class_=re.compile(r'grid-images_box-img|theImage'))
                    if thumb_img:
                        raw_src = thumb_img.get('data-src') or thumb_img.get('src')
                        if raw_src and not raw_src.endswith('.svg'):
                            thumb_url = urljoin(f"https://{effective_domain}", raw_src)
                title = ""
                name_elem = card.find(class_=re.compile(r'(text-subs|theName|truncate|font-semibold)'))
                if name_elem:
                    title = name_elem.get_text(strip=True)
                if not title:
                    title = a_link.get('title') or card.get('title') or a_link.get_text(strip=True)
                if not title or title.lower() in ["download", "view", "play"]:
                    title = unquote(slug)

                if item_type == 'v' and not Path(title).suffix:
                    title += ".mp4"

                full_url = urljoin(f"https://{effective_domain}", href)
                all_items.append({
                    "id": slug,
                    "service": "bunkr",
                    "bunkr_f_url": full_url,
                    "name": sanitize(title),
                    "thumbnail": thumb_url,
                    "poster": thumb_url,
                    "file": {
                        "path": href,
                        "name": sanitize(title)
                    }
                })

            # Strategy B: Legacy div.theItem layout
            if items_found == 0:
                for item_div in page_soup.find_all('div', class_='theItem'):
                    a_link = item_div.find('a', href=re.compile(r'^/(?:v|f|d|i)/'))
                    if not a_link:
                        continue
                    href = a_link['href']
                    slug = href.split('/')[-1]
                    if slug in seen_slugs:
                        continue
                    seen_slugs.add(slug)
                    thumb_img = item_div.find('img')
                    thumb_url = None
                    if thumb_img:
                        raw_src = thumb_img.get('data-src') or thumb_img.get('src')
                        if raw_src and not raw_src.endswith('.svg'):
                            thumb_url = urljoin(f"https://{effective_domain}", raw_src)
                    name_elem = item_div.find(class_='theName')
                    title = name_elem.text.strip() if name_elem else item_div.get('title', '')
                    if not title:
                        title = unquote(slug)
                    all_items.append({
                        "id": slug,
                        "service": "bunkr",
                        "bunkr_f_url": urljoin(f"https://{effective_domain}", href),
                        "name": sanitize(title),
                        "thumbnail": thumb_url,
                        "poster": thumb_url,
                        "file": {
                            "path": href,
                            "name": sanitize(title)
                        }
                    })
                
    print(f"\n[OK] Fetched {len(all_items)} items from Bunkr album.")
    return all_items

async def fetch_single_post(domain: str, service: str, user_id: str, post_id: str) -> list[dict]:
    """Fetch a single post from the API."""
    url = f"https://{domain}/api/v1/{service}/user/{user_id}/post/{post_id}"
    referer = f"https://{domain}/{service}/user/{user_id}/post/{post_id}"
    headers = get_headers(domain, referer)
    try:
        async with httpx.AsyncClient(headers=headers, follow_redirects=True, timeout=30) as client:
            resp = await client.get(url)
            if resp.status_code == 404:
                return []
            resp.raise_for_status()
            content = resp.content
            if content.startswith(b'\x1f\x8b'):
                content = gzip.decompress(content)
            data = json.loads(content)
            if isinstance(data, dict):
                return [data]
            elif isinstance(data, list):
                return data
            return []
    except Exception as e:
        logger.error(f"Failed to fetch single post {post_id}: {e}")
        return []

def extract_viralchut_post_data(html: str, page_url: str) -> dict:
    """Extract metadata, direct CDN video URL, poster, and title from a Viralchut post page."""
    soup = BeautifulSoup(html, "html.parser")

    # Title
    title = ""
    h1 = soup.find("h1")
    if h1:
        title = h1.get_text(strip=True)
    if not title:
        og_title = soup.find("meta", property="og:title")
        if og_title:
            title = og_title.get("content", "").strip()
    if not title and soup.title:
        title = soup.title.get_text(strip=True).replace(" - Viralchut", "").strip()

    # Video Source
    video_url = None
    for v in soup.find_all("video"):
        for s in v.find_all("source"):
            src = s.get("src")
            if src:
                video_url = src
                break
        if not video_url and v.get("src"):
            video_url = v.get("src")
        if video_url:
            break

    # Check iframes if no direct video
    if not video_url:
        for ifr in soup.find_all("iframe"):
            src = ifr.get("src")
            if src and any(x in src.lower() for x in ["video", "embed", "player", "dood", "stream", "desibp"]):
                video_url = src
                break

    # Check script or regex fallback
    if not video_url:
        mp4_matches = re.findall(r'https?://[^\s\"\'<>]+\.(?:mp4|m3u8)[^\s\"\'<>]*', html)
        if mp4_matches:
            video_url = mp4_matches[0]

    # Normalize video_url if domain has trailing dot e.g. cdn.desibp.cam./
    if video_url:
        video_url = re.sub(r'(https?://[^/]+)\./', r'\1/', video_url)

    # Poster / Thumb
    poster = None
    video_tag = soup.find("video")
    if video_tag and video_tag.get("poster"):
        poster = video_tag.get("poster")
    if not poster:
        og_img = soup.find("meta", property="og:image")
        if og_img:
            poster = og_img.get("content")

    # Post ID
    post_id = None
    body = soup.find("body")
    if body and body.get("class"):
        for cls in body.get("class"):
            m = re.match(r"postid-(\d+)", cls)
            if m:
                post_id = m.group(1)
                break
    if not post_id:
        m = re.search(r"['\"]post_id['\"]\s*:\s*['\"]?(\d+)", html) or re.search(r"data-post-id=['\"](\d+)['\"]", html)
        if m:
            post_id = m.group(1)
    if not post_id:
        slug = urlparse(page_url).path.strip("/").split("/")[-1]
        post_id = slug or "unk"

    # Description
    description = ""
    for p in soup.find_all("p", class_=re.compile(r"wp-block-paragraph|description|entry-content")):
        t = p.get_text(strip=True)
        if t and len(t) > len(description):
            description = t
    if not description:
        og_desc = soup.find("meta", property="og:description")
        if og_desc:
            description = og_desc.get("content", "").strip()

    # Filename
    filename = ""
    if video_url:
        filename = unquote(Path(urlparse(video_url).path).name)
    if not filename or filename in ["video.mp4", "player.mp4"]:
        filename = f"{title}.mp4" if title else f"viralchut_{post_id}.mp4"

    return {
        "id": post_id,
        "title": title,
        "url": video_url,
        "poster": poster,
        "description": description,
        "filename": filename
    }

async def fetch_viralchut_post(domain: str, post_id: str, client: httpx.AsyncClient = None) -> list[dict]:
    """Fetch and parse a single Viralchut post page into standard post item format."""
    url = f"https://{domain}/{post_id}/" if not post_id.startswith("http") else post_id
    headers = get_headers(domain, f"https://{domain}/")
    close_client = False
    if client is None:
        client = httpx.AsyncClient(headers=headers, follow_redirects=True, timeout=30)
        close_client = True
    try:
        resp = await client.get(url)
        if resp.status_code == 404:
            return []
        resp.raise_for_status()
        data = extract_viralchut_post_data(resp.text, url)
        if not data.get("url"):
            return []
        return [{
            "id": data["id"],
            "service": "viralchut",
            "name": sanitize(data["filename"]),
            "title": data["title"],
            "content": data["description"][:300],
            "url": data["url"],
            "viralchut_url": url,
            "thumbnail": data["poster"],
            "poster": data["poster"],
            "file": {
                "path": data["url"],
                "name": sanitize(data["filename"])
            }
        }]
    except Exception as e:
        logger.error(f"Failed to fetch Viralchut post {post_id}: {e}")
        return []
    finally:
        if close_client:
            await client.aclose()

async def fetch_viralchut_listing(domain: str, target: str, page_range: tuple[int, int] | None = None, client: httpx.AsyncClient = None) -> list[dict]:
    """Fetch video items across pages from a Viralchut category, tag, search, or home listing."""
    all_items = []
    headers = get_headers(domain, f"https://{domain}/")
    close_client = False
    if client is None:
        client = httpx.AsyncClient(headers=headers, follow_redirects=True, timeout=30)
        close_client = True

    try:
        def get_page_url(p: int) -> str:
            if target.startswith("category/"):
                cat = target.split("/", 1)[1]
                return f"https://{domain}/category/{cat}/page/{p}/" if p > 1 else f"https://{domain}/category/{cat}/"
            elif target.startswith("tag/"):
                tag = target.split("/", 1)[1]
                return f"https://{domain}/tag/{tag}/page/{p}/" if p > 1 else f"https://{domain}/tag/{tag}/"
            elif target.startswith("search/"):
                q = target.split("/", 1)[1]
                return f"https://{domain}/page/{p}/?s={quote(q)}" if p > 1 else f"https://{domain}/?s={quote(q)}"
            else:
                return f"https://{domain}/page/{p}/" if p > 1 else f"https://{domain}/"

        url_p1 = get_page_url(1)
        resp_p1 = await client.get(url_p1)
        resp_p1.raise_for_status()
        soup_p1 = BeautifulSoup(resp_p1.text, "html.parser")

        # Determine max_page from pagination element
        max_page = 1
        pagination = soup_p1.find(class_=re.compile(r"pagination|nav-links|page-numbers"))
        if pagination:
            nums = [int(x) for x in re.findall(r'\b\d+\b', pagination.text)]
            if nums:
                max_page = max(nums)

        start_p = 1
        end_p = max_page
        if page_range:
            start_p, end_p = page_range
            end_p = min(end_p, max_page)

        seen_links = set()
        for p in range(start_p, end_p + 1):
            if p == 1:
                soup = soup_p1
            else:
                p_url = get_page_url(p)
                p_resp = await client.get(p_url)
                if p_resp.status_code != 200:
                    break
                soup = BeautifulSoup(p_resp.text, "html.parser")

            cards = soup.find_all(class_="video-block")
            if not cards:
                cards = soup.find_all("div", class_=lambda c: c and "video-block" in c)

            for card in cards:
                a_info = card.find("a", class_="infos") or card.find("a", class_="thumb") or card.find("a", href=True)
                if not a_info or not a_info.get("href"):
                    continue
                href = a_info["href"]
                if href in seen_links:
                    continue
                seen_links.add(href)

                card_id = card.get("data-post-id") or urlparse(href).path.strip("/").split("/")[-1]
                title_elem = card.find(class_="title")
                title = title_elem.get_text(strip=True) if title_elem else (a_info.get("title") or card_id)
                img = card.find("img")
                thumb = img.get("data-src") or img.get("src") if img else None

                all_items.append({
                    "id": str(card_id),
                    "service": "viralchut",
                    "name": sanitize(title) + ".mp4",
                    "title": title,
                    "url": href,
                    "viralchut_url": href,
                    "thumbnail": thumb,
                    "poster": thumb,
                    "file": {
                        "path": href,
                        "name": sanitize(title) + ".mp4"
                    }
                })
        print(f"\n[OK] Fetched {len(all_items)} items from Viralchut.")
        return all_items
    except Exception as e:
        logger.error(f"Error scraping Viralchut listing for {target}: {e}")
        return all_items
    finally:
        if close_client:
            await client.aclose()

async def resolve_viralchut_direct_url(page_url: str, headers: dict = None, client: httpx.AsyncClient = None) -> tuple[str, str, dict]:
    """Resolve a Viralchut post page URL to the direct CDN video URL and filename."""
    clean = page_url.split("?")[0].lower()
    if any(clean.endswith(ext) for ext in VIDEO_EXTENSIONS) and "viralchut.com" not in clean:
        filename = unquote(Path(urlparse(page_url).path).name)
        return page_url, sanitize(filename), {}

    close_client = False
    if client is None:
        if headers is None:
            headers = get_headers("viralchut.com", "https://viralchut.com/")
        client = httpx.AsyncClient(headers=headers, follow_redirects=True, timeout=30)
        close_client = True
    try:
        resp = await client.get(page_url)
        resp.raise_for_status()
        data = extract_viralchut_post_data(resp.text, page_url)
        direct_url = data.get("url")
        filename = data.get("filename") or "video.mp4"
        return direct_url, sanitize(filename), data
    finally:
        if close_client:
            await client.aclose()

def extract_uxseries_post_data(html: str, page_url: str) -> dict:
    """Extract metadata, direct CDN video URL, poster, and title from a UXSeries episode page."""
    soup = BeautifulSoup(html, "html.parser")

    # 1. Title
    title = ""
    og_title = soup.find("meta", property="og:title")
    if og_title and og_title.get("content"):
        title = og_title["content"].strip()
    if not title:
        h1 = soup.find("h1")
        if h1:
            title = h1.get_text(strip=True)
    if not title and soup.title:
        title = soup.title.get_text(strip=True)

    # Clean UXSeries suffixes
    title = re.sub(r"\s*-\s*UXSeries.*$", "", title, flags=re.I).strip()
    title = re.sub(r"\s*Watch Now.*$", "", title, flags=re.I).strip()

    # 2. JSON-LD VideoObject Schema
    schema_data = {}
    for s in soup.find_all("script", type="application/ld+json"):
        try:
            j = json.loads(s.string)
            graph = j.get("@graph", [j]) if isinstance(j, dict) else []
            for item in graph:
                if isinstance(item, dict) and item.get("@type") == "VideoObject":
                    schema_data = item
                    break
            if schema_data:
                break
        except Exception:
            pass

    # 3. Direct CDN Video URL
    video_url = None
    facade = soup.find(attrs={"data-video-src": True})
    if facade and facade.get("data-video-src"):
        video_url = facade["data-video-src"]

    if not video_url and schema_data:
        video_url = schema_data.get("contentUrl") or schema_data.get("embedUrl")

    if not video_url:
        for v in soup.find_all("video"):
            for src_tag in v.find_all("source"):
                if src_tag.get("src"):
                    video_url = src_tag["src"]
                    break
            if not video_url and v.get("src"):
                video_url = v["src"]
            if video_url:
                break

    if not video_url:
        for a in soup.find_all("a", href=True):
            href = a["href"]
            if any(href.lower().endswith(ext) for ext in VIDEO_EXTENSIONS):
                video_url = href
                break
            if "cdn.azmaal.com" in href:
                video_url = href
                break

    # 4. Poster / Thumbnail
    poster = None
    if schema_data.get("thumbnailUrl"):
        poster = schema_data["thumbnailUrl"]
    if not poster:
        poster_img = soup.find(class_=re.compile(r"sv-ep-player-poster-img|sv-vcard-thumb-img"))
        if poster_img:
            poster = poster_img.get("src") or poster_img.get("data-src")
    if not poster:
        og_img = soup.find("meta", property="og:image")
        if og_img:
            poster = og_img.get("content")

    # 5. Actors / Cast
    actors = []
    if schema_data.get("actor"):
        for act in schema_data["actor"]:
            if isinstance(act, dict) and act.get("name"):
                actors.append(act["name"])
            elif isinstance(act, str):
                actors.append(act)
    if not actors:
        for a in soup.find_all("a", href=re.compile(r"/actress/")):
            name = a.get_text(strip=True)
            if name and name not in actors and name.lower() not in ["actress", "actresses"]:
                actors.append(name)

    # 6. Description
    description = ""
    if schema_data.get("description"):
        description = schema_data["description"]
    if not description:
        for p in soup.find_all("p", class_=re.compile(r"entry-content|description|wp-block-paragraph")):
            t = p.get_text(strip=True)
            if t and len(t) > len(description):
                description = t

    # 7. Post ID
    post_id = None
    body = soup.find("body")
    if body and body.get("class"):
        for cls in body.get("class"):
            m = re.match(r"postid-(\d+)", cls)
            if m:
                post_id = m.group(1)
                break
    if not post_id:
        slug = urlparse(page_url).path.strip("/").split("/")[-1]
        post_id = slug or "unk"

    # 8. Filename
    filename = ""
    if video_url:
        filename = unquote(Path(urlparse(video_url).path).name)
    if not filename or filename in ["video.mp4", "player.mp4"]:
        filename = f"{title}.mp4" if title else f"uxseries_{post_id}.mp4"

    return {
        "id": post_id,
        "title": title,
        "url": video_url,
        "poster": poster,
        "thumbnail": poster,
        "description": description,
        "filename": filename,
        "actors": actors
    }

async def fetch_uxseries_post(domain: str, post_id: str, client: httpx.AsyncClient = None) -> list[dict]:
    """Fetch and parse a single UXSeries episode page into standard post item format."""
    if post_id.startswith("http"):
        url = post_id
    elif post_id.startswith("episode/"):
        url = f"https://{domain}/{post_id}/"
    else:
        url = f"https://{domain}/episode/{post_id}/"
    headers = get_headers(domain, f"https://{domain}/")
    close_client = False
    if client is None:
        client = httpx.AsyncClient(headers=headers, follow_redirects=True, timeout=30)
        close_client = True
    try:
        resp = await client.get(url)
        if resp.status_code == 404:
            return []
        resp.raise_for_status()
        data = extract_uxseries_post_data(resp.text, url)
        if not data.get("url"):
            return []
        return [{
            "id": data["id"],
            "service": "uxseries",
            "name": sanitize(data["filename"]),
            "title": data["title"],
            "content": data["description"][:300],
            "url": data["url"],
            "uxseries_url": url,
            "thumbnail": data["poster"],
            "poster": data["poster"],
            "actors": data.get("actors", []),
            "user": (data.get("actors") and data["actors"][0]) or "uxseries",
            "file": {
                "path": data["url"],
                "name": sanitize(data["filename"])
            }
        }]
    except Exception as e:
        logger.error(f"Failed to fetch UXSeries episode {post_id}: {e}")
        return []
    finally:
        if close_client:
            await client.aclose()

async def fetch_uxseries_listing(domain: str, target: str, page_range: tuple[int, int] | None = None, client: httpx.AsyncClient = None) -> list[dict]:
    """Fetch video items across pages from a UXSeries actress, series, platform, tag, or catalog listing."""
    all_items = []
    headers = get_headers(domain, f"https://{domain}/")
    close_client = False
    if client is None:
        client = httpx.AsyncClient(headers=headers, follow_redirects=True, timeout=30)
        close_client = True

    try:
        def get_page_url(p: int) -> str:
            clean_tgt = target.strip("/")
            if clean_tgt in ("latest", "", "home"):
                return f"https://{domain}/page/{p}/" if p > 1 else f"https://{domain}/"
            elif clean_tgt in ("episodes", "popular", "series", "actress", "platform", "tags"):
                return f"https://{domain}/{clean_tgt}/page/{p}/" if p > 1 else f"https://{domain}/{clean_tgt}/"
            else:
                return f"https://{domain}/{clean_tgt}/page/{p}/" if p > 1 else f"https://{domain}/{clean_tgt}/"

        url_p1 = get_page_url(1)
        resp_p1 = await client.get(url_p1)
        if resp_p1.status_code == 404:
            return []
        resp_p1.raise_for_status()
        soup_p1 = BeautifulSoup(resp_p1.text, "html.parser")

        # Determine max_page from pagination
        max_page = 1
        pagination = soup_p1.find(class_=re.compile(r"sv-pages|page-numbers|pagination"))
        if pagination:
            nums = [int(x) for x in re.findall(r'/page/(\d+)/', str(pagination))]
            nums += [int(x.get_text(strip=True)) for x in pagination.find_all(class_=re.compile(r"page-numbers")) if x.get_text(strip=True).isdigit()]
            if nums:
                max_page = max(nums)

        start_p = 1
        end_p = max_page
        if page_range:
            start_p, end_p = page_range
            end_p = min(end_p, max_page)

        creator_name = target.split("/")[-1].replace("-", " ").title() if "/" in target else target.replace("-", " ").title()

        seen_links = set()
        for p in range(start_p, end_p + 1):
            if p == 1:
                soup = soup_p1
            else:
                p_url = get_page_url(p)
                p_resp = await client.get(p_url)
                if p_resp.status_code != 200:
                    break
                soup = BeautifulSoup(p_resp.text, "html.parser")

            cards = soup.find_all("article", class_=re.compile(r"sv-vcard|episode|post"))
            if not cards:
                cards = soup.find_all("article")

            for card in cards:
                a_link = card.find("a", href=re.compile(r"/episode/[^/?#]+")) or card.find("a", class_=re.compile(r"sv-vcard-link|body-link")) or card.find("a", href=True)
                if not a_link or not a_link.get("href"):
                    continue
                href = a_link["href"]
                if "/episode/" not in href or href in seen_links:
                    continue
                seen_links.add(href)

                fav_btn = card.find("button", attrs={"data-fav-id": True})
                card_id = fav_btn["data-fav-id"] if fav_btn else urlparse(href).path.strip("/").split("/")[-1]

                title_elem = card.find(class_=re.compile(r"title|sv-vcard-title")) or card.find("h3") or card.find("h2")
                title = title_elem.get_text(strip=True) if title_elem else a_link.get("aria-label", "") or card_id
                title = re.sub(r"\s*-\s*UXSeries.*$", "", title, flags=re.I).strip()
                title = re.sub(r"\s*Watch Now.*$", "", title, flags=re.I).strip()

                img = card.find("img")
                thumb = img.get("src") or img.get("data-src") if img else None

                dur_elem = card.find(class_=re.compile(r"dur|duration"))
                dur_raw = dur_elem.get_text(strip=True) if dur_elem else ""
                dur_text = dur_raw.split("•")[0].split("·")[0].strip()

                plat_elem = card.find(class_=re.compile(r"plat|platform"))
                plat_text = plat_elem.get_text(strip=True) if plat_elem else ""

                all_items.append({
                    "id": str(card_id),
                    "service": "uxseries",
                    "name": sanitize(title) + ".mp4",
                    "title": title,
                    "url": href,
                    "uxseries_url": href,
                    "thumbnail": thumb,
                    "poster": thumb,
                    "duration": dur_text,
                    "platform": plat_text,
                    "user": creator_name,
                    "file": {
                        "path": href,
                        "name": sanitize(title) + ".mp4"
                    }
                })

        print(f"\n[OK] Fetched {len(all_items)} episodes from UXSeries ({target}, pages {start_p}-{end_p}).")
        return all_items
    except Exception as e:
        logger.error(f"Error scraping UXSeries listing for {target}: {e}")
        return all_items
    finally:
        if close_client:
            await client.aclose()

async def resolve_uxseries_direct_url(page_url: str, headers: dict = None, client: httpx.AsyncClient = None) -> tuple[str, str, dict]:
    """Resolve a UXSeries episode page URL to the direct CDN video URL and filename."""
    clean = page_url.split("?")[0].lower()
    if any(clean.endswith(ext) for ext in VIDEO_EXTENSIONS) and "uxseries.co" not in clean:
        filename = unquote(Path(urlparse(page_url).path).name)
        return page_url, sanitize(filename), {}

    close_client = False
    if client is None:
        if headers is None:
            headers = get_headers("uxseries.co", "https://uxseries.co/")
        client = httpx.AsyncClient(headers=headers, follow_redirects=True, timeout=30)
        close_client = True
    try:
        resp = await client.get(page_url)
        resp.raise_for_status()
        data = extract_uxseries_post_data(resp.text, page_url)
        direct_url = data.get("url") or page_url
        filename = data.get("filename") or "video.mp4"
        return direct_url, sanitize(filename), data
    except Exception as e:
        logger.error(f"Failed to resolve UXSeries episode {page_url}: {e}")
        return page_url, "video.mp4", {}
    finally:
        if close_client:
            await client.aclose()

def extract_hdmaal_post_data(html: str, page_url: str) -> dict:
    """Extract metadata, direct CDN video URL, poster, and title from an HDMaal post page."""
    soup = BeautifulSoup(html, "html.parser")

    # 1. JSON-LD VideoObject Schema
    schema_data = {}
    for s in soup.find_all("script", type=re.compile(r"ld\+json", re.I)):
        try:
            j = json.loads(s.string)
            graph = j.get("@graph", [j]) if isinstance(j, dict) else (j if isinstance(j, list) else [])
            for item in graph:
                if isinstance(item, dict) and item.get("@type") == "VideoObject":
                    schema_data = item
                    break
            if schema_data:
                break
        except Exception:
            pass

    # 2. Title
    title = ""
    if schema_data.get("name"):
        title = schema_data["name"].strip()
    if not title:
        og_title = soup.find("meta", property="og:title")
        if og_title and og_title.get("content"):
            title = og_title["content"].strip()
    if not title:
        h1 = soup.find("h1")
        if h1:
            title = h1.get_text(strip=True)
    if not title and soup.title:
        title = soup.title.get_text(strip=True)

    title = re.sub(r"^(VOOVI|ULLU|PrimePlay|Kooku):\s*(?:Watch\s+)?", "", title, flags=re.I).strip()
    title = re.sub(r"\s*-\s*HDMaal.*$", "", title, flags=re.I).strip()
    title = re.sub(r"\s*Watch\s+Now.*$", "", title, flags=re.I).strip()

    # 3. Direct CDN Video URL
    video_url = None
    if schema_data.get("contentUrl") or schema_data.get("embedUrl"):
        video_url = schema_data.get("contentUrl") or schema_data.get("embedUrl")

    if not video_url:
        for v in soup.find_all("video"):
            for src_tag in v.find_all("source"):
                if src_tag.get("src"):
                    video_url = src_tag["src"]
                    break
            if not video_url and v.get("src"):
                video_url = v["src"]
            if video_url:
                break

    if not video_url:
        for a in soup.find_all("a", href=True):
            href = a["href"]
            if any(href.lower().endswith(ext) for ext in VIDEO_EXTENSIONS):
                video_url = href
                break
            if any(k in href for k in ["video.maalcdn.com", "cdn.pmaal.com", "cdn.azmaal.com"]):
                video_url = href
                break

    # Fix broken video.maalcdn.com domain by routing to active cdn.azmaal.com mirror
    if video_url and "video.maalcdn.com" in video_url:
        video_url = video_url.replace("video.maalcdn.com", "cdn.azmaal.com")
    elif video_url and "maalcdn.com" in video_url and not video_url.startswith("https://cdn.azmaal.com"):
        video_url = re.sub(r"https?://[^/]*maalcdn\.com", "https://cdn.azmaal.com", video_url)

    # 4. Poster / Thumbnail
    poster = None
    if schema_data.get("thumbnailUrl"):
        poster = schema_data["thumbnailUrl"]
    if not poster:
        v_tag = soup.find("video")
        if v_tag and v_tag.get("poster"):
            poster = v_tag["poster"]
    if not poster:
        og_img = soup.find("meta", property="og:image")
        if og_img:
            poster = og_img.get("content")

    # 5. Actors
    actors = []
    if schema_data.get("actor"):
        for act in schema_data["actor"]:
            if isinstance(act, dict) and act.get("name"):
                actors.append(act["name"])
            elif isinstance(act, str):
                actors.append(act)
    if not actors:
        for a in soup.find_all("a", href=re.compile(r"/model/")):
            name = a.get_text(strip=True)
            if name and name not in actors and name.lower() not in ["model", "models"]:
                actors.append(name)

    # 6. Description
    description = ""
    if schema_data.get("description"):
        description = schema_data["description"]
    if not description:
        og_desc = soup.find("meta", property="og:description")
        if og_desc:
            description = og_desc.get("content", "").strip()

    # 7. Post ID
    slug = urlparse(page_url).path.strip("/").split("/")[-1]
    post_id = slug or "unk"

    # 8. Filename
    filename = ""
    if video_url:
        filename = unquote(Path(urlparse(video_url).path).name)
    if not filename or filename in ["video.mp4", "player.mp4"]:
        filename = f"{title}.mp4" if title else f"hdmaal_{post_id}.mp4"

    return {
        "id": post_id,
        "title": title,
        "url": video_url,
        "poster": poster,
        "thumbnail": poster,
        "description": description,
        "filename": filename,
        "actors": actors
    }

async def fetch_hdmaal_post(domain: str, post_id: str, client: httpx.AsyncClient = None) -> list[dict]:
    """Fetch and parse a single HDMaal post page into standard post item format."""
    url = f"https://{domain}/{post_id}/" if not post_id.startswith("http") else post_id
    headers = get_headers(domain, f"https://{domain}/")
    close_client = False
    if client is None:
        client = httpx.AsyncClient(headers=headers, follow_redirects=True, timeout=30)
        close_client = True
    try:
        resp = await client.get(url)
        if resp.status_code == 404:
            return []
        resp.raise_for_status()
        data = extract_hdmaal_post_data(resp.text, url)
        if not data.get("url"):
            return []
        return [{
            "id": data["id"],
            "service": "hdmaal",
            "name": sanitize(data["filename"]),
            "title": data["title"],
            "content": data["description"][:300],
            "url": data["url"],
            "hdmaal_url": url,
            "thumbnail": data["poster"],
            "poster": data["poster"],
            "actors": data.get("actors", []),
            "user": (data.get("actors") and data["actors"][0]) or "hdmaal",
            "file": {
                "path": data["url"],
                "name": sanitize(data["filename"])
            }
        }]
    except Exception as e:
        logger.error(f"Failed to fetch HDMaal post {post_id}: {e}")
        return []
    finally:
        if close_client:
            await client.aclose()

async def fetch_hdmaal_listing(domain: str, target: str, page_range: tuple[int, int] | None = None, client: httpx.AsyncClient = None) -> list[dict]:
    """Fetch video items across pages from HDMaal model, OTT, topic, web-series, or latest listing."""
    all_items = []
    headers = get_headers(domain, f"https://{domain}/")
    close_client = False
    if client is None:
        client = httpx.AsyncClient(headers=headers, follow_redirects=True, timeout=30)
        close_client = True

    try:
        def get_page_url(p: int) -> str:
            clean_tgt = target.strip("/")
            if clean_tgt in ("latest", "", "home"):
                return f"https://{domain}/page/{p}/" if p > 1 else f"https://{domain}/"
            else:
                return f"https://{domain}/{clean_tgt}/page/{p}/" if p > 1 else f"https://{domain}/{clean_tgt}/"

        start_p = 1
        end_p = 50
        if page_range:
            start_p, end_p = page_range

        creator_name = target.split("/")[-1].replace("-", " ").title() if "/" in target else target.replace("-", " ").title()

        seen_links = set()
        for p in range(start_p, end_p + 1):
            p_url = get_page_url(p)
            p_resp = await client.get(p_url)
            if p_resp.status_code != 200:
                break
            soup = BeautifulSoup(p_resp.text, "html.parser")

            cards = soup.find_all("a", class_="video")
            if not cards:
                cards = [a for a in soup.find_all("a", href=True) if a.get("title") and "hdmaal.movie" in a["href"] and not any(x in a["href"] for x in ["/model/", "/category/", "/tag/", "/ott/", "/topic/", "/author/", "/page/"])]

            if not cards:
                break

            for card in cards:
                href = card.get("href")
                if not href or href in seen_links:
                    continue
                seen_links.add(href)

                slug = urlparse(href).path.strip("/").split("/")[-1]
                title = card.get("title") or (card.find(class_="vtitle") and card.find(class_="vtitle").get_text(strip=True)) or slug.replace("-", " ").title()
                title = re.sub(r"^(VOOVI|ULLU|PrimePlay|Kooku):\s*(?:Watch\s+)?", "", title, flags=re.I).strip()
                title = re.sub(r"\s*-\s*HDMaal.*$", "", title, flags=re.I).strip()

                style = card.get("style", "")
                m = re.search(r"url\(['\"]?([^'\"]+)['\"]?\)", style)
                thumb = m.group(1) if m else None
                if not thumb:
                    img = card.find("img")
                    thumb = img.get("src") or img.get("data-src") if img else None

                dur_el = card.find(class_="time")
                dur_text = dur_el.get_text(strip=True) if dur_el else ""

                all_items.append({
                    "id": slug,
                    "service": "hdmaal",
                    "name": sanitize(title) + ".mp4",
                    "title": title,
                    "url": href,
                    "hdmaal_url": href,
                    "thumbnail": thumb,
                    "poster": thumb,
                    "duration": dur_text,
                    "user": creator_name,
                    "file": {
                        "path": href,
                        "name": sanitize(title) + ".mp4"
                    }
                })

            nav_prev = soup.find(class_=re.compile(r"nav-previous"))
            if not nav_prev or not nav_prev.find("a"):
                break

        print(f"\n[OK] Fetched {len(all_items)} videos from HDMaal ({target}, pages {start_p}-{end_p}).")
        return all_items
    except Exception as e:
        logger.error(f"Error scraping HDMaal listing for {target}: {e}")
        return all_items
    finally:
        if close_client:
            await client.aclose()

async def resolve_hdmaal_direct_url(page_url: str, headers: dict = None, client: httpx.AsyncClient = None) -> tuple[str, str, dict]:
    """Resolve an HDMaal post page URL to the direct CDN video URL and filename."""
    clean = page_url.split("?")[0].lower()
    if any(clean.endswith(ext) for ext in VIDEO_EXTENSIONS) and "hdmaal.movie" not in clean:
        filename = unquote(Path(urlparse(page_url).path).name)
        return page_url, sanitize(filename), {}

    close_client = False
    if client is None:
        if headers is None:
            headers = get_headers("hdmaal.movie", "https://hdmaal.movie/")
        client = httpx.AsyncClient(headers=headers, follow_redirects=True, timeout=30)
        close_client = True
    try:
        resp = await client.get(page_url)
        resp.raise_for_status()
        data = extract_hdmaal_post_data(resp.text, page_url)
        direct_url = data.get("url") or page_url
        filename = data.get("filename") or "video.mp4"
        return direct_url, sanitize(filename), data
    except Exception as e:
        logger.error(f"Failed to resolve HDMaal post {page_url}: {e}")
        return page_url, "video.mp4", {}
    finally:
        if close_client:
            await client.aclose()

# ── XMoviesForYou Extractor & Stream Resolution ───────────────────────────────

def extract_xmovies_post_data(html: str, page_url: str) -> dict:
    """Extract metadata, direct CDN video URL, poster, and title from an XMoviesForYou post page."""
    soup = BeautifulSoup(html, "html.parser")

    # 1. JSON-LD VideoObject / BlogPosting Schema
    schema_data = {}
    for s in soup.find_all("script", type=re.compile(r"ld\+json", re.I)):
        try:
            j = json.loads(s.string)
            graph = j.get("@graph", [j]) if isinstance(j, dict) else (j if isinstance(j, list) else [])
            for item in graph:
                if isinstance(item, dict) and item.get("@type") in ("VideoObject", "BlogPosting"):
                    schema_data = item
                    break
            if schema_data:
                break
        except Exception:
            pass

    # 2. Title
    title = ""
    if schema_data.get("name") or schema_data.get("headline"):
        title = (schema_data.get("name") or schema_data.get("headline")).strip()
    if not title:
        og_title = soup.find("meta", property="og:title")
        if og_title and og_title.get("content"):
            title = og_title["content"].strip()
    if not title:
        h1 = soup.find("h1")
        if h1:
            title = h1.get_text(strip=True)
    if not title and soup.title:
        title = soup.title.get_text(strip=True)

    title = re.sub(r"\s*-\s*XMoviesForYou.*$", "", title, flags=re.I).strip()

    # 3. Poster / Thumbnail
    poster = None
    if schema_data.get("image") or schema_data.get("thumbnailUrl"):
        poster = schema_data.get("image") or schema_data.get("thumbnailUrl")
    if not poster:
        og_img = soup.find("meta", property="og:image")
        if og_img and og_img.get("content"):
            poster = og_img["content"].strip()
    if not poster:
        v_tag = soup.find("video")
        if v_tag and v_tag.get("poster"):
            poster = v_tag["poster"]

    # 4. Taxonomy: Studios, Actors, Categories, Tags
    studios = [a.get_text(strip=True).replace("movie_creation", "").strip() for a in soup.find_all("a", href=re.compile(r"^/studio/"))]
    actors = [a.get_text(strip=True).replace("person", "").strip() for a in soup.find_all("a", href=re.compile(r"^/pornstar/"))]
    categories = [a.get_text(strip=True).replace("category", "").strip() for a in soup.find_all("a", href=re.compile(r"^/category/"))]
    tags = [a.get_text(strip=True).lstrip("#").strip() for a in soup.find_all("a", href=re.compile(r"^/tag/"))]

    # 5. External mirrors (Streamtape, Mixdrop, Doodstream, etc.)
    mirrors = {}
    for a in soup.find_all("a", href=True):
        txt = a.get_text(strip=True).replace("download", "").strip()
        href = a["href"]
        if any(k in txt.upper() for k in ["STREAMTAPE", "MIXDROP", "DOODSTREAM", "PLAYMOGO"]):
            mirrors[txt] = href

    # 6. Stream videoId and target
    vid_match = re.search(r"const\s+videoId\s*=\s*['\"]([^'\"]+)['\"]", html)
    target_match = re.search(r"const\s+target\s*=\s*['\"]([^'\"]+)['\"]", html)
    video_id = vid_match.group(1) if vid_match else None
    target = target_match.group(1) if target_match else "dedi_1"

    slug = urlparse(page_url).path.strip("/").split("/")[-1]
    filename = f"{title}.mp4" if title else f"xmovies_{slug}.mp4"

    return {
        "id": slug,
        "title": title or slug,
        "filename": filename,
        "description": schema_data.get("description", ""),
        "poster": poster,
        "thumbnail": poster,
        "video_id": video_id,
        "target": target,
        "studios": studios,
        "studio": studios[0] if studios else None,
        "actors": actors,
        "categories": categories,
        "tags": tags,
        "mirrors": mirrors,
        "date": schema_data.get("uploadDate") or schema_data.get("datePublished", "")
    }

async def fetch_xmovies_post(domain: str, post_id: str, client: httpx.AsyncClient = None) -> list[dict]:
    """Fetch and parse a single XMoviesForYou post page, resolving stream URL via its stream API."""
    url = f"https://{domain}/{post_id}" if not post_id.startswith("http") else post_id
    headers = get_headers(domain, f"https://{domain}/")
    close_client = False
    if client is None:
        client = httpx.AsyncClient(headers=headers, follow_redirects=True, timeout=30)
        close_client = True
    try:
        resp = await client.get(url)
        if resp.status_code == 404:
            return []
        resp.raise_for_status()
        data = extract_xmovies_post_data(resp.text, url)
        
        # Query stream API for direct m3u8
        direct_stream_url = None
        if data.get("video_id"):
            vid_id = data["video_id"]
            tgt = data.get("target") or "dedi_1"
            api_url = f"https://{domain}/api/stream/{vid_id}?target={tgt}"
            try:
                s_resp = await client.get(api_url, headers={"Referer": url, "Accept": "application/json"})
                if s_resp.status_code == 200:
                    api_json = s_resp.json()
                    direct_stream_url = api_json.get("url")
            except Exception as se:
                logger.warning(f"Failed to query stream API for {url}: {se}")

        final_url = direct_stream_url or url
        return [{
            "id": data["id"],
            "service": "xmoviesforyou",
            "name": sanitize(data["filename"]),
            "title": data["title"],
            "content": data["description"][:300],
            "url": final_url,
            "xmovies_url": url,
            "direct_stream_url": direct_stream_url,
            "thumbnail": data["poster"],
            "poster": data["poster"],
            "actors": data.get("actors", []),
            "studio": data.get("studio"),
            "user": data.get("studio") or (data.get("actors") and data["actors"][0]) or "xmoviesforyou",
            "categories": data.get("categories", []),
            "tags": data.get("tags", []),
            "mirrors": data.get("mirrors", {}),
            "date": data.get("date", ""),
            "file": {
                "path": final_url,
                "name": sanitize(data["filename"])
            }
        }]
    except Exception as e:
        logger.error(f"Failed to fetch XMovies post {post_id}: {e}")
        return []
    finally:
        if close_client:
            await client.aclose()

async def fetch_xmovies_listing(domain: str, target: str, page_range: tuple[int, int] | None = None, client: httpx.AsyncClient = None) -> list[dict]:
    """Fetch video items across pages from XMoviesForYou category, tag, studio, pornstar, page, or browse listing."""
    all_items = []
    headers = get_headers(domain, f"https://{domain}/")
    close_client = False
    if client is None:
        client = httpx.AsyncClient(headers=headers, follow_redirects=True, timeout=30)
        close_client = True

    try:
        clean_tgt = target.strip("/")
        
        # Determine base path and starting page
        page_num_in_target = None
        m_page = re.match(r"^page/(\d+)", clean_tgt)
        if m_page:
            page_num_in_target = int(m_page.group(1))
            base_path = ""
        else:
            base_path = clean_tgt if clean_tgt not in ("browse", "latest", "home", "") else ""

        def get_page_url(p: int) -> str:
            if not base_path:
                return f"https://{domain}/page/{p}" if p > 1 else f"https://{domain}/"
            else:
                sep = "&" if "?" in base_path else "?"
                return f"https://{domain}/{base_path}{sep}page={p}" if p > 1 else f"https://{domain}/{base_path}"

        start_p = page_num_in_target if page_num_in_target is not None else 1
        end_p = page_num_in_target if page_num_in_target is not None else 50
        if page_range:
            start_p, end_p = page_range

        creator_name = clean_tgt.split("/")[-1].replace("-", " ").title() if "/" in clean_tgt else clean_tgt.replace("-", " ").title()

        seen_links = set()
        for p in range(start_p, end_p + 1):
            p_url = get_page_url(p)
            p_resp = await client.get(p_url)
            if p_resp.status_code != 200:
                break
            soup = BeautifulSoup(p_resp.text, "html.parser")

            cards = []
            for a in soup.find_all("a", href=True):
                href = a["href"]
                if not href.startswith("/") or href in ["/", "#", "#downloads"] or any(href.startswith(x) for x in [
                    "/page/", "/pages/", "/category/", "/categories/", "/tag/", "/tags/", "/pornstar/", "/pornstars/",
                    "/studio/", "/studios/", "/pictures", "/live", "/cdn-cgi", "/dist", "/most-viewed"
                ]):
                    continue
                h3 = a.find("h3")
                img = a.find("img")
                if h3 or img:
                    cards.append(a)

            if not cards:
                break

            for card in cards:
                href = card["href"]
                if href in seen_links:
                    continue
                seen_links.add(href)

                slug = href.strip("/").split("/")[-1]
                h3 = card.find("h3")
                img = card.find("img")
                title = h3.get_text(strip=True) if h3 else (img.get("alt", "").strip() if img else slug.replace("-", " ").title())
                title = re.sub(r"\s*-\s*XMoviesForYou.*$", "", title, flags=re.I).strip()

                thumb = img.get("src") if img else None
                studio_el = card.select_one("span.text-primary")
                studio = studio_el.get_text(strip=True) if studio_el else None

                all_items.append({
                    "id": slug,
                    "service": "xmoviesforyou",
                    "name": sanitize(title) + ".mp4",
                    "title": title,
                    "url": f"https://{domain}/{slug}",
                    "xmovies_url": f"https://{domain}/{slug}",
                    "thumbnail": thumb,
                    "poster": thumb,
                    "studio": studio,
                    "user": studio or creator_name,
                    "file": {
                        "path": f"https://{domain}/{slug}",
                        "name": sanitize(title) + ".mp4"
                    }
                })

            has_next = any("Next" in a.get_text(strip=True) or f"page={p+1}" in a["href"] or f"/page/{p+1}" in a["href"] for a in soup.find_all("a", href=True))
            if not has_next:
                break

        print(f"\n[OK] Fetched {len(all_items)} videos from XMoviesForYou ({target}, pages {start_p}-{end_p}).")
        return all_items
    except Exception as e:
        logger.error(f"Error scraping XMovies listing for {target}: {e}")
        return all_items
    finally:
        if close_client:
            await client.aclose()

async def resolve_xmovies_direct_url(page_url: str, headers: dict = None, client: httpx.AsyncClient = None) -> tuple[str, str, dict]:
    """Resolve an XMoviesForYou post page URL to the direct CDN m3u8 video URL and metadata."""
    clean = page_url.split("?")[0].lower()
    if any(clean.endswith(ext) for ext in VIDEO_EXTENSIONS) and "xmoviesforyou.com" not in clean:
        filename = unquote(Path(urlparse(page_url).path).name)
        return page_url, sanitize(filename), {}

    close_client = False
    if client is None:
        if headers is None:
            headers = get_headers("xmoviesforyou.com", "https://xmoviesforyou.com/")
        client = httpx.AsyncClient(headers=headers, follow_redirects=True, timeout=30)
        close_client = True
    try:
        resp = await client.get(page_url)
        resp.raise_for_status()
        data = extract_xmovies_post_data(resp.text, page_url)
        
        direct_stream_url = None
        if data.get("video_id"):
            vid_id = data["video_id"]
            tgt = data.get("target") or "dedi_1"
            api_url = f"https://xmoviesforyou.com/api/stream/{vid_id}?target={tgt}"
            try:
                s_resp = await client.get(api_url, headers={"Referer": page_url, "Accept": "application/json"})
                if s_resp.status_code == 200:
                    api_json = s_resp.json()
                    direct_stream_url = api_json.get("url")
            except Exception as se:
                logger.warning(f"Failed to query stream API in resolve_xmovies_direct_url: {se}")

        direct_url = direct_stream_url or page_url
        filename = data.get("filename") or "video.mp4"
        data["url"] = direct_url
        return direct_url, sanitize(filename), data
    except Exception as e:
        logger.error(f"Failed to resolve XMovies post {page_url}: {e}")
        return page_url, "video.mp4", {}
    finally:
        if close_client:
            await client.aclose()

def find_next_page_url(html: str, current_url: str, target_page_num: int) -> str | None:
    """Find the next page URL in HTML using pagination tags, rel='next', or URL pattern heuristics."""
    soup = BeautifulSoup(html, "html.parser")
    # 1. <link rel="next"> or <a rel="next">
    next_link = soup.find(["link", "a"], rel=lambda r: r and "next" in str(r).lower())
    if next_link and next_link.get("href"):
        return urljoin(current_url, next_link["href"])

    # 2. Pagination container
    pagination = soup.find(class_=re.compile(r"pagination|nav-links|page-numbers|pager", re.I))
    if pagination:
        for a in pagination.find_all("a", href=True):
            if a.get_text(strip=True) == str(target_page_num):
                return urljoin(current_url, a["href"])
        for a in pagination.find_all("a", href=True):
            txt = a.get_text(strip=True).lower()
            if any(k in txt for k in ["next", "»", "▶", ">"]):
                return urljoin(current_url, a["href"])

    # 3. Fallback URL pattern replacement
    parsed = urlparse(current_url)
    clean_path = parsed.path.rstrip("/")
    if re.search(r'/page/\d+', clean_path):
        new_path = re.sub(r'/page/\d+', f'/page/{target_page_num}', clean_path)
        return parsed._replace(path=new_path).geturl()
    elif "page=" in parsed.query:
        new_query = re.sub(r'page=\d+', f'page={target_page_num}', parsed.query)
        return parsed._replace(query=new_query).geturl()
    elif "p=" in parsed.query:
        new_query = re.sub(r'p=\d+', f'p={target_page_num}', parsed.query)
        return parsed._replace(query=new_query).geturl()
    else:
        new_path = f"{clean_path}/page/{target_page_num}/"
        return parsed._replace(path=new_path).geturl()

def crawl_html_for_videos(html: str, base_url: str) -> list[dict]:
    """Universal crawler that scans any webpage HTML and returns discovered video cards and media links."""
    soup = BeautifulSoup(html, "html.parser")
    parsed_base = urlparse(base_url)
    base_domain = parsed_base.netloc.lower()
    srv = base_domain.replace("www.", "").split(".")[0] or "web"

    discovered = []
    seen_urls = set()

    # 1. Direct <video> tags on the page itself
    for v in soup.find_all("video"):
        src = v.get("src")
        if not src:
            for s in v.find_all("source"):
                if s.get("src"):
                    src = s.get("src")
                    break
        if src:
            full_src = urljoin(base_url, src)
            if full_src not in seen_urls:
                seen_urls.add(full_src)
                poster = urljoin(base_url, v.get("poster", "")) if v.get("poster") else None
                title = v.get("title") or unquote(Path(urlparse(full_src).path).stem)
                discovered.append({
                    "id": str(len(discovered) + 1),
                    "title": sanitize(title),
                    "url": full_src,
                    "thumbnail": poster,
                    "poster": poster,
                    "name": sanitize(title) + ".mp4",
                    "service": srv,
                    "file": {"path": full_src, "name": sanitize(title) + ".mp4"}
                })

    # 2. Search for video card containers
    card_selectors = [
        "article",
        ".video-block", ".video-item", ".video-card", ".video_card", ".thumb-block",
        "[class*='video-item']", "[class*='video-card']", "[class*='video_item']",
        "[class*='thumb']", "[class*='card']"
    ]
    cards = []
    for sel in card_selectors:
        found = soup.select(sel)
        if 2 <= len(found) <= 200:
            cards = found
            break

    EXCLUDE_PATTERNS = re.compile(r'(login|register|signup|signin|contact|privacy|terms|about|faq|cart|checkout|#|javascript:)', re.I)
    VIDEO_HREF_PATTERNS = re.compile(r'(\.(mp4|m3u8|webm)|/video/|/watch|/v/|/post/|/clip/|/play/|/media/|/detail/|/item/)', re.I)

    if cards:
        for idx, card in enumerate(cards):
            a_tag = card.find("a", href=True)
            if not a_tag: continue
            href = a_tag["href"].strip()
            if EXCLUDE_PATTERNS.search(href): continue

            full_href = urljoin(base_url, href)
            if full_href in seen_urls or full_href == base_url: continue

            # Title
            title = ""
            title_elem = card.find(class_=re.compile(r'(title|name|heading|header)', re.I))
            if title_elem:
                title = title_elem.get_text(strip=True)
            if not title:
                title = a_tag.get("title") or a_tag.get_text(strip=True)
            img = card.find("img")
            if not title and img and img.get("alt"):
                title = img.get("alt").strip()
            if not title:
                title = unquote(urlparse(full_href).path.strip("/").split("/")[-1])

            # Thumbnail
            thumb = None
            if img:
                thumb = img.get("data-src") or img.get("data-original") or img.get("src")
                if thumb:
                    thumb = urljoin(base_url, thumb)

            seen_urls.add(full_href)
            discovered.append({
                "id": str(idx + 1),
                "title": sanitize(title),
                "url": full_href,
                "thumbnail": thumb,
                "poster": thumb,
                "name": sanitize(title) + ".mp4",
                "service": srv,
                "file": {"path": full_href, "name": sanitize(title) + ".mp4"}
            })

    # 3. Fallback: Scan all <a> links for video patterns
    if len(discovered) < 2:
        for a in soup.find_all("a", href=True):
            href = a["href"].strip()
            if EXCLUDE_PATTERNS.search(href): continue
            full_href = urljoin(base_url, href)
            if full_href in seen_urls or full_href == base_url: continue

            parsed_href = urlparse(full_href)
            if parsed_href.netloc.lower() != base_domain and not any(ext in full_href.lower() for ext in STREAM_EXTENSIONS):
                continue

            if VIDEO_HREF_PATTERNS.search(full_href) or a.find("img"):
                img = a.find("img")
                title = a.get("title") or a.get_text(strip=True) or (img.get("alt") if img else "")
                if not title:
                    title = unquote(parsed_href.path.strip("/").split("/")[-1])
                if len(title) < 3: continue

                thumb = (img.get("data-src") or img.get("src")) if img else None
                if thumb: thumb = urljoin(base_url, thumb)

                seen_urls.add(full_href)
                discovered.append({
                    "id": str(len(discovered) + 1),
                    "title": sanitize(title),
                    "url": full_href,
                    "thumbnail": thumb,
                    "poster": thumb,
                    "name": sanitize(title) + ".mp4",
                    "service": srv,
                    "file": {"path": full_href, "name": sanitize(title) + ".mp4"}
                })

    return discovered

async def extract_native_video(html: str, page_url: str) -> dict:
    """Extract single video metadata from raw HTML using DOM, JSON-LD, OpenGraph, JS configs, and regex."""
    soup = BeautifulSoup(html, "html.parser")
    # Title
    title = ""
    for meta_prop in ["og:title", "twitter:title"]:
        el = soup.find("meta", property=re.compile(f"^{meta_prop}$", re.I)) or soup.find("meta", attrs={"name": re.compile(f"^{meta_prop}$", re.I)})
        if el and el.get("content"):
            title = el["content"].strip()
            break
    if not title:
        h1 = soup.find("h1")
        if h1: title = h1.get_text(strip=True)
    if not title and soup.title:
        title = soup.title.get_text(strip=True)
    if title:
        title = re.sub(r"\s*[-|–]\s*(YouTube|Vimeo|Viralchut|Watch Video|Pornhub|XVIDEOS|SpankBang).*$", "", title, flags=re.I).strip()

    # Poster
    poster = ""
    for meta_prop in ["og:image", "og:image:secure_url", "twitter:image"]:
        el = soup.find("meta", property=re.compile(f"^{meta_prop}$", re.I)) or soup.find("meta", attrs={"name": re.compile(f"^{meta_prop}$", re.I)})
        if el and el.get("content"):
            poster = urljoin(page_url, el["content"].strip())
            break

    # Description
    description = ""
    for meta_prop in ["og:description", "description"]:
        el = soup.find("meta", property=re.compile(f"^{meta_prop}$", re.I)) or soup.find("meta", attrs={"name": re.compile(f"^{meta_prop}$", re.I)})
        if el and el.get("content"):
            description = el["content"].strip()
            break

    # JSON-LD
    video_url = ""
    for s in soup.find_all("script", type="application/ld+json"):
        try:
            txt = s.string or s.text or ""
            if not txt.strip(): continue
            data = json.loads(txt)
            items = data if isinstance(data, list) else [data]
            if isinstance(data, dict) and "@graph" in data:
                items.extend(data["@graph"])
            for item in items:
                if isinstance(item, dict) and ("video" in str(item.get("@type", "")).lower() or item.get("@type") == "VideoObject"):
                    if not title and item.get("name"): title = item["name"]
                    if not poster and item.get("thumbnailUrl"):
                        th = item["thumbnailUrl"]
                        poster = urljoin(page_url, th[0] if isinstance(th, list) else th)
                    c_url = item.get("contentUrl")
                    if c_url:
                        video_url = urljoin(page_url, c_url)
                        break
        except Exception:
            pass
        if video_url: break

    # HTML5 Video
    if not video_url:
        for v in soup.find_all("video"):
            if v.get("poster") and not poster:
                poster = urljoin(page_url, v["poster"])
            if v.get("src"):
                video_url = urljoin(page_url, v["src"])
                break
            for s in v.find_all("source"):
                if s.get("src"):
                    video_url = urljoin(page_url, s["src"])
                    break
            if video_url: break

    # OpenGraph Video
    if not video_url:
        for prop in ["og:video", "og:video:url", "og:video:secure_url", "twitter:player:stream"]:
            og_v = soup.find("meta", property=prop) or soup.find("meta", attrs={"name": prop})
            if og_v and og_v.get("content"):
                cand = urljoin(page_url, og_v["content"].strip())
                if is_direct_media_url(cand) or cand.startswith("http"):
                    video_url = cand
                    break

    # JS Player Configs (prefer tokenized KVS player URLs over untokenized get_file contentUrl)
    fallback_urls = []
    if not video_url or ("/get_file/" in video_url and "v-acctoken" not in video_url):
        kvs_candidates = []
        for s in soup.find_all("script"):
            txt = s.string or s.text or ""
            if len(txt) < 10: continue
            for km in re.finditer(r"video_(?:alt_)?url\d*\s*:\s*['\"](https?://[^'\"]+)['\"]", txt, re.I):
                cand = km.group(1).replace("\\/", "/")
                if "_preview.mp4" in cand.lower():
                    continue
                hm = re.search(r"_(\d{3,4})p\.(?:mp4|webm)", cand, re.I)
                kvs_candidates.append((1 if "v-acctoken" in cand else 0, int(hm.group(1)) if hm else 0, cand))
        if kvs_candidates:
            kvs_candidates.sort(key=lambda x: (x[0], x[1]), reverse=True)
            ordered_urls = []
            for _, _, cand in kvs_candidates:
                cleaned = re.sub(r'(https?://[^/]+)\./', r'\1/', cand)
                if cleaned not in ordered_urls:
                    ordered_urls.append(cleaned)
            if ordered_urls:
                video_url = ordered_urls[0]
                fallback_urls = ordered_urls[1:]

    if not video_url:
        for s in soup.find_all("script"):
            txt = s.string or s.text or ""
            if len(txt) < 10: continue
            m = re.search(r'["\']?(?:file|src|url|source|source_file)["\']?\s*:\s*["\'](https?://[^"\']+\.(?:mp4|m3u8|webm)[^"\']*)["\']', txt, re.I)
            if m:
                video_url = m.group(1).replace("\\/", "/")
                break
            m2 = re.search(r'(?:video_?url|videoSrc|streamUrl|hlsUrl|mediaUrl)\s*=\s*["\'](https?://[^"\']+)["\']', txt, re.I)
            if m2 and any(ext in m2.group(1).lower() for ext in [".mp4", ".m3u8", "/media/", "/video/"]):
                video_url = m2.group(1).replace("\\/", "/")
                break

    # Direct Regex Fallback
    if not video_url:
        direct_matches = re.findall(
            r'https?://(?:(?!(?:&quot;|&apos;|&#34;|&#39;))[^\s"\'<>])+\.(?:mp4|m3u8|webm)(?:(?!(?:&quot;|&apos;|&#34;|&#39;))[^\s"\'<>])*',
            html,
        )
        valid = [m for m in direct_matches if not any(x in m.lower() for x in ["doubleclick", "googleads", "analytics", "pixel"])]
        if valid:
            video_url = valid[0]

    if video_url:
        video_url = re.sub(r'(https?://[^/]+)\./', r'\1/', video_url)

    filename = ""
    if video_url:
        path_name = unquote(Path(urlparse(video_url).path).name)
        if any(path_name.lower().endswith(ext) for ext in STREAM_EXTENSIONS):
            if title and re.match(r"^\d+(?:_\d+p)?\.[a-z0-9]+$", path_name, re.I):
                filename = f"{sanitize(title)}{Path(path_name).suffix.lower()}"
            else:
                filename = path_name
    if not filename or filename in ["video.mp4", "player.mp4", "master.m3u8", "index.m3u8"]:
        slug = urlparse(page_url).path.strip("/").split("/")[-1]
        base_name = title or slug or "video"
        filename = f"{sanitize(base_name)}.mp4"

    result = {
        "title": title or sanitize(filename).replace(".mp4", ""),
        "url": video_url,
        "poster": poster,
        "description": description[:300] if description else "",
        "filename": sanitize(filename),
    }
    if fallback_urls:
        result["fallback_urls"] = fallback_urls
    return result


async def _http_get_with_ipv4_fallback(
    client: httpx.AsyncClient,
    url: str,
    headers: dict | None = None,
    **kwargs,
) -> httpx.Response:
    """Perform an HTTP GET, retrying once over IPv4 if dual-stack/IPv6 hits a TransportError."""
    req_kwargs = dict(kwargs)
    if headers is not None:
        req_kwargs["headers"] = headers
    try:
        return await client.get(url, **req_kwargs)
    except httpx.TransportError:
        ipv4_transport = httpx.AsyncHTTPTransport(local_address="0.0.0.0")
        merged_headers = dict(getattr(client, "headers", None) or headers or {})
        follow_redirects = getattr(client, "follow_redirects", True)
        timeout = getattr(client, "timeout", 25)
        async with httpx.AsyncClient(
            transport=ipv4_transport,
            headers=merged_headers,
            follow_redirects=follow_redirects,
            timeout=timeout,
        ) as v4_client:
            return await v4_client.get(url, **req_kwargs)

async def scrapling_fetch_html(url: str, stealth: bool = False) -> tuple[int, str, str]:
    """Fetch rendered/anti-bot HTML via Scrapling (AsyncFetcher -> StealthyFetcher)."""
    if not HAS_SCRAPLING:
        return 0, url, ""
    if not stealth and _ScraplingAsyncFetcher is not None:
        try:
            resp = await _ScraplingAsyncFetcher.get(url, stealthy_headers=True, follow_redirects=True, timeout=25)
            body = getattr(resp, "html_content", None) or (resp.body.decode("utf-8", errors="ignore") if isinstance(getattr(resp, "body", None), (bytes, bytearray)) else "")
            status = int(getattr(resp, "status", 0) or 0)
            final_url = str(getattr(resp, "url", url) or url)
            if status == 200 and body and not any(
                m in body.lower() for m in ("bunny-shield", "shield-challenge", "cf-browser-verification", "just a moment...")
            ):
                return status, final_url, body
        except Exception as e:
            logger.debug(f"Scrapling AsyncFetcher failed for {url}: {e}")

    if _ScraplingStealthyFetcher is not None:
        try:
            resp = await _ScraplingStealthyFetcher.async_fetch(url, headless=True, network_idle=True, timeout=30000)
            body = getattr(resp, "html_content", None) or ""
            status = int(getattr(resp, "status", 0) or 0)
            final_url = str(getattr(resp, "url", url) or url)
            return status, final_url, body
        except Exception as e:
            logger.debug(f"Scrapling StealthyFetcher failed for {url}: {e}")
    return 0, url, ""


async def extract_universal_video(page_url: str, client: httpx.AsyncClient = None) -> dict:
    """Universal video extractor for any website using deep HTML inspection + yt-dlp fallback."""
    if is_direct_media_url(page_url):
        filename = unquote(Path(urlparse(page_url).path).name)
        srv = urlparse(page_url).netloc.replace("www.", "").split(".")[0] or "direct"
        return {
            "id": sanitize(Path(filename).stem),
            "service": srv,
            "name": sanitize(filename),
            "title": sanitize(Path(filename).stem),
            "content": "",
            "url": page_url,
            "thumbnail": None,
            "poster": None,
            "file": {"path": page_url, "name": sanitize(filename)}
        }

    close_client = False
    if client is None:
        headers = get_headers(urlparse(page_url).netloc, page_url)
        client = httpx.AsyncClient(headers=headers, follow_redirects=True, timeout=25)
        close_client = True
    try:
        resp = await _http_get_with_ipv4_fallback(client, page_url)
        if resp.status_code in (403, 429, 503) and any(
            k in resp.text.lower() for k in ("bunny-shield", "shield-challenge", "establishing a secure connection", "cf-browser-verification", "just a moment")
        ):
            if HAS_SCRAPLING:
                s_status, s_url, s_html = await scrapling_fetch_html(page_url, stealth=True)
                if s_status == 200 and s_html:
                    native_data = await extract_native_video(s_html, s_url)
                    if native_data.get("url"):
                        srv = urlparse(page_url).netloc.replace("www.", "").split(".")[0] or "web"
                        entry = {
                            "id": sanitize(native_data["filename"]).replace(".mp4", ""),
                            "service": srv,
                            "name": native_data["filename"],
                            "title": native_data["title"],
                            "content": native_data["description"],
                            "url": native_data["url"],
                            "thumbnail": native_data["poster"],
                            "poster": native_data["poster"],
                            "file": {"path": native_data["url"], "name": native_data["filename"]},
                        }
                        if native_data.get("fallback_urls"):
                            entry["fallback_urls"] = native_data["fallback_urls"]
                        return entry
            logger.warning(f"Anti-bot challenge (HTTP {resp.status_code}) blocking {page_url}")
            return {}
        if resp.status_code == 200:
            if "pimpbunny" in page_url.lower():
                from pimpbunny_adapter import _parse_pimpbunny_video_html

                pb = _parse_pimpbunny_video_html(str(resp.url), resp.text)
                if is_direct_media_url(pb.get("url", "")):
                    return pb
            if "pornhub" in page_url.lower():
                from pornhub_scraper import resolve_pornhub_direct_url

                try:
                    _, _, ph = await resolve_pornhub_direct_url(page_url, client=client)
                    if is_direct_media_url(ph.get("url", "")):
                        return ph
                except Exception as e:
                    logger.debug(f"PornHub direct extract skipped for {page_url}: {e}")
            native_data = await extract_native_video(resp.text, page_url)
            if native_data.get("url"):
                srv = urlparse(page_url).netloc.replace("www.", "").split(".")[0] or "web"
                entry = {
                    "id": sanitize(native_data["filename"]).replace(".mp4", ""),
                    "service": srv,
                    "name": native_data["filename"],
                    "title": native_data["title"],
                    "content": native_data["description"],
                    "url": native_data["url"],
                    "thumbnail": native_data["poster"],
                    "poster": native_data["poster"],
                    "file": {"path": native_data["url"], "name": native_data["filename"]}
                }
                if native_data.get("fallback_urls"):
                    entry["fallback_urls"] = native_data["fallback_urls"]
                return entry

        # Fallback to yt-dlp
        if HAS_YTDLP:
            def _ytdl_extract():
                ydl_opts = {'skip_download': True, 'quiet': True, 'no_warnings': True}
                with yt_dlp.YoutubeDL(ydl_opts) as ydl:
                    return ydl.extract_info(page_url, download=False)
            try:
                info = await asyncio.to_thread(_ytdl_extract)
                if info:
                    v_url = info.get("url")
                    if not v_url and info.get("formats"):
                        v_url = info["formats"][-1].get("url")
                    title = info.get("title") or "video"
                    poster = info.get("thumbnail")
                    desc = info.get("description") or ""
                    srv = info.get("extractor") or urlparse(page_url).netloc.replace("www.", "").split(".")[0]
                    fname = f"{sanitize(title)}.mp4"
                    return {
                        "id": str(info.get("id") or sanitize(title)),
                        "service": srv,
                        "name": fname,
                        "title": title,
                        "content": desc[:300],
                        "url": v_url or page_url,
                        "thumbnail": poster,
                        "poster": poster,
                        "file": {"path": v_url or page_url, "name": fname}
                    }
            except Exception as e:
                logger.debug(f"yt-dlp extract failed for {page_url}: {e}")

        return {}
    finally:
        if close_client:
            await client.aclose()

async def crawl_universal_page(target_url: str, page_range: tuple[int, int] | None = None, client: httpx.AsyncClient = None) -> list[dict]:
    """Crawl any gallery, channel, profile, or website page and return discovered video entries."""
    all_items = []
    seen_urls = set()
    close_client = False
    domain = urlparse(target_url).netloc
    if client is None:
        headers = get_headers(domain, target_url)
        client = httpx.AsyncClient(headers=headers, follow_redirects=True, timeout=30)
        close_client = True

    try:
        # 1. Check if yt-dlp can flat-extract as a playlist/channel
        if HAS_YTDLP:
            def _ytdl_flat():
                ydl_opts = {'skip_download': True, 'quiet': True, 'no_warnings': True, 'extract_flat': True}
                with yt_dlp.YoutubeDL(ydl_opts) as ydl:
                    return ydl.extract_info(target_url, download=False)
            try:
                info = await asyncio.to_thread(_ytdl_flat)
                if info and info.get("entries"):
                    entries = list(info["entries"])
                    srv = info.get("extractor") or domain.replace("www.", "").split(".")[0]
                    for idx, ent in enumerate(entries):
                        if not ent: continue
                        ent_url = ent.get("url") or ent.get("webpage_url")
                        if not ent_url or ent_url in seen_urls: continue
                        seen_urls.add(ent_url)
                        title = ent.get("title") or f"Video {idx + 1}"
                        thumb = ent.get("thumbnail") or (ent.get("thumbnails")[0].get("url") if ent.get("thumbnails") else None)
                        all_items.append({
                            "id": str(ent.get("id") or (idx + 1)),
                            "service": srv,
                            "name": sanitize(title) + ".mp4",
                            "title": title,
                            "url": ent_url,
                            "thumbnail": thumb,
                            "poster": thumb,
                            "file": {"path": ent_url, "name": sanitize(title) + ".mp4"}
                        })
                    if all_items:
                        print(f"\n[OK] yt-dlp extracted {len(all_items)} entries from {domain}.")
                        return all_items
            except Exception as e:
                logger.debug(f"yt-dlp flat extraction skipped: {e}")

        # 2. Universal HTML Crawler across pages
        start_p = 1
        end_p = 1
        if page_range:
            start_p, end_p = page_range

        current_url = target_url
        for p in range(start_p, end_p + 1):
            if p > start_p:
                next_url = find_next_page_url(last_html, current_url, p)
                if not next_url or next_url == current_url:
                    break
                current_url = next_url

            resp = await _http_get_with_ipv4_fallback(client, current_url)
            page_html = resp.text if resp.status_code == 200 else ""
            if (resp.status_code in (403, 429, 503) or not page_html) and HAS_SCRAPLING and close_client:
                s_status, _, s_html = await scrapling_fetch_html(current_url, stealth=(resp.status_code in (403, 429, 503)))
                if s_status == 200 and s_html:
                    page_html = s_html
            if not page_html:
                break
            last_html = page_html
            page_items = crawl_html_for_videos(last_html, current_url)
            if not page_items and HAS_SCRAPLING and close_client:
                s_status, _, s_html = await scrapling_fetch_html(current_url, stealth=True)
                if s_status == 200 and s_html:
                    last_html = s_html
                    page_items = crawl_html_for_videos(last_html, current_url)
            for itm in page_items:
                if itm["url"] not in seen_urls:
                    seen_urls.add(itm["url"])
                    all_items.append(itm)

        print(f"\n[OK] Universal crawler discovered {len(all_items)} videos on {domain}.")
        return all_items
    except Exception as e:
        logger.error(f"Universal crawl error for {target_url}: {e}")
        return all_items
    finally:
        if close_client:
            await client.aclose()

async def fetch_all_posts(domain: str, service: str, user_id: str, page_range: tuple[int, int] | None = None, post_id: str = None) -> list[dict]:
    """Fetch all creator posts, optionally limited by range or single post ID."""
    # 0. UXSeries
    is_uxseries = (service == "uxseries" or "uxseries" in domain.lower())
    if is_uxseries:
        if post_id:
            return await fetch_uxseries_post(domain, post_id)
        return await fetch_uxseries_listing(domain, user_id, page_range)

    # 0. PimpBunny (single video or catalog listing)
    is_pimpbunny = (service == "pimpbunny" or "pimpbunny" in domain.lower())
    if is_pimpbunny:
        if post_id:
            return await fetch_pimpbunny_post(domain, user_id, post_id)
        return await fetch_pimpbunny_listing(domain, user_id, page_range)

    # 0b. PornHub (single video, model/pornstar/user/channel, playlist, or listing)
    is_pornhub = (service == "pornhub" or "pornhub" in domain.lower())
    if is_pornhub:
        if post_id:
            return await fetch_pornhub_post(domain, user_id, post_id)
        return await fetch_pornhub_listing(domain, user_id, page_range)

    # 0c. Gofile (folders & files via Scrapling)
    is_gofile = (service == "gofile" or "gofile.io" in domain.lower())
    if is_gofile:
        return await fetch_gofile_listing(domain, user_id, page_range)

    # 0d. Beeg (SPA API via store.externulls.com)
    is_beeg = (service == "beeg" or "beeg" in domain.lower())
    if is_beeg:
        if post_id:
            return await fetch_beeg_post(domain, user_id, post_id)
        return await fetch_beeg_listing(domain, user_id, page_range)

    # 0e. HQPorner (search/category/actress/top & mydaddy.cc direct MP4 embeds)
    is_hqporner = (service == "hqporner" or "hqporner" in domain.lower())
    if is_hqporner:
        if post_id:
            return await fetch_hqporner_post(domain, user_id, post_id)
        return await fetch_hqporner_listing(domain, user_id, page_range)

    # 0f. FullPorner (watch videos, pornstar, category, search & xiaoshenke.net MP4 embeds)
    is_fullporner = (service == "fullporner" or "fullporner" in domain.lower())
    if is_fullporner:
        if post_id:
            return await fetch_fullporner_post(domain, user_id, post_id)
        return await fetch_fullporner_listing(domain, user_id, page_range)

    # 1. HDMaal
    is_hdmaal = (service == "hdmaal" or "hdmaal" in domain.lower())
    if is_hdmaal:
        if post_id:
            return await fetch_hdmaal_post(domain, post_id)
        return await fetch_hdmaal_listing(domain, user_id, page_range)

    # 1. XMoviesForYou
    is_xmovies = (service == "xmoviesforyou" or "xmoviesforyou" in domain.lower())
    if is_xmovies:
        if post_id:
            return await fetch_xmovies_post(domain, post_id)
        return await fetch_xmovies_listing(domain, user_id, page_range)

    # 1. Viralchut
    is_viralchut = (service == "viralchut" or "viralchut" in domain.lower())
    if is_viralchut:
        if post_id:
            return await fetch_viralchut_post(domain, post_id)
        return await fetch_viralchut_listing(domain, user_id, page_range)

    # 2. Bunkr
    is_bunkr = (service == "bunkr" or _is_bunkr_host(domain, include_cdn=False))
    if is_bunkr:
        if post_id:
            item_type = post_id.split('_')[0] if '_' in post_id else 'v'
            item_url = f"https://{domain}/{item_type}/{user_id}"
            return [{
                "id": user_id,
                "service": "bunkr",
                "bunkr_f_url": item_url,
                "name": f"{user_id}.mp4",
                "title": f"Bunkr {item_type.upper()} {user_id}",
                "file": {
                    "path": f"/{item_type}/{user_id}",
                    "name": f"{user_id}.mp4"
                }
            }]
        return await fetch_bunkr_album(domain, user_id, page_range)

    # 3. Coomer / Kemono API
    is_coomer = any(x in domain.lower() for x in ["coomer", "kemono"])
    if is_coomer:
        if post_id:
            return await fetch_single_post(domain, service, user_id, post_id)
            
        all_posts = []
        headers = get_headers(domain, f"https://{domain}/{service}/user/{user_id}")
        
        async with httpx.AsyncClient(headers=headers, follow_redirects=True, timeout=30) as client:
            if page_range:
                start, end = page_range
                offsets = range((start - 1) * POSTS_PER_PAGE, end * POSTS_PER_PAGE, POSTS_PER_PAGE)
            else:
                offsets = iter(range(0, 500000, POSTS_PER_PAGE))

            for offset in offsets:
                page_num = (offset // POSTS_PER_PAGE) + 1
                print(f"   Fetching page {page_num}...", end="\r")
                posts = await fetch_posts(domain, service, user_id, offset, client=client)
                if not posts:
                    break
                all_posts.extend(posts)
                if len(posts) < POSTS_PER_PAGE:
                    break
                await asyncio.sleep(API_DELAY)
                
        print(f"\n[OK] Fetched {len(all_posts)} posts.")
        return all_posts

    # 4. Direct Media File on ANY domain
    target_url = user_id if str(user_id).startswith("http") else (post_id if (post_id and str(post_id).startswith("http")) else f"https://{domain}/{user_id}")
    if service == "direct" or is_direct_media_url(target_url):
        filename = unquote(Path(urlparse(target_url).path).name) or "video.mp4"
        stem = Path(filename).stem
        return [{
            "id": sanitize(stem),
            "service": "direct",
            "name": sanitize(filename),
            "title": sanitize(stem),
            "content": "",
            "url": target_url,
            "thumbnail": None,
            "poster": None,
            "file": {"path": target_url, "name": sanitize(filename)}
        }]

    # 5. Universal Web Scraper & Crawler for ANY other website
    if post_id and not any(x in str(user_id).lower() for x in ("browse", "category", "tag", "search")):
        video_data = await extract_universal_video(target_url)
        if video_data and video_data.get("url"):
            return [video_data]
        return await crawl_universal_page(target_url, page_range)
    else:
        return await crawl_universal_page(target_url, page_range)

# ── Video Extraction ─────────────────────────────────────────────────────────

def extract_video_urls(domain: str, posts: list[dict]) -> list[dict]:
    """Extract unique video URLs from posts with rich metadata."""
    videos = []
    urls = set()
    for p in posts:
        post_title = p.get("title", "") or ""
        post_content = p.get("content", "") or ""
        service = p.get("service", "")
        creator_id = p.get("user", "")

        # Universal Web Videos (including Viralchut, UXSeries, HDMaal, XMoviesForYou, direct media, and crawled items)
        direct_url = p.get("url") or (p.get("file", {}).get("path") if str(p.get("file", {}).get("path", "")).startswith("http") else None) or p.get("viralchut_url") or p.get("uxseries_url") or p.get("hdmaal_url") or p.get("xmovies_url")
        if direct_url or p.get("service") in ("viralchut", "uxseries", "hdmaal", "xmoviesforyou", "pimpbunny", "pornhub", "beeg", "hqporner", "fullporner", "gofile", "generic", "direct"):
            url = direct_url or p.get("url")
            name = p.get("name") or (sanitize(post_title) + ".mp4")
            if url and url not in urls:
                entry = {
                    "url": url,
                    "name": sanitize(name),
                    "id": str(p.get("id", "unk")),
                    "service": p.get("service") or service or "generic",
                    "title": post_title.strip() or name,
                    "content": post_content.strip()[:300],
                    "thumbnail": p.get("thumbnail") or p.get("poster"),
                    "poster": p.get("poster") or p.get("thumbnail"),
                    "actors": p.get("actors", []),
                    "platform": p.get("platform", ""),
                    "duration": p.get("duration", ""),
                    "user": creator_id or p.get("user") or "web"
                }
                if p.get("webpage_url"):
                    entry["webpage_url"] = p["webpage_url"]
                if p.get("beeg_url"):
                    entry["beeg_url"] = p["beeg_url"]
                if p.get("hqporner_url"):
                    entry["hqporner_url"] = p["hqporner_url"]
                if p.get("fullporner_url"):
                    entry["fullporner_url"] = p["fullporner_url"]
                if p.get("gofile_token"):
                    entry["gofile_token"] = p["gofile_token"]
                if p.get("gofile_user_agent"):
                    entry["gofile_user_agent"] = p["gofile_user_agent"]
                if p.get("fallback_urls"):
                    entry["fallback_urls"] = list(p["fallback_urls"])
                videos.append(entry)
                urls.add(url)
            continue

        if p.get("service") == "bunkr" or p.get("bunkr_f_url"):
            f_url = p["bunkr_f_url"]
            name = p.get("name") or "video.mp4"
            suffix = Path(name).suffix.lower()
            # If it's a bunkr item: include if video extension OR no extension (unknown yet) OR /v/ in url
            is_vid = suffix in VIDEO_EXTENSIONS or suffix == "" or "/v/" in f_url
            if is_vid and suffix not in {".jpg", ".jpeg", ".png", ".webp", ".gif", ".zip", ".rar", ".pdf"}:
                if f_url not in urls:
                    videos.append({
                        "url": f_url,
                        "bunkr_f_url": f_url,
                        "name": sanitize(name),
                        "id": p.get("id", "unk"),
                        "service": "bunkr",
                        "title": post_title.strip() or name,
                        "content": post_content.strip()[:300],
                        "thumbnail": p.get("thumbnail") or p.get("poster"),
                        "poster": p.get("poster") or p.get("thumbnail"),
                        "user": creator_id
                    })
                    urls.add(f_url)
            continue
            
        target_files = []
        if p.get("file", {}).get("path"): target_files.append(p["file"])
        target_files.extend(p.get("attachments", []))
        
        for f in target_files:
            path = f.get("path", "")
            if path and Path(path).suffix.lower() in VIDEO_EXTENSIONS:
                url = f"https://{domain}/data{path}"
                if url not in urls:
                    raw_name = f.get("name") or Path(path).name
                    videos.append({
                        "url": url,
                        "name": sanitize(raw_name),
                        "id": p.get("id", "unk"),
                        "title": post_title.strip(),
                        "content": post_content.strip()[:300],
                        "service": service,
                        "user": creator_id
                    })
                    urls.add(url)
    return videos


def sanitize(n: str) -> str:
    n = re.sub(r'[<>:"/\\|?*]', "_", n)
    n = re.sub(r"[_\s]+", "_", n).strip("_")
    return n[:200] or "video.mp4"

# ── Downloading ──────────────────────────────────────────────────────────────

def _apply_redirect_headers(url: str, headers: dict, referer: str, video: dict) -> dict:
    """Refresh host-specific media headers after following a redirect to a CDN host."""
    cdn_host = urlparse(url).netloc
    if not cdn_host:
        return dict(headers or {})
    updated = get_headers(cdn_host, referer, is_media=True)
    if _is_bunkr_host(cdn_host):
        _apply_bunkr_media_headers(updated)
    elif video.get("service") == "gofile" or "gofile.io" in cdn_host.lower():
        from gofile_scraper import build_gofile_media_headers

        updated.update(
            build_gofile_media_headers(
                account_token=video.get("gofile_token", ""),
                user_agent=video.get("gofile_user_agent", ""),
            )
        )
    return updated


async def resolve_redirect_url(url: str, headers: dict, client: httpx.AsyncClient = None) -> str:
    """Follow redirects to get the final CDN URL (e.g. n2.coomer.st or pcdn.cdntrex.com)."""
    if any(k in url.lower() for k in ["cdn.azmaal.com", "cdn.pmaal.com", "video.maalcdn.com"]):
        return url
    req_headers = dict(headers or {})
    req_headers.setdefault("Range", "bytes=0-10")

    async def _probe(c: httpx.AsyncClient) -> str:
        async with c.stream("GET", url, headers=req_headers, timeout=15) as resp:
            return str(resp.url)

    try:
        try:
            if client is not None:
                return await _probe(client)
            async with httpx.AsyncClient(headers=req_headers, follow_redirects=True, timeout=15) as c:
                return await _probe(c)
        except httpx.TransportError:
            ipv4_transport = httpx.AsyncHTTPTransport(local_address="0.0.0.0")
            async with httpx.AsyncClient(
                transport=ipv4_transport,
                headers=req_headers,
                follow_redirects=True,
                timeout=15,
            ) as v4_client:
                return await _probe(v4_client)
    except Exception as e:
        logger.warning(f"Redirect resolution failed for {url}: {e}")
        return url
async def resolve_bunkr_direct_url(f_url: str, headers: dict, client: httpx.AsyncClient = None) -> tuple[str, str]:
    """Resolve Bunkr file page URL to a direct signed CDN download link."""
    close_client = False
    if client is None:
        client = httpx.AsyncClient(headers=headers, follow_redirects=True, timeout=25)
        close_client = True
    try:
        html, resolved_f_url = await _fetch_bunkr_html(f_url, client)
        parsed_f = urlparse(resolved_f_url or f_url)
        f_origin = f"{parsed_f.scheme or 'https'}://{parsed_f.netloc or 'bunkr.cr'}"

        soup = BeautifulSoup(html, 'html.parser')

        # 1. Decode Cloudflare email obfuscation on any titles/text
        for cf in soup.find_all(class_=re.compile(r'__cf_email__')):
            cf_hex = cf.get("data-cfemail")
            if cf_hex:
                cf.replace_with(decode_cf_email(cf_hex))

        # 2. Extract resolved title / filename from h1 or title
        resolved_name = ""
        h1 = soup.find('h1', class_=re.compile(r'text-subs|font-semibold')) or soup.find('h1')
        if h1:
            resolved_name = h1.get_text(strip=True)
            try:
                resolved_name = resolved_name.encode("latin1").decode("utf-8")
            except (UnicodeEncodeError, UnicodeDecodeError):
                pass
        if not resolved_name:
            title_tag = soup.find('title')
            if title_tag:
                resolved_name = title_tag.get_text(strip=True)

        base_url = None
        media_path = None

        # 3. Strategy A: Check inline scripts for jsCDN or mediafiles CDN
        js_cdn_match = re.search(r'(?:var|let|const)\s+jsCDN\s*=\s*["\']([^"\']+)["\']', html)
        if not js_cdn_match:
            js_cdn_match = re.search(
                r'["\'](https://[^"\']*?(?:bunkr|cdn\.cr|scdn\.st)[^"\']*?/media/[^"\']+)["\']',
                html,
            )

        if js_cdn_match:
            cdn_full = js_cdn_match.group(1).replace('\\/', '/')
            parsed = urlparse(cdn_full)
            base_url = f"{parsed.scheme}://{parsed.netloc}{parsed.path}"
            media_path = parsed.path
            logger.info(f"Bunkr resolved via inline jsCDN: {base_url}")

        # 4. Strategy B: Fallback to dl.bunkr.cr/api/_001_v2 API
        if not base_url:
            file_id = None
            dl_api_url = BUNKR_DL_API
            script_tag = soup.find(lambda tag: tag.name == "script" and tag.has_attr("data-file-id"))
            if script_tag:
                file_id = script_tag.get("data-file-id")
            if not file_id:
                id_match = re.search(r'data-file-id=["\'](\d+)["\']', html) or re.search(r'[\'"]/file/(\d+)[\'"]', html)
                if id_match:
                    file_id = id_match.group(1)
            if not file_id:
                for a in soup.find_all('a', href=True):
                    m = re.search(r'/file/(\d+)', a['href'])
                    if m:
                        file_id = m.group(1)
                        dl_parsed = urlparse(a['href'])
                        if dl_parsed.netloc:
                            dl_api_url = f"{dl_parsed.scheme or 'https'}://{dl_parsed.netloc}/api/_001_v2"
                        break

            if file_id:
                api_headers = {
                    "Referer": BUNKR_DL_REFERER,
                    "Origin": f_origin,
                    "Accept": "application/json",
                    "Accept-Encoding": "gzip, deflate"
                }
                try:
                    api_res = await client.post(dl_api_url, json={'id': file_id}, headers=api_headers)
                    if api_res.status_code == 200:
                        meta_res = api_res.json()
                        raw_cdn = meta_res.get('mediafiles', '') + meta_res.get('path', '')
                        if raw_cdn:
                            parsed = urlparse(raw_cdn)
                            base_url = f"{parsed.scheme}://{parsed.netloc}{parsed.path}"
                            media_path = parsed.path
                            if meta_res.get('original') and not resolved_name:
                                resolved_name = meta_res['original']
                            logger.info(f"Bunkr resolved via API: {base_url}")
                except (httpx.HTTPError, ValueError) as exc:
                    logger.warning(f"Bunkr API fallback failed ({exc})")

        # 5. Strategy C: Check HTML video/source/a download tags
        if not base_url:
            for src_el in soup.find_all(['source', 'video', 'a'], href=True) + soup.find_all(['source', 'video'], src=True):
                href = src_el.get('src') or src_el.get('href')
                if href and any(x in href for x in ['media-files', 'cdn.cr', 'scdn.st', '/media/']):
                    parsed = urlparse(href)
                    base_url = f"{parsed.scheme}://{parsed.netloc}{parsed.path}"
                    media_path = parsed.path
                    break

        if not base_url or not media_path:
            raise ValueError(f"Could not extract media CDN URL for {f_url}")

        # 6. Request signature using page-embedded signUrl first, falling back to BUNKR_SIGN_API
        clean_path = unquote(media_path)
        if not clean_path.startswith('/'):
            clean_path = '/' + clean_path

        sign_headers = {"Referer": f"{f_origin}/", "Origin": f_origin, "Accept": "*/*"}
        encoded_path = quote(clean_path, safe='')
        direct_url = base_url
        for sign_api in _extract_bunkr_sign_urls(html):
            try:
                sign_resp = await client.get(f"{sign_api}?path={encoded_path}", headers=sign_headers)
                if sign_resp.status_code == 200:
                    sign_data = sign_resp.json()
                    token = sign_data.get('token')
                    ex = sign_data.get('ex')
                    if token and ex:
                        sep = "&" if "?" in base_url else "?"
                        direct_url = f"{base_url}{sep}token={token}&ex={ex}"
                        break
                else:
                    logger.warning(f"Signature API {sign_api} returned {sign_resp.status_code}, trying next fallback")
            except (httpx.HTTPError, ValueError) as exc:
                logger.warning(f"Signature API {sign_api} failed ({exc}), trying next fallback")
                continue

        if not resolved_name:
            resolved_name = Path(clean_path).name or f_url.split('/')[-1]

        return direct_url, sanitize(resolved_name)
    finally:
        if close_client:
            await client.aclose()


async def resolve_media_stream_info(domain: str, video: dict, client: httpx.AsyncClient = None) -> dict:
    """
    Resolves real direct CDN URL, headers, filename, and checks Content-Length
    for streaming without downloading the payload to disk.
    """
    url = video.get("url") or video.get("bunkr_f_url")
    referer = f"https://{domain}/"
    headers = get_headers(domain, referer, is_media=True)
    close_client = client is None
    if close_client:
        client = httpx.AsyncClient(headers=headers, follow_redirects=True, timeout=30.0)

    try:
        # 1. If UXSeries, resolve direct CDN URL if it's still an episode page
        if video.get("service") == "uxseries" or "uxseries" in domain.lower():
            raw_url = video.get("url") or video.get("uxseries_url")
            if raw_url and "uxseries.co" in raw_url and not any(raw_url.lower().endswith(ext) for ext in VIDEO_EXTENSIONS):
                try:
                    direct_url, resolved_name, meta = await resolve_uxseries_direct_url(raw_url, client=client)
                    if direct_url:
                        url = direct_url
                        video["url"] = direct_url
                        if resolved_name:
                            video["name"] = sanitize(resolved_name)
                        if meta.get("poster") and not video.get("thumbnail"):
                            video["thumbnail"] = meta["poster"]
                        if meta.get("title") and not video.get("title"):
                            video["title"] = meta["title"]
                        if meta.get("actors") and not video.get("actors"):
                            video["actors"] = meta["actors"]
                        logger.info(f"Resolved UXSeries direct video URL: {raw_url} -> {url[:60]}...")
                except Exception as e:
                    logger.error(f"Failed to resolve UXSeries direct video URL for {raw_url}: {e}")
                    return {"status": "error_html", "error": str(e)}

            headers["Referer"] = f"https://{domain}/"
            headers["Accept"] = "*/*"

        # 2. If HDMaal, resolve direct CDN URL if it's still a post page
        elif video.get("service") == "hdmaal" or "hdmaal" in domain.lower():
            raw_url = video.get("url") or video.get("hdmaal_url")
            if raw_url and "hdmaal.movie" in raw_url and not any(raw_url.lower().endswith(ext) for ext in VIDEO_EXTENSIONS):
                try:
                    direct_url, resolved_name, meta = await resolve_hdmaal_direct_url(raw_url, client=client)
                    if direct_url:
                        url = direct_url
                        video["url"] = direct_url
                        if resolved_name:
                            video["name"] = sanitize(resolved_name)
                        if meta.get("poster") and not video.get("thumbnail"):
                            video["thumbnail"] = meta["poster"]
                        if meta.get("title") and not video.get("title"):
                            video["title"] = meta["title"]
                        if meta.get("actors") and not video.get("actors"):
                            video["actors"] = meta["actors"]
                        logger.info(f"Resolved HDMaal direct video URL: {raw_url} -> {url[:60]}...")
                except Exception as e:
                    logger.error(f"Failed to resolve HDMaal direct video URL for {raw_url}: {e}")
                    return {"status": "error_html", "error": str(e)}

            headers["Referer"] = f"https://{domain}/"
            headers["Accept"] = "*/*"

        # 2. If XMoviesForYou, resolve direct stream m3u8 URL if it's still a post page
        elif video.get("service") == "xmoviesforyou" or "xmoviesforyou" in domain.lower():
            raw_url = video.get("url") or video.get("xmovies_url")
            if raw_url and "xmoviesforyou.com" in raw_url and not any(raw_url.lower().endswith(ext) for ext in STREAM_EXTENSIONS):
                try:
                    direct_url, resolved_name, meta = await resolve_xmovies_direct_url(raw_url, client=client)
                    if direct_url:
                        url = direct_url
                        video["url"] = direct_url
                        if resolved_name:
                            video["name"] = sanitize(resolved_name)
                        if meta.get("poster") and not video.get("thumbnail"):
                            video["thumbnail"] = meta["poster"]
                        if meta.get("title") and not video.get("title"):
                            video["title"] = meta["title"]
                        if meta.get("actors") and not video.get("actors"):
                            video["actors"] = meta["actors"]
                        if meta.get("studio") and not video.get("studio"):
                            video["studio"] = meta["studio"]
                        logger.info(f"Resolved XMovies direct video URL: {raw_url} -> {url[:60]}...")
                except Exception as e:
                    logger.error(f"Failed to resolve XMovies direct video URL for {raw_url}: {e}")
                    return {"status": "error_html", "error": str(e)}

            headers["Referer"] = raw_url or f"https://{domain}/"
            headers["Origin"] = f"https://{domain}"
            headers["Accept"] = "*/*"

        # 2. If Viralchut, resolve direct CDN URL if it's still a post page
        elif video.get("service") == "viralchut" or "viralchut" in domain.lower():
            raw_url = video.get("url") or video.get("viralchut_url")
            if raw_url and "viralchut.com" in raw_url and not any(raw_url.lower().endswith(ext) for ext in VIDEO_EXTENSIONS):
                try:
                    direct_url, resolved_name, meta = await resolve_viralchut_direct_url(raw_url, client=client)
                    if direct_url:
                        url = direct_url
                        video["url"] = direct_url
                        if resolved_name:
                            video["name"] = sanitize(resolved_name)
                        if meta.get("poster") and not video.get("thumbnail"):
                            video["thumbnail"] = meta["poster"]
                        logger.info(f"Resolved Viralchut direct video URL: {raw_url} -> {url[:60]}...")
                except Exception as e:
                    logger.error(f"Failed to resolve Viralchut direct video URL for {raw_url}: {e}")
                    return {"status": "error_html", "error": str(e)}

            headers["Referer"] = f"https://{domain}/"
            headers["Accept"] = "*/*"

        # 2b. If PornHub, resolve direct stream URL if it's still a video page
        elif video.get("service") == "pornhub" or "pornhub" in domain.lower():
            raw_url = video.get("url") or video.get("webpage_url")
            if raw_url and not is_direct_media_url(raw_url):
                try:
                    from pornhub_scraper import resolve_pornhub_direct_url

                    direct_url, resolved_name, meta = await resolve_pornhub_direct_url(raw_url)
                    if direct_url:
                        url = direct_url
                        video["url"] = direct_url
                        if resolved_name:
                            video["name"] = sanitize(resolved_name)
                        if meta.get("thumbnail") and not video.get("thumbnail"):
                            video["thumbnail"] = meta["thumbnail"]
                        if meta.get("title") and not video.get("title"):
                            video["title"] = meta["title"]
                        if meta.get("actors") and not video.get("actors"):
                            video["actors"] = meta["actors"]
                        logger.info(f"Resolved PornHub direct video URL: {raw_url} -> {url[:60]}...")
                except Exception as e:
                    logger.error(f"Failed to resolve PornHub direct video URL for {raw_url}: {e}")
                    return {"status": "error_html", "error": str(e)}

            headers["Referer"] = f"https://{domain}/"
            headers["Origin"] = f"https://{domain}"
            headers["Accept"] = "*/*"

        # 2c. If HQPorner, resolve progressive MP4 URL via mydaddy.cc embed
        elif video.get("service") == "hqporner" or "hqporner" in domain.lower():
            try:
                direct_url = await _resolve_hqporner_video_entry(video, headers, client=client)
                if direct_url:
                    url = direct_url
                    logger.info(f"Resolved HQPorner direct video URL: {video.get('id')} -> {url[:60]}...")
                else:
                    return {"status": "error_html", "error": "No direct HQPorner stream URL resolved"}
            except Exception as e:
                logger.error(f"Failed to resolve HQPorner direct video URL for {video.get('url')}: {e}")
                return {"status": "error_html", "error": str(e)}

        # 2c2. If FullPorner, resolve progressive MP4 URL via /player/<rev_id>/<mask>
        elif video.get("service") == "fullporner" or "fullporner" in domain.lower():
            try:
                direct_url = await _resolve_fullporner_video_entry(video, headers, client=client)
                if direct_url:
                    url = direct_url
                    logger.info(f"Resolved FullPorner direct video URL: {video.get('id')} -> {url[:60]}...")
                else:
                    return {"status": "error_html", "error": "No direct FullPorner stream URL resolved"}
            except Exception as e:
                logger.error(f"Failed to resolve FullPorner direct video URL for {video.get('url')}: {e}")
                return {"status": "error_html", "error": str(e)}

        # 2d. If Beeg, resolve HLS stream URL via store.externulls.com
        elif video.get("service") == "beeg" or "beeg" in domain.lower():
            try:
                direct_url = await _resolve_beeg_video_entry(video, client=client)
                if direct_url:
                    url = direct_url
                    logger.info(f"Resolved Beeg direct video URL: {video.get('id')} -> {url[:60]}...")
                else:
                    return {"status": "error_html", "error": "No direct Beeg stream URL resolved"}
            except Exception as e:
                logger.error(f"Failed to resolve Beeg direct video URL for {video.get('url')}: {e}")
                return {"status": "error_html", "error": str(e)}

            headers["Referer"] = f"https://{domain}/"
            headers["Origin"] = f"https://{domain}"
            headers["Accept"] = "*/*"

        # 2d. If PimpBunny, resolve tokenized CDN URL if it's still a video page
        elif video.get("service") == "pimpbunny" or "pimpbunny" in domain.lower():
            raw_url = video.get("url")
            if raw_url and not is_direct_media_url(raw_url):
                try:
                    direct_url = await _resolve_pimpbunny_direct_url(raw_url, video, client=client)
                    if direct_url:
                        url = direct_url
                        logger.info(f"Resolved PimpBunny direct video URL: {raw_url} -> {url[:60]}...")
                    else:
                        return {"status": "error_html", "error": "No direct PimpBunny stream URL resolved"}
                except Exception as e:
                    logger.error(f"Failed to resolve PimpBunny direct video URL for {raw_url}: {e}")
                    return {"status": "error_html", "error": str(e)}

            headers["Referer"] = f"https://{domain}/"
            headers["Accept"] = "*/*"

        # 2d. If Gofile, attach accountToken cookie & matching Referer/User-Agent
        elif video.get("service") == "gofile" or "gofile.io" in domain.lower():
            from gofile_scraper import build_gofile_media_headers

            headers.update(
                build_gofile_media_headers(
                    account_token=video.get("gofile_token", ""),
                    user_agent=video.get("gofile_user_agent", ""),
                )
            )

        # 2. If Bunkr, resolve direct CDN signed URL dynamically
        elif video.get("service") == "bunkr" or video.get("bunkr_f_url") or _is_bunkr_host(domain, include_cdn=False):
            f_url = video.get("bunkr_f_url") or url
            try:
                url, resolved_name = await resolve_bunkr_direct_url(f_url, headers, client=client)
                if resolved_name:
                    video["name"] = sanitize(resolved_name)
                logger.info(f"Resolved Bunkr direct URL for streaming: {f_url} -> {url[:60]}...")
                _apply_bunkr_media_headers(headers)
            except Exception as e:
                logger.error(f"Failed to resolve Bunkr direct URL for {f_url}: {e}")
                return {"status": "error_html", "error": str(e)}

        # 3. Universal Web Video Resolution for any other website
        elif url and not is_direct_media_url(url):
            try:
                item = await extract_universal_video(url, client=client)
                if item and item.get("url"):
                    url = item["url"]
                    video["url"] = item["url"]
                    if item.get("fallback_urls"):
                        video["fallback_urls"] = list(item["fallback_urls"])
                    if item.get("name"): video["name"] = sanitize(item["name"])
                    if item.get("thumbnail") and not video.get("thumbnail"): video["thumbnail"] = item["thumbnail"]
                    if item.get("title") and not video.get("title"): video["title"] = item["title"]
                    logger.info(f"Resolved universal direct video URL: {video.get('name')} -> {url[:60]}...")
                else:
                    return {"status": "error_html", "error": "No direct stream URL resolved"}
            except Exception as e:
                logger.warning(f"Universal stream resolution failed for {video.get('name')}: {e}")
                return {"status": "error_html", "error": str(e)}

        candidate_urls = [url] + [u for u in (video.get("fallback_urls") or []) if u and u != url]
        last_error = {"status": "error_html", "error": "No playable media stream found"}

        for idx, cand_url in enumerate(candidate_urls):
            has_more = idx + 1 < len(candidate_urls)

            # If stream is HLS (.m3u8, .mpd) or fragmented: signal fallback to disk download pipeline
            if any(x in cand_url.lower() for x in [".m3u8", ".mpd"]):
                logger.info(f"HLS/Segmented stream detected for {video.get('name')}. Routing to disk downloader pipeline...")
                return {"status": "error_html", "error": "HLS stream requires disk download pipeline"}

            cand_headers = dict(headers)
            resolved_url = await resolve_redirect_url(cand_url, cand_headers, client=client)
            probe_url = resolved_url or cand_url
            if resolved_url and resolved_url != cand_url:
                logger.info(f"Redirect resolved: {cand_url} -> {resolved_url}")
                cand_headers = _apply_redirect_headers(resolved_url, cand_headers, referer, video)

            # 3. Probe headers to get Content-Length and validate status
            req_headers = cand_headers.copy()
            if "Range" not in req_headers:
                req_headers["Range"] = "bytes=0-1024"
            if _is_bunkr_host(probe_url):
                req_headers["Referer"] = BUNKR_DL_REFERER
                req_headers["Origin"] = "https://bunkr.cr"

            async def _inspect_response(resp) -> dict | None:
                if resp.status_code in (401, 403, 404, 410, 474):
                    logger.error(f"HTTP {resp.status_code} error when inspecting {video.get('name')}")
                    return {"status": "error_html", "error": f"HTTP {resp.status_code}"}

                content_type = resp.headers.get("Content-Type", "").lower()
                if "text/html" in content_type:
                    logger.error(f"Skipping {video.get('name')} (Received HTML instead of media)")
                    return {"status": "error_html", "error": "HTML response"}

                total_server_size = 0
                content_range = resp.headers.get("Content-Range", "")
                if content_range and "/" in content_range:
                    try:
                        total_server_size = int(content_range.split("/")[-1])
                    except ValueError:
                        total_server_size = 0
                elif "Content-Length" in resp.headers:
                    try:
                        total_server_size = int(resp.headers.get("Content-Length", 0))
                    except ValueError:
                        total_server_size = 0

                if total_server_size > MAX_FILE_SIZE:
                    logger.warning(f"Skipping {video.get('name')} (Size: {total_server_size} bytes exceeds 2000MB limit)")
                    return {"status": "skipped_size", "file_size": total_server_size}

                if 0 < total_server_size < MIN_FILE_SIZE:
                    logger.warning(f"Skipping {video.get('name')} (Size: {total_server_size} bytes too small, likely broken)")
                    return {"status": "skipped_small", "file_size": total_server_size}

                clean_headers = {k: v for k, v in req_headers.items() if k.lower() != "range"}
                return {
                    "status": "ok",
                    "url": probe_url,
                    "headers": clean_headers,
                    "name": video.get("name") or "video.mp4",
                    "file_size": total_server_size,
                }

            try:
                try:
                    async with client.stream("GET", probe_url, headers=req_headers, timeout=30) as resp:
                        result = await _inspect_response(resp)
                except httpx.TransportError:
                    ipv4_transport = httpx.AsyncHTTPTransport(local_address="0.0.0.0")
                    async with httpx.AsyncClient(
                        transport=ipv4_transport, headers=req_headers, follow_redirects=True, timeout=30.0
                    ) as v4_client:
                        async with v4_client.stream("GET", probe_url, headers=req_headers, timeout=30) as resp:
                            result = await _inspect_response(resp)
            except Exception as exc:
                logger.warning(f"Stream probe failed for {probe_url}: {exc}")
                last_error = {"status": "error_html", "error": str(exc)}
                if has_more:
                    continue
                raise

            if result["status"] != "error_html" or not has_more:
                return result
            last_error = result
            logger.warning(f"Stream candidate failed for {video.get('name')} ({result.get('error')}), trying fallback quality...")

        return last_error
    except Exception as e:
        logger.error(f"Error inspecting media stream for {video.get('name')}: {e}")
        return {"status": "error_html", "error": str(e)}
    finally:
        if close_client:
            await client.aclose()


async def download_video(domain: str, video: dict, output_dir: Path, pos: int = 0, client: httpx.AsyncClient = None, progress_callback: Callable = None, http_connections: Optional[int] = None) -> str | bool:
    """Download video with multi-range acceleration, resume support, and progress bar."""
    if http_connections is None:
        is_termux = bool(os.getenv("TERMUX_VERSION")) or "com.termux" in os.getenv("PREFIX", "")
        try:
            http_connections = max(1, int(os.getenv("HTTP_STREAM_CONNECTIONS", 3 if is_termux else 6)))
        except (TypeError, ValueError):
            http_connections = 3 if is_termux else 6
    url = video["url"]
    filepath = output_dir / f"{video['id']}_{video['name']}"
    referer = f"https://{domain}/"
    
    headers = get_headers(domain, referer, is_media=True)

    # If this is a UXSeries video, resolve direct CDN link if it's still an episode page
    if video.get("service") == "uxseries" or "uxseries" in domain.lower():
        raw_url = video.get("url") or video.get("uxseries_url")
        if raw_url and "uxseries.co" in raw_url and not any(raw_url.lower().endswith(ext) for ext in VIDEO_EXTENSIONS):
            try:
                direct_url, resolved_name, meta = await resolve_uxseries_direct_url(raw_url, client=client)
                if direct_url:
                    url = direct_url
                    video["url"] = direct_url
                    if resolved_name:
                        video["name"] = sanitize(resolved_name)
                        filepath = output_dir / f"{video['id']}_{video['name']}"
                    if meta.get("poster") and not video.get("thumbnail"):
                        video["thumbnail"] = meta["poster"]
                    logger.info(f"Resolved UXSeries direct URL: {raw_url} -> {url[:60]}...")
            except Exception as e:
                logger.error(f"Failed to resolve UXSeries direct URL for {raw_url}: {e}")
                return "error_html"

        headers["Referer"] = f"https://{domain}/"
        headers["Accept"] = "*/*"

    # If this is an HDMaal video, resolve direct CDN link if it's still a post page
    elif video.get("service") == "hdmaal" or "hdmaal" in domain.lower():
        raw_url = video.get("url") or video.get("hdmaal_url")
        if raw_url and "hdmaal.movie" in raw_url and not any(raw_url.lower().endswith(ext) for ext in VIDEO_EXTENSIONS):
            try:
                direct_url, resolved_name, meta = await resolve_hdmaal_direct_url(raw_url, client=client)
                if direct_url:
                    url = direct_url
                    video["url"] = direct_url
                    if resolved_name:
                        video["name"] = sanitize(resolved_name)
                        filepath = output_dir / f"{video['id']}_{video['name']}"
                    if meta.get("poster") and not video.get("thumbnail"):
                        video["thumbnail"] = meta["poster"]
                    logger.info(f"Resolved HDMaal direct URL: {raw_url} -> {url[:60]}...")
            except Exception as e:
                logger.error(f"Failed to resolve HDMaal direct URL for {raw_url}: {e}")
                return "error_html"

        headers["Referer"] = f"https://{domain}/"
        headers["Accept"] = "*/*"

    # If this is an XMoviesForYou video, resolve direct CDN link if it's still a post page
    elif video.get("service") == "xmoviesforyou" or "xmoviesforyou" in domain.lower():
        raw_url = video.get("url") or video.get("xmovies_url")
        if raw_url and "xmoviesforyou.com" in raw_url and not any(raw_url.lower().endswith(ext) for ext in STREAM_EXTENSIONS):
            try:
                direct_url, resolved_name, meta = await resolve_xmovies_direct_url(raw_url, client=client)
                if direct_url:
                    url = direct_url
                    video["url"] = direct_url
                    if resolved_name:
                        video["name"] = sanitize(resolved_name)
                        filepath = output_dir / f"{video['id']}_{video['name']}"
                    if meta.get("poster") and not video.get("thumbnail"):
                        video["thumbnail"] = meta["poster"]
                    logger.info(f"Resolved XMovies direct URL: {raw_url} -> {url[:60]}...")
            except Exception as e:
                logger.error(f"Failed to resolve XMovies direct URL for {raw_url}: {e}")
                return "error_html"

        headers["Referer"] = raw_url or f"https://{domain}/"
        headers["Origin"] = f"https://{domain}"
        headers["Accept"] = "*/*"

    # If this is a Viralchut video, resolve direct CDN link if it's still a post page
    elif video.get("service") == "viralchut" or "viralchut" in domain.lower():
        raw_url = video.get("url") or video.get("viralchut_url")
        if raw_url and "viralchut.com" in raw_url and not any(raw_url.lower().endswith(ext) for ext in VIDEO_EXTENSIONS):
            try:
                direct_url, resolved_name, meta = await resolve_viralchut_direct_url(raw_url, client=client)
                if direct_url:
                    url = direct_url
                    video["url"] = direct_url
                    if resolved_name:
                        video["name"] = sanitize(resolved_name)
                        filepath = output_dir / f"{video['id']}_{video['name']}"
                    if meta.get("poster") and not video.get("thumbnail"):
                        video["thumbnail"] = meta["poster"]
                    logger.info(f"Resolved Viralchut direct URL: {raw_url} -> {url[:60]}...")
            except Exception as e:
                logger.error(f"Failed to resolve Viralchut direct URL for {raw_url}: {e}")
                return "error_html"

        headers["Referer"] = f"https://{domain}/"
        headers["Accept"] = "*/*"

    # If this is a PornHub video, resolve direct stream URL if it's still a video page
    elif video.get("service") == "pornhub" or "pornhub" in domain.lower():
        raw_url = video.get("url") or video.get("webpage_url")
        if raw_url and not is_direct_media_url(raw_url):
            try:
                from pornhub_scraper import resolve_pornhub_direct_url

                direct_url, resolved_name, meta = await resolve_pornhub_direct_url(raw_url)
                if direct_url:
                    url = direct_url
                    video["url"] = direct_url
                    if resolved_name:
                        video["name"] = sanitize(resolved_name)
                        filepath = output_dir / f"{video['id']}_{video['name']}"
                    if meta.get("thumbnail") and not video.get("thumbnail"):
                        video["thumbnail"] = meta["thumbnail"]
                    logger.info(f"Resolved PornHub direct URL: {raw_url} -> {url[:60]}...")
            except Exception as e:
                logger.error(f"Failed to resolve PornHub direct URL for {raw_url}: {e}")
                return "error_html"

        headers["Referer"] = f"https://{domain}/"
        headers["Origin"] = f"https://{domain}"
        headers["Accept"] = "*/*"

    # If this is an HQPorner video, resolve progressive MP4 URL via mydaddy.cc embed
    elif video.get("service") == "hqporner" or "hqporner" in domain.lower():
        try:
            direct_url = await _resolve_hqporner_video_entry(video, headers, client=client)
            if not direct_url:
                return "error_html"
            url = direct_url
            filepath = output_dir / f"{video['id']}_{video['name']}"
            logger.info(f"Resolved HQPorner direct URL: {video.get('id')} -> {url[:60]}...")
        except Exception as e:
            logger.error(f"Failed to resolve HQPorner direct URL for {video.get('url')}: {e}")
            return "error_html"

    # If this is a FullPorner video, resolve progressive MP4 URL via /player/<rev_id>/<mask>
    elif video.get("service") == "fullporner" or "fullporner" in domain.lower():
        try:
            direct_url = await _resolve_fullporner_video_entry(video, headers, client=client)
            if not direct_url:
                return "error_html"
            url = direct_url
            filepath = output_dir / f"{video['id']}_{video['name']}"
            logger.info(f"Resolved FullPorner direct URL: {video.get('id')} -> {url[:60]}...")
        except Exception as e:
            logger.error(f"Failed to resolve FullPorner direct URL for {video.get('url')}: {e}")
            return "error_html"

    # If this is a Beeg video, resolve HLS stream URL via store.externulls.com
    elif video.get("service") == "beeg" or "beeg" in domain.lower():
        try:
            direct_url = await _resolve_beeg_video_entry(video, client=client)
            if not direct_url:
                return "error_html"
            url = direct_url
            filepath = output_dir / f"{video['id']}_{video['name']}"
            logger.info(f"Resolved Beeg direct URL: {video.get('id')} -> {url[:60]}...")
        except Exception as e:
            logger.error(f"Failed to resolve Beeg direct URL for {video.get('url')}: {e}")
            return "error_html"

        headers["Referer"] = f"https://{domain}/"
        headers["Origin"] = f"https://{domain}"
        headers["Accept"] = "*/*"

    # If this is a PimpBunny video, resolve tokenized CDN URL if it's still a video page
    elif video.get("service") == "pimpbunny" or "pimpbunny" in domain.lower():
        raw_url = video.get("url")
        if raw_url and not is_direct_media_url(raw_url):
            try:
                direct_url = await _resolve_pimpbunny_direct_url(raw_url, video, client=client)
                if not direct_url:
                    return "error_html"
                url = direct_url
                filepath = output_dir / f"{video['id']}_{video['name']}"
                logger.info(f"Resolved PimpBunny direct URL: {raw_url} -> {url[:60]}...")
            except Exception as e:
                logger.error(f"Failed to resolve PimpBunny direct URL for {raw_url}: {e}")
                return "error_html"

        headers["Referer"] = f"https://{domain}/"
        headers["Accept"] = "*/*"

    # If this is a Gofile video, attach accountToken cookie & matching Referer/User-Agent
    elif video.get("service") == "gofile" or "gofile.io" in domain.lower():
        from gofile_scraper import build_gofile_media_headers

        headers.update(
            build_gofile_media_headers(
                account_token=video.get("gofile_token", ""),
                user_agent=video.get("gofile_user_agent", ""),
            )
        )

    # If this is a Bunkr video, resolve the direct CDN signed URL dynamically
    elif video.get("service") == "bunkr" or video.get("bunkr_f_url") or _is_bunkr_host(domain, include_cdn=False):
        f_url = video.get("bunkr_f_url") or url
        try:
            url, resolved_name = await resolve_bunkr_direct_url(f_url, headers, client=client)
            if resolved_name:
                video["name"] = sanitize(resolved_name)
                filepath = output_dir / f"{video['id']}_{video['name']}"
            logger.info(f"Resolved Bunkr direct URL: {f_url} -> {url[:60]}...")
            
            # Apply Bunkr CDN download headers
            _apply_bunkr_media_headers(headers)
        except Exception as e:
            logger.error(f"Failed to resolve Bunkr direct URL for {f_url}: {e}")
            return "error_html"

    # Universal Web Video Resolution if still a webpage URL
    elif url and not is_direct_media_url(url):
        try:
            item = await extract_universal_video(url, client=client)
            if item and item.get("url"):
                url = item["url"]
                video["url"] = item["url"]
                if item.get("fallback_urls"):
                    video["fallback_urls"] = list(item["fallback_urls"])
                if item.get("name"):
                    video["name"] = sanitize(item["name"])
                    filepath = output_dir / f"{video['id']}_{video['name']}"
                if item.get("thumbnail") and not video.get("thumbnail"): video["thumbnail"] = item["thumbnail"]
                logger.info(f"Resolved universal direct URL: {video.get('name')} -> {url[:60]}...")
        except Exception as e:
            logger.error(f"Failed to resolve universal direct URL for {url}: {e}")
            return "error_html"

    # If stream is HLS/DASH (.m3u8, .mpd), download and mux via yt-dlp
    if any(x in url.lower() for x in (".m3u8", ".mpd")) and HAS_YTDLP:
        try:
            os.makedirs(output_dir, exist_ok=True)
            logger.info(f"Downloading HLS/segmented stream via yt-dlp: {url[:60]}...")
            loop = asyncio.get_running_loop()
            def _ytdl_download():
                last_hook_time = [0.0]
                def _hook(d):
                    if d.get('status') == 'downloading' and progress_callback:
                        now = time.time()
                        if now - last_hook_time[0] >= 1.5:
                            last_hook_time[0] = now
                            dl = d.get('downloaded_bytes', 0)
                            tot = d.get('total_bytes') or d.get('total_bytes_estimate', 0)
                            try:
                                res = progress_callback(dl, tot)
                                if asyncio.iscoroutine(res):
                                    asyncio.run_coroutine_threadsafe(res, loop)
                            except Exception: pass

                ydl_opts = {
                    'outtmpl': str(filepath),
                    'quiet': True,
                    'no_warnings': True,
                    'overwrites': True,
                    'format': 'bestvideo[ext=mp4]+bestaudio[ext=m4a]/best[ext=mp4]/best',
                    'progress_hooks': [_hook],
                    'http_headers': headers,
                    'concurrent_fragment_downloads': 10,
                    'buffersize': 1024 * 1024,
                    'retries': 10,
                    'fragment_retries': 10,
                }
                with yt_dlp.YoutubeDL(ydl_opts) as ydl:
                    ydl.download([url])

            await asyncio.to_thread(_ytdl_download)
            if filepath.exists() and filepath.stat().st_size >= MIN_FILE_SIZE:
                return True
        except Exception as e:
            logger.error(f"yt-dlp download failed for {video.get('name')}: {e}")

    candidate_urls = [url] + [u for u in (video.get("fallback_urls") or []) if u and u != url]
    base_headers = dict(headers)

    async def _prepare_candidate(cand_url: str) -> tuple[str, dict]:
        resolved_url = await resolve_redirect_url(cand_url, base_headers)
        if resolved_url and resolved_url != cand_url:
            logger.info(f"Redirect resolved: {cand_url} -> {resolved_url}")
            return resolved_url, _apply_redirect_headers(resolved_url, base_headers, referer, video)
        return cand_url, dict(base_headers)

    url, headers = await _prepare_candidate(candidate_urls[0])
    
    async def _download_multi_range(
        c: httpx.AsyncClient,
        initial_bytes: bytes,
        total_size: int,
        base_headers: dict,
        workers_count: int,
    ) -> bool:
        tmp_part = filepath.with_name(filepath.name + ".mrange")
        os.makedirs(output_dir, exist_ok=True)
        segment_size = 2 * 1024 * 1024
        downloaded_bytes = len(initial_bytes)
        last_cb_time = 0.0

        async def _notify(force: bool = False) -> None:
            nonlocal last_cb_time
            if not progress_callback:
                return
            now = time.time()
            if not force and now - last_cb_time < 1.5:
                return
            last_cb_time = now
            try:
                res = progress_callback(downloaded_bytes, total_size)
                if asyncio.iscoroutine(res):
                    await res
            except Exception:
                pass

        with open(tmp_part, "wb") as f_init:
            if initial_bytes:
                f_init.write(initial_bytes)
            f_init.truncate(total_size)

        try:
            with open(tmp_part, "r+b") as f_out, tqdm(
                total=total_size,
                initial=downloaded_bytes,
                unit="B",
                unit_scale=True,
                unit_divisor=1024,
                desc=f"   {video['name'][:30]}",
                position=pos,
                leave=False,
                ncols=80,
            ) as pbar:
                await _notify(force=True)
                ranges: list[tuple[int, int]] = []
                offset = len(initial_bytes)
                while offset < total_size:
                    end = min(total_size - 1, offset + segment_size - 1)
                    ranges.append((offset, end))
                    offset = end + 1

                range_q: asyncio.Queue = asyncio.Queue()
                for r in ranges:
                    range_q.put_nowait(r)

                async def _worker() -> None:
                    nonlocal downloaded_bytes
                    while True:
                        try:
                            seg_start, seg_end = range_q.get_nowait()
                        except asyncio.QueueEmpty:
                            return
                        cur_pos = seg_start
                        seg_attempt = 0
                        while cur_pos <= seg_end:
                            seg_hdrs = {
                                k: v for k, v in base_headers.items()
                                if k.lower() not in ("range", "accept-encoding")
                            }
                            seg_hdrs["Accept-Encoding"] = "identity"
                            seg_hdrs["Range"] = f"bytes={cur_pos}-{seg_end}"
                            try:
                                async with c.stream("GET", url, headers=seg_hdrs, timeout=60) as sr:
                                    if sr.status_code in (401, 403, 404, 429, 500, 502, 503, 504):
                                        raise IOError(f"HTTP {sr.status_code} on range {cur_pos}-{seg_end}")
                                    sr.raise_for_status()
                                    if sr.status_code != 206:
                                        raise IOError(f"Expected 206, got {sr.status_code}")
                                    async for chunk in sr.aiter_bytes(CHUNK_SIZE):
                                        if not chunk:
                                            continue
                                        need = (seg_end - cur_pos) + 1
                                        if need <= 0:
                                            break
                                        if len(chunk) > need:
                                            chunk = chunk[:need]
                                        f_out.seek(cur_pos)
                                        f_out.write(chunk)
                                        cur_pos += len(chunk)
                                        pbar.update(len(chunk))
                                        downloaded_bytes += len(chunk)
                                        await _notify()
                            except Exception as seg_err:
                                seg_attempt += 1
                                if seg_attempt >= 5:
                                    raise IOError(f"Segment {seg_start}-{seg_end} failed: {seg_err}") from seg_err
                                await asyncio.sleep(min(2 * seg_attempt, 8))

                worker_tasks = [
                    asyncio.create_task(_worker())
                    for _ in range(min(workers_count, max(1, len(ranges))))
                ]
                try:
                    await asyncio.gather(*worker_tasks)
                except Exception:
                    for wt in worker_tasks:
                        if not wt.done():
                            wt.cancel()
                    await asyncio.gather(*worker_tasks, return_exceptions=True)
                    raise

            if tmp_part.stat().st_size != total_size:
                raise ValueError(f"Incomplete multi-range download: {tmp_part.stat().st_size}/{total_size}")
            await _notify(force=True)
            os.replace(tmp_part, filepath)
            return True
        except Exception:
            if tmp_part.exists():
                try:
                    os.remove(tmp_part)
                except Exception:
                    pass
            raise

    async def _do_download(c: httpx.AsyncClient):
        use_multi = max(1, int(http_connections or 1))
        probe_bytes = 512 * 1024
        for attempt in range(1, MAX_RETRIES + 1):
            total_server_size = 0
            skip_retry_delay = False
            try:
                start_pos = 0
                if filepath.exists():
                    start_pos = filepath.stat().st_size

                use_probe_range = (start_pos == 0 and use_multi > 1)
                # Prepare Range request
                req_headers = headers.copy()
                req_headers["Accept-Encoding"] = "identity"
                if start_pos > 0:
                    req_headers["Range"] = f"bytes={start_pos}-"
                elif use_probe_range:
                    req_headers["Range"] = f"bytes=0-{probe_bytes - 1}"
                if _is_bunkr_host(url):
                    req_headers["Referer"] = BUNKR_DL_REFERER
                    req_headers["Origin"] = "https://bunkr.cr"

                async with c.stream("GET", url, headers=req_headers, timeout=60) as resp:
                    if resp.status_code == 416:
                        if use_probe_range:
                            use_multi = 1
                            skip_retry_delay = True
                            raise ValueError("Server rejected initial probe range; switching to single stream")
                        # Range not satisfiable: file might already be complete
                        if filepath.exists() and filepath.stat().st_size >= MIN_FILE_SIZE:
                            return True
                        else:
                            if filepath.exists(): os.remove(filepath)
                            raise ValueError("Range 416 error but file size mismatch. Restarting.")

                    if resp.status_code in (401, 403, 404):
                        logger.error(f"HTTP {resp.status_code} error when downloading {video['name']}")
                        return "error_html"

                    content_type = resp.headers.get("Content-Type", "").lower()
                    if "text/html" in content_type:
                        logger.error(f"Skipping {video['name']} (Received HTML instead of media)")
                        return "error_html"

                    content_range = resp.headers.get("Content-Range", "")
                    if content_range and "/" in content_range:
                        total_part = content_range.split("/")[-1].strip()
                        total_server_size = int(total_part) if total_part.isdigit() else 0
                    elif resp.status_code == 206 and not use_probe_range:
                        content_len = int(resp.headers.get("Content-Length", 0))
                        total_server_size = start_pos + content_len
                    elif resp.status_code != 206:
                        total_server_size = int(resp.headers.get("Content-Length", 0))

                    if use_probe_range and resp.status_code == 206 and total_server_size == 0:
                        use_multi = 1
                        skip_retry_delay = True
                        raise ValueError("206 response missing total size in Content-Range; switching to single stream")

                    if total_server_size > MAX_FILE_SIZE:
                        logger.warning(f"Skipping {video['name']} (Size: {total_server_size} bytes exceeds 2000MB limit)")
                        return "skipped_size"

                    if 0 < total_server_size < MIN_FILE_SIZE and start_pos == 0:
                        logger.warning(f"Skipping {video['name']} (Size: {total_server_size} bytes too small, likely broken)")
                        return "skipped_small"

                    if start_pos >= total_server_size and total_server_size > 0:
                        return True

                    if use_probe_range and resp.status_code == 206 and total_server_size >= 4 * 1024 * 1024:
                        init_buf = bytearray()
                        async for chunk in resp.aiter_bytes(CHUNK_SIZE):
                            if chunk:
                                init_buf.extend(chunk)
                        if len(init_buf) < min(probe_bytes, total_server_size):
                            raise ValueError("Truncated initial multi-range probe")
                        try:
                            return await _download_multi_range(
                                c, bytes(init_buf), total_server_size, headers, use_multi
                            )
                        except Exception as mr_err:
                            logger.warning(f"Multi-range download failed for {video['name']} ({mr_err}); falling back to single stream...")
                            use_multi = 1
                            skip_retry_delay = True
                            raise

                    is_resume = (start_pos > 0 and resp.status_code == 206)
                    mode = "ab" if is_resume else "wb"
                    if mode == "wb":
                        start_pos = 0

                    downloaded_bytes = start_pos
                    last_cb_time = 0.0
                    os.makedirs(output_dir, exist_ok=True)
                    with open(filepath, mode) as f:
                        with tqdm(
                            total=total_server_size if total_server_size > 0 else None,
                            initial=start_pos,
                            unit="B",
                            unit_scale=True,
                            unit_divisor=1024,
                            desc=f"   {video['name'][:30]}",
                            position=pos,
                            leave=False,
                            ncols=80
                        ) as pbar:
                            async for chunk in resp.aiter_bytes(CHUNK_SIZE):
                                f.write(chunk)
                                chunk_len = len(chunk)
                                pbar.update(chunk_len)
                                downloaded_bytes += chunk_len
                                if progress_callback:
                                    now = time.time()
                                    if now - last_cb_time >= 1.5:
                                        last_cb_time = now
                                        try:
                                            res = progress_callback(downloaded_bytes, total_server_size)
                                            if asyncio.iscoroutine(res):
                                                await res
                                        except Exception:
                                            pass
                    if progress_callback:
                        try:
                            res = progress_callback(downloaded_bytes, total_server_size)
                            if asyncio.iscoroutine(res):
                                await res
                        except Exception:
                            pass

                # Final verification
                if filepath.exists():
                    final_size = filepath.stat().st_size
                    if total_server_size > 0 and final_size < total_server_size:
                        raise ValueError(f"Incomplete download: {final_size}/{total_server_size} bytes")

                return True

            except Exception as e:
                if attempt < MAX_RETRIES:
                    if not skip_retry_delay:
                        logger.warning(f"Attempt {attempt}/{MAX_RETRIES} failed for {video['name']}: {e}. Retrying in {RETRY_DELAY}s...")
                        await asyncio.sleep(RETRY_DELAY)
                    else:
                        logger.info(f"Switching {video['name']} to single-stream download immediately...")
                else:
                    logger.error(f"Failed to download {video['name']} after {MAX_RETRIES} attempts: {e}")
                    if filepath.exists() and total_server_size > 0 and filepath.stat().st_size < total_server_size:
                        try: os.remove(filepath)
                        except: pass
                    return False
        return False

    async def _run_with_client(c: httpx.AsyncClient):
        nonlocal url, headers
        res = "error_html"
        for idx, cand_url in enumerate(candidate_urls):
            if idx > 0:
                url, headers = await _prepare_candidate(cand_url)
            res = await _do_download(c)
            if res != "error_html" or idx + 1 >= len(candidate_urls):
                return res
            logger.warning(f"Download candidate failed for {video['name']}, trying fallback quality...")
        return res

    if client:
        return await _run_with_client(client)
    else:
        async with httpx.AsyncClient(headers=headers, follow_redirects=True, timeout=60) as c:
            return await _run_with_client(c)

# ── CLI ──────────────────────────────────────────────────────────────────────

async def amain():
    parser = argparse.ArgumentParser(description="🎬 Multi-Source Video & Media Scraper (Async)")
    parser.add_argument("--url", "-u", help="Profile URL")
    parser.add_argument("--pages", "-p", help="Page range (e.g. 1-3)")
    parser.add_argument("--output", "-o", help="Output directory")
    parser.add_argument("--threads", "-t", type=int, default=4, help="Download concurrency (default: 4)")
    parser.add_argument("--crawl", action="store_true", help="Crawl creators list")
    parser.add_argument("--service", help="Filter crawler by service (onlyfans, fansly)")
    parser.add_argument("--name", help="Filter crawler by creator name")
    
    args = parser.parse_args()
    
    if not args.url and not args.crawl:
        print("\n🎬 Coomer.st Scraper - Interactive Mode")
        print("-" * 40)
        args.url = input("🔗 Enter Profile URL: ").strip()
        if not args.url:
            print("❌ URL is required.")
            return
            
        crawl_choice = input("🕷️  Crawl creators instead? (y/n): ").lower()
        if crawl_choice == 'y':
            args.crawl = True
            args.service = input("   Filter by service (onlyfans/fansly/etc, leave blank for all): ").strip() or None
            args.name = input("   Filter by name: ").strip() or None

    if args.crawl:
        domain = DEFAULT_DOMAIN
        found = await fetch_creators(domain, args.service, args.name)
        if not found:
            print("❌ No creators found matching filters.")
            return
        print(f"✅ Found {len(found)} creators. Top results:")
        for c in found[:15]:
            print(f"   [{c.get('service')}] {c.get('name')} -> https://{domain}/{c['service']}/user/{c['id']}")
        return

    if not args.pages and sys.stdin.isatty():
        try:
            args.pages = input("📄 Enter page range (e.g., 1-3, 5, or leave blank for all): ").strip() or None
        except (EOFError, KeyboardInterrupt):
            args.pages = None

    domain, service, user_id, post_id = parse_media_url(args.url)
    if not domain: return
        
    page_range = parse_page_range(args.pages)
    output_dir = Path(args.output or f"downloads/{service}_{user_id}")
    output_dir.mkdir(parents=True, exist_ok=True)

    print("=" * 60)
    print(f"🚀 Scraping: {service}/{user_id} on {domain} | Concurrency: {args.threads}")
    print("=" * 60)

    posts = await fetch_all_posts(domain, service, user_id, page_range, post_id=post_id)
    if not posts: return
    
    videos = extract_video_urls(domain, posts)
    if not videos:
        print("⚠ No videos found.")
        return

    print(f"📦 Found {len(videos)} videos. Initializing async download...")
    
    # Concurrent downloads with semaphore
    semaphore = asyncio.Semaphore(args.threads)
    
    async def wrapped_download(vid, i):
        async with semaphore:
            return await download_video(domain, vid, output_dir, (i % args.threads) + 1)

    overall_pbar = tqdm(total=len(videos), desc="Overall Progress", unit="vid", position=0, leave=True, ncols=80)
    
    tasks = [wrapped_download(vid, i) for i, vid in enumerate(videos)]
    
    success_count = 0
    for f in asyncio.as_completed(tasks):
        if await f:
            success_count += 1
        overall_pbar.update(1)
    
    overall_pbar.close()

    print("\n" + "=" * 60)
    print(f"🏁 Finished! Successfully downloaded: {success_count}/{len(videos)}")
    print(f"📂 Saved to: {output_dir.resolve()}")
    print("=" * 60)

# ── PimpBunny (integrated via pimpbunny_adapter) ─────────────────────────────
# The pimpbunny_scraper package lives next to this file under pimpbunny_scraper/
# and is exposed by pimpbunny_adapter.py (same directory).


async def _resolve_pimpbunny_direct_url(raw_url: str, video: dict, client: httpx.AsyncClient = None) -> str:
    """Resolve a PimpBunny video page URL to its direct CDN MP4 URL, falling back to Scrapling if challenged."""
    from pimpbunny_adapter import _parse_pimpbunny_video_html, fetch_pimpbunny_all_posts

    item: dict = {}
    try:
        items = await fetch_pimpbunny_all_posts(raw_url, service="pimpbunny", client=client)
        item = items[0] if items else {}
    except Exception as exc:
        if "bunny shield" in str(exc).lower() and HAS_SCRAPLING:
            s_status, s_url, s_html = await scrapling_fetch_html(raw_url, stealth=True)
            if s_status == 200 and s_html:
                item = _parse_pimpbunny_video_html(s_url, s_html, service="pimpbunny")
            else:
                raise
        else:
            raise

    direct_url = item.get("url") or ""
    if direct_url and is_direct_media_url(direct_url):
        video["url"] = direct_url
    else:
        return ""
    if item.get("name"):
        video["name"] = sanitize(item["name"])
    for field in ("thumbnail", "poster", "title", "duration", "actors"):
        if item.get(field) and not video.get(field):
            video[field] = item[field]
    return direct_url


async def fetch_pimpbunny_post(domain: str, user_id: str, post_id: str) -> list[dict]:
    """Fetch a single PimpBunny video page into the bot's video-dict format."""
    from pimpbunny_adapter import fetch_pimpbunny_all_posts

    url = f"https://{domain}/videos/{post_id}/"
    items = await fetch_pimpbunny_all_posts(url, service="pimpbunny")
    return items


async def fetch_pimpbunny_listing(domain: str, user_id: str, page_range=None) -> list[dict]:
    """Fetch a PimpBunny catalog listing (category / model / homepage) into video-dict format."""
    from pimpbunny_adapter import fetch_pimpbunny_all_posts

    base_url = f"https://{domain}/" if user_id == "home" else f"https://{domain}/{user_id.strip('/')}/"
    items = await fetch_pimpbunny_all_posts(base_url, page_range=page_range, service="pimpbunny")
    return items


# ── PornHub (integrated via pornhub_scraper) ─────────────────────────────────


async def fetch_pornhub_post(domain: str, user_id: str, post_id: str) -> list[dict]:
    """Fetch a single PornHub video page into the bot's video-dict format."""
    from pornhub_scraper import fetch_pornhub_all_posts

    url = f"https://{domain}/view_video.php?viewkey={post_id}"
    return await fetch_pornhub_all_posts(url, service="pornhub")


async def fetch_pornhub_listing(domain: str, user_id: str, page_range=None) -> list[dict]:
    """Fetch a PornHub model / pornstar / playlist / catalog listing into video-dict format."""
    from pornhub_scraper import fetch_pornhub_all_posts

    if user_id == "home":
        base_url = f"https://{domain}/"
    elif user_id.startswith("search/"):
        term = user_id.split("/", 1)[1]
        base_url = f"https://{domain}/video/search?search={term}"
    else:
        base_url = f"https://{domain}/{user_id.strip('/')}"
    return await fetch_pornhub_all_posts(base_url, page_range=page_range, service="pornhub")


# ── Gofile (integrated via gofile_scraper + Scrapling) ───────────────────────


async def fetch_gofile_listing(domain: str, user_id: str, page_range=None) -> list[dict]:
    """Fetch a Gofile share folder via Scrapling into video-dict format."""
    from gofile_scraper import fetch_gofile_all_posts

    base_url = f"https://{domain}/d/{user_id.strip('/')}"
    return await fetch_gofile_all_posts(base_url, page_range=page_range, service="gofile")


# ── Beeg (integrated via beeg_scraper) ───────────────────────────────────────


async def _resolve_beeg_video_entry(video: dict, client: httpx.AsyncClient = None) -> str:
    """Resolve a Beeg video page URL to its H.264 HLS .m3u8 URL and enrich metadata."""
    from beeg_scraper import resolve_beeg_direct_url

    raw_url = video.get("url") or video.get("beeg_url") or video.get("webpage_url") or ""
    if not raw_url or is_direct_media_url(raw_url):
        return raw_url
    direct_url, resolved_name, meta = await resolve_beeg_direct_url(raw_url, client=client)
    if not direct_url:
        return ""
    video["url"] = direct_url
    if resolved_name:
        video["name"] = sanitize(resolved_name)
    for field in ("thumbnail", "poster", "title", "duration", "actors"):
        if meta.get(field) and not video.get(field):
            video[field] = meta[field]
    return direct_url


async def fetch_beeg_post(domain: str, user_id: str, post_id: str) -> list[dict]:
    """Fetch a single Beeg video page into the bot's video-dict format."""
    from beeg_scraper import fetch_beeg_all_posts

    url = f"https://{domain}/-0{post_id}"
    return await fetch_beeg_all_posts(url, service="beeg")


async def fetch_beeg_listing(domain: str, user_id: str, page_range=None) -> list[dict]:
    """Fetch a Beeg creator, tag, or homepage listing into video-dict format."""
    from beeg_scraper import fetch_beeg_all_posts

    if not user_id or user_id == "index":
        base_url = f"https://{domain}/"
    else:
        base_url = f"https://{domain}/{user_id.strip('/')}"
    return await fetch_beeg_all_posts(base_url, page_range=page_range, service="beeg")


# ── HQPorner (integrated via hqporner_scraper) ──────────────────────────────


async def _resolve_hqporner_video_entry(video: dict, headers: dict, client: httpx.AsyncClient = None) -> str:
    """Resolve an HQPorner video page URL to a progressive MP4 URL and update stream headers."""
    from hqporner_scraper import resolve_hqporner_direct_url

    raw_url = video.get("url") or video.get("hqporner_url") or video.get("webpage_url") or ""
    if not raw_url:
        return ""
    if is_direct_media_url(raw_url):
        headers["Referer"] = "https://mydaddy.cc/"
        headers["Accept"] = "*/*"
        return raw_url
    direct_url, resolved_name, meta = await resolve_hqporner_direct_url(raw_url, client=client)
    if not direct_url:
        return ""
    video["url"] = direct_url
    if resolved_name:
        video["name"] = sanitize(resolved_name)
    for field in ("thumbnail", "poster", "title", "duration", "actors"):
        if meta.get(field) and not video.get(field):
            video[field] = meta[field]
    if isinstance(meta.get("media_headers"), dict):
        headers.update(meta["media_headers"])
    else:
        headers["Referer"] = "https://mydaddy.cc/"
        headers["Accept"] = "*/*"
    return direct_url


async def fetch_hqporner_post(domain: str, user_id: str, post_id: str) -> list[dict]:
    """Fetch a single HQPorner video page into the bot's video-dict format."""
    from hqporner_scraper import fetch_hqporner_all_posts

    url = f"https://{domain}/hdporn/{post_id.lstrip('/')}"
    return await fetch_hqporner_all_posts(url, service="hqporner")


async def fetch_hqporner_listing(domain: str, user_id: str, page_range=None) -> list[dict]:
    """Fetch an HQPorner search, category, actress, top, or homepage listing."""
    from urllib.parse import quote_plus
    from hqporner_scraper import fetch_hqporner_all_posts

    if not user_id or user_id == "home":
        base_url = f"https://{domain}/"
    elif user_id.startswith("search/"):
        term = user_id.split("/", 1)[1]
        base_url = f"https://{domain}/?q={quote_plus(term)}"
    else:
        base_url = f"https://{domain}/{user_id.strip('/')}"
    return await fetch_hqporner_all_posts(base_url, page_range=page_range, service="hqporner")


# ── FullPorner (integrated via fullporner_scraper) ──────────────────────────


async def _resolve_fullporner_video_entry(video: dict, headers: dict, client: httpx.AsyncClient = None) -> str:
    """Resolve a FullPorner watch URL to a progressive MP4 URL and update stream headers."""
    from fullporner_scraper import resolve_fullporner_direct_url

    raw_url = video.get("url") or video.get("fullporner_url") or video.get("webpage_url") or ""
    if not raw_url:
        return ""
    if is_direct_media_url(raw_url):
        headers["Referer"] = "https://fullporner.com/"
        headers["Accept"] = "*/*"
        return raw_url
    direct_url, resolved_name, meta = await resolve_fullporner_direct_url(raw_url, client=client)
    if not direct_url:
        return ""
    video["url"] = direct_url
    if resolved_name:
        video["name"] = sanitize(resolved_name)
    for field in ("thumbnail", "poster", "title", "duration", "actors"):
        if meta.get(field) and not video.get(field):
            video[field] = meta[field]
    if meta.get("fallback_urls") and not video.get("fallback_urls"):
        video["fallback_urls"] = list(meta["fallback_urls"])
    if isinstance(meta.get("media_headers"), dict):
        headers.update(meta["media_headers"])
    else:
        headers["Referer"] = "https://fullporner.com/"
        headers["Accept"] = "*/*"
    return direct_url


async def fetch_fullporner_post(domain: str, user_id: str, post_id: str) -> list[dict]:
    """Fetch a single FullPorner watch video page into the bot's video-dict format."""
    from fullporner_scraper import fetch_fullporner_all_posts

    url = f"https://{domain}/watch/{post_id.lstrip('/')}"
    return await fetch_fullporner_all_posts(url, service="fullporner")


async def fetch_fullporner_listing(domain: str, user_id: str, page_range=None) -> list[dict]:
    """Fetch a FullPorner pornstar, category, search, or homepage listing."""
    from urllib.parse import quote_plus
    from fullporner_scraper import fetch_fullporner_all_posts

    if not user_id or user_id == "home":
        base_url = f"https://{domain}/"
    elif user_id.startswith("search/"):
        term = user_id.split("/", 1)[1]
        base_url = f"https://{domain}/search?q={quote_plus(term)}"
    else:
        base_url = f"https://{domain}/{user_id.strip('/')}"
    return await fetch_fullporner_all_posts(base_url, page_range=page_range, service="fullporner")


if __name__ == "__main__":
    logging.basicConfig(level=logging.ERROR)
    try:
        asyncio.run(amain())
    except KeyboardInterrupt:
        pass
