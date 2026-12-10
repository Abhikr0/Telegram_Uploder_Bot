#!/usr/bin/env python3
"""Gofile Scraper & Bot Pipeline Adapter (powered by Scrapling).

Uses Scrapling's ``AsyncStealthySession`` (Chromium + stealth patches) to load
Gofile folder pages (e.g. ``https://gofile.io/d/KV9cYA``), let Gofile's own
client JS generate valid ``X-Website-Token`` headers, capture the ``/contents``
API responses across all pages (and optional subfolders), and extract direct
download URLs along with the matching ``accountToken`` cookie.

Can be used both:
1. Imported by ``scraper.py`` and ``bot.py``.
2. Run standalone as a CLI tool (without starting the Telegram bot):
       .venv/bin/python gofile_scraper.py "https://gofile.io/d/KV9cYA" --json gofile.json
"""

from __future__ import annotations

import argparse
import asyncio
import json
import logging
import os
import re
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple
from urllib.parse import parse_qs, urlparse

from ai_caption import sanitize_filename as _ai_sanitize_filename

try:
    from scrapling.fetchers import AsyncStealthySession

    HAS_SCRAPLING = True
except ImportError:
    AsyncStealthySession = None  # type: ignore[assignment]
    HAS_SCRAPLING = False

DEFAULT_DOMAIN = "gofile.io"
DEFAULT_USER_DATA_DIR = Path(__file__).resolve().parent / ".gofile_browser_profile"
VIDEO_EXTENSIONS = {
    ".mp4",
    ".mov",
    ".avi",
    ".mkv",
    ".wmv",
    ".webm",
    ".m4v",
    ".flv",
    ".ts",
    ".m2ts",
}

logger = logging.getLogger(__name__)


def is_gofile_domain(domain: str) -> bool:
    host = (domain or "").split(":", 1)[0].strip().lower()
    return host == "gofile.io" or host.endswith(".gofile.io")


def parse_gofile_url(url: str) -> Tuple[str, str, str, Optional[str]]:
    """Parse a Gofile URL into ``(domain, service, content_id, post_id)``."""
    raw = (url or "").strip()
    if not raw.startswith(("http://", "https://")):
        raw = "https://" + raw
    parsed = urlparse(raw)
    domain = parsed.netloc or DEFAULT_DOMAIN
    parts = [p for p in parsed.path.rstrip("/").split("/") if p]
    if len(parts) >= 2 and parts[0].lower() == "d":
        content_id = parts[1].strip()
    elif parts:
        content_id = parts[-1].strip()
    else:
        content_id = "home"
    return domain, "gofile", content_id, None


def _is_video_entry(item: Dict[str, Any]) -> bool:
    name = str(item.get("name") or "").lower()
    mimetype = str(item.get("mimetype") or "").lower()
    if mimetype.startswith("video/"):
        return True
    return any(name.endswith(ext) for ext in VIDEO_EXTENSIONS)


def _extract_page_num(resp_url: str, payload: Dict[str, Any]) -> int:
    meta = payload.get("metadata") or {}
    if meta.get("page") is not None:
        try:
            return int(meta["page"])
        except (TypeError, ValueError):
            pass
    qs = parse_qs(urlparse(resp_url).query)
    if qs.get("page") and qs["page"][0].isdigit():
        return int(qs["page"][0])
    return 1


def gofile_children_to_video_dicts(
    payload: Dict[str, Any],
    folder_url: str,
    account_token: str = "",
    user_agent: str = "",
    videos_only: bool = True,
) -> Tuple[List[Dict[str, Any]], List[str]]:
    """Convert a Gofile ``/contents`` JSON payload into bot video dicts + subfolder codes."""
    data = payload.get("data") or {}
    folder_name = str(data.get("name") or data.get("code") or "gofile").strip()
    children = data.get("children") or {}
    if isinstance(children, list):
        entries = children
    elif isinstance(children, dict):
        entries = list(children.values())
    else:
        entries = []

    items: List[Dict[str, Any]] = []
    subfolders: List[str] = []

    for child in entries:
        if not isinstance(child, dict):
            continue
        ctype = str(child.get("type") or "").lower()
        if ctype == "folder":
            sub_code = str(child.get("code") or child.get("id") or "").strip()
            if sub_code:
                subfolders.append(sub_code)
            continue
        if ctype != "file":
            continue
        if videos_only and not _is_video_entry(child):
            continue

        raw_name = str(child.get("name") or child.get("id") or "video.mp4").strip()
        stem = Path(raw_name).stem or "video"
        ext = Path(raw_name).suffix or ".mp4"
        safe_name = _ai_sanitize_filename(stem, ext=ext)
        link = str(child.get("link") or "").strip()
        if not link:
            continue
        thumb = child.get("thumbnail")
        item_id = str(child.get("id") or safe_name)

        items.append(
            {
                "id": item_id,
                "service": "gofile",
                "name": safe_name,
                "title": stem,
                "content": "",
                "url": link,
                "webpage_url": folder_url,
                "thumbnail": thumb,
                "poster": thumb,
                "actors": [],
                "platform": "gofile",
                "duration": 0,
                "user": folder_name,
                "size": int(child.get("size") or 0),
                "mimetype": str(child.get("mimetype") or ""),
                "gofile_token": account_token,
                "gofile_user_agent": user_agent,
                "file": {"path": link, "name": safe_name},
            }
        )

    return items, subfolders


def build_gofile_media_headers(
    account_token: str = "",
    user_agent: str = "",
) -> Dict[str, str]:
    headers = {
        "User-Agent": user_agent
        or (
            "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) "
            "AppleWebKit/537.36 (KHTML, like Gecko) "
            "Chrome/129.0.0.0 Safari/537.36"
        ),
        "Accept": "*/*",
        "Accept-Language": "en-US,en;q=0.9",
        "Origin": "https://gofile.io",
        "Referer": "https://gofile.io/",
        "Connection": "keep-alive",
    }
    if account_token:
        headers["Cookie"] = f"accountToken={account_token}"
    return headers


async def _scrape_folder_with_session(
    session: Any,
    folder_url: str,
    content_id: str,
    page_range: Optional[Tuple[int, int]] = None,
    videos_only: bool = True,
    recursive: bool = True,
    visited: Optional[set[str]] = None,
) -> List[Dict[str, Any]]:
    if visited is None:
        visited = set()
    if content_id in visited:
        return []
    visited.add(content_id)

    captured_pages: Dict[int, Dict[str, Any]] = {}
    token_state = {"token": "", "user_agent": ""}

    async def setup(page: Any) -> None:
        def on_req(req: Any) -> None:
            if "api.gofile.io/contents/" in req.url:
                auth = req.headers.get("authorization", "")
                if auth.lower().startswith("bearer "):
                    token_state["token"] = auth[7:].strip()
                ua = req.headers.get("user-agent", "")
                if ua:
                    token_state["user_agent"] = ua

        async def on_resp(resp: Any) -> None:
            if "api.gofile.io/accounts" in resp.url and resp.status == 200:
                try:
                    j = await resp.json()
                    tok = (j.get("data") or {}).get("token")
                    if tok and not token_state["token"]:
                        token_state["token"] = tok
                except Exception:
                    pass
            if f"api.gofile.io/contents/{content_id}" in resp.url and resp.status == 200:
                try:
                    j = await resp.json()
                    if isinstance(j, dict) and j.get("status") == "ok":
                        p_num = _extract_page_num(resp.url, j)
                        captured_pages[p_num] = j
                except Exception:
                    pass

        page.on("request", on_req)
        page.on("response", on_resp)

    start_p, end_p = page_range if page_range else (1, None)

    async def action(page: Any) -> None:
        for _ in range(40):
            if start_p in captured_pages or 1 in captured_pages:
                break
            await page.wait_for_timeout(400)

        first_key = start_p if start_p in captured_pages else (1 if 1 in captured_pages else None)
        if first_key is None:
            return

        meta = captured_pages[first_key].get("metadata") or {}
        total_pages = int(meta.get("totalPages") or 1)
        target_end = min(total_pages, end_p) if end_p else total_pages

        cur_page = first_key
        while cur_page < target_end:
            next_p = cur_page + 1
            btn = page.locator('[data-action="page-next"]').first
            if await btn.count() == 0 or not await btn.is_enabled():
                break
            await btn.click()
            for _ in range(40):
                if next_p in captured_pages:
                    break
                await page.wait_for_timeout(300)
            if next_p not in captured_pages:
                break
            cur_page = next_p

    target_url = folder_url if start_p <= 1 else f"{folder_url.split('?')[0]}?page={start_p}"
    await session.fetch(
        target_url,
        network_idle=False,
        page_setup=setup,
        page_action=action,
    )

    if not token_state["token"]:
        env_tok = os.getenv("GOFILE_TOKEN", "").strip()
        if env_tok:
            token_state["token"] = env_tok

    all_items: List[Dict[str, Any]] = []
    seen_ids: set[str] = set()
    subfolders: List[str] = []

    for p_num in sorted(captured_pages):
        if page_range and not (page_range[0] <= p_num <= page_range[1]):
            continue
        items, subs = gofile_children_to_video_dicts(
            captured_pages[p_num],
            folder_url=folder_url,
            account_token=token_state["token"],
            user_agent=token_state["user_agent"],
            videos_only=videos_only,
        )
        for item in items:
            if item["id"] not in seen_ids:
                seen_ids.add(item["id"])
                all_items.append(item)
        for sub in subs:
            if sub not in subfolders:
                subfolders.append(sub)

    if recursive and subfolders:
        domain = urlparse(folder_url).netloc or DEFAULT_DOMAIN
        for sub_code in subfolders:
            sub_url = f"https://{domain}/d/{sub_code}"
            sub_items = await _scrape_folder_with_session(
                session,
                sub_url,
                sub_code,
                page_range=None,
                videos_only=videos_only,
                recursive=True,
                visited=visited,
            )
            for item in sub_items:
                if item["id"] not in seen_ids:
                    seen_ids.add(item["id"])
                    all_items.append(item)

    return all_items


async def fetch_gofile_all_posts(
    url: str,
    page_range: Optional[Tuple[int, int]] = None,
    service: str = "gofile",
    videos_only: bool = True,
    recursive: bool = True,
    user_data_dir: Optional[Path] = None,
    proxy: Optional[str] = None,
) -> List[Dict[str, Any]]:
    """Scrape a Gofile share folder using Scrapling's ``AsyncStealthySession``."""
    if not HAS_SCRAPLING or AsyncStealthySession is None:
        raise RuntimeError(
            "Scrapling is required for Gofile scraping. Install with: uv pip install 'scrapling[fetchers]' && scrapling install"
        )

    domain, _, content_id, _ = parse_gofile_url(url)
    folder_url = f"https://{domain}/d/{content_id}"
    profile_dir = Path(user_data_dir) if user_data_dir else DEFAULT_USER_DATA_DIR
    profile_dir.mkdir(parents=True, exist_ok=True)

    session_kwargs: Dict[str, Any] = {
        "headless": True,
        "user_data_dir": str(profile_dir),
        "timeout": 45000,
    }
    proxy_url = proxy or os.getenv("GOFILE_PROXY") or os.getenv("HTTPS_PROXY") or os.getenv("HTTP_PROXY")
    if proxy_url:
        session_kwargs["proxy"] = proxy_url

    async with AsyncStealthySession(**session_kwargs) as session:
        return await _scrape_folder_with_session(
            session,
            folder_url=folder_url,
            content_id=content_id,
            page_range=page_range,
            videos_only=videos_only,
            recursive=recursive,
        )


def export_json(items: List[Dict[str, Any]], path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(items, indent=2, ensure_ascii=False), encoding="utf-8")


async def _cli_main(args: argparse.Namespace) -> int:
    page_range: Optional[Tuple[int, int]] = None
    if args.pages:
        if "-" in args.pages:
            s, e = map(int, args.pages.split("-", 1))
            page_range = (s, e)
        else:
            p = int(args.pages)
            page_range = (p, p)

    items = await fetch_gofile_all_posts(
        args.url,
        page_range=page_range,
        videos_only=not args.all_files,
        recursive=not args.no_recursive,
        proxy=args.proxy,
    )
    if not items:
        print("No files found.")
        return 1

    total_mb = sum(i.get("size", 0) for i in items) / (1024 * 1024)
    print(f"Found {len(items)} file(s) ({total_mb:.1f} MB total):")
    for idx, item in enumerate(items[:25], 1):
        mb = item.get("size", 0) / (1024 * 1024)
        print(f"  {idx:3d}. [{mb:6.1f} MB] {item['name']} -> {item['url']}")
    if len(items) > 25:
        print(f"  ... and {len(items) - 25} more.")

    if args.json:
        export_json(items, Path(args.json))
        print(f"Saved JSON to {args.json}")

    if args.download:
        import scraper

        domain, service, content_id, _ = parse_gofile_url(args.url)
        out_dir = Path(args.output or f"downloads/{service}_{content_id}")
        out_dir.mkdir(parents=True, exist_ok=True)
        sem = asyncio.Semaphore(max(1, args.threads))

        async def _dl(vid: Dict[str, Any], pos: int) -> bool:
            async with sem:
                res = await scraper.download_video(domain, vid, out_dir, pos=pos)
                return bool(res is True)

        results = await asyncio.gather(*(_dl(v, i + 1) for i, v in enumerate(items)))
        ok = sum(1 for r in results if r)
        print(f"Downloaded {ok}/{len(items)} file(s) into {out_dir}")

    return 0


def main() -> None:
    parser = argparse.ArgumentParser(description="Gofile folder scraper (Scrapling)")
    parser.add_argument("url", help="Gofile folder URL (e.g. https://gofile.io/d/KV9cYA)")
    parser.add_argument("--pages", help="Page range (e.g. 1-2 or 1)")
    parser.add_argument("--all-files", action="store_true", help="Include non-video files too")
    parser.add_argument("--no-recursive", action="store_true", help="Do not recurse into subfolders")
    parser.add_argument("--json", help="Export scraped metadata to JSON file")
    parser.add_argument("--download", action="store_true", help="Download all scraped files")
    parser.add_argument("--output", help="Download output directory")
    parser.add_argument("--threads", type=int, default=3, help="Concurrent downloads")
    parser.add_argument("--proxy", help="Optional HTTP/SOCKS proxy URL")
    args = parser.parse_args()

    logging.basicConfig(level=logging.INFO, format="%(levelname)s: %(message)s")
    raise SystemExit(asyncio.run(_cli_main(args)))


__all__ = [
    "DEFAULT_DOMAIN",
    "HAS_SCRAPLING",
    "is_gofile_domain",
    "parse_gofile_url",
    "gofile_children_to_video_dicts",
    "build_gofile_media_headers",
    "fetch_gofile_all_posts",
    "export_json",
]

if __name__ == "__main__":
    main()
