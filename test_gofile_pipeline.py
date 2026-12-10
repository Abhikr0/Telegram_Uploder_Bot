import asyncio
import json
import tempfile
import unittest
from pathlib import Path
from unittest import mock

import bot
import gofile_scraper
import scraper


class TestGofileAndScraplingPipeline(unittest.TestCase):
    def test_url_parsing(self):
        cases = [
            ("https://gofile.io/d/KV9cYA", ("gofile.io", "gofile", "KV9cYA", None)),
            ("https://gofile.io/d/KV9cYA/", ("gofile.io", "gofile", "KV9cYA", None)),
            ("https://gofile.io/d/KV9cYA?page=2", ("gofile.io", "gofile", "KV9cYA", None)),
        ]
        for url, expected in cases:
            self.assertEqual(gofile_scraper.parse_gofile_url(url), expected)
            self.assertEqual(scraper.parse_media_url(url), expected)

        # Direct CDN file URL should stay "direct"
        direct = scraper.parse_media_url(
            "https://cold7.gofile.io/download/web/32f09355-9db2-47ba-8b00-999881691b52/clip.mp4"
        )
        self.assertEqual(direct[1], "direct")

    def test_gofile_children_conversion_and_headers(self):
        payload = {
            "status": "ok",
            "data": {
                "id": "folder-1",
                "name": "Videos",
                "code": "KV9cYA",
                "childrenCount": 3,
                "children": {
                    "vid1": {
                        "id": "vid1",
                        "type": "file",
                        "name": "clip_one.mp4",
                        "size": 12457156,
                        "mimetype": "video/x-m4v",
                        "link": "https://cold7.gofile.io/download/web/vid1/clip_one.mp4",
                        "thumbnail": "https://cold7.gofile.io/download/web/vid1/thumb_1",
                    },
                    "txt1": {
                        "id": "txt1",
                        "type": "file",
                        "name": "readme.txt",
                        "size": 128,
                        "mimetype": "text/plain",
                        "link": "https://cold7.gofile.io/download/web/txt1/readme.txt",
                    },
                    "sub1": {
                        "id": "sub-id",
                        "type": "folder",
                        "code": "SUB123",
                        "name": "Bonus",
                    },
                },
            },
        }
        vids, subs = gofile_scraper.gofile_children_to_video_dicts(
            payload,
            folder_url="https://gofile.io/d/KV9cYA",
            account_token="tok123",
            user_agent="UA/1.0",
            videos_only=True,
        )
        self.assertEqual(len(vids), 1)
        self.assertEqual(subs, ["SUB123"])
        self.assertEqual(vids[0]["id"], "vid1")
        self.assertEqual(vids[0]["name"], "clip_one.mp4")
        self.assertEqual(vids[0]["gofile_token"], "tok123")
        self.assertEqual(vids[0]["user"], "Videos")

        all_files, _ = gofile_scraper.gofile_children_to_video_dicts(
            payload,
            folder_url="https://gofile.io/d/KV9cYA",
            account_token="tok123",
            videos_only=False,
        )
        self.assertEqual(len(all_files), 2)

        hdrs = gofile_scraper.build_gofile_media_headers("tok123", "UA/1.0")
        self.assertEqual(hdrs["Cookie"], "accountToken=tok123")
        self.assertEqual(hdrs["Referer"], "https://gofile.io/")
        self.assertEqual(hdrs["User-Agent"], "UA/1.0")

    def test_extract_video_urls_preserves_gofile_token(self):
        posts = [
            {
                "id": "vid1",
                "service": "gofile",
                "name": "clip_one.mp4",
                "title": "clip_one",
                "url": "https://cold7.gofile.io/download/web/vid1/clip_one.mp4",
                "webpage_url": "https://gofile.io/d/KV9cYA",
                "gofile_token": "tok123",
                "gofile_user_agent": "UA/1.0",
                "user": "Videos",
            }
        ]
        extracted = scraper.extract_video_urls("gofile.io", posts)
        self.assertEqual(len(extracted), 1)
        self.assertEqual(extracted[0]["gofile_token"], "tok123")
        self.assertEqual(extracted[0]["gofile_user_agent"], "UA/1.0")
        self.assertTrue(callable(bot.gofile_command_handler))

    def test_scrapling_fallback_in_universal_extractor(self):
        fake_html = '<html><body><video src="https://cdn.example.com/demo.mp4"></video></body></html>'

        class FakeResp:
            status_code = 403
            text = "<html><title>Just a moment...</title></html>"
            url = "https://protected.example.com/watch/1"

        class FakeClient:
            async def get(self, *args, **kwargs):
                return FakeResp()

            async def aclose(self):
                return None

        async def run():
            with (
                mock.patch.object(scraper, "HAS_SCRAPLING", True),
                mock.patch.object(scraper.httpx, "AsyncClient", return_value=FakeClient()),
                mock.patch.object(
                    scraper,
                    "scrapling_fetch_html",
                    return_value=(200, "https://protected.example.com/watch/1", fake_html),
                ),
            ):
                return await scraper.extract_universal_video("https://protected.example.com/watch/1")

        res = asyncio.run(run())
        self.assertEqual(res["url"], "https://cdn.example.com/demo.mp4")

        with tempfile.TemporaryDirectory() as tmp:
            jpath = Path(tmp) / "out.json"
            gofile_scraper.export_json([res], jpath)
            self.assertEqual(json.loads(jpath.read_text())[0]["url"], "https://cdn.example.com/demo.mp4")


if __name__ == "__main__":
    unittest.main()
