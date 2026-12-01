import asyncio
import importlib
import inspect
import json
import os
import tempfile
import unittest
from pathlib import Path
from unittest import mock

import httpx

import bot
import fasttelethon


class TestTermuxCompatibility(unittest.TestCase):
    def test_supabase_rest_client_insert_and_count(self):
        captured = []

        def handler(request: httpx.Request) -> httpx.Response:
            captured.append((request.method, str(request.url), dict(request.headers), request.content))
            if request.method == "POST":
                return httpx.Response(201)
            if request.method == "GET":
                return httpx.Response(206, headers={"Content-Range": "0-0/42"})
            return httpx.Response(404)

        transport = httpx.MockTransport(handler)
        orig_async_client = httpx.AsyncClient

        def mock_async_client(*args, **kwargs):
            kwargs["transport"] = transport
            return orig_async_client(*args, **kwargs)

        async def run():
            client = bot.SupabaseRestClient("https://example.supabase.co/", "test-key")
            with mock.patch("bot.httpx.AsyncClient", side_effect=mock_async_client):
                await client.insert("media", {"id": "1", "title": "hello"})
                total = await client.count("media")
            return total

        total = asyncio.run(run())
        self.assertEqual(total, 42)
        self.assertEqual(len(captured), 2)
        self.assertEqual(captured[0][0], "POST")
        self.assertEqual(captured[0][1], "https://example.supabase.co/rest/v1/media")
        self.assertEqual(captured[0][2]["apikey"], "test-key")
        self.assertEqual(captured[1][0], "GET")
        self.assertEqual(captured[1][1], "https://example.supabase.co/rest/v1/media?select=id")

    def test_supabase_rest_client_empty_table_416(self):
        transport = httpx.MockTransport(
            lambda req: httpx.Response(416, headers={"Content-Range": "*/0"})
        )
        orig_async_client = httpx.AsyncClient

        async def run():
            client = bot.SupabaseRestClient("https://example.supabase.co", "test-key")
            with mock.patch(
                "bot.httpx.AsyncClient",
                side_effect=lambda *a, **kw: orig_async_client(*a, transport=transport, **kw),
            ):
                return await client.count("media")

        self.assertEqual(asyncio.run(run()), 0)

    def test_supabase_rest_client_upsert_select_delete(self):
        captured = []

        def handler(request: httpx.Request) -> httpx.Response:
            captured.append((request.method, str(request.url), dict(request.headers), request.content))
            if request.method == "POST":
                return httpx.Response(201)
            if request.method == "GET":
                return httpx.Response(200, json=[{"topic_id": 47, "title": "Dainty Wilder"}])
            if request.method == "DELETE":
                return httpx.Response(204)
            return httpx.Response(404)

        transport = httpx.MockTransport(handler)
        orig_async_client = httpx.AsyncClient

        async def run():
            client = bot.SupabaseRestClient("https://example.supabase.co", "test-key")
            with mock.patch(
                "bot.httpx.AsyncClient",
                side_effect=lambda *a, **kw: orig_async_client(*a, transport=transport, **kw),
            ):
                await client.upsert("forum_topics", [], on_conflict="chat_id,topic_id")
                await client.upsert(
                    "forum_topics",
                    {"chat_id": -1004425382912, "topic_id": 47, "title": "Dainty Wilder"},
                    on_conflict="chat_id,topic_id",
                    ignore_duplicates=True,
                )
                rows = await client.select("forum_topics", params={"chat_id": "eq.-1004425382912"})
                await client.delete("forum_topics", params={"chat_id": "eq.-1004425382912", "topic_id": "eq.47"})
            return rows

        rows = asyncio.run(run())
        self.assertEqual(rows, [{"topic_id": 47, "title": "Dainty Wilder"}])
        self.assertEqual(len(captured), 3)
        self.assertEqual(captured[0][0], "POST")
        self.assertIn("on_conflict=chat_id", captured[0][1])
        self.assertEqual(captured[0][2]["prefer"], "resolution=ignore-duplicates,return=minimal")
        self.assertEqual(captured[1][0], "GET")
        self.assertEqual(captured[2][0], "DELETE")

    def test_forum_topics_supabase_sync_and_fallback(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            topics_file = Path(tmpdir) / "forum_topics.json"
            topics_file.write_text(
                json.dumps({
                    "-1004425382912": {
                        "8": {"id": 8, "title": "Charli O", "created_at": 1731657000},
                    }
                }),
                encoding="utf-8",
            )

            fake_sb = mock.MagicMock()
            fake_sb.upsert = mock.AsyncMock()
            fake_sb.select = mock.AsyncMock(return_value=[
                {"topic_id": 47, "title": "Dainty Wilder", "closed": False, "updated_at": "2026-11-29T00:00:00+00:00"},
                {"topic_id": 8, "title": "Charli O", "closed": False, "updated_at": "2026-11-29T00:00:00+00:00"},
            ])
            fake_sb.delete = mock.AsyncMock()

            async def run():
                with (
                    mock.patch.object(bot, "FORUM_TOPICS_FILE", topics_file),
                    mock.patch.object(bot, "supabase_client", fake_sb),
                    mock.patch.object(bot, "_supabase_topics_missing_warned", False),
                    mock.patch.object(bot.client, "get_entity", side_effect=RuntimeError("bot cannot call")),
                ):
                    synced = await bot.sync_forum_topics_to_supabase()
                    self.assertEqual(synced, 1)
                    fake_sb.upsert.assert_awaited_once()
                    self.assertTrue(fake_sb.upsert.call_args.kwargs["ignore_duplicates"])

                    # Saving a real topic updates local cache and upserts with overwrite
                    fake_sb.upsert.reset_mock()
                    await bot.save_forum_topic(-1004425382912, 47, "Dainty Wilder")
                    fake_sb.upsert.assert_awaited_once()
                    self.assertFalse(fake_sb.upsert.call_args.kwargs["ignore_duplicates"])

                    # Auto-tracking with overwrite=False skips DB call when already cached locally
                    fake_sb.upsert.reset_mock()
                    fake_sb.select.reset_mock()
                    await bot.save_forum_topic(-1004425382912, 47, "Topic #47", overwrite=False)
                    fake_sb.select.assert_not_awaited()
                    fake_sb.upsert.assert_not_awaited()

                    # Listing pulls from Supabase and caches locally
                    topics = await bot.get_forum_topics_list(-1004425382912, limit=40)
                    self.assertEqual([t["id"] for t in topics], [47, 8])

                    # Delete removes from both local JSON and Supabase
                    await bot.delete_forum_topic(-1004425382912, 47)
                    fake_sb.delete.assert_awaited_once()
                    self.assertNotIn("47", bot.load_forum_topics().get("-1004425382912", {}))

                    # On a fresh local cache, overwrite=False fetches existing Supabase title instead of clobbering
                    topics_file.unlink()
                    fake_sb.select.return_value = [
                        {"topic_id": 47, "title": "Dainty Wilder", "closed": False, "updated_at": "2026-11-29T00:00:00+00:00"}
                    ]
                    fake_sb.upsert.reset_mock()
                    await bot.save_forum_topic(-1004425382912, 47, "Topic #47", overwrite=False)
                    fake_sb.upsert.assert_not_awaited()
                    self.assertEqual(await bot.get_forum_topic_title(-1004425382912, 47), "Dainty Wilder")

                    # Missing table 404 PGRST205 falls back cleanly to local forum_topics.json
                    req = httpx.Request("GET", "https://example.supabase.co/rest/v1/forum_topics")
                    resp = httpx.Response(404, request=req, text='{"code":"PGRST205"}')
                    fake_sb.select.side_effect = httpx.HTTPStatusError("not found", request=req, response=resp)
                    fallback_topics = await bot.get_forum_topics_list(-1004425382912, limit=40)
                    self.assertEqual(fallback_topics, [{"id": 47, "title": "Dainty Wilder", "closed": False}])

            asyncio.run(run())

    def test_fasttelethon_accepts_connection_count(self):
        for fn in (fasttelethon.upload_file, fasttelethon.upload_stream, fasttelethon.upload_http_stream):
            sig = inspect.signature(fn)
            self.assertIn("connection_count", sig.parameters)

    def test_termux_env_defaults(self):
        env_patch = {
            "TERMUX_VERSION": "0.118.0",
            "ENABLE_STREAM_UPLOAD": "",
            "STREAM_CONCURRENCY": "",
            "DOWNLOAD_CONCURRENCY": "",
            "MTPROTO_CONNECTIONS": "",
            "STREAM_PROBE_BYTES": "",
        }
        clean_env = {k: v for k, v in os.environ.items() if k not in env_patch}
        clean_env["TERMUX_VERSION"] = "0.118.0"
        with mock.patch.dict(os.environ, clean_env, clear=True):
            with mock.patch("dotenv.load_dotenv"):
                reloaded = importlib.reload(bot)
                self.assertTrue(reloaded.IS_TERMUX)
                self.assertFalse(reloaded.ENABLE_STREAM_UPLOAD)
                self.assertEqual(reloaded.STREAM_CONCURRENCY, 1)
                self.assertEqual(reloaded.DOWNLOAD_CONCURRENCY, 2)
                self.assertEqual(reloaded.MTPROTO_CONNECTIONS, 2)
                self.assertEqual(reloaded.STREAM_PROBE_BYTES, 6 * 1024 * 1024)
        # Restore desktop defaults after test
        importlib.reload(bot)


if __name__ == "__main__":
    unittest.main()
