"""Regression tests for Batch 3 social harvesting fixes."""

import json
import tempfile
import unittest
import urllib.error
from pathlib import Path
from unittest.mock import MagicMock, patch

from backends.twitter_graphql import TwitterGraphQLBackend
from channels.social_twitter import TwitterChannel
from channels.social_youtube import YouTubeChannel
from processors.crawl_frontier import CrawlFrontier
from processors.topic_config import TopicConfig
from scripts import social_harvester


def _tweet(tweet_id, text="Gol Timnas", screen_name="pssi"):
    return {
        "rest_id": tweet_id,
        "legacy": {
            "full_text": text,
            "created_at": "Fri Oct 09 13:13:40 +0000 2026",
            "favorite_count": 10,
            "retweet_count": 2,
            "reply_count": 1,
        },
        "core": {"user_results": {"result": {"legacy": {"screen_name": screen_name, "name": "PSSI"}}}},
    }


def _fake_response(text):
    response = MagicMock()
    response.read.return_value = text.encode("utf-8")
    response.__enter__.return_value = response
    return response


def _http_error(code=404):
    return urllib.error.HTTPError(
        url="https://x.com/i/api/graphql/x/UserTweets",
        code=code,
        msg="Not Found",
        hdrs={},
        fp=None,
    )


class _YouTubeChannel:
    def __init__(self, videos):
        self.videos = videos
        self.search_calls = []

    def search(self, query, sport="football", limit=10, config=None):
        self.search_calls.append(query)
        return [
            {"video_id": vid, "title": f"video {vid}", "published_date": "2026-10-20"}
            for vid in self.videos[:limit]
        ]

    def extract(self, url, config=None):
        vid = url.rsplit("=", 1)[-1]
        return {
            "url": url,
            "video_id": vid,
            "title": f"video {vid}",
            "content": "body",
            "comments": [{"id": f"{vid}_c1", "text": "komentar"}],
            "backend": "innertube_api",
            "status": "success",
            "stop_reason": "exhausted",
        }


class _OrderCheckingFrontier:
    """Asserts the JSONL record exists before the frontier marks the item done."""

    def __init__(self, jsonl_path, video_id):
        self.jsonl_path = jsonl_path
        self.video_id = video_id
        self.completed_after_write = None
        self.calls = []

    def add_candidates(self, candidates, portal=None):
        return len(candidates)

    def mark_in_progress(self, urls):
        pass

    def mark_completed(self, url):
        content = self.jsonl_path.read_text(encoding="utf-8") if self.jsonl_path.exists() else ""
        self.completed_after_write = url in content
        self.calls.append(("mark_completed", url))

    def mark_failed(self, url, error=""):
        self.calls.append(("mark_failed", url))

    def flush(self):
        pass

    def close(self):
        pass

    def get_pending_batch(self, limit=10, portal=None):
        return []


class TestSocialWriteOrder(unittest.TestCase):
    def setUp(self):
        self.temp_dir = tempfile.TemporaryDirectory()
        self.root = Path(self.temp_dir.name)

    def tearDown(self):
        self.temp_dir.cleanup()

    def test_youtube_writes_jsonl_before_marking_completed(self):
        cfg = TopicConfig.model_validate({
            "topic": {"id": "sports", "name": "Sports"},
            "keywords": ["timnas"],
            "social": {
                "enabled": True,
                "youtube": {"queries": ["timnas"], "max_videos_per_run": 1},
            },
        })
        out_dir = self.root / "youtube"
        frontier = _OrderCheckingFrontier(out_dir / "sports.jsonl", "v1")
        with patch.object(social_harvester, "YOUTUBE_DIR", out_dir), \
             patch.object(social_harvester, "FRONTIER_TEMPLATE", str(self.root / "{topic}_{platform}.db")), \
             patch.object(social_harvester, "_frontier", return_value=frontier), \
             patch.object(social_harvester, "YouTubeChannel", return_value=_YouTubeChannel(["v1"])), \
             patch.object(social_harvester, "refresh_client_version", return_value="2.0"):
            result = social_harvester.harvest_youtube(cfg)

        self.assertEqual(result["videos"], 1)
        self.assertTrue(frontier.completed_after_write)
        self.assertIn(("mark_completed", "v1"), frontier.calls)

    def test_twitter_writes_jsonl_before_marking_completed(self):
        cfg = TopicConfig.model_validate({
            "topic": {"id": "sports", "name": "Sports"},
            "keywords": ["timnas"],
            "social": {
                "enabled": True,
                "twitter": {"queries": ["timnas"], "max_tweets_per_query": 5},
            },
        })
        out_dir = self.root / "twitter"

        class Channel:
            def search(self, query, sport="football", limit=10, config=None):
                return [{"tweet_id": "1", "title": "t1", "published_date": "2026-10-20"}]

        frontier = _OrderCheckingFrontier(out_dir / "sports.jsonl", "1")
        with patch.object(social_harvester, "TWITTER_DIR", out_dir), \
             patch.object(social_harvester, "FRONTIER_TEMPLATE", str(self.root / "{topic}_{platform}.db")), \
             patch.object(social_harvester, "_frontier", return_value=frontier), \
             patch.object(social_harvester, "TwitterChannel", return_value=Channel()):
            result = social_harvester.harvest_twitter(cfg)

        self.assertEqual(result["tweets"], 1)
        self.assertTrue(frontier.completed_after_write)


class TestTwitterResumeAndRuntime(unittest.TestCase):
    def setUp(self):
        self.temp_dir = tempfile.TemporaryDirectory()
        self.root = Path(self.temp_dir.name)
        self.cfg = TopicConfig.model_validate({
            "topic": {"id": "sports", "name": "Sports"},
            "keywords": ["timnas"],
            "social": {
                "enabled": True,
                "twitter": {"queries": ["timnas"], "max_tweets_per_query": 5},
            },
        })

    def tearDown(self):
        self.temp_dir.cleanup()

    def test_resume_fetches_pending_tweet_from_frontier(self):
        db_path = self.root / "sports_twitter.db"
        frontier = CrawlFrontier(str(db_path), batch_size=1)
        frontier.add_candidates([{"url": "777", "title": "t", "published_date": ""}], portal="twitter")
        frontier.close()

        class Channel:
            def __init__(self):
                self.fetched = []
                self.searched = []

            def search(self, query, sport="football", limit=10, config=None):
                self.searched.append(query)
                return []

            def _fetch_tweet_by_id(self, tweet_id):
                self.fetched.append(tweet_id)
                return {"tweet_id": tweet_id, "title": "resumed", "published_date": "2026-10-20"}

        channel = Channel()
        out_dir = self.root / "twitter"
        with patch.object(social_harvester, "TWITTER_DIR", out_dir), \
             patch.object(social_harvester, "FRONTIER_TEMPLATE", str(self.root / "{topic}_{platform}.db")), \
             patch.object(social_harvester, "TwitterChannel", return_value=channel):
            first = social_harvester.harvest_twitter(self.cfg, resume=True)
            second = social_harvester.harvest_twitter(self.cfg, resume=True)

        lines = (out_dir / "sports.jsonl").read_text(encoding="utf-8").splitlines()
        self.assertEqual(first["tweets"], 1)
        self.assertEqual(second["tweets"], 0)
        self.assertEqual(channel.fetched, ["777"])
        self.assertEqual(len(lines), 1)
        self.assertIn({"target": "777", "kind": "resume", "status": "success", "discovered": 1, "new": 1}, first["coverage"])

    def test_max_runtime_stops_before_first_twitter_target(self):
        class Channel:
            def __init__(self):
                self.searched = []

            def search(self, query, sport="football", limit=10, config=None):
                self.searched.append(query)
                return [{"tweet_id": "1", "title": "t"}]

        channel = Channel()
        with patch.object(social_harvester, "TWITTER_DIR", self.root / "twitter"), \
             patch.object(social_harvester, "FRONTIER_TEMPLATE", str(self.root / "{topic}_{platform}.db")), \
             patch.object(social_harvester, "TwitterChannel", return_value=channel):
            result = social_harvester.harvest_twitter(self.cfg, max_runtime=0)

        self.assertEqual(result["tweets"], 0)
        self.assertEqual(channel.searched, [])
        self.assertEqual(result["coverage"], [])

    def test_run_social_harvest_forwards_resume_and_runtime_to_twitter(self):
        with patch.object(social_harvester, "load_topic_config", return_value=self.cfg), \
             patch.object(social_harvester, "harvest_twitter", return_value={"platform": "twitter"}) as twitter:
            social_harvester.run_social_harvest(
                "sports", platform="twitter", resume=True, limit=2, max_runtime=7
            )

        twitter.assert_called_once_with(self.cfg, resume=True, limit=2, max_runtime=7)


class TestGraphQLDiscovery(unittest.TestCase):
    def setUp(self):
        self.client = TwitterGraphQLBackend(auth_token="a", ct0="c")

    def test_failed_discovery_does_not_set_the_flag(self):
        with patch("urllib.request.urlopen", side_effect=RuntimeError("network down")):
            self.client.discover_query_ids()
        self.assertFalse(self.client._discovered)

        html = '<script src="https://abs.twimg.com/responsive-web/client-web/main.abc.js"></script>'
        js = 'queryId:"NEWID",operationName:"UserTweets"'
        with patch("urllib.request.urlopen", side_effect=[_fake_response(html), _fake_response(js)]):
            self.client.discover_query_ids()
        self.assertTrue(self.client._discovered)
        self.assertEqual(self.client.query_ids["UserTweets"], "NEWID")

    def test_404_rediscovers_once_and_retries_with_the_new_id(self):
        self.client._discovered = True
        urls = []

        def fake_discover(force=False):
            self.assertTrue(force)
            self.client.query_ids["UserTweets"] = "ROTATED"

        def fake_urlopen(req, timeout=None):
            urls.append(req.full_url)
            if len(urls) == 1:
                raise _http_error(404)
            return _fake_response(json.dumps({"data": {"ok": True}}))

        with patch.object(self.client, "discover_query_ids", side_effect=fake_discover) as discover, \
             patch("urllib.request.urlopen", side_effect=fake_urlopen):
            result = self.client._execute("UserTweets", {"variables": {}})

        self.assertEqual(result, {"data": {"ok": True}})
        discover.assert_called_once_with(force=True)
        self.assertIn("7_KBXBpG0zBPRN6UCIV0-w", urls[0])
        self.assertIn("ROTATED", urls[1])

    def test_repeated_404_does_not_loop(self):
        self.client._discovered = True
        urls = []

        def fake_discover(force=False):
            self.client.query_ids["UserTweets"] = "ROTATED"

        def fake_urlopen(req, timeout=None):
            urls.append(req.full_url)
            raise _http_error(404)

        with patch.object(self.client, "discover_query_ids", side_effect=fake_discover) as discover, \
             patch("urllib.request.urlopen", side_effect=fake_urlopen):
            result = self.client._execute("UserTweets", {"variables": {}})

        self.assertIsNone(result)
        self.assertEqual(len(urls), 2)
        self.assertEqual(discover.call_count, 1)


class TestTwitterSearchFix(unittest.TestCase):
    def test_from_query_uses_search_timeline(self):
        client = TwitterGraphQLBackend(auth_token="a", ct0="c")
        calls = []

        def fake_execute(operation, params, method="GET", retried=False, rediscovered=False):
            calls.append((operation, params["variables"]["rawQuery"]))
            return {
                "data": {
                    "search_by_raw_query": {
                        "search_timeline": {
                            "timeline": {
                                "instructions": [
                                    {
                                        "entries": [
                                            {"content": {"itemContent": {"tweet_results": {"result": _tweet("5")}}}}
                                        ]
                                    }
                                ]
                            }
                        }
                    }
                }
            }

        with patch.object(client, "_execute", side_effect=fake_execute), \
             patch.object(client, "get_user_tweets") as timeline:
            tweets = client.search_tweets("from:pssi", limit=5)

        self.assertEqual(calls, [("SearchTimeline", "from:pssi")])
        timeline.assert_not_called()
        self.assertEqual([t["tweet_id"] for t in tweets], ["5"])

    def test_keyword_search_falls_back_to_cli(self):
        with patch.object(TwitterChannel, "_init_session", return_value=None):
            channel = TwitterChannel()
        proc = MagicMock(returncode=0, stdout=json.dumps([
            {"id": 11, "text": "Halo timnas", "created_at": "Fri Oct 09 13:13:40 +0000 2026",
             "username": "pssi", "author": "PSSI"}
        ]))
        with patch.object(channel, "ensure_active_session", return_value=False), \
             patch("channels.social_twitter.shutil.which", return_value="twitter-cli"), \
             patch("channels.social_twitter.subprocess.run", return_value=proc) as run:
            tweets = channel.search("timnas", limit=5)

        self.assertEqual(len(tweets), 1)
        self.assertEqual(tweets[0]["backend"], "twitter_cli")
        self.assertEqual(tweets[0]["sport"], "football")
        self.assertEqual(run.call_args[0][0][1], "search")

    def test_from_query_falls_back_to_syndication_timeline(self):
        with patch.object(TwitterChannel, "_init_session", return_value=None):
            channel = TwitterChannel()
        with patch.object(channel, "ensure_active_session", return_value=False), \
             patch.object(channel, "_fetch_syndication", return_value=[
                 {"tweet_id": "9", "backend": "syndication_api"}
             ]) as syndication:
            tweets = channel.search("from:pssi", limit=5)

        syndication.assert_called_once_with("pssi", limit=5)
        self.assertEqual(tweets[0]["sport"], "football")


class TestYouTubeFixes(unittest.TestCase):
    def setUp(self):
        self.channel = YouTubeChannel()

    def test_extract_video_id_recognises_shorts_and_live(self):
        self.assertEqual(
            self.channel._extract_video_id("https://www.youtube.com/shorts/abcdefghijk"),
            "abcdefghijk",
        )
        self.assertEqual(
            self.channel._extract_video_id("https://www.youtube.com/live/klmnopqrstu"),
            "klmnopqrstu",
        )

    def _yt_dlp_proc(self, root_count):
        comments = [
            {"id": f"c{i}", "parent": "root", "author": "a", "text": "x", "like_count": i}
            for i in range(root_count)
        ]
        info = {
            "title": "Judul",
            "description": "Deskripsi",
            "comments": comments,
            "comment_count": root_count,
            "upload_date": "20261020",
        }
        return MagicMock(returncode=0, stdout=json.dumps(info))

    def test_yt_dlp_never_sends_none_as_a_cap(self):
        with patch("channels.social_youtube.subprocess.run", return_value=self._yt_dlp_proc(2)) as run:
            result = self.channel.extract(
                "https://www.youtube.com/watch?v=abcdefghijk",
                config={"social_youtube_backend": "yt_dlp", "max_comments": None},
            )

        cmd = run.call_args[0][0]
        self.assertIn("youtube:max_comments=20000", cmd)
        self.assertFalse(any("None" in str(arg) for arg in cmd))
        self.assertEqual(result["stop_reason"], "exhausted")
        self.assertFalse(result["truncated"])

    def test_yt_dlp_cap_is_marked_truncated_and_honours_the_ceiling(self):
        with patch("channels.social_youtube.subprocess.run", return_value=self._yt_dlp_proc(2)) as run:
            result = self.channel.extract(
                "https://www.youtube.com/watch?v=abcdefghijk",
                config={
                    "social_youtube_backend": "yt_dlp",
                    "max_comments": None,
                    "yt_dlp_max_comments": 1,
                },
            )

        cmd = run.call_args[0][0]
        self.assertIn("youtube:max_comments=1", cmd)
        self.assertEqual(len(result["comments"]), 1)
        self.assertEqual(result["stop_reason"], "backend_cap")
        self.assertTrue(result["truncated"])

    def test_jina_branch_derives_title_from_markdown(self):
        with patch.object(
            self.channel.jina,
            "read_markdown",
            return_value={"status": "success", "content": "# Judul Video\n\nIsi deskripsi"},
        ):
            result = self.channel.extract(
                "https://www.youtube.com/watch?v=abcdefghijk",
                config={"social_youtube_backend": "jina_reader"},
            )

        self.assertEqual(result["title"], "Judul Video")
        self.assertEqual(result["backend"], "jina_reader")


class TestYouTubeBackendContract(unittest.TestCase):
    def setUp(self):
        self.channel = YouTubeChannel()

    def test_check_reports_error_when_no_backend_probes_ok(self):
        with patch("channels.social_youtube.subprocess.run", side_effect=FileNotFoundError()), \
             patch("channels.social_youtube.post_innertube", return_value=None), \
             patch.object(self.channel.jina, "check", return_value=("warn", "unreachable")):
            status, _ = self.channel.check()
        self.assertEqual(status, "error")

    def test_check_uses_the_innertube_probe_result(self):
        proc = MagicMock(returncode=0)
        with patch("channels.social_youtube.subprocess.run", return_value=proc), \
             patch("channels.social_youtube.post_innertube", return_value={"contents": {}}):
            status, _ = self.channel.check()
        self.assertEqual(status, "ok")
        self.assertEqual(self.channel.active_backend, "innertube_api")

    def test_check_degrades_to_yt_dlp_when_innertube_probe_fails(self):
        proc = MagicMock(returncode=0)
        with patch("channels.social_youtube.subprocess.run", return_value=proc), \
             patch("channels.social_youtube.post_innertube", return_value=None):
            status, _ = self.channel.check()
        self.assertEqual(status, "warn")
        self.assertEqual(self.channel.active_backend, "yt_dlp")

    def test_search_handles_jina_reader_backend(self):
        markdown = (
            "[Video A](https://www.youtube.com/watch?v=abcdefghijk)\n"
            "[Short B](https://www.youtube.com/shorts/klmnopqrstu)\n"
        )
        with patch.object(
            self.channel.jina,
            "read_markdown",
            return_value={"status": "success", "content": markdown},
        ) as read:
            results = self.channel.search("timnas", limit=5, config={"order": ["jina_reader"]})

        self.assertEqual([r["video_id"] for r in results], ["abcdefghijk", "klmnopqrstu"])
        self.assertEqual([r["title"] for r in results], ["Video A", "Short B"])
        self.assertEqual({r["backend"] for r in results}, {"jina_reader"})
        self.assertIn("search_query=timnas", read.call_args[0][0])

    def test_channels_configured_in_social_youtube_are_queued(self):
        cfg = TopicConfig.model_validate({
            "topic": {"id": "sports", "name": "Sports"},
            "keywords": ["timnas"],
            "social": {
                "enabled": True,
                "youtube": {"queries": [], "channels": ["@pssi"], "max_videos_per_run": 2},
            },
        })

        class Channel:
            def __init__(self):
                self.channel_calls = []
                self.search_calls = []

            def search(self, query, sport="football", limit=10, config=None):
                self.search_calls.append(query)
                return []

            def channel_videos(self, identifier, sport="football", limit=10):
                self.channel_calls.append(identifier)
                return [{"video_id": "v9", "title": "channel video", "published_date": "2026-10-20"}]

            def extract(self, url, config=None):
                return {
                    "url": url,
                    "video_id": "v9",
                    "title": "channel video",
                    "content": "body",
                    "comments": [],
                    "backend": "innertube_api",
                    "status": "success",
                    "stop_reason": "exhausted",
                }

        channel = Channel()
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            with patch.object(social_harvester, "YOUTUBE_DIR", root / "youtube"), \
                 patch.object(social_harvester, "FRONTIER_TEMPLATE", str(root / "{topic}_{platform}.db")), \
                 patch.object(social_harvester, "YouTubeChannel", return_value=channel), \
                 patch.object(social_harvester, "refresh_client_version", return_value="2.0"):
                result = social_harvester.harvest_youtube(cfg)

        self.assertEqual(result["videos"], 1)
        self.assertEqual(channel.channel_calls, ["@pssi"])
        self.assertEqual(channel.search_calls, [])
        self.assertEqual(result["discovered"], {"@pssi": 1})


if __name__ == "__main__":
    unittest.main()
