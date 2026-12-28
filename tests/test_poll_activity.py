import asyncio
import json
from types import SimpleNamespace
from unittest.mock import AsyncMock

from conftest import run
from jobbot import health
from jobbot.bot import JobBot
from jobbot.config import Settings
from jobbot.http import HttpClient
from jobbot.poller import RunReport
from jobbot.service import JobService
from jobbot.store import MemoryBackend, Store


def test_health_reports_only_poll_requests_and_returns_to_idle(monkeypatch):
    routes = {}

    class Site:
        def __init__(self, runner, host, port):
            for route in runner.app.router.routes():
                if route.method == "GET":
                    routes[route.resource.canonical] = route.handler

        start = AsyncMock()

    monkeypatch.setattr(health.web, "TCPSite", Site)

    async def check():
        web = HttpClient(min_delay=0)
        bot = JobBot(Settings(discord_token="test"), Store(MemoryBackend()), JobService([]), web)
        runner = await health.start_health_server(bot, 8080)
        fetching = asyncio.Event()
        finish = asyncio.Event()

        class Request:
            def __init__(self, url, **kwargs):
                self.url = url

            async def __aenter__(self):
                if "poll.example" in self.url:
                    fetching.set()
                    await finish.wait()
                return SimpleNamespace(status=200, content=self)

            async def __aexit__(self, *_):
                return None

            async def iter_chunked(self, _):
                yield b"[]"

        web._get_session = AsyncMock(return_value=SimpleNamespace(get=Request))

        async def poll(*, guild_id=None, progress=None):
            await asyncio.gather(web.get_text("https://poll.example/jobs"))
            assert bot.poll_activity.requests.finished == 1
            return RunReport()

        async def snapshot():
            response = await routes["/health"](None)
            return json.loads(response.text)["poll_activity"]

        bot.poller.run_once = poll
        try:
            assert await snapshot() == {"active": False}
            task = asyncio.create_task(bot.poll_now(1))
            await asyncio.wait_for(fetching.wait(), timeout=2)
            await web.get_text("https://manual-search.example/jobs")
            assert await snapshot() == {
                "active": True, "kind": "manual", "requests_started": 1, "requests_finished": 0,
                "source_checks_total": 0, "source_checks_finished": 0, "watch_number": 0, "watches_total": 0,
            }
            finish.set()
            await task
            assert await snapshot() == {"active": False}
        finally:
            await runner.cleanup()

    run(check())


def test_progress_counts_completed_source_checks_while_another_is_waiting():
    from jobbot.sources.base import SourceError
    from test_poller import FakeSource, setup
    from jobbot.poller import PollProgress

    fast = FakeSource(name="fast")
    slow = FakeSource(name="slow")
    poller, _, _ = setup(fast, slow)

    async def check():
        started = asyncio.Event()
        release = asyncio.Event()
        progress = PollProgress()

        async def fail_fast(*_):
            raise SourceError("fast", "HTTP 404", http_status=404)

        async def wait_slow(*_):
            started.set()
            await release.wait()
            return []

        fast.fetch = fail_fast
        slow.fetch = wait_slow
        task = asyncio.create_task(poller.run_once(progress=progress))
        try:
            await asyncio.wait_for(started.wait(), timeout=2)
            assert (progress.watch_number, progress.watches_total) == (1, 1)
            assert (progress.source_checks.finished, progress.source_checks.total) == (1, 2)
        finally:
            release.set()
        report = await task
        assert (progress.source_checks.finished, progress.source_checks.total) == (2, 2)
        assert report.errors.keys() == {"fast"}

    run(check())
