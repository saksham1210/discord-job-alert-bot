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

        async def poll(*, guild_id=None):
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
            }
            finish.set()
            await task
            assert await snapshot() == {"active": False}
        finally:
            await runner.cleanup()

    run(check())
