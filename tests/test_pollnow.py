import asyncio
from types import SimpleNamespace
from unittest.mock import AsyncMock

import discord
import pytest
from discord import app_commands

from conftest import run
from jobbot.bot import JobBot
from jobbot.config import Settings
from jobbot.http import HttpClient
from jobbot.poller import RunReport
from jobbot.service import JobService
from test_poller import FakeSource, jobs_posted_now, setup


def test_manual_poll_delivers_only_this_server_and_keeps_scheduled_status():
    source = FakeSource()
    poller, store, publisher = setup(source)
    first_watch = store.enabled_watches()[0]
    other_watch = run(store.add_watch(
        guild_id=2, channel_id=20, role="software engineer", yoe_min=3, yoe_max=10,
        location="India", workplace="both", notify_role_id=None, created_by=2,
    ))
    jobs_posted_now(source, ["a"])

    manual = run(poller.run_once(guild_id=1))
    assert manual.watches == 1 and manual.posted == 1
    assert [watch for watch, _ in publisher.posts] == [first_watch.id]
    assert store.status(source.name).last_ok_at is None

    scheduled = run(poller.run_once())
    assert scheduled.watches == 2 and scheduled.posted == 1
    assert [watch for watch, _ in publisher.posts] == [first_watch.id, other_watch.id]
    assert store.status(source.name).last_ok_at is not None


def test_pollnow_requires_administrator_and_replies_privately():
    async def check():
        _, store, _ = setup_for_bot
        bot = JobBot(Settings(discord_token="test"), store, JobService([]), HttpClient())
        cmd = bot.tree.get_command("pollnow")
        assert cmd.guild_only
        assert cmd.default_permissions.administrator
        with pytest.raises(app_commands.MissingPermissions):
            await discord.utils.maybe_coroutine(
                cmd.checks[0], SimpleNamespace(permissions=discord.Permissions(manage_guild=True))
            )
        assert await discord.utils.maybe_coroutine(
            cmd.checks[0], SimpleNamespace(permissions=discord.Permissions(administrator=True))
        )
        bot.poll_now = AsyncMock(return_value=RunReport(
            watches=1, posted=2, partial={"linkedin_india_companies": {"8/29 companies checked this poll"}},
        ))
        event = SimpleNamespace(
            guild_id=123, response=SimpleNamespace(defer=AsyncMock()),
            followup=SimpleNamespace(send=AsyncMock()),
        )
        await cmd.callback(event)
        bot.poll_now.assert_awaited_once_with(123)
        event.response.defer.assert_awaited_once_with(ephemeral=True, thinking=True)
        args, kwargs = event.followup.send.await_args
        assert "Jobs posted: 2" in args[0] and "8/29 companies" in args[0]
        assert kwargs["ephemeral"]

    setup_for_bot = setup(FakeSource())
    run(check())


def test_manual_poll_and_scheduled_poll_cannot_overlap(caplog):
    async def check():
        _, store, _ = setup_for_bot
        bot = JobBot(Settings(discord_token="test"), store, JobService([]), HttpClient())
        started, finish = asyncio.Event(), asyncio.Event()
        calls = []

        async def poll(*, guild_id=None, progress=None):
            calls.append(guild_id)
            if guild_id is not None:
                started.set()
                await finish.wait()
            return RunReport()

        bot.poller.run_once = poll
        manual = asyncio.create_task(bot.poll_now(1))
        await started.wait()
        assert await bot.poll_now(2) is None
        scheduled = asyncio.create_task(bot._poll())
        await asyncio.sleep(0)
        assert calls == [1]
        finish.set()
        await manual
        await scheduled
        assert calls == [1, None]

    setup_for_bot = setup(FakeSource())
    with caplog.at_level("INFO"):
        run(check())
    logs = [record.getMessage() for record in caplog.records]
    assert any(message.startswith("manual poll done:") for message in logs)
    assert any(message.startswith("run done:") for message in logs)


def test_poll_logs_name_blocked_sources_with_http_status(caplog):
    import json

    from jobbot.http import BlockedError

    source = FakeSource(name="linkedin_india_companies")
    poller, store, _ = setup(source)

    async def blocked(*args):
        raise BlockedError("https://example.invalid/jobs", 429, "cooling down")

    source.fetch = blocked

    async def check():
        bot = JobBot(Settings(discord_token="test"), store, poller.service, HttpClient())
        bot.poller = poller
        await bot.poll_now(1)

    with caplog.at_level("INFO"):
        run(check())
    message = next(line for line in caplog.messages if line.startswith("manual poll done:"))
    coverage = json.loads(message.split(" | coverage=")[1])
    assert coverage["attempted"] == ["linkedin_india_companies"]
    assert coverage["failed_sources"] == {
        "linkedin_india_companies": {"kind": "blocked", "http_status": 429},
    }
    assert "example.invalid" not in message
