import pytest

from conftest import run
from jobbot import http as http_module
from jobbot.http import BlockedError, HttpClient, HttpError, RequestBudgetError


@pytest.fixture(autouse=True)
def no_sleep(monkeypatch):
    async def instant(_seconds):
        return None

    monkeypatch.setattr(http_module.asyncio, "sleep", instant)


def make_client(outcomes):
    client = HttpClient(min_delay=0)
    calls = []

    async def fake_request(url, params, headers, **_kwargs):
        calls.append(url)
        outcome = outcomes.pop(0)
        if isinstance(outcome, Exception):
            raise outcome
        return outcome

    client._request = fake_request  # type: ignore[method-assign]
    return client, calls


def test_random_429_is_retried_when_asked():
    client, calls = make_client([BlockedError("u", 429, "HTTP 429"), b"ok"])
    assert run(client.get_bytes("https://x.test/a", block_retries=3)) == b"ok"
    assert len(calls) == 2


def test_429_without_retries_trips_the_cooldown():
    client, calls = make_client([BlockedError("u", 429, "HTTP 429")])
    with pytest.raises(BlockedError):
        run(client.get_bytes("https://x.test/a"))
    with pytest.raises(BlockedError):  # now cooling down: no new request is made
        run(client.get_bytes("https://x.test/a"))
    assert len(calls) == 1


def test_cooldown_starts_only_after_retries_run_out():
    client, calls = make_client([BlockedError("u", 429, "HTTP 429")] * 3)
    with pytest.raises(BlockedError):
        run(client.get_bytes("https://x.test/a", block_retries=2))
    assert len(calls) == 3
    with pytest.raises(BlockedError):
        run(client.get_bytes("https://x.test/a", block_retries=2))
    assert len(calls) == 3


def test_linkedin_search_and_detail_share_host_pacing_and_cooldown(monkeypatch):
    pauses = []

    async def record(seconds):
        pauses.append(seconds)

    monkeypatch.setattr(http_module.asyncio, "sleep", record)
    client, calls = make_client([b"jobs", BlockedError("u", 403, "HTTP 403")])
    search = "https://www.linkedin.com/jobs-guest/jobs/api/seeMoreJobPostings/search"
    detail = "https://www.linkedin.com/jobs-guest/jobs/api/jobPosting/1"
    assert run(client.get_bytes(search)) == b"jobs"
    with pytest.raises(BlockedError):
        run(client.get_bytes(detail))
    with pytest.raises(BlockedError) as skipped:
        run(client.get_bytes(search))
    assert skipped.value.status == 403
    assert calls == [search, detail]
    assert pauses == [pytest.approx(5, abs=0.25)]


@pytest.mark.parametrize("retry_after", ["7200", "Thu, 01 Jan 1970 02:00:00 GMT"])
def test_retry_after_defers_both_linkedin_sources_until_server_deadline(monkeypatch, retry_after):
    now = 100.0
    monkeypatch.setattr(http_module.time, "monotonic", lambda: now)
    monkeypatch.setattr(http_module.time, "time", lambda: 0)
    error = BlockedError("u", 429, "HTTP 429", retry_after=retry_after)
    client, calls = make_client([error, b"ok"])
    company = "https://www.linkedin.com/jobs-guest/jobs/api/search?keywords=company"
    watch = "https://www.linkedin.com/jobs-guest/jobs/api/search?keywords=engineer"

    with pytest.raises(BlockedError):
        run(client.get_bytes(company, block_retries=3))
    now += 7199
    with pytest.raises(BlockedError):
        run(client.get_bytes(watch))
    assert calls == [company]

    now += 1
    assert run(client.get_bytes(watch)) == b"ok"
    assert calls == [company, watch]


def test_invalid_retry_after_uses_existing_cooldown():
    error = BlockedError("u", 429, "HTTP 429", retry_after="later")
    client, calls = make_client([error])
    with pytest.raises(BlockedError):
        run(client.get_bytes("https://x.test/a"))
    with pytest.raises(BlockedError):
        run(client.get_bytes("https://x.test/b"))
    assert calls == ["https://x.test/a"]


def test_linkedin_budget_counts_retries_and_keeps_a_separate_detail_slot(monkeypatch):
    now = 100.0
    monkeypatch.setattr(http_module.time, "monotonic", lambda: now)
    client, calls = make_client([HttpError("u", 503, "HTTP 503")] + [b"ok"] * 9)
    search = "https://www.linkedin.com/jobs-guest/jobs/api/seeMoreJobPostings/search"
    detail = "https://www.linkedin.com/jobs-guest/jobs/api/jobPosting/1"
    other = "https://boards.example/jobs"

    for params in ({"keywords": "Employer"}, {"keywords": "Engineer"}) * 2:
        assert run(client.get_bytes(search, params=params)) == b"ok"
    assert run(client.get_bytes(search)) == b"ok"
    assert calls == [search] * 6
    with pytest.raises(RequestBudgetError):
        run(client.get_bytes(search))

    assert run(client.get_bytes(detail)) == b"ok"
    with pytest.raises(RequestBudgetError):
        run(client.get_bytes(detail))
    assert run(client.get_bytes(other)) == b"ok"

    now += 3600
    assert run(client.get_bytes(search)) == b"ok"
    assert run(client.get_bytes(detail)) == b"ok"
