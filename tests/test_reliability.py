from datetime import timedelta
from unittest.mock import patch

from conftest import NOW, make_job, run
from jobbot.models import SearchQuery
from jobbot.poller import Poller
from jobbot.service import JobService
from jobbot.sources.base import SourceJobs
from jobbot.sources.linkedin import LinkedInSource
from jobbot.store import Store
from test_poller import FakeSource, run_poll, setup


def test_partial_delivery_retries_only_unsent_jobs_after_restart():
    source = FakeSource()
    poller, store, publisher = setup(source)
    watch = store.enabled_watches()[0]
    store.status(source.name).last_ok_at = NOW - timedelta(hours=14)
    first, second = [
        make_job(source=source.name, job_id=name, company=name, posted_at=NOW - timedelta(hours=2))
        for name in ("sent", "unsent")
    ]
    source.jobs = [first, second]

    async def partial(watch, jobs):
        assert {job.uid for job in jobs} == {first.uid, second.uid}
        return [first]

    with patch.object(publisher, "post_jobs", partial), patch("jobbot.poller.utcnow", return_value=NOW):
        report = run_poll(poller)
    assert report.posted == 1 and report.pending_discord == 1
    assert store.is_seen(watch.channel_id, first.uid)
    assert not store.is_seen(watch.channel_id, second.uid)

    restarted = Store(store.backend)
    run(restarted.start())
    poller = Poller(JobService([source]), restarted, publisher)
    with patch("jobbot.poller.utcnow", return_value=NOW + timedelta(hours=2)):
        report = run_poll(poller)
        assert report.posted == 1 and report.pending_discord == 0
        assert publisher.posts == [(watch.id, [second])]
        assert run_poll(poller).posted == 0
    assert run(store.backend.pending_discord()) == {}


def test_linkedin_rotates_all_search_combinations_and_reports_partial():
    class FakeHttp:
        def __init__(self):
            self.requests = []

        async def get_text(self, url, *, params, **kwargs):
            self.requests.append((params["keywords"], params["location"]))
            return ""

    http = FakeHttp()
    linkedin = LinkedInSource(http)
    query = SearchQuery(roles=("Backend Engineer", "Platform Engineer"),
                        locations=("Bengaluru", "Hyderabad", "Pune"),
                        workplaces=("onsite",))
    window = timedelta(hours=2)
    for _ in range(2):
        jobs = run(linkedin.fetch(query, window))
        assert isinstance(jobs, SourceJobs)
        assert jobs.partial == "4/6 searches covered"
    assert set(http.requests) == {(role, city) for role in query.roles for city in query.locations}


def test_cached_empty_partial_poll_is_not_marked_fully_successful():
    source = FakeSource()

    async def fetch(query, window):
        return SourceJobs([], "skipped boards: example")

    source.fetch = fetch
    poller, store, _ = setup(source)
    result = run(poller.run_once())
    assert result.partial == {source.name: {"skipped boards: example"}}
    assert store.status(source.name).partial == "skipped boards: example"
    assert store.status(source.name).last_ok_at is None
    assert run(poller.run_once()).partial == result.partial


def test_linkedin_resumes_at_first_interrupted_search():
    from jobbot.http import BlockedError

    class FakeHttp:
        def __init__(self):
            self.requests = []
            self.block = True

        async def get_text(self, url, *, params):
            self.requests.append(params["location"])
            if self.block and len(self.requests) == 2:
                raise BlockedError(url, 429, "HTTP 429")
            return ""

    http = FakeHttp()
    source = LinkedInSource(http)
    query = SearchQuery(
        roles=("Software Engineer", "Backend Engineer"),
        locations=("Bengaluru", "Hyderabad", "Pune"),
        workplaces=("onsite",),
    )
    result = run(source.fetch(query, timedelta(hours=2)))
    assert result.partial == "1/6 searches covered (blocked part-way)"
    interrupted = http.requests[-1]

    http.block = False
    run(source.fetch(query, timedelta(hours=2)))
    assert http.requests[2] == interrupted
    assert http.requests[3] == "Pune"


def test_exhausted_linkedin_budget_is_partial_and_keeps_search_position():
    from jobbot.http import RequestBudgetError

    class FakeHttp:
        def __init__(self):
            self.requests = []
            self.limited = True

        async def get_text(self, url, *, params):
            if self.limited and self.requests:
                raise RequestBudgetError(url, None, "hourly request budget reached")
            self.requests.append(params["keywords"])
            return ""

    http = FakeHttp()
    source = LinkedInSource(http)
    query = SearchQuery(roles=("Software Engineer", "Backend Engineer"),
                        locations=("Bengaluru",), workplaces=("onsite",))
    window = timedelta(hours=2)
    assert run(source.fetch(query, window)).partial == (
        "1/2 searches covered (hourly request budget reached)"
    )
    assert run(source.fetch(query, window)).partial == (
        "0/2 searches covered (hourly request budget reached)"
    )
    http.limited = False
    run(source.fetch(query, window))
    assert http.requests == ["Software Engineer", "Backend Engineer", "Software Engineer"]
