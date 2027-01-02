import json
from datetime import timedelta
from unittest.mock import patch

from conftest import NOW, run
from jobbot.http import BlockedError
from jobbot.models import SearchQuery
from jobbot.service import JobService
from jobbot.sources import build_sources
from jobbot.sources.company_boards import load_companies
from jobbot.sources.linkedin import LinkedInCompanySource
from test_poller import run_poll, setup


def card(job_id, title, company, location):
    return f"""
    <div class="base-search-card" data-entity-urn="urn:li:jobPosting:{job_id}">
        <h3 class="base-search-card__title">{title}</h3>
        <h4 class="base-search-card__subtitle">{company}</h4>
        <span class="job-search-card__location">{location}</span>
        <time>12 hours ago</time>
    </div>
    """


class CompanySearchHttp:
    def __init__(self):
        self.requests = []
        self.responses = {}
        self.blocked = None

    async def get_text(self, url, *, params=None, **kwargs):
        if params is None:
            return '<div class="show-more-less-html__markup">4 years of software experience</div>'
        self.requests.append(params)
        company = params["keywords"].removesuffix(" software engineer")
        if company == self.blocked:
            raise BlockedError(url, 429, "cooling down")
        return self.responses.get(company, "")


def test_india_company_source_requires_explicit_opt_in_and_linkedin(tmp_path):
    config = tmp_path / "companies.json"
    config.write_text(json.dumps({
        "india_high_compensation": {"companies": {
            "Google": {"careers": "https://careers.google.com/"},
            "Apple": {"careers": "https://jobs.apple.com/"},
            "Rubrik": {"board": {"source": "greenhouse", "entry": "rubrik"}},
        }},
        "greenhouse": ["rubrik"],
    }))
    companies = load_companies(config)
    assert companies["linkedin_india_companies"] == ["Google", "Apple"]
    http = CompanySearchHttp()
    assert [s.name for s in build_sources(http, ["linkedin"], companies)] == ["linkedin"]
    assert build_sources(http, ["linkedin_india_companies"], companies) == []
    assert [s.name for s in build_sources(http, ["linkedin", "linkedin_india_companies"], companies)] == [
        "linkedin", "linkedin_india_companies",
    ]
    assert [s.name for s in build_sources(http, ["linkedin", "linkedin_india_companies"], {})] == ["linkedin"]
    assert [s.name for s in build_sources(CompanySearchHttp(), ["greenhouse"], companies)] == ["greenhouse"]


def test_scheduled_rotation_covers_29_companies_and_shares_requests():
    names = [f"Employer {i}" for i in range(1, 30)]
    http = CompanySearchHttp()
    source = LinkedInCompanySource(http, names)
    software = SearchQuery(roles=("software engineer",))
    backend = SearchQuery(roles=("backend engineer",), locations=("Bengaluru",))
    windows = {source.name: timedelta(hours=2)}
    service = JobService([source])

    assert run(service.collect(software, timedelta(hours=2))).attempted == set()
    explicit_watch = SearchQuery(roles=software.roles, companies=(names[0],))
    assert run(service.collect(explicit_watch, windows)).attempted == set()

    with patch("jobbot.sources.linkedin.utcnow", return_value=NOW):
        first = run(service.collect(software, windows, now=NOW))
        second = run(service.collect(backend, windows, now=NOW))
        assert first.partial == second.partial == {source.name: "2/29 companies checked this poll"}
        assert len(http.requests) == 2
        for _ in range(14):
            run(source.fetch(source.poll_query, timedelta(hours=2)))
    assert [params["keywords"] for params in http.requests[:29]] == [
        f"{name} software engineer" for name in names
    ]
    assert all(params["geoId"] == "102713980" and params["f_TPR"] == "r172800" for params in http.requests)


def test_poll_posts_only_recent_india_software_jobs_for_the_employer():
    http = CompanySearchHttp()
    http.responses["Google"] = "".join([
        card(111, "Software Engineer III", "Google", "Bengaluru, India"),
        card(222, "Software Engineer III", "Agency hiring for Google", "Bengaluru, India"),
        card(333, "Software Engineer III", "Google", "California, United States"),
        card(444, "Account Executive", "Google", "Bengaluru, India"),
        card(555, "Software Engineer III", "Google", "Mumbai, India").replace("12 hours", "2 days"),
    ])
    source = LinkedInCompanySource(http, ["Google"])
    poller, _, publisher = setup(source)

    with patch("jobbot.sources.linkedin.utcnow", return_value=NOW), patch("jobbot.poller.utcnow", return_value=NOW):
        report = run_poll(poller)
        assert run_poll(poller).posted == 0
    assert report.posted == 1 and not report.partial
    assert [job.uid for _, jobs in publisher.posts for job in jobs] == ["linkedin:111"]


def test_rotation_resumes_at_company_interrupted_by_a_block():
    http = CompanySearchHttp()
    http.blocked = "Microsoft"
    source = LinkedInCompanySource(http, ["Google", "Microsoft", "Amazon"])
    first = run(source.fetch(source.poll_query, timedelta(hours=2)))
    assert first.partial == "1/3 companies checked this poll; stopped after a block"

    http.blocked = None
    run(source.fetch(source.poll_query, timedelta(hours=2)))
    assert [params["keywords"] for params in http.requests[2:]] == [
        "Microsoft software engineer", "Amazon software engineer",
    ]
