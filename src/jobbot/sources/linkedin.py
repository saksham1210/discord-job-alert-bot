from __future__ import annotations

import asyncio
import logging
import math
import re
from dataclasses import replace
from datetime import datetime, timedelta

from bs4 import BeautifulSoup

from ..companies import job_in_companies
from ..filters import is_india, location_mentions, parse_experience, role_matches
from ..http import BlockedError, HttpClient, HttpError, RequestBudgetError
from ..models import HYBRID, ONSITE, REMOTE, Job, SearchQuery
from ..util import clean, parse_relative_time, utcnow
from .base import JobSource, SourceError, SourceJobs

log = logging.getLogger(__name__)

SEARCH_URL = "https://www.linkedin.com/jobs-guest/jobs/api/seeMoreJobPostings/search"
DETAIL_URL = "https://www.linkedin.com/jobs-guest/jobs/api/jobPosting/{job_id}"
INDIA_GEO_ID = "102713980"
MAX_REQUESTS_PER_FETCH = 4


def parse_search_html(html: str, now: datetime) -> list[Job]:
    """Parse the HTML fragment returned by LinkedIn's logged-out search.

    The cards do not say whether a job is on-site, hybrid or remote (and the logged-out search
    ignores LinkedIn's work-type filter, checked against the live site), so only the title and
    location text is used to tell. Years of experience, when present, are usually only on the
    detail page — those cards are marked needs_detail so enrich() can fetch them."""
    soup = BeautifulSoup(html, "html.parser")
    jobs: list[Job] = []
    seen: set[str] = set()
    for card in soup.select("div.base-search-card, div.job-search-card"):
        urn = card.get("data-entity-urn", "")
        match = re.search(r"(\d+)$", urn)
        if not match:
            continue
        job_id = match.group(1)
        if job_id in seen:
            continue
        seen.add(job_id)
        title_el = card.select_one(".base-search-card__title")
        company_el = card.select_one(".base-search-card__subtitle")
        location_el = card.select_one(".job-search-card__location")
        time_el = card.select_one("time")
        title = clean(title_el.get_text()) if title_el else ""
        if not title:
            continue
        location = clean(location_el.get_text()) if location_el else ""
        posted = parse_relative_time(clean(time_el.get_text()) if time_el else "", now)
        low = f"{title} {location}".lower()
        exp = parse_experience(title)
        jobs.append(
            Job(
                source="linkedin",
                source_label="LinkedIn",
                job_id=job_id,
                title=title,
                company=clean(company_el.get_text()) if company_el else "",
                location=location,
                url=f"https://www.linkedin.com/jobs/view/{job_id}",
                posted_at=posted,
                remote=True if "remote" in low else None,
                yoe_min=exp[0] if exp else None,
                yoe_max=exp[1] if exp else None,
                needs_detail=exp is None,
            )
        )
    return jobs


def parse_detail_html(html: str) -> tuple[float, float | None] | None:
    """Years of experience from a guest jobPosting fragment, or None if the listing does not say."""
    soup = BeautifulSoup(html, "html.parser")
    parts: list[str] = []
    desc = soup.select_one("div.show-more-less-html__markup")
    if desc:
        parts.append(desc.get_text(" ", strip=True))
    for row in soup.select("li.description__job-criteria-item, span.description__job-criteria-text"):
        parts.append(row.get_text(" ", strip=True))
    return parse_experience(" ".join(parts))


MAX_COMPANY_REQUESTS = 8  # one search per watched company; matches MAX_COMPANIES_PER_WATCH


def _company_param_sets(query: SearchQuery, base: dict[str, str]) -> list[dict[str, str]]:
    """Company watches: one search per company, in the first location. The role, experience and
    work-type filters are applied afterwards to whatever the company's jobs are."""
    place = query.locations[0]
    sets: list[dict[str, str]] = []
    for company in query.companies[:MAX_COMPANY_REQUESTS]:
        params = {**base, "keywords": company}
        if place.lower() in {"india", "bharat"}:
            params.update(location="India", geoId=INDIA_GEO_ID)
        else:
            params["location"] = place
        sets.append(params)
    return sets


def build_param_sets(query: SearchQuery, window: timedelta, *, capped: bool = True) -> list[dict[str, str]]:
    """One request per (role, place). The hour window goes to LinkedIn as f_TPR=r<seconds>.

    LinkedIn's logged-out search cannot filter by work type, so on-site and hybrid searches use the
    plain place search (jobs of unknown type fit both). A search that wants remote jobs adds one
    request with "remote" as a keyword; the result cards that do not say remote are filtered out later."""
    seconds = max(3600, int(math.ceil(window.total_seconds() / 300.0) * 300))
    base = {"f_TPR": f"r{seconds}", "start": "0"}
    if query.companies:
        return _company_param_sets(query, base)
    sets: list[dict[str, str]] = []
    modes = set(query.workplaces)
    in_place = [m for m in (ONSITE, HYBRID) if m in modes]
    for role in query.roles:
        if in_place:
            for place in query.locations:
                params = {**base, "keywords": role}
                if place.lower() in {"india", "bharat"}:
                    params.update(location="India", geoId=INDIA_GEO_ID)
                else:
                    params["location"] = place
                sets.append(params)
        if REMOTE in modes:
            place = query.locations[0]
            params = {**base, "keywords": f"{role} remote", "location": place}
            if place.lower() in {"india", "bharat"}:
                params["geoId"] = INDIA_GEO_ID
            sets.append(params)
    # Remove duplicates while keeping order, then cap the request count.
    unique: list[dict[str, str]] = []
    for params in sets:
        if params not in unique:
            unique.append(params)
    return unique[:MAX_REQUESTS_PER_FETCH] if capped else unique


class LinkedInSource(JobSource):
    name = "linkedin"
    label = "LinkedIn"
    needs_enrich = True
    uses_companies = True

    def __init__(self, http: HttpClient) -> None:
        self.http = http
        self._next_search: dict[str, int] = {}
        self._search_lock = asyncio.Lock()

    async def fetch(self, query: SearchQuery, window: timedelta) -> list[Job]:
        # Several watches and /jobs can share this source. Advance a cursor only once per batch.
        async with self._search_lock:
            return await self._fetch_batch(query, window)

    async def _fetch_batch(self, query: SearchQuery, window: timedelta) -> list[Job]:
        jobs: dict[str, Job] = {}
        now = utcnow()
        failure: HttpError | None = None
        params_list = build_param_sets(query, window, capped=False)
        cap = MAX_REQUESTS_PER_FETCH
        rotating = len(params_list) > cap
        key = query.cache_key
        offset = self._next_search.get(key, 0) % max(1, len(params_list))
        selected = (params_list[offset:] + params_list[:offset])[:cap]
        catchup = timedelta(hours=24) if rotating else None
        completed = 0
        for params in selected:
            if catchup:
                params = {**params, "f_TPR": "r86400"}
            try:
                html = await self.http.get_text(SEARCH_URL, params=params)
            except HttpError as exc:
                failure = exc
                break
            for job in parse_search_html(html, now):
                jobs.setdefault(job.job_id, job)
            completed += 1
            if len(params_list) > 1:
                if len(self._next_search) >= 400 and key not in self._next_search:
                    self._next_search.pop(next(iter(self._next_search)))
                self._next_search[key] = (offset + completed) % len(params_list)
        if isinstance(failure, RequestBudgetError):
            return SourceJobs(
                list(jobs.values()),
                f"{completed}/{len(params_list)} searches covered (hourly request budget reached)",
                catchup=catchup,
            )
        if failure is not None and not completed:
            raise failure
        if rotating or failure is not None:
            detail = f"{completed}/{len(params_list)} searches covered"
            if failure is not None:
                reason = "blocked part-way" if isinstance(failure, BlockedError) else "request failed part-way"
                detail += f" ({reason})"
                log.warning("linkedin: %s, using %d jobs from earlier requests: %s", reason, len(jobs), failure)
            return SourceJobs(list(jobs.values()), detail, catchup=catchup)
        return list(jobs.values())

    async def enrich(self, job: Job) -> Job | None:
        """Fetch the guest detail page and fill years when the listing states them.

        Always clears needs_detail. On 429/empty HTML the job is returned unchanged so the alert
        still posts — just without an experience line."""
        if not job.needs_detail:
            return job
        try:
            html = await self.http.get_text(DETAIL_URL.format(job_id=job.job_id))
        except (BlockedError, HttpError) as exc:
            log.info("linkedin: could not enrich %s (%s); posting without years", job.job_id, exc)
            return replace(job, needs_detail=False)
        exp = parse_detail_html(html)
        if exp is None:
            return replace(job, needs_detail=False)
        return replace(job, yoe_min=exp[0], yoe_max=exp[1], needs_detail=False)


_COMPANY_REQUESTS_PER_POLL = 2
_COMPANY_LOOKBACK = timedelta(hours=24)
_COMPANY_ROTATION_LOOKBACK = timedelta(hours=48)
_COMPANY_ALIASES = {
    "Amazon": ("Amazon Web Services", "AWS"),
    "Booking.com": ("Booking Holdings",),
    "D. E. Shaw India": ("D. E. Shaw", "DE Shaw"),
    "Eightfold AI": ("Eightfold",),
    "JPMorgan Chase": ("JPMorgan", "J.P. Morgan"),
    "Slice": ("slice bank",),
}


class LinkedInCompanySource(JobSource):
    """A shared rotation of India employer searches for scheduled Discord watches."""

    name = "linkedin_india_companies"
    label = "LinkedIn India companies"
    poll_query = SearchQuery(roles=("software engineer",))

    def __init__(self, http: HttpClient, companies: list[str]) -> None:
        self.http = http
        self.companies = tuple(dict.fromkeys(companies))
        self._next_company = 0

    def supports(self, query: SearchQuery) -> bool:
        # Explicit company watches already have their own company search.
        return not query.companies and is_india(query.locations)

    async def fetch(self, query: SearchQuery, window: timedelta) -> list[Job]:
        now = utcnow()
        size = len(self.companies)
        jobs: dict[str, Job] = {}
        completed = 0
        unavailable = 0
        blocked: BlockedError | None = None
        budget_reached = False
        lookback = _COMPANY_ROTATION_LOOKBACK if size > 24 else _COMPANY_LOOKBACK
        for _ in range(min(size, _COMPANY_REQUESTS_PER_POLL)):
            company = self.companies[self._next_company]
            params = {
                "keywords": f"{company} software engineer",
                "location": "India",
                "geoId": INDIA_GEO_ID,
                "f_TPR": f"r{int(lookback.total_seconds())}",
                "start": "0",
            }
            try:
                html = await self.http.get_text(SEARCH_URL, params=params)
            except BlockedError as exc:
                # The shared HTTP client is cooling down for this host. Start here next time.
                blocked = exc
                break
            except RequestBudgetError:
                budget_reached = True
                break
            except HttpError as exc:
                unavailable += 1
                log.warning("%s: %s search failed: %s", self.name, company, exc)
            else:
                completed += 1
                names = (company, *_COMPANY_ALIASES.get(company, ()))
                for job in parse_search_html(html, now):
                    if (
                        job.posted_at is not None
                        and job_in_companies(job.company, names)
                        and location_mentions(job.location, query.locations)
                        and role_matches(query.roles[0], job.title)
                    ):
                        # Keep the normal LinkedIn job identity for enrichment and deduplication.
                        jobs.setdefault(job.job_id, job)
            self._next_company = (self._next_company + 1) % size

        if not completed and (blocked or unavailable):
            reason = "LinkedIn blocked company searches" if blocked else "company searches failed"
            raise SourceError(self.name, reason, blocked=blocked is not None,
                              http_status=blocked.status if blocked else None)

        detail = ""
        if completed < size:
            detail = f"{completed}/{size} companies checked this poll"
            if unavailable:
                detail += f"; {unavailable} failed"
            if blocked:
                detail += "; stopped after a block"
            if budget_reached:
                detail += "; hourly request budget reached"
        return SourceJobs(list(jobs.values()), detail, catchup=lookback)
