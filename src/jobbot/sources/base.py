from __future__ import annotations

import asyncio
import time
from abc import ABC, abstractmethod
from datetime import timedelta

from ..models import Job, SearchQuery


class SourceError(Exception):
    """A source could not be read. `blocked` means the site refused us."""

    def __init__(
        self, source: str, message: str, *, blocked: bool = False, http_status: int | None = None
    ) -> None:
        super().__init__(f"{source}: {message}")
        self.source = source
        self.blocked = blocked
        self.http_status = http_status


class SourceJobs(list[Job]):
    """Usable results from a source that only covered part of a search."""

    def __init__(self, jobs: list[Job], partial: str, *, catchup: timedelta | None = None) -> None:
        super().__init__(jobs)
        self.partial = partial
        self.catchup = catchup


class JobSource(ABC):
    name: str = ""
    label: str = ""
    # Jobs from this source carry no timestamp, so "new" can only mean "not seen before".
    undated: bool = False
    # Experience can only be read with a second request per job (see enrich()).
    needs_enrich: bool = False
    # The source can search for specific companies (query.companies), so its cache key includes them.
    uses_companies: bool = False
    # A fixed query shared across scheduled watches. These sources do not run for /jobs.
    poll_query: SearchQuery | None = None

    def supports(self, query: SearchQuery) -> bool:
        return True

    @abstractmethod
    async def fetch(self, query: SearchQuery, window: timedelta) -> list[Job]:
        """Candidate jobs for the query. Final filtering happens in filters.matches()."""

    async def enrich(self, job: Job) -> Job | None:
        """Fill in details that need an extra request. None drops the job."""
        return job


class FeedSource(JobSource):
    """A source that publishes one big list. Downloaded once and shared by every query."""

    ttl_seconds: float = 30 * 60

    def __init__(self) -> None:
        self._cache: tuple[float, list[Job]] | None = None
        self._lock = asyncio.Lock()

    @abstractmethod
    async def load(self) -> list[Job]:
        """Download and parse the whole feed."""

    async def _jobs(self) -> list[Job]:
        async with self._lock:
            if self._cache and time.monotonic() - self._cache[0] < self.ttl_seconds:
                return self._cache[1]
            jobs = await self.load()
            self._cache = (time.monotonic(), jobs)
            return jobs

    async def fetch(self, query: SearchQuery, window: timedelta) -> list[Job]:
        return await self._jobs()
