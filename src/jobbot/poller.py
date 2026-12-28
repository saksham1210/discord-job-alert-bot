"""The hourly run: find new jobs for every enabled watch and hand them to a publisher.

Channel watches post to Discord (and optionally e-mail). Company watches deliver by e-mail,
Discord, or both, as chosen per watch. Both kinds share the same fetch, filter and seen logic."""

from __future__ import annotations

import asyncio
import logging
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from typing import Protocol

from .companies import job_in_companies
from .models import Job, Watch
from .service import CollectResult, JobService, SourceCheckProgress, sort_jobs
from .store import Store
from .util import utcnow

log = logging.getLogger(__name__)

MIN_WINDOW = timedelta(minutes=65)
MAX_WINDOW = timedelta(hours=24)
ENRICH_BUDGET_PER_RUN = 25
OUTAGE_NOTICE_AFTER = 3  # consecutive failed runs before the channels are told once


class Publisher(Protocol):
    async def post_jobs(self, watch: Watch, jobs: list[Job]) -> bool:
        """Send all the jobs to the watch's channel. False if it could not be delivered."""

    async def post_notice(self, channel_id: int, text: str) -> None: ...


class Emailer(Protocol):
    async def send_watch_email(self, watch: Watch, jobs: list[Job]) -> bool:
        """E-mail the jobs to the watch's addresses. Best effort."""


@dataclass(frozen=True, slots=True)
class PollFailure:
    kind: str
    http_status: int | None = None


@dataclass(slots=True)
class PollProgress:
    watch_number: int = 0
    watches_total: int = 0
    source_checks: SourceCheckProgress = field(default_factory=SourceCheckProgress)


@dataclass
class RunReport:
    watches: int = 0
    posted: int = 0
    baselined: int = 0
    errors: dict[str, str] = field(default_factory=dict)
    db_ops: int = 0
    partial: dict[str, set[str]] = field(default_factory=dict)
    pending_discord: int = 0
    attempted: set[str] = field(default_factory=set)
    failures: dict[str, PollFailure] = field(default_factory=dict)


def window_for(last_ok: datetime | None, now: datetime) -> timedelta:
    """How far back a source should be asked to look: since it last worked, within bounds."""
    if last_ok is None:
        return MIN_WINDOW
    gap = now - last_ok + timedelta(minutes=5)
    return max(MIN_WINDOW, min(MAX_WINDOW, gap))


class Poller:
    def __init__(
        self,
        service: JobService,
        store: Store,
        publisher: Publisher,
        emailer: Emailer | None = None,
    ) -> None:
        self.service = service
        self.store = store
        self.publisher = publisher
        self.emailer = emailer
        self._email_tasks: set[asyncio.Task[None]] = set()

    def _queue_email(self, watch: Watch, jobs: list[Job]) -> None:
        """Send the e-mail in the background so it can never hold up Discord or the next watch."""
        if self.emailer is None or not watch.emails or not jobs:
            return
        try:
            task = asyncio.create_task(self._send_email(watch, list(jobs)))
        except RuntimeError:  # no running loop; nothing sensible to do
            return
        self._email_tasks.add(task)
        task.add_done_callback(self._email_tasks.discard)

    async def _send_email(self, watch: Watch, jobs: list[Job]) -> None:
        try:
            assert self.emailer is not None
            await self.emailer.send_watch_email(watch, jobs)
        except Exception:  # noqa: BLE001
            log.exception("e-mail for watch %s failed", watch.id)

    async def drain_emails(self, timeout: float | None = None) -> None:
        """Wait for e-mails still being sent (used when shutting down and in tests)."""
        pending = list(self._email_tasks)
        if pending:
            await asyncio.wait(pending, timeout=timeout)

    def _runnable(self, watch: Watch) -> bool:
        # An e-mail-only company watch cannot deliver anything without an e-mailer. Skipping it keeps
        # its jobs unseen, so they are delivered once e-mail is configured.
        if watch.is_company_watch and watch.delivery == "email" and self.emailer is None:
            return False
        return True

    async def _deliver(self, watch: Watch, jobs: list[Job], report: RunReport) -> set[str]:
        already_posted = [j for j in jobs if self.store.is_seen(watch.channel_id, j.uid)]
        to_post = [j for j in jobs if not self.store.is_seen(watch.channel_id, j.uid)]
        result = await self.publisher.post_jobs(watch, to_post) if to_post else False
        posted = to_post if result is True else result or []
        completed = already_posted + posted
        await self.store.finish_discord(watch, completed)
        report.posted += len(posted)
        if watch.delivers_by_email:
            self._queue_email(watch, completed)
        return {j.uid for j in completed}

    async def run_once(
        self, *, guild_id: int | None = None, progress: PollProgress | None = None
    ) -> RunReport:
        report = RunReport()
        ops_before = self.store.ops
        watches = [
            w for w in self.store.enabled_watches()
            if (guild_id is None or w.guild_id == guild_id) and self._runnable(w)
        ]
        report.watches = len(watches)
        if progress is not None:
            progress.watches_total = report.watches
        if not watches:
            return report

        now = utcnow()
        windows = {
            s.name: window_for(self.store.status(s.name).last_ok_at, now) for s in self.service.sources
        }
        attempted = report.attempted
        failed: dict[str, str] = {}
        budget = ENRICH_BUDGET_PER_RUN
        # Compute once per run: watches with the same search share one collect, and a job's
        # detail page is read at most once, however many watches it matches.
        collect_memo: dict[tuple[str, tuple[str, ...]], CollectResult] = {}
        enrich_memo: dict[str, Job | None] = {}

        pending = await self.store.backend.pending_discord()
        for watch_number, watch in enumerate(watches, start=1):
            if progress is not None:
                progress.watch_number = watch_number
                progress.source_checks = SourceCheckProgress()
            try:
                queued = pending.get(watch.id, [])
                if not watch.delivers_to_discord:
                    queued = []
                report.pending_discord += len(queued)
                delivered = await self._deliver(watch, queued, report) if queued else set()
                remaining = {job.uid for job in queued} - delivered
                report.pending_discord -= len(delivered)
                if not watch.enabled:
                    continue
                budget = await self._run_watch(
                    watch, windows, now, budget, attempted, failed, report, collect_memo,
                    enrich_memo, remaining, progress.source_checks if progress is not None else None
                )
            except Exception:  # noqa: BLE001 - one broken watch must not stop the others
                log.exception("watch %s failed", watch.id)

        if guild_id is None:
            # A server-scoped run must not advance the shared fetch window or outage counter.
            channel_watches = [w for w in watches if not w.is_company_watch]
            await self._update_status(attempted, failed, now, channel_watches, report.partial)
            await self.store.prune_if_due()
        report.errors = failed
        report.db_ops = self.store.ops - ops_before
        return report

    async def _run_watch(
        self,
        watch: Watch,
        windows: dict[str, timedelta],
        now: datetime,
        budget: int,
        attempted: set[str],
        failed: dict[str, str],
        report: RunReport,
        collect_memo: dict[tuple[str, tuple[str, ...]], CollectResult],
        enrich_memo: dict[str, Job | None],
        pending: set[str],
        source_progress: SourceCheckProgress | None,
    ) -> int:
        memo_key = (watch.query.cache_key, tuple(watch.query.companies))
        collected = collect_memo.get(memo_key)
        if collected is None:
            collected = await self.service.collect(watch.query, windows, now=now, progress=source_progress)
            collect_memo[memo_key] = collected
        elif source_progress is not None:
            source_progress.total = source_progress.finished = len(collected.attempted)
        attempted |= collected.attempted
        for name, detail in collected.partial.items():
            report.partial.setdefault(name, set()).add(detail)
        for name, err in collected.errors.items():
            failed[name] = str(err)
            report.failures[name] = PollFailure("blocked" if err.blocked else "source", err.http_status)

        scope = watch.seen_scope
        # A company watch keeps only jobs from its companies. Channel watches keep everything.
        candidates = [
            j for j in collected.jobs
            if not watch.is_company_watch or job_in_companies(j.company, watch.companies)
        ]

        # Sources without timestamps: the first time we see one for this watch, just remember
        # what is already listed so nothing old is posted or e-mailed.
        baseline_rows: list[tuple[int, str]] = []
        baseline_uids: list[str] = []
        for name in collected.ok_sources:
            source = self.service.source(name)
            if source is None or not source.undated or self.store.has_baseline(watch.id, name):
                continue
            baseline_rows.append((watch.id, name))
            baseline_uids += [j.uid for j in candidates if j.source == name]
        if baseline_rows:
            await self.store.mark_seen(scope, baseline_uids)
            await self.store.add_baselines(baseline_rows)
            report.baselined += len(baseline_uids)
        baselined_sources = {name for _, name in baseline_rows}

        fresh = [
            j
            for j in candidates
            if j.source not in baselined_sources and j.uid not in pending and not self.store.is_seen(scope, j.uid)
        ]
        if not fresh:
            return budget

        needing = sum(1 for j in fresh if j.needs_detail and j.uid not in enrich_memo)
        enriched = await self.service.enrich(
            fresh, watch.query, budget=budget, now=now, memo=enrich_memo
        )
        budget = max(0, budget - min(needing, budget))
        accepted = sort_jobs(enriched.accepted)
        await self.store.mark_seen(scope, [j.uid for j in enriched.rejected])
        if not accepted:
            return budget

        if watch.delivers_to_discord:
            # Record matches before Discord I/O, independently of the source look-back window.
            try:
                await self.store.backend.enqueue_discord(watch.id, accepted)
            except Exception:
                for name in collected.ok_sources:
                    failed[name] = "could not persist pending Discord deliveries"
                    report.failures[name] = PollFailure("delivery")
                raise
            report.pending_discord += len(accepted)
            completed = await self._deliver(watch, accepted, report)
            report.pending_discord -= len(completed)
        else:
            await self.store.mark_seen(scope, [j.uid for j in accepted])
            if watch.delivers_by_email:
                self._queue_email(watch, accepted)
        return budget

    async def _update_status(
        self,
        attempted: set[str],
        failed: dict[str, str],
        now: datetime,
        watches: list[Watch],
        partial: dict[str, set[str]],
    ) -> None:
        if not attempted:
            return
        for name in attempted:
            status = self.store.status(name)
            status.partial = " / ".join(sorted(partial.get(name, ())))[:600] or None
            if name in failed:
                status.consecutive_failures += 1
                status.last_error = failed[name][:300]
                status.last_error_at = now
                if status.consecutive_failures >= OUTAGE_NOTICE_AFTER and not status.notified:
                    status.notified = True
                    await self._announce_outage(name, status.last_error, watches)
            else:
                if not status.partial:
                    status.last_ok_at = now
                status.consecutive_failures = 0
                status.last_error = None
                status.notified = False
        await self.store.save_statuses(attempted)

    async def _announce_outage(self, source: str, error: str | None, watches: list[Watch]) -> None:
        text = (
            f"Heads up: the **{source}** job source has failed {OUTAGE_NOTICE_AFTER} runs in a row "
            f"({error or 'unknown error'}). Other sources keep working and the bot will keep retrying."
        )
        for channel_id in sorted({w.channel_id for w in watches if not w.is_company_watch}):
            try:
                await self.publisher.post_notice(channel_id, text)
            except Exception:  # noqa: BLE001
                log.exception("could not send outage notice to %s", channel_id)
