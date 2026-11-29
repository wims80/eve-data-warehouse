"""ESI HTTP client: conditional requests, response cache, pacing, persistent cooldowns.

Design §11 is binding. Every request goes through ``_request``; nothing else in the
project talks to ESI. The policy state is written to ``policy.json`` after every change
so a restart never forgets a cooldown or a stop. Response bodies and validators live in a
``ResponseCache`` supplied by the store; the client never imports a database driver.
"""

import hashlib
import json
import logging
import random
import threading
import time
from collections.abc import Callable, Collection, Mapping
from dataclasses import dataclass
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any

import httpx

from evedw.sources.esi.policy import (
    STATUS_EVERY,
    Policy,
    describe_limits,
    header,
    http_date,
    number,
    policy_route,
    server_up,
)
from evedw.sources.everef import user_agent
from evedw.sources.state_file import write_state
from evedw.store.base import CachedResponse, ResponseCache

log = logging.getLogger(__name__)

IN_FLIGHT = threading.Lock()
"""Held while an ESI request is out, for every client in the process: one request in flight
(design §11) even if two jobs ever held a client at once."""

RETRY_STATUS = frozenset({408, 429})
STOP_STATUS = frozenset({403, 420})
MAX_BATCH = 1000
MAX_NAMES = 500
"""Names ``POST /universe/ids`` takes at once (ESI specification, checked 2026-10-13)."""
MAX_WAIT_STEP = 30.0


class EsiError(RuntimeError):
    pass


class EsiStoppedError(EsiError):
    """All ESI work is stopped after a 403 or 420 until an operator resumes it."""


class EsiPermanentError(EsiError):
    """A 4xx that will not change on retry. Record it on the entity, do not retry."""

    def __init__(self, route: str, status: int, body: str) -> None:
        super().__init__(f"ESI {route}: HTTP {status}: {body[:200]}")
        self.route = route
        self.status = status
        self.body = body


class EsiTransientError(EsiError):
    """Retries exhausted; the cooldown has been persisted."""


class EsiBudgetError(EsiError):
    """The daily request budget is spent."""


class EsiDowntimeError(EsiError):
    """ESI work is paused for the daily downtime. Nothing was sent, so nothing failed:
    callers leave their work as it was and come back later."""


@dataclass(frozen=True, slots=True)
class EsiResponse:
    status: int
    body: Any
    observed_at: datetime
    expires_at: datetime
    etag: str | None
    last_modified: str | None
    from_cache: bool
    """Served from the cache without a request."""
    not_modified: bool
    """A conditional request came back 304; ``body`` is the cached one."""


def expiry(headers: Mapping[str, str], now: int, fallback: int) -> int:
    """When a response stops being fresh, from ``Cache-Control``, ``Age``, ``Date`` and
    ``Expires``, else ``now + fallback``."""
    control = (header(headers, "cache-control") or "").lower()
    directives = [part.strip() for part in control.split(",")]
    if "no-cache" in directives or "no-store" in directives:
        return now
    age = max(0, number(headers, "age") or 0)
    date_header = header(headers, "date")
    served = (http_date(date_header) if date_header else None) or now
    elapsed = max(age, now - served)
    for directive in directives:
        if directive.startswith("max-age="):
            try:
                ttl = int(directive[len("max-age=") :].strip('"'))
            except ValueError:
                continue
            return now + max(0, ttl - elapsed)
    expires_header = header(headers, "expires")
    if expires_header is not None:
        expires = http_date(expires_header)
        if expires is None:
            # RFC 9111 §5.3: an invalid Expires, "0" in particular, means already expired.
            return now
        return now + max(0, expires - served - elapsed)
    return now + fallback


def cache_key(base_url: str, method: str, route: str, body: str | None) -> str:
    material = json.dumps([base_url, method, route, body], separators=(",", ":"))
    return hashlib.sha256(material.encode("utf-8")).hexdigest()


def load_policy(path: Path) -> Policy:
    """The persisted policy state, or a fresh one when the file does not exist."""
    try:
        raw: Any = json.loads(path.read_text(encoding="utf-8"))
    except FileNotFoundError:
        return Policy()
    if not isinstance(raw, dict):
        raise ValueError(f"{path}: expected a JSON object")
    return Policy.from_dict(raw)  # pyright: ignore[reportUnknownArgumentType]


def save_policy(path: Path, policy: Policy) -> None:
    """Write the policy state atomically."""
    write_state(path, policy.to_dict())


class EsiClient:
    def __init__(
        self,
        base_url: str,
        *,
        compatibility_date: str,
        contact: str | None,
        cache: ResponseCache,
        policy_path: Path,
        daily_budget: int,
        spacing: float = 1.0,
        client: httpx.Client | None = None,
        attempts: int = 5,
        sleep: Callable[[float], None] = time.sleep,
        clock: Callable[[], float] = time.time,
    ) -> None:
        self.base_url = base_url.rstrip("/")
        self._compatibility_date = compatibility_date
        self._cache = cache
        self._policy_path = policy_path
        self._budget = daily_budget
        self._owns_client = client is None
        self._headers = {"User-Agent": user_agent(contact), "Accept": "application/json"}
        self._client = client or httpx.Client(
            timeout=httpx.Timeout(60.0, connect=15.0), follow_redirects=False
        )
        self._attempts = attempts
        self._sleep = sleep
        self._clock = clock
        self._spacing = spacing
        self._policy = self._load_policy()

    def close(self) -> None:
        """Closes the response cache too, as ``EveRefClient`` does: each job opens its own."""
        if self._owns_client:
            self._client.close()
        self._cache.close()

    # -- policy state --------------------------------------------------------------------

    @property
    def policy(self) -> Policy:
        return self._policy

    def budget_remaining(self) -> int:
        return self._policy.budget_remaining(self._budget, self._today())

    def resume(self) -> None:
        """Operator action: clear a 403/420 stop."""
        self._policy.stopped = None
        self._save_policy()

    def _load_policy(self) -> Policy:
        policy = load_policy(self._policy_path)
        policy.floor = self._spacing
        return policy

    def _save_policy(self) -> None:
        save_policy(self._policy_path, self._policy)

    def _now(self) -> int:
        return int(self._clock())

    def _today(self) -> date:
        return datetime.fromtimestamp(self._clock(), tz=UTC).date()

    # -- downtime ------------------------------------------------------------------------

    def check_downtime(self) -> None:
        """Raise ``EsiDowntimeError`` while ESI work is paused for the daily downtime
        (design §11). While paused, ``/status`` is checked at most once a minute and the
        pause ends when it shows the server back. Every request passes through here."""
        policy = self._policy
        if policy.stopped:
            # Stopped outranks the pause: nothing is checked or written, so an operator's
            # `evedw esi resume` is not overwritten by a /status bookkeeping save.
            raise EsiStoppedError(f"ESI access is stopped: {policy.stopped}; resume to continue")
        if policy.downtime_due(self._clock()):
            self._pause("daily downtime at 11:00 UTC")
        if not policy.downtime_since:
            return
        if self._clock() - policy.status_checked_at < STATUS_EVERY:
            raise EsiDowntimeError(self._paused_text())
        policy.status_checked_at = self._clock()
        self._save_policy()
        try:
            status = self._request(
                "GET",
                "/status",
                body=None,
                fallback_seconds=30,
                store=False,
                gate=False,
                attempts=1,
            ).body
        except (EsiTransientError, EsiPermanentError) as exc:
            log.info("ESI still down: %s", exc)
            raise EsiDowntimeError(self._paused_text()) from None
        if not server_up(status, self._clock()):
            log.info("ESI still down: /status reports %s", json.dumps(status, sort_keys=True))
            raise EsiDowntimeError(self._paused_text())
        minutes = (self._clock() - policy.downtime_since) / 60
        policy.resume_after_downtime(self._clock())
        self._save_policy()
        log.info(
            "ESI back after %.0f min of downtime (server started %s)",
            minutes,
            status.get("start_time"),
        )

    def _pause(self, reason: str) -> None:
        self._policy.pause_for_downtime(self._clock(), reason)
        self._save_policy()
        log.info("ESI paused for downtime (%s); checking /status once a minute", reason)

    def _paused_text(self) -> str:
        policy = self._policy
        since = datetime.fromtimestamp(policy.downtime_since, tz=UTC)
        wait = max(0, policy.status_checked_at + STATUS_EVERY - self._clock())
        return (
            f"ESI paused for downtime since {since:%H:%M:%S} UTC ({policy.downtime_reason}); "
            f"next /status check in {wait:.0f}s"
        )

    # -- public requests -----------------------------------------------------------------

    def get(self, route: str, *, fallback_seconds: int = 3600, store: bool = True) -> EsiResponse:
        """``store=False`` neither reads nor writes the response cache: for requests the
        caller will not repeat within their cache lifetime (design §11)."""
        if not route.startswith("/") or "?" in route or "#" in route:
            raise ValueError(f"ESI GET needs a canonical path, got {route!r}")
        return self._request(
            "GET", route, body=None, fallback_seconds=fallback_seconds, store=store
        )

    def post_ids(
        self,
        route: str,
        ids: Collection[int],
        *,
        fallback_seconds: int = 3600,
        store: bool = True,
    ) -> EsiResponse:
        """POST a batch of at most 1,000 distinct positive IDs, e.g. ``/universe/names``."""
        unique = sorted({int(i) for i in ids})
        if not unique or len(unique) > MAX_BATCH or unique[0] <= 0:
            raise ValueError(f"ESI batches take 1 to {MAX_BATCH} distinct positive IDs")
        body = json.dumps(unique, separators=(",", ":"))
        return self._request(
            "POST", route, body=body, fallback_seconds=fallback_seconds, store=store
        )

    def post_names(self, route: str, names: Collection[str], *, store: bool = False) -> EsiResponse:
        """POST at most 500 distinct names, e.g. ``/universe/ids`` (exact matches only)."""
        unique = sorted({n.strip() for n in names if n.strip()})
        if not unique or len(unique) > MAX_NAMES or any(len(n) > 100 for n in unique):
            raise ValueError(f"ESI name lookups take 1 to {MAX_NAMES} names of 1 to 100 characters")
        body = json.dumps(unique, separators=(",", ":"))
        return self._request("POST", route, body=body, fallback_seconds=3600, store=store)

    # -- the one request path ------------------------------------------------------------

    def _request(
        self,
        method: str,
        route: str,
        *,
        body: str | None,
        fallback_seconds: int,
        store: bool = True,
        gate: bool = True,
        attempts: int | None = None,
    ) -> EsiResponse:
        """``gate=False`` and ``attempts=1`` are for the ``/status`` check alone, which must
        go out while everything else is paused for downtime."""
        policy = self._policy
        if policy.stopped:
            raise EsiStoppedError(f"ESI access is stopped: {policy.stopped}; resume to continue")
        key = cache_key(self.base_url, method, route, body)
        cached = self._cache.get(key) if store else None
        now = self._now()
        if cached is not None and int(cached.expires_at.timestamp()) > now:
            policy.cache_hits += 1
            self._save_policy()
            return self._from_cache(cached, not_modified=False)
        if gate:
            self.check_downtime()
        if policy.budget_remaining(self._budget, self._today()) <= 0:
            raise EsiBudgetError(f"daily ESI budget of {self._budget} requests is spent")

        bucket_route = policy_route(route) if method == "GET" else route
        url = f"{self.base_url}{route}"
        headers = dict(self._headers)
        headers["X-Compatibility-Date"] = self._compatibility_date
        if cached is not None:
            if cached.etag:
                headers["If-None-Match"] = cached.etag
            elif cached.last_modified:
                headers["If-Modified-Since"] = cached.last_modified
        last_error: str = "no attempt made"
        tries = attempts or self._attempts
        for attempt in range(tries):
            if attempt and policy.budget_remaining(self._budget, self._today()) <= 0:
                # Retries are requests too: they stop at the budget like any other.
                raise EsiBudgetError(
                    f"daily ESI budget of {self._budget} requests is spent ({last_error})"
                )
            self._wait_until(policy.ready_at(bucket_route, self._clock()))
            policy.requests += 1
            policy.retries += int(attempt > 0)
            policy.reserve(bucket_route, self._clock())
            policy.charge(self._today())
            self._save_policy()
            try:
                with IN_FLIGHT:
                    response = self._client.request(
                        method,
                        url,
                        headers=headers,
                        content=body.encode("utf-8") if body is not None else None,
                    )
            except httpx.TransportError as exc:
                last_error = f"{type(exc).__name__}: {exc}"
                if policy.outage_expected(self._clock()):
                    self._outage(route, last_error, gate=gate)
                    break
                spacing = policy.spacing
                policy.warn(self._clock())
                self._log_pace(spacing, last_error)
                self._back_off(attempt, route, last_error)
                continue
            now = self._now()
            status = response.status_code
            response_headers = dict(response.headers)
            spacing = policy.spacing
            expected = status >= 500 and policy.outage_expected(self._clock())
            warning = policy.observe(
                bucket_route, status, response_headers, self._clock(), expected=expected
            )
            self._log_pace(spacing, warning)
            if status in STOP_STATUS:
                policy.stopped = f"HTTP {status} on {route} at {now}"
                self._save_policy()
                raise EsiStoppedError(
                    f"ESI {route}: HTTP {status}; all ESI work stopped until an operator resumes"
                )
            if expected:
                last_error = f"HTTP {status}"
                self._outage(route, last_error, gate=gate)
                break
            if status in RETRY_STATUS or status >= 500:
                last_error = f"HTTP {status}"
                if status == 429:
                    last_error += f" ({describe_limits(response_headers)})"
                self._back_off(attempt, route, last_error)
                continue
            self._save_policy()
            if status == 304:
                if cached is None:
                    raise EsiTransientError(f"ESI {route}: 304 without a cached response")
                merged_headers = dict(response_headers)
                if header(merged_headers, "cache-control") is None and cached.cache_control:
                    merged_headers["cache-control"] = cached.cache_control
                entry = self._entry(
                    key,
                    status=cached.status,
                    body=cached.body,
                    headers=merged_headers,
                    now=now,
                    fallback=0,
                    previous=cached,
                )
                self._store(key, entry, merged_headers)
                return self._from_cache(entry, not_modified=True)
            text = response.text
            if 300 <= status < 400:
                # Redirects are not followed (one request per call); the body is no answer.
                raise EsiTransientError(f"ESI {route}: unexpected HTTP {status} redirect")
            if 400 <= status < 500:
                raise EsiPermanentError(route, status, text)
            try:
                json.loads(text)
            except ValueError as exc:
                raise EsiTransientError(f"ESI {route}: invalid JSON body: {exc}") from exc
            entry = self._entry(
                key,
                status=status,
                body=text,
                headers=response_headers,
                now=now,
                fallback=fallback_seconds,
                previous=None,
            )
            if store:
                self._store(key, entry, response_headers)
            return self._from_cache(entry, not_modified=False, fresh=True)
        raise EsiTransientError(
            f"ESI {route}: giving up after {tries} attempts ({last_error}); cooldown persisted"
        )

    # -- helpers -------------------------------------------------------------------------

    def _outage(self, route: str, reason: str, *, gate: bool) -> None:
        """A server error where downtime is expected: no retry and no slowdown. A gated
        request pauses ESI work and raises; the ``/status`` check just reports it."""
        self._save_policy()
        if gate:
            if not self._policy.downtime_since:
                self._pause(f"{reason} on {route}")
            raise EsiDowntimeError(self._paused_text())

    def _log_pace(self, before: float, reason: str | None) -> None:
        after = self._policy.spacing
        if after > before:
            log.warning("ESI pace slowed to %.2fs between requests (%s)", after, reason)
        elif after < before:
            log.info("ESI pace back to %.2fs between requests", after)

    def _wait_until(self, deadline: float) -> None:
        waited = False
        while True:
            remaining = deadline - self._clock()
            if remaining <= 0:
                break
            if not waited:
                self._policy.pauses += 1
                waited = True
                log.debug("ESI pacing: waiting %.0fs", remaining)
            self._sleep(min(MAX_WAIT_STEP, max(0.05, remaining)))

    def _back_off(self, attempt: int, route: str, reason: str) -> None:
        delay = (1 << min(attempt, 5)) + random.randint(0, 2)
        now = self._now()
        self._policy.blocked_until = max(self._policy.blocked_until, now + delay)
        self._save_policy()
        # The pause is the longest of the backoff and what the response's headers asked for.
        log.warning(
            "ESI %s: %s (attempt %d of %d), pausing %ds",
            route,
            reason,
            attempt + 1,
            self._attempts,
            self._policy.blocked_until - now,
        )

    @staticmethod
    def _entry(
        key: str,
        *,
        status: int,
        body: str,
        headers: Mapping[str, str],
        now: int,
        fallback: int,
        previous: CachedResponse | None,
    ) -> CachedResponse:
        etag = header(headers, "etag") or (previous.etag if previous else None)
        last_modified = header(headers, "last-modified") or (
            previous.last_modified if previous else None
        )
        return CachedResponse(
            key=key,
            status=status,
            body=body,
            etag=etag,
            last_modified=last_modified,
            cache_control=header(headers, "cache-control"),
            observed_at=datetime.fromtimestamp(now, tz=UTC),
            expires_at=datetime.fromtimestamp(expiry(headers, now, fallback), tz=UTC),
        )

    def _store(self, key: str, entry: CachedResponse, headers: Mapping[str, str]) -> None:
        control = (header(headers, "cache-control") or "").lower()
        cacheable = "no-store" not in [part.strip() for part in control.split(",")]
        if cacheable:
            self._cache.put(entry)
        else:
            self._cache.delete(key)

    @staticmethod
    def _from_cache(
        entry: CachedResponse, *, not_modified: bool, fresh: bool = False
    ) -> EsiResponse:
        return EsiResponse(
            status=entry.status,
            body=json.loads(entry.body),
            observed_at=entry.observed_at,
            expires_at=entry.expires_at,
            etag=entry.etag,
            last_modified=entry.last_modified,
            from_cache=not fresh and not not_modified,
            not_modified=not_modified,
        )
