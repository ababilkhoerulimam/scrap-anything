"""Per-domain traffic policy and circuit breaker for anti-bot backoff.

Slow portals get a lower concurrency cap and a small delay between requests.
When a domain answers with repeated blocked/challenged responses, the breaker
opens a cooldown window during which that domain runs single-flight with
exponential backoff. State is per process.
"""

from __future__ import annotations

from dataclasses import dataclass, replace
import threading
import time
from typing import Callable, Dict, Optional

from processors.portal_pacing import SLOW_PORTAL_DOMAINS

DEFAULT_BLOCKED_THRESHOLD = 3
DEFAULT_COOLDOWN = 60.0
BASE_BACKOFF = 1.0
MAX_BACKOFF = 8.0


@dataclass(frozen=True)
class DomainPolicy:
    concurrency: int = 0
    delay: float = 0.0
    cooldown: float = DEFAULT_COOLDOWN
    blocked_threshold: int = DEFAULT_BLOCKED_THRESHOLD


DEFAULT_POLICY = DomainPolicy()
SLOW_POLICY = DomainPolicy(concurrency=2, delay=0.08)


def normalize_domain(domain: str) -> str:
    return (domain or "").strip().lower().removeprefix("www.")


def policy_for(domain: str) -> DomainPolicy:
    dom = normalize_domain(domain)
    if any(dom == slow or dom.endswith("." + slow) for slow in SLOW_PORTAL_DOMAINS):
        return SLOW_POLICY
    return DEFAULT_POLICY


class DomainCircuitBreaker:
    """Counts consecutive blocked responses per domain and throttles tripped ones."""

    def __init__(self, clock: Callable[[], float] = time.monotonic):
        self._clock = clock
        self._lock = threading.Lock()
        self._blocked: Dict[str, int] = {}
        self._tripped_until: Dict[str, float] = {}
        self._level: Dict[str, int] = {}

    def record_blocked(self, domain: str, policy: Optional[DomainPolicy] = None) -> bool:
        """Counts one blocked response; returns True when this response trips the breaker."""
        dom = normalize_domain(domain)
        if not dom:
            return False
        pol = policy or policy_for(dom)
        with self._lock:
            streak = self._blocked.get(dom, 0) + 1
            if streak < pol.blocked_threshold:
                self._blocked[dom] = streak
                return False
            self._blocked[dom] = 0
            self._level[dom] = self._level.get(dom, 0) + 1
            self._tripped_until[dom] = self._clock() + pol.cooldown
            return True

    def record_success(self, domain: str) -> None:
        """Clears the blocked streak, backoff level, and cooldown for a domain."""
        dom = normalize_domain(domain)
        if not dom:
            return
        with self._lock:
            self._blocked.pop(dom, None)
            self._tripped_until.pop(dom, None)
            self._level.pop(dom, None)

    def is_throttled(self, domain: str) -> bool:
        dom = normalize_domain(domain)
        with self._lock:
            until = self._tripped_until.get(dom, 0.0)
            if until and self._clock() < until:
                return True
            self._tripped_until.pop(dom, None)
            return False

    def effective_policy(self, domain: str) -> DomainPolicy:
        """Returns the domain policy with cooldown throttling applied when tripped."""
        base = policy_for(domain)
        dom = normalize_domain(domain)
        with self._lock:
            until = self._tripped_until.get(dom, 0.0)
            active = bool(until) and self._clock() < until
            if until and not active:
                self._tripped_until.pop(dom, None)
            level = self._level.get(dom, 1)
        if not active:
            return base
        delay = max(base.delay, min(MAX_BACKOFF, BASE_BACKOFF * (2 ** (level - 1))))
        return replace(base, concurrency=1, delay=delay)

    def reset(self) -> None:
        with self._lock:
            self._blocked.clear()
            self._tripped_until.clear()
            self._level.clear()


default_circuit_breaker = DomainCircuitBreaker()
