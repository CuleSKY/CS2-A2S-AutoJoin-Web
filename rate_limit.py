from __future__ import annotations

import time
from collections import deque
from dataclasses import dataclass, field


@dataclass(slots=True)
class _WindowState:
    events: deque[float] = field(default_factory=deque)
    blocked_until: float = 0.0


class SlidingWindowRateLimiter:
    def __init__(self, limit: int, window_s: float, block_s: float) -> None:
        self.limit = limit
        self.window_s = window_s
        self.block_s = block_s
        self._states: dict[str, _WindowState] = {}

    def allow_and_record(self, key: str) -> bool:
        now = time.monotonic()
        state = self._states.setdefault(key, _WindowState())

        if now < state.blocked_until:
            return False

        self._prune(state.events, now)
        state.events.append(now)

        if len(state.events) >= self.limit:
            state.events.clear()
            state.blocked_until = now + self.block_s
            return False

        return True

    def blocked_seconds_left(self, key: str) -> int:
        state = self._states.get(key)
        if state is None:
            return 0
        now = time.monotonic()
        if now >= state.blocked_until:
            return 0
        return int(state.blocked_until - now)

    def _prune(self, events: deque[float], now: float) -> None:
        threshold = now - self.window_s
        while events and events[0] < threshold:
            events.popleft()
