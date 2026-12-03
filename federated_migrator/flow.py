"""How many source reads run at once, and when to stop asking the source.

The link and SQL Server, not the cluster, limit a federated copy. This
controller looks for the smallest number of streams that still gives the best
throughput, and it backs away from a source that is in trouble:

  climb     one more stream is tried; it is kept only if throughput rose,
            otherwise the controller returns to the level that paid off
  shrink    one fewer when throughput falls
  incident  half, once per incident, when reads start failing
  breaker   after several failures in a row every stream pauses, then a single
            read probes the source; after repeated failed probes the run stops
            instead of pushing every remaining range at a source that is down
"""

from __future__ import annotations

import threading
import time
from contextlib import contextmanager
from typing import Callable, Iterator, Optional


class SourceUnavailable(RuntimeError):
    """The breaker gave up on the source for this run."""


class Aimd:
    def __init__(
        self,
        start: int = 2,
        ceiling: int = 8,
        *,
        grow: float = 1.05,
        shrink: float = 0.85,
        clock: Callable[[], float] = time.monotonic,
        incident_seconds: float = 30.0,
        breaker: int = 6,
        cooloff: float = 60.0,
        max_trips: int = 5,
        hold_windows: int = 4,
    ):
        self.ceiling = max(1, int(ceiling))
        self.limit = max(1, min(int(start), self.ceiling))
        self.paused = False  # set from the control table
        self.aborted = False  # no further read is started in this run
        self.reason = ""  # why, once aborted
        self.trips = 0  # breaker trips since the last successful read
        self._grow, self._shrink, self._clock = grow, shrink, clock
        self._incident, self._breaker = float(incident_seconds), max(1, int(breaker))
        self._cooloff, self._max_trips, self._hold_windows = float(cooloff), int(max_trips), int(hold_windows)
        self._cv = threading.Condition()
        self._active = 0
        self._ref: Optional[float] = None  # throughput at the last level that paid off
        self._trial_from: Optional[int] = None  # level a trial step started from
        self._hold = 0  # windows to stay put before the next trial
        self._streak = 0  # failures since the last success
        self._fragile = False  # just tripped: the next failure trips again
        self._last_cut = float("-inf")
        self._blocked_until = float("-inf")
        self._reset()

    def _reset(self) -> None:
        self._t0, self._units, self._done = self._clock(), 0.0, 0

    # ------------------------------------------------------------------ streams
    @contextmanager
    def slot(self) -> Iterator[int]:
        """Hold one source stream. Yields how many are open, this one included."""
        with self._cv:
            while True:
                if self.aborted:
                    raise SourceUnavailable(self.reason or "this run stopped reading from the source")
                wait = self._blocked_until - self._clock()
                if wait <= 0 and not self.paused and self._active < self.limit:
                    break
                self._cv.wait(timeout=min(1.0, max(0.02, wait)) if wait > 0 else 1.0)
            self._active += 1
            streams = self._active
        try:
            yield streams
        finally:
            with self._cv:
                self._active -= 1
                self._cv.notify_all()

    def set_ceiling(self, ceiling: int, paused: bool = False) -> None:
        """Operator control while the run is going (see the control table)."""
        with self._cv:
            self.ceiling = max(1, int(ceiling))
            self.limit = min(self.limit, self.ceiling)
            self.paused = bool(paused)
            self._cv.notify_all()

    def halt(self, reason: str) -> None:
        """Start no further read: an error that would repeat for every range."""
        with self._cv:
            self.aborted = True
            self.reason = self.reason or reason
            self._cv.notify_all()

    # --------------------------------------------------------------- throughput
    def _step_up(self) -> None:
        if self.limit < self.ceiling:
            self._trial_from, self.limit = self.limit, self.limit + 1
        else:
            self._trial_from = None

    def success(self, units: float) -> None:
        """Record a finished range read of `units` bytes (or rows)."""
        with self._cv:
            self._streak, self.trips, self._fragile = 0, 0, False
            self._units += units
            self._done += 1
            if self._done < 2 * self.limit:  # judge a level on a few ranges, not one
                return
            rate = self._units / max(1e-9, self._clock() - self._t0)
            if self._ref is None:
                self._ref = rate
                self._step_up()
            elif self._trial_from is not None:  # judging the extra stream
                if rate >= self._ref * self._grow:
                    self._ref = rate
                    self._step_up()
                else:  # it did not pay: go back, and leave the source alone for a while
                    self.limit, self._trial_from, self._hold = self._trial_from, None, self._hold_windows
            elif rate < self._ref * self._shrink:
                self._ref, self.limit = rate, max(1, self.limit - 1)
            elif self._hold > 0:
                self._hold -= 1
            else:  # conditions change over a multi-day run: try again now and then
                self._step_up()
            self._reset()
            self._cv.notify_all()

    def failure(self) -> None:
        """A source read failed in a way worth retrying."""
        with self._cv:
            now = self._clock()
            self._streak += 1
            if now - self._last_cut >= self._incident:  # one cut per incident, not one per failed stream
                self.limit, self._last_cut = max(1, self.limit // 2), now
                self._ref, self._trial_from, self._hold = None, None, 0
                self._reset()
            if self._fragile or self._streak >= self._breaker:
                self.trips += 1
                self._streak, self._fragile = 0, True
                if self.trips > self._max_trips:
                    self.aborted = True
                    self.reason = self.reason or "the source kept failing and the run stopped reading from it"
                else:
                    self.limit = 1
                    self._blocked_until = now + min(900.0, self._cooloff * 2 ** (self.trips - 1))
            self._cv.notify_all()
