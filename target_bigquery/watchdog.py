"""Warn when the target waits on work and none of it finishes."""

from __future__ import annotations

import contextlib
import logging
import math
import sys
import threading
import time
import traceback
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from typing import Any

DEFAULT_STALL_WARNING_SECONDS = 300
"""Default for the ``stall_warning_seconds`` setting."""
MAX_TICK_SECONDS = 5.0
"""Longest time between two readings."""
STOP_TIMEOUT_SECONDS = 1.0
"""How long :meth:`StallWatchdog.stop` waits for a reading in progress."""


def stall_warning_seconds(config: Mapping[str, Any]) -> float:
    """Read ``stall_warning_seconds`` from the target config; 0 turns the warning off.

    The target does not enforce its JSON schema, so the value is checked here. A missing or
    null value means the default.

    Raises:
        ValueError: The value is negative or is not a number.
    """
    value = config.get("stall_warning_seconds")
    if value is None:
        return float(DEFAULT_STALL_WARNING_SECONDS)
    if (
        isinstance(value, bool)
        or not isinstance(value, (int, float))
        or math.isnan(value)
        or value < 0
    ):
        raise ValueError(
            f"stall_warning_seconds must be a number of seconds, 0 or more; got {value!r}."
        )
    return float(value)


@dataclass(frozen=True)
class WorkSnapshot:
    """What ingestion has published about the work it waits on."""

    queued: int | None
    """Jobs in the worker queue, or ``None`` when the queue cannot report its size."""
    unacknowledged: int
    """Jobs enqueued whose acknowledgement the main thread has not read yet."""
    jobs_acknowledged: int
    """Job acknowledgements the main thread has read so far."""
    hooks_finished: int
    """Pre-state and clean-up sink hooks finished so far."""
    wait: tuple[int, str] | None
    """The wait the main thread is in, as its number and what it waits for, or ``None`` while
    it reads input or works. Each wait has a new number, even with the same label."""

    @property
    def pending(self) -> bool:
        """Whether the main thread is waiting for workers, queue space or sink hooks."""
        return self.wait is not None

    @property
    def waiting_for(self) -> str | None:
        """What the main thread is waiting for, if anything."""
        return None if self.wait is None else self.wait[1]


class StallWatchdog:
    """Log a warning when the target waits on work and nothing finishes for ``warn_after`` s.

    The watchdog only observes. Every ``tick`` seconds it calls ``read``, which must return a
    :class:`WorkSnapshot` without changing or waiting on anything. A job acknowledgement or a
    finished sink hook counts as progress, so a checkpoint that keeps finishing hooks is not a
    stall. While the main thread is not waiting for anything, the watchdog stays silent. The
    count starts again at the first reading of each wait, and after each progress. Once it
    reaches ``warn_after`` seconds, the watchdog warns, and again every ``warn_after`` seconds
    while that lasts.

    With ``log_stacks``, each warning also logs every thread's stack: file, line, function and
    source line of each frame, without local variables.

    :meth:`stop` returns within ``STOP_TIMEOUT_SECONDS`` even if a reading or the logger is
    stuck; the thread is a daemon and logs nothing once it has been asked to stop. If a reading
    or the logger raises, the watchdog stops without raising.
    """

    def __init__(
        self,
        read: Callable[[], WorkSnapshot],
        *,
        warn_after: float,
        log_stacks: bool,
        logger: logging.Logger,
        clock: Callable[[], float] = time.monotonic,
        tick: float | None = None,
    ) -> None:
        if not warn_after > 0:
            raise ValueError(f"warn_after must be more than 0 s; got {warn_after!r}.")
        tick = min(MAX_TICK_SECONDS, warn_after) if tick is None else tick
        if not tick > 0:
            raise ValueError(f"tick must be more than 0 s; got {tick!r}.")
        self._read = read
        self._warn_after = warn_after
        self._log_stacks = log_stacks
        self._logger = logger
        self._clock = clock
        self._tick = tick
        self._stopped = threading.Event()
        self._thread: threading.Thread | None = None
        self._last_change: tuple[tuple[int, str] | None, int, int] | None = None
        self._progress_at = clock()
        self._warned_at: float | None = None

    def start(self) -> None:
        """Take readings on a daemon thread until :meth:`stop`."""
        if self._thread is None and not self._stopped.is_set():
            self._thread = threading.Thread(
                target=self._run, name="target-bigquery-stall-watchdog", daemon=True
            )
            self._thread.start()

    def stop(self, timeout: float = STOP_TIMEOUT_SECONDS) -> bool:
        """Stop taking readings, and wait up to ``timeout`` s for a reading in progress.

        Returns whether the thread has finished. A thread still stuck in a reading or in the
        logger stays behind as a daemon and logs nothing more.
        """
        self._stopped.set()
        thread = self._thread
        # A thread that start() did not get running, for example because it raised, has
        # nothing to wait for and cannot be joined.
        if thread is None or thread is threading.current_thread() or not thread.is_alive():
            return True
        thread.join(timeout)
        return not thread.is_alive()

    @property
    def running(self) -> bool:
        """Whether the watchdog thread is alive."""
        return self._thread is not None and self._thread.is_alive()

    def _run(self) -> None:
        while not self._stopped.wait(self._tick):
            try:
                self.check()
            except Exception:
                # A failing logger must not raise out of the watchdog thread either.
                with contextlib.suppress(Exception):
                    if not self._stopped.is_set():
                        self._logger.exception("Stall watchdog failed and is stopping.")
                return

    def check(self) -> bool:
        """Take one reading, and warn if waiting has stalled. Returns whether it warned."""
        snapshot = self._read()
        if self._stopped.is_set():
            return False
        now = self._clock()
        # A new wait restarts the count, as progress does.
        change = (snapshot.wait, snapshot.jobs_acknowledged, snapshot.hooks_finished)
        if not snapshot.pending or change != self._last_change:
            self._last_change, self._progress_at, self._warned_at = change, now, None
            return False
        if now - self._progress_at < self._warn_after:
            return False
        if self._warned_at is not None and now - self._warned_at < self._warn_after:
            return False
        self._warned_at = now
        self._logger.warning(
            "No job acknowledgement or sink hook has finished for %.0f s while waiting for %s:"
            " %d jobs not acknowledged (%s), %d jobs acknowledged and %d sink hooks finished so"
            " far.",
            now - self._progress_at,
            snapshot.waiting_for,
            snapshot.unacknowledged,
            "queue size unknown" if snapshot.queued is None else f"{snapshot.queued} queued",
            snapshot.jobs_acknowledged,
            snapshot.hooks_finished,
        )
        if self._log_stacks:
            self._log_thread_stacks()
        return True

    def _log_thread_stacks(self) -> None:
        frames = sys._current_frames()
        for thread in threading.enumerate():
            if self._stopped.is_set():
                return
            frame = frames.get(thread.ident) if thread.ident is not None else None
            if frame is not None:
                self._logger.warning(
                    "Stack of thread %s:\n%s", thread.name, "".join(traceback.format_stack(frame))
                )
