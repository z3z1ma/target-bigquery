"""Tests for the stall watchdog: idle, blocked work, a progressing checkpoint and shutdown."""

import io
import itertools
import json
import logging
import math
import multiprocessing.dummy as mp_dummy
import threading
import time
from collections import deque
from dataclasses import replace
from queue import Empty
from types import SimpleNamespace

import pytest
from singer_sdk.singerlib.exceptions import InvalidInputLine
from singer_sdk.target_base import Target

import target_bigquery.target as target_module
import target_bigquery.watchdog as watchdog_module
from target_bigquery.core import ParType
from target_bigquery.target import TargetBigQuery
from target_bigquery.tests.test_overwrite_state import StagedSink
from target_bigquery.tests.test_overwrite_state import make_target as make_checkpoint_target
from target_bigquery.watchdog import StallWatchdog, WorkSnapshot, stall_warning_seconds

LOGGER = "target_bigquery.tests.stall_watchdog"
IDLE = WorkSnapshot(queued=0, unacknowledged=0, jobs_acknowledged=0, hooks_finished=0, wait=None)
BLOCKED = replace(IDLE, queued=2, unacknowledged=3, jobs_acknowledged=7, wait=(1, "the job queue"))


class Clock:
    def __init__(self) -> None:
        self.now = 0.0

    def __call__(self) -> float:
        return self.now


def make_watchdog(state, clock, *, log_stacks=False, warn_after=300.0):
    return StallWatchdog(
        lambda: state["snapshot"],
        warn_after=warn_after,
        log_stacks=log_stacks,
        logger=logging.getLogger(LOGGER),
        clock=clock,
    )


def logged(caplog):
    return [record.getMessage() for record in caplog.records if record.name == LOGGER]


def run_until(watchdog, clock, end, step=5.0, on_tick=None):
    """Take a reading every ``step`` seconds up to ``end``; return the times it warned."""
    warned = []
    while clock.now <= end:
        if on_tick is not None:
            on_tick(clock.now)
        if watchdog.check():
            warned.append(clock.now)
        clock.now += step
    return warned


def wait_for(condition, timeout=5.0):
    deadline = time.monotonic() + timeout
    while not condition():
        assert time.monotonic() < deadline, "timed out"
        time.sleep(0.01)


# Idle


def test_idle_target_logs_nothing(caplog):
    clock = Clock()
    watchdog = make_watchdog({"snapshot": IDLE}, clock)
    assert run_until(watchdog, clock, 3600) == []
    assert logged(caplog) == []


def test_unread_acknowledgements_while_the_target_reads_input_are_not_a_stall(caplog):
    """Workers may have finished jobs whose acknowledgements the main thread reads later."""
    clock = Clock()
    watchdog = make_watchdog({"snapshot": replace(IDLE, unacknowledged=3)}, clock)
    assert run_until(watchdog, clock, 3600) == []


def test_waiting_after_a_long_idle_spell_gets_the_full_threshold():
    clock = Clock()
    state = {"snapshot": IDLE}
    watchdog = make_watchdog(state, clock)

    def wait_from_1000(now):
        if now == 1000:
            state["snapshot"] = replace(IDLE, unacknowledged=1, wait=(1, "the job queue"))

    # The count starts at the first reading of the wait; the idle seconds before it do not count.
    assert run_until(watchdog, clock, 1300, on_tick=wait_from_1000) == [1300.0]


# Blocked work


def test_blocked_work_warns_after_the_threshold_and_then_at_most_once_per_threshold(caplog):
    clock = Clock()
    watchdog = make_watchdog({"snapshot": BLOCKED}, clock)
    assert run_until(watchdog, clock, 900) == [300.0, 600.0, 900.0]
    assert logged(caplog)[0] == (
        "No job acknowledgement or sink hook has finished for 300 s while waiting for the job"
        " queue: 3 jobs not acknowledged (2 queued), 7 jobs acknowledged and 0 sink hooks"
        " finished so far."
    )


def test_blocked_work_reports_an_unknown_queue_size(caplog):
    clock = Clock()
    watchdog = make_watchdog({"snapshot": replace(BLOCKED, queued=None)}, clock)
    run_until(watchdog, clock, 300)
    assert "3 jobs not acknowledged (queue size unknown)" in logged(caplog)[0]


def test_an_acknowledgement_restarts_the_count():
    clock = Clock()
    state = {"snapshot": BLOCKED}
    watchdog = make_watchdog(state, clock)

    def acknowledge_a_job_at_400(now):
        if now == 400:
            state["snapshot"] = replace(BLOCKED, jobs_acknowledged=8)

    assert run_until(watchdog, clock, 700, on_tick=acknowledge_a_job_at_400) == [300.0, 700.0]


def test_a_new_wait_restarts_the_count_without_an_idle_reading_between(caplog):
    clock = Clock()
    state = {"snapshot": BLOCKED}
    watchdog = make_watchdog(state, clock)

    def pre_state_wait_from_300(now):
        # The queue wait ends and the pre-state wait starts between the readings at 295 and 300 s.
        if now == 300:
            state["snapshot"] = replace(BLOCKED, wait=(2, "pre-state hooks"))

    assert run_until(watchdog, clock, 600, on_tick=pre_state_wait_from_300) == [600.0]
    assert "for 300 s while waiting for pre-state hooks" in logged(caplog)[0]


def test_consecutive_waits_with_the_same_label_each_start_a_new_count():
    clock = Clock()
    state = {"snapshot": BLOCKED}
    watchdog = make_watchdog(state, clock)

    def next_queue_wait_every_200_s(now):
        if now and now % 200 == 0:
            number, label = state["snapshot"].wait
            state["snapshot"] = replace(state["snapshot"], wait=(number + 1, label))

    assert run_until(watchdog, clock, 1000, on_tick=next_queue_wait_every_200_s) == []


# Checkpoints


def test_checkpoint_that_keeps_finishing_hooks_is_not_a_stall(caplog):
    clock = Clock()
    state = {"snapshot": replace(IDLE, wait=(1, "pre-state hooks"))}
    watchdog = make_watchdog(state, clock)

    def finish_a_hook_every_200_s(now):
        if now and now % 200 == 0:
            hooks = state["snapshot"].hooks_finished + 1
            state["snapshot"] = replace(state["snapshot"], hooks_finished=hooks)

    assert run_until(watchdog, clock, 3000, on_tick=finish_a_hook_every_200_s) == []
    assert logged(caplog) == []


def test_a_hook_that_runs_past_the_threshold_is_reported_with_what_it_waits_for(caplog):
    clock = Clock()
    watchdog = make_watchdog({"snapshot": replace(IDLE, wait=(1, "clean-up hooks"))}, clock)
    assert run_until(watchdog, clock, 300) == [300.0]
    assert "for 300 s while waiting for clean-up hooks: 0 jobs" in logged(caplog)[0]


# Thread stacks


def test_thread_stacks_are_off_by_default(caplog):
    clock = Clock()
    watchdog = make_watchdog({"snapshot": BLOCKED}, clock)
    run_until(watchdog, clock, 300)
    assert len(logged(caplog)) == 1


def test_opted_in_thread_stacks_show_frames_but_no_local_values(caplog):
    release = threading.Event()

    def stuck_worker() -> None:
        secret = "-".join(["do", "not", "log"])  # a local value the stacks must not show
        assert secret
        release.wait(10)

    worker = threading.Thread(target=stuck_worker, name="stuck-worker")
    worker.start()
    try:
        clock = Clock()
        watchdog = make_watchdog({"snapshot": BLOCKED}, clock, log_stacks=True)
        assert run_until(watchdog, clock, 300) == [300.0]
    finally:
        release.set()
        worker.join()
    messages = logged(caplog)
    stacks = [message for message in messages if message.startswith("Stack of thread stuck-worker")]
    assert len(stacks) == 1
    assert "in stuck_worker" in stacks[0]
    assert any(message.startswith("Stack of thread MainThread") for message in messages)
    assert not any("do-not-log" in message for message in messages)


# Settings


@pytest.mark.parametrize(
    "config, expected",
    [
        ({}, 300.0),
        ({"stall_warning_seconds": None}, 300.0),
        ({"stall_warning_seconds": 0}, 0.0),
        ({"stall_warning_seconds": 10}, 10.0),
        ({"stall_warning_seconds": 2.5}, 2.5),
    ],
)
def test_stall_warning_seconds_reads_the_setting(config, expected):
    assert stall_warning_seconds(config) == expected


@pytest.mark.parametrize("value", [-1, -0.5, math.nan, "300", True])
def test_stall_warning_seconds_rejects_values_that_are_not_seconds(value):
    with pytest.raises(ValueError, match="stall_warning_seconds must be a number of seconds"):
        stall_warning_seconds({"stall_warning_seconds": value})


def test_the_target_rejects_a_negative_setting_before_reading_input():
    with pytest.raises(ValueError, match="got -1"):
        TargetBigQuery(
            config={
                "credentials_json": "{}",
                "project": "project",
                "dataset": "dataset",
                "stall_warning_seconds": -1,
            }
        )


@pytest.mark.parametrize(
    "warn_after, tick", [(0, None), (-5, None), (math.nan, None), (300, 0), (300, -1)]
)
def test_the_watchdog_rejects_a_threshold_or_tick_that_is_not_positive(warn_after, tick):
    with pytest.raises(ValueError, match="must be more than 0"):
        StallWatchdog(
            lambda: IDLE,
            warn_after=warn_after,
            log_stacks=False,
            logger=logging.getLogger(LOGGER),
            tick=tick,
        )


def test_config_defaults():
    properties = TargetBigQuery.config_jsonschema["properties"]
    assert properties["stall_warning_seconds"]["default"] == 300
    assert properties["stall_warning_stacks"]["default"] is False


# Observer and shutdown failures


def make_thread_watchdog(read, logger=None):
    """A watchdog on its own thread whose clock jumps 1000 s per reading, so it warns at once."""
    return StallWatchdog(
        read,
        warn_after=300.0,
        log_stacks=False,
        logger=logger or logging.getLogger(LOGGER),
        clock=itertools.count(0, 1000).__next__,
        tick=0.01,
    )


def test_stop_ends_the_thread_and_its_readings():
    reads = []

    def read():
        reads.append(1)
        return IDLE

    watchdog = make_thread_watchdog(read)
    watchdog.start()
    wait_for(lambda: len(reads) >= 2)
    assert watchdog.stop()
    assert not watchdog.running
    count = len(reads)
    time.sleep(0.05)
    assert len(reads) == count


def test_a_failed_reading_stops_the_watchdog_without_raising(caplog):
    def read():
        raise RuntimeError("pipe closed")

    watchdog = make_thread_watchdog(read)
    watchdog.start()
    wait_for(lambda: not watchdog.running)
    assert logged(caplog) == ["Stall watchdog failed and is stopping."]


def test_stop_returns_in_bounded_time_when_a_reading_is_stuck(caplog):
    entered, release = threading.Event(), threading.Event()

    def read():
        entered.set()
        release.wait(10)
        return BLOCKED

    watchdog = make_thread_watchdog(read)
    watchdog.start()
    assert entered.wait(5)
    started = time.monotonic()
    assert watchdog.stop(timeout=0.2) is False
    assert time.monotonic() - started < 1.0
    release.set()
    wait_for(lambda: not watchdog.running)
    assert logged(caplog) == []  # The reading came back after stop(), so nothing is logged.


class BlockingHandler(logging.Handler):
    def __init__(self) -> None:
        super().__init__()
        self.entered, self.unblock = threading.Event(), threading.Event()
        self.messages: list[str] = []

    def emit(self, record: logging.LogRecord) -> None:
        self.messages.append(record.getMessage())
        self.entered.set()
        self.unblock.wait(10)


def test_stop_returns_in_bounded_time_when_the_logger_is_stuck():
    logger = logging.getLogger(f"{LOGGER}.stuck")
    logger.propagate = False
    handler = BlockingHandler()
    logger.addHandler(handler)
    try:
        watchdog = make_thread_watchdog(lambda: BLOCKED, logger=logger)
        watchdog.start()
        assert handler.entered.wait(5)
        started = time.monotonic()
        assert watchdog.stop(timeout=0.2) is False
        assert time.monotonic() - started < 1.0
        handler.unblock.set()
        wait_for(lambda: not watchdog.running)
        assert len(handler.messages) == 1
    finally:
        logger.removeHandler(handler)


def test_a_logger_that_raises_stops_the_watchdog_without_raising(monkeypatch):
    uncaught = []
    monkeypatch.setattr(threading, "excepthook", uncaught.append)

    def fail(*args, **kwargs):
        raise OSError("stderr closed")

    logger = SimpleNamespace(warning=fail, exception=fail)
    watchdog = make_thread_watchdog(lambda: BLOCKED, logger=logger)
    watchdog.start()
    wait_for(lambda: not watchdog.running)
    assert uncaught == []


# Target wiring


def waiting_for(target):
    return None if target._wait is None else target._wait[1]


def make_target(config=None):
    target = object.__new__(TargetBigQuery)
    target._config = config or {}
    target.par_typ = ParType.THREAD
    target.queue = mp_dummy.Queue()
    target.job_notification, target.job_notifier = mp_dummy.Pipe(False)
    target.log_notification, _ = mp_dummy.Pipe(False)
    target.error_notification, _ = mp_dummy.Pipe(False)
    target._pending_worker_errors = deque()
    target._process_error_channels = {}
    target.worker_pings = {}
    target._jobs_enqueued = 0
    target.workers = []
    target._storage_queue_bounded = False
    target.max_parallelism = 1
    target._sinks_active = {}
    target._drain_all = lambda *args: None
    target._reset_max_record_age = lambda: None
    return target


def test_a_reading_changes_nothing():
    target = make_target()
    for _ in range(3):
        target.increment_jobs_enqueued()
    target.queue.put("job")
    target.job_notifier.send(True)
    target.job_notifier.send(True)

    snapshots = []
    reader = threading.Thread(target=lambda: snapshots.append(target._work_snapshot()))
    reader.start()
    reader.join()
    assert snapshots == [replace(IDLE, queued=1, unacknowledged=3)]
    assert target.job_notification.poll() and target.worker_pings == {}

    target._drain_job_notifications()  # The main thread reads acknowledgements, as before.
    assert (target._jobs_enqueued, target._jobs_acknowledged) == (1, 2)


def test_the_main_thread_publishes_what_it_waits_for():
    target, _ = make_checkpoint_target({"orders": StagedSink(False)})
    del target._join_workers, target._shutdown_workers  # use the real ones
    seen = []
    target._join_worker = lambda worker: seen.append(("join", waiting_for(target)))
    target._check_worker_exit = lambda worker, shutdown_workers=True: None
    worker = SimpleNamespace(is_alive=lambda: False)

    target.workers = [worker]
    target.drain_all()
    target.drain_all(is_endofpipe=True)
    target.workers = [worker]
    target._shutdown_workers()  # as the error paths and the signal handler call it
    target.queue = SimpleNamespace(put=lambda job, block: seen.append(("put", waiting_for(target))))
    target._jobs_enqueued = 0
    target.enqueue_storage_job("job")
    assert seen == [("join", "workers to finish")] * 3 + [("put", "the job queue")]
    assert target._wait is None


def test_each_wait_gets_a_new_number_and_a_nested_one_restores_the_outer_wait():
    target = make_target()
    with target._waiting("the job queue"):
        first = target._wait
    with target._waiting("the job queue"):
        second = target._wait
        with pytest.raises(RuntimeError), target._waiting("workers to finish"):
            inner = target._wait
            raise RuntimeError("worker failed")
        assert target._wait == second
    assert target._wait is None
    assert [first, second, inner] == [
        (1, "the job queue"),
        (2, "the job queue"),
        (3, "workers to finish"),
    ]


@pytest.mark.parametrize(
    "run, hook, waiting_for",
    [
        (TargetBigQuery._run_pre_state_hooks, "pre_state_hook", "pre-state hooks"),
        (TargetBigQuery._clean_up_sinks, "clean_up", "clean-up hooks"),
    ],
)
def test_sink_hooks_are_waited_for_and_each_one_counts_as_progress(run, hook, waiting_for):
    target = make_target()
    seen = []

    def record():
        snapshot = target._work_snapshot()
        seen.append((snapshot.waiting_for, snapshot.hooks_finished))

    target._sinks_active = {
        name: SimpleNamespace(has_rows_to_merge=False, **{hook: record}) for name in ("a", "b")
    }
    run(target)
    assert seen == [(waiting_for, 0), (waiting_for, 1)]
    assert target._wait is None
    assert target._hooks_finished == 2


def test_a_failing_hook_leaves_nothing_waited_for():
    target = make_target()

    def fail():
        raise RuntimeError("MERGE failed")

    target._sinks_active = {"a": SimpleNamespace(has_rows_to_merge=True, pre_state_hook=fail)}
    with pytest.raises(RuntimeError):
        target._run_pre_state_hooks()
    assert target._wait is None


@pytest.mark.parametrize("drain_fails", [False, True], ids=["clean", "drain-fails"])
def test_watchdog_runs_from_the_first_schema_to_the_end_of_the_pipe(monkeypatch, drain_fails):
    monkeypatch.setattr(Target, "_process_schema_message", lambda self, message: None)
    target = make_target()

    def drain_all(is_endofpipe=False):
        assert target._watchdog is not None and target._watchdog.running
        if drain_fails:
            raise RuntimeError("worker failed")

    target.drain_all = drain_all
    target._process_schema_message({"type": "SCHEMA"})
    watchdog = target._watchdog
    assert watchdog is not None and watchdog.running
    target._process_schema_message({"type": "SCHEMA"})
    assert target._watchdog is watchdog

    if drain_fails:
        with pytest.raises(RuntimeError):
            target.process_endofpipe()
    else:
        target.process_endofpipe()
    assert not watchdog.running


class Fails(Exception):
    pass


RECORD = json.dumps({"type": "RECORD", "stream": "orders", "record": {}})


def listening_target(monkeypatch):
    """A target on the default configuration, offline: only the SDK's schema handling is
    stubbed. Returns it with the watchdogs it starts."""
    monkeypatch.setattr(Target, "_process_schema_message", lambda self, message: None)
    target = TargetBigQuery(config={"project": "project", "dataset": "dataset"})
    started = []
    real_start = target._start_watchdog

    def start_watchdog():
        real_start()
        started.append(target._watchdog)

    monkeypatch.setattr(target, "_start_watchdog", start_watchdog)
    return target, started


def singer_input(*lines):
    schema = {"type": "SCHEMA", "stream": "orders", "schema": {"type": "object"}}
    return io.StringIO("".join(f"{line}\n" for line in (json.dumps(schema), *lines)))


@pytest.mark.parametrize(
    "lines, fail_at, raised",
    [
        (["{not json"], None, InvalidInputLine),
        ([RECORD], "record", Fails),
        ([RECORD], "record", KeyboardInterrupt),
        ([], "completion log", Fails),
    ],
    ids=["malformed-line", "record-fails", "interrupted", "completion-log-fails"],
)
def test_listen_stops_the_watchdog_when_it_fails_before_the_end_of_the_pipe(
    monkeypatch, capsys, lines, fail_at, raised
):
    target, started = listening_target(monkeypatch)
    end_of_pipe = []

    def fail(*args, **kwargs):
        raise raised()

    def log_info(msg, *args, **kwargs):
        # The SDK logs this after the input loop has returned and before the end of the pipe.
        if msg.startswith("Reader '%s' completed processing"):
            fail()

    if fail_at == "record":
        monkeypatch.setattr(target, "_process_record_message", fail)
    if fail_at == "completion log":
        monkeypatch.setattr(target.logger, "info", log_info)
    monkeypatch.setattr(target, "drain_all", lambda *a, **k: end_of_pipe.append("drain_all"))
    monkeypatch.setattr(target, "process_endofpipe", lambda: end_of_pipe.append("endofpipe"))

    with pytest.raises(raised):
        target.listen(singer_input(*lines))

    assert len(started) == 1 and started[0] is not None and not started[0].running
    assert end_of_pipe == []
    assert capsys.readouterr().out == ""  # No STATE.


def test_listen_stops_the_watchdog_once_more_when_the_end_of_the_pipe_fails(monkeypatch):
    target, started = listening_target(monkeypatch)
    stops = []
    real_stop = target._stop_watchdog

    def stop_watchdog():
        stops.append(started[0].running)
        real_stop()

    def drain_all(is_endofpipe=False):
        raise Fails()

    monkeypatch.setattr(target, "_stop_watchdog", stop_watchdog)
    monkeypatch.setattr(target, "drain_all", drain_all)

    with pytest.raises(Fails):
        target.listen(singer_input())

    # The end of the pipe stops it, and listen() stops it again without error.
    assert stops == [True, False] and not started[0].running


@pytest.mark.parametrize("fail_in", ["record", "end of pipe"])
def test_listen_keeps_the_error_when_stopping_the_watchdog_also_fails(monkeypatch, fail_in):
    target, started = listening_target(monkeypatch)
    real_stop = StallWatchdog.stop

    def stop(watchdog, timeout=watchdog_module.STOP_TIMEOUT_SECONDS):
        real_stop(watchdog, timeout)
        raise RuntimeError("stop failed")

    def fail(*args, **kwargs):
        raise Fails()

    monkeypatch.setattr(StallWatchdog, "stop", stop)
    if fail_in == "record":
        monkeypatch.setattr(target, "_process_record_message", fail)
    else:
        monkeypatch.setattr(target, "drain_all", fail)

    with pytest.raises(Fails):
        target.listen(singer_input(RECORD) if fail_in == "record" else singer_input())
    assert not started[0].running


def test_a_stop_that_fails_after_a_clean_run_is_not_hidden(monkeypatch):
    target, started = listening_target(monkeypatch)
    monkeypatch.setattr(target, "drain_all", lambda *a, **k: None)

    def stop(watchdog, timeout=watchdog_module.STOP_TIMEOUT_SECONDS):
        raise RuntimeError("stop failed")

    monkeypatch.setattr(StallWatchdog, "stop", stop)
    with pytest.raises(RuntimeError, match="stop failed"):
        target.listen(singer_input())
    monkeypatch.undo()
    started[0].stop()


def test_listen_keeps_the_error_when_the_watchdog_thread_cannot_start(monkeypatch):
    target, started = listening_target(monkeypatch)

    def refuse(thread):
        raise RuntimeError("can't start new thread")

    monkeypatch.setattr(watchdog_module.threading.Thread, "start", refuse)
    with pytest.raises(RuntimeError, match="can't start new thread"):
        target.listen(singer_input())
    assert target._watchdog is not None and target._watchdog.stop() is True


def test_zero_turns_the_watchdog_off(monkeypatch):
    monkeypatch.setattr(Target, "_process_schema_message", lambda self, message: None)
    target = make_target({"stall_warning_seconds": 0})
    target._process_schema_message({"type": "SCHEMA"})
    assert target._watchdog is None


@pytest.mark.parametrize(
    "par_typ, start_method, default_method, starts",
    [
        (ParType.PROCESS, "fork", "spawn", False),
        (ParType.PROCESS, None, "fork", False),
        (ParType.PROCESS, "spawn", "fork", True),
        (ParType.PROCESS, "forkserver", "fork", True),
        (ParType.THREAD, "fork", "fork", True),
    ],
)
def test_no_watchdog_when_process_workers_start_with_fork(
    monkeypatch, caplog, par_typ, start_method, default_method, starts
):
    monkeypatch.setattr(Target, "_process_schema_message", lambda self, message: None)
    asked = []

    def get_start_method(allow_none=False):
        asked.append(allow_none)
        return start_method

    monkeypatch.setattr(target_module.mp, "get_start_method", get_start_method)
    monkeypatch.setattr(target_module.mp, "get_all_start_methods", lambda: [default_method])
    caplog.set_level(logging.INFO)
    target = make_target()
    target.par_typ = par_typ
    target._process_schema_message({"type": "SCHEMA"})
    try:
        assert (target._watchdog is not None) == starts
        skipped = "Stall warnings are off because process workers start with fork."
        assert (skipped in caplog.messages) == (not starts)
        assert all(asked)  # Only with allow_none=True, which leaves the start method unset.
    finally:
        target._stop_watchdog()


def test_a_negative_setting_starts_no_watchdog(monkeypatch):
    monkeypatch.setattr(Target, "_process_schema_message", lambda self, message: None)
    target = make_target({"stall_warning_seconds": -5})
    with pytest.raises(ValueError):
        target._process_schema_message({"type": "SCHEMA"})
    assert target._watchdog is None


# Same acknowledgements and STATE with diagnostics on and off


class AckingWorker(threading.Thread):
    """Takes jobs from the queue and acknowledges each one, as the thread workers do."""

    def __init__(self, queue, notifier, ext_id) -> None:
        super().__init__(name=f"worker-{ext_id}", daemon=True)
        self.queue, self.notifier, self.ext_id = queue, notifier, ext_id

    def run(self) -> None:
        while True:
            try:
                job = self.queue.get(timeout=0.05)  # The real workers exit after 30 s idle.
            except Empty:
                return
            if job is None:
                return
            self.notifier.send(True)


class SlowFirstCheckpoint(StagedSink):
    def pre_state_hook(self) -> None:
        if self.checkpoints == 0:
            time.sleep(1.5)  # Longer than a 1 s threshold, so the watchdog warns when on.
        super().pre_state_hook()


def run_three_checkpoints_and_the_end_of_the_pipe(monkeypatch, config):
    monkeypatch.setattr(Target, "_process_schema_message", lambda self, message: None)
    sink = SlowFirstCheckpoint(False)
    target = make_target(config)
    target._sinks_active = {"orders": sink}
    emitted = []
    target._write_state_message = emitted.append

    def add_workers(label):
        workers = [AckingWorker(target.queue, target.job_notifier, f"{label}-{i}") for i in (0, 1)]
        for worker in workers:
            worker.start()
        target.workers += workers

    # The main thread reads no acknowledgements until the end, so the unacknowledged count
    # after each checkpoint only drops if something else reads them.
    unacknowledged_after_checkpoints = []
    target._process_schema_message({"type": "SCHEMA"})
    for checkpoint in (1, 2, 3):
        add_workers(checkpoint)
        for job in range(5):
            target.enqueue_storage_job((checkpoint, job))
        target._latest_state = {"pos": checkpoint}
        target.drain_all()
        unacknowledged_after_checkpoints.append(target._jobs_enqueued)
    add_workers("end")
    target.enqueue_storage_job(("end", 0))
    target._latest_state = {"pos": "end"}
    target.process_endofpipe()
    assert target._watchdog is None or not target._watchdog.running
    unacknowledged_after_checkpoints.append(target._jobs_enqueued)
    target._drain_job_notifications()
    return {
        "state": emitted,
        "unacknowledged_after_checkpoints": unacknowledged_after_checkpoints,
        "unacknowledged": target._jobs_enqueued,
        "acknowledged": target._jobs_acknowledged,
        "checkpoints": sink.checkpoints,
        "published": sink.published,
        "pings": sorted(target.worker_pings),
    }


def test_diagnostics_do_not_change_acknowledgements_or_state(monkeypatch, caplog):
    monkeypatch.setattr(watchdog_module, "MAX_TICK_SECONDS", 0.01)
    off = run_three_checkpoints_and_the_end_of_the_pipe(monkeypatch, {"stall_warning_seconds": 0})
    assert not any("No job acknowledgement" in message for message in caplog.messages)
    caplog.clear()
    on = run_three_checkpoints_and_the_end_of_the_pipe(
        monkeypatch, {"stall_warning_seconds": 1, "stall_warning_stacks": True}
    )
    assert (
        on
        == off
        == {
            "state": [{"pos": 1}, {"pos": 2}, {"pos": 3}, {"pos": "end"}],
            "unacknowledged_after_checkpoints": [5, 10, 15, 16],
            "unacknowledged": 0,
            "acknowledged": 16,
            "checkpoints": 3,
            "published": True,
            "pings": [True],
        }
    )
    assert any("while waiting for pre-state hooks" in message for message in caplog.messages)
    assert any(message.startswith("Stack of thread") for message in caplog.messages)
