"""Pure unit tests for target dispatch and worker-pool behavior."""

from __future__ import annotations

import io
import json
import logging
from collections import deque
from collections.abc import Sequence
from typing import Any, cast

import pytest
from singer_sdk import Sink

from target_bigquery.batch_job import BigQueryBatchJobDenormalizedSink, BigQueryBatchJobSink
from target_bigquery.core import ParType
from target_bigquery.gcs_stage import (
    BigQueryGcsStagingDenormalizedSink,
    BigQueryGcsStagingSink,
)
from target_bigquery.storage_write import (
    MAX_THREAD_WORKERS,
    BigQueryStorageWriteDenormalizedSink,
    BigQueryStorageWriteSink,
)
from target_bigquery.streaming_insert import (
    BigQueryStreamingInsertDenormalizedSink,
    BigQueryStreamingInsertSink,
)
from target_bigquery.target import TargetBigQuery


class FakeWorker:
    """Worker double with the subset used by TargetBigQuery."""

    def __init__(self, ext_id: str, *, alive: bool) -> None:
        self.ext_id = ext_id
        self.alive = alive
        self.joins = 0
        self.starts = 0

    def is_alive(self) -> bool:
        return self.alive

    def join(self) -> None:
        self.joins += 1

    def start(self) -> None:
        self.starts += 1
        self.alive = True


class FakeNotification:
    def __init__(self, *messages: object) -> None:
        self.messages = list(messages)

    def poll(self) -> bool:
        return bool(self.messages)

    def recv(self) -> object:
        return self.messages.pop(0)


class FakeMetric:
    def increment(self) -> None:
        pass


class FakeRecordSink:
    include_sdc_metadata_properties = False
    is_full = False
    current_size = 0
    stream_name = "table_name"
    record_counter_metric = FakeMetric()

    def __init__(self) -> None:
        self.records: list[dict[str, Any]] = []

    def _get_context(self, record: dict[str, Any]) -> dict[str, Any]:
        return {}

    def _remove_sdc_metadata_from_record(self, record: dict[str, Any]) -> None:
        pass

    def _validate_and_parse(self, record: dict[str, Any]) -> None:
        pass

    def preprocess_record(self, record: dict[str, Any], context: dict[str, Any]) -> dict[str, Any]:
        return record

    def _singer_validate_message(self, record: dict[str, Any]) -> None:
        pass

    def tally_record_read(self) -> None:
        pass

    def process_record(self, record: dict[str, Any], context: dict[str, Any]) -> None:
        self.records.append(record)

    def _after_process_record(self, context: dict[str, Any]) -> None:
        pass


class SinkTrackingTarget(TargetBigQuery):
    checked_streams: list[str]
    added: list[tuple[str, dict[str, Any], Sequence[str] | None]]
    sink_to_add: Sink

    def _assert_sink_exists(self, stream_name: str) -> None:
        self.checked_streams.append(stream_name)


class FailFastDrainTarget(TargetBigQuery):
    shutdowns: list[bool]

    def resize_worker_pool(self) -> None:
        pass

    def _shutdown_workers(self) -> None:
        self.shutdowns.append(True)


class StreamMapRecordingTarget(TargetBigQuery):
    calls: list[tuple[str, str, bool, bool]]
    fake_sink: FakeRecordSink

    def _assert_sink_exists(self, stream_name: str) -> None:
        self.calls.append(("exists", stream_name, False, False))

    def get_sink(
        self,
        stream_name: str,
        schema: dict[str, Any] | None = None,
        key_properties: Sequence[str] | None = None,
        record: dict[str, Any] | None = None,
    ) -> Sink:
        del key_properties
        self.calls.append(("get", stream_name, schema is not None, record is not None))
        return cast(Sink, self.fake_sink)

    def _handle_max_record_age(self) -> None:
        pass


def make_target(config: dict[str, Any]) -> TargetBigQuery:
    target = object.__new__(TargetBigQuery)
    target._pending_worker_errors = deque()
    target._process_error_channels = {}
    target.par_typ = ParType.THREAD
    target._config = config
    target.workers = []
    target._jobs_enqueued = 0
    target._last_worker_creation = 0.0
    return target


@pytest.mark.parametrize(
    "method,denormalized,expected",
    [
        ("batch_job", False, BigQueryBatchJobSink),
        ("batch_job", True, BigQueryBatchJobDenormalizedSink),
        ("streaming_insert", False, BigQueryStreamingInsertSink),
        ("streaming_insert", True, BigQueryStreamingInsertDenormalizedSink),
        ("gcs_stage", False, BigQueryGcsStagingSink),
        ("gcs_stage", True, BigQueryGcsStagingDenormalizedSink),
        ("storage_write_api", False, BigQueryStorageWriteSink),
        ("storage_write_api", True, BigQueryStorageWriteDenormalizedSink),
    ],
)
def test_get_sink_class_selects_method_and_schema_strategy(method, denormalized, expected):
    target = make_target({"method": method, "denormalized": denormalized})

    assert target.get_sink_class("ignored-stream-name") is expected


def test_get_sink_class_defaults_to_storage_write_fixed_schema():
    target = make_target({})

    assert target.get_sink_class() is BigQueryStorageWriteSink


def test_get_sink_class_rejects_unknown_method():
    target = make_target({"method": "not-real"})

    with pytest.raises(ValueError, match="Unknown method: not-real"):
        target.get_sink_class()


def test_get_parallelization_components_use_threads_by_default(caplog):
    caplog.set_level(logging.INFO, logger=TargetBigQuery.name)
    target = make_target({"options": {}})

    _, _, _, par_typ = target.get_parallelization_components()

    assert par_typ is ParType.THREAD
    assert "Using thread-based parallelism" in caplog.messages


def test_get_parallelization_components_can_default_to_processes(caplog):
    caplog.set_level(logging.INFO, logger=TargetBigQuery.name)
    target = make_target({"options": {}})

    _, _, _, par_typ = target.get_parallelization_components(default=ParType.PROCESS)

    assert par_typ is ParType.PROCESS
    assert "Using process-based parallelism" in caplog.messages


@pytest.mark.parametrize(
    "process_pool,expected", [(False, ParType.THREAD), (True, ParType.PROCESS)]
)
def test_get_parallelization_components_config_overrides_default(process_pool, expected):
    target = make_target({"options": {"process_pool": process_pool}})

    _, _, _, par_typ = target.get_parallelization_components(default=ParType.PROCESS)

    assert par_typ is expected


def test_add_worker_predicate_requires_capacity_room_and_cooldown():
    target = make_target({"method": "batch_job", "options": {"max_workers": 2}})
    target._last_worker_creation = 0.0
    target._jobs_enqueued = 3

    assert target.add_worker_predicate is True

    target.workers = [object(), object()]
    assert target.add_worker_predicate is False

    target.workers = []
    target._last_worker_creation = 9_999_999_999.0
    assert target.add_worker_predicate is False

    target._last_worker_creation = 0.0
    target._jobs_enqueued = 1
    assert target.add_worker_predicate is False


@pytest.mark.parametrize("options", [{}, {"max_workers": 26}, {"max_workers": 100}])
def test_storage_write_thread_pool_stops_at_max_thread_workers(monkeypatch, options):
    # The sink's own default on a 64-CPU host.
    monkeypatch.setattr(BigQueryStorageWriteSink, "MAX_WORKERS", 128)
    target = make_target({"method": "storage_write_api", "options": options})
    target._jobs_enqueued = 10_000

    assert target.worker_limit == MAX_THREAD_WORKERS
    target.workers = [object()] * (MAX_THREAD_WORKERS - 1)
    assert target.add_worker_predicate is True
    target.workers.append(object())
    assert target.add_worker_predicate is False


def test_worker_limit_keeps_limits_that_need_no_cap():
    lower = make_target({"method": "storage_write_api", "options": {"max_workers": 2}})
    processes = make_target({"method": "storage_write_api", "options": {"max_workers": 26}})
    processes.par_typ = ParType.PROCESS
    other_method = make_target({"method": "batch_job", "options": {"max_workers": 26}})

    assert lower.worker_limit == 2
    assert processes.worker_limit == 26
    assert other_method.worker_limit == 26


def test_capped_max_workers_override_is_logged(caplog):
    caplog.set_level(logging.WARNING, logger=TargetBigQuery.name)
    capped = make_target({"method": "storage_write_api", "options": {"max_workers": 26}})
    kept = make_target({"method": "storage_write_api", "options": {"max_workers": 2}})

    kept._warn_if_max_workers_is_capped()
    assert caplog.messages == []
    capped._warn_if_max_workers_is_capped()
    assert caplog.messages == [
        f"options.max_workers=26 is more than the {MAX_THREAD_WORKERS} Storage Write thread"
        f" workers that fit on one connection. The pool will hold at most {MAX_THREAD_WORKERS}."
    ]


def test_resize_worker_pool_culls_dead_workers_and_starts_at_least_one_worker(caplog):
    caplog.set_level(logging.INFO, logger=TargetBigQuery.name)
    target = make_target({"method": "batch_job", "options": {}})
    dead_worker = FakeWorker("dead", alive=False)
    new_worker = FakeWorker("new", alive=False)
    target.workers = [dead_worker]
    target.worker_factory = lambda: new_worker

    target.resize_worker_pool()

    assert target.workers == [new_worker]
    assert dead_worker.joins == 1
    assert new_worker.starts == 1
    assert "Culling terminated worker dead" in caplog.messages
    assert "Adding worker new" in caplog.messages


def test_get_sink_returns_active_sink_when_schema_is_absent():
    target = object.__new__(SinkTrackingTarget)
    target._config = {}
    active_sink = object.__new__(BigQueryBatchJobSink)
    target._sinks_active = {"orders": active_sink}
    target.checked_streams = []

    assert target.get_sink("orders") is active_sink
    assert target.checked_streams == ["orders"]


def test_get_sink_adds_only_the_first_schema_for_a_stream():
    target = object.__new__(SinkTrackingTarget)
    target._config = {}
    first_sink = object.__new__(BigQueryBatchJobSink)
    existing_sink = object.__new__(BigQueryBatchJobSink)
    target._sinks_active = {}
    target.added = []
    target.sink_to_add = first_sink

    def add_sink(
        stream_name: str,
        schema: dict[str, Any],
        key_properties: Sequence[str] | None = None,
    ) -> Sink:
        target.added.append((stream_name, schema, key_properties))
        return target.sink_to_add

    object.__setattr__(target, "add_sink", add_sink)

    schema = {"type": "object"}
    assert target.get_sink("orders", schema=schema, key_properties=["id"]) is first_sink
    assert target.added == [("orders", schema, ["id"])]

    target._sinks_active["orders"] = existing_sink
    assert target.get_sink("orders", schema={"type": "object"}, key_properties=["other"]) is (
        existing_sink
    )


def test_stream_maps_alias_schema_and_records_route_to_alias():
    target = StreamMapRecordingTarget(
        config={
            "credentials_json": "{}",
            "project": "project",
            "dataset": "dataset",
            "stream_maps": {"databasename-table_name": {"__alias__": "table_name"}},
        }
    )
    target.calls = []
    target.fake_sink = FakeRecordSink()
    singer_input = io.StringIO(
        "\n".join(
            [
                json.dumps(
                    {
                        "type": "SCHEMA",
                        "stream": "databasename-table_name",
                        "schema": {
                            "type": "object",
                            "properties": {"id": {"type": "integer"}},
                        },
                        "key_properties": ["id"],
                    }
                ),
                json.dumps(
                    {
                        "type": "RECORD",
                        "stream": "databasename-table_name",
                        "record": {"id": 1},
                    }
                ),
            ]
        )
    )

    target.process_lines(singer_input)

    assert target.calls == [
        ("get", "table_name", True, False),
        ("exists", "table_name", False, False),
        ("get", "table_name", False, True),
    ]
    assert target.fake_sink.records == [{"id": 1}]


def test_drain_one_fail_fast_stops_workers_without_writing_state():
    target = object.__new__(FailFastDrainTarget)
    target.par_typ = ParType.THREAD
    target._pending_worker_errors = deque()
    target._process_error_channels = {}
    target._config = {"fail_fast": True}
    target.job_notification = FakeNotification()
    target.log_notification = FakeNotification()
    exc = RuntimeError("worker failed")
    target.error_notification = FakeNotification((exc, "serialized failure"))
    target.shutdowns = []
    object.__setattr__(
        target,
        "drain_all",
        lambda *, is_endofpipe=False: pytest.fail("drain_all wrote state"),
    )

    with pytest.raises(RuntimeError, match="serialized failure") as err:
        target.drain_one(object.__new__(BigQueryBatchJobSink))

    assert err.value.__cause__ is exc
    assert target.shutdowns == [True]


def test_drain_all_fail_fast_checks_worker_errors_after_shutdown():
    target = object.__new__(FailFastDrainTarget)
    target.par_typ = ParType.THREAD
    target._pending_worker_errors = deque()
    target._process_error_channels = {}
    target._config = {"fail_fast": True}
    target._latest_state = {"bookmarks": {"orders": {}}}
    target._sinks_active = {"orders": object()}
    target.max_parallelism = 1
    target.error_notification = FakeNotification((RuntimeError("worker failed"), "late failure"))
    target.shutdowns = []
    object.__setattr__(target, "_drain_all", lambda _sinks, _parallelism: None)
    object.__setattr__(
        target,
        "_clean_up_sinks",
        lambda: pytest.fail("clean_up ran after worker failure"),
    )
    object.__setattr__(
        target,
        "_write_state_message",
        lambda state: pytest.fail("state advanced after worker failure"),
    )
    object.__setattr__(target, "_reset_max_record_age", lambda: None)

    with pytest.raises(RuntimeError, match="late failure"):
        target.drain_all(is_endofpipe=True)

    assert target.shutdowns == [True]


@pytest.mark.parametrize("failure", [None, "commit", "merge", "rotate"])
def test_storage_checkpoint_merges_before_state_and_rotates_destination(monkeypatch, failure):
    """Exercise real drain and sink hooks, including a second checkpoint's destination."""
    from types import SimpleNamespace

    events = []
    sink = object.__new__(BigQueryStorageWriteDenormalizedSink)
    sink._config = {}
    sink.table = SimpleNamespace(project="p", dataset="d", name="stage0")
    sink.parent = "projects/p/datasets/d/tables/stage0"
    sink.merge_target = object()
    sink._rows_since_merge = 3  # rows staged since the last checkpoint
    sink.logger = logging.getLogger("checkpoint-test")
    target = make_target({})
    target._latest_state = {"bookmarks": {"orders": {"pos": 1}}}
    target._sinks_active = {"orders": sink}
    target.max_parallelism = 1
    target.error_notification = FakeNotification()

    def step(name):
        events.append(name)
        if failure == name:
            raise RuntimeError(name)

    monkeypatch.setattr(sink, "commit_streams", lambda: step("commit"))
    monkeypatch.setattr(sink, "_get_bigquery_client", lambda: None)
    monkeypatch.setattr(sink, "merge_table", lambda **kwargs: step("merge"))

    rotations = [1]

    def rotate():
        step("rotate")
        sink.table = SimpleNamespace(project="p", dataset="d", name=f"stage{rotations[0]}")
        rotations[0] += 1

    monkeypatch.setattr(sink, "_create_overwrite_table", rotate)
    monkeypatch.setattr(target, "_drain_all", lambda *args: None)
    monkeypatch.setattr(target, "_join_workers", lambda: None)
    monkeypatch.setattr(target, "_write_state_message", lambda state: events.append("state"))
    monkeypatch.setattr(target, "_reset_max_record_age", lambda: None)

    if failure:
        with pytest.raises(RuntimeError, match=failure):
            target.drain_all()
        assert "state" not in events
        assert (
            events
            == ["commit", "merge", "rotate"][: ["commit", "merge", "rotate"].index(failure) + 1]
        )
    else:
        target.drain_all()
        assert events == ["commit", "merge", "rotate", "state"]
        assert sink.parent == "projects/p/datasets/d/tables/stage1"
        jobs = []
        sink.enqueue_job = jobs.append
        sink.template = object()
        sink.proto_rows = object()
        sink.stream_notifier = object()
        sink.increment_jobs_enqueued = lambda: None
        sink.process_batch({})
        assert jobs[0].parent == "projects/p/datasets/d/tables/stage1"
        events.clear()
        sink._rows_since_merge = 1  # process_batch above staged rows into stage1
        target.drain_all()
        assert events == ["commit", "merge", "rotate", "state"]
        assert sink.parent == "projects/p/datasets/d/tables/stage2"


def test_storage_fixed_checkpoint_does_not_merge(monkeypatch):
    sink = object.__new__(BigQueryStorageWriteSink)
    sink.merge_target = None
    sink.table = type("Table", (), {"project": "p", "dataset": "d", "name": "fixed"})()
    events = []
    monkeypatch.setattr(sink, "commit_streams", lambda: events.append("commit"))
    monkeypatch.setattr(sink, "merge_table", lambda **kwargs: pytest.fail("unexpected merge"))
    sink.pre_state_hook()
    assert events == ["commit"]
    assert sink.parent == "projects/p/datasets/d/tables/fixed"


def test_checkpoint_skips_merge_for_sinks_without_new_rows(monkeypatch):
    """A checkpoint merges and rotates only sinks that staged rows since their last merge."""
    from types import SimpleNamespace

    from target_bigquery.batch_job import BigQueryBatchJobDenormalizedSink

    events = []
    sink = object.__new__(BigQueryBatchJobDenormalizedSink)
    sink.merge_target = "p.d.orders"
    sink.logger = logging.getLogger("checkpoint-test")
    monkeypatch.setattr(sink, "_get_bigquery_client", lambda: None)
    monkeypatch.setattr(sink, "merge_table", lambda **kwargs: events.append("merge"))
    monkeypatch.setattr(sink, "_create_overwrite_table", lambda: events.append("rotate"))

    sink.pre_state_hook()
    assert events == []

    monkeypatch.setattr("singer_sdk.sinks.core.Sink.start_drain", lambda self: {})
    sink._batch_records_read = 7
    sink.start_drain()
    sink.pre_state_hook()
    assert events == ["merge", "rotate"]
    assert sink._rows_since_merge == 0

    sink.pre_state_hook()
    assert events == ["merge", "rotate"]

    deleted = []
    client = SimpleNamespace(delete_table=lambda ref, not_found_ok: deleted.append(str(ref)))
    sink.table = SimpleNamespace(as_ref=lambda: "p.d.orders__stage")
    monkeypatch.setattr(sink, "_get_bigquery_client", lambda: client)
    monkeypatch.setattr("singer_sdk.sinks.BatchSink.clean_up", lambda self: None)
    sink.clean_up()
    assert events == ["merge", "rotate"]
    assert deleted == ["p.d.orders__stage"]
    assert sink.merge_target is None


def test_checkpoint_retry_creates_the_staging_table_without_merging_again(monkeypatch):
    """MERGE succeeds, creating the next staging table fails, and the next checkpoint
    creates it without a second MERGE before it emits STATE."""
    from types import SimpleNamespace

    events = []
    sink = object.__new__(BigQueryStorageWriteDenormalizedSink)
    sink._config = {}
    sink.table = SimpleNamespace(project="p", dataset="d", name="stage0")
    sink.parent = "projects/p/datasets/d/tables/stage0"
    sink.merge_target = object()
    sink._rows_since_merge = 3
    sink.logger = logging.getLogger("checkpoint-test")
    target = make_target({})
    target._latest_state = {"bookmarks": {"orders": {"pos": 1}}}
    target._sinks_active = {"orders": sink}
    target.max_parallelism = 1
    target.error_notification = FakeNotification()
    names = iter(["stage1", "stage2"])

    def rotate():
        # Like _create_overwrite_table, point at the new name before creating it.
        sink.table = SimpleNamespace(project="p", dataset="d", name=next(names))
        events.append(f"create {sink.table.name}")
        if sink.table.name == "stage1":
            raise RuntimeError("create failed")

    monkeypatch.setattr(sink, "commit_streams", lambda: events.append("commit"))
    monkeypatch.setattr(sink, "_get_bigquery_client", lambda: None)
    monkeypatch.setattr(sink, "merge_table", lambda **kwargs: events.append("merge"))
    monkeypatch.setattr(sink, "_create_overwrite_table", rotate)
    monkeypatch.setattr(target, "_drain_all", lambda *args: None)
    monkeypatch.setattr(target, "_join_workers", lambda: None)
    monkeypatch.setattr(target, "_write_state_message", lambda state: events.append("state"))
    monkeypatch.setattr(target, "_reset_max_record_age", lambda: None)

    with pytest.raises(RuntimeError, match="create failed"):
        target.drain_all()
    assert events == ["commit", "merge", "create stage1"]

    events.clear()
    target.drain_all()
    assert events == ["commit", "create stage2", "state"]
    assert sink.parent == "projects/p/datasets/d/tables/stage2"

    # The next Storage Write job goes to the staging table the retry created.
    jobs = []
    sink.enqueue_job = jobs.append
    sink.template = object()
    sink.proto_rows = object()
    sink.stream_notifier = object()
    sink.increment_jobs_enqueued = lambda: None
    sink.process_batch({})
    assert jobs[0].parent == "projects/p/datasets/d/tables/stage2"

    events.clear()
    target.drain_all()
    assert events == ["commit", "state"]


def test_clean_up_after_a_failed_staging_rotation_drops_it_without_merging(monkeypatch):
    from types import SimpleNamespace

    from target_bigquery.batch_job import BigQueryBatchJobDenormalizedSink

    events = []
    deleted = []
    sink = object.__new__(BigQueryBatchJobDenormalizedSink)
    sink.merge_target = "p.d.orders"
    sink._rows_since_merge = 2
    sink.logger = logging.getLogger("checkpoint-test")
    client = SimpleNamespace(delete_table=lambda ref, not_found_ok: deleted.append(str(ref)))

    def rotate():
        sink.table = SimpleNamespace(as_ref=lambda: "p.d.orders__stage1")
        raise RuntimeError("create failed")

    monkeypatch.setattr(sink, "_get_bigquery_client", lambda: client)
    monkeypatch.setattr(sink, "merge_table", lambda **kwargs: events.append("merge"))
    monkeypatch.setattr(sink, "_create_overwrite_table", rotate)
    monkeypatch.setattr("singer_sdk.sinks.BatchSink.clean_up", lambda self: None)

    with pytest.raises(RuntimeError, match="create failed"):
        sink.pre_state_hook()
    sink.clean_up()

    assert events == ["merge"]
    assert deleted == ["p.d.orders__stage1"]
    assert sink.merge_target is None
    assert sink._staging_rotation_pending is False


def test_every_merge_logs_its_staged_row_count(monkeypatch, caplog):
    """Checkpoint and clean-up MERGEs both log their row count, so the log adds up."""
    sink = object.__new__(BigQueryBatchJobDenormalizedSink)
    sink.merge_target = cast(Any, "p.d.orders")
    sink.logger = logging.getLogger("merge-log-test")
    monkeypatch.setattr(sink, "_get_bigquery_client", lambda: None)
    monkeypatch.setattr(sink, "merge_table", lambda **kwargs: None)
    monkeypatch.setattr(sink, "_create_overwrite_table", lambda: None)
    monkeypatch.setattr("singer_sdk.sinks.BatchSink.clean_up", lambda self: None)
    caplog.set_level(logging.INFO, logger="merge-log-test")

    sink._rows_since_merge = 7
    sink.pre_state_hook()
    sink._rows_since_merge = 3
    sink.clean_up()

    merged = [r.getMessage() for r in caplog.records if r.getMessage().startswith("Merged ")]
    assert [message.rsplit(" in ", 1)[0] for message in merged] == [
        "Merged 7 staged rows into p.d.orders",
        "Merged 3 staged rows into p.d.orders",
    ]
    assert sink._rows_since_merge == 0


def test_hooks_log_how_many_sinks_have_rows_to_merge(caplog):
    """The checkpoint and clean-up logs say how many sinks have staged rows to MERGE."""
    from types import SimpleNamespace

    calls: list[tuple[str, str]] = []

    def fake_sink(name: str, has_rows: bool) -> Any:
        return SimpleNamespace(
            has_rows_to_merge=has_rows,
            pre_state_hook=lambda: calls.append(("pre_state_hook", name)),
            clean_up=lambda: calls.append(("clean_up", name)),
        )

    target = object.__new__(TargetBigQuery)
    target._sinks_active = {"a": fake_sink("a", True), "b": fake_sink("b", False)}
    caplog.set_level(logging.INFO)

    target._run_pre_state_hooks()
    target._clean_up_sinks()

    assert calls == [
        ("pre_state_hook", "a"),
        ("pre_state_hook", "b"),
        ("clean_up", "a"),
        ("clean_up", "b"),
    ]
    messages = [record.getMessage() for record in caplog.records]
    assert (
        "Running pre-state hooks (commit and MERGE) for 2 sinks, 1 of them with staged rows"
        " to MERGE..." in messages
    )
    assert (
        "Cleaning up 2 sinks (final MERGE/overwrite), 1 of them with staged rows to MERGE..."
        in messages
    )
