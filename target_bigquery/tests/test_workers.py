"""Tests for worker lifecycle helpers that do not require BigQuery."""

from collections import deque
from io import BytesIO
from multiprocessing import Process
from queue import Empty
from threading import Event
from types import SimpleNamespace, TracebackType
from typing import Any, cast

import pytest
from google.cloud import bigquery
from google.cloud.bigquery import SchemaField
from google.cloud.bigquery_storage_v1 import exceptions, types
from google.protobuf import json_format

import target_bigquery.batch_job as batch_job
import target_bigquery.gcs_stage as gcs_stage
import target_bigquery.storage_write as storage_write
import target_bigquery.streaming_insert as streaming_insert
from target_bigquery.core import ParType
from target_bigquery.target import TargetBigQuery


class FakeQueue:
    def __init__(self) -> None:
        self.items: list[object] = []

    def put(self, item: object) -> None:
        self.items.append(item)


class FakeWorker:
    def __init__(self, *, alive: bool) -> None:
        self.alive = alive
        self.joins = 0

    def is_alive(self) -> bool:
        return self.alive

    def join(self) -> None:
        self.joins += 1


class EmptyQueue:
    def get(self, timeout: float) -> object:
        raise Empty


class SequencedQueue:
    def __init__(self, *items: object) -> None:
        self.items = list(items)
        self.requeued: list[object] = []
        self.task_done_count = 0

    def get(self, timeout: float) -> object:
        if not self.items:
            raise Empty
        return self.items.pop(0)

    def put(self, item: object) -> None:
        self.requeued.append(item)
        self.items.append(item)

    def task_done(self) -> None:
        self.task_done_count += 1


class FakeNotifier:
    def __init__(self) -> None:
        self.messages: list[tuple[Exception, str] | bool | str] = []

    def send(self, message: tuple[Exception, str] | bool | str) -> None:
        self.messages.append(message)


class FakeStreamNotification:
    def __init__(self, *messages: object) -> None:
        self.messages = list(messages)

    def poll(self) -> bool:
        return bool(self.messages)

    def recv(self) -> object:
        return self.messages.pop(0)


class AlreadyClosedStream:
    def close(self) -> None:
        raise exceptions.StreamClosedError("already closed")


class FakeStorageCommitter:
    def __init__(self) -> None:
        self.finalized: list[str] = []
        self.committed: list[list[str]] = []

    def finalize_write_stream(self, name: str, *, timeout, retry) -> None:
        self.finalized.append(name)

    def batch_commit_write_streams(
        self,
        request: types.BatchCommitWriteStreamsRequest,
        *,
        timeout,
        retry,
    ) -> SimpleNamespace:
        self.committed.append(list(request.write_streams))
        return SimpleNamespace(commit_time="now", stream_errors=[])


def first_error_message(notifier: FakeNotifier) -> tuple[Exception, str]:
    return cast(tuple[Exception, str], notifier.messages[0])


def make_worker(worker_cls: type[Any], job: object) -> Any:
    worker = object.__new__(worker_cls)
    worker.normal_completion = Event()
    worker.ext_id = "worker-a"
    worker.credentials = object()
    worker.queue = SequencedQueue(job)
    worker.job_notifier = FakeNotifier()
    worker.error_notifier = FakeNotifier()
    worker.log_notifier = FakeNotifier()
    return worker


def make_storage_dispatch_worker() -> Any:
    worker: Any = object.__new__(storage_write.StorageWriteBatchWorker)
    worker.queue = FakeQueue()
    worker.error_notifier = FakeNotifier()
    worker.logger = SimpleNamespace(info=lambda message: None)
    worker.max_errors_before_recycle = 5
    worker.ext_id = "worker-a"
    return worker


class FakeFuture:
    def __init__(
        self,
        exc: Exception | None = None,
        response: types.AppendRowsResponse | None = None,
    ) -> None:
        self.exc = exc
        self.response = response
        self.results = 0

    def result(self, *, timeout) -> types.AppendRowsResponse | None:
        self.results += 1
        if self.exc is not None:
            raise self.exc
        return self.response


class FakeStream:
    def __init__(self, exc: Exception | None = None) -> None:
        self.exc = exc
        self.closed = False

    def close(self) -> None:
        self.closed = True
        if self.exc is not None:
            raise self.exc


class FakeLoadClient:
    def __init__(self, *failures: Exception) -> None:
        self.failures = list(failures)
        self.calls: list[dict[str, object]] = []

    def load_table_from_file(
        self,
        file_obj: BytesIO,
        table: bigquery.TableReference,
        *,
        num_retries: int,
        job_id: str,
        timeout: float | None,
        job_config: bigquery.LoadJobConfig,
    ) -> SimpleNamespace:
        self.calls.append(
            {
                "data": file_obj.read(),
                "job_id": job_id,
                "table": table,
                "num_retries": num_retries,
                "timeout": timeout,
                "job_config": job_config,
            }
        )
        if self.failures:
            raise self.failures.pop(0)
        return SimpleNamespace(result=lambda *, timeout: None)


class FakeStreamingClient:
    def __init__(self, *results: list[dict[str, object]]) -> None:
        self.results = list(results)
        self.calls: list[dict[str, object]] = []

    def insert_rows_json(
        self,
        *,
        table: bigquery.TableReference,
        json_rows: list[dict[str, object]],
        row_ids: list[str],
        timeout: float,
        retry: None,
    ) -> list[dict[str, object]]:
        self.calls.append({"table": table, "json_rows": json_rows})
        return self.results.pop(0) if self.results else []


class FakeBlobWriter(BytesIO):
    def __enter__(self) -> "FakeBlobWriter":
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: TracebackType | None,
    ) -> None:
        del exc_type, exc_val, exc_tb
        return None


class FakeBlob:
    def __init__(self) -> None:
        self.writer = FakeBlobWriter()
        self.open_calls: list[dict[str, object]] = []

    def open(
        self,
        mode: str,
        *,
        if_generation_match: int,
        chunk_size: int,
        timeout: int,
    ) -> FakeBlobWriter:
        self.open_calls.append(
            {
                "mode": mode,
                "if_generation_match": if_generation_match,
                "chunk_size": chunk_size,
                "timeout": timeout,
            }
        )
        return self.writer


def test_shutdown_workers_joins_each_worker_once():
    target = object.__new__(TargetBigQuery)
    target._pending_worker_errors = deque()
    target.par_typ = ParType.THREAD
    target.queue = FakeQueue()
    workers = [
        FakeWorker(alive=False),
        FakeWorker(alive=True),
        FakeWorker(alive=True),
    ]
    target.workers = workers.copy()

    target._shutdown_workers()

    assert target.queue.items == [None, None]
    assert target.workers == []
    assert [worker.joins for worker in workers] == [1, 1, 1]


def test_receive_job_returns_none_when_queue_is_empty():
    worker = object.__new__(storage_write.StorageWriteBatchWorker)
    worker.queue = EmptyQueue()

    assert worker._receive_job() is None


def test_batch_job_worker_retries_transient_load_failures_locally(monkeypatch):
    client = FakeLoadClient(RuntimeError("temporary load failure"))
    monkeypatch.setattr(batch_job, "bigquery_client_factory", lambda credentials: client)
    table = bigquery.TableReference.from_string("project.dataset.orders")
    job = batch_job.Job(b'{"id":1}\n', table, {}, timeout=12)
    worker = make_worker(batch_job.BatchJobWorker, job)

    worker.run()

    assert len(client.calls) == 2
    assert client.calls[0]["data"] == b'{"id":1}\n'
    assert client.calls[0]["num_retries"] == 3
    assert client.calls[0]["timeout"] == 12
    assert job.attempt == 2
    assert worker.queue.requeued == []
    assert worker.queue.task_done_count == 1
    assert worker.job_notifier.messages == [True]
    assert "temporary load failure" in cast(str, worker.log_notifier.messages[0])
    assert cast(str, worker.log_notifier.messages[1]).startswith("[worker-a] Loaded")
    assert worker.error_notifier.messages == []


def test_batch_job_worker_reports_terminal_load_failures(monkeypatch):
    exc = RuntimeError("terminal load failure")
    client = FakeLoadClient(exc)
    monkeypatch.setattr(batch_job, "bigquery_client_factory", lambda credentials: client)
    table = bigquery.TableReference.from_string("project.dataset.orders")
    job = batch_job.Job(b'{"id":1}\n', table, {})
    job.attempt = 3
    worker = make_worker(batch_job.BatchJobWorker, job)

    with pytest.raises(RuntimeError, match="terminal load failure"):
        worker.run()

    error, message = first_error_message(worker.error_notifier)
    assert error is exc
    assert "Worker ID: worker-a" in message
    assert worker.queue.task_done_count == 1


def test_streaming_insert_worker_stops_on_returned_row_errors(monkeypatch):
    client = FakeStreamingClient([{"index": 0, "errors": [{"reason": "invalid"}]}], [])
    monkeypatch.setattr(streaming_insert, "bigquery_client_factory", lambda _: client)
    job = streaming_insert.Job(
        bigquery.TableReference.from_string("project.dataset.orders"), [{"id": 1}]
    )
    worker = make_worker(streaming_insert.StreamingInsertWorker, job)
    with pytest.raises(RuntimeError, match="returned row errors"):
        worker.run()
    assert len(client.calls) == 1
    assert worker.queue.requeued == []
    assert worker.queue.task_done_count == 1
    assert worker.job_notifier.messages == []
    assert len(worker.error_notifier.messages) == 1


def test_streaming_insert_worker_reports_terminal_row_errors(monkeypatch):
    client = FakeStreamingClient([{"index": 0, "errors": [{"reason": "invalid"}]}])
    monkeypatch.setattr(
        streaming_insert,
        "bigquery_client_factory",
        lambda credentials: client,
    )
    table = bigquery.TableReference.from_string("project.dataset.orders")
    job = streaming_insert.Job(table, [{"id": 1}])
    job.attempt = 3
    worker = make_worker(streaming_insert.StreamingInsertWorker, job)

    with pytest.raises(RuntimeError, match="returned row errors"):
        worker.run()

    error, message = first_error_message(worker.error_notifier)
    assert isinstance(error, RuntimeError)
    assert "returned row errors" in str(error)
    assert "Worker ID: worker-a" in message
    assert worker.queue.task_done_count == 1


def test_gcs_staging_worker_uploads_and_notifies_path(monkeypatch):
    blob = FakeBlob()
    paths: list[str] = []
    monkeypatch.setattr(gcs_stage, "gcs_client_factory", lambda credentials: object())
    monkeypatch.setattr(
        gcs_stage.storage.Blob,
        "from_string",
        staticmethod(lambda path, client: paths.append(path) or blob),
    )
    gcs_notifier = FakeNotifier()
    job = gcs_stage.Job(
        b"payload",
        "batch-1",
        "orders",
        "analytics",
        "bucket",
        cast(Any, gcs_notifier),
    )
    worker = make_worker(gcs_stage.GcsStagingWorker, job)

    worker.run()

    assert paths == [cast(str, gcs_notifier.messages[0])]
    assert paths[0].startswith("gs://bucket/target_bigquery/analytics/orders/")
    assert paths[0].endswith("/batch-1.jsonl.gz")
    assert blob.writer.getvalue() == b"payload"
    assert blob.open_calls == [
        {
            "mode": "wb",
            "if_generation_match": 0,
            "chunk_size": 1024 * 1024 * 10,
            "timeout": 300,
        }
    ]
    assert worker.queue.task_done_count == 1
    assert worker.job_notifier.messages == [True]
    assert cast(str, worker.log_notifier.messages[0]).startswith("[worker-a] Successfully uploaded")


def test_generate_request_for_default_stream_uses_stream_path():
    worker = object.__new__(storage_write.StorageWriteBatchWorker)
    payload = types.ProtoRows(serialized_rows=[b"a", b"b"])
    job = SimpleNamespace(parent="parent", data=payload)

    request = worker._generate_request_for_job(job, "projects/p/datasets/d/tables/t/_default")

    assert request.write_stream == "projects/p/datasets/d/tables/t/_default"
    assert request.proto_rows.rows == payload


def test_generate_template_uses_local_nested_type_names():
    proto_cls = storage_write.proto_schema_factory_v2(
        [
            SchemaField(
                "profile",
                "RECORD",
                fields=[SchemaField("name", "STRING")],
            ),
        ]
    )

    descriptor = storage_write.generate_template(
        proto_cls
    ).proto_rows.writer_schema.proto_descriptor

    assert descriptor.field[0].type_name == "Nested_profile"


def test_serialize_json_fields_for_storage_write_proto():
    schema = [
        SchemaField("json_payload", "JSON"),
        SchemaField("json_items", "JSON", mode="REPEATED"),
        SchemaField(
            "settings",
            "RECORD",
            fields=[SchemaField("json_override", "JSON")],
        ),
        SchemaField("active", "BOOLEAN"),
    ]
    record = {
        "json_payload": {"status": "active", "priority": 1},
        "json_items": [{"category": "primary"}, ["secondary"]],
        "settings": {"json_override": {"enabled": True}},
        "active": True,
    }

    serialized = storage_write.serialize_json_fields(record, schema)

    assert serialized == {
        "json_payload": '{"status":"active","priority":1}',
        "json_items": ['{"category":"primary"}', '["secondary"]'],
        "settings": {"json_override": '{"enabled":true}'},
        "active": True,
    }
    proto_cls = storage_write.proto_schema_factory_v2(schema)
    parsed = json_format.ParseDict(serialized, proto_cls())
    assert parsed.json_payload == '{"status":"active","priority":1}'
    assert list(parsed.json_items) == ['{"category":"primary"}', '["secondary"]']
    assert parsed.settings.json_override == '{"enabled":true}'


def test_denormalized_storage_write_serializes_json_before_proto_conversion():
    schema = [SchemaField("json_payload", "JSON")]
    proto_cls = storage_write.proto_schema_factory_v2(schema)
    sink = object.__new__(storage_write.BigQueryStorageWriteDenormalizedSink)
    sink._proto_schema = proto_cls
    schema_calls = 0

    def get_resolved_schema(_: bool) -> list[SchemaField]:
        nonlocal schema_calls
        schema_calls += 1
        return schema

    sink.table = SimpleNamespace(get_resolved_schema=get_resolved_schema)
    sink.proto_rows = types.ProtoRows()

    sink.process_record({"json_payload": {"status": "active"}}, {})
    sink.process_record({"json_payload": {"status": "inactive"}}, {})

    parsed = proto_cls()
    parsed.ParseFromString(sink.proto_rows.serialized_rows[0])
    assert parsed.json_payload == '{"status":"active"}'
    assert schema_calls == 1


def test_generate_request_for_application_stream_uses_cached_offset():
    worker = object.__new__(storage_write.StorageWriteBatchWorker)
    worker.offsets = {"parent": 7}
    payload = types.ProtoRows(serialized_rows=[b"a"])
    job = SimpleNamespace(parent="parent", data=payload)

    request = worker._generate_request_for_job(job, "projects/p/datasets/d/tables/t/streams/s")

    assert request.offset == 7
    assert request.proto_rows.rows == payload


def test_get_stream_components_for_job_refreshes_missing_or_closed_streams():
    worker = object.__new__(storage_write.StorageWriteBatchWorker)
    worker.cache = {}
    worker.offsets = {}
    job = SimpleNamespace(parent="parent")
    stream = SimpleNamespace(_closed=False)
    components = ("stream-a", stream, lambda request: request)
    worker.get_stream_components = lambda client, job: components

    assert worker._get_stream_components_for_job(object(), job) == components
    assert worker.offsets == {"parent": 0}

    replacement = ("stream-b", SimpleNamespace(_closed=False), lambda request: request)
    worker.cache["parent"] = ("stream-a", SimpleNamespace(_closed=True), lambda request: request)
    worker.get_stream_components = lambda client, job: replacement

    assert worker._get_stream_components_for_job(object(), job) == replacement
    assert worker.cache["parent"] == replacement


def test_get_stream_components_for_job_closes_streams_at_the_open_stream_limit():
    worker = object.__new__(storage_write.StorageWriteBatchWorker)
    worker.cache = {}
    worker.offsets = {}
    events: list[str] = []
    worker.wait = lambda drain=False: events.append(f"wait drain={drain}")
    worker.close_cached_streams = lambda: events.append(f"close {sorted(worker.cache)}")
    worker.get_stream_components = lambda client, job: (
        f"stream-{job.parent}",
        SimpleNamespace(_closed=False),
        lambda request: request,
    )
    limit = storage_write.MAX_OPEN_STREAMS_PER_WORKER
    parents = [f"t{i}" for i in range(limit)]

    for parent in parents:
        worker._get_stream_components_for_job(object(), SimpleNamespace(parent=parent))
    # A job for a table that already has an open stream reuses it.
    worker._get_stream_components_for_job(object(), SimpleNamespace(parent=parents[0]))
    assert events == []
    assert len(worker.cache) == limit

    worker._get_stream_components_for_job(object(), SimpleNamespace(parent="new"))

    assert events == ["wait drain=True", f"close {sorted(parents)}"]
    assert list(worker.cache) == ["new"]
    assert worker.offsets["new"] == 0


def test_stream_eviction_settles_and_reports_appends_before_opening_a_replacement():
    events: list[str] = []

    class Notifier(FakeNotifier):
        def __init__(self, name: str) -> None:
            super().__init__()
            self.name = name

        def send(self, message: tuple[Exception, str] | bool | str) -> None:
            super().send(message)
            events.append(self.name)

    class Future(FakeFuture):
        def result(self, *, timeout) -> types.AppendRowsResponse | None:
            events.append("result")
            return super().result(timeout=timeout)

    class Stream(FakeStream):
        def close(self) -> None:
            events.append("close")
            super().close()

    def open_replacement(client, job):
        events.append("open")
        return "stream-new", Stream(), lambda request: request

    limit = storage_write.MAX_OPEN_STREAMS_PER_WORKER
    worker = object.__new__(storage_write.StorageWriteBatchWorker)
    worker.ext_id = "worker-a"
    worker.error_notifier = Notifier("error")
    worker.job_notifier = Notifier("job done")
    worker.get_stream_components = open_replacement
    worker.cache = {
        f"t{i}": (f"stream-{i}", Stream(), lambda request: request) for i in range(limit)
    }
    worker.offsets = {f"t{i}": 0 for i in range(limit)}
    failure = RuntimeError("append failed")
    worker.awaiting = [
        storage_write.PendingAppend(Future(), "stream-0", 7, None, 3),
        storage_write.PendingAppend(Future(failure), "stream-1", 7, None, 5),
    ]

    worker._get_stream_components_for_job(object(), SimpleNamespace(parent="new"))

    # Both appends settle and the failure is reported before any stream closes or opens.
    assert events == [
        "result",
        "job done",
        "result",
        "error",
        "job done",
        *["close"] * limit,
        "open",
    ]
    assert worker.awaiting == []
    error, message = first_error_message(worker.error_notifier)
    assert error is failure
    assert "stream=stream-1, offset=None, row_count=5" in message
    assert list(worker.cache) == ["new"]


@pytest.mark.parametrize("max_workers", [26, 100])
def test_storage_write_thread_pool_keeps_its_streams_under_the_connection_limit(max_workers):
    target = object.__new__(TargetBigQuery)
    target._config = {"method": "storage_write_api", "options": {"max_workers": max_workers}}
    target.par_typ = ParType.THREAD
    open_streams: set[str] = set()
    peak = 0
    workers = []
    for index in range(target.worker_limit):
        worker = object.__new__(storage_write.StorageWriteBatchWorker)
        worker.cache, worker.offsets = {}, {}
        worker.wait = lambda drain=False: None

        def close(worker=worker) -> None:
            open_streams.difference_update(name for name, _, _ in worker.cache.values())

        def open_stream(client, job, index=index):
            name = f"worker-{index}-{job.parent}"
            open_streams.add(name)
            return name, SimpleNamespace(_closed=False), lambda request: request

        worker.close_cached_streams = close
        worker.get_stream_components = open_stream
        workers.append(worker)

    # Every worker writes to every table, the worst case for the per-worker caches.
    for table in range(50):
        for worker in workers:
            worker._get_stream_components_for_job(object(), SimpleNamespace(parent=f"t{table}"))
            peak = max(peak, len(open_streams))

    per_worker = storage_write.MAX_OPEN_STREAMS_PER_WORKER
    assert peak == storage_write.MAX_THREAD_WORKERS * per_worker
    # Each worker can also have one unary call in flight, and the main thread commits.
    worst_case = storage_write.MAX_THREAD_WORKERS * (per_worker + 1) + 1
    assert worst_case < storage_write.MAX_CONCURRENT_STREAMS


def test_storage_write_worker_factory_selects_stream_or_batch_worker():
    stream_worker_cls = storage_write.BigQueryStorageWriteSink.worker_cls_factory(
        Process,
        {"options": {"storage_write_batch_mode": False}},
    )
    batch_worker_cls = storage_write.BigQueryStorageWriteSink.worker_cls_factory(
        Process,
        {"options": {"storage_write_batch_mode": True}},
    )

    assert issubclass(stream_worker_cls, storage_write.StorageWriteStreamWorker)
    assert issubclass(batch_worker_cls, storage_write.StorageWriteBatchWorker)


def test_handle_dispatch_error_allows_local_retry():
    worker = make_storage_dispatch_worker()
    job = SimpleNamespace(attempts=1)

    assert worker._handle_dispatch_error(job, RuntimeError("transient")) is True

    assert job.attempts == 2
    assert worker.queue.items == []
    assert worker.error_notifier.messages == []
    assert worker.max_errors_before_recycle == 4


def test_handle_dispatch_error_sends_terminal_error_after_three_attempts():
    worker = make_storage_dispatch_worker()
    exc = RuntimeError("terminal")
    job = SimpleNamespace(attempts=3)

    assert worker._handle_dispatch_error(job, exc) is False

    assert worker.queue.items == []
    error, message = first_error_message(worker.error_notifier)
    assert error is exc
    assert "Worker ID: worker-a" in message


def test_handle_dispatch_error_recycles_streams_when_error_threshold_is_hit():
    worker = object.__new__(storage_write.StorageWriteBatchWorker)
    worker.queue = FakeQueue()
    worker.error_notifier = FakeNotifier()
    worker.logger = SimpleNamespace(info=lambda message: None)
    worker.max_errors_before_recycle = 1
    waited: list[bool] = []
    closed: list[bool] = []
    worker.wait = lambda drain=False: waited.append(drain)
    worker.close_cached_streams = lambda: closed.append(True)
    job = SimpleNamespace(attempts=1)
    exc = RuntimeError("recycle")

    with pytest.raises(RuntimeError, match="recycle"):
        worker._handle_dispatch_error(job, exc)

    assert worker.queue.items == []
    assert waited == [True]
    assert closed == [True]


def test_record_dispatch_success_advances_offsets_and_applies_backpressure():
    worker = object.__new__(storage_write.StorageWriteBatchWorker)
    worker.ext_id = "worker-a"
    worker.log_notifier = FakeNotifier()
    worker.offsets = {"parent": 7}
    waited: list[bool] = []
    worker.wait = lambda drain=False: waited.append(drain)
    worker.awaiting = [object()] * (storage_write.MAX_IN_FLIGHT + 1)
    job = SimpleNamespace(parent="parent", data=SimpleNamespace(serialized_rows=[b"a", b"b"]))

    worker._record_dispatch_success(job, "stream-a")

    assert worker.offsets == {"parent": 9}
    assert worker.log_notifier.messages == ["[worker-a] Sent 2 rows to stream-a with offset 7."]
    assert waited == [False]


def test_wait_reports_success_and_serializes_future_errors():
    worker = object.__new__(storage_write.StorageWriteBatchWorker)
    exc = RuntimeError("append failed")
    worker.awaiting = [
        storage_write.PendingAppend(f, "stream-a", 7, None, 1)
        for f in [FakeFuture(), FakeFuture(exc)]
    ]
    worker.error_notifier = FakeNotifier()
    worker.job_notifier = FakeNotifier()
    worker.ext_id = "worker-a"

    worker.wait(drain=True)

    assert worker.awaiting == []
    assert worker.job_notifier.messages == [True, True]
    error, message = first_error_message(worker.error_notifier)
    assert error is exc
    assert "Worker ID: worker-a" in message


def test_wait_reports_append_response_errors():
    worker = object.__new__(storage_write.StorageWriteBatchWorker)
    response = types.AppendRowsResponse(error={"code": 3, "message": "nested row rejected"})
    worker.awaiting = [
        storage_write.PendingAppend(FakeFuture(response=response), "stream-a", 7, None, 1)
    ]
    worker.error_notifier = FakeNotifier()
    worker.job_notifier = FakeNotifier()
    worker.ext_id = "worker-a"

    worker.wait(drain=True)

    assert worker.job_notifier.messages == [True]
    error, message = first_error_message(worker.error_notifier)
    assert isinstance(error, RuntimeError)
    assert "nested row rejected" in str(error)
    assert "Worker ID: worker-a" in message


def test_close_cached_streams_reports_close_errors():
    worker = object.__new__(storage_write.StorageWriteBatchWorker)
    exc = RuntimeError("close failed")
    good_stream = FakeStream()
    bad_stream = FakeStream(exc)
    worker.cache = {
        "good": ("good-stream", good_stream, lambda request: request),
        "bad": ("bad-stream", bad_stream, lambda request: request),
    }
    worker.error_notifier = FakeNotifier()
    worker.ext_id = "worker-a"

    worker.close_cached_streams()

    assert good_stream.closed is True
    assert bad_stream.closed is True
    error, message = first_error_message(worker.error_notifier)
    assert error is exc
    assert "Worker ID: worker-a" in message


def test_close_cached_streams_tolerates_already_closed_stream():
    worker = object.__new__(storage_write.StorageWriteBatchWorker)
    worker.cache = {
        "closed": ("closed-stream", AlreadyClosedStream(), lambda request: request),
    }
    worker.error_notifier = FakeNotifier()
    worker.ext_id = "worker-a"

    worker.close_cached_streams()

    assert worker.error_notifier.messages == []


def test_storage_write_commit_streams_deduplicates_notified_names(monkeypatch):
    sink = object.__new__(storage_write.BigQueryStorageWriteSink)
    sink._config = {}
    stream_name = "projects/p/datasets/d/tables/t/streams/s"
    sink.open_streams = set()
    sink.stream_notification = FakeStreamNotification(stream_name, stream_name)
    sink._credentials = object()
    sink.parent = "projects/p/datasets/d/tables/t"
    sink.logger = SimpleNamespace(
        debug=lambda *args: None,
        info=lambda *args: None,
    )
    committer = FakeStorageCommitter()
    monkeypatch.setattr(storage_write, "storage_client_factory", lambda credentials: committer)

    sink.commit_streams()

    assert committer.finalized == [stream_name]
    assert committer.committed == [[stream_name]]
    assert sink.open_streams == set()


@pytest.mark.parametrize("failure", ["finalize", "commit", "response"])
@pytest.mark.parametrize("endofpipe", [False, True])
def test_storage_write_commit_failure_retains_streams(monkeypatch, failure, endofpipe):
    sink = object.__new__(storage_write.BigQueryStorageWriteSink)
    sink._config = {}
    stream_name = "projects/p/datasets/d/tables/t/streams/s"
    sink.open_streams = set()
    sink.stream_notification = FakeStreamNotification(stream_name)
    sink._credentials = object()
    sink.parent = "projects/p/datasets/d/tables/t"
    sink.logger = SimpleNamespace(debug=lambda *args: None, info=lambda *args: None)

    def finalize(**kwargs):
        if failure == "finalize":
            raise RuntimeError("finalize failed")

    def commit(request, *, timeout, retry):
        if failure == "commit":
            raise RuntimeError("commit failed")
        return types.BatchCommitWriteStreamsResponse(
            stream_errors=[types.StorageError(error_message="stream rejected")]
        )

    committer = SimpleNamespace(finalize_write_stream=finalize, batch_commit_write_streams=commit)
    monkeypatch.setattr(storage_write, "storage_client_factory", lambda credentials: committer)
    target = object.__new__(TargetBigQuery)
    target._pending_worker_errors = deque()
    target.par_typ = ParType.THREAD
    target._config = {}
    target._latest_state = {"pos": 1}
    target._sinks_active = {"orders": sink}
    target.max_parallelism = 1
    target.error_notification = FakeStreamNotification()
    monkeypatch.setattr(target, "_drain_all", lambda *args: None)
    monkeypatch.setattr(target, "_join_workers", lambda: None)
    monkeypatch.setattr(target, "_shutdown_workers", lambda: None)
    monkeypatch.setattr(target, "_write_state_message", lambda state: pytest.fail("state advanced"))
    monkeypatch.setattr(sink, "merge_table", lambda **kwargs: pytest.fail("merge ran"))
    with pytest.raises(RuntimeError):
        target.drain_all(is_endofpipe=endofpipe)
    assert sink.open_streams == {stream_name}
