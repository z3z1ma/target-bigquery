"""Pure unit tests for core sink helpers."""

from __future__ import annotations

import gzip
import logging
from decimal import Decimal
from multiprocessing import Process
from types import SimpleNamespace
from typing import Any, cast

import pytest
from google.api_core.exceptions import NotFound
from google.cloud import bigquery
from singer_sdk.exceptions import MissingKeyPropertiesError

from target_bigquery.batch_job import (
    BatchJobWorker,
    BigQueryBatchJobDenormalizedSink,
    BigQueryBatchJobSink,
)
from target_bigquery.constants import DEFAULT_SCHEMA
from target_bigquery.core import (
    BaseBigQuerySink,
    BigQueryTable,
    Compressor,
    IngestionStrategy,
    ParType,
    SchemaResolverVersion,
    TableLayout,
    make_json_compatible,
    selection_matches,
)
from target_bigquery.core import (
    time as core_time,
)
from target_bigquery.core import (
    uuid as core_uuid,
)
from target_bigquery.gcs_stage import (
    BigQueryGcsStagingDenormalizedSink,
    BigQueryGcsStagingSink,
)
from target_bigquery.streaming_insert import BigQueryStreamingInsertSink


class FakeBigQueryJob:
    def __init__(self) -> None:
        self.result_timeouts: list[int | None] = []

    def result(self, timeout: int | None = None) -> None:
        self.result_timeouts.append(timeout)


class FakeBigQueryClient:
    def __init__(self, table: bigquery.Table) -> None:
        self.table = table
        self.queries: list[str] = []
        self.query_timeouts: list[int | None] = []
        self.jobs: list[FakeBigQueryJob] = []
        self.updated: list[tuple[bigquery.Table, list[str]]] = []

    def get_table(
        self, table_ref: bigquery.TableReference, retry: Any = None, timeout: Any = None
    ) -> bigquery.Table:
        assert table_ref == self.table.reference
        return self.table

    def update_table(
        self,
        table: bigquery.Table,
        fields: list[str],
        **kwargs: object,
    ) -> bigquery.Table:
        self.updated.append((table, fields))
        return table

    def query(
        self, sql: str, *, timeout: int | None = None, job_id: str, job_retry: None
    ) -> FakeBigQueryJob:
        self.queries.append(sql)
        self.query_timeouts.append(timeout)
        job = FakeBigQueryJob()
        self.jobs.append(job)
        return job


class FakeBigQueryUriClient:
    def __init__(self) -> None:
        self.calls: list[dict[str, Any]] = []

    def load_table_from_uri(
        self,
        uris: list[str],
        table_ref: bigquery.TableReference,
        *,
        timeout: int,
        job_id: str,
        job_config: bigquery.LoadJobConfig,
    ) -> FakeBigQueryJob:
        self.calls.append(
            {
                "uris": uris,
                "table_ref": table_ref,
                "timeout": timeout,
                "job_config": job_config,
            }
        )
        return FakeBigQueryJob()


class FakeStorageClient:
    def __init__(self) -> None:
        self.created: list[tuple[SimpleNamespace, str]] = []

    def get_bucket(self, bucket_name: str) -> SimpleNamespace:
        raise NotFound(f"bucket {bucket_name} not found")

    def create_bucket(self, bucket: SimpleNamespace, location: str) -> SimpleNamespace:
        bucket.location = location
        self.created.append((bucket, location))
        return bucket


class FakeExistingBucketClient:
    def __init__(self, location: str) -> None:
        self.location = location

    def get_bucket(self, bucket_name: str) -> SimpleNamespace:
        return SimpleNamespace(name=bucket_name, location=self.location)


class FakeJobQueue:
    def __init__(self) -> None:
        self.items: list[Any] = []

    def put(self, item: Any) -> None:
        self.items.append(item)


class FakeNotification:
    def __init__(self, *messages: str) -> None:
        self.messages = list(messages)

    def poll(self) -> bool:
        return bool(self.messages)

    def recv(self) -> str:
        return self.messages.pop(0)


class FakeLogger:
    def __init__(self) -> None:
        self.messages: list[tuple[str, tuple[Any, ...]]] = []

    def info(self, message: str, *args: Any) -> None:
        self.messages.append((message, args))


def make_sink(config: dict[str, Any], *, stream_name: str = "orders") -> BigQueryBatchJobSink:
    sink = object.__new__(BigQueryBatchJobSink)
    sink._config = config
    sink.logger = logging.getLogger("sink-test")
    sink.stream_name = stream_name
    return sink


def make_bigquery_table(
    *,
    name: str = "orders",
    jsonschema: dict[str, Any] | None = None,
    ingestion_strategy: IngestionStrategy = IngestionStrategy.FIXED,
    transforms: dict[str, bool] | None = None,
) -> BigQueryTable:
    return BigQueryTable(
        name=name,
        dataset="analytics",
        project="project",
        jsonschema=jsonschema or {"type": "object", "properties": {"id": {"type": "integer"}}},
        ingestion_strategy=ingestion_strategy,
        transforms=transforms or {},
    )


def make_denormalized_batch_sink(
    *,
    jsonschema: dict[str, Any] | None = None,
    transforms: dict[str, bool] | None = None,
) -> BigQueryBatchJobDenormalizedSink:
    sink = object.__new__(BigQueryBatchJobDenormalizedSink)
    sink.table = make_bigquery_table(
        jsonschema=jsonschema or {"type": "object", "properties": {}},
        ingestion_strategy=IngestionStrategy.DENORMALIZED,
        transforms=transforms,
    )
    return sink


def make_merge_sink(
    source_properties: dict[str, dict[str, Any]],
) -> BigQueryBatchJobDenormalizedSink:
    sink = object.__new__(BigQueryBatchJobDenormalizedSink)
    sink.logger = logging.getLogger("sink-test")
    sink._config = {"dedupe_before_upsert": False}
    sink.stream_name = "orders"
    sink._key_properties = ["id"]
    sink.table = make_bigquery_table(
        name="orders__tmp",
        jsonschema={"type": "object", "properties": source_properties},
        ingestion_strategy=IngestionStrategy.DENORMALIZED,
    )
    sink.merge_target = make_bigquery_table(
        jsonschema={"type": "object", "properties": {}},
        ingestion_strategy=IngestionStrategy.DENORMALIZED,
    )
    return sink


def prepare_buffered_sink(
    sink_cls: type[BigQueryBatchJobSink] | type[BigQueryGcsStagingSink],
) -> tuple[Any, FakeJobQueue, list[bool]]:
    queue = FakeJobQueue()
    increments: list[bool] = []
    sink = object.__new__(sink_cls)
    sink.buffer = Compressor()
    sink.global_queue = queue
    sink.global_par_typ = ParType.THREAD
    sink.increment_jobs_enqueued = lambda: increments.append(True)
    sink.table = make_bigquery_table()
    return sink, queue, increments


@pytest.mark.parametrize(
    "selection,expected",
    [
        ("true", True),
        ("FALSE", False),
        ("orders", True),
        ("customers", False),
        ("customers,orders", True),
        ("orders,!orders", False),
        ('["!orders", "orders"]', True),
    ],
)
def test_selection_matches_accepts_env_and_interactive_strings(selection, expected):
    assert selection_matches(selection, "orders") is expected


@pytest.mark.parametrize(
    "config,expected",
    [
        ({}, False),
        ({"upsert": False}, False),
        ({"upsert": True}, True),
        ({"upsert": "false"}, False),
        ({"upsert": "true"}, True),
        ({"upsert": "orders,!orders"}, False),
        ({"upsert": "customers,orders"}, True),
        ({"upsert": ["customers", "orders"]}, True),
        ({"upsert": ["orders", "!orders"]}, False),
        ({"upsert": ["!orders", "orders"]}, True),
    ],
)
def test_upsert_candidate_selection_uses_last_matching_pattern(config, expected):
    assert make_sink(config)._is_upsert_candidate() is expected


@pytest.mark.parametrize(
    "config,expected",
    [
        ({}, False),
        ({"overwrite": False}, False),
        ({"overwrite": True}, True),
        ({"overwrite": "false"}, False),
        ({"overwrite": "true"}, True),
        ({"overwrite": "orders,!orders"}, False),
        ({"overwrite": "customers,orders"}, True),
        ({"overwrite": ["customers", "orders"]}, True),
        ({"overwrite": ["orders", "!orders"]}, False),
        ({"overwrite": ["!orders", "orders"]}, True),
    ],
)
def test_overwrite_candidate_selection_uses_last_matching_pattern(config, expected):
    assert make_sink(config)._is_overwrite_candidate() is expected


@pytest.mark.parametrize(
    "config,expected",
    [
        ({}, False),
        ({"dedupe_before_upsert": False}, False),
        ({"dedupe_before_upsert": True}, True),
        ({"dedupe_before_upsert": "false"}, False),
        ({"dedupe_before_upsert": "true"}, True),
        ({"dedupe_before_upsert": "orders,!orders"}, False),
        ({"dedupe_before_upsert": "customers,orders"}, True),
        ({"dedupe_before_upsert": ["customers", "orders"]}, True),
        ({"dedupe_before_upsert": ["orders", "!orders"]}, False),
        ({"dedupe_before_upsert": ["!orders", "orders"]}, True),
    ],
)
def test_dedupe_before_upsert_candidate_selection_uses_last_matching_pattern(config, expected):
    assert make_sink(config)._is_dedupe_before_upsert_candidate() is expected


def test_table_name_normalizes_singer_stream_names_for_bigquery():
    sink = make_sink({}, stream_name="Salesforce.Account-Owner")

    assert sink.table_name == "salesforce_account_owner"


def test_table_name_replaces_bigquery_invalid_characters():
    sink = make_sink({}, stream_name="test:specialchars!in?attributes")

    assert sink.table_name == "test_specialchars_in_attributes"


def test_temporary_table_name_template_uses_safe_placeholders(monkeypatch):
    sink = make_sink(
        {"temporary_table_name_template": "tmp-{table_name}-{timestamp}-{uuid}"},
        stream_name="Orders.Stream",
    )
    monkeypatch.setattr(core_time, "strftime", lambda _: "20260705020530")
    monkeypatch.setattr(core_uuid, "uuid4", lambda: SimpleNamespace(hex="abc123"))

    assert sink._temporary_table_name() == "tmp_orders_stream_20260705020530_abc123"


def test_fixed_schema_preprocess_record_moves_sdc_metadata_under_top_level_keys():
    sink = make_sink({})
    record = {
        "id": 1,
        "name": "Ada",
        "_sdc_extracted_at": "2026-07-05T00:00:00Z",
        "_sdc_sequence": 42,
    }

    transformed = sink.preprocess_record(record, {})

    assert transformed == {
        "data": {"id": 1, "name": "Ada"},
        "_sdc_extracted_at": "2026-07-05T00:00:00Z",
        "_sdc_received_at": None,
        "_sdc_batched_at": None,
        "_sdc_deleted_at": None,
        "_sdc_sequence": 42,
        "_sdc_table_version": None,
    }
    assert record == {"id": 1, "name": "Ada"}


def test_fixed_schema_key_properties_are_not_sdk_validation_keys():
    assert make_sink({})._target_key_properties(["id"]) == []


def test_fixed_schema_key_validation_checks_nested_data_dict():
    sink = make_sink({})
    sink._input_key_properties = ["id"]

    sink._singer_validate_message({"data": {"id": 1}})

    with pytest.raises(MissingKeyPropertiesError, match="missing one or more"):
        sink._singer_validate_message({"data": {"other": 1}})


def test_fixed_schema_key_validation_checks_nested_data_json_string():
    sink = make_sink({})
    sink._input_key_properties = ["id"]

    sink._singer_validate_message({"data": '{"id": 1}'})

    with pytest.raises(MissingKeyPropertiesError, match="missing one or more"):
        sink._singer_validate_message({"data": '{"other": 1}'})


def test_denormalized_preprocess_record_applies_table_column_transforms():
    sink = make_denormalized_batch_sink(
        transforms={"snake_case": True, "replace_period_with_underscore": True}
    )

    transformed = sink.preprocess_record(
        {"OrderID": 1, "Nested.Value": {"InnerID": 2}},
        {},
    )

    assert transformed == {"order_id": 1, "nested__value": {"inner_id": 2}}


def test_denormalized_key_properties_apply_column_transforms():
    sink = make_denormalized_batch_sink(
        transforms={"snake_case": True, "replace_period_with_underscore": True}
    )

    keys = sink._transformed_key_properties(["OrderID", "Nested.Value"])

    assert keys == ["order_id", "nested__value"]
    assert sink._target_key_properties(["OrderID", "Nested.Value"]) == [
        "order_id",
        "nested__value",
    ]


def test_create_target_prefers_explicit_clustering_fields():
    calls: dict[str, Any] = {}
    sink = cast(
        Any,
        make_sink(
            {
                "cluster_on_key_properties": True,
                "clustering_fields": ["tenant_id", "updated_at", "id", "region", "ignored"],
            }
        ),
    )
    sink.client = object()
    sink.table = SimpleNamespace(
        create_table=lambda client, apply_transforms, **kwargs: (
            calls.update(
                client=client,
                apply_transforms=apply_transforms,
                kwargs=kwargs,
            )
            or True
        )
    )

    assert sink.create_target(key_properties=["tap_id"]) is True

    assert calls["kwargs"]["table"]["clustering_fields"] == (
        "tenant_id",
        "updated_at",
        "id",
        "region",
    )


@pytest.mark.parametrize(
    ("config", "stream_name", "expected"),
    [
        ({}, "orders", "month"),
        ({"partition_granularity_by_stream": {"orders": "none"}}, "orders", "none"),
        ({"partition_granularity_by_stream": {"order*": "day"}}, "orders", "day"),
        (
            {"partition_granularity_by_stream": {"*": "day", "orders": "none"}},
            "orders",
            "none",
        ),
    ],
)
def test_resolved_layout_uses_default_and_last_matching_stream_override(
    config: dict[str, Any], stream_name: str, expected: str
):
    layout = make_sink(config, stream_name=stream_name).resolved_layout()

    assert layout.partition_granularity == expected
    assert layout.clustering_fields == ("_sdc_batched_at",)


def test_overwrite_ddl_preserves_monthly_partitioning_and_clustering():
    layout = TableLayout("month", None, ("_sdc_batched_at",))
    target = make_bigquery_table(name="orders")
    source = make_bigquery_table(name="orders__tmp")

    ddl = layout.overwrite_ddl(target, source)

    assert "PARTITION BY TIMESTAMP_TRUNC(`_sdc_batched_at`, MONTH)" in ddl
    assert "CLUSTER BY `_sdc_batched_at`" in ddl
    assert ddl.endswith("AS SELECT * FROM `project`.`analytics`.`orders__tmp`")


def test_overwrite_ddl_for_unpartitioned_table_omits_partition_by():
    layout = TableLayout("none", None, ("_sdc_batched_at",))
    ddl = layout.overwrite_ddl(make_bigquery_table(), make_bigquery_table(name="orders__tmp"))

    assert "PARTITION BY" not in ddl
    assert "CLUSTER BY `_sdc_batched_at`" in ddl


def test_monthly_layout_matches_existing_table():
    layout = TableLayout("month", None, ("_sdc_batched_at",))
    existing = bigquery.Table(make_bigquery_table().as_ref())
    existing.time_partitioning = bigquery.table.TimePartitioning(
        type_=bigquery.table.TimePartitioningType.MONTH,
        field="_sdc_batched_at",
    )
    existing.clustering_fields = ("_sdc_batched_at",)

    assert layout.matches_table(existing)


def test_incompatible_existing_layout_fails_before_overwrite_staging():
    sink = make_sink({"partition_granularity": "none"})
    sink._key_properties = []
    sink.overwrite_target = make_bigquery_table()
    existing = bigquery.Table(sink.overwrite_target.as_ref())
    existing.time_partitioning = bigquery.table.TimePartitioning(
        type_=bigquery.table.TimePartitioningType.MONTH,
        field="_sdc_batched_at",
    )
    existing.clustering_fields = ("_sdc_batched_at",)
    sink._get_bigquery_client = lambda: SimpleNamespace(get_table=lambda _: existing)

    with pytest.raises(RuntimeError, match="explicit table migration"):
        sink._assert_overwrite_layout_compatible()


@pytest.mark.parametrize(
    ("config", "key_properties", "expected"),
    [
        ({"clustering_fields": []}, None, ()),
        ({"clustering_fields": []}, ["id"], ()),
        ({"clustering_fields": [], "cluster_on_key_properties": True}, ["id"], ()),
        ({"clustering_fields": ["tenant_id"]}, None, ("tenant_id",)),
        ({"clustering_fields_by_stream": {"orders": []}}, None, ()),
        (
            {
                "clustering_fields": ["tenant_id"],
                "clustering_fields_by_stream": {"*": [], "orders": ["updated_at"]},
            },
            None,
            ("updated_at",),
        ),
        (
            {"clustering_fields_by_stream": {"orders": ["a", "b", "c", "d", "e"]}},
            None,
            ("a", "b", "c", "d"),
        ),
    ],
)
def test_resolved_layout_clustering_disable_and_stream_overrides(
    config: dict[str, Any], key_properties: list[str] | None, expected: tuple[str, ...]
):
    layout = make_sink(config).resolved_layout(key_properties)

    assert layout.clustering_fields == expected


def test_resolved_layout_defaults_to_sdc_batched_at_clustering():
    layout = make_sink({}).resolved_layout()

    assert layout.clustering_fields == ("_sdc_batched_at",)


def test_overwrite_ddl_omits_cluster_by_when_clustering_disabled():
    ddl = TableLayout("none", None, ()).overwrite_ddl(
        make_bigquery_table(), make_bigquery_table(name="orders__tmp")
    )

    assert "PARTITION BY" not in ddl
    assert "CLUSTER BY" not in ddl


def test_matches_table_respects_disabled_clustering():
    layout = TableLayout("none", None, ())
    unclustered = bigquery.Table(make_bigquery_table().as_ref())
    assert layout.matches_table(unclustered)

    clustered = bigquery.Table(make_bigquery_table().as_ref())
    clustered.clustering_fields = ("_sdc_batched_at",)
    assert not layout.matches_table(clustered)


def test_batch_job_process_batch_enqueues_compressed_json_job():
    sink, queue, increments = prepare_buffered_sink(BigQueryBatchJobSink)
    sink._config = {}

    sink.process_record({"id": Decimal("1"), "amount": Decimal("12.5")}, {})
    sink.process_batch({})

    [job] = queue.items
    assert gzip.decompress(bytes(job.data)) == b'{"id":1,"amount":12.5}\n'
    assert job.table == sink.table.as_ref()
    assert job.config["write_disposition"] == bigquery.WriteDisposition.WRITE_APPEND
    assert increments == [True]


def test_denormalized_batch_job_config_allows_field_addition():
    sink = object.__new__(BigQueryBatchJobDenormalizedSink)
    sink.table = make_bigquery_table(ingestion_strategy=IngestionStrategy.DENORMALIZED)

    config = sink.job_config

    assert config["schema_update_options"] == [bigquery.SchemaUpdateOption.ALLOW_FIELD_ADDITION]
    assert config["ignore_unknown_values"] is True
    assert sink.evolve_schema() is None


def test_batch_job_worker_factory_composes_executor_class():
    worker_cls = BigQueryBatchJobSink.worker_cls_factory(Process, {})

    assert issubclass(worker_cls, BatchJobWorker)
    assert issubclass(worker_cls, Process)


def test_streaming_insert_preprocess_serializes_fixed_schema_data_as_json():
    sink = object.__new__(BigQueryStreamingInsertSink)
    sink._config = {}
    record = {"id": Decimal("1"), "amount": Decimal("12.5"), "_sdc_sequence": 7}

    transformed = sink.preprocess_record(record, {})

    assert transformed["data"] == '{"id":1,"amount":12.5}'
    assert transformed["_sdc_sequence"] == 7


def test_streaming_insert_process_batch_enqueues_copied_records():
    queue = FakeJobQueue()
    increments: list[bool] = []
    sink = object.__new__(BigQueryStreamingInsertSink)
    sink._config = {"batch_size": 10_000}
    sink.records_to_drain = []
    sink.global_queue = queue
    sink.increment_jobs_enqueued = lambda: increments.append(True)
    sink.table = make_bigquery_table()

    assert sink.max_size == 500
    sink.process_record({"id": Decimal("1")}, {})
    sink.process_batch({})

    [job] = queue.items
    assert job.table == sink.table.as_ref()
    assert job.records == [{"id": 1}]
    assert sink.records_to_drain == []
    assert increments == [True]


def test_gcs_staging_process_batch_enqueues_compressed_upload_job():
    sink, queue, increments = prepare_buffered_sink(BigQueryGcsStagingSink)
    notifier = SimpleNamespace()
    sink.bucket_name = "bucket"
    sink.gcs_notifier = notifier

    sink.process_record({"id": Decimal("1")}, {})
    sink.process_batch({"batch_id": "batch-1"})

    [job] = queue.items
    assert gzip.decompress(bytes(job.buffer)) == b'{"id":1}\n'
    assert job.batch_id == "batch-1"
    assert job.table == "orders"
    assert job.dataset == "analytics"
    assert job.bucket == "bucket"
    assert job.gcs_notifier is notifier
    assert increments == [True]


def test_gcs_staging_clean_up_loads_notified_uris(monkeypatch):
    client = FakeBigQueryUriClient()
    cleaned: list[bool] = []
    monkeypatch.setattr(
        "target_bigquery.gcs_stage.bigquery_client_factory",
        lambda credentials: client,
    )
    monkeypatch.setattr(
        "target_bigquery.gcs_stage.BaseBigQuerySink.clean_up",
        lambda self: cleaned.append(True),
    )
    sink = object.__new__(BigQueryGcsStagingSink)
    sink.gcs_notification = FakeNotification("gs://bucket/path/a.jsonl.gz")
    sink.uris = []
    sink._load_job_id = None
    sink.logger = FakeLogger()
    sink._credentials = object()
    sink._config = {"timeout": 123}
    sink.table = make_bigquery_table()

    sink.clean_up()

    [call] = client.calls
    assert call["uris"] == ["gs://bucket/path/a.jsonl.gz"]
    assert call["table_ref"] == sink.table.as_ref()
    assert call["timeout"] == 123
    assert call["job_config"].write_disposition == bigquery.WriteDisposition.WRITE_APPEND
    assert cleaned == [True]
    assert ("Data loaded successfully", ()) in sink.logger.messages


def test_gcs_staging_bucket_helpers_protect_location(monkeypatch):
    sink = object.__new__(BigQueryGcsStagingSink)
    sink._config = {"location": "US", "storage_class": "NEARLINE"}
    sink.bucket_name = "bucket"
    sink.client = FakeExistingBucketClient("EU")

    with pytest.raises(Exception, match="Location of existing GCS bucket"):
        sink.create_bucket_if_not_exists()

    sink.client = object()
    bucket = sink.as_bucket(location="EU", storage_class="COLDLINE")
    assert bucket.name == "bucket"
    assert bucket.storage_class == "COLDLINE"

    slept: list[int] = []
    sink._gcs_bucket = SimpleNamespace(location="US")
    monkeypatch.setattr(
        "target_bigquery.gcs_stage.time.sleep", lambda seconds: slept.append(seconds)
    )

    assert sink.create_bucket_if_not_exists() is sink._gcs_bucket
    assert slept == [5]


def test_denormalized_gcs_staging_config_allows_field_addition():
    sink = object.__new__(BigQueryGcsStagingDenormalizedSink)
    sink.table = make_bigquery_table(ingestion_strategy=IngestionStrategy.DENORMALIZED)

    config = sink.job_config

    assert config["schema_update_options"] == [bigquery.SchemaUpdateOption.ALLOW_FIELD_ADDITION]
    assert config["ignore_unknown_values"] is True
    assert sink.evolve_schema() is None


def test_streaming_insert_records_are_normalized_to_json_compatible_values():
    record = {
        "id": Decimal("1"),
        "amount": Decimal("12.34"),
        "items": [{"quantity": Decimal("2")}],
    }

    assert make_json_compatible(record) == {
        "id": 1,
        "amount": 12.34,
        "items": [{"quantity": 2}],
    }


def test_denormalized_update_schema_uses_bigquery_client_for_gcs_stage_sinks():
    sink = object.__new__(BigQueryBatchJobDenormalizedSink)
    sink.table = BigQueryTable(
        name="orders",
        dataset="analytics",
        project="project",
        jsonschema={
            "type": "object",
            "properties": {
                "Existing": {"type": ["string", "null"]},
                "NewField": {"type": ["integer", "null"]},
            },
        },
        ingestion_strategy=IngestionStrategy.DENORMALIZED,
        transforms={"snake_case": True},
    )
    existing_table = bigquery.Table(
        sink.table.as_ref(),
        schema=[bigquery.SchemaField("existing", "STRING")],
    )
    client = FakeBigQueryClient(existing_table)
    sink._get_bigquery_client = lambda: client
    sink.client = SimpleNamespace()

    sink.update_schema()

    assert [field.name for field in existing_table.schema] == ["existing", "new_field"]
    assert client.updated == [(existing_table, ["schema"])]


def test_merge_table_uses_shared_columns_and_does_not_update_keys():
    sink = make_merge_sink(
        {
            "id": {"type": ["integer", "null"]},
            "value": {"type": ["string", "null"]},
            "source_only": {"type": ["string", "null"]},
        }
    )
    merge_target = cast(BigQueryTable, sink.merge_target)
    target_table = bigquery.Table(
        merge_target.as_ref(),
        schema=[
            bigquery.SchemaField("id", "INTEGER"),
            bigquery.SchemaField("value", "STRING"),
            bigquery.SchemaField("target_only", "STRING"),
        ],
    )
    client = FakeBigQueryClient(target_table)

    sink.merge_table(cast(Any, client))

    sql = client.queries[0]
    assert "target.`id` = source.`id`" in sql
    assert "UPDATE SET target.`value` = source.`value`" in sql
    assert "UPDATE SET target.`id`" not in sql
    assert "INSERT (`id`, `value`)" in sql
    assert "source_only" not in sql
    assert "target_only" not in sql
    assert client.query_timeouts == [600]
    assert client.jobs[0].result_timeouts == [600]


def test_merge_table_uses_configured_query_timeout():
    sink = make_merge_sink(
        {
            "id": {"type": ["integer", "null"]},
            "value": {"type": ["string", "null"]},
        }
    )
    sink._config["timeout"] = 123
    merge_target = cast(BigQueryTable, sink.merge_target)
    target_table = bigquery.Table(
        merge_target.as_ref(),
        schema=[
            bigquery.SchemaField("id", "INTEGER"),
            bigquery.SchemaField("value", "STRING"),
        ],
    )
    client = FakeBigQueryClient(target_table)

    sink.merge_table(cast(Any, client))

    assert client.query_timeouts == [123]
    assert client.jobs[0].result_timeouts == [123]


def test_merge_table_omits_matched_clause_when_only_keys_are_shared():
    sink = make_merge_sink({"id": {"type": ["integer", "null"]}})
    merge_target = cast(BigQueryTable, sink.merge_target)
    target_table = bigquery.Table(
        merge_target.as_ref(),
        schema=[bigquery.SchemaField("id", "INTEGER")],
    )
    client = FakeBigQueryClient(target_table)

    sink.merge_table(cast(Any, client))

    assert "WHEN MATCHED" not in client.queries[0]


def test_gcs_bucket_creation_handles_missing_bucket():
    sink = object.__new__(BigQueryGcsStagingSink)
    sink._config = {"location": "US"}
    sink.bucket_name = "target-bigquery-test"
    sink.client = FakeStorageClient()
    bucket = SimpleNamespace(name=sink.bucket_name, location="US")
    sink.as_bucket = lambda: bucket

    created = sink.create_bucket_if_not_exists()

    assert created is bucket
    assert sink.client.created == [(bucket, "US")]


def test_fixed_strategy_resolves_to_default_schema():
    table = BigQueryTable(
        name="events",
        dataset="analytics",
        project="project",
        jsonschema={"type": "object", "properties": {"id": {"type": "integer"}}},
        ingestion_strategy=IngestionStrategy.FIXED,
    )

    assert table.get_resolved_schema() == DEFAULT_SCHEMA


def test_denormalized_strategy_resolves_translated_schema_with_transforms():
    table = BigQueryTable(
        name="events",
        dataset="analytics",
        project="project",
        jsonschema={"type": "object", "properties": {"EventID": {"type": "integer"}}},
        ingestion_strategy=IngestionStrategy.DENORMALIZED,
        transforms={"snake_case": True},
    )

    schema = table.get_resolved_schema(apply_transforms=True)

    assert [field.name for field in schema] == ["event_id"]
    assert [field.field_type for field in schema] == ["INTEGER"]


def test_unknown_ingestion_strategy_is_rejected():
    table = BigQueryTable(
        name="events",
        dataset="analytics",
        project="project",
        jsonschema={},
        ingestion_strategy=cast(IngestionStrategy, "not-real"),
    )

    with pytest.raises(ValueError, match="Invalid ingestion strategy: not-real"):
        table.get_resolved_schema()


def test_schema_resolver_version_string_matches_wire_value():
    assert str(SchemaResolverVersion.V1) == "1"
    assert str(SchemaResolverVersion.V2) == "2"


@pytest.mark.parametrize("existing_kind", ["unpartitioned", "range", "expiration", "clustering"])
def test_overwrite_constructor_rejects_layout_before_any_mutation(monkeypatch, existing_kind):
    from unittest.mock import Mock

    from target_bigquery.target import TargetBigQuery

    existing = bigquery.Table("project.analytics.orders")
    existing.time_partitioning = bigquery.TimePartitioning(type_="MONTH", field="_sdc_batched_at")
    existing.clustering_fields = ["_sdc_batched_at"]
    if existing_kind == "unpartitioned":
        existing.time_partitioning = None
    elif existing_kind == "range":
        existing.time_partitioning = None
        existing.range_partitioning = bigquery.RangePartitioning(
            field="id", range_=bigquery.PartitionRange(start=0, end=100, interval=10)
        )
    elif existing_kind == "expiration":
        existing.time_partitioning = bigquery.TimePartitioning(
            type_="MONTH", field="_sdc_batched_at", expiration_ms=86400000
        )
    else:
        existing.clustering_fields = ["id"]
    client = SimpleNamespace(get_table=lambda _: existing)
    monkeypatch.setattr("target_bigquery.core.bigquery_client_factory", lambda _: client)
    monkeypatch.setattr(BaseBigQuerySink, "_get_bigquery_client", lambda _: client)
    create = Mock()
    update = Mock()
    stage = Mock()
    monkeypatch.setattr(BaseBigQuerySink, "create_target", create)
    monkeypatch.setattr(BigQueryBatchJobDenormalizedSink, "update_schema", update)
    monkeypatch.setattr(BaseBigQuerySink, "_create_overwrite_table", stage)
    target = TargetBigQuery(
        config={"project": "project", "dataset": "analytics", "overwrite": True}
    )
    with pytest.raises(RuntimeError, match="explicit table migration"):
        BigQueryBatchJobDenormalizedSink(
            target, "orders", {"type": "object", "properties": {"id": {"type": "integer"}}}, []
        )
    create.assert_not_called()
    update.assert_not_called()
    stage.assert_not_called()


def test_unpartitioned_layout_rejects_range_partitioning():
    existing = bigquery.Table("project.analytics.orders")
    existing.range_partitioning = bigquery.RangePartitioning(
        field="id", range_=bigquery.PartitionRange(start=0, end=100, interval=10)
    )
    assert not TableLayout("none", None, ()).matches_table(existing)


def test_two_overwrite_cleanup_cycles_submit_layout_ddl_and_restore_destination(monkeypatch):
    from singer_sdk.sinks import BatchSink

    monkeypatch.setattr(BatchSink, "clean_up", lambda _: None)
    destination = make_bigquery_table()
    client = FakeBigQueryClient(bigquery.Table(destination.as_ref()))
    for run in range(2):
        sink = make_sink({"partition_granularity": "month", "partition_expiration_days": 7})
        sink._key_properties = []
        sink.merge_target = None
        sink.overwrite_target = destination
        sink.table = make_bigquery_table(name=f"orders__run{run}")
        sink._get_bigquery_client = lambda: client
        sink.clean_up()
        assert sink.table is destination
        assert sink.overwrite_target is None
        assert client.queries[run] == (
            "CREATE OR REPLACE TABLE `project`.`analytics`.`orders`\n"
            "PARTITION BY TIMESTAMP_TRUNC(`_sdc_batched_at`, MONTH)\n"
            "CLUSTER BY `_sdc_batched_at`\n"
            "OPTIONS(partition_expiration_days=7)\n"
            f"AS SELECT * FROM `project`.`analytics`.`orders__run{run}`; "
            f"DROP TABLE IF EXISTS `project`.`analytics`.`orders__run{run}`;"
        )
    assert len(client.queries) == 2
    assert client.query_timeouts == [600, 600]
    assert [job.result_timeouts for job in client.jobs] == [[600], [600]]


@pytest.mark.parametrize("missing", [False, True])
def test_overwrite_constructor_accepts_matching_or_new_destination(monkeypatch, missing):
    from unittest.mock import Mock

    from target_bigquery.target import TargetBigQuery

    existing = bigquery.Table("project.analytics.orders")
    existing.time_partitioning = bigquery.TimePartitioning(type_="MONTH", field="_sdc_batched_at")
    existing.clustering_fields = ["_sdc_batched_at"]
    get_table = Mock(side_effect=NotFound("missing")) if missing else Mock(return_value=existing)
    client = SimpleNamespace(get_table=get_table)
    monkeypatch.setattr("target_bigquery.core.bigquery_client_factory", lambda _: client)
    monkeypatch.setattr(BaseBigQuerySink, "_get_bigquery_client", lambda _: client)
    create = Mock(return_value=missing)
    update = Mock()
    stage = Mock()
    monkeypatch.setattr(BaseBigQuerySink, "create_target", create)
    monkeypatch.setattr(BigQueryBatchJobDenormalizedSink, "update_schema", update)
    monkeypatch.setattr(BaseBigQuerySink, "_create_overwrite_table", stage)
    target = TargetBigQuery(
        config={"project": "project", "dataset": "analytics", "overwrite": True}
    )
    sink = BigQueryBatchJobDenormalizedSink(
        target, "orders", {"type": "object", "properties": {"id": {"type": "integer"}}}, []
    )
    assert sink.overwrite_target is not None
    create.assert_called_once()
    assert update.call_count == (0 if missing else 1)
    stage.assert_called_once()


@pytest.fixture
def staging_template_constructor(monkeypatch):
    """Exercise real staging selection with cloud operations replaced by sentinels."""
    from unittest.mock import Mock

    from target_bigquery.target import TargetBigQuery

    client = SimpleNamespace(get_table=Mock(side_effect=NotFound("missing")))
    monkeypatch.setattr("target_bigquery.core.bigquery_client_factory", lambda _: client)
    create = Mock(return_value=True)
    update = Mock()
    stage = Mock()
    monkeypatch.setattr(BaseBigQuerySink, "create_target", create)
    monkeypatch.setattr(BaseBigQuerySink, "_create_overwrite_table", stage)

    def construct(method, strategy, template=None):
        config = {
            "project": "project",
            "dataset": "analytics",
            "credentials_json": "{}",
            "method": method,
            "denormalized": True,
            "upsert": strategy == "upsert",
            "overwrite": strategy == "overwrite",
        }
        if template is not None:
            config["temporary_table_name_template"] = template
        target = TargetBigQuery(config=config)
        sink_class = target.get_sink_class()
        monkeypatch.setattr(sink_class, "update_schema", update)
        sink = object.__new__(sink_class)
        BaseBigQuerySink.__init__(
            sink,
            target,
            "orders",
            {"type": "object", "properties": {"id": {"type": "integer"}}},
            ["id"],
        )
        return sink

    return construct, create, update, stage


@pytest.mark.parametrize("method", ["storage_write_api", "streaming_insert"])
@pytest.mark.parametrize("strategy", ["upsert", "overwrite"])
@pytest.mark.parametrize(
    "template",
    [
        "static_stage",
        "{table_name}__{timestamp}",
        "stage_{{uuid}}",
        "stage_{uuid:.8}",
        "stage_{uuid[0]}",
        "stage_{uuid!s}",
    ],
)
def test_streaming_staging_rejects_reusable_templates_before_mutation(
    staging_template_constructor, method, strategy, template
):
    construct, create, update, stage = staging_template_constructor
    with pytest.raises(ValueError, match=r"unmodified \{uuid\}"):
        construct(method, strategy, template)
    create.assert_not_called()
    update.assert_not_called()
    stage.assert_not_called()


@pytest.mark.parametrize("method", ["storage_write_api", "streaming_insert"])
def test_streaming_append_does_not_validate_unused_staging_template(
    staging_template_constructor, method
):
    construct, create, _, stage = staging_template_constructor
    sink = construct(method, "append", "static_stage")
    assert sink.merge_target is sink.overwrite_target is None
    create.assert_called_once()
    stage.assert_not_called()


@pytest.mark.parametrize("method", ["storage_write_api", "streaming_insert"])
@pytest.mark.parametrize("strategy", ["upsert", "overwrite"])
@pytest.mark.parametrize("template", [None, "custom_{table_name}_{uuid}"])
def test_streaming_staging_accepts_default_and_full_uuid_templates(
    staging_template_constructor, method, strategy, template
):
    construct, create, _, stage = staging_template_constructor
    sink = construct(method, strategy, template)
    assert (sink.merge_target is not None) == (strategy == "upsert")
    assert (sink.overwrite_target is not None) == (strategy == "overwrite")
    create.assert_called_once()
    stage.assert_called_once()


@pytest.mark.parametrize("method", ["batch_job", "gcs_stage"])
def test_load_job_staging_keeps_custom_template_compatibility(staging_template_constructor, method):
    construct, create, _, stage = staging_template_constructor
    construct(method, "overwrite", "static_stage")
    create.assert_called_once()
    stage.assert_called_once()


@pytest.mark.parametrize("method", ["storage_write_api", "streaming_insert"])
def test_default_staging_rotations_generate_new_full_uuid_names(monkeypatch, method):
    sink = make_sink({"method": method})
    sink.table_opts = {
        "project": "project",
        "dataset": "analytics",
        "jsonschema": {"type": "object", "properties": {}},
        "ingestion_strategy": IngestionStrategy.FIXED,
    }
    sink._get_bigquery_client = lambda: None
    identifiers = [character * 32 for character in "abc"]
    generated = iter(identifiers)
    monkeypatch.setattr(core_uuid, "uuid4", lambda: SimpleNamespace(hex=next(generated)))
    monkeypatch.setattr(core_time, "strftime", lambda _: "20261117000000")
    monkeypatch.setattr(core_time, "sleep", lambda _: None)
    # The stub client is None: report the new table as visible instead of polling it.
    monkeypatch.setattr(
        "target_bigquery.core.wait_until_table_is_visible", lambda *args, **kwargs: True
    )
    created = []
    monkeypatch.setattr(
        BigQueryTable, "create_table", lambda instance, *args, **kwargs: created.append(instance.name)
    )
    sink._validate_staging_template()
    for _ in identifiers:
        sink._create_overwrite_table()
    assert created == [f"orders__20261117000000__{identifier}" for identifier in identifiers]
    assert len(set(created)) == 3


def make_dedupe_merge_sql(dedupe_before_upsert, properties=None):
    sink = make_merge_sink(
        properties
        or {
            "id": {"type": ["integer", "null"]},
            "value": {"type": ["string", "null"]},
            "_sdc_extracted_at": {"type": ["string", "null"], "format": "date-time"},
            "_sdc_received_at": {"type": ["string", "null"], "format": "date-time"},
        }
    )
    sink._config["dedupe_before_upsert"] = dedupe_before_upsert
    merge_target = cast(BigQueryTable, sink.merge_target)
    target_table = bigquery.Table(
        merge_target.as_ref(),
        schema=[bigquery.SchemaField("id", "INTEGER"), bigquery.SchemaField("value", "STRING")],
    )
    client = FakeBigQueryClient(target_table)
    sink.merge_table(cast(Any, client))
    return client.queries[0]


def test_merge_table_dedupes_staged_rows_in_the_merge_source():
    sql = make_dedupe_merge_sql(True)

    assert (
        "USING (SELECT * FROM `project`.`analytics`.`orders__tmp` WHERE TRUE QUALIFY ROW_NUMBER()"
        " OVER (PARTITION BY `id` ORDER BY `_sdc_extracted_at` DESC NULLS LAST,"
        " `_sdc_received_at` DESC NULLS LAST) = 1)"
        " AS source ON " in sql
    )
    assert "TEMP TABLE" not in sql
    assert sql.rstrip().endswith("DROP TABLE IF EXISTS `project`.`analytics`.`orders__tmp`;")


def test_merge_table_reads_the_staging_table_without_dedupe():
    sql = make_dedupe_merge_sql(False)

    assert "USING `project.analytics.orders__tmp` AS source ON " in sql
    assert "ROW_NUMBER" not in sql


def test_merge_table_dedupes_staged_rows_without_metadata_columns():
    sql = make_dedupe_merge_sql(
        True, {"id": {"type": ["integer", "null"]}, "value": {"type": ["string", "null"]}}
    )

    assert "QUALIFY ROW_NUMBER() OVER (PARTITION BY `id`) = 1)" in sql


def test_wait_until_table_is_visible_polls_until_the_table_appears(monkeypatch):
    from google.api_core.exceptions import NotFound

    from target_bigquery.core import wait_until_table_is_visible

    lookups = []

    def get_table(table_ref, *, retry, timeout):
        lookups.append((table_ref, retry))
        if len(lookups) < 3:
            raise NotFound("not visible yet")

    pauses = []
    monkeypatch.setattr(core_time, "sleep", pauses.append)
    client = SimpleNamespace(get_table=get_table)
    assert wait_until_table_is_visible(client, "p.d.t", timeout=5.0, interval=0.2)
    assert lookups == [("p.d.t", None)] * 3
    assert pauses == [0.2, 0.2]


def test_wait_until_table_is_visible_gives_up_after_the_timeout(monkeypatch):
    from google.api_core.exceptions import NotFound

    from target_bigquery.core import wait_until_table_is_visible

    def get_table(table_ref, **kwargs):
        raise NotFound("never visible")

    monkeypatch.setattr(core_time, "sleep", lambda _: pytest.fail("slept past the deadline"))
    assert not wait_until_table_is_visible(SimpleNamespace(get_table=get_table), "p.d.t", timeout=0)


class FakeClock:
    """``time.monotonic`` and ``time.sleep`` for ``target_bigquery.core``, on a clock the test moves."""

    def __init__(self):
        self.now = 0.0
        self.pauses = []

    def monotonic(self):
        return self.now

    def sleep(self, seconds):
        self.pauses.append(seconds)
        self.now += seconds


@pytest.fixture
def fake_clock(monkeypatch):
    clock = FakeClock()
    monkeypatch.setattr("target_bigquery.core.time", clock)
    return clock


def test_wait_until_table_is_visible_gives_each_lookup_only_the_time_left(fake_clock):
    import requests
    from google.api_core.exceptions import NotFound

    from target_bigquery.core import wait_until_table_is_visible

    budgets = []

    def get_table(table_ref, *, retry, timeout):
        assert retry is None
        budgets.append(timeout)
        if len(budgets) == 1:
            fake_clock.now += 3.0  # a slow lookup that still answers in time
            raise NotFound("not visible yet")
        fake_clock.now += timeout  # the next lookup runs until its request timeout
        raise requests.exceptions.ReadTimeout("read timed out")

    client = SimpleNamespace(get_table=get_table)
    assert not wait_until_table_is_visible(client, "p.d.t", timeout=5.0, interval=0.2)
    assert budgets == pytest.approx([5.0, 1.8])
    assert fake_clock.now == pytest.approx(5.0)


def test_wait_until_table_is_visible_gives_a_late_retry_only_the_time_left(fake_clock):
    """A transient error near the deadline leaves the retry only what is left of the 5 s."""
    import requests
    from google.api_core.exceptions import ServiceUnavailable

    from target_bigquery.core import wait_until_table_is_visible

    budgets = []

    def get_table(table_ref, *, retry, timeout):
        assert retry is None
        budgets.append(timeout)
        if len(budgets) == 1:
            fake_clock.now += 4.6
            raise ServiceUnavailable("backend busy")
        # The retry would succeed after 0.35 s, which is more than it was given.
        if timeout < 0.35:
            fake_clock.now += timeout
            raise requests.exceptions.ReadTimeout("read timed out")
        fake_clock.now += 0.35

    client = SimpleNamespace(get_table=get_table)
    assert not wait_until_table_is_visible(client, "p.d.t", timeout=5.0, interval=0.2)
    assert budgets == pytest.approx([5.0, 0.2])
    assert fake_clock.now == pytest.approx(5.0)


def _transient_errors():
    import requests
    from google.api_core.exceptions import BadGateway, Forbidden, ServiceUnavailable

    return [
        ServiceUnavailable("backend busy"),
        BadGateway("bad gateway"),
        Forbidden("quota", errors=[{"reason": "rateLimitExceeded"}]),
        requests.exceptions.ConnectionError("connection reset"),
    ]


@pytest.mark.parametrize("error", _transient_errors(), ids=lambda e: type(e).__name__)
def test_wait_until_table_is_visible_retries_transient_errors_itself(fake_clock, error):
    from target_bigquery.core import wait_until_table_is_visible

    calls = []

    def get_table(table_ref, *, retry, timeout):
        calls.append(retry)
        if len(calls) < 3:
            raise error

    client = SimpleNamespace(get_table=get_table)
    assert wait_until_table_is_visible(client, "p.d.t", timeout=5.0, interval=0.2)
    assert calls == [None, None, None]
    assert fake_clock.pauses == [0.2, 0.2]


def test_wait_until_table_is_visible_stops_retrying_transient_errors_at_the_deadline(fake_clock):
    from google.api_core.exceptions import ServiceUnavailable

    from target_bigquery.core import wait_until_table_is_visible

    budgets = []

    def get_table(table_ref, *, retry, timeout):
        budgets.append(timeout)
        fake_clock.now += 0.3
        raise ServiceUnavailable("backend busy")

    client = SimpleNamespace(get_table=get_table)
    assert not wait_until_table_is_visible(client, "p.d.t", timeout=5.0, interval=0.2)
    assert budgets == pytest.approx([5.0 - 0.5 * i for i in range(10)])
    assert fake_clock.now == pytest.approx(5.0)


@pytest.mark.parametrize(
    "errors", [(), [{"reason": "accessDenied"}]], ids=["no-reason", "accessDenied"]
)
def test_wait_until_table_is_visible_propagates_permission_errors(fake_clock, errors):
    from google.api_core.exceptions import Forbidden

    from target_bigquery.core import wait_until_table_is_visible

    def get_table(table_ref, *, retry, timeout):
        raise Forbidden("missing bigquery.tables.get", errors=errors)

    with pytest.raises(Forbidden):
        wait_until_table_is_visible(SimpleNamespace(get_table=get_table), "p.d.t", timeout=5.0)
    assert fake_clock.pauses == []
