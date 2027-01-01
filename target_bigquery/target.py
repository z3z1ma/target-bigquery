# Copyright (c) 2023 Alex Butler
#
# Permission is hereby granted, free of charge, to any person obtaining a copy of this
# software and associated documentation files (the "Software"), to deal in the Software
# without restriction, including without limitation the rights to use, copy, modify, merge,
# publish, distribute, sublicense, and/or sell copies of the Software, and to permit persons
# to whom the Software is furnished to do so, subject to the following conditions:
#
# The above copyright notice and this permission notice shall be included in all copies or
# substantial portions of the Software.
"""BigQuery target class."""

from __future__ import annotations

import copy
import multiprocessing as mp
import multiprocessing.dummy as mp_dummy
import os
import time
import uuid
from collections import deque
from collections.abc import Callable, Iterator, Sequence
from contextlib import contextmanager, suppress
from importlib import metadata
from queue import Full
from types import FrameType
from typing import (
    IO,
    Any,
    cast,
)

from singer_sdk import Sink
from singer_sdk import typing as th
from singer_sdk.helpers._classproperty import classproperty
from singer_sdk.target_base import Target

from target_bigquery.batch_job import (
    BigQueryBatchJobDenormalizedSink,
    BigQueryBatchJobSink,
)
from target_bigquery.core import (
    FALSE_STRINGS,
    TRUE_STRINGS,
    BaseBigQuerySink,
    BaseWorker,
    BigQueryCredentials,
    ParType,
)
from target_bigquery.gcs_stage import (
    BigQueryGcsStagingDenormalizedSink,
    BigQueryGcsStagingSink,
)
from target_bigquery.process_errors import ErrorReceiver
from target_bigquery.process_queue import ProcessJobQueue
from target_bigquery.storage_write import (
    MAX_THREAD_WORKERS,
    BigQueryStorageWriteDenormalizedSink,
    BigQueryStorageWriteSink,
)
from target_bigquery.streaming_insert import (
    BigQueryStreamingInsertDenormalizedSink,
    BigQueryStreamingInsertSink,
)
from target_bigquery.watchdog import (
    DEFAULT_STALL_WARNING_SECONDS,
    StallWatchdog,
    WorkSnapshot,
    stall_warning_seconds,
)

# Defaults for target worker pool parameters
MAX_WORKERS = 15
"""Maximum number of workers to spawn."""
MAX_JOBS_QUEUED = 30
"""Maximum number of jobs placed in the global queue to avoid memory overload."""
WORKER_CAPACITY_FACTOR = 5
"""Jobs enqueued must exceed the number of active workers times this number."""
WORKER_CREATION_MIN_INTERVAL = 5
"""Minimum time between worker creation attempts."""


class TargetBigQuery(Target):
    """Target for BigQuery."""

    _MAX_RECORD_AGE_IN_MINUTES = 5.0
    # Progress the main thread publishes for the stall watchdog, which only reads it.
    _jobs_acknowledged = 0
    """Job acknowledgements the main thread has read so far."""
    _hooks_finished = 0
    """Pre-state and clean-up sink hooks finished so far."""
    _waits_started = 0
    """Waits the main thread has started so far, which numbers each wait."""
    _wait: tuple[int, str] | None = None
    """The wait the main thread is in, as its number and what it waits for, if any."""
    _watchdog: StallWatchdog | None = None

    name = "target-bigquery"
    package_name = "z3-target-bigquery"
    config_jsonschema = th.PropertiesList(
        th.Property(
            "credentials_path",
            th.StringType,
            description="The path to a gcp credentials json file.",
        ),
        th.Property(
            "credentials_json",
            th.StringType,
            description="A JSON string of your service account JSON file.",
        ),
        th.Property(
            "project",
            th.StringType,
            description="The target GCP project to materialize data into.",
            required=True,
        ),
        th.Property(
            "dataset",
            th.StringType,
            description="The target dataset to materialize data into.",
            required=True,
        ),
        th.Property(
            "location",
            th.StringType,
            description="The target dataset/bucket location to materialize data into.",
            default="US",
        ),
        th.Property(
            "batch_size",
            th.IntegerType,
            description="The maximum number of rows to send in a single batch or commit.",
            default=500,
        ),
        th.Property(
            "fail_fast",
            th.BooleanType,
            description="Fail the entire load job if any row fails to insert.",
            default=True,
        ),
        th.Property(
            "timeout",
            th.IntegerType,
            description="Timeout in seconds for batch_job/gcs_stage LoadJobs, streaming_insert requests, query submission/result waits (views, MERGE, overwrite), and each Storage Write stream creation/append completion/finalize/commit wait. Query timeouts must be positive integers. Storage Write creation/finalize/commit SDK retries are disabled; creation retains three target setup attempts; other SDK retries can exceed this value. It does not cancel remote operations or impose a whole-process deadline.",
            default=600,
        ),
        th.Property(
            "denormalized",
            th.BooleanType,
            description=(
                "Determines whether to denormalize the data before writing to BigQuery. A false"
                " value will write data using a fixed JSON column based schema, while a true value"
                " will write data using a dynamic schema derived from the tap."
            ),
            default=False,
        ),
        th.Property(
            "method",
            th.CustomType(
                {
                    "type": "string",
                    "enum": [
                        "storage_write_api",
                        "batch_job",
                        "gcs_stage",
                        "streaming_insert",
                    ],
                }
            ),
            description="The method to use for writing to BigQuery.",
            default="storage_write_api",
            required=True,
        ),
        th.Property(
            "generate_view",
            th.BooleanType,
            description=(
                "Determines whether to generate a view based on the SCHEMA message parsed from the"
                " tap. Only valid if denormalized=false meaning you are using the fixed JSON column"
                " based schema."
            ),
            default=False,
        ),
        th.Property(
            "timestamp_format",
            th.StringType,
            description=(
                "Optional BigQuery PARSE_TIMESTAMP format string used for generated timestamp"
                " view columns when generate_view=true."
            ),
        ),
        th.Property(
            "bucket",
            th.StringType,
            description="The GCS bucket to use for staging data. Only used if method is gcs_stage.",
        ),
        th.Property(
            "partition_granularity",
            th.CustomType(
                {
                    "type": "string",
                    "enum": [
                        "none",
                        "year",
                        "month",
                        "day",
                        "hour",
                    ],
                }
            ),
            default="month",
            description="The granularity of the partitioning strategy. Defaults to month.",
        ),
        th.Property(
            "partition_granularity_by_stream",
            th.CustomType(
                {
                    "type": "object",
                    "additionalProperties": {
                        "type": "string",
                        "enum": ["none", "hour", "day", "month", "year"],
                    },
                }
            ),
            required=False,
            description=(
                "Optional stream-name pattern overrides for partition_granularity. "
                "Patterns use fnmatch and the last matching entry wins."
            ),
        ),
        th.Property(
            "partition_expiration_days",
            th.IntegerType,
            required=False,
            description="If set for date- or timestamp-type partitions, the partition will expire that many days after the date it represents.",
        ),
        th.Property(
            "cluster_on_key_properties",
            th.BooleanType,
            default=False,
            description=(
                "Determines whether to cluster on the key properties from the tap. Defaults to"
                " false. When false, clustering will be based on _sdc_batched_at instead."
            ),
        ),
        th.Property(
            "clustering_fields",
            th.ArrayType(th.StringType),
            required=False,
            description=(
                "Optional explicit BigQuery clustering fields. When set, this takes precedence"
                " over cluster_on_key_properties. An empty list disables clustering entirely,"
                " mirroring partition_granularity=none."
            ),
        ),
        th.Property(
            "clustering_fields_by_stream",
            th.CustomType(
                {
                    "type": "object",
                    "additionalProperties": {
                        "type": "array",
                        "items": {"type": "string"},
                    },
                }
            ),
            required=False,
            description=(
                "Optional stream-name pattern overrides for clustering fields. Patterns use"
                " fnmatch and the last matching entry wins. An empty array disables clustering"
                " for matching streams."
            ),
        ),
        th.Property(
            "column_name_transforms",
            th.ObjectType(
                th.Property(
                    "lower",
                    th.BooleanType,
                    default=False,
                    description="Lowercase column names",
                ),
                th.Property(
                    "quote",
                    th.BooleanType,
                    default=False,
                    description="Quote columns during DDL generation",
                ),
                th.Property(
                    "add_underscore_when_invalid",
                    th.BooleanType,
                    default=False,
                    description="Add an underscore when a column starts with a digit",
                ),
                th.Property(
                    "snake_case",
                    th.BooleanType,
                    default=False,
                    description="Convert columns to snake case",
                ),
                th.Property(
                    "replace_period_with_underscore",
                    th.BooleanType,
                    default=False,
                    description="Convert periods to underscores",
                ),
            ),
            description=(
                "Accepts a JSON object of options with boolean values to enable them. The available"
                " options are `quote` (quote columns in DDL), `lower` (lowercase column names),"
                " `add_underscore_when_invalid` (add underscore if column starts with digit), and"
                " `snake_case` (convert to snake case naming). For fixed schema, this transform"
                " only applies to the generated view if enabled."
            ),
            required=False,
        ),
        th.Property(
            "options",
            th.ObjectType(
                th.Property(
                    "storage_write_batch_mode",
                    th.BooleanType,
                    default=False,
                    description=(
                        "By default, we use the default stream (Committed mode) in the"
                        " storage_write_api load method which results in streaming records which"
                        " are immediately available and is generally fastest. If this is set to"
                        " true, we will use the application created streams (Committed mode) to"
                        " transactionally batch data on STATE messages and at end of pipe."
                    ),
                ),
                th.Property(
                    "process_pool",
                    th.BooleanType,
                    default=False,
                    description=(
                        "By default we use an autoscaling threadpool to write to BigQuery. If set"
                        " to true, we will use a process pool."
                    ),
                ),
                th.Property(
                    "max_workers",
                    th.IntegerType,
                    required=False,
                    description=(
                        "By default, each sink type has a preconfigured max worker pool limit."
                        " This sets an override for maximum number of workers in the pool."
                        f" With storage_write_api, a thread pool holds at most {MAX_THREAD_WORKERS}"
                        " workers, because they share one connection."
                    ),
                ),
            ),
            description=(
                "Accepts a JSON object of options with boolean values to enable them. These are"
                " more advanced options that shouldn't need tweaking but are here for flexibility."
            ),
        ),
        th.Property(
            "upsert",
            th.CustomType(
                {
                    "anyOf": [
                        {"type": "boolean"},
                        {"type": "string"},
                        {"type": "array", "items": {"type": "string"}},
                    ]
                }
            ),
            default=False,
            description=(
                "Determines if we should upsert. Defaults to false. A value of true will write to a"
                " temporary table and then merge into the target table (upsert). This requires the"
                " target table to be unique on the key properties. A value of false will write to"
                " the target table directly (append). String booleans are accepted for env-based"
                " configuration. A string or array of strings will evaluate the strings in order"
                " using fnmatch. At the end of the array, the value of the last match will be used."
                " If not matched, the default value is false (append)."
            ),
        ),
        th.Property(
            "overwrite",
            th.CustomType(
                {
                    "anyOf": [
                        {"type": "boolean"},
                        {"type": "string"},
                        {"type": "array", "items": {"type": "string"}},
                    ]
                }
            ),
            default=False,
            description=(
                "Determines if the target table should be overwritten on load. Defaults to false. A"
                " value of true will write to a temporary table and then overwrite the target table"
                " atomically with CREATE OR REPLACE TABLE. A value of false will write to the"
                " target table directly (append). String booleans are accepted for env-based"
                " configuration. A string or array of strings will evaluate the strings in order"
                " using fnmatch. At the end of the array, the value of the last match will be used."
                " If not matched, the default value is false. This is mutually exclusive with the"
                " `upsert` option. If both are set, `upsert` will take precedence."
            ),
        ),
        th.Property(
            "dedupe_before_upsert",
            th.CustomType(
                {
                    "anyOf": [
                        {"type": "boolean"},
                        {"type": "string"},
                        {"type": "array", "items": {"type": "string"}},
                    ]
                }
            ),
            default=False,
            description=(
                "This option is only used if `upsert` is enabled for a stream. The selection"
                " criteria for the stream's candidacy is the same as upsert. If the stream is"
                " marked for deduping before upsert, the MERGE reads one staged record per key: the"
                " one with the latest `_sdc_extracted_at`, then the latest `_sdc_received_at`, where"
                " a missing value counts as older than any other. If records tie on both, or the"
                " stream has neither column, the MERGE reads one of the tied records, and which one"
                " is not defined. This is useful"
                " for streams that are not unique on the key properties during an ingest but are"
                " unique in the source system. Data lake ingestion is often a good example of this"
                " where the same unique record may exist in the lake at different points in time"
                " from different extracts."
                " String booleans and pattern strings are accepted for env-based configuration."
            ),
        ),
        th.Property(
            "temporary_table_expiration_hours",
            th.IntegerType,
            default=168,
            description=(
                "Number of hours before upsert and overwrite temporary tables expire. Defaults"
                " to 168 hours so long-running syncs do not lose staged data after one day."
            ),
        ),
        th.Property(
            "temporary_table_name_template",
            th.StringType,
            default="{table_name}__{timestamp}__{uuid}",
            description=(
                "Template for upsert and overwrite temporary table names. Supports {table_name},"
                " {timestamp}, and {uuid}; characters outside letters, digits, and underscores are"
                " normalized to underscores."
            ),
        ),
        th.Property(
            "stall_warning_seconds",
            th.IntegerType,
            default=DEFAULT_STALL_WARNING_SECONDS,
            description=(
                "Log a warning when the target has waited this many seconds for workers, queue"
                " space or sink hooks and no job acknowledgement or hook has finished in that"
                " time, and again every this many seconds while that lasts. Nothing is logged"
                " while the target reads input, and there is no warning when process workers"
                " start with fork. 0 turns the warning off; negative values are rejected."
            ),
        ),
        th.Property(
            "stall_warning_stacks",
            th.BooleanType,
            default=False,
            description=(
                "Also log every thread's stack with each stall warning: file, line, function and"
                " source line of each frame, without local variables."
            ),
        ),
        th.Property(
            "schema_resolver_version",
            th.IntegerType,
            default=1,
            description=(
                "The version of the schema resolver to use. Defaults to 1. Version 2 uses JSON as a"
                " fallback during denormalization. This only has an effect if denormalized=true"
            ),
            allowed_values=[1, 2],
        ),
    ).to_dict()

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        super().__init__(*args, **kwargs)
        self._destination_owners: dict[tuple[str, str, str], tuple[str, str]] = {}
        self.max_parallelism = 1
        (
            self.proc_cls,
            self.pipe_cls,
            self.queue_cls,
            self.par_typ,
        ) = self.get_parallelization_components()
        sink_class = self.get_sink_class()
        self._storage_queue_bounded = issubclass(sink_class, BigQueryStorageWriteSink)
        self._warn_if_max_workers_is_capped()
        self.queue = (
            self.queue_cls(maxsize=cast(type[BigQueryStorageWriteSink], sink_class).MAX_JOBS_QUEUED)
            if self._storage_queue_bounded
            else self.queue_cls()
        )
        self.job_notification, self.job_notifier = self.pipe_cls(False)
        self.log_notification, self.log_notifier = self.pipe_cls(False)
        self.error_notification, self.error_notifier = self.pipe_cls(False)
        self._pending_worker_errors: deque[tuple[Exception, str]] = deque()
        self._process_error_channels: dict[str, ErrorReceiver] = {}
        self._credentials = BigQueryCredentials(
            self.config.get("credentials_path"),
            self.config.get("credentials_json"),
            self.config["project"],
        )

        def worker_factory() -> BaseWorker:
            ext_id = uuid.uuid4().hex
            notifier = self.error_notifier
            if self.par_typ is ParType.PROCESS:
                receiver, notifier = ErrorReceiver.create()
                self._process_error_channels[ext_id] = receiver
            try:
                return cast(
                    type[BaseWorker],
                    self.get_sink_class().worker_cls_factory(
                        self.proc_cls,
                        dict(self.config),
                    ),
                )(
                    ext_id=ext_id,
                    queue=self.queue,
                    credentials=self._credentials,
                    job_notifier=self.job_notifier,
                    log_notifier=self.log_notifier,
                    error_notifier=notifier,
                )
            except BaseException:
                if self.par_typ is ParType.PROCESS:
                    self._process_error_channels.pop(ext_id).close()
                    notifier.close()
                raise

        self.worker_factory = worker_factory
        self.workers: list[BaseWorker | Any] = []
        self.worker_pings: dict[str, float] = {}
        self._jobs_enqueued = 0
        self._last_worker_creation = 0.0
        stall_warning_seconds(self.config)  # Reject a bad value before reading any input.

    @classproperty
    def _env_var_config(cls) -> dict[str, Any]:  # noqa: N805
        config = super()._env_var_config
        # The SDK casts these boolean/string/array unions to bool, losing patterns.
        # Keep their text for the existing stream-selection parser instead.
        for setting in ("upsert", "overwrite", "dedupe_before_upsert"):
            name = f"{cls._env_var_prefix}{setting.upper()}"
            if name in os.environ:
                raw = os.environ[name]
                # Preserve the SDK's existing boolean decisions, including aliases.
                if raw.strip().lower() not in TRUE_STRINGS | FALSE_STRINGS:
                    config[setting] = raw
        return config

    @classproperty
    def plugin_version(self) -> str:
        """Get the installed package version."""
        try:
            return metadata.version(self.package_name)
        except metadata.PackageNotFoundError:
            return "[could not be detected]"

    def increment_jobs_enqueued(self) -> None:
        """Increment the number of jobs enqueued."""
        self._jobs_enqueued += 1

    def _start_watchdog(self) -> None:
        """Start the stall watchdog once, unless ``stall_warning_seconds`` is 0 or process
        workers start with fork."""
        warn_after = stall_warning_seconds(self.config)
        if self._watchdog is not None or not warn_after:
            return
        if self._workers_fork():
            # Its thread would be running when workers fork, and a forked child inherits the
            # parent's library state as it is at that moment.
            self.logger.info("Stall warnings are off because process workers start with fork.")
            return
        self._watchdog = StallWatchdog(
            self._work_snapshot,
            warn_after=warn_after,
            log_stacks=bool(self.config.get("stall_warning_stacks", False)),
            logger=self.logger,
        )
        self._watchdog.start()

    def _workers_fork(self) -> bool:
        """Whether workers are processes started with fork. Changes no start method."""
        if self.par_typ is not ParType.PROCESS:
            return False
        # The first start method listed is the default, used when none has been set.
        method = mp.get_start_method(allow_none=True) or mp.get_all_start_methods()[0]
        return method == "fork"

    def _stop_watchdog(self) -> None:
        # stop() is bounded. A watchdog stuck in the logger stays behind as a daemon thread;
        # nothing is logged about it, since the logger may be what is stuck.
        if self._watchdog is not None:
            self._watchdog.stop()

    @contextmanager
    def _stopping_watchdog(self) -> Iterator[None]:
        """Stop the watchdog when the block ends. If the block raises, a failure to stop the
        watchdog does not replace that exception."""
        try:
            yield
        except BaseException:
            with suppress(Exception):
                self._stop_watchdog()
            raise
        self._stop_watchdog()

    def _work_snapshot(self) -> WorkSnapshot:
        """Read what the main thread has published. The stall watchdog calls this from its
        thread; it reads attributes and the queue size, and changes nothing."""
        try:
            queued: int | None = self.queue.qsize()
        except NotImplementedError:  # multiprocessing queues on macOS
            queued = None
        return WorkSnapshot(
            queued=queued,
            unacknowledged=self._jobs_enqueued,
            jobs_acknowledged=self._jobs_acknowledged,
            hooks_finished=self._hooks_finished,
            wait=self._wait,
        )

    @contextmanager
    def _waiting(self, what: str) -> Iterator[None]:
        """Publish a new wait and what it waits for, so the stall watchdog can report it.

        Each wait gets its own number, so the watchdog can tell a new wait from the last one,
        even with the same label. The number and the label are published as one tuple.
        """
        previous = self._wait
        self._waits_started += 1
        self._wait = (self._waits_started, what)
        try:
            yield
        finally:
            self._wait = previous

    def _process_schema_message(self, message_dict: dict) -> None:
        self._start_watchdog()
        super()._process_schema_message(message_dict)

    def listen(self, file_input: IO[str] | None = None) -> None:  # type: ignore[misc]
        # The SDK marks listen() final. It is overridden only to stop the watchdog also when
        # something in it raises before the end of the pipe; the exception propagates as is.
        with self._stopping_watchdog():
            super().listen(file_input)

    def process_endofpipe(self) -> None:
        with self._stopping_watchdog():
            super().process_endofpipe()

    # We can expand this to support other parallelization methods in the future.
    # We woulod approach this by adding a new ParType enum and interpreting the
    # the Process, Pipe, and Queue classes as protocols which can be duck-typed.

    def get_parallelization_components(
        self, default: ParType = ParType.THREAD
    ) -> tuple[
        type[Any],
        Callable[[bool], tuple[Any, Any]],
        Callable[..., Any],
        ParType,
    ]:
        """Get the appropriate Process, Pipe, and Queue classes and the assoc ParTyp enum."""
        use_procs: bool | None = self.config.get("options", {}).get("process_pool")

        if use_procs is None:
            use_procs = default == ParType.PROCESS

        if not use_procs:
            self.logger.info("Using thread-based parallelism")
            return mp_dummy.Process, mp_dummy.Pipe, mp_dummy.Queue, ParType.THREAD
        else:
            self.logger.info("Using process-based parallelism")
            return mp.Process, mp.Pipe, ProcessJobQueue, ParType.PROCESS

    # Worker management methods, which are used to manage the number of
    # workers in the pool. The ensure_workers method should be called
    # periodically to ensure that the pool is at the correct size, ideally
    # once per batch.

    @property
    def worker_limit(self) -> int:
        """The most workers the pool may hold.

        ``options.max_workers`` overrides the sink's default. Storage Write thread workers
        share one connection, so their pool stops at ``MAX_THREAD_WORKERS`` either way.
        """
        sink_class = self.get_sink_class()
        limit = self.config.get("options", {}).get(
            "max_workers", getattr(sink_class, "MAX_WORKERS", MAX_WORKERS)
        )
        if self.par_typ is ParType.THREAD and issubclass(sink_class, BigQueryStorageWriteSink):
            return min(limit, MAX_THREAD_WORKERS)
        return limit

    def _warn_if_max_workers_is_capped(self) -> None:
        """Log when the pool will hold fewer workers than ``options.max_workers`` asks for."""
        configured = self.config.get("options", {}).get("max_workers")
        if configured is not None and configured > self.worker_limit:
            self.logger.warning(
                "options.max_workers=%d is more than the %d Storage Write thread workers that"
                " fit on one connection. The pool will hold at most %d.",
                configured,
                self.worker_limit,
                self.worker_limit,
            )

    @property
    def add_worker_predicate(self) -> bool:
        """Predicate determining when it is valid to add a worker to the pool."""
        return (
            self._jobs_enqueued
            > getattr(self.get_sink_class(), "WORKER_CAPACITY_FACTOR", WORKER_CAPACITY_FACTOR)
            * (len(self.workers) + 1)
            and len(self.workers) < self.worker_limit
            and time.time() - self._last_worker_creation
            > getattr(
                self.get_sink_class(),
                "WORKER_CREATION_MIN_INTERVAL",
                WORKER_CREATION_MIN_INTERVAL,
            )
        )

    def resize_worker_pool(self) -> None:
        """Right-sizes the worker pool.

        Workers self terminate when they have been idle for a while.
        This method will remove terminated workers and add new workers
        if the add_worker_predicate evaluates to True. It will always
        ensure that there is at least one worker in the pool."""
        workers_to_cull = []
        for i, worker in enumerate(self.workers):
            if not cast(Any, worker).is_alive():
                workers_to_cull.append(i)
        for i in reversed(workers_to_cull):
            worker = self.workers.pop(i)
            self._join_worker(worker)
            self._check_worker_exit(worker)
            self.logger.info("Culling terminated worker %s", worker.ext_id)
        while self.add_worker_predicate or not self.workers:
            worker = self.worker_factory()
            try:
                cast(Any, worker).start()
            except BaseException:
                receiver = self._process_error_channels.pop(worker.ext_id, None)
                if receiver is not None:
                    receiver.close()
                    worker.error_notifier.close()
                raise
            finally:
                if worker.ext_id in self._process_error_channels:
                    worker.error_notifier.close()
            self.workers.append(worker)
            self.logger.info("Adding worker %s", worker.ext_id)
            self._last_worker_creation = time.time()

    # SDK overrides to inject our worker management logic and sink selection.

    def get_sink_class(self, stream_name: str | None = None) -> type[BaseBigQuerySink]:
        """Returns the sink class to use for a given stream based on user config."""
        _ = stream_name
        method, denormalized = (
            self.config.get("method", "storage_write_api"),
            self.config.get("denormalized", False),
        )
        if method == "batch_job":
            if denormalized:
                return BigQueryBatchJobDenormalizedSink
            return BigQueryBatchJobSink
        elif method == "streaming_insert":
            if denormalized:
                return BigQueryStreamingInsertDenormalizedSink
            return BigQueryStreamingInsertSink
        elif method == "gcs_stage":
            if denormalized:
                return BigQueryGcsStagingDenormalizedSink
            return BigQueryGcsStagingSink
        elif method == "storage_write_api":
            if denormalized:
                return BigQueryStorageWriteDenormalizedSink
            return BigQueryStorageWriteSink
        raise ValueError(f"Unknown method: {method}")

    def claim_destination(
        self, stream_name: str, project: str, dataset: str, table: str, *, kind: str = "table"
    ) -> None:
        """Reserve a table or generated view in the shared per-run namespace."""
        destination = (project, dataset, table)
        owner = self._destination_owners.get(destination)
        if owner is not None and owner != (stream_name, kind):
            raise ValueError(
                f"Streams {owner[0]!r} ({owner[1]}) and {stream_name!r} ({kind}) resolve to the same BigQuery "
                f"destination {project}.{dataset}.{table}. Use distinct destination names. "
                "Earlier writes or checkpoints are not rolled back."
            )
        self._destination_owners[destination] = (stream_name, kind)

    def get_sink(
        self,
        stream_name: str,
        *,
        record: dict | None = None,
        schema: dict | None = None,
        key_properties: Sequence[str] | None = None,
    ) -> Sink:
        """Get a sink for a stream. If the sink does not exist, create it. This override skips sink recreation
        on schema change. Meaningful mid stream schema changes are not supported and extremely rare to begin
        with. Most taps provide a static schema at stream init. We handle +90% of cases with this override without
        the undue complexity or overhead of mid-stream schema evolution. If you need to support mid-stream schema
        evolution on a regular basis, you should be using the fixed schema load pattern."""
        _ = record
        if schema is None:
            self._assert_sink_exists(stream_name)
            return self._sinks_active[stream_name]
        existing_sink = self._sinks_active.get(stream_name, None)
        if not existing_sink:
            return self.add_sink(stream_name, schema, key_properties)
        return existing_sink

    def drain_one(self, sink: Sink) -> None:  # type: ignore
        """Drain a sink. Includes a hook to manage the worker pool and notifications."""
        # self.logger.info(f"Jobs queued : {self.queue.qsize()} | Max nb jobs queued : {os.cpu_count() * 4} | Nb workers : {len(self.workers)} | Max nb workers : {os.cpu_count() * 2}")
        self.resize_worker_pool()
        self._drain_worker_notifications()
        self._handle_worker_error()
        super().drain_one(sink)

    def _drain_worker_notifications(self) -> None:
        if self.par_typ is ParType.PROCESS:
            for receiver in getattr(self, "_process_error_channels", {}).values():
                self._pending_worker_errors.extend(receiver.drain())
            while self.error_notification.poll():
                self._pending_worker_errors.append(self.error_notification.recv())
            for sink in self._sinks_active.values():
                if isinstance(sink, BigQueryGcsStagingSink):
                    sink._collect_uploaded_uris()
        self._drain_job_notifications()
        while self.log_notification.poll():
            self.logger.info(self.log_notification.recv())

    def _drain_job_notifications(self) -> None:
        while self.job_notification.poll():
            ext_id = self.job_notification.recv()
            self.worker_pings[ext_id] = time.time()
            self._jobs_enqueued -= 1
            self._jobs_acknowledged += 1

    def _check_process_job_completion(self) -> None:
        if self.par_typ is not ParType.PROCESS:
            return
        self._drain_job_notifications()
        if self._jobs_enqueued != 0:
            msg = f"Process job completion mismatch: {self._jobs_enqueued} outstanding jobs."
            if self.config.get("fail_fast", True):
                raise RuntimeError(msg)
            self.logger.warning(msg)

    def _handle_worker_error(self, *, shutdown_workers: bool = True) -> None:
        """Raise or log a worker error notification according to fail-fast config."""
        feeder_error = getattr(getattr(self, "queue", None), "feeder_error", None)
        if feeder_error is not None:
            msg = f"Process queue feeder failed; queued data may be incomplete: {feeder_error}"
            if self.config.get("fail_fast", True):
                if shutdown_workers:
                    self._shutdown_workers()
                raise RuntimeError(msg) from feeder_error
            self.logger.warning(msg)
        if self._pending_worker_errors or self.error_notification.poll():
            e, msg = (
                self._pending_worker_errors.popleft()
                if self._pending_worker_errors
                else self.error_notification.recv()
            )
            if self.config.get("fail_fast", True):
                self.logger.error(msg)
                self.logger.error("Terminating workers without writing state.")
                if shutdown_workers:
                    try:
                        self._shutdown_workers()
                    except RuntimeError:
                        self.logger.exception("Worker shutdown also failed.")
                raise RuntimeError(msg) from e
            else:
                self.logger.warning(msg)

    def drain_all(self, is_endofpipe: bool = False) -> None:  # type: ignore
        """Drain all sinks and write state message. If is_endofpipe, execute clean_up() on all sinks.
        Includes an additional hook to allow sinks to do any pre-state message processing."""
        state = copy.deepcopy(self._latest_state)
        self._drain_all(list(self._sinks_active.values()), self.max_parallelism)
        if is_endofpipe:
            self._shutdown_workers()
            self._handle_worker_error(shutdown_workers=False)
            self._check_process_job_completion()
            self._clean_up_sinks()
        else:
            self._join_workers()
            self._handle_worker_error()
            self._check_process_job_completion()
            self._run_pre_state_hooks()
        # Overwrite staging is published only at EOF. Singer state is global, so
        # defer it while any sink still has an unpublished replacement.
        if state and not self._has_pending_overwrite():
            self._write_state_message(state)
        self._reset_max_record_age()

    def _has_pending_overwrite(self) -> bool:
        return any(
            getattr(sink, "overwrite_target", None) is not None
            for sink in self._sinks_active.values()
        )

    def _handle_termination(self, signum: int, frame: FrameType | None) -> None:
        if self._has_pending_overwrite():
            self.logger.warning(
                "Interrupted overwrite: leaving staging unpublished and withholding state."
            )
            try:
                self._shutdown_workers()
            finally:
                raise SystemExit(128 + signum)
        super()._handle_termination(signum, frame)

    def enqueue_storage_job(self, job: Any) -> None:
        """Admit a Storage Write job while servicing worker progress."""
        with self._waiting("the job queue"):
            self._put_storage_queue(job)
        self.increment_jobs_enqueued()

    def _put_storage_queue(self, job: Any, *, shutdown: bool = False) -> bool:
        while True:
            try:
                self.queue.put(job, block=False)
                return True
            except Full:
                self._drain_worker_notifications()
                if shutdown:
                    # No replacement workers or recursive shutdown here. A dead
                    # pool cannot consume more sentinels; exit checks follow.
                    if not any(cast(Any, worker).is_alive() for worker in self.workers):
                        return False
                else:
                    self._handle_worker_error()
                    self.resize_worker_pool()
                    self._handle_worker_error()
                time.sleep(0.1)

    def _shutdown_workers(self) -> None:
        """Send poison pills to live workers, then join and clear the pool."""
        with self._waiting("workers to finish"):
            for worker in self.workers:
                if cast(Any, worker).is_alive():
                    if getattr(self, "_storage_queue_bounded", False):
                        if not self._put_storage_queue(None, shutdown=True):
                            break
                    else:
                        self.queue.put(None)
            stopped = []
            while self.workers:
                worker = self.workers.pop()
                self._join_worker(worker)
                stopped.append(worker)
            for worker in stopped:
                self._check_worker_exit(worker, shutdown_workers=False)

    def _join_workers(self) -> None:
        """Join workers without clearing the pool."""
        with self._waiting("workers to finish"):
            for worker in self.workers:
                self._join_worker(worker)

            for worker in self.workers:
                self._check_worker_exit(worker, shutdown_workers=False)

    def _join_worker(self, worker: Any) -> None:
        if self.par_typ is ParType.PROCESS:
            while worker.is_alive():
                self._drain_worker_notifications()
                worker.join(timeout=0.1)
            self._drain_worker_notifications()
            receiver = getattr(self, "_process_error_channels", {}).pop(worker.ext_id, None)
            if receiver is not None:
                self._pending_worker_errors.extend(receiver.drain(finished=True))
        worker.join()

    def _check_worker_exit(self, worker: Any, *, shutdown_workers: bool = True) -> None:
        """Detect process failures that could not send an error notification."""
        exitcode = getattr(worker, "exitcode", None)
        completion = getattr(worker, "normal_completion", None)
        if exitcode is not None and exitcode != 0:
            reason = f"exited with status {exitcode}"
        elif completion is not None and not completion.is_set():
            reason = "exited without normal completion"
        else:
            return
        msg = f"Worker {worker.ext_id} {reason}; queued data may be incomplete."
        if self.config.get("fail_fast", True):
            self.logger.error(msg)
            if shutdown_workers:
                self._shutdown_workers()
            self._handle_worker_error(shutdown_workers=False)
            raise RuntimeError(msg)
        self.logger.warning(msg)

    def _clean_up_sinks(self) -> None:
        """Run end-of-pipe cleanup hooks for all active sinks."""
        started = time.monotonic()
        sinks = [cast(BaseBigQuerySink, sink) for sink in self._sinks_active.values()]
        self.logger.info(
            "Cleaning up %d sinks (final MERGE/overwrite), %d of them with staged rows to MERGE...",
            len(sinks),
            sum(1 for sink in sinks if sink.has_rows_to_merge),
        )
        with self._waiting("clean-up hooks"):
            for sink in sinks:
                sink.clean_up()
                self._hooks_finished += 1
        self.logger.info("Sink clean-up finished in %.0f s.", time.monotonic() - started)

    def _run_pre_state_hooks(self) -> None:
        """Run pre-state hooks for all active sinks."""
        started = time.monotonic()
        sinks = [cast(BaseBigQuerySink, sink) for sink in self._sinks_active.values()]
        self.logger.info(
            "Running pre-state hooks (commit and MERGE) for %d sinks, %d of them with staged rows"
            " to MERGE...",
            len(sinks),
            sum(1 for sink in sinks if sink.has_rows_to_merge),
        )
        with self._waiting("pre-state hooks"):
            for sink in sinks:
                sink.pre_state_hook()
                self._hooks_finished += 1
        self.logger.info("Pre-state hooks finished in %.0f s.", time.monotonic() - started)

    def _validate_config(self, *, raise_errors: bool = True) -> list[str]:
        """Don't throw on config validation since our JSON schema doesn't seem to play well with meltano for whatever reason"""
        del raise_errors
        return super()._validate_config(raise_errors=False)


if __name__ == "__main__":
    TargetBigQuery.cli()
