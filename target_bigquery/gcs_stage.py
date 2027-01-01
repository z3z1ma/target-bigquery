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
"""BigQuery GCS Staging Sink."""

import os
import shutil
import time
import uuid
from collections.abc import Sequence
from io import BytesIO
from mmap import mmap
from multiprocessing import Process
from multiprocessing.connection import Connection
from multiprocessing.dummy import Process as _Thread
from queue import Empty
from typing import Any, cast

import google.cloud.storage as storage
import orjson
from google.api_core.exceptions import NotFound
from google.cloud import bigquery
from google.cloud.storage.blob import BlobWriter

from target_bigquery.constants import DEFAULT_BUCKET_PATH
from target_bigquery.core import (
    BaseBigQuerySink,
    BaseWorker,
    BigQueryCredentials,
    Compressor,
    Denormalized,
    ParType,
    bigquery_client_factory,
    gcs_client_factory,
    make_json_compatible,
)


class Job:
    """Job to be processed by a worker."""

    def __init__(
        self,
        buffer: memoryview | bytes | mmap,
        batch_id: str,
        table: str,
        dataset: str,
        bucket: str,
        gcs_notifier: Connection,
    ):
        self.buffer = buffer
        self.batch_id = batch_id
        self.table = table
        self.dataset = dataset
        self.bucket = bucket
        self.gcs_notifier = gcs_notifier
        self.attempt = 1


class GcsStagingWorker(BaseWorker):
    """Worker that uploads data to GCS."""

    def run(self) -> None:
        """Run the worker."""
        client: storage.Client = gcs_client_factory(self.credentials)
        while True:
            try:
                job: Job | None = self.queue.get(timeout=30.0)
            except Empty:
                break
            if job is None:
                break
            try:
                while True:
                    try:
                        # TODO: consider configurability?
                        path = DEFAULT_BUCKET_PATH.format(
                            bucket=job.bucket,
                            dataset=job.dataset,
                            table=job.table,
                            date=time.strftime("%Y-%m-%d"),
                            batch_id=job.batch_id,
                        )
                        blob = storage.Blob.from_string(path, client=client)
                        # TODO: pass in timeout?
                        # TODO: composite uploads
                        with blob.open(
                            "wb",
                            if_generation_match=0,
                            chunk_size=1024 * 1024 * 10,
                            timeout=300,
                        ) as fh:
                            shutil.copyfileobj(BytesIO(job.buffer), cast(BlobWriter, fh))
                        job.gcs_notifier.send(path)
                    except Exception as exc:
                        job.attempt += 1
                        if job.attempt > 3:
                            # TODO: add a metric for this + a DLQ & wrap exception type
                            self.error_notifier.send((exc, self.serialize_exception(exc)))
                            raise
                        else:
                            continue
                    else:
                        self.job_notifier.send(True)
                        self.log_notifier.send(
                            f"[{self.ext_id}] Successfully uploaded {len(job.buffer)} bytes to {path}"
                        )
                    break
            finally:
                self.mark_job_done()
        self.normal_completion.set()


class GcsStagingThreadWorker(GcsStagingWorker, _Thread):
    pass


class GcsStagingProcessWorker(GcsStagingWorker, Process):
    pass


class BigQueryGcsStagingSink(BaseBigQuerySink):
    MAX_WORKERS = (os.cpu_count() or 1) * 2
    WORKER_CAPACITY_FACTOR = 1
    WORKER_CREATION_MIN_INTERVAL = 10.0

    def __init__(
        self,
        target: Any,
        stream_name: str,
        schema: dict[str, Any],
        key_properties: Sequence[str] | None,
    ) -> None:
        super().__init__(target, stream_name, schema, key_properties)
        self.bucket_name = self.config["bucket"]
        self._credentials = BigQueryCredentials(
            self.config.get("credentials_path"),
            self.config.get("credentials_json"),
            self.config["project"],
        )
        self.client = gcs_client_factory(self._credentials)
        self.create_bucket_if_not_exists()
        self.buffer = Compressor()
        self.gcs_notification, self.gcs_notifier = target.pipe_cls(False)
        self.uris: list[str] = []
        self._load_job_id: str | None = None
        self.increment_jobs_enqueued = target.increment_jobs_enqueued

    @staticmethod
    def worker_cls_factory(
        worker_executor_cls: type[Process], config: dict[str, Any]
    ) -> type[GcsStagingThreadWorker | GcsStagingProcessWorker]:
        if worker_executor_cls is Process:
            return GcsStagingProcessWorker
        if worker_executor_cls is _Thread:
            return GcsStagingThreadWorker
        Worker = type("Worker", (GcsStagingWorker, worker_executor_cls), {})
        return cast(type[GcsStagingThreadWorker], Worker)

    @property
    def job_config(self) -> dict[str, Any]:
        return {
            "schema": self.table.get_resolved_schema(self.apply_transforms),
            "source_format": bigquery.SourceFormat.NEWLINE_DELIMITED_JSON,
            "write_disposition": bigquery.WriteDisposition.WRITE_APPEND,
        }

    def process_record(self, record: dict[str, Any], context: dict[str, Any]) -> None:
        self.buffer.write(
            orjson.dumps(make_json_compatible(record), option=orjson.OPT_APPEND_NEWLINE)
        )

    def process_batch(self, context: dict[str, Any]) -> None:
        self.buffer.close()
        self.global_queue.put(
            Job(
                buffer=(
                    self.buffer.getvalue()
                    if self.global_par_typ is ParType.PROCESS
                    else self.buffer.getbuffer()
                ),
                batch_id=context["batch_id"],
                table=self.table.name,
                dataset=self.table.dataset,
                bucket=self.bucket_name,
                gcs_notifier=self.gcs_notifier,
            ),
        )
        self.increment_jobs_enqueued()
        self.buffer = Compressor()

    def _collect_uploaded_uris(self) -> None:
        """Retain upload notifications without scheduling a load."""
        while self.gcs_notification.poll():
            self.uris.append(self.gcs_notification.recv())

    def _load_pending_uris(self) -> None:
        """Commit uploaded objects to BigQuery before acknowledging a checkpoint."""
        self._collect_uploaded_uris()
        if not self.uris:
            return
        timeout = self.config.get("timeout", 600)
        if isinstance(timeout, bool) or not isinstance(timeout, int) or timeout <= 0:
            raise ValueError("timeout must be a positive integer number of seconds")
        if self._load_job_id is None:
            self._load_job_id = f"target_bigquery_load_{uuid.uuid4().hex}"
        client = bigquery_client_factory(self._credentials)
        self.logger.info("Loading GCS stage (job_id=%s).", self._load_job_id)
        job = None
        try:
            job = client.load_table_from_uri(
                self.uris,
                self.table.as_ref(),
                job_id=self._load_job_id,
                timeout=timeout,
                job_config=bigquery.LoadJobConfig(**self.job_config),
            )
            job.result(timeout=timeout)
        except Exception:
            self.logger.error(
                "GCS load failed (job_id=%s, project=%s, location=%s). Remote completion may be unknown; reconcile before restarting. State will not advance.",
                self._load_job_id,
                getattr(client, "project", "unavailable"),
                getattr(job, "location", None)
                or getattr(client, "location", None)
                or "unavailable",
            )
            raise
        self.uris = []
        self._load_job_id = None
        # The staging table now holds rows the merge target lacks, even if their batch was
        # counted before an earlier merge.
        self._rows_since_merge = max(self._rows_since_merge, 1)
        self.logger.info("Data loaded successfully")

    def pre_state_hook(self) -> None:
        self._load_pending_uris()
        super().pre_state_hook()

    def clean_up(self) -> None:
        self._load_pending_uris()
        super().clean_up()

    def as_bucket(self, **kwargs: Any) -> storage.Bucket:
        """Returns a Bucket instance for this GCS specification."""
        bucket = storage.Bucket(client=self.client, name=self.bucket_name)
        config = {**self.default_bucket_options(), **kwargs}
        for option, value in config.items():
            if option != "location":
                setattr(bucket, option, value)
        return bucket

    def create_bucket_if_not_exists(self) -> storage.Bucket:
        """Creates a cloud storage bucket.

        This is idempotent and will not create
        a new GCS bucket if one already exists."""
        kwargs = {}
        storage_class: str | None = self.config.get("storage_class")
        if storage_class:
            kwargs["storage_class"] = storage_class
        location: str = self.config.get("location", self.default_bucket_options()["location"])

        if not hasattr(self, "_gcs_bucket"):
            client = cast(storage.Client, self.client)
            try:
                self._gcs_bucket = client.get_bucket(self.bucket_name)
            except NotFound:
                self._gcs_bucket = client.create_bucket(self.as_bucket(), location=location)
            if (
                self._gcs_bucket is not None
                and self._gcs_bucket.location.lower() != location.lower()
            ):
                raise Exception(
                    "Location of existing GCS bucket "
                    f"{self.bucket_name} ({self._gcs_bucket.location.lower()}) does not match "
                    f"specified location: {location}"
                )
        else:
            # Wait for eventual consistency
            time.sleep(5)
        return self._gcs_bucket

    @staticmethod
    def default_bucket_options() -> dict[str, str]:
        return {"storage_class": "STANDARD", "location": "US"}


class BigQueryGcsStagingDenormalizedSink(Denormalized, BigQueryGcsStagingSink):
    @property
    def job_config(self) -> dict[str, Any]:
        return {
            "schema": self.table.get_resolved_schema(self.apply_transforms),
            "source_format": bigquery.SourceFormat.NEWLINE_DELIMITED_JSON,
            "write_disposition": bigquery.WriteDisposition.WRITE_APPEND,
            "schema_update_options": [
                bigquery.SchemaUpdateOption.ALLOW_FIELD_ADDITION,
            ],
            "ignore_unknown_values": True,
        }

    # Defer schema evolution to the write disposition
    def evolve_schema(self: BaseBigQuerySink) -> None:
        pass
