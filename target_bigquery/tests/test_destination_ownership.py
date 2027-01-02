"""Distinct Singer streams must not silently share a normalized destination."""

import gzip
import json

import pytest
from click.testing import CliRunner

from target_bigquery import batch_job, core
from target_bigquery.batch_job import BigQueryBatchJobDenormalizedSink
from target_bigquery.target import TargetBigQuery
from target_bigquery.tests.test_nested_schema import Client


@pytest.fixture
def run_streams(monkeypatch, tmp_path):
    loads = []

    class OfflineClient(Client):
        def load_table_from_file(self, body, table, **kwargs):
            rows = [json.loads(line) for line in gzip.decompress(body.read()).splitlines()]
            loads.append((table.table_id, rows))

            class Result:
                def result(self, **kwargs):
                    return self

            return Result()

    client = OfflineClient()
    monkeypatch.setattr(core, "bigquery_client_factory", lambda credentials: client)
    monkeypatch.setattr(batch_job, "bigquery_client_factory", lambda credentials: client)

    def run(names, denormalized=True):
        config = tmp_path / "config.json"
        config.write_text(
            json.dumps(
                {
                    "project": "project",
                    "dataset": "dataset",
                    "method": "batch_job",
                    "denormalized": denormalized,
                    "options": {"process_pool": False, "max_workers": 1},
                }
            )
        )
        messages = []
        for i, name in enumerate(names):
            messages.extend(
                [
                    {
                        "type": "SCHEMA",
                        "stream": name,
                        "key_properties": [],
                        "schema": {"type": "object", "properties": {"id": {"type": "integer"}}},
                    },
                    {"type": "RECORD", "stream": name, "record": {"id": i}},
                ]
            )
        messages.append({"type": "STATE", "value": {"done": True}})
        source = tmp_path / "input.jsonl"
        source.write_text("".join(json.dumps(message) + "\n" for message in messages))
        result = CliRunner().invoke(
            TargetBigQuery.cli, ["--config", str(config), "--input", str(source)]
        )
        return result, client, loads

    return run


@pytest.mark.parametrize("denormalized", [True, False])
def test_colliding_streams_fail_before_second_sink_mutation(run_streams, denormalized):
    result, client, loads = run_streams(["Foo-Bar", "foo_bar"], denormalized)
    assert result.exit_code != 0, (client.events, loads)
    assert "Foo-Bar" in str(result.exception)
    assert "foo_bar" in str(result.exception)
    assert "project.dataset.foo_bar" in str(result.exception)
    assert client.events.count(("create", "foo_bar")) == 1
    assert not any(event[0] == "update" for event in client.events)
    assert not loads
    assert result.stdout == ""


@pytest.mark.parametrize("names", [["Foo-Bar", "Foo-Bar"], ["Foo-Bar", "another"]])
def test_repeated_stream_or_distinct_destinations_still_load(run_streams, names):
    result, client, loads = run_streams(names)
    assert result.exit_code == 0, (result.output, result.exception)
    assert sum(len(rows) for _, rows in loads) == 2
    assert {table for table, _ in loads} == (
        {"foo_bar"} if names[0] == names[1] else {"foo_bar", "another"}
    )
    assert json.loads(result.stdout)["done"] is True


def test_custom_table_name_is_used_for_ownership(monkeypatch, run_streams):
    class CustomSink(BigQueryBatchJobDenormalizedSink):
        @property
        def table_name(self):
            return "custom_destination"

    monkeypatch.setattr(TargetBigQuery, "get_sink_class", lambda self, stream_name=None: CustomSink)
    result, client, loads = run_streams(["first", "second"])
    assert result.exit_code != 0
    assert "project.dataset.custom_destination" in str(result.exception)
    assert not loads
    assert result.stdout == ""


def test_destination_identity_includes_project_and_dataset():
    target = TargetBigQuery(config={"project": "project", "dataset": "dataset"})
    target.claim_destination("first", "project", "dataset", "table")
    target.claim_destination("first", "project", "dataset", "table")
    target.claim_destination("second", "other_project", "dataset", "table")
    target.claim_destination("third", "project", "other_dataset", "table")
    with pytest.raises(ValueError, match="first.*fourth"):
        target.claim_destination("fourth", "project", "dataset", "table")
