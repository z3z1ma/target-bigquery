"""Generated views share the physical table namespace within a target run."""

import gzip
import json
import re

import pytest
from click.testing import CliRunner
from google.api_core.exceptions import BadRequest
from google.cloud import bigquery

from target_bigquery import batch_job, core
from target_bigquery.target import TargetBigQuery
from target_bigquery.tests.test_nested_schema import Client


@pytest.fixture
def invoke(monkeypatch, tmp_path):
    mutations, invalid, loads = [], [], []

    class Result:
        def result(self, **kwargs):
            return self

    class OfflineClient(Client):
        def create_table(self, table):
            mutations.append(("table", table.table_id))
            return super().create_table(table)

        def query(self, sql, **kwargs):
            name = re.search(r"CREATE OR REPLACE VIEW `project`\.`dataset`\.`([^`]+)`", sql)[1]
            mutations.append(("view", name))
            if name in self.tables and self.tables[name].table_type != "VIEW":
                invalid.append(("view_over_table", name))
                raise BadRequest("offline boundary: cannot replace a table with a view")
            table = bigquery.Table(f"project.dataset.{name}")
            table._properties["type"] = "VIEW"
            table.view_query = sql
            self.tables[name] = table
            return Result()

        def load_table_from_file(self, body, table, **kwargs):
            if self.tables[table.table_id].table_type == "VIEW":
                invalid.append(("load_to_view", table.table_id))
                raise BadRequest("offline boundary: cannot load into a view")
            rows = [json.loads(line) for line in gzip.decompress(body.read()).splitlines()]
            loads.append((table.table_id, rows))
            return Result()

    client = OfflineClient()
    monkeypatch.setattr(core, "bigquery_client_factory", lambda credentials: client)
    monkeypatch.setattr(batch_job, "bigquery_client_factory", lambda credentials: client)

    def run(names, *, generate_view=True, denormalized=False):
        config = tmp_path / "config.json"
        config.write_text(
            json.dumps(
                {
                    "project": "project",
                    "dataset": "dataset",
                    "method": "batch_job",
                    "generate_view": generate_view,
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
        return result, mutations, invalid, loads

    return run


@pytest.mark.parametrize("names", [["Foo-Bar", "foo_bar_view"], ["foo_bar_view", "Foo-Bar"]])
def test_view_table_collision_rejected_before_second_sink_mutation(invoke, names):
    result, mutations, invalid, loads = invoke(names)
    assert isinstance(result.exception, ValueError), (result.exception, mutations, invalid, loads)
    assert "project.dataset.foo_bar_view" in str(result.exception)
    assert "view" in str(result.exception) and "table" in str(result.exception)
    first = names[0].lower().replace("-", "_")
    assert mutations == [("table", first), ("view", first + "_view")]
    assert not invalid and not loads
    assert result.stdout == ""


@pytest.mark.parametrize("names", [["Foo-Bar", "other"], ["Foo-Bar", "Foo-Bar"]])
def test_distinct_and_same_stream_controls(invoke, names):
    result, mutations, invalid, loads = invoke(names)
    assert result.exit_code == 0, (result.exception, mutations, invalid)
    assert sum(len(rows) for _, rows in loads) == 2
    assert not invalid
    assert json.loads(result.stdout)["done"] is True


@pytest.mark.parametrize("config", [{"generate_view": False}, {"denormalized": True}])
def test_no_view_reservation_when_no_view_is_generated(invoke, config):
    result, mutations, invalid, loads = invoke(["Foo-Bar", "foo_bar_view"], **config)
    assert result.exit_code == 0, result.exception
    assert all(kind == "table" for kind, _ in mutations)
    assert not invalid and len(loads) == 2
    assert json.loads(result.stdout)["done"] is True


def test_same_stream_kind_is_not_interchangeable():
    target = TargetBigQuery(config={"project": "project", "dataset": "dataset"})
    target.claim_destination("orders", "project", "dataset", "orders_view", kind="view")
    target.claim_destination("orders", "project", "dataset", "orders_view", kind="view")
    with pytest.raises(ValueError, match=r"orders.*view.*orders.*table"):
        target.claim_destination("orders", "project", "dataset", "orders_view")
