"""Case ambiguity belongs to physical fields, not JSON document keys."""

import copy
import gzip
import json

import pytest
from click.testing import CliRunner
from google.api_core.exceptions import BadRequest
from google.cloud import bigquery

from target_bigquery import batch_job, core, gcs_stage, storage_write, streaming_insert
from target_bigquery.target import TargetBigQuery
from target_bigquery.tests.test_nested_schema import Client


@pytest.fixture
def invoke(monkeypatch, tmp_path):
    mutations, loads = [], []

    def validate(fields):
        names = [field.name.lower() for field in fields]
        if len(names) != len(set(names)):
            raise BadRequest("offline boundary: duplicate case-insensitive field")
        for field in fields:
            validate(field.fields)

    class OfflineClient(Client):
        def create_table(self, table):
            mutations.append(("create", [field.to_api_repr() for field in table.schema]))
            validate(table.schema)
            return super().create_table(table)

        def update_table(self, table, fields, **kwargs):
            mutations.append(("update", [field.to_api_repr() for field in table.schema]))
            validate(table.schema)
            return super().update_table(table, fields, **kwargs)

        def load_table_from_file(self, body, table, **kwargs):
            loads.extend(json.loads(line) for line in gzip.decompress(body.read()).splitlines())

            class Result:
                def result(self, **kwargs):
                    return self

            return Result()

    client = OfflineClient()
    monkeypatch.setattr(core, "bigquery_client_factory", lambda credentials: client)
    monkeypatch.setattr(batch_job, "bigquery_client_factory", lambda credentials: client)
    monkeypatch.setattr(gcs_stage, "bigquery_client_factory", lambda credentials: client)
    monkeypatch.setattr(streaming_insert, "bigquery_client_factory", lambda credentials: client)

    def unexpected_client(*args, **kwargs):
        pytest.fail("unexpected external storage client initialization")

    monkeypatch.setattr(gcs_stage, "gcs_client_factory", unexpected_client)
    monkeypatch.setattr(storage_write, "storage_client_factory", unexpected_client)

    def run(
        properties,
        record,
        *,
        transforms=None,
        version=1,
        method="batch_job",
        fixed=False,
        existing=None,
        mode="append",
    ):
        if existing is not None:
            table = bigquery.Table("project.dataset.orders", schema=existing)
            table.time_partitioning = bigquery.TimePartitioning(
                type_="MONTH", field="_sdc_batched_at"
            )
            table.clustering_fields = ["_sdc_batched_at"]
            client.tables["orders"] = table
        config = tmp_path / "config.json"
        config.write_text(
            json.dumps(
                {
                    "project": "project",
                    "dataset": "dataset",
                    "method": method,
                    "denormalized": not fixed,
                    "upsert": mode == "upsert",
                    "overwrite": mode == "overwrite",
                    "schema_resolver_version": version,
                    "column_name_transforms": transforms or {},
                    "options": {"process_pool": False, "max_workers": 1},
                }
            )
        )
        source = tmp_path / "input.jsonl"
        source.write_text(
            "".join(
                json.dumps(message) + "\n"
                for message in [
                    {
                        "type": "SCHEMA",
                        "stream": "orders",
                        "key_properties": ["id"] if mode == "upsert" else [],
                        "schema": {"type": "object", "properties": properties},
                    },
                    {"type": "RECORD", "stream": "orders", "record": record},
                    {"type": "STATE", "value": {"done": True}},
                ]
            )
        )
        result = CliRunner().invoke(
            TargetBigQuery.cli, ["--config", str(config), "--input", str(source)]
        )
        return result, mutations, loads

    return run


PAIR = {"Foo": {"type": "integer"}, "foo": {"type": "integer"}}


@pytest.mark.parametrize("level", ["top", "record", "repeated"])
@pytest.mark.parametrize("transforms", [{}, {"quote": True}])
@pytest.mark.parametrize("version", [1, 2])
@pytest.mark.parametrize(
    "method", ["batch_job", "storage_write_api", "streaming_insert", "gcs_stage"]
)
def test_declared_case_collision_precedes_mutation(invoke, level, transforms, version, method):
    props, record = copy.deepcopy(PAIR), {"Foo": 1, "foo": 2}
    if level != "top":
        child = {"type": "object", "properties": props}
        props = {"rows": {"type": "array", "items": child} if level == "repeated" else child}
        record = {"rows": [record] if level == "repeated" else record}
    result, mutations, loads = invoke(
        props, record, transforms=transforms, version=version, method=method
    )
    assert isinstance(result.exception, ValueError), (result.exception, mutations)
    assert "Stream 'orders'" in str(result.exception)
    assert "case collision" in str(result.exception)
    assert "'Foo'" in str(result.exception) and "'foo'" in str(result.exception)
    if level != "top":
        assert "['rows']" in str(result.exception)
    assert not mutations and not loads
    assert result.stdout == ""


@pytest.mark.parametrize(
    "control", ["siblings", "json", "json_fallback", "fixed", "same_name", "addition"]
)
def test_valid_fields_and_document_keys_still_load(invoke, control):
    kwargs = {}
    if control == "siblings":
        props = {
            "left": {"type": "object", "properties": {"Foo": {"type": "integer"}}},
            "right": {"type": "object", "properties": {"foo": {"type": "integer"}}},
        }
        record = {"left": {"Foo": 1}, "right": {"foo": 2}}
    elif control in {"json", "json_fallback"}:
        props = {"payload": {"type": "object"}}
        record = {"payload": {"Foo": 1, "foo": 2}}
        kwargs["transforms"] = {"quote": True}
        if control == "json_fallback":
            props["payload"].update(properties=PAIR, patternProperties={".*": {"type": "integer"}})
            kwargs["version"] = 2
    elif control == "fixed":
        props, record = PAIR, {"Foo": 1, "foo": 2}
        kwargs["fixed"] = True
    else:
        props, record = {"Foo": {"type": "integer"}}, {"Foo": 1}
        kwargs["existing"] = [bigquery.SchemaField("Foo", "INTEGER")]
        if control == "addition":
            props["Other"] = {"type": ["string", "null"]}
            record["Other"] = None
    result, mutations, loads = invoke(props, record, **kwargs)
    assert result.exit_code == 0, (result.exception, result.output)
    assert len(loads) == 1
    assert json.loads(result.stdout)["done"] is True
    body = loads[0]["data"] if control == "fixed" else loads[0]
    assert all(body[key] == value for key, value in record.items())


def test_physical_validation_does_not_invent_unicode_case_equivalence():
    translator = core.SchemaTranslator(
        {"type": "object", "properties": {"Ä": {"type": "integer"}, "ä": {"type": "integer"}}}, {}
    )
    assert [field.name for field in translator.translated_schema_transformed] == ["Ä", "ä"]


@pytest.mark.parametrize(
    "method", ["batch_job", "storage_write_api", "streaming_insert", "gcs_stage"]
)
@pytest.mark.parametrize("mode", ["append", "upsert", "overwrite"])
@pytest.mark.parametrize("level", ["scalar", "record", "repeated"])
@pytest.mark.parametrize(
    ("source_name", "transforms", "version"),
    [("foo", {}, 1), ("Foo", {"lower": True, "quote": True}, 2)],
)
def test_existing_case_mismatch_fails_before_mutation(
    invoke, method, mode, level, source_name, transforms, version
):
    child = {"type": "object", "properties": {"value": {"type": "integer"}}}
    if level == "scalar":
        prop, value, existing = {"type": "integer"}, 1, bigquery.SchemaField("Foo", "INTEGER")
    else:
        prop = {"type": "array", "items": child} if level == "repeated" else child
        value = [{"value": 1}] if level == "repeated" else {"value": 1}
        existing = bigquery.SchemaField(
            "Foo",
            "RECORD",
            mode="REPEATED" if level == "repeated" else "NULLABLE",
            fields=[bigquery.SchemaField("value", "INTEGER")],
        )
    result, mutations, loads = invoke(
        {"id": {"type": "integer"}, source_name: prop},
        {"id": 1, source_name: value},
        method=method,
        mode=mode,
        transforms=transforms,
        version=version,
        existing=[bigquery.SchemaField("id", "INTEGER"), existing],
    )
    assert isinstance(result.exception, ValueError), (result.exception, mutations)
    assert "Stream 'orders'" in str(result.exception)
    assert "project.dataset.orders" in str(result.exception)
    assert "case mismatch" in str(result.exception)
    assert "'Foo'" in str(result.exception) and "'foo'" in str(result.exception)
    assert not mutations and not loads
    assert result.stdout == ""


def test_matching_transformed_spelling_and_historical_columns_allow_additions(invoke):
    result, mutations, loads = invoke(
        {"Foo": {"type": "integer"}, "Other": {"type": ["string", "null"]}},
        {"Foo": 7, "Other": None},
        transforms={"lower": True, "quote": True},
        existing=[
            bigquery.SchemaField("foo", "INTEGER"),
            bigquery.SchemaField("Historical", "STRING"),
        ],
    )
    assert result.exit_code == 0, (result.exception, result.output)
    assert len(loads) == 1
    assert json.loads(result.stdout)["done"] is True
    assert loads[0]["foo"] == 7 and loads[0]["other"] is None
    assert len(mutations) == 1 and mutations[0][0] == "update"
    fields = [f["name"] for f in mutations[0][1]]
    assert fields[:2] == ["foo", "Historical"] and "other" in fields and "Foo" not in fields
