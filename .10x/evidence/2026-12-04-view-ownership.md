# Generated view namespace — 2026-12-04

Base: e98df90661639b47d55d44562d2d6e6f7c0bb094 (#216). Public API confirmed exact
main CI 47142981642 success, zero open PRs and only issue #150 during this audit.
The old roadmap's local-only wording is corrected; no release action taken.

## Reproduction

New test_view_ownership.py invokes the real TargetBigQuery CLI with synthetic
SCHEMA/RECORD/STATE input and fixed batch ingestion. External BigQuery clients
are fake; gzip payloads and generated view SQL are real. A typed in-memory object
map starts empty. Views explicitly set Table._properties["type"] = "VIEW";
setting view_query alone does not set SDK table_type.

On unchanged main, both collision cases fail the desired early-rejection test;
four ordinary controls pass (2 failed, 4 passed in 51.43s):
- Foo-Bar then foo_bar_view: first table/view created; the second sink treats the
  first view as its table, creates foo_bar_view_view and reaches load-to-view.
- Reversed order: first table/view created; second table created before a
  CREATE OR REPLACE VIEW conflicts with the first table.

No STATE is emitted on those failures, but the first stream can have already
loaded in the first order. This is avoidable wrong-object traffic, not evidence
of successful table replacement or warehouse data loss.

## Correction and scope

Track (stream, object kind) by (project, dataset, object name) and claim the exact
resolved_table + '_view' name when generate_view is effective, before client
construction and destination operations. Normal same-owner/same-kind claims remain
idempotent. Table/view claims are distinct even for one owner. Existing table names
and view SQL are unchanged. Denormalized mode never generates/reserves a view.

Post-change initial run: 12 entry-point/ownership tests passed in 75.67s. A seventh
new unit case additionally checks same-stream kind distinction; final focused/full
results are recorded in the handoff. Independent review found no runtime blocker.
No remote PR or merge is claimed; fallback gh has no authenticated hosts.

Rejection does not roll back earlier writes/checkpoints. Pre-existing external
objects, generated staging tables and cross-run claims are separate scopes.
No cloud, spending, credentials, publishing, IAM or #150 operation.

## Primary contract

https://docs.cloud.google.com/bigquery/docs/reference/standard-sql/data-definition-language#create_view_statement

Google's CREATE VIEW arguments distinguish replacement of an existing view from
existence of another table resource with the same name; table/view object names
occupy the same dataset resource namespace. The fake boundary models invalid
load-to-view and view-over-table requests; no live server behavior was measured.

Google also documents logical views as read-only:
https://docs.cloud.google.com/bigquery/docs/views-intro#view_limitations

Final focused run: 255 passed in 76.51s (view and destination ownership, nested
schema, transform collision and core pure suites). Ruff and git diff --check pass.
The focused suite includes all seven new cases. Exact-head Python 3.10–3.12 CI
and post-merge verification remain integration gates, not claimed local results.

Full offline attempt: 733 passed, 15 skipped, 20 failed in 305.57s. The failures
are existing storage admission/creation and GCS backpressure process tests with
PermissionError [Errno 1] during Unix socket creation for multiprocessing resource
sharing. This is not a green full suite. The attempt collected the initial six
new CLI cases; the seventh kind-identity unit case was added afterward and passed
in the 255-test focused run. No process transport code or permissions were changed.
Mypy reports no issues in the two changed runtime modules.
