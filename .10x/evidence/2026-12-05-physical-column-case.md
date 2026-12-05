# Declared physical column case collisions — 2026-12-05

Base: 83073a2321dcac13b6d8bbe236ce23d9685ea1d0. The audit verified main CI
47366301226 succeeded on this merge, zero open PRs and only blocked issue #150.

## Contract and reproduction

[Google's schema troubleshooting reference](https://docs.cloud.google.com/bigquery/docs/troubleshoot-schemas#field_already_exists_in_schema)
explains that case-insensitive duplicate field names cause a schema error.

Actual TargetBigQuery CLI receives synthetic SCHEMA/RECORD/STATE input. A fake
BigQuery boundary inspects real SchemaField objects on create/update and rejects
ASCII case duplicates per sibling level. It does not perform warehouse operations.
Forty-eight cases span four ingestion methods, two schema resolvers, root/nested/
repeated RECORDs and empty/quote-only transforms. On base, all 48 reached an invalid
create request instead of local rejection; six controls/audit cases passed.

The separate existing-table audit supplied a destination Foo and incoming foo.
update_schema submitted both in a schema update, rejected by the fake boundary,
and emitted no STATE. This is a distinct unresolved gate, not a claimed correction.
It is recorded here rather than pinned as a permanent regression expecting a bug.

## Narrow correction

Only resolved physical field-name validation changes. At each sibling level,
ASCII A-Z are folded for collision comparison; emitted names are unchanged.
The check runs before destination mutation and reports stream, path and both names.
Record-key transformation and JSON serialization are unchanged. Resolved JSON
fallbacks are not traversed as physical RECORDs. Separate RECORD namespaces remain
independent. Unicode equivalence, generated-view aliases, existing-table casing
reconciliation and automatic rename/migration are outside scope.

The initial corrected run passed all 54 cases. Expanded permanent coverage replaces
the existing-table audit with resolved-JSON fallback and Unicode non-equivalence
controls, for 55 new tests. Fixed raw records, quote-only JSON keys, same exact
existing field names and actual top-level nullable additions retain successful
payloads and STATE after fake load success. Non-ASCII coverage proves only that this
patch introduces no additional Unicode equivalence rule, not server acceptance.

Independent source review found no blocker. Exact final focused/full results and
CI gates are recorded in the handoff. No live BigQuery, credentials, IAM, spending,
release or #150 action. Earlier persisted work is not rolled back by a later schema
error; fake API behavior does not establish live warehouse results.

Focused verification: 330 tests passed, including all 55 new cases plus nested
schema, transform-collision, JSON transport and core pure suites. Ruff, mypy on
the changed runtime module, and whitespace checks passed. Required exact-head
Python 3.10–3.12 CI and ordinary integration are still pending; no merge is claimed.
