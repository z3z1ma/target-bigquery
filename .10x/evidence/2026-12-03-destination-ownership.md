# Destination ownership — 2026-12-03

Base: 1e7cdd57fce9205bcfa152c21e8cc1b0daa428b9.

Real TargetBigQuery CLI with --input SCHEMA/RECORD/STATE, actual gzip batch
serialization and fake external BigQuery client reproduced distinct raw streams
Foo-Bar and foo_bar appending to the same normalized foo_bar table and emitting
STATE. Both fixed and denormalized modes reproduce; a custom sink with an identical
table_name does too. Before fix: 3 regression failures, 2 controls passed.

The narrow guard stores resolved (project, dataset, table) ownership on the target.
BaseBigQuerySink claims it before client construction/preflight/mutation. Same-stream
reuse is idempotent; distinct projects/datasets are independent. Destination naming
is unchanged. A deterministic error names both streams and the destination, and
explicitly says earlier writes/checkpoints are not rolled back.

After fix: initial five CLI cases pass; expanded ownership/compatibility suites
241 passed, and 33 column-transform collision tests passed after updating an old
fixture which passed target=None to supply a real target. Full-suite status is
recorded in the handoff; exact-head GitHub Python 3.10–3.12 matrix remains required.
Independent source review found no runtime blocker. No BigQuery traffic, credential
access, package publication, or release issue action. The fallback GitHub CLI has
no authenticated session, so no push/PR/merge is claimed here.

Scope: one target instance/run; no cross-run coordination, generated view/staging
name collision protection, rollback or global atomicity. The rejection test buffers
the first row, then rejects the second schema; it proves no later STATE for that
input, not reversal of work already persisted before a later collision. Fake client
success is not warehouse validation. Existing naming can still collide across runs.

Full offline attempt on Python 3.12 (before the fixture update): 722 passed,
15 skipped, 24 failed. Four failures were the target=None fixture, subsequently
fixed and verified by all 33 transform-collision tests. The other 20 failures
were existing process creation/admission/GCS backpressure tests with traceback
PermissionError [Errno 1] in socket.socket while multiprocessing.resource_sharer
creates its Unix Listener. No transport code was changed for this environment
restriction; those paths were not rerun as a separate investigation. This is not
a green full-suite result, nor a substitute for normal exact-head CI.

Final local validation: Ruff and diff whitespace checks pass; 241 focused tests
(including six ownership cases) and 33 transform-collision tests pass. GitHub CLI
auth status reports no logged-in hosts. No PR or remote commit was created.
