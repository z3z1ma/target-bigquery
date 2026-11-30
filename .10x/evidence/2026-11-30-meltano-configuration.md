# Real offline Meltano configuration comparison

Source: main `a29e40a12a76e1f850ea682556ead14aaa621f81`; macOS arm64,
Python 3.12.8, Meltano 4.4.1, target Singer SDK 0.54.5.

Used the complete settings, namespace and capabilities from the
[Hub definition](https://github.com/meltano/hub/blob/main/_data/meltano/loaders/target-bigquery/z3z1ma.yml),
fetched November 30, 2026. YAML SHA256:
`ab856ccb6405e73c2dbe8c17ce5673ccc493ca1316c62f5885a99c51269bd6e6`.
All three selectors are `kind: string`; that alone does not imply list or boolean incompatibility.

An isolated custom plugin retained that metadata and replaced only installation
and executable selection with a local wrapper around the source TargetBigQuery.cli.
Real `meltano config print target-bigquery` and `meltano invoke target-bigquery`
ran with synthetic project/dataset values and empty stdin. The wrapper called the
original target constructor, observed the three resulting selector values and
called the production selection_matches for orders_current, orders_history and
customers. Cloud factories were guarded; a Python audit hook rejected network
connections and DNS. Telemetry was disabled. The subprocess environment contained
only synthetic configuration, tooling paths and probe output location.
Meltano strips PYTHONPATH for plugin execution, so the executable installed the
network guard explicitly before importing target code.

Each profile set upsert, overwrite and dedupe_before_upsert to the same value.
Direct comparisons used typed JSON files for YAML profiles and --config ENV for
environment profiles. All eight config-print, eight invoke and eight direct CLI
commands exited zero. Results were identical for all three selectors:

| Input | Meltano resolved value | Meltano selection | Direct selection |
| --- | --- | --- | --- |
| YAML `orders*` | string | current, history | current, history |
| YAML `orders*,!orders_history` | string | current | current |
| YAML true | boolean true | all three | all three |
| YAML false | boolean false | none | none |
| YAML list `[orders*, '!orders_history']` | array | current | current |
| ENV JSON array `["orders*","!orders_history"]` | string | current | current |
| ENV `false` | string | none | none |
| ENV `y` | string | all three | none |

The last difference is existing SDK boolean casting preserved deliberately by
#214. Recommend true/false rather than changing existing direct overwrite
behavior. No runtime correction is warranted by the other seven profiles.
This verifies config construction, target startup, selection parsing and empty
EOF, not ingestion, authentication, installed distribution packaging or cloud
persistence. No Singer records or cloud APIs were used. No upstream contact.

Primary contracts: [Meltano configuration](https://docs.meltano.com/guide/configuration/)
explains generated JSON and metadata; [SDK CLI](https://sdk.meltano.com/en/latest/implementation/cli.html#config)
explains direct ENV loading. Current online SDK docs describe 0.54.9; the observed
runtime above is explicitly 0.54.5. Initial probe failures from old Meltano CLI
argument ordering and stripped PYTHONPATH were setup errors, corrected before
these successful results.

Next gate: repeat this matrix when changing Hub metadata or upgrading the SDK,
particularly boolean aliases; do not infer compatibility from metadata types alone.
