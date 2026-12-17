# Xatu CBT

## Overview

Xatu CBT contains the models and tests for the [xatu](https://github.com/ethpandaops/xatu) project. [CBT](https://github.com/ethpandaops/cbt) is a lightweight clickhouse only tool, similar to DBT/sqlmesh, that allows you to define models and run them against a clickhouse database to perform transformations.

## Quirks

- Models are defined once but reused for multiple ethereum networks.
- [Migrations](./migrations) are database-agnostic: write unqualified table names, use `currentDatabase()` as the database arg of `Distributed` engines, and keep the `{database}` macro in `Replicated*` ZooKeeper paths. The target database is chosen at apply time via the connection's `database=` (one set of files builds every network's database) — do NOT hardcode or template a database name.
- Models must just reference tables in the same database, as we want to be able to reuse the models across many networks.
- Tests run against a network, not a specific fork.

## File Organisation

- `models/external` - contains the external models in a flat file structure where the file name is the table name.
- `models/transformations` - contains the transformations models in a flat file structure where the file name is the table name.
- `migrations` - database agnostic [go-migrate](https://github.com/golang-migrate/migrate) migrations that are run against the database.
- `tests/${network}/models` - contains the test definitions for models per network.

## Testing

The following structure is expected for each network:

```
tests/
├── ${network}/
│   ├── models/                    # Test definitions
│   │   └── canonical_beacon_block.yaml
│   └── datasets/                  # Fixtures shared by several tests
│       └── clients_blocks.yaml
```

- Each network **MUST** have a file for every model being tested in the models directory.
- A test can name a dataset (`dataset: clients_blocks`) instead of listing each fixture. It loads the dataset's tables its models read; its own `external_data` entries replace the dataset's and always load. List a table in `external_data` too when only an external model's bounds query reads it, as `canonical_beacon_block_withdrawal` reads `canonical_beacon_block`. Prefer a dataset when models are compared with each other, so they all see one window.
- `extra_models: [other_model]` runs other models, and their dependencies, in the same databases as the tested model, so assertions can compare their tables.
- `skip_wait: [model]` lists transformations in the test's graph that its fixtures can never drive, such as a fill buffer longer than the fixture window. The harness doesn't wait for them and counts them as complete for their dependents. Give the reason in a comment, and remove the entry once the fixtures cover the model.
- `tests/${network}/snapshots.yaml` maps transformations that collect from live sources, such as GitHub, to parquet copies of their tables. Every other test loads the copy and runs a no-op in place of the transformation, so its results stay fixed; the transformation's own test still collects live. `scripts/export_client_release_snapshots.sh` refreshes the client release copies: run it after any schema change to `dim_client_release` or `dim_client_commit`, and upload each refresh under its new dated name, since the parquet cache keys files by URL and would keep serving an overwritten one.

### CLI

```bash
# Test all models for a network
xatu-cbt test all --network mainnet

# Test specific models
xatu-cbt test models fct_block --network mainnet
xatu-cbt test models fct_block,fct_attestation --network mainnet
```

## Models

### External Models

- Defines an external data source for transformations and provides SQL on how to get the current bounds of the data available as min/max integers.
- While we create views for each `default.table` to `$network.table` in the [migrations](./migrations), for performance reasons we do not use that for the external model definitions.
- External models should be filtered by the primary partition column for incremental scanning.
- For DateTime columns, we should use the `toUnixTimestamp` function to convert to a Unix timestamp integer as CBT expects integers for min/max bounds.
- CBT (v0.1.8+) renders incremental scans as full scans (`is_full_scan`) while the cached max or `previous_max` is zero, so `is_incremental_scan` templates can rely on `previous_max` being set and tables that start empty pick up their first rows on the next incremental interval.

#### Example

```sql
---
table: beacon_api_eth_v1_events_block
cache:
  incremental_scan_interval: 5s
  full_scan_interval: 24h
---
SELECT
    toUnixTimestamp(min(slot_start_date_time)) as min,
    toUnixTimestamp(max(slot_start_date_time)) as max
-- Use the default database as predicate pushdown does not work with views.
-- This gives 2-3x the performance.
-- Once we move the data into the mainnet database, we no longer need this.
FROM `default`.`{{ .self.table }}`
WHERE
    meta_network_name = 'mainnet'
{{ if .cache.is_incremental_scan }}
    AND (
      slot_start_date_time <= fromUnixTimestamp({{ .cache.previous_min }})
      OR slot_start_date_time >= fromUnixTimestamp({{ .cache.previous_max }})
    )
{{ end }}
```

### Transformations Models

- Transformation models should use the `$network.external_table` view if using an external model as a dependency.
- Model naming conventions are documented in [NAMING_CONVENTIONS.md](./NAMING_CONVENTIONS.md)
