# Multi-Cloud Data Architecture POC

A Python proof-of-concept demonstrating enterprise multi-cloud data architecture across Databricks, Snowflake, and BigQuery — tiered data layer modelling, Snowflake SCD Type 2 schema design, and BigQuery partitioning/clustering strategy.

## Modules

### `data_platform_architect.py`
Multi-cloud data platform tiered architecture management:
- `DataPlatformArchitect` — platform summary, schema registration, data contract lifecycle, PII exposure reporting
- `SchemaDefinition` — tiered layer (RAW/GENERIC/BUSINESS/CONSUMPTION) schema management with drift detection
- `DataContract` — source-to-layer SLA contracts with payload validation (PASS/WARN/FAIL)

### `snowflake_schema_designer.py`
Snowflake star/snowflake schema design and governance:
- `SnowflakeSchemaDesigner` — FACT/DIMENSION/AGGREGATE table management, SCD Type 2 upsert engine
- `WarehouseConfig` — warehouse cost governance (auto-suspend, multi-cluster, credit calculation)
- `Scd2Record` — Type 2 history tracking with expiry and current record lookups

### `bigquery_architect.py`
BigQuery partitioning, clustering, and freshness monitoring:
- `BigQueryArchitect` — partition/clustering gap analysis, materialized view lifecycle, freshness alerting
- `BqTable` — partition type (DATE/TIMESTAMP/INTEGER_RANGE), clustering validation (max 4 columns)
- `MaterializedView` — staleness detection, staleness ratio, refresh lifecycle
- `FreshnessMonitor` — FRESH/STALE/CRITICAL freshness status with configurable alert thresholds

## Tests

```bash
pip install pytest
python -m pytest tests/ -v
```

73 tests covering all modules.

## Skills Demonstrated

- Multi-cloud data architecture across Databricks, Snowflake, and BigQuery
- Tiered data layer modelling (Raw → Generic → Business → Consumption)
- Metadata-driven schema management with drift detection and auto-evolution
- Snowflake SCD Type 2 history tracking and schema governance
- BigQuery partition and clustering strategy for retail-scale data
- Data contract validation with SLA enforcement
- Cost governance for Snowflake warehouses
