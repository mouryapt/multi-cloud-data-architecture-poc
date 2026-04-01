"""Tests for Multi-Cloud Data Architecture POC — data platform, Snowflake schema, BigQuery architect."""

import pytest
from data_platform_architect import (
    DataPlatformArchitect, SchemaDefinition, ColumnDefinition, DataContract,
    DataLayer, PlatformType, DataContractStatus, QualityCheckResult,
    SchemaChangeType,
)
from snowflake_schema_designer import (
    SnowflakeSchemaDesigner, SnowflakeTable, WarehouseConfig, Scd2Record,
    TableType, ScdType as SnowScdType, WarehouseSize,
)
from bigquery_architect import (
    BigQueryArchitect, BqTable, MaterializedView, FreshnessMonitor,
    PartitionType, ClusteringStrategy, MaterializedViewStatus, FreshnessStatus,
)


# ─── Fixtures ────────────────────────────────────────────────────────────────

@pytest.fixture
def architect():
    arch = DataPlatformArchitect("RetailPlatform", [PlatformType.DATABRICKS, PlatformType.SNOWFLAKE])

    # Raw layer schemas
    raw_orders = SchemaDefinition("schema-raw-orders", DataLayer.RAW, "order-service")
    raw_orders.add_column(ColumnDefinition("order_id", "string", nullable=False))
    raw_orders.add_column(ColumnDefinition("customer_id", "string", nullable=False, is_pii=True))
    raw_orders.add_column(ColumnDefinition("order_date", "date", nullable=False))
    raw_orders.add_column(ColumnDefinition("total_amount", "decimal", nullable=True))
    arch.register_schema(raw_orders)

    raw_products = SchemaDefinition("schema-raw-products", DataLayer.RAW, "product-catalog")
    raw_products.add_column(ColumnDefinition("product_id", "string", nullable=False))
    raw_products.add_column(ColumnDefinition("product_name", "string"))
    raw_products.add_column(ColumnDefinition("category", "string"))
    arch.register_schema(raw_products)

    # Generic layer schema
    generic_orders = SchemaDefinition("schema-generic-orders", DataLayer.GENERIC, "order-service")
    generic_orders.add_column(ColumnDefinition("order_id", "string", nullable=False))
    generic_orders.add_column(ColumnDefinition("customer_id", "string", nullable=False, is_pii=True))
    generic_orders.add_column(ColumnDefinition("order_date", "date", nullable=False))
    generic_orders.add_column(ColumnDefinition("total_amount", "decimal"))
    generic_orders.add_column(ColumnDefinition("load_timestamp", "timestamp"))
    arch.register_schema(generic_orders)

    # Business layer schema
    biz_orders = SchemaDefinition("schema-biz-orders", DataLayer.BUSINESS, "order-service")
    biz_orders.add_column(ColumnDefinition("order_key", "bigint", nullable=False))
    biz_orders.add_column(ColumnDefinition("customer_key", "bigint", nullable=False))
    biz_orders.add_column(ColumnDefinition("order_date_key", "int", nullable=False))
    biz_orders.add_column(ColumnDefinition("total_amount", "decimal"))
    arch.register_schema(biz_orders)

    # Contracts
    contract1 = DataContract("ctr-001", "order-service", DataLayer.RAW,
                              raw_orders, sla_latency_minutes=30, expected_row_count_min=100)
    contract1.activate()
    arch.register_contract(contract1)

    contract2 = DataContract("ctr-002", "product-catalog", DataLayer.RAW,
                              raw_products, sla_latency_minutes=60, expected_row_count_min=50)
    contract2.activate()
    arch.register_contract(contract2)

    contract3 = DataContract("ctr-003", "legacy-oms", DataLayer.GENERIC,
                              generic_orders, sla_latency_minutes=120)
    arch.register_contract(contract3)  # DRAFT — not activated

    return arch


@pytest.fixture
def sf_designer():
    designer = SnowflakeSchemaDesigner("RETAIL_DW")

    tables = [
        SnowflakeTable("t1", "FACT_ORDERS", "SALES", "RETAIL_DW", TableType.FACT,
                       clustering_keys=["ORDER_DATE", "REGION"], row_count=500_000_000, size_gb=250.0),
        SnowflakeTable("t2", "DIM_CUSTOMER", "SALES", "RETAIL_DW", TableType.DIMENSION,
                       SnowScdType.TYPE_2, row_count=5_000_000, size_gb=2.0),
        SnowflakeTable("t3", "DIM_PRODUCT", "SALES", "RETAIL_DW", TableType.DIMENSION,
                       SnowScdType.TYPE_2, row_count=200_000, size_gb=0.5),
        SnowflakeTable("t4", "AGG_DAILY_SALES", "ANALYTICS", "RETAIL_DW", TableType.AGGREGATE,
                       row_count=365_000, size_gb=0.2),
        SnowflakeTable("t5", "FACT_RETURNS", "SALES", "RETAIL_DW", TableType.FACT,
                       row_count=15_000_000, size_gb=8.0),  # needs clustering
    ]
    for t in tables:
        designer.register_table(t)

    whs = [
        WarehouseConfig("wh-1", "ANALYTICS_WH", WarehouseSize.MEDIUM,
                        auto_suspend_seconds=300, auto_resume=True, max_cluster_count=2),
        WarehouseConfig("wh-2", "ETL_WH", WarehouseSize.LARGE,
                        auto_suspend_seconds=600, auto_resume=True, max_cluster_count=1),  # not optimised (600s suspend)
        WarehouseConfig("wh-3", "BI_WH", WarehouseSize.SMALL,
                        auto_suspend_seconds=60, auto_resume=True, max_cluster_count=1),
    ]
    for wh in whs:
        designer.register_warehouse(wh)

    return designer


@pytest.fixture
def bq_arch():
    arch = BigQueryArchitect("retail-analytics")

    tables = [
        BqTable("transactions", "ecommerce", "retail-analytics",
                PartitionType.DATE, "transaction_date", partition_expiry_days=365,
                clustering_columns=["customer_id", "product_category"],
                clustering_strategy=ClusteringStrategy.FILTER_COLUMN,
                row_count=2_000_000_000, size_gb=800.0),
        BqTable("products", "ecommerce", "retail-analytics",
                row_count=500_000, size_gb=0.3),  # no partition needed (small)
        BqTable("customer_events", "ecommerce", "retail-analytics",
                PartitionType.TIMESTAMP, "event_timestamp",
                row_count=500_000_000, size_gb=200.0),
        BqTable("inventory_snapshots", "supply_chain", "retail-analytics",
                row_count=50_000_000, size_gb=12.0),  # needs partitioning
        BqTable("store_performance", "analytics", "retail-analytics",
                row_count=2_000_000, size_gb=1.5),  # needs clustering
    ]
    for t in tables:
        arch.register_table(t)

    mvs = [
        MaterializedView("mv-1", "analytics", "retail-analytics", "transactions",
                         refresh_interval_minutes=60, last_refresh_lag_minutes=45,
                         query_count_daily=120),
        MaterializedView("mv-2", "analytics", "retail-analytics", "transactions",
                         refresh_interval_minutes=30, last_refresh_lag_minutes=90,  # stale
                         query_count_daily=25),
        MaterializedView("mv-3", "analytics", "retail-analytics", "customer_events",
                         refresh_interval_minutes=120, last_refresh_lag_minutes=50,
                         query_count_daily=3),  # not high value
    ]
    for mv in mvs:
        arch.register_materialized_view(mv)

    monitors = [
        FreshnessMonitor("mon-1", "transactions", "ecommerce", expected_freshness_minutes=60,
                         current_lag_minutes=55),
        FreshnessMonitor("mon-2", "inventory_snapshots", "supply_chain", expected_freshness_minutes=30,
                         current_lag_minutes=80, alert_threshold_pct=150.0),  # critical (80/30=266%)
        FreshnessMonitor("mon-3", "customer_events", "ecommerce", expected_freshness_minutes=15,
                         current_lag_minutes=18, alert_threshold_pct=150.0),  # stale (18/15=120%)
    ]
    for m in monitors:
        arch.register_freshness_monitor(m)

    return arch


# ─── ColumnDefinition ────────────────────────────────────────────────────────

class TestColumnDefinition:
    def test_compatible_same_type(self):
        c1 = ColumnDefinition("id", "string")
        c2 = ColumnDefinition("id", "string")
        assert c1.is_compatible_with(c2) is True

    def test_compatible_numeric_types(self):
        c1 = ColumnDefinition("amount", "int")
        c2 = ColumnDefinition("amount", "bigint")
        assert c1.is_compatible_with(c2) is True

    def test_incompatible_different_types(self):
        c1 = ColumnDefinition("flag", "boolean")
        c2 = ColumnDefinition("flag", "string")
        assert c1.is_compatible_with(c2) is False

    def test_different_names_incompatible(self):
        c1 = ColumnDefinition("id", "string")
        c2 = ColumnDefinition("uid", "string")
        assert c1.is_compatible_with(c2) is False


# ─── SchemaDefinition ────────────────────────────────────────────────────────

class TestSchemaDefinition:
    def test_pii_columns(self, architect):
        schema = architect.get_schema("schema-raw-orders")
        pii = schema.pii_columns()
        assert len(pii) == 1
        assert pii[0].name == "customer_id"

    def test_column_names(self, architect):
        schema = architect.get_schema("schema-raw-products")
        assert "product_id" in schema.column_names()
        assert "category" in schema.column_names()

    def test_detect_drift_add_column(self, architect):
        existing = architect.get_schema("schema-raw-orders")
        incoming = SchemaDefinition("incoming", DataLayer.RAW, "order-service")
        for col in existing.columns:
            incoming.add_column(col)
        incoming.add_column(ColumnDefinition("discount_amount", "decimal"))
        drifts = existing.detect_drift(incoming)
        assert len(drifts) == 1
        assert drifts[0]["type"] == SchemaChangeType.ADD_COLUMN.value

    def test_detect_drift_drop_column(self, architect):
        existing = architect.get_schema("schema-raw-orders")
        incoming = SchemaDefinition("inc", DataLayer.RAW, "order-service")
        # Only add 3 of the 4 columns
        for col in existing.columns[:3]:
            incoming.add_column(col)
        drifts = existing.detect_drift(incoming)
        assert any(d["type"] == SchemaChangeType.DROP_COLUMN.value for d in drifts)

    def test_detect_drift_no_change(self, architect):
        schema = architect.get_schema("schema-raw-orders")
        drifts = schema.detect_drift(schema)
        assert len(drifts) == 0

    def test_detect_drift_type_change(self):
        schema = SchemaDefinition("s1", DataLayer.RAW, "sys")
        schema.add_column(ColumnDefinition("flag", "boolean"))
        incoming = SchemaDefinition("s2", DataLayer.RAW, "sys")
        incoming.add_column(ColumnDefinition("flag", "string"))
        drifts = schema.detect_drift(incoming)
        assert any(d["type"] == SchemaChangeType.TYPE_CHANGE.value for d in drifts)


# ─── DataContract ────────────────────────────────────────────────────────────

class TestDataContract:
    def test_activate_from_draft(self, architect):
        contract = architect.get_contract("ctr-003")
        result = contract.activate()
        assert result is True
        assert contract.status == DataContractStatus.ACTIVE

    def test_activate_fails_if_already_active(self, architect):
        contract = architect.get_contract("ctr-001")
        assert contract.activate() is False

    def test_deprecate_active_contract(self, architect):
        contract = architect.get_contract("ctr-001")
        assert contract.deprecate() is True
        assert contract.status == DataContractStatus.DEPRECATED

    def test_deprecate_fails_if_not_active(self, architect):
        contract = architect.get_contract("ctr-003")  # DRAFT
        assert contract.deprecate() is False

    def test_validate_payload_pass(self, architect):
        contract = architect.get_contract("ctr-001")
        result = contract.validate_payload(500, 10)
        assert result == QualityCheckResult.PASS

    def test_validate_payload_warn_near_sla(self, architect):
        contract = architect.get_contract("ctr-001")
        # SLA = 30min, 80% = 24min, warn at > 24min
        result = contract.validate_payload(500, 25)
        assert result == QualityCheckResult.WARN

    def test_validate_payload_fail_over_sla(self, architect):
        contract = architect.get_contract("ctr-001")
        result = contract.validate_payload(500, 45)
        assert result == QualityCheckResult.FAIL

    def test_validate_payload_fail_low_rows(self, architect):
        contract = architect.get_contract("ctr-001")
        result = contract.validate_payload(50, 5)  # below min 100 rows
        assert result == QualityCheckResult.FAIL


# ─── DataPlatformArchitect ───────────────────────────────────────────────────

class TestDataPlatformArchitect:
    def test_schemas_for_raw_layer(self, architect):
        raw = architect.schemas_for_layer(DataLayer.RAW)
        assert len(raw) == 2

    def test_schemas_for_business_layer(self, architect):
        biz = architect.schemas_for_layer(DataLayer.BUSINESS)
        assert len(biz) == 1

    def test_active_contracts(self, architect):
        active = architect.active_contracts()
        assert len(active) == 2

    def test_pii_exposure_summary(self, architect):
        pii = architect.pii_exposure_summary()
        assert DataLayer.RAW.value in pii
        raw_pii = pii[DataLayer.RAW.value]
        assert any("customer_id" in entry for entry in raw_pii)

    def test_evolve_schema_add_column(self, architect):
        schema = architect.get_schema("schema-raw-products")
        incoming = SchemaDefinition("inc", DataLayer.RAW, "product-catalog")
        for col in schema.columns:
            incoming.add_column(col)
        incoming.add_column(ColumnDefinition("price", "decimal"))
        result = architect.evolve_schema("schema-raw-products", incoming)
        assert result["status"] == "evolved"
        assert schema.get_column("price") is not None
        assert schema.version == 2

    def test_evolve_schema_no_change(self, architect):
        schema = architect.get_schema("schema-raw-orders")
        result = architect.evolve_schema("schema-raw-orders", schema)
        assert result["status"] == "no_change"

    def test_evolve_schema_breaking_change(self, architect):
        schema = architect.get_schema("schema-raw-orders")
        incoming = SchemaDefinition("inc", DataLayer.RAW, "order-service")
        for col in schema.columns:
            if col.name != "total_amount":
                incoming.add_column(col)
        incoming.add_column(ColumnDefinition("total_amount", "string"))  # type change
        result = architect.evolve_schema("schema-raw-orders", incoming)
        assert result["status"] == "breaking_change_detected"
        assert len(result["breaking_changes"]) == 1

    def test_platform_summary_structure(self, architect):
        summary = architect.platform_summary()
        assert "total_schemas" in summary
        assert "total_contracts" in summary
        assert "active_contracts" in summary

    def test_platform_summary_values(self, architect):
        summary = architect.platform_summary()
        assert summary["total_schemas"] == 4
        assert summary["total_contracts"] == 3
        assert summary["active_contracts"] == 2


# ─── SnowflakeTable ───────────────────────────────────────────────────────────

class TestSnowflakeTable:
    def test_is_large(self, sf_designer):
        fact = sf_designer.get_table("t1")
        assert fact.is_large() is True

    def test_not_large_small_table(self, sf_designer):
        dim = sf_designer.get_table("t3")
        assert dim.is_large() is False

    def test_needs_clustering_true(self, sf_designer):
        returns = sf_designer.get_table("t5")
        assert returns.needs_clustering() is True

    def test_needs_clustering_false_already_clustered(self, sf_designer):
        fact = sf_designer.get_table("t1")
        assert fact.needs_clustering() is False

    def test_has_history_tracking(self, sf_designer):
        dim_cust = sf_designer.get_table("t2")
        assert dim_cust.has_history_tracking() is True

    def test_fully_qualified_name(self, sf_designer):
        table = sf_designer.get_table("t1")
        assert table.fully_qualified_name() == "RETAIL_DW.SALES.FACT_ORDERS"


# ─── SnowflakeSchemaDesigner ─────────────────────────────────────────────────

class TestSnowflakeSchemaDesigner:
    def test_fact_tables_count(self, sf_designer):
        assert len(sf_designer.fact_tables()) == 2

    def test_dimension_tables_count(self, sf_designer):
        assert len(sf_designer.dimension_tables()) == 2

    def test_tables_needing_clustering(self, sf_designer):
        nc = sf_designer.tables_needing_clustering()
        assert len(nc) == 1
        assert nc[0].table_id == "t5"

    def test_large_tables(self, sf_designer):
        large = sf_designer.large_tables(threshold_gb=10.0)
        assert len(large) == 1  # only t1 (250GB); t5 is 8GB which is not > 10GB

    def test_scd2_insert(self, sf_designer):
        action = sf_designer.upsert_scd2("t2", "cust-001", "hash-aaa", "sk-001", "2026-01-01")
        assert action == "inserted"
        rec = sf_designer.current_scd2_record("t2", "cust-001")
        assert rec is not None
        assert rec.is_current is True

    def test_scd2_no_change(self, sf_designer):
        sf_designer.upsert_scd2("t2", "cust-002", "hash-bbb", "sk-002", "2026-01-01")
        action = sf_designer.upsert_scd2("t2", "cust-002", "hash-bbb", "sk-002b", "2026-01-02")
        assert action == "no_change"

    def test_scd2_update_creates_new_record(self, sf_designer):
        sf_designer.upsert_scd2("t2", "cust-003", "hash-ccc", "sk-003", "2026-01-01")
        action = sf_designer.upsert_scd2("t2", "cust-003", "hash-ddd", "sk-004", "2026-02-01")
        assert action == "updated"
        rec = sf_designer.current_scd2_record("t2", "cust-003")
        assert rec.surrogate_key == "sk-004"
        history = sf_designer.scd2_history("t2", "cust-003")
        assert len(history) == 2

    def test_scd2_history_expired_record(self, sf_designer):
        sf_designer.upsert_scd2("t2", "cust-004", "hash-eee", "sk-005", "2026-01-01")
        sf_designer.upsert_scd2("t2", "cust-004", "hash-fff", "sk-006", "2026-03-01")
        history = sf_designer.scd2_history("t2", "cust-004")
        expired = [r for r in history if r.is_expired()]
        assert len(expired) == 1

    def test_cost_governance_report(self, sf_designer):
        report = sf_designer.cost_governance_report()
        assert report["total_warehouses"] == 3
        # wh-2 has 600s suspend (not optimised)
        assert report["non_cost_optimised"] == 1
        assert "wh-2" in report["warehouses_needing_review"]

    def test_warehouse_credits_per_hour(self, sf_designer):
        wh = sf_designer.get_warehouse("wh-1")
        # MEDIUM = 4 credits/hr * 2 clusters = 8
        assert wh.credits_per_hour() == 8

    def test_schema_summary_structure(self, sf_designer):
        summary = sf_designer.schema_summary()
        assert "total_tables" in summary
        assert "fact_tables" in summary
        assert "tables_needing_clustering" in summary


# ─── BqTable ────────────────────────────────────────────────────────────────

class TestBqTable:
    def test_is_partitioned(self, bq_arch):
        t = bq_arch.get_table("transactions")
        assert t.is_partitioned() is True

    def test_not_partitioned(self, bq_arch):
        t = bq_arch.get_table("products")
        assert t.is_partitioned() is False

    def test_is_clustered(self, bq_arch):
        t = bq_arch.get_table("transactions")
        assert t.is_clustered() is True

    def test_needs_partitioning_large_unpartitioned(self, bq_arch):
        t = bq_arch.get_table("inventory_snapshots")
        assert t.needs_partitioning(size_threshold_gb=1.0) is True

    def test_no_partitioning_needed_small(self, bq_arch):
        t = bq_arch.get_table("products")
        assert t.needs_partitioning(size_threshold_gb=1.0) is False

    def test_needs_clustering(self, bq_arch):
        t = bq_arch.get_table("store_performance")
        assert t.needs_clustering() is True

    def test_clustering_valid_max_4(self):
        t = BqTable("t1", "ds", "proj", clustering_columns=["a", "b", "c", "d"])
        assert t.clustering_valid() is True

    def test_clustering_invalid_over_4(self):
        t = BqTable("t1", "ds", "proj", clustering_columns=["a", "b", "c", "d", "e"])
        assert t.clustering_valid() is False

    def test_fully_qualified_id(self, bq_arch):
        t = bq_arch.get_table("transactions")
        assert t.fully_qualified_id() == "retail-analytics.ecommerce.transactions"


# ─── MaterializedView ────────────────────────────────────────────────────────

class TestMaterializedView:
    def test_is_stale_true(self, bq_arch):
        mv = bq_arch.get_materialized_view("mv-2")
        assert mv.is_stale() is True

    def test_is_stale_false(self, bq_arch):
        mv = bq_arch.get_materialized_view("mv-1")
        assert mv.is_stale() is False

    def test_staleness_ratio(self, bq_arch):
        mv = bq_arch.get_materialized_view("mv-2")
        # 90/30 = 3.0
        assert mv.staleness_ratio() == pytest.approx(3.0)

    def test_is_high_value_true(self, bq_arch):
        mv = bq_arch.get_materialized_view("mv-1")
        assert mv.is_high_value() is True

    def test_is_high_value_false(self, bq_arch):
        mv = bq_arch.get_materialized_view("mv-3")
        assert mv.is_high_value() is False

    def test_refresh_updates_status(self, bq_arch):
        mv = bq_arch.get_materialized_view("mv-1")
        status = mv.refresh(lag_minutes=90)
        assert status == MaterializedViewStatus.STALE


# ─── FreshnessMonitor ────────────────────────────────────────────────────────

class TestFreshnessMonitor:
    def test_fresh_status(self, bq_arch):
        m = bq_arch._freshness_monitors["mon-1"]
        assert m.freshness_status() == FreshnessStatus.FRESH

    def test_critical_status(self, bq_arch):
        m = bq_arch._freshness_monitors["mon-2"]
        # 80/30 = 266% > 150% threshold
        assert m.freshness_status() == FreshnessStatus.CRITICAL

    def test_stale_status(self, bq_arch):
        m = bq_arch._freshness_monitors["mon-3"]
        # 18/15 = 120%, between 100% and 150%
        assert m.freshness_status() == FreshnessStatus.STALE

    def test_lag_ratio_pct(self, bq_arch):
        m = bq_arch._freshness_monitors["mon-2"]
        assert m.lag_ratio_pct() == pytest.approx(266.7, abs=0.1)

    def test_update_lag(self, bq_arch):
        m = bq_arch._freshness_monitors["mon-1"]
        status = m.update_lag(100)
        assert status == FreshnessStatus.CRITICAL


# ─── BigQueryArchitect ───────────────────────────────────────────────────────

class TestBigQueryArchitect:
    def test_tables_needing_partitioning(self, bq_arch):
        tnp = bq_arch.tables_needing_partitioning(threshold_gb=1.0)
        ids = [t.table_id for t in tnp]
        assert "inventory_snapshots" in ids
        assert "transactions" not in ids  # already partitioned

    def test_tables_needing_clustering(self, bq_arch):
        tnc = bq_arch.tables_needing_clustering()
        ids = [t.table_id for t in tnc]
        assert "store_performance" in ids

    def test_stale_materialized_views(self, bq_arch):
        stale = bq_arch.stale_materialized_views()
        assert len(stale) == 1
        assert stale[0].view_id == "mv-2"

    def test_high_value_materialized_views(self, bq_arch):
        hv = bq_arch.high_value_materialized_views()
        view_ids = [mv.view_id for mv in hv]
        assert "mv-1" in view_ids
        assert "mv-2" in view_ids
        assert "mv-3" not in view_ids

    def test_critical_freshness_alerts(self, bq_arch):
        alerts = bq_arch.critical_freshness_alerts()
        assert len(alerts) == 1
        assert alerts[0].monitor_id == "mon-2"

    def test_stale_freshness_monitors(self, bq_arch):
        stale = bq_arch.stale_freshness_monitors()
        assert len(stale) == 2  # mon-2 (critical) and mon-3 (stale)

    def test_architecture_recommendations_not_empty(self, bq_arch):
        recs = bq_arch.architecture_recommendations()
        assert len(recs) > 0

    def test_platform_summary_structure(self, bq_arch):
        summary = bq_arch.platform_summary()
        assert "partitioned_tables" in summary
        assert "stale_views" in summary
        assert "critical_freshness_alerts" in summary

    def test_platform_summary_values(self, bq_arch):
        summary = bq_arch.platform_summary()
        assert summary["total_tables"] == 5
        assert summary["partitioned_tables"] == 2
        assert summary["materialized_views"] == 3
        assert summary["stale_views"] == 1
        assert summary["critical_freshness_alerts"] == 1
