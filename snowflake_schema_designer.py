"""Snowflake schema designer — star/snowflake schema modelling, SCD Type 2, clustering governance, cost controls."""

from __future__ import annotations
from dataclasses import dataclass, field
from enum import Enum
from typing import Optional


class TableType(Enum):
    FACT = "fact"
    DIMENSION = "dimension"
    AGGREGATE = "aggregate"
    STAGING = "staging"
    BRIDGE = "bridge"


class ScdType(Enum):
    TYPE_1 = "type_1"
    TYPE_2 = "type_2"
    TYPE_3 = "type_3"
    NONE = "none"


class WarehouseSize(Enum):
    X_SMALL = "x-small"
    SMALL = "small"
    MEDIUM = "medium"
    LARGE = "large"
    X_LARGE = "x-large"


WAREHOUSE_CREDITS_PER_HOUR = {
    WarehouseSize.X_SMALL: 1,
    WarehouseSize.SMALL: 2,
    WarehouseSize.MEDIUM: 4,
    WarehouseSize.LARGE: 8,
    WarehouseSize.X_LARGE: 16,
}


@dataclass
class SnowflakeTable:
    table_id: str
    name: str
    schema_name: str
    database: str
    table_type: TableType
    scd_type: ScdType = ScdType.NONE
    clustering_keys: list[str] = field(default_factory=list)
    row_count: int = 0
    size_gb: float = 0.0
    is_active: bool = True

    def is_large(self, threshold_gb: float = 10.0) -> bool:
        return self.size_gb > threshold_gb

    def needs_clustering(self, row_threshold: int = 10_000_000) -> bool:
        return self.row_count > row_threshold and len(self.clustering_keys) == 0

    def fully_qualified_name(self) -> str:
        return f"{self.database}.{self.schema_name}.{self.name}"

    def has_history_tracking(self) -> bool:
        return self.scd_type == ScdType.TYPE_2


@dataclass
class Scd2Record:
    surrogate_key: str
    natural_key: str
    attribute_hash: str
    effective_from: str
    effective_to: Optional[str] = None
    is_current: bool = True

    def expire(self, effective_to: str) -> None:
        self.effective_to = effective_to
        self.is_current = False

    def is_expired(self) -> bool:
        return not self.is_current


@dataclass
class WarehouseConfig:
    warehouse_id: str
    name: str
    size: WarehouseSize
    auto_suspend_seconds: int = 300
    auto_resume: bool = True
    min_cluster_count: int = 1
    max_cluster_count: int = 1

    def credits_per_hour(self) -> float:
        return WAREHOUSE_CREDITS_PER_HOUR[self.size] * self.max_cluster_count

    def is_multi_cluster(self) -> bool:
        return self.max_cluster_count > 1

    def is_cost_optimised(self) -> bool:
        return self.auto_suspend_seconds <= 300 and self.auto_resume

    def daily_max_cost_credits(self, hours_active: float = 8.0) -> float:
        return round(self.credits_per_hour() * hours_active, 2)


class SnowflakeSchemaDesigner:
    """Designs and governs Snowflake star/snowflake schemas with SCD Type 2 and cost controls."""

    def __init__(self, database: str):
        self.database = database
        self._tables: dict[str, SnowflakeTable] = {}
        self._warehouses: dict[str, WarehouseConfig] = {}
        self._scd2_records: dict[str, list[Scd2Record]] = {}

    def register_table(self, table: SnowflakeTable) -> None:
        self._tables[table.table_id] = table

    def register_warehouse(self, wh: WarehouseConfig) -> None:
        self._warehouses[wh.warehouse_id] = wh

    def get_table(self, table_id: str) -> Optional[SnowflakeTable]:
        return self._tables.get(table_id)

    def get_warehouse(self, warehouse_id: str) -> Optional[WarehouseConfig]:
        return self._warehouses.get(warehouse_id)

    def fact_tables(self) -> list[SnowflakeTable]:
        return [t for t in self._tables.values() if t.table_type == TableType.FACT]

    def dimension_tables(self) -> list[SnowflakeTable]:
        return [t for t in self._tables.values() if t.table_type == TableType.DIMENSION]

    def tables_needing_clustering(self) -> list[SnowflakeTable]:
        return [t for t in self._tables.values() if t.needs_clustering()]

    def large_tables(self, threshold_gb: float = 10.0) -> list[SnowflakeTable]:
        return [t for t in self._tables.values() if t.is_large(threshold_gb)]

    def upsert_scd2(self, table_id: str, natural_key: str,
                    new_hash: str, new_surrogate: str, as_of: str) -> str:
        records = self._scd2_records.setdefault(table_id, [])
        current = next((r for r in records if r.natural_key == natural_key and r.is_current), None)
        if current is None:
            records.append(Scd2Record(new_surrogate, natural_key, new_hash, as_of))
            return "inserted"
        if current.attribute_hash == new_hash:
            return "no_change"
        current.expire(as_of)
        records.append(Scd2Record(new_surrogate, natural_key, new_hash, as_of))
        return "updated"

    def current_scd2_record(self, table_id: str, natural_key: str) -> Optional[Scd2Record]:
        records = self._scd2_records.get(table_id, [])
        return next((r for r in records if r.natural_key == natural_key and r.is_current), None)

    def scd2_history(self, table_id: str, natural_key: str) -> list[Scd2Record]:
        return [r for r in self._scd2_records.get(table_id, []) if r.natural_key == natural_key]

    def cost_governance_report(self) -> dict:
        oversized = [
            w for w in self._warehouses.values()
            if not w.is_cost_optimised()
        ]
        total_daily_credits = sum(
            w.daily_max_cost_credits() for w in self._warehouses.values()
        )
        return {
            "total_warehouses": len(self._warehouses),
            "non_cost_optimised": len(oversized),
            "total_daily_max_credits": round(total_daily_credits, 2),
            "warehouses_needing_review": [w.warehouse_id for w in oversized],
        }

    def schema_summary(self) -> dict:
        return {
            "database": self.database,
            "total_tables": len(self._tables),
            "fact_tables": len(self.fact_tables()),
            "dimension_tables": len(self.dimension_tables()),
            "tables_needing_clustering": len(self.tables_needing_clustering()),
            "large_tables_10gb": len(self.large_tables()),
            "scd2_tables": len(self._scd2_records),
        }
