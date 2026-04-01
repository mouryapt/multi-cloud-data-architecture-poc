"""BigQuery architect — partition and clustering strategy, materialized view lifecycle, data freshness monitoring."""

from __future__ import annotations
from dataclasses import dataclass, field
from enum import Enum
from typing import Optional


class PartitionType(Enum):
    DATE = "date"
    TIMESTAMP = "timestamp"
    INTEGER_RANGE = "integer_range"
    INGESTION_TIME = "ingestion_time"
    NONE = "none"


class ClusteringStrategy(Enum):
    HIGH_CARDINALITY = "high_cardinality"
    FILTER_COLUMN = "filter_column"
    JOIN_KEY = "join_key"
    NONE = "none"


class MaterializedViewStatus(Enum):
    ACTIVE = "active"
    STALE = "stale"
    REFRESHING = "refreshing"
    ERROR = "error"


class FreshnessStatus(Enum):
    FRESH = "fresh"
    STALE = "stale"
    CRITICAL = "critical"


@dataclass
class BqTable:
    table_id: str
    dataset: str
    project: str
    partition_type: PartitionType = PartitionType.NONE
    partition_column: Optional[str] = None
    partition_expiry_days: Optional[int] = None
    clustering_columns: list[str] = field(default_factory=list)
    clustering_strategy: ClusteringStrategy = ClusteringStrategy.NONE
    row_count: int = 0
    size_gb: float = 0.0

    def fully_qualified_id(self) -> str:
        return f"{self.project}.{self.dataset}.{self.table_id}"

    def is_partitioned(self) -> bool:
        return self.partition_type != PartitionType.NONE

    def is_clustered(self) -> bool:
        return len(self.clustering_columns) > 0

    def needs_partitioning(self, size_threshold_gb: float = 1.0) -> bool:
        return not self.is_partitioned() and self.size_gb > size_threshold_gb

    def needs_clustering(self, row_threshold: int = 1_000_000) -> bool:
        return not self.is_clustered() and self.row_count > row_threshold

    def partition_pruning_effective(self) -> bool:
        return self.is_partitioned() and self.partition_column is not None

    def max_clustering_columns(self) -> int:
        return 4

    def clustering_valid(self) -> bool:
        return len(self.clustering_columns) <= self.max_clustering_columns()


@dataclass
class MaterializedView:
    view_id: str
    dataset: str
    project: str
    base_table_id: str
    refresh_interval_minutes: int = 60
    status: MaterializedViewStatus = MaterializedViewStatus.ACTIVE
    last_refresh_lag_minutes: int = 0
    enable_refresh: bool = True
    query_count_daily: int = 0

    def is_stale(self) -> bool:
        return self.last_refresh_lag_minutes > self.refresh_interval_minutes

    def staleness_ratio(self) -> float:
        if self.refresh_interval_minutes == 0:
            return 0.0
        return round(self.last_refresh_lag_minutes / self.refresh_interval_minutes, 2)

    def is_high_value(self, min_daily_queries: int = 5) -> bool:
        return self.query_count_daily >= min_daily_queries

    def refresh(self, lag_minutes: int) -> MaterializedViewStatus:
        self.last_refresh_lag_minutes = lag_minutes
        if lag_minutes > self.refresh_interval_minutes:
            self.status = MaterializedViewStatus.STALE
        else:
            self.status = MaterializedViewStatus.ACTIVE
        return self.status


@dataclass
class FreshnessMonitor:
    monitor_id: str
    table_id: str
    dataset: str
    expected_freshness_minutes: int
    current_lag_minutes: int = 0
    alert_threshold_pct: float = 150.0

    def freshness_status(self) -> FreshnessStatus:
        ratio = self.current_lag_minutes / self.expected_freshness_minutes * 100
        if ratio <= 100:
            return FreshnessStatus.FRESH
        if ratio <= self.alert_threshold_pct:
            return FreshnessStatus.STALE
        return FreshnessStatus.CRITICAL

    def lag_ratio_pct(self) -> float:
        if self.expected_freshness_minutes == 0:
            return 0.0
        return round(self.current_lag_minutes / self.expected_freshness_minutes * 100, 1)

    def update_lag(self, lag_minutes: int) -> FreshnessStatus:
        self.current_lag_minutes = lag_minutes
        return self.freshness_status()


class BigQueryArchitect:
    """Designs and monitors BigQuery table partitioning, clustering, materialized views, and data freshness."""

    def __init__(self, project: str):
        self.project = project
        self._tables: dict[str, BqTable] = {}
        self._materialized_views: dict[str, MaterializedView] = {}
        self._freshness_monitors: dict[str, FreshnessMonitor] = {}

    def register_table(self, table: BqTable) -> None:
        self._tables[table.table_id] = table

    def register_materialized_view(self, mv: MaterializedView) -> None:
        self._materialized_views[mv.view_id] = mv

    def register_freshness_monitor(self, monitor: FreshnessMonitor) -> None:
        self._freshness_monitors[monitor.monitor_id] = monitor

    def get_table(self, table_id: str) -> Optional[BqTable]:
        return self._tables.get(table_id)

    def get_materialized_view(self, view_id: str) -> Optional[MaterializedView]:
        return self._materialized_views.get(view_id)

    def tables_needing_partitioning(self, threshold_gb: float = 1.0) -> list[BqTable]:
        return [t for t in self._tables.values() if t.needs_partitioning(threshold_gb)]

    def tables_needing_clustering(self) -> list[BqTable]:
        return [t for t in self._tables.values() if t.needs_clustering()]

    def stale_materialized_views(self) -> list[MaterializedView]:
        return [mv for mv in self._materialized_views.values() if mv.is_stale()]

    def high_value_materialized_views(self) -> list[MaterializedView]:
        return [mv for mv in self._materialized_views.values() if mv.is_high_value()]

    def critical_freshness_alerts(self) -> list[FreshnessMonitor]:
        return [m for m in self._freshness_monitors.values()
                if m.freshness_status() == FreshnessStatus.CRITICAL]

    def stale_freshness_monitors(self) -> list[FreshnessMonitor]:
        return [m for m in self._freshness_monitors.values()
                if m.freshness_status() in (FreshnessStatus.STALE, FreshnessStatus.CRITICAL)]

    def architecture_recommendations(self) -> list[str]:
        recs = []
        for t in self.tables_needing_partitioning():
            recs.append(f"Table {t.table_id} ({t.size_gb:.1f}GB) — add partitioning to reduce scan costs")
        for t in self.tables_needing_clustering():
            recs.append(f"Table {t.table_id} ({t.row_count:,} rows) — add clustering columns to improve filter performance")
        for mv in self.stale_materialized_views():
            recs.append(f"Materialized view {mv.view_id} is stale (lag {mv.last_refresh_lag_minutes}min vs {mv.refresh_interval_minutes}min interval)")
        return recs

    def platform_summary(self) -> dict:
        return {
            "project": self.project,
            "total_tables": len(self._tables),
            "partitioned_tables": sum(1 for t in self._tables.values() if t.is_partitioned()),
            "clustered_tables": sum(1 for t in self._tables.values() if t.is_clustered()),
            "materialized_views": len(self._materialized_views),
            "stale_views": len(self.stale_materialized_views()),
            "freshness_monitors": len(self._freshness_monitors),
            "critical_freshness_alerts": len(self.critical_freshness_alerts()),
        }
