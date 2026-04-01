"""Multi-cloud data platform architect — tiered layer model, metadata-driven schema management, data contracts."""

from __future__ import annotations
from dataclasses import dataclass, field
from enum import Enum
from typing import Optional


class DataLayer(Enum):
    RAW = "raw"
    GENERIC = "generic"
    BUSINESS = "business"
    CONSUMPTION = "consumption"


class PlatformType(Enum):
    DATABRICKS = "databricks"
    SNOWFLAKE = "snowflake"
    BIGQUERY = "bigquery"
    ADLS = "adls"
    S3 = "s3"


class SchemaChangeType(Enum):
    ADD_COLUMN = "add_column"
    DROP_COLUMN = "drop_column"
    RENAME_COLUMN = "rename_column"
    TYPE_CHANGE = "type_change"
    NULLABLE_CHANGE = "nullable_change"


class DataContractStatus(Enum):
    DRAFT = "draft"
    ACTIVE = "active"
    DEPRECATED = "deprecated"
    VIOLATED = "violated"


class QualityCheckResult(Enum):
    PASS = "pass"
    WARN = "warn"
    FAIL = "fail"


@dataclass
class ColumnDefinition:
    name: str
    data_type: str
    nullable: bool = True
    is_pii: bool = False
    description: str = ""

    def is_compatible_with(self, other: "ColumnDefinition") -> bool:
        if self.name != other.name:
            return False
        numeric_types = {"int", "bigint", "double", "float", "decimal", "numeric"}
        if self.data_type.lower() in numeric_types and other.data_type.lower() in numeric_types:
            return True
        return self.data_type.lower() == other.data_type.lower()


@dataclass
class SchemaDefinition:
    schema_id: str
    layer: DataLayer
    source_system: str
    columns: list[ColumnDefinition] = field(default_factory=list)
    version: int = 1

    def add_column(self, col: ColumnDefinition) -> None:
        self.columns.append(col)

    def get_column(self, name: str) -> Optional[ColumnDefinition]:
        return next((c for c in self.columns if c.name == name), None)

    def pii_columns(self) -> list[ColumnDefinition]:
        return [c for c in self.columns if c.is_pii]

    def column_names(self) -> list[str]:
        return [c.name for c in self.columns]

    def detect_drift(self, incoming: "SchemaDefinition") -> list[dict]:
        drifts = []
        existing_names = set(self.column_names())
        incoming_names = set(incoming.column_names())

        for name in incoming_names - existing_names:
            drifts.append({"type": SchemaChangeType.ADD_COLUMN.value, "column": name})
        for name in existing_names - incoming_names:
            drifts.append({"type": SchemaChangeType.DROP_COLUMN.value, "column": name})
        for name in existing_names & incoming_names:
            ec = self.get_column(name)
            ic = incoming.get_column(name)
            if ec and ic and not ec.is_compatible_with(ic):
                drifts.append({"type": SchemaChangeType.TYPE_CHANGE.value, "column": name,
                                "from": ec.data_type, "to": ic.data_type})
        return drifts


@dataclass
class DataContract:
    contract_id: str
    source_system: str
    target_layer: DataLayer
    schema: SchemaDefinition
    sla_latency_minutes: int = 60
    expected_row_count_min: int = 0
    status: DataContractStatus = DataContractStatus.DRAFT

    def activate(self) -> bool:
        if self.status == DataContractStatus.DRAFT:
            self.status = DataContractStatus.ACTIVE
            return True
        return False

    def deprecate(self) -> bool:
        if self.status == DataContractStatus.ACTIVE:
            self.status = DataContractStatus.DEPRECATED
            return True
        return False

    def mark_violated(self) -> None:
        self.status = DataContractStatus.VIOLATED

    def is_active(self) -> bool:
        return self.status == DataContractStatus.ACTIVE

    def validate_payload(self, row_count: int, latency_minutes: int) -> QualityCheckResult:
        if row_count < self.expected_row_count_min or latency_minutes > self.sla_latency_minutes:
            return QualityCheckResult.FAIL
        if latency_minutes > self.sla_latency_minutes * 0.8:
            return QualityCheckResult.WARN
        return QualityCheckResult.PASS


class DataPlatformArchitect:
    """Manages multi-cloud data platform tiered architecture, schema lifecycle, and data contracts."""

    def __init__(self, platform_name: str, platforms: Optional[list[PlatformType]] = None):
        self.platform_name = platform_name
        self.platforms = platforms or [PlatformType.DATABRICKS]
        self._schemas: dict[str, SchemaDefinition] = {}
        self._contracts: dict[str, DataContract] = {}

    def register_schema(self, schema: SchemaDefinition) -> None:
        self._schemas[schema.schema_id] = schema

    def register_contract(self, contract: DataContract) -> None:
        self._contracts[contract.contract_id] = contract

    def get_schema(self, schema_id: str) -> Optional[SchemaDefinition]:
        return self._schemas.get(schema_id)

    def get_contract(self, contract_id: str) -> Optional[DataContract]:
        return self._contracts.get(contract_id)

    def schemas_for_layer(self, layer: DataLayer) -> list[SchemaDefinition]:
        return [s for s in self._schemas.values() if s.layer == layer]

    def active_contracts(self) -> list[DataContract]:
        return [c for c in self._contracts.values() if c.is_active()]

    def violated_contracts(self) -> list[DataContract]:
        return [c for c in self._contracts.values() if c.status == DataContractStatus.VIOLATED]

    def pii_exposure_summary(self) -> dict:
        pii_by_layer: dict[str, list[str]] = {}
        for schema in self._schemas.values():
            layer_key = schema.layer.value
            pii_cols = schema.pii_columns()
            if pii_cols:
                pii_by_layer.setdefault(layer_key, [])
                pii_by_layer[layer_key].extend([f"{schema.schema_id}.{c.name}" for c in pii_cols])
        return pii_by_layer

    def evolve_schema(self, schema_id: str, incoming: SchemaDefinition) -> dict:
        existing = self.get_schema(schema_id)
        if not existing:
            return {"status": "error", "message": "Schema not found"}
        drifts = existing.detect_drift(incoming)
        if not drifts:
            return {"status": "no_change", "drifts": []}
        # Apply non-breaking changes (ADD_COLUMN only)
        for drift in drifts:
            if drift["type"] == SchemaChangeType.ADD_COLUMN.value:
                col = incoming.get_column(drift["column"])
                if col:
                    existing.add_column(col)
        existing.version += 1
        breaking = [d for d in drifts if d["type"] != SchemaChangeType.ADD_COLUMN.value]
        return {
            "status": "evolved" if not breaking else "breaking_change_detected",
            "version": existing.version,
            "drifts": drifts,
            "breaking_changes": breaking,
        }

    def platform_summary(self) -> dict:
        return {
            "platform_name": self.platform_name,
            "platforms": [p.value for p in self.platforms],
            "total_schemas": len(self._schemas),
            "schemas_by_layer": {layer.value: len(self.schemas_for_layer(layer)) for layer in DataLayer},
            "total_contracts": len(self._contracts),
            "active_contracts": len(self.active_contracts()),
            "violated_contracts": len(self.violated_contracts()),
        }
