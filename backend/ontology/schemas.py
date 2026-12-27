"""Pydantic v2 request and response schemas for the Native Semantic & Ontology Layer."""

from __future__ import annotations

import uuid
from datetime import datetime
from typing import Any, Literal

from pydantic import BaseModel, ConfigDict, Field, field_validator

CertificationStatus = Literal["draft", "certified", "stale"]
ManagedBy = Literal["ui", "bundle", "auto"]
TermSource = Literal["manual", "bundle", "auto", "ossie"]
SemanticRole = Literal["dimension", "metric", "date", "key", "pii", "text"]
Cardinality = Literal["1:1", "1:N", "N:1", "M:N"]


class ExampleQuery(BaseModel):
    model_config = ConfigDict(extra="ignore")

    question: str = Field(..., min_length=1)
    sql: str = Field(..., min_length=1)


class ColumnProfileUpsert(BaseModel):
    model_config = ConfigDict(extra="ignore")

    column_name: str = Field(..., min_length=1, max_length=255)
    description: str | None = None
    unit: str | None = Field(None, max_length=64)
    semantic_role: SemanticRole | None = None
    certified: bool | None = None


class ColumnProfileResponse(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: uuid.UUID
    table_id: uuid.UUID
    column_name: str
    description: str | None = None
    unit: str | None = None
    semantic_role: str | None = None
    null_rate: float | None = None
    distinct_ratio: float | None = None
    is_unique: bool = False
    distinct_values: list[Any] | None = None
    sample_values: list[Any] | None = None
    date_format: str | None = None
    certified: bool = False
    profiled_at: datetime | None = None
    updated_at: datetime | None = None


class TableSemanticsUpsert(BaseModel):
    model_config = ConfigDict(extra="ignore")

    description: str | None = None
    grain: str | None = None
    primary_keys: list[str] | None = None
    priority: int | None = Field(None, ge=1, le=3)
    deprecated: bool | None = None
    use_instead: str | None = None
    business_rules: list[str] | None = None
    example_queries: list[ExampleQuery] | None = None
    columns: list[ColumnProfileUpsert] | None = None
    certify: bool | None = None


class TableSemanticsResponse(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: uuid.UUID | None = None
    table_id: uuid.UUID
    schema_slug: str
    table_slug: str
    table_name: str
    description: str | None = None
    grain: str | None = None
    primary_keys: list[str] = Field(default_factory=list)
    priority: int = 2
    deprecated: bool = False
    use_instead: str | None = None
    business_rules: list[str] = Field(default_factory=list)
    example_queries: list[dict[str, Any]] = Field(default_factory=list)
    managed_by: str = "ui"
    certification_status: str = "draft"
    certified_by: uuid.UUID | None = None
    certified_at: datetime | None = None
    profiled_at: datetime | None = None
    updated_at: datetime | None = None
    columns: list[ColumnProfileResponse] = Field(default_factory=list)


class TermMappingInput(BaseModel):
    model_config = ConfigDict(extra="ignore")

    table_id: uuid.UUID | None = None
    table: str | None = None  # 'schema.table' or 'table'
    column_name: str | None = None


class TermMappingResponse(BaseModel):
    id: uuid.UUID
    table_id: uuid.UUID
    schema_slug: str | None = None
    table_slug: str | None = None
    column_name: str | None = None


class SemanticTermCreate(BaseModel):
    model_config = ConfigDict(extra="ignore")

    name: str = Field(..., min_length=1, max_length=255)
    slug: str | None = Field(None, max_length=255)
    description: str = ""
    synonyms: list[str] = Field(default_factory=list)
    source: TermSource = "manual"
    mappings: list[TermMappingInput] = Field(default_factory=list)


class SemanticTermUpdate(BaseModel):
    model_config = ConfigDict(extra="ignore")

    name: str | None = Field(None, min_length=1, max_length=255)
    description: str | None = None
    synonyms: list[str] | None = None
    mappings: list[TermMappingInput] | None = None


class SemanticTermResponse(BaseModel):
    id: uuid.UUID
    catalog_id: uuid.UUID
    name: str
    slug: str
    description: str = ""
    synonyms: list[str] = Field(default_factory=list)
    source: str = "manual"
    managed_by: str = "ui"
    certification_status: str = "draft"
    certified_by: uuid.UUID | None = None
    certified_at: datetime | None = None
    embedding_model: str | None = None
    has_embedding: bool = False
    mappings: list[TermMappingResponse] = Field(default_factory=list)
    updated_at: datetime | None = None


class JoinKeySpec(BaseModel):
    model_config = ConfigDict(extra="ignore")

    left_column: str | None = None
    right_column: str | None = None
    expression: str | None = None

    @field_validator("left_column", "right_column", "expression", mode="before")
    @classmethod
    def _strip(cls, v: Any) -> str | None:
        if v is None:
            return None
        s = str(v).strip()
        return s or None


class SemanticRelationshipCreate(BaseModel):
    model_config = ConfigDict(extra="ignore")

    left_table_id: uuid.UUID | None = None
    right_table_id: uuid.UUID | None = None
    left_table: str | None = None  # 'schema.table' or 'table'
    right_table: str | None = None
    join_keys: list[JoinKeySpec] = Field(..., min_length=1)
    cardinality: Cardinality = "N:1"
    description: str | None = None
    verified_by_data: bool = False
    is_default: bool = True


class SemanticRelationshipUpdate(BaseModel):
    model_config = ConfigDict(extra="ignore")

    join_keys: list[JoinKeySpec] | None = None
    cardinality: Cardinality | None = None
    description: str | None = None
    verified_by_data: bool | None = None
    is_default: bool | None = None


class SemanticRelationshipResponse(BaseModel):
    id: uuid.UUID
    catalog_id: uuid.UUID
    left_table_id: uuid.UUID
    left_table: str
    right_table_id: uuid.UUID
    right_table: str
    join_keys: list[dict[str, Any]] = Field(default_factory=list)
    cardinality: str = "N:1"
    description: str | None = None
    verified_by_data: bool = False
    is_default: bool = True
    managed_by: str = "ui"
    certification_status: str = "draft"
    certified_by: uuid.UUID | None = None
    certified_at: datetime | None = None
    updated_at: datetime | None = None


class SemanticMetricCreate(BaseModel):
    model_config = ConfigDict(extra="ignore")

    name: str = Field(..., min_length=1, max_length=255)
    slug: str | None = Field(None, max_length=255)
    description: str = ""
    base_table_id: uuid.UUID | None = None
    base_table: str | None = None  # 'schema.table' or 'table'
    sql_expression: str = Field(..., min_length=1)
    required_filters: list[str] = Field(default_factory=list)
    unit: str | None = Field(None, max_length=64)
    tags: list[str] = Field(default_factory=list)
    example_sql: str | None = None


class SemanticMetricUpdate(BaseModel):
    model_config = ConfigDict(extra="ignore")

    name: str | None = Field(None, min_length=1, max_length=255)
    description: str | None = None
    base_table_id: uuid.UUID | None = None
    base_table: str | None = None
    sql_expression: str | None = None
    required_filters: list[str] | None = None
    unit: str | None = Field(None, max_length=64)
    tags: list[str] | None = None
    example_sql: str | None = None


class SemanticMetricResponse(BaseModel):
    id: uuid.UUID
    catalog_id: uuid.UUID
    name: str
    slug: str
    description: str = ""
    base_table_id: uuid.UUID | None = None
    base_table: str | None = None
    sql_expression: str
    required_filters: list[str] = Field(default_factory=list)
    unit: str | None = None
    tags: list[str] = Field(default_factory=list)
    example_sql: str | None = None
    managed_by: str = "ui"
    certification_status: str = "draft"
    certified_by: uuid.UUID | None = None
    certified_at: datetime | None = None
    embedding_model: str | None = None
    has_embedding: bool = False
    updated_at: datetime | None = None


class OntologySettingsResponse(BaseModel):
    catalog_id: uuid.UUID
    profiling_enabled: bool = True
    auto_compile_enabled: bool = False
    pii_column_patterns: list[str] = Field(default_factory=list)
    last_profiled_at: datetime | None = None
    last_compiled_at: datetime | None = None
    updated_at: datetime | None = None


class OntologySettingsUpdate(BaseModel):
    model_config = ConfigDict(extra="ignore")

    profiling_enabled: bool | None = None
    auto_compile_enabled: bool | None = None
    pii_column_patterns: list[str] | None = None


class OntologySearchResult(BaseModel):
    kind: Literal["term", "metric", "table"]
    id: str
    name: str
    slug: str
    description: str = ""
    score: float
    certification_status: str = "draft"
    details: dict[str, Any] = Field(default_factory=dict)


class OntologyImportRequest(BaseModel):
    model_config = ConfigDict(extra="ignore")

    content: str | dict[str, Any] = Field(
        ..., description="Raw Apache Ossie YAML string or structured ontology JSON object"
    )


class OntologyImportSummary(BaseModel):
    ok: bool = True
    catalog: str
    managed_by: str
    replace: bool
    force_overwrite_certified: bool
    tables_upserted: int = 0
    columns_upserted: int = 0
    terms_upserted: int = 0
    relationships_upserted: int = 0
    metrics_upserted: int = 0
    skipped_certified: list[str] = Field(default_factory=list)
    warnings: list[str] = Field(default_factory=list)
    imported_ids: list[str] = Field(default_factory=list)


class ProfileRequest(BaseModel):
    model_config = ConfigDict(extra="ignore")

    table_ids: list[uuid.UUID] | None = None
    dry_run: bool = False


class CompileRequest(BaseModel):
    model_config = ConfigDict(extra="ignore")

    table_ids: list[uuid.UUID] | None = None
    include_relationships: bool = True
    sync: bool = False
