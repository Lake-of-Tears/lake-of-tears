"""add native semantic & ontology layer tables (#624, #625)

Revision ID: 0028
Revises: 0027
Create Date: 2026-12-27
"""

from __future__ import annotations

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision: str = "0028"
down_revision: str | None = "0027"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.create_table(
        "catalog_ontology_settings",
        sa.Column("catalog_id", postgresql.UUID(as_uuid=True), primary_key=True),
        sa.Column(
            "profiling_enabled",
            sa.Boolean(),
            nullable=False,
            server_default=sa.text("true"),
        ),
        sa.Column(
            "auto_compile_enabled",
            sa.Boolean(),
            nullable=False,
            server_default=sa.text("false"),
        ),
        sa.Column(
            "pii_column_patterns",
            postgresql.JSONB(astext_type=sa.Text()),
            nullable=False,
            server_default=sa.text("'[]'::jsonb"),
        ),
        sa.Column("last_profiled_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("last_compiled_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column(
            "updated_at",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.text("now()"),
        ),
        sa.ForeignKeyConstraint(["catalog_id"], ["catalogs.id"], ondelete="CASCADE"),
    )

    op.create_table(
        "catalog_table_semantics",
        sa.Column("id", postgresql.UUID(as_uuid=True), primary_key=True),
        sa.Column("table_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("grain", sa.Text(), nullable=True),
        sa.Column(
            "primary_keys",
            postgresql.JSONB(astext_type=sa.Text()),
            nullable=False,
            server_default=sa.text("'[]'::jsonb"),
        ),
        sa.Column("priority", sa.SmallInteger(), nullable=False, server_default=sa.text("2")),
        sa.Column(
            "deprecated", sa.Boolean(), nullable=False, server_default=sa.text("false")
        ),
        sa.Column("use_instead", sa.Text(), nullable=True),
        sa.Column(
            "business_rules",
            postgresql.JSONB(astext_type=sa.Text()),
            nullable=False,
            server_default=sa.text("'[]'::jsonb"),
        ),
        sa.Column(
            "example_queries",
            postgresql.JSONB(astext_type=sa.Text()),
            nullable=False,
            server_default=sa.text("'[]'::jsonb"),
        ),
        sa.Column(
            "managed_by", sa.String(length=16), nullable=False, server_default="ui"
        ),
        sa.Column(
            "certification_status",
            sa.String(length=16),
            nullable=False,
            server_default="draft",
        ),
        sa.Column("certified_by", postgresql.UUID(as_uuid=True), nullable=True),
        sa.Column("certified_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("profiled_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column(
            "updated_at",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.text("now()"),
        ),
        sa.ForeignKeyConstraint(["table_id"], ["catalog_tables.id"], ondelete="CASCADE"),
        sa.ForeignKeyConstraint(["certified_by"], ["users.id"], ondelete="SET NULL"),
    )
    op.create_index(
        op.f("ix_catalog_table_semantics_table_id"),
        "catalog_table_semantics",
        ["table_id"],
        unique=True,
    )

    op.create_table(
        "catalog_column_profiles",
        sa.Column("id", postgresql.UUID(as_uuid=True), primary_key=True),
        sa.Column("table_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("column_name", sa.String(length=255), nullable=False),
        sa.Column("description", sa.Text(), nullable=True),
        sa.Column("unit", sa.String(length=64), nullable=True),
        sa.Column("semantic_role", sa.String(length=32), nullable=True),
        sa.Column("null_rate", sa.Float(), nullable=True),
        sa.Column("distinct_ratio", sa.Float(), nullable=True),
        sa.Column(
            "is_unique", sa.Boolean(), nullable=False, server_default=sa.text("false")
        ),
        sa.Column("distinct_values", postgresql.JSONB(astext_type=sa.Text()), nullable=True),
        sa.Column("sample_values", postgresql.JSONB(astext_type=sa.Text()), nullable=True),
        sa.Column("date_format", sa.String(length=64), nullable=True),
        sa.Column(
            "certified", sa.Boolean(), nullable=False, server_default=sa.text("false")
        ),
        sa.Column("profiled_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column(
            "updated_at",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.text("now()"),
        ),
        sa.ForeignKeyConstraint(["table_id"], ["catalog_tables.id"], ondelete="CASCADE"),
        sa.UniqueConstraint("table_id", "column_name", name="uq_catalog_column_profile"),
    )
    op.create_index(
        op.f("ix_catalog_column_profiles_table_id"),
        "catalog_column_profiles",
        ["table_id"],
        unique=False,
    )

    op.create_table(
        "semantic_terms",
        sa.Column("id", postgresql.UUID(as_uuid=True), primary_key=True),
        sa.Column("catalog_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("name", sa.String(length=255), nullable=False),
        sa.Column("slug", sa.String(length=255), nullable=False),
        sa.Column("description", sa.Text(), nullable=False, server_default=""),
        sa.Column(
            "synonyms",
            postgresql.JSONB(astext_type=sa.Text()),
            nullable=False,
            server_default=sa.text("'[]'::jsonb"),
        ),
        sa.Column("source", sa.String(length=16), nullable=False, server_default="manual"),
        sa.Column("managed_by", sa.String(length=16), nullable=False, server_default="ui"),
        sa.Column(
            "certification_status",
            sa.String(length=16),
            nullable=False,
            server_default="draft",
        ),
        sa.Column("certified_by", postgresql.UUID(as_uuid=True), nullable=True),
        sa.Column("certified_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("embedding", postgresql.JSONB(astext_type=sa.Text()), nullable=True),
        sa.Column("embedding_model", sa.String(length=128), nullable=True),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.text("now()"),
        ),
        sa.Column(
            "updated_at",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.text("now()"),
        ),
        sa.ForeignKeyConstraint(["catalog_id"], ["catalogs.id"], ondelete="CASCADE"),
        sa.ForeignKeyConstraint(["certified_by"], ["users.id"], ondelete="SET NULL"),
        sa.UniqueConstraint("catalog_id", "slug", name="uq_semantic_term_catalog_slug"),
    )
    op.create_index(
        op.f("ix_semantic_terms_catalog_id"),
        "semantic_terms",
        ["catalog_id"],
        unique=False,
    )

    op.create_table(
        "semantic_term_mappings",
        sa.Column("id", postgresql.UUID(as_uuid=True), primary_key=True),
        sa.Column("term_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("table_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("column_name", sa.String(length=255), nullable=True),
        sa.ForeignKeyConstraint(["term_id"], ["semantic_terms.id"], ondelete="CASCADE"),
        sa.ForeignKeyConstraint(["table_id"], ["catalog_tables.id"], ondelete="CASCADE"),
        sa.UniqueConstraint("term_id", "table_id", "column_name", name="uq_semantic_term_mapping"),
    )
    op.create_index(
        op.f("ix_semantic_term_mappings_term_id"),
        "semantic_term_mappings",
        ["term_id"],
        unique=False,
    )
    op.create_index(
        op.f("ix_semantic_term_mappings_table_id"),
        "semantic_term_mappings",
        ["table_id"],
        unique=False,
    )

    op.create_table(
        "semantic_relationships",
        sa.Column("id", postgresql.UUID(as_uuid=True), primary_key=True),
        sa.Column("catalog_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("left_table_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("right_table_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column(
            "join_keys",
            postgresql.JSONB(astext_type=sa.Text()),
            nullable=False,
            server_default=sa.text("'[]'::jsonb"),
        ),
        sa.Column("cardinality", sa.String(length=8), nullable=False, server_default="N:1"),
        sa.Column("description", sa.Text(), nullable=True),
        sa.Column(
            "verified_by_data",
            sa.Boolean(),
            nullable=False,
            server_default=sa.text("false"),
        ),
        sa.Column(
            "is_default", sa.Boolean(), nullable=False, server_default=sa.text("true")
        ),
        sa.Column("managed_by", sa.String(length=16), nullable=False, server_default="ui"),
        sa.Column(
            "certification_status",
            sa.String(length=16),
            nullable=False,
            server_default="draft",
        ),
        sa.Column("certified_by", postgresql.UUID(as_uuid=True), nullable=True),
        sa.Column("certified_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.text("now()"),
        ),
        sa.Column(
            "updated_at",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.text("now()"),
        ),
        sa.ForeignKeyConstraint(["catalog_id"], ["catalogs.id"], ondelete="CASCADE"),
        sa.ForeignKeyConstraint(["left_table_id"], ["catalog_tables.id"], ondelete="CASCADE"),
        sa.ForeignKeyConstraint(["right_table_id"], ["catalog_tables.id"], ondelete="CASCADE"),
        sa.ForeignKeyConstraint(["certified_by"], ["users.id"], ondelete="SET NULL"),
    )
    op.create_index(
        op.f("ix_semantic_relationships_catalog_id"),
        "semantic_relationships",
        ["catalog_id"],
        unique=False,
    )
    op.create_index(
        op.f("ix_semantic_relationships_left_table_id"),
        "semantic_relationships",
        ["left_table_id"],
        unique=False,
    )
    op.create_index(
        op.f("ix_semantic_relationships_right_table_id"),
        "semantic_relationships",
        ["right_table_id"],
        unique=False,
    )

    op.create_table(
        "semantic_metrics",
        sa.Column("id", postgresql.UUID(as_uuid=True), primary_key=True),
        sa.Column("catalog_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("name", sa.String(length=255), nullable=False),
        sa.Column("slug", sa.String(length=255), nullable=False),
        sa.Column("description", sa.Text(), nullable=False, server_default=""),
        sa.Column("base_table_id", postgresql.UUID(as_uuid=True), nullable=True),
        sa.Column("sql_expression", sa.Text(), nullable=False),
        sa.Column(
            "required_filters",
            postgresql.JSONB(astext_type=sa.Text()),
            nullable=False,
            server_default=sa.text("'[]'::jsonb"),
        ),
        sa.Column("unit", sa.String(length=64), nullable=True),
        sa.Column(
            "tags",
            postgresql.JSONB(astext_type=sa.Text()),
            nullable=False,
            server_default=sa.text("'[]'::jsonb"),
        ),
        sa.Column("example_sql", sa.Text(), nullable=True),
        sa.Column("managed_by", sa.String(length=16), nullable=False, server_default="ui"),
        sa.Column(
            "certification_status",
            sa.String(length=16),
            nullable=False,
            server_default="draft",
        ),
        sa.Column("certified_by", postgresql.UUID(as_uuid=True), nullable=True),
        sa.Column("certified_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("embedding", postgresql.JSONB(astext_type=sa.Text()), nullable=True),
        sa.Column("embedding_model", sa.String(length=128), nullable=True),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.text("now()"),
        ),
        sa.Column(
            "updated_at",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.text("now()"),
        ),
        sa.ForeignKeyConstraint(["catalog_id"], ["catalogs.id"], ondelete="CASCADE"),
        sa.ForeignKeyConstraint(["base_table_id"], ["catalog_tables.id"], ondelete="SET NULL"),
        sa.ForeignKeyConstraint(["certified_by"], ["users.id"], ondelete="SET NULL"),
        sa.UniqueConstraint("catalog_id", "slug", name="uq_semantic_metric_catalog_slug"),
    )
    op.create_index(
        op.f("ix_semantic_metrics_catalog_id"),
        "semantic_metrics",
        ["catalog_id"],
        unique=False,
    )
    op.create_index(
        op.f("ix_semantic_metrics_base_table_id"),
        "semantic_metrics",
        ["base_table_id"],
        unique=False,
    )


def downgrade() -> None:
    op.drop_index(op.f("ix_semantic_metrics_base_table_id"), table_name="semantic_metrics")
    op.drop_index(op.f("ix_semantic_metrics_catalog_id"), table_name="semantic_metrics")
    op.drop_table("semantic_metrics")

    op.drop_index(
        op.f("ix_semantic_relationships_right_table_id"), table_name="semantic_relationships"
    )
    op.drop_index(
        op.f("ix_semantic_relationships_left_table_id"), table_name="semantic_relationships"
    )
    op.drop_index(
        op.f("ix_semantic_relationships_catalog_id"), table_name="semantic_relationships"
    )
    op.drop_table("semantic_relationships")

    op.drop_index(
        op.f("ix_semantic_term_mappings_table_id"), table_name="semantic_term_mappings"
    )
    op.drop_index(
        op.f("ix_semantic_term_mappings_term_id"), table_name="semantic_term_mappings"
    )
    op.drop_table("semantic_term_mappings")

    op.drop_index(op.f("ix_semantic_terms_catalog_id"), table_name="semantic_terms")
    op.drop_table("semantic_terms")

    op.drop_index(
        op.f("ix_catalog_column_profiles_table_id"), table_name="catalog_column_profiles"
    )
    op.drop_table("catalog_column_profiles")

    op.drop_index(
        op.f("ix_catalog_table_semantics_table_id"), table_name="catalog_table_semantics"
    )
    op.drop_table("catalog_table_semantics")

    op.drop_table("catalog_ontology_settings")
