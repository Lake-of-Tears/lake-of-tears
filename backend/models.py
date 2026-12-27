import secrets
import uuid
from datetime import UTC, datetime
from typing import Any

from database import Base
from sqlalchemy import (
    BigInteger,
    Boolean,
    DateTime,
    Float,
    ForeignKey,
    Integer,
    SmallInteger,
    String,
    Text,
    UniqueConstraint,
    case,
)
from sqlalchemy.dialects.postgresql import JSONB, UUID
from sqlalchemy.orm import Mapped, mapped_column, relationship


class User(Base):
    __tablename__ = "users"

    id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    email: Mapped[str] = mapped_column(String(255), unique=True, nullable=False, index=True)
    display_name: Mapped[str | None] = mapped_column(String(255), nullable=True)
    hashed_password: Mapped[str | None] = mapped_column(String(255), nullable=True)
    # Global roles: 'superadmin' | 'user'
    role: Mapped[str] = mapped_column(String(20), nullable=False, default="user")
    is_active: Mapped[bool] = mapped_column(Boolean, nullable=False, default=True)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), default=lambda: datetime.now(UTC)
    )

    oauth_accounts: Mapped[list["OAuthAccount"]] = relationship(
        back_populates="user", cascade="all, delete-orphan"
    )
    workspace_memberships: Mapped[list["WorkspaceMember"]] = relationship(
        back_populates="user", cascade="all, delete-orphan"
    )
    workspace_shares: Mapped[list["WorkspaceShare"]] = relationship(
        foreign_keys="WorkspaceShare.user_id",
        back_populates="user",
        cascade="all, delete-orphan",
    )
    sessions: Mapped[list["UserSession"]] = relationship(
        back_populates="user", cascade="all, delete-orphan"
    )
    personal_access_tokens: Mapped[list["PersonalAccessToken"]] = relationship(
        back_populates="user", cascade="all, delete-orphan"
    )
    password_reset_tokens: Mapped[list["PasswordResetToken"]] = relationship(
        back_populates="user", cascade="all, delete-orphan"
    )
    workspace_preferences: Mapped[list["UserWorkspacePreference"]] = relationship(
        back_populates="user", cascade="all, delete-orphan"
    )

    @property
    def has_password(self) -> bool:
        return self.hashed_password is not None

    @property
    def auth_providers(self) -> list[str]:
        providers = []
        if self.hashed_password is not None:
            providers.append("password")
        if self.oauth_accounts:
            for acc in self.oauth_accounts:
                p = acc.provider.lower()
                if p not in providers:
                    providers.append(p)
        return providers or ["password"]


class OAuthAccount(Base):
    __tablename__ = "oauth_accounts"
    __table_args__ = (
        UniqueConstraint("provider", "provider_user_id", name="uq_oauth_provider_user"),
    )

    id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    user_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True), ForeignKey("users.id", ondelete="CASCADE"), nullable=False
    )
    provider: Mapped[str] = mapped_column(String(50), nullable=False)
    provider_user_id: Mapped[str] = mapped_column(String(255), nullable=False)

    user: Mapped["User"] = relationship(back_populates="oauth_accounts")


class UserInvitation(Base):
    __tablename__ = "user_invitations"

    id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    email: Mapped[str] = mapped_column(String(255), nullable=False, index=True)
    role: Mapped[str] = mapped_column(String(20), nullable=False, default="user")
    workspace_access: Mapped[dict | None] = mapped_column(JSONB, nullable=True, default=dict)
    status: Mapped[str] = mapped_column(
        String(20), nullable=False, default="pending"
    )  # pending, accepted, revoked
    invited_by_id: Mapped[uuid.UUID | None] = mapped_column(
        UUID(as_uuid=True), ForeignKey("users.id", ondelete="SET NULL"), nullable=True
    )
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), default=lambda: datetime.now(UTC)
    )
    accepted_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)

    invited_by: Mapped["User"] = relationship("User", foreign_keys=[invited_by_id])

    @property
    def invited_by_email(self) -> str | None:
        return self.invited_by.email if self.invited_by else None


class UserSession(Base):
    __tablename__ = "user_sessions"

    id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    user_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True), ForeignKey("users.id", ondelete="CASCADE"), nullable=False, index=True
    )
    ip_address: Mapped[str | None] = mapped_column(String(45), nullable=True)
    user_agent: Mapped[str | None] = mapped_column(Text, nullable=True)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), default=lambda: datetime.now(UTC), nullable=False
    )
    last_active_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), default=lambda: datetime.now(UTC), nullable=False
    )
    expires_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    is_revoked: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False, index=True)
    revoked_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)

    user: Mapped["User"] = relationship(back_populates="sessions")


class PersonalAccessToken(Base):
    __tablename__ = "personal_access_tokens"

    id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    user_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True), ForeignKey("users.id", ondelete="CASCADE"), nullable=False, index=True
    )
    name: Mapped[str] = mapped_column(String(100), nullable=False)
    token_prefix: Mapped[str] = mapped_column(String(16), nullable=False, index=True)
    token_hash: Mapped[str] = mapped_column(String(64), nullable=False, unique=True, index=True)
    workspace_id: Mapped[uuid.UUID | None] = mapped_column(
        UUID(as_uuid=True),
        ForeignKey("workspaces.id", ondelete="SET NULL"),
        nullable=True,
        index=True,
    )
    workspace_ids: Mapped[list[str]] = mapped_column(JSONB, nullable=False, default=list)
    workspace_access: Mapped[dict[str, str]] = mapped_column(JSONB, nullable=False, default=dict)
    scopes: Mapped[list[str]] = mapped_column(JSONB, nullable=False, default=list)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), default=lambda: datetime.now(UTC), nullable=False
    )
    expires_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True, index=True
    )
    last_used_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    is_revoked: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False, index=True)
    revoked_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)

    user: Mapped["User"] = relationship(back_populates="personal_access_tokens")
    workspace: Mapped["Workspace | None"] = relationship(foreign_keys=[workspace_id])


class PasswordResetToken(Base):
    __tablename__ = "password_reset_tokens"

    id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    user_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True), ForeignKey("users.id", ondelete="CASCADE"), nullable=False, index=True
    )
    token_hash: Mapped[str] = mapped_column(String(64), nullable=False, unique=True, index=True)
    expires_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    used_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), default=lambda: datetime.now(UTC), nullable=False
    )
    ip_address: Mapped[str | None] = mapped_column(String(45), nullable=True)

    user: Mapped["User"] = relationship(back_populates="password_reset_tokens")


def generate_webhook_secret() -> str:
    return f"whsec_{secrets.token_hex(24)}"


class Workspace(Base):
    __tablename__ = "workspaces"

    id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    name: Mapped[str] = mapped_column(String(255), nullable=False)
    slug: Mapped[str] = mapped_column(String(255), unique=True, nullable=False, index=True)
    description: Mapped[str | None] = mapped_column(Text, nullable=True)
    is_system: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    status: Mapped[str] = mapped_column(String(16), nullable=False, default="active")
    deleted_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    scheduled_purge_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
    created_by: Mapped[uuid.UUID | None] = mapped_column(
        UUID(as_uuid=True), ForeignKey("users.id", ondelete="SET NULL"), nullable=True
    )
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), default=lambda: datetime.now(UTC)
    )
    webhook_secret: Mapped[str | None] = mapped_column(
        String(128), nullable=True, default=generate_webhook_secret
    )

    members: Mapped[list["WorkspaceMember"]] = relationship(
        back_populates="workspace", cascade="all, delete-orphan"
    )
    shares: Mapped[list["WorkspaceShare"]] = relationship(
        back_populates="workspace", cascade="all, delete-orphan"
    )
    secret_scopes: Mapped[list["SecretScope"]] = relationship(
        back_populates="workspace", cascade="all, delete-orphan"
    )
    user_preferences: Mapped[list["UserWorkspacePreference"]] = relationship(
        back_populates="workspace", cascade="all, delete-orphan"
    )
    bundles: Mapped[list["WorkspaceBundle"]] = relationship(
        back_populates="workspace", cascade="all, delete-orphan"
    )


class WorkspaceMember(Base):
    __tablename__ = "workspace_members"
    __table_args__ = (UniqueConstraint("workspace_id", "user_id", name="uq_workspace_member"),)

    id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    workspace_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True), ForeignKey("workspaces.id", ondelete="CASCADE"), nullable=False
    )
    user_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True), ForeignKey("users.id", ondelete="CASCADE"), nullable=False
    )
    # Workspace-scoped roles: 'admin' | 'write' | 'read'
    role: Mapped[str] = mapped_column(String(20), nullable=False, default="read")
    joined_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), default=lambda: datetime.now(UTC)
    )

    workspace: Mapped["Workspace"] = relationship(back_populates="members")
    user: Mapped["User"] = relationship(back_populates="workspace_memberships")


class WorkspaceShare(Base):
    __tablename__ = "workspace_shares"
    __table_args__ = (UniqueConstraint("workspace_id", "user_id", name="uq_workspace_share"),)

    id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    workspace_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True),
        ForeignKey("workspaces.id", ondelete="CASCADE"),
        nullable=False,
        index=True,
    )
    user_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True), ForeignKey("users.id", ondelete="CASCADE"), nullable=False, index=True
    )
    # 'pending' | 'approved' | 'rejected'
    status: Mapped[str] = mapped_column(String(20), nullable=False, default="pending")
    requested_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), default=lambda: datetime.now(UTC)
    )
    approved_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    approved_by: Mapped[uuid.UUID | None] = mapped_column(
        UUID(as_uuid=True), ForeignKey("users.id", ondelete="SET NULL"), nullable=True
    )

    workspace: Mapped["Workspace"] = relationship(back_populates="shares")
    user: Mapped["User"] = relationship(foreign_keys=[user_id], back_populates="workspace_shares")
    approver: Mapped["User | None"] = relationship(foreign_keys=[approved_by])


# ── Catalog ───────────────────────────────────────────────────────────────────


class Catalog(Base):
    __tablename__ = "catalogs"

    id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    name: Mapped[str] = mapped_column(String(255), nullable=False)
    slug: Mapped[str] = mapped_column(String(255), unique=True, nullable=False, index=True)
    description: Mapped[str | None] = mapped_column(Text, nullable=True)
    owner_workspace_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True), ForeignKey("workspaces.id", ondelete="CASCADE"), nullable=False
    )
    created_by: Mapped[uuid.UUID | None] = mapped_column(
        UUID(as_uuid=True), ForeignKey("users.id", ondelete="SET NULL"), nullable=True
    )
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), default=lambda: datetime.now(UTC)
    )
    deleted_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    scheduled_purge_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
    is_default: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)

    schemas: Mapped[list["CatalogSchema"]] = relationship(
        back_populates="catalog",
        cascade="all, delete-orphan",
        order_by=lambda: [
            case(
                ((CatalogSchema.tier == "bronze") | (CatalogSchema.slug == "bronze"), 1),
                ((CatalogSchema.tier == "silver") | (CatalogSchema.slug == "silver"), 2),
                ((CatalogSchema.tier == "gold") | (CatalogSchema.slug == "gold"), 3),
                else_=4,
            ),
            CatalogSchema.name,
        ],
    )
    access_grants: Mapped[list["CatalogAccess"]] = relationship(
        back_populates="catalog", cascade="all, delete-orphan"
    )
    owner_workspace: Mapped["Workspace"] = relationship(foreign_keys=[owner_workspace_id])
    ontology_settings: Mapped["CatalogOntologySettings | None"] = relationship(
        back_populates="catalog", cascade="all, delete-orphan", uselist=False
    )
    semantic_terms: Mapped[list["SemanticTerm"]] = relationship(
        back_populates="catalog", cascade="all, delete-orphan"
    )
    semantic_relationships: Mapped[list["SemanticRelationship"]] = relationship(
        back_populates="catalog", cascade="all, delete-orphan"
    )
    semantic_metrics: Mapped[list["SemanticMetric"]] = relationship(
        back_populates="catalog", cascade="all, delete-orphan"
    )


class CatalogSchema(Base):
    __tablename__ = "catalog_schemas"
    __table_args__ = (UniqueConstraint("catalog_id", "slug", name="uq_catalog_schema_slug"),)

    id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    catalog_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True), ForeignKey("catalogs.id", ondelete="CASCADE"), nullable=False
    )
    name: Mapped[str] = mapped_column(String(255), nullable=False)
    slug: Mapped[str] = mapped_column(String(255), nullable=False)
    description: Mapped[str | None] = mapped_column(Text, nullable=True)
    # 'bronze' | 'silver' | 'gold' | 'custom'
    tier: Mapped[str] = mapped_column(String(20), nullable=False, default="custom")
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), default=lambda: datetime.now(UTC)
    )

    catalog: Mapped["Catalog"] = relationship(back_populates="schemas")
    tables: Mapped[list["CatalogTable"]] = relationship(
        back_populates="schema", cascade="all, delete-orphan", order_by="CatalogTable.name"
    )


class CatalogTable(Base):
    __tablename__ = "catalog_tables"
    __table_args__ = (UniqueConstraint("schema_id", "slug", name="uq_schema_table_slug"),)

    id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    schema_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True), ForeignKey("catalog_schemas.id", ondelete="CASCADE"), nullable=False
    )
    name: Mapped[str] = mapped_column(String(255), nullable=False)
    slug: Mapped[str] = mapped_column(String(255), nullable=False)
    description: Mapped[str | None] = mapped_column(Text, nullable=True)
    s3_path_pattern: Mapped[str | None] = mapped_column(Text, nullable=True)
    column_defs: Mapped[list | None] = mapped_column(JSONB, nullable=True, default=list)
    schema_drift: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    vector_index: Mapped[dict | None] = mapped_column(JSONB, nullable=True, default=dict)
    # 'parquet' | 'iceberg'
    format: Mapped[str] = mapped_column(
        String(20), nullable=False, default="parquet", server_default="parquet"
    )
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), default=lambda: datetime.now(UTC)
    )

    schema: Mapped["CatalogSchema"] = relationship(back_populates="tables")
    iceberg: Mapped["IcebergTable | None"] = relationship(
        back_populates="table", cascade="all, delete-orphan", uselist=False, lazy="selectin"
    )
    semantics: Mapped["CatalogTableSemantics | None"] = relationship(
        back_populates="table", cascade="all, delete-orphan", uselist=False
    )
    column_profiles: Mapped[list["CatalogColumnProfile"]] = relationship(
        back_populates="table", cascade="all, delete-orphan"
    )

    @property
    def iceberg_metadata_location(self) -> str | None:
        return self.iceberg.metadata_location if self.iceberg else None

    @property
    def iceberg_snapshot_id(self) -> int | None:
        return self.iceberg.current_snapshot_id if self.iceberg else None


class IcebergTable(Base):
    """Pointer row of the native Iceberg REST catalog: one per Iceberg-format CatalogTable.

    `metadata_location` is the catalog's atomic commit pointer; a commit succeeds only when it
    swaps the value it read (optimistic concurrency), so it is never updated outside a commit.
    """

    __tablename__ = "iceberg_tables"

    id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    table_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True),
        ForeignKey("catalog_tables.id", ondelete="CASCADE"),
        nullable=False,
        unique=True,
        index=True,
    )
    table_uuid: Mapped[str | None] = mapped_column(String(36), nullable=True)
    location: Mapped[str] = mapped_column(Text, nullable=False)
    metadata_location: Mapped[str] = mapped_column(Text, nullable=False)
    previous_metadata_location: Mapped[str | None] = mapped_column(Text, nullable=True)
    current_schema_id: Mapped[int | None] = mapped_column(Integer, nullable=True)
    current_snapshot_id: Mapped[int | None] = mapped_column(BigInteger, nullable=True)
    # Cached TOON metadata views (Tier 1 summary, Tier 2 file manifest), regenerated on commit
    toon_summary: Mapped[str | None] = mapped_column(Text, nullable=True)
    toon_files: Mapped[str | None] = mapped_column(Text, nullable=True)
    toon_generated_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
    # Per-table maintenance policy overrides and the outcome of the last maintenance run
    maintenance: Mapped[dict | None] = mapped_column(JSONB, nullable=True, default=dict)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), default=lambda: datetime.now(UTC)
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        default=lambda: datetime.now(UTC),
        onupdate=lambda: datetime.now(UTC),
    )

    table: Mapped["CatalogTable"] = relationship(back_populates="iceberg")


class CatalogAccess(Base):
    __tablename__ = "catalog_access"
    __table_args__ = (
        UniqueConstraint(
            "catalog_id", "workspace_id", "requested_by", name="uq_catalog_access_user"
        ),
    )

    id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    catalog_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True), ForeignKey("catalogs.id", ondelete="CASCADE"), nullable=False
    )
    workspace_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True), ForeignKey("workspaces.id", ondelete="CASCADE"), nullable=False
    )
    # 'read' | 'write'
    mode: Mapped[str] = mapped_column(String(10), nullable=False, default="read")
    # 'pending' | 'approved' | 'rejected'
    status: Mapped[str] = mapped_column(String(20), nullable=False, default="pending")
    suspended: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    # Why the requester wants access (shown to the owning workspace's admins)
    request_message: Mapped[str | None] = mapped_column(Text, nullable=True)
    requested_by: Mapped[uuid.UUID | None] = mapped_column(
        UUID(as_uuid=True), ForeignKey("users.id", ondelete="CASCADE"), nullable=True
    )
    reviewed_by: Mapped[uuid.UUID | None] = mapped_column(
        UUID(as_uuid=True), ForeignKey("users.id", ondelete="SET NULL"), nullable=True
    )
    requested_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), default=lambda: datetime.now(UTC)
    )
    reviewed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)

    catalog: Mapped["Catalog"] = relationship(back_populates="access_grants")
    workspace: Mapped["Workspace"] = relationship(foreign_keys=[workspace_id])
    requester: Mapped["User"] = relationship(foreign_keys=[requested_by])


class SystemSetting(Base):
    __tablename__ = "system_settings"

    key: Mapped[str] = mapped_column(String(100), primary_key=True)
    value: Mapped[int | None] = mapped_column(Integer, nullable=True)
    value_str: Mapped[str | None] = mapped_column(Text, nullable=True)
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), default=lambda: datetime.now(UTC)
    )
    updated_by: Mapped[uuid.UUID | None] = mapped_column(
        UUID(as_uuid=True), ForeignKey("users.id", ondelete="SET NULL"), nullable=True
    )


class PipelineMetadata(Base):
    __tablename__ = "pipeline_metadata"
    __table_args__ = (UniqueConstraint("workspace_id", "dag_id", name="uq_workspace_dag_metadata"),)

    id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    workspace_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True),
        ForeignKey("workspaces.id", ondelete="CASCADE"),
        nullable=False,
        index=True,
    )
    dag_id: Mapped[str] = mapped_column(String(255), nullable=False, index=True)
    color_hex: Mapped[str] = mapped_column(String(32), nullable=False, default="#3B82F6")
    display_label: Mapped[str | None] = mapped_column(String(255), nullable=True)
    description: Mapped[str | None] = mapped_column(Text, nullable=True)
    is_visible_on_timeline: Mapped[bool] = mapped_column(Boolean, nullable=False, default=True)
    webhook_enabled: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    updated_by: Mapped[uuid.UUID | None] = mapped_column(
        UUID(as_uuid=True), ForeignKey("users.id", ondelete="SET NULL"), nullable=True
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        default=lambda: datetime.now(UTC),
        onupdate=lambda: datetime.now(UTC),
    )

    workspace: Mapped["Workspace"] = relationship(foreign_keys=[workspace_id])
    updater: Mapped["User"] = relationship(foreign_keys=[updated_by])


class WorkspaceDashboard(Base):
    __tablename__ = "workspace_dashboards"
    __table_args__ = (UniqueConstraint("workspace_id", "slug", name="uq_workspace_dashboard_slug"),)

    id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    workspace_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True),
        ForeignKey("workspaces.id", ondelete="CASCADE"),
        nullable=False,
        index=True,
    )
    superset_dashboard_id: Mapped[int | None] = mapped_column(Integer, nullable=True, index=True)
    embedded_uuid: Mapped[str | None] = mapped_column(String(64), nullable=True)
    title: Mapped[str] = mapped_column(String(255), nullable=False)
    slug: Mapped[str] = mapped_column(String(255), nullable=False)
    description: Mapped[str | None] = mapped_column(Text, nullable=True)
    charts_count: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    is_published: Mapped[bool] = mapped_column(Boolean, nullable=False, default=True)
    layout_config: Mapped[list[Any]] = mapped_column(JSONB, nullable=False, default=list)
    created_by: Mapped[uuid.UUID | None] = mapped_column(
        UUID(as_uuid=True), ForeignKey("users.id", ondelete="SET NULL"), nullable=True
    )
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), default=lambda: datetime.now(UTC)
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        default=lambda: datetime.now(UTC),
        onupdate=lambda: datetime.now(UTC),
    )

    workspace: Mapped["Workspace"] = relationship(foreign_keys=[workspace_id])
    creator: Mapped["User | None"] = relationship(foreign_keys=[created_by])


class SecretScope(Base):
    __tablename__ = "secret_scopes"
    __table_args__ = (UniqueConstraint("workspace_id", "name", name="uq_workspace_scope_name"),)

    id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    workspace_id: Mapped[uuid.UUID | None] = mapped_column(
        UUID(as_uuid=True),
        ForeignKey("workspaces.id", ondelete="CASCADE"),
        nullable=True,
        index=True,
    )
    name: Mapped[str] = mapped_column(String(255), nullable=False)
    backend_type: Mapped[str] = mapped_column(String(64), nullable=False, default="internal")
    provider_config: Mapped[dict[str, Any] | None] = mapped_column(JSONB, nullable=True)
    created_by: Mapped[uuid.UUID | None] = mapped_column(
        UUID(as_uuid=True), ForeignKey("users.id", ondelete="SET NULL"), nullable=True
    )
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), default=lambda: datetime.now(UTC)
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        default=lambda: datetime.now(UTC),
        onupdate=lambda: datetime.now(UTC),
    )

    workspace: Mapped["Workspace | None"] = relationship(
        foreign_keys=[workspace_id], back_populates="secret_scopes"
    )
    creator: Mapped["User | None"] = relationship(foreign_keys=[created_by])
    keys: Mapped[list["SecretKey"]] = relationship(
        back_populates="scope", cascade="all, delete-orphan"
    )
    acls: Mapped[list["SecretAcl"]] = relationship(
        back_populates="scope", cascade="all, delete-orphan"
    )


class SecretKey(Base):
    __tablename__ = "secret_keys"
    __table_args__ = (UniqueConstraint("scope_id", "key", name="uq_scope_secret_key"),)

    id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    scope_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True),
        ForeignKey("secret_scopes.id", ondelete="CASCADE"),
        nullable=False,
        index=True,
    )
    key: Mapped[str] = mapped_column(String(255), nullable=False)
    encrypted_value: Mapped[str] = mapped_column(Text, nullable=False)
    version: Mapped[int] = mapped_column(Integer, nullable=False, default=1)
    created_by: Mapped[uuid.UUID | None] = mapped_column(
        UUID(as_uuid=True), ForeignKey("users.id", ondelete="SET NULL"), nullable=True
    )
    updated_by: Mapped[uuid.UUID | None] = mapped_column(
        UUID(as_uuid=True), ForeignKey("users.id", ondelete="SET NULL"), nullable=True
    )
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), default=lambda: datetime.now(UTC)
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        default=lambda: datetime.now(UTC),
        onupdate=lambda: datetime.now(UTC),
    )

    scope: Mapped["SecretScope"] = relationship(back_populates="keys")
    creator: Mapped["User | None"] = relationship(foreign_keys=[created_by])
    updater: Mapped["User | None"] = relationship(foreign_keys=[updated_by])


class SecretAcl(Base):
    __tablename__ = "secret_acls"
    __table_args__ = (
        UniqueConstraint(
            "scope_id", "principal_type", "principal_id", name="uq_scope_acl_principal"
        ),
    )

    id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    scope_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True),
        ForeignKey("secret_scopes.id", ondelete="CASCADE"),
        nullable=False,
        index=True,
    )
    principal_type: Mapped[str] = mapped_column(String(32), nullable=False)
    principal_id: Mapped[str] = mapped_column(String(255), nullable=False)
    permission: Mapped[str] = mapped_column(String(32), nullable=False)
    created_by: Mapped[uuid.UUID | None] = mapped_column(
        UUID(as_uuid=True), ForeignKey("users.id", ondelete="SET NULL"), nullable=True
    )
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), default=lambda: datetime.now(UTC)
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        default=lambda: datetime.now(UTC),
        onupdate=lambda: datetime.now(UTC),
    )

    scope: Mapped["SecretScope"] = relationship(back_populates="acls")
    creator: Mapped["User | None"] = relationship(foreign_keys=[created_by])


class SecretAuditLog(Base):
    __tablename__ = "secret_audit_logs"

    id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    workspace_id: Mapped[uuid.UUID | None] = mapped_column(
        UUID(as_uuid=True),
        ForeignKey("workspaces.id", ondelete="CASCADE"),
        nullable=True,
        index=True,
    )
    scope_id: Mapped[uuid.UUID | None] = mapped_column(
        UUID(as_uuid=True),
        ForeignKey("secret_scopes.id", ondelete="SET NULL"),
        nullable=True,
        index=True,
    )
    scope_name: Mapped[str] = mapped_column(String(255), nullable=False)
    key: Mapped[str] = mapped_column(String(255), nullable=False, index=True)
    action: Mapped[str] = mapped_column(String(32), nullable=False)  # PUT_SECRET, DELETE_SECRET
    version: Mapped[int | None] = mapped_column(Integer, nullable=True)
    actor_type: Mapped[str] = mapped_column(String(32), nullable=False)  # user, pipeline
    actor_id: Mapped[str] = mapped_column(String(255), nullable=False)
    user_id: Mapped[uuid.UUID | None] = mapped_column(
        UUID(as_uuid=True), ForeignKey("users.id", ondelete="SET NULL"), nullable=True
    )
    bundle_name: Mapped[str | None] = mapped_column(String(255), nullable=True)
    pipeline_name: Mapped[str | None] = mapped_column(String(255), nullable=True)
    task_name: Mapped[str | None] = mapped_column(String(255), nullable=True)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), default=lambda: datetime.now(UTC), index=True
    )


class DeletedCatalogAsset(Base):
    __tablename__ = "deleted_catalog_assets"

    id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    workspace_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True),
        ForeignKey("workspaces.id", ondelete="CASCADE"),
        nullable=False,
        index=True,
    )
    catalog_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True),
        ForeignKey("catalogs.id", ondelete="CASCADE"),
        nullable=False,
        index=True,
    )
    schema_id: Mapped[uuid.UUID | None] = mapped_column(
        UUID(as_uuid=True), nullable=True, index=True
    )
    # 'table' | 'schema'
    asset_type: Mapped[str] = mapped_column(String(32), nullable=False)
    name: Mapped[str] = mapped_column(String(255), nullable=False)
    slug: Mapped[str] = mapped_column(String(255), nullable=False)
    tier: Mapped[str | None] = mapped_column(String(50), nullable=True)
    description: Mapped[str | None] = mapped_column(Text, nullable=True)
    s3_path_pattern: Mapped[str | None] = mapped_column(Text, nullable=True)
    column_defs: Mapped[list | None] = mapped_column(JSONB, nullable=True, default=list)
    schema_drift: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    vector_index: Mapped[dict | None] = mapped_column(JSONB, nullable=True, default=dict)
    is_managed: Mapped[bool] = mapped_column(Boolean, nullable=False, default=True)
    trash_s3_prefix: Mapped[str | None] = mapped_column(Text, nullable=True)
    trash_embeddings_prefix: Mapped[str | None] = mapped_column(Text, nullable=True)
    # 'parquet' | 'iceberg'; Iceberg tables keep their files in place (absolute paths in metadata)
    format: Mapped[str] = mapped_column(
        String(20), nullable=False, default="parquet", server_default="parquet"
    )
    iceberg_state: Mapped[dict | None] = mapped_column(JSONB, nullable=True)
    # Batch ID links cascaded schema drops to child tables
    batch_id: Mapped[uuid.UUID | None] = mapped_column(
        UUID(as_uuid=True), nullable=True, index=True
    )
    dropped_by: Mapped[uuid.UUID | None] = mapped_column(
        UUID(as_uuid=True), ForeignKey("users.id", ondelete="SET NULL"), nullable=True
    )
    dropped_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), default=lambda: datetime.now(UTC)
    )
    purge_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)

    workspace: Mapped["Workspace"] = relationship(foreign_keys=[workspace_id])
    catalog: Mapped["Catalog"] = relationship(foreign_keys=[catalog_id])
    dropper: Mapped["User | None"] = relationship(foreign_keys=[dropped_by])


class UserWorkspacePreference(Base):
    __tablename__ = "user_workspace_preferences"
    __table_args__ = (
        UniqueConstraint("user_id", "workspace_id", name="uq_user_workspace_preferences"),
    )

    id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    user_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True), ForeignKey("users.id", ondelete="CASCADE"), nullable=False, index=True
    )
    workspace_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True),
        ForeignKey("workspaces.id", ondelete="CASCADE"),
        nullable=False,
        index=True,
    )
    preferences: Mapped[dict[str, Any]] = mapped_column(JSONB, nullable=False, default=dict)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), default=lambda: datetime.now(UTC)
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        default=lambda: datetime.now(UTC),
        onupdate=lambda: datetime.now(UTC),
    )

    user: Mapped["User"] = relationship(back_populates="workspace_preferences")
    workspace: Mapped["Workspace"] = relationship(back_populates="user_preferences")


class WorkspaceBundle(Base):
    __tablename__ = "workspace_bundles"
    __table_args__ = (
        UniqueConstraint(
            "workspace_id", "bundle_name", "target", name="uq_workspace_bundle_target"
        ),
    )

    id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    workspace_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True),
        ForeignKey("workspaces.id", ondelete="CASCADE"),
        nullable=False,
        index=True,
    )
    bundle_name: Mapped[str] = mapped_column(String(255), nullable=False, index=True)
    target: Mapped[str] = mapped_column(String(64), nullable=False, default="dev", index=True)
    version: Mapped[str] = mapped_column(String(64), nullable=False, default="0.1.0")
    git_commit_sha: Mapped[str | None] = mapped_column(String(64), nullable=True)
    deployed_by: Mapped[uuid.UUID | None] = mapped_column(
        UUID(as_uuid=True), ForeignKey("users.id", ondelete="SET NULL"), nullable=True, index=True
    )
    status: Mapped[str] = mapped_column(String(32), nullable=False, default="deployed", index=True)
    manifest_snapshot: Mapped[dict[str, Any]] = mapped_column(JSONB, nullable=False, default=dict)
    resources_map: Mapped[dict[str, Any]] = mapped_column(JSONB, nullable=False, default=dict)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), default=lambda: datetime.now(UTC)
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        default=lambda: datetime.now(UTC),
        onupdate=lambda: datetime.now(UTC),
    )
    last_deployed_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), default=lambda: datetime.now(UTC)
    )

    workspace: Mapped["Workspace"] = relationship(back_populates="bundles")
    deployer: Mapped["User | None"] = relationship(foreign_keys=[deployed_by])


# ── Semantic & Ontology Layer (#624) ─────────────────────────────────────────


class CatalogOntologySettings(Base):
    """Per-catalog settings for deterministic profiling, PII rules, and opt-in auto-compilation."""

    __tablename__ = "catalog_ontology_settings"

    catalog_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True),
        ForeignKey("catalogs.id", ondelete="CASCADE"),
        primary_key=True,
    )
    profiling_enabled: Mapped[bool] = mapped_column(Boolean, nullable=False, default=True)
    auto_compile_enabled: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    pii_column_patterns: Mapped[list[str]] = mapped_column(JSONB, nullable=False, default=list)
    last_profiled_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
    last_compiled_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        default=lambda: datetime.now(UTC),
        onupdate=lambda: datetime.now(UTC),
    )

    catalog: Mapped["Catalog"] = relationship(back_populates="ontology_settings")


class CatalogTableSemantics(Base):
    """1:1 semantic metadata extension for CatalogTable (grain, keys, rules, certification)."""

    __tablename__ = "catalog_table_semantics"

    id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    table_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True),
        ForeignKey("catalog_tables.id", ondelete="CASCADE"),
        nullable=False,
        unique=True,
        index=True,
    )
    grain: Mapped[str | None] = mapped_column(Text, nullable=True)
    primary_keys: Mapped[list[str]] = mapped_column(JSONB, nullable=False, default=list)
    priority: Mapped[int] = mapped_column(SmallInteger, nullable=False, default=2)
    deprecated: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    use_instead: Mapped[str | None] = mapped_column(Text, nullable=True)
    business_rules: Mapped[list[str]] = mapped_column(JSONB, nullable=False, default=list)
    example_queries: Mapped[list[dict[str, Any]]] = mapped_column(
        JSONB, nullable=False, default=list
    )
    managed_by: Mapped[str] = mapped_column(String(16), nullable=False, default="ui")
    certification_status: Mapped[str] = mapped_column(String(16), nullable=False, default="draft")
    certified_by: Mapped[uuid.UUID | None] = mapped_column(
        UUID(as_uuid=True), ForeignKey("users.id", ondelete="SET NULL"), nullable=True
    )
    certified_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    profiled_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        default=lambda: datetime.now(UTC),
        onupdate=lambda: datetime.now(UTC),
    )

    table: Mapped["CatalogTable"] = relationship(back_populates="semantics")
    certifier: Mapped["User | None"] = relationship(foreign_keys=[certified_by])


class CatalogColumnProfile(Base):
    """Deterministic statistical profile + semantic annotations per table column."""

    __tablename__ = "catalog_column_profiles"
    __table_args__ = (
        UniqueConstraint("table_id", "column_name", name="uq_catalog_column_profile"),
    )

    id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    table_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True),
        ForeignKey("catalog_tables.id", ondelete="CASCADE"),
        nullable=False,
        index=True,
    )
    column_name: Mapped[str] = mapped_column(String(255), nullable=False)
    description: Mapped[str | None] = mapped_column(Text, nullable=True)
    unit: Mapped[str | None] = mapped_column(String(64), nullable=True)
    # 'dimension' | 'metric' | 'date' | 'key' | 'pii' | 'text'
    semantic_role: Mapped[str | None] = mapped_column(String(32), nullable=True)
    null_rate: Mapped[float | None] = mapped_column(Float, nullable=True)
    distinct_ratio: Mapped[float | None] = mapped_column(Float, nullable=True)
    is_unique: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    distinct_values: Mapped[list[Any] | None] = mapped_column(JSONB, nullable=True)
    sample_values: Mapped[list[Any] | None] = mapped_column(JSONB, nullable=True)
    date_format: Mapped[str | None] = mapped_column(String(64), nullable=True)
    certified: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    profiled_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        default=lambda: datetime.now(UTC),
        onupdate=lambda: datetime.now(UTC),
    )

    table: Mapped["CatalogTable"] = relationship(back_populates="column_profiles")


class SemanticTerm(Base):
    """Catalog-scoped business glossary term with synonyms and metadata-only embedding."""

    __tablename__ = "semantic_terms"
    __table_args__ = (UniqueConstraint("catalog_id", "slug", name="uq_semantic_term_catalog_slug"),)

    id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    catalog_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True),
        ForeignKey("catalogs.id", ondelete="CASCADE"),
        nullable=False,
        index=True,
    )
    name: Mapped[str] = mapped_column(String(255), nullable=False)
    slug: Mapped[str] = mapped_column(String(255), nullable=False)
    description: Mapped[str] = mapped_column(Text, nullable=False, default="")
    synonyms: Mapped[list[str]] = mapped_column(JSONB, nullable=False, default=list)
    # 'manual' | 'bundle' | 'auto' | 'ossie'
    source: Mapped[str] = mapped_column(String(16), nullable=False, default="manual")
    # 'ui' | 'bundle' | 'auto'
    managed_by: Mapped[str] = mapped_column(String(16), nullable=False, default="ui")
    # 'draft' | 'certified' | 'stale'
    certification_status: Mapped[str] = mapped_column(String(16), nullable=False, default="draft")
    certified_by: Mapped[uuid.UUID | None] = mapped_column(
        UUID(as_uuid=True), ForeignKey("users.id", ondelete="SET NULL"), nullable=True
    )
    certified_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    embedding: Mapped[list[float] | None] = mapped_column(JSONB, nullable=True)
    embedding_model: Mapped[str | None] = mapped_column(String(128), nullable=True)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), default=lambda: datetime.now(UTC)
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        default=lambda: datetime.now(UTC),
        onupdate=lambda: datetime.now(UTC),
    )

    catalog: Mapped["Catalog"] = relationship(back_populates="semantic_terms")
    certifier: Mapped["User | None"] = relationship(foreign_keys=[certified_by])
    mappings: Mapped[list["SemanticTermMapping"]] = relationship(
        back_populates="term", cascade="all, delete-orphan"
    )


class SemanticTermMapping(Base):
    """Links a business glossary term to a specific catalog table or column."""

    __tablename__ = "semantic_term_mappings"
    __table_args__ = (
        UniqueConstraint("term_id", "table_id", "column_name", name="uq_semantic_term_mapping"),
    )

    id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    term_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True),
        ForeignKey("semantic_terms.id", ondelete="CASCADE"),
        nullable=False,
        index=True,
    )
    table_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True),
        ForeignKey("catalog_tables.id", ondelete="CASCADE"),
        nullable=False,
        index=True,
    )
    column_name: Mapped[str | None] = mapped_column(String(255), nullable=True)

    term: Mapped["SemanticTerm"] = relationship(back_populates="mappings")
    table: Mapped["CatalogTable"] = relationship(foreign_keys=[table_id])


class SemanticRelationship(Base):
    """Catalog-scoped verified or drafted join relationship between two tables."""

    __tablename__ = "semantic_relationships"

    id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    catalog_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True),
        ForeignKey("catalogs.id", ondelete="CASCADE"),
        nullable=False,
        index=True,
    )
    left_table_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True),
        ForeignKey("catalog_tables.id", ondelete="CASCADE"),
        nullable=False,
        index=True,
    )
    right_table_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True),
        ForeignKey("catalog_tables.id", ondelete="CASCADE"),
        nullable=False,
        index=True,
    )
    join_keys: Mapped[list[dict[str, Any]]] = mapped_column(JSONB, nullable=False, default=list)
    # '1:1' | '1:N' | 'N:1' | 'M:N'
    cardinality: Mapped[str] = mapped_column(String(8), nullable=False, default="N:1")
    description: Mapped[str | None] = mapped_column(Text, nullable=True)
    verified_by_data: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    is_default: Mapped[bool] = mapped_column(Boolean, nullable=False, default=True)
    managed_by: Mapped[str] = mapped_column(String(16), nullable=False, default="ui")
    certification_status: Mapped[str] = mapped_column(String(16), nullable=False, default="draft")
    certified_by: Mapped[uuid.UUID | None] = mapped_column(
        UUID(as_uuid=True), ForeignKey("users.id", ondelete="SET NULL"), nullable=True
    )
    certified_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), default=lambda: datetime.now(UTC)
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        default=lambda: datetime.now(UTC),
        onupdate=lambda: datetime.now(UTC),
    )

    catalog: Mapped["Catalog"] = relationship(back_populates="semantic_relationships")
    left_table: Mapped["CatalogTable"] = relationship(foreign_keys=[left_table_id])
    right_table: Mapped["CatalogTable"] = relationship(foreign_keys=[right_table_id])
    certifier: Mapped["User | None"] = relationship(foreign_keys=[certified_by])


class SemanticMetric(Base):
    """Certified reusable SQL business metric (Apache Ossie SQL Attribute)."""

    __tablename__ = "semantic_metrics"
    __table_args__ = (
        UniqueConstraint("catalog_id", "slug", name="uq_semantic_metric_catalog_slug"),
    )

    id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    catalog_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True),
        ForeignKey("catalogs.id", ondelete="CASCADE"),
        nullable=False,
        index=True,
    )
    name: Mapped[str] = mapped_column(String(255), nullable=False)
    slug: Mapped[str] = mapped_column(String(255), nullable=False)
    description: Mapped[str] = mapped_column(Text, nullable=False, default="")
    base_table_id: Mapped[uuid.UUID | None] = mapped_column(
        UUID(as_uuid=True),
        ForeignKey("catalog_tables.id", ondelete="SET NULL"),
        nullable=True,
        index=True,
    )
    sql_expression: Mapped[str] = mapped_column(Text, nullable=False)
    required_filters: Mapped[list[str]] = mapped_column(JSONB, nullable=False, default=list)
    unit: Mapped[str | None] = mapped_column(String(64), nullable=True)
    tags: Mapped[list[str]] = mapped_column(JSONB, nullable=False, default=list)
    example_sql: Mapped[str | None] = mapped_column(Text, nullable=True)
    managed_by: Mapped[str] = mapped_column(String(16), nullable=False, default="ui")
    certification_status: Mapped[str] = mapped_column(String(16), nullable=False, default="draft")
    certified_by: Mapped[uuid.UUID | None] = mapped_column(
        UUID(as_uuid=True), ForeignKey("users.id", ondelete="SET NULL"), nullable=True
    )
    certified_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    embedding: Mapped[list[float] | None] = mapped_column(JSONB, nullable=True)
    embedding_model: Mapped[str | None] = mapped_column(String(128), nullable=True)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), default=lambda: datetime.now(UTC)
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        default=lambda: datetime.now(UTC),
        onupdate=lambda: datetime.now(UTC),
    )

    catalog: Mapped["Catalog"] = relationship(back_populates="semantic_metrics")
    base_table: Mapped["CatalogTable | None"] = relationship(foreign_keys=[base_table_id])
    certifier: Mapped["User | None"] = relationship(foreign_keys=[certified_by])
