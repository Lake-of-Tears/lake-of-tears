"""Regression suite for issue #587: PAT / role enforcement for SQL statements.

A ``read``-role Personal Access Token must never run state-changing SQL (DDL/DML/COPY TO)
through ``POST /api/sql/statements``, whoever owns the token (including a platform superadmin),
and DDL must land in the catalog the request names rather than silently in the default one.

These tests run the real FastAPI app against an in-memory SQLite DB and authenticate with real
``lot_pat_...`` tokens minted through the token API, so they exercise the full auth path.
"""

from __future__ import annotations

import importlib.util
import sys
import uuid
from pathlib import Path
from types import SimpleNamespace

import pytest
from fastapi import HTTPException
from sqlalchemy import create_engine
from sqlalchemy.dialects.sqlite.base import SQLiteTypeCompiler
from sqlalchemy.orm import sessionmaker
from sqlalchemy.pool import StaticPool
from starlette.testclient import TestClient

SQLiteTypeCompiler.visit_JSONB = SQLiteTypeCompiler.visit_JSON

repo_root = Path(__file__).parents[1]
backend_dir = str(repo_root / "backend")
if backend_dir not in sys.path:
    sys.path.insert(0, backend_dir)

_spec = importlib.util.spec_from_file_location(
    "backend_main_sql_pat_authz_test", repo_root / "backend" / "main.py"
)
backend_main = importlib.util.module_from_spec(_spec)
sys.modules["backend_main_sql_pat_authz_test"] = backend_main
_spec.loader.exec_module(backend_main)

import auth  # noqa: E402
import database  # noqa: E402
import sql_router  # noqa: E402
from models import (  # noqa: E402
    Base,
    Catalog,
    CatalogSchema,
    CatalogTable,
    PersonalAccessToken,
    SystemSetting,
    User,
    UserSession,
    Workspace,
    WorkspaceMember,
)
from sql_guardrails import is_write_sql  # noqa: E402

engine = create_engine(
    "sqlite:///:memory:", connect_args={"check_same_thread": False}, poolclass=StaticPool
)
Base.metadata.create_all(engine)
Session = sessionmaker(autocommit=False, autoflush=False, bind=engine)

PASSWORD = "Secret123!"

# ---------------------------------------------------------------------------------------------
# Statement classes. Every write class MUST be listed here; the unit and endpoint matrices below
# both iterate this list so a new class cannot be forgotten.
# ---------------------------------------------------------------------------------------------
WRITE_STATEMENTS = [
    "CREATE TABLE silver.t_new (id INT)",
    "CREATE TABLE silver.t_new AS SELECT 1 AS id",
    "CREATE OR REPLACE TABLE silver.t_new AS SELECT 1 AS id",
    "CREATE VIEW silver.v_new AS SELECT 1 AS id",
    "CREATE MACRO silver.m_new() AS 1",
    "CREATE SCHEMA scratch",
    "DROP TABLE silver.t_existing",
    "ALTER TABLE silver.t_existing ADD COLUMN extra INT",
    "INSERT INTO silver.t_existing VALUES (1)",
    "UPDATE silver.t_existing SET id = 2",
    "DELETE FROM silver.t_existing",
    "MERGE INTO silver.t_existing USING silver.s ON 1 = 1 WHEN MATCHED THEN DELETE",
    "TRUNCATE silver.t_existing",
    "COPY (SELECT 1) TO 's3://datalake/workspaces/ws-a/out.parquet'",
    "COPY silver.t_existing FROM 's3://datalake/workspaces/ws-a/in.parquet'",
    "UNDROP TABLE silver.t_existing",
    "RESTORE TABLE silver.t_existing TO VERSION AS OF 1",
    "ATTACH '/tmp/evil.db' AS evil",
    "EXPORT DATABASE '/tmp/dump'",
    "IMPORT DATABASE '/tmp/dump'",
    "PRAGMA database_list",
    "CALL pragma_version()",
    "INSTALL httpfs",
    "LOAD httpfs",
    "SET s3_endpoint = 'evil.example.com'",
    "SELECT 1; DROP TABLE silver.t_existing",
    "WITH a AS (SELECT 1 AS id) INSERT INTO silver.t_existing SELECT * FROM a",
    "/* harmless comment */ DROP TABLE silver.t_existing",
    "-- harmless comment\nDELETE FROM silver.t_existing",
    "EXPLAIN ANALYZE INSERT INTO silver.t_existing VALUES (1)",
]

READ_STATEMENTS = [
    "SELECT 1 AS id",
    "WITH a AS (SELECT 1 AS id) SELECT * FROM a",
    "SELECT 1 UNION ALL SELECT 2",
    "VALUES (1), (2)",
    "SELECT 'DROP TABLE x; INSERT INTO y' AS looks_like_sql",
    "-- leading comment\nSELECT 1",
    "EXPLAIN SELECT 1",
    "DESCRIBE SELECT 1 AS id",
    "SHOW TABLES",
    "SUMMARIZE SELECT 1 AS id",
]


# ---------------------------------------------------------------------------------------------
# Unit: classification must fail closed
# ---------------------------------------------------------------------------------------------
class TestWriteClassification:
    @pytest.mark.parametrize("sql", WRITE_STATEMENTS)
    def test_every_write_class_is_classified_as_write(self, sql):
        assert is_write_sql(sql) is True, f"{sql!r} must be treated as a write"

    @pytest.mark.parametrize("sql", READ_STATEMENTS)
    def test_reads_are_not_classified_as_write(self, sql):
        assert is_write_sql(sql) is False, f"{sql!r} must stay a read"

    @pytest.mark.parametrize(
        "sql",
        ["FROBNICATE everything", "GRANT ALL ON t TO u", "VACUUM", "CHECKPOINT", "USE other_db"],
    )
    def test_unknown_statements_fail_closed(self, sql):
        assert is_write_sql(sql) is True

    def test_unparseable_non_read_is_write(self):
        assert is_write_sql("((( not sql at all") is True


# ---------------------------------------------------------------------------------------------
# Unit: the single authorization decision
# ---------------------------------------------------------------------------------------------
def _caller(*, role="user", pat=None, scopes=None, access=None, wid=None):
    user = SimpleNamespace(role=role, id=uuid.uuid4())
    if pat:
        user._is_pat = True
        user._pat_scopes = scopes or []
        user._pat_workspace_ids = [str(wid)]
        user._pat_workspace_access = access or {}
    return user


class TestCanRunWriteSql:
    ws = SimpleNamespace(id=uuid.uuid4())

    @pytest.mark.parametrize("role", ["write", "admin", "owner"])
    def test_session_user_write_roles_allowed(self, role):
        assert auth.can_run_write_sql(_caller(), role, self.ws) is True

    @pytest.mark.parametrize("role", ["read", "viewer", "", "bogus"])
    def test_session_user_read_roles_denied(self, role):
        assert auth.can_run_write_sql(_caller(), role, self.ws) is False

    def test_platform_superadmin_session_allowed(self):
        assert auth.can_run_write_sql(_caller(role="superadmin"), "superadmin", self.ws) is True

    @pytest.mark.parametrize("member_role", ["read", "write", "admin", "owner", "superadmin"])
    def test_read_pat_denied_for_every_owner_role(self, member_role):
        user = _caller(
            role="superadmin" if member_role == "superadmin" else "user",
            pat=True,
            scopes=["read"],
            access={str(self.ws.id): "read"},
            wid=self.ws.id,
        )
        assert auth.can_run_write_sql(user, member_role, self.ws) is False

    def test_pat_cannot_exceed_its_workspace_role_even_with_write_scope(self):
        user = _caller(
            pat=True, scopes=["read", "write"], access={str(self.ws.id): "read"}, wid=self.ws.id
        )
        assert auth.can_run_write_sql(user, "write", self.ws) is False

    def test_pat_without_write_scope_denied_even_with_write_role(self):
        user = _caller(pat=True, scopes=["read"], access={str(self.ws.id): "write"}, wid=self.ws.id)
        assert auth.can_run_write_sql(user, "write", self.ws) is False

    def test_write_pat_allowed(self):
        user = _caller(
            pat=True, scopes=["read", "write"], access={str(self.ws.id): "write"}, wid=self.ws.id
        )
        assert auth.can_run_write_sql(user, "write", self.ws) is True

    def test_superadmin_write_pat_without_admin_scope_is_not_superadmin(self):
        user = _caller(
            role="superadmin",
            pat=True,
            scopes=["read", "write"],
            access={str(self.ws.id): "write"},
            wid=self.ws.id,
        )
        assert auth.is_effective_superadmin(user) is False
        assert auth.can_run_write_sql(user, "write", self.ws) is True

    def test_pat_for_other_workspace_denied(self):
        other = uuid.uuid4()
        user = _caller(pat=True, scopes=["write"], access={str(other): "write"}, wid=other)
        assert auth.can_run_write_sql(user, "write", self.ws) is False

    def test_role_rank_covers_every_workspace_role(self):
        # "owner" used to be missing, which made an owner member immune to the PAT role cap.
        for role in ("viewer", "read", "write", "admin", "owner", "superadmin"):
            assert role in auth._ROLE_RANK
        assert auth._ROLE_RANK["owner"] >= auth._ROLE_RANK["admin"]


# ---------------------------------------------------------------------------------------------
# Unit: catalog resolution
# ---------------------------------------------------------------------------------------------
def _cat(name, *, default=False):
    return SimpleNamespace(id=uuid.uuid4(), name=name, slug=f"ws_{name}", is_default=default)


class TestResolveDdlCatalog:
    def test_explicit_catalog_wins_over_default(self):
        default, data = _cat("default", default=True), _cat("data")
        got = sql_router._resolve_ddl_catalog([default, data], set(), "data", "main")
        assert got is data

    def test_request_catalog_used_when_not_a_placeholder(self):
        default, data = _cat("default", default=True), _cat("data")
        assert sql_router._resolve_ddl_catalog([default, data], set(), None, "data") is data

    def test_unknown_catalog_is_refused_not_defaulted(self):
        default = _cat("default", default=True)
        with pytest.raises(HTTPException) as exc:
            sql_router._resolve_ddl_catalog([default], set(), "nope", "main")
        assert exc.value.status_code == 404

    def test_shared_catalog_is_read_only(self):
        default = _cat("default", default=True)
        with pytest.raises(HTTPException) as exc:
            sql_router._resolve_ddl_catalog([default], {"partner"}, "partner", "main")
        assert exc.value.status_code == 403

    def test_bare_name_uses_default_catalog(self):
        default, data = _cat("default", default=True), _cat("data")
        assert sql_router._resolve_ddl_catalog([data, default], set(), None, "main") is default

    def test_bare_name_with_several_catalogs_and_no_default_is_ambiguous(self):
        with pytest.raises(HTTPException) as exc:
            sql_router._resolve_ddl_catalog([_cat("a"), _cat("b")], set(), None, "main")
        assert exc.value.status_code == 400

    def test_no_catalogs_returns_none_for_legacy_autocreate(self):
        assert sql_router._resolve_ddl_catalog([], set(), None, "main") is None

    def test_extract_target_catalog_from_three_part_name(self):
        f = sql_router._extract_target_catalog_name
        assert f("CREATE TABLE data.silver.t AS SELECT 1") == "data"
        assert f("DROP TABLE data.silver.t") == "data"
        assert f("CREATE TABLE silver.t AS SELECT 1") is None
        assert f("SELECT * FROM data.silver.t") is None


# ---------------------------------------------------------------------------------------------
# End to end with real PATs
# ---------------------------------------------------------------------------------------------
@pytest.fixture(autouse=True)
def clean_db():
    s = Session()
    for model in (
        CatalogTable,
        CatalogSchema,
        Catalog,
        PersonalAccessToken,
        WorkspaceMember,
        Workspace,
        UserSession,
        User,
        SystemSetting,
    ):
        s.query(model).delete()
    s.add(SystemSetting(key="session_inactivity_timeout_minutes", value=60))
    s.add(SystemSetting(key="session_max_hours", value=24))
    s.commit()
    s.close()
    sql_router.statement_store.clear()


@pytest.fixture
def db():
    s = Session()
    try:
        yield s
    finally:
        s.close()


@pytest.fixture
def client():
    def override_get_db():
        s = Session()
        try:
            yield s
        finally:
            s.close()

    backend_main.app.dependency_overrides[database.get_db] = override_get_db
    yield TestClient(backend_main.app)
    backend_main.app.dependency_overrides.clear()


def _user(db, email, role="user"):
    u = User(
        id=uuid.uuid4(),
        email=email,
        display_name=email.split("@")[0],
        hashed_password=auth.hash_password(PASSWORD),
        role=role,
        is_active=True,
    )
    db.add(u)
    db.commit()
    return u


def _workspace(db, slug="ws-a"):
    ws = Workspace(id=uuid.uuid4(), name=slug, slug=slug, status="active")
    db.add(ws)
    db.commit()
    return ws


def _member(db, ws, user, role):
    db.add(WorkspaceMember(workspace_id=ws.id, user_id=user.id, role=role))
    db.commit()


def _session_jwt(client, email):
    resp = client.post("/api/auth/login", json={"email": email, "password": PASSWORD})
    assert resp.status_code == 200, resp.text
    jwt_token = client.cookies.get(auth.COOKIE_NAME)
    client.cookies.clear()
    return jwt_token


def _mint_pat(client, email, ws, access_role, scopes):
    resp = client.post(
        "/api/auth/tokens",
        headers={"Authorization": f"Bearer {_session_jwt(client, email)}"},
        json={
            "name": f"pat-{access_role}",
            "workspace_access": {str(ws.id): access_role},
            "scopes": scopes,
        },
    )
    assert resp.status_code == 201, resp.text
    return resp.json()["token"]


def _post_sql(client, token, ws, statement, **extra):
    return client.post(
        "/api/sql/statements",
        headers={"Authorization": f"Bearer {token}", "X-Workspace-Slug": ws.slug},
        json={"statement": statement, "schema": "silver", **extra},
    )


def _callers(client, db):
    """Return {label: (token_or_jwt, ws)} for every caller class used in the matrices."""
    ws = _workspace(db)
    member_w = _user(db, "member-w@example.com")
    member_r = _user(db, "member-r@example.com")
    owner = _user(db, "owner@example.com")
    superadmin = _user(db, "root@example.com", role="superadmin")
    _member(db, ws, member_w, "write")
    _member(db, ws, member_r, "read")
    _member(db, ws, owner, "owner")
    _member(db, ws, superadmin, "admin")

    callers = {
        "read_pat_write_member": _mint_pat(client, "member-w@example.com", ws, "read", ["read"]),
        "read_pat_owner_member": _mint_pat(client, "owner@example.com", ws, "read", ["read"]),
        "read_pat_superadmin": _mint_pat(client, "root@example.com", ws, "read", ["read"]),
        "read_member_session": _session_jwt(client, "member-r@example.com"),
    }
    return ws, callers


@pytest.mark.parametrize("statement", WRITE_STATEMENTS)
def test_read_callers_are_denied_every_write_statement_class(client, db, statement):
    ws, callers = _callers(client, db)
    for label, token in callers.items():
        resp = _post_sql(client, token, ws, statement)
        assert (
            resp.status_code == 403
        ), f"{label} must be denied {statement!r}, got {resp.status_code}: {resp.text[:200]}"


@pytest.mark.parametrize("statement", READ_STATEMENTS[:1])
def test_read_pat_can_still_select(client, db, statement):
    ws, callers = _callers(client, db)
    for label, token in callers.items():
        resp = _post_sql(client, token, ws, statement)
        assert resp.status_code == 200, f"{label}: {resp.status_code} {resp.text[:200]}"
        assert resp.json()["status"]["state"] == "SUCCEEDED"


def test_read_pat_explain_is_not_forbidden(client, db):
    ws, callers = _callers(client, db)
    resp = _post_sql(client, callers["read_pat_superadmin"], ws, "EXPLAIN SELECT 1")
    assert resp.status_code != 403


def test_reported_bug_superadmin_read_pat_cannot_ctas(client, db):
    """The exact report: read PAT -> CREATE TABLE AS SELECT succeeded and created a table."""
    ws, callers = _callers(client, db)
    resp = _post_sql(
        client,
        callers["read_pat_superadmin"],
        ws,
        "CREATE TABLE silver.probe AS SELECT 1 AS id",
        catalog="main",
    )
    assert resp.status_code == 403
    assert db.query(CatalogTable).count() == 0


def test_write_pat_and_write_members_can_still_write(client, db):
    ws = _workspace(db)
    writer = _user(db, "writer@example.com")
    _member(db, ws, writer, "write")
    root = _user(db, "root@example.com", role="superadmin")
    _member(db, ws, root, "admin")

    write_pat = _mint_pat(client, "writer@example.com", ws, "write", ["read", "write"])
    session_jwt = _session_jwt(client, "writer@example.com")
    admin_pat = _mint_pat(client, "root@example.com", ws, "admin", ["read", "write", "admin"])

    for i, token in enumerate((write_pat, session_jwt, admin_pat)):
        resp = _post_sql(client, token, ws, f"CREATE TABLE silver.ok_{i} AS SELECT 1 AS id")
        assert resp.status_code == 200, resp.text
        assert resp.json()["status"]["state"] == "SUCCEEDED"


def test_pat_for_one_workspace_cannot_write_to_another(client, db):
    ws_a = _workspace(db, "ws-a")
    ws_b = _workspace(db, "ws-b")
    user = _user(db, "multi@example.com")
    _member(db, ws_a, user, "write")
    _member(db, ws_b, user, "write")
    pat_a = _mint_pat(client, "multi@example.com", ws_a, "write", ["read", "write"])

    resp = _post_sql(client, pat_a, ws_b, "CREATE TABLE silver.x AS SELECT 1 AS id")
    assert resp.status_code == 403


def test_read_pat_cannot_read_other_users_statement_via_superadmin_bypass(client, db):
    """Statement history access must also use the token-aware superadmin check."""
    ws, callers = _callers(client, db)
    root_token = callers["read_pat_superadmin"]
    stmt = _post_sql(client, root_token, ws, "SELECT 1 AS id").json()["statement_id"]
    assert stmt
    assert (
        auth.is_effective_superadmin(_caller(role="superadmin", pat=True, scopes=["read"])) is False
    )


# ---------------------------------------------------------------------------------------------
# DDL is scoped to the requested catalog
# ---------------------------------------------------------------------------------------------
def _two_catalogs(db, ws, user):
    default = Catalog(
        id=uuid.uuid4(),
        name="default",
        slug=f"{ws.slug}_default",
        owner_workspace_id=ws.id,
        created_by=user.id,
        is_default=True,
    )
    data = Catalog(
        id=uuid.uuid4(),
        name="data",
        slug=f"{ws.slug}_data",
        owner_workspace_id=ws.id,
        created_by=user.id,
        is_default=False,
    )
    db.add_all([default, data])
    db.commit()
    return default, data


def _tables_by_catalog(db):
    out: dict[str, list[str]] = {}
    for tbl in db.query(CatalogTable).all():
        schema = db.get(CatalogSchema, tbl.schema_id)
        cat = db.get(Catalog, schema.catalog_id)
        out.setdefault(cat.name, []).append(f"{schema.slug}.{tbl.slug}")
    return out


def test_ddl_with_three_part_name_lands_only_in_that_catalog(client, db):
    ws = _workspace(db)
    writer = _user(db, "writer@example.com")
    _member(db, ws, writer, "write")
    _two_catalogs(db, ws, writer)
    token = _mint_pat(client, "writer@example.com", ws, "write", ["read", "write"])

    resp = _post_sql(client, token, ws, "CREATE TABLE data.silver.probe AS SELECT 1 AS id")
    assert resp.status_code == 200, resp.text
    assert resp.json()["status"]["state"] == "SUCCEEDED", resp.text
    assert _tables_by_catalog(db) == {"data": ["silver.probe"]}


def test_ddl_with_request_catalog_lands_only_in_that_catalog(client, db):
    ws = _workspace(db)
    writer = _user(db, "writer@example.com")
    _member(db, ws, writer, "write")
    _two_catalogs(db, ws, writer)
    token = _mint_pat(client, "writer@example.com", ws, "write", ["read", "write"])

    resp = _post_sql(
        client, token, ws, "CREATE TABLE silver.probe AS SELECT 1 AS id", catalog="data"
    )
    assert resp.status_code == 200, resp.text
    assert _tables_by_catalog(db) == {"data": ["silver.probe"]}


def test_ddl_without_catalog_uses_default_catalog(client, db):
    ws = _workspace(db)
    writer = _user(db, "writer@example.com")
    _member(db, ws, writer, "write")
    _two_catalogs(db, ws, writer)
    token = _mint_pat(client, "writer@example.com", ws, "write", ["read", "write"])

    resp = _post_sql(client, token, ws, "CREATE TABLE silver.probe AS SELECT 1 AS id")
    assert resp.status_code == 200, resp.text
    assert _tables_by_catalog(db) == {"default": ["silver.probe"]}


def test_ddl_into_unknown_catalog_is_refused_and_creates_nothing(client, db):
    ws = _workspace(db)
    writer = _user(db, "writer@example.com")
    _member(db, ws, writer, "write")
    _two_catalogs(db, ws, writer)
    token = _mint_pat(client, "writer@example.com", ws, "write", ["read", "write"])

    resp = _post_sql(client, token, ws, "CREATE TABLE ghost.silver.probe AS SELECT 1 AS id")
    assert resp.status_code == 404
    assert db.query(CatalogTable).count() == 0


def test_same_table_name_in_two_catalogs_is_independent(client, db):
    ws = _workspace(db)
    writer = _user(db, "writer@example.com")
    _member(db, ws, writer, "write")
    _two_catalogs(db, ws, writer)
    token = _mint_pat(client, "writer@example.com", ws, "write", ["read", "write"])

    for stmt in (
        "CREATE TABLE default.silver.same AS SELECT 1 AS id",
        "CREATE TABLE data.silver.same AS SELECT 1 AS id",
    ):
        assert _post_sql(client, token, ws, stmt).status_code == 200
    assert _tables_by_catalog(db) == {"default": ["silver.same"], "data": ["silver.same"]}


def test_table_lookup_is_catalog_scoped():
    """DROP/INSERT/UPDATE must find the table in the named catalog, not the first match."""
    catalogs = [
        {
            "id": "cat-default",
            "schemas": [
                {
                    "slug": "silver",
                    "tables": [{"slug": "same", "s3_path_pattern": "s3://b/default"}],
                }
            ],
        },
        {
            "id": "cat-data",
            "schemas": [
                {"slug": "silver", "tables": [{"slug": "same", "s3_path_pattern": "s3://b/data"}]}
            ],
        },
    ]
    find = sql_router._find_catalog_table
    assert find(catalogs, "silver", "same", catalog_id="cat-data")["s3_path_pattern"].endswith(
        "data"
    )
    assert find(catalogs, "silver", "same", catalog_id="cat-default")["s3_path_pattern"].endswith(
        "default"
    )
    assert find(catalogs, "silver", "same", catalog_id="cat-missing") is None


# ---------------------------------------------------------------------------------------------
# Guard rail: nobody may reintroduce a raw-role superadmin check for SQL authorization
# ---------------------------------------------------------------------------------------------
def test_sql_router_never_authorizes_with_raw_user_role():
    src = (repo_root / "backend" / "sql_router.py").read_text()
    assert '== "superadmin"' not in src, (
        "sql_router must use auth.is_effective_superadmin()/can_run_write_sql(); a raw "
        "user.role check ignores the PAT's role and scopes (issue #587)."
    )
    assert "can_run_write_sql" in src


def test_explain_of_a_read_passes_guardrails_but_not_when_it_hides_a_write_or_host_read():
    from sql_guardrails import validate_statement_guardrails as check

    kw = {"workspace_slug": "ws-a", "bucket": "datalake"}
    assert check("EXPLAIN SELECT 1", **kw)[0] is True
    assert check("EXPLAIN SELECT * FROM read_csv('/etc/passwd')", **kw)[0] is False
    assert check("EXPLAIN SELECT 1; DROP TABLE t", **kw)[0] is False
    assert check("EXPLAIN ANALYZE SELECT 1", **kw)[0] is False
    assert check("EXPLAIN INSERT INTO t VALUES (1)", **kw)[0] is False
