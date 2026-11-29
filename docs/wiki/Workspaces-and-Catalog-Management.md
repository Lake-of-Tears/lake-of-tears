# Workspaces and Catalog Management: User & Administrator Guide

This guide provides a comprehensive overview of how Lake of Tears enforces **workspace isolation**, how **catalogs** structure lakehouse data, and how administrators and users manage multi-tenancy, federated asset sharing, and multi-environment segregation across the Lake UI and REST APIs.

For underlying architectural rationale and trade-offs, refer to [ADR 0002: Workspace Isolation Architecture](../decisions/0002-workspace-isolation-architecture.md).

---

## 1. Workspace Isolation Architecture & Tenant Boundaries

A **workspace** is the primary tenant boundary in Lake of Tears. It logically segregates teams, functional departments (such as `engineering`, `analytics`, `finance`), and deployment environments (such as `dev`, `staging`, `prod`) within a unified lakehouse cluster.

Every workspace owns its catalogs, ingestion configurations, pipelines, notebooks, and dashboards. Users belong to one or more workspaces with explicit role assignments (`admin`, `write`, or `read`). Superadmins can view and administer every workspace across the platform.

```mermaid
flowchart TD
    subgraph Platform["Lake of Tears Platform"]
        SA["Superadmin / Platform Admin"]
        Auth["Authentication & SSO Middleware"]
    end

    subgraph WS_Prod["Production Workspace ('prod')"]
        S3_Prod["MinIO Prefix:<br/>workspaces/prod/"]
        Cat_Prod["Catalogs & Tables"]
        Pipe_Prod["Airflow DAGs (ws_prod_*)"]
    end

    subgraph WS_Dev["Development Workspace ('dev')"]
        S3_Dev["MinIO Prefix:<br/>workspaces/dev/"]
        Cat_Dev["Catalogs & Tables"]
        Pipe_Dev["Airflow DAGs (ws_dev_*)"]
    end

    Platform --> WS_Prod
    Platform --> WS_Dev
    WS_Dev -.->|"Federated Read Share (Approved)"| WS_Prod
```

### Storage Prefix Partitioning & S3 Jailing

All physical Parquet files, raw ingest records, vector embeddings, and catalog table data are strictly jailed inside the workspace's designated MinIO/S3 key prefix:

```
s3://datalake/workspaces/<workspace_slug>/
```

| Asset Category | Jailed Storage Key Layout | Description |
|---|---|---|
| **Raw Ingest** | `s3://datalake/workspaces/<slug>/raw/<source>/year=YYYY/month=MM/day=DD/` | Files captured by scheduled connectors and landing webhooks |
| **Vector Embeddings** | `s3://datalake/workspaces/<slug>/embeddings/<table_slug>/data.parquet` | Chunked text vectors for semantic RAG and NL-to-SQL search |
| **Catalog Tables** | `s3://datalake/workspaces/<slug>/<catalog>/<schema>/<table>/data.parquet` | Hive-partitioned analytics data registered in catalogs |

> [!IMPORTANT]
> The storage browser (`GET /api/storage/browse` and UI `/storage`) enforces this jail automatically. A user in workspace `analytics` cannot navigate to, list, upload to, or delete objects outside `workspaces/analytics/`. Any path traversal (`../`) or cross-prefix reference is rejected with `HTTP 403 Forbidden`.

### DuckDB SQL Guardrails & View Encapsulation

Because DuckDB runs embedded in-process with access to MinIO credentials via the `httpfs` extension, Lake of Tears uses an AST-level query inspection engine (`sqlglot`) to guarantee query-layer isolation:

1. **Catalog View Encapsulation:** When users run queries in the SQL Editor or AI Genie, tables are registered as logical views (`catalog.schema.table`). Users do not construct raw storage paths manually.
2. **AST-Level Path Inspection:** Before executing any SQL containing table-reading functions (`read_parquet`, `parquet_scan`, `scan_parquet`, `read_csv`, `read_json`, `delta_scan`, `iceberg_scan`, `glob`), the query is parsed into an Abstract Syntax Tree.
3. **Fail-Closed Enforcement:** Every S3 URI is validated. It must reside inside `s3://datalake/workspaces/<active_workspace_slug>/` or match an authorized shared catalog pattern. Unrecognized paths or parse failures containing S3 strings immediately trigger `SQLGuardrailViolation` (`HTTP 403 Forbidden`).

```mermaid
flowchart LR
    A["User SQL Query"] --> B["AST Parser (sqlglot)"]
    B --> C{"References raw S3 URI?"}
    C -- No --> D["Allow Execution via Registered Views"]
    C -- Yes --> E{"Path within active workspace jail or approved shared catalog?"}
    E -- Yes --> F["Execute Query"]
    E -- No --> G["Block (HTTP 403 Forbidden)"]
```

### Workspace Switching & the `lake_workspace_id` Cookie

The Lake UI maintains your active workspace in an HTTP cookie named `lake_workspace_id`:

| Property | Value |
|---|---|
| **Cookie Name** | `lake_workspace_id` |
| **Lifetime** | 30 days |
| **SameSite** | `Lax` |
| **Cleared** | On logout or workspace deletion |

![Workspace switcher showing Default and Analytics](images/workspace-switcher.jpg)

On each request, UI middleware evaluates the cookie:
- If valid and matches a workspace you belong to (or have an approved share for), that workspace context is activated.
- If missing, expired, or pointing to a deleted workspace, the UI falls back to the first accessible workspace in your list without interrupting your session.

---

## 2. Role-Based Access Control (RBAC) & Membership

Lake of Tears uses a **two-tier RBAC architecture**: Global Platform Roles and Scoped Workspace Roles.

```mermaid
flowchart TD
    subgraph Global["Global Platform Roles"]
        SA["superadmin"]
        U["user"]
    end

    subgraph Scoped["Workspace Roles (Per-Workspace)"]
        WA["admin"]
        WW["write"]
        WR["read"]
    end

    SA -->|"Full system control"| Scoped
    U -->|"Membership or Share"| Scoped
```

### Global Platform Roles (`User.role`)

- **`superadmin`:** Full administrative control over the entire platform. Can create, soft-delete, restore, or hard-purge any workspace, adjust global retention grace periods, manage AI provider keys, and inspect all platform telemetry.
- **`user`:** Standard platform user. Access is strictly scoped to the workspaces where they hold direct membership or approved guest shares.

### Scoped Workspace Roles (`WorkspaceMember.role`)

Every member within a workspace holds one of three roles:

| Capability | `admin` | `write` | `read` |
|---|:---:|:---:|:---:|
| Switch into workspace & view dashboards | Yes | Yes | Yes |
| Run SQL queries & AI Assistant (within guardrails) | Yes | Yes | Yes |
| Browse catalogs, schemas, tables, and storage | Yes | Yes | Yes |
| View pipeline execution logs | Yes | Yes | Yes |
| Create, update, or delete catalog tables & schemas | Yes | Yes | No |
| Trigger data ingestion runs & connector syncs | Yes | Yes | No |
| Execute Jupyter notebooks & scheduled pipelines | Yes | Yes | No |
| Upload objects into workspace storage prefix | Yes | Yes | No |
| Run anomaly detection on workspace tables | Yes | Yes | No |
| Invite, modify, or remove workspace members | Yes | No | No |
| Approve / reject inbound workspace share requests | Yes | No | No |
| Approve / reject inbound catalog access requests | Yes | No | No |
| Configure workspace settings & rename workspace | Yes | No | No |
| Soft-delete or purge owned catalogs | Yes | No | No |

### SQL Statement Classes by Role (and Personal Access Tokens)

The SQL Statements API (`POST /api/sql/statements`, used by `angler sql` and the SQL Editor) classifies every statement **fail-closed**: only `SELECT`, `WITH ... SELECT`, `VALUES`, `DESCRIBE`, `SHOW`, `SUMMARIZE` and `EXPLAIN` of a read are *read* statements. Everything else is a *write*.

| Statement class | `read` | `write` | `admin` / `owner` |
|---|:---:|:---:|:---:|
| `SELECT`, `WITH ... SELECT`, `VALUES`, `DESCRIBE`, `SHOW`, `SUMMARIZE`, `EXPLAIN` | Yes | Yes | Yes |
| `CREATE` (table, view, macro, schema), `CREATE TABLE AS`, `DROP`, `ALTER`, `TRUNCATE` | 403 | Yes | Yes |
| `INSERT`, `UPDATE`, `DELETE`, `MERGE` | 403 | Yes | Yes |
| `COPY ... TO`, `COPY ... FROM` (workspace prefix only), `UNDROP`, `RESTORE` | 403 | Yes | Yes |
| `ATTACH`, `INSTALL`, `LOAD`, `PRAGMA`, `SET`, `EXPORT/IMPORT DATABASE`, `CALL` | 403 | 403 | 403 (blocked for every role) |

**Personal Access Tokens never exceed their grant.** A token's effective rights are the *lower* of (a) the token's role on the workspace (`read`, `write`, `admin`; see `angler tokens create --role`) and (b) the creator's own workspace role. A `read` token is read-only even if its creator is a workspace `owner` or a platform `superadmin`; a platform superadmin is only treated as one by a token that carries the `admin` scope. Write attempts by a read-only caller are rejected with `403`.

**DDL is scoped to one catalog.** The target catalog is, in order: the catalog in a three-part name (`catalog.schema.table`), the request's `catalog`, then the workspace default catalog. A catalog that does not exist in the workspace returns `404`, a shared (read-only) catalog returns `403`, and a bare name in a multi-catalog workspace with no default returns `400` asking for an explicit catalog.

---

## 3. Workspace Administration & Lifecycle

### System Workspace Protection

When Lake of Tears boots for the first time, the platform automatically provisions a **Default** workspace (`is_system = true`).
- The default workspace cannot be deleted or marked inactive.
- Attempting to delete it via API returns `HTTP 409 Conflict`.
- In the Lake UI, the Default workspace displays a **System** badge with deletion actions permanently disabled.

![Superadmin workspace list: Default is protected with a System badge](images/admin-workspaces.jpg)

### Creating a Workspace

- **Superadmins** can create workspaces at any time from **Settings > Admin > Workspaces** or via `POST /api/workspaces`.
- **Standard Users** can also create workspaces (`POST /api/workspaces`). The creator is automatically assigned the `admin` role for that workspace, and a protected `default` catalog is initialized.

### Inactivity Lifecycle & Automated Purging

Workspaces support two deletion modes:

| Mode | Trigger | Effect | Reversible? |
|---|---|---|---|
| **Soft Delete** (Mark Inactive) | Superadmin clicks "Mark Inactive" or calls `DELETE /api/admin/workspaces/{id}?mode=soft` | `status` set to `inactive`; owned catalogs soft-deleted; grace period scheduled (`scheduled_purge_at`) | Yes, via `POST /api/admin/workspaces/{id}/restore` |
| **Hard Delete** (Delete Now) | Superadmin types exact workspace name or calls `DELETE /api/admin/workspaces/{id}?mode=hard` | Storage objects deleted from MinIO immediately; database records permanently removed | No |

```mermaid
stateDiagram-v2
    [*] --> active: Created
    active --> inactive: Superadmin marks inactive (soft delete)
    inactive --> active: Restore workspace
    inactive --> purged: Grace period expires (hourly Airflow DAG)
    active --> purged: Hard delete (typed name confirmation)
    purged --> [*]
```

1. **Grace Period (`workspace_inactive_grace_period_days`):** Configured in platform settings (default `30` days). During this window, the workspace name remains reserved.
2. **Automated Purging DAG (`purge_inactive_workspaces`):** Runs **hourly** (`0 * * * *`). It finds workspaces where `status = 'inactive'` and `scheduled_purge_at <= now()`, purges all associated objects in MinIO (`workspaces/<slug>/`), and deletes database records.
3. **Workspace Restoration:** Calling `POST /api/admin/workspaces/{id}/restore` reverts the workspace to `active`, reactivates owned catalogs, and restores member access without data loss.

---

## 4. User Workspace Sharing (Guest Access)

In addition to direct membership, Lake of Tears supports **User Workspace Sharing**. This mechanism allows an external user to collaborate within a workspace under guest `read` permissions without granting full membership or write capabilities.

### User Workspace Sharing vs. Catalog Sharing

| Feature | User Workspace Sharing (`WorkspaceShare`) | Catalog Access Sharing (`CatalogAccess`) |
|---|---|---|
| **Scope** | Entire workspace environment | Specific catalog only |
| **Beneficiary** | Individual user account | An entire consumer workspace |
| **Permissions** | Guest `read` access across catalogs, storage, dashboards | Read access to schemas and tables under `<owner>.<catalog>` |
| **Switcher** | Workspace appears in user's workspace switcher (`🔗 Shared`) | Catalog appears in consumer workspace's catalog list |

### Sharing Lifecycle Workflow

```mermaid
sequenceDiagram
    actor User as Requesting User
    participant UI as Lake UI / API
    actor Admin as Workspace Admin
    participant S3 as Storage / DuckDB

    User->>UI: Request share (POST /api/workspaces/{id}/shares)
    UI-->>User: Status: "pending"
    Note over Admin,UI: Inbound share notification appears in Workspace Settings
    Admin->>UI: Review & Approve (PATCH /api/workspaces/{id}/shares/{share_id})
    UI-->>Admin: Status: "approved"
    User->>UI: Switch to shared workspace (lake_workspace_id cookie)
    UI->>S3: SQL Guardrails permit read-only execution
    User-->>UI: Browses catalogs & dashboards (🔗 Shared badge displayed)
    User->>UI: Disconnect Share (DELETE /api/workspaces/{id}/shares)
    UI-->>User: Share revoked; UI returns to primary workspace
```

### Step-by-Step Guide: Managing User Workspace Shares

1. **Requesting Access:**
   - A user who is not a member navigates to the workspace directory or submits `POST /api/workspaces/{workspace_id}/shares`.
   - The share enters `pending` status. Users can track their pending requests via `GET /api/workspaces/shares/mine`.
2. **Reviewing & Approving:**
   - Workspace admins navigate to **Settings > Workspace > Shares** or call `GET /api/workspaces/{workspace_id}/shares?status=pending`.
   - The admin clicks **Approve** or **Reject** (`PATCH /api/workspaces/{workspace_id}/shares/{share_id}` with `{"status": "approved"}`).
3. **Collaborating as a Guest:**
   - Once approved, the workspace appears in the user's workspace switcher marked with a `🔗 Shared` badge.
   - The user operates with guest `read` permissions: they can view dashboards, browse catalog schemas, inspect pipeline schedules, and execute queries. Write operations (ingestion, table drops, settings modifications) are blocked.
4. **Disconnecting a Workspace Share:**
   - **By the User:** In the top bar or workspace switcher, click the workspace options and select **Disconnect Share**. A confirmation modal opens. Confirming issues `DELETE /api/workspaces/{workspace_id}/shares`, immediately revoking access and redirecting to the user's primary workspace.
   - **By the Admin:** Admins can revoke any share at any time from **Settings > Workspace > Shares** via `DELETE /api/workspaces/{workspace_id}/shares/{share_id}`.

---

## 5. Catalog Management & Federated Sharing

A **catalog** organizes tables into schemas (`catalog > schema > table`). Each catalog belongs to exactly one owning workspace.

### Default Catalog Protection

Every workspace receives a `default` catalog upon creation (`is_default = true`). It cannot be soft-deleted, renamed, or purged. API calls attempting to delete it return `HTTP 409 Conflict`, and the UI displays a **Protected** badge.

### Catalog Deletion & Purge Lifecycle

| Step | Initiator | Action |
|---|---|---|
| **Soft Delete** | Workspace Admin | `deleted_at` and `scheduled_purge_at` are set based on `catalog_soft_delete_days` (default 30). The catalog is hidden from search; external shares are suspended. |
| **Reactivate** | Workspace Admin | Clears purge dates and reactivates suspended external catalog shares. |
| **Delete Now (Purge)** | Workspace Admin or Superadmin | Removes Parquet objects from MinIO first, then drops database records (`POST /api/catalogs/{id}/purge`). Requires typing the exact catalog name. |

The Airflow maintenance DAG `purge_deleted_catalogs` runs **daily at 02:00** to permanently purge expired soft-deleted catalogs.

### Cross-Workspace Federated Catalog Sharing

When two workspaces need to share data without copying Parquet files across prefixes, they use **Federated Catalog Access**:

```mermaid
sequenceDiagram
    actor Consumer as Consumer WS Admin
    participant API as Lake Backend
    actor Owner as Owner WS Admin
    participant DuckDB as DuckDB Engine

    Consumer->>API: Request read grant (POST /api/catalogs/{id}/access)
    API->>Owner: Inbound Access Request displayed
    Owner->>API: Approve grant (PATCH /api/catalogs/access/{grant_id})
    API-->>Consumer: Catalog visible as <Owner_Workspace>.<Catalog_Name>
    Consumer->>DuckDB: SELECT * FROM owner_ws.catalog.schema.table
    DuckDB-->>Consumer: Query executes directly against owner S3 Parquet
```

![Owned catalogs with protected default and pending inbound request](images/catalogs-and-pending-request.jpg)

![Shared catalog Default.production with read access](images/shared-catalog-approved.jpg)

- **Naming Convention:** Shared catalogs are mounted in the consumer workspace as `<owning_workspace>.<catalog_name>`.
- **Zero Replication:** Data is read directly from the owner's MinIO prefix. The SQL guardrail engine automatically whitelists the owner's Parquet path patterns for the consumer workspace.
- **Revocation:** Either workspace admin can remove the grant at any time via `DELETE /api/workspaces/{workspace_id}/catalogs/{catalog_id}/shared`.

### Creating Schemas & Tables via Catalog Explorer UI

The Lake of Tears Catalog Explorer (`/catalog`) provides Databricks-parity asset creation workflows directly within the browser interface:

```mermaid
flowchart TD
    Catalog["Catalog Explorer (/catalog)"] -->|"'+ Schema' Button"| CreateSchema["Create Schema Modal<br/>(Name, S3 Prefix, AI Description)"]
    Catalog -->|"'+ Table' Dropdown"| TableOptions{"Table Creation Path"}
    TableOptions -->|"1. File Upload"| UploadWizard["File Upload Wizard<br/>(CSV, Parquet, JSON, NDJSON)<br/>Interactive Column Schema Preview"]
    TableOptions -->|"2. SQL Editor"| SQLEditor["Lake SQL Editor<br/>(Pre-populated DDL Template)"]
    TableOptions -->|"3. AI Prompt"| PromptToTable["AI Prompt to Table<br/>(Natural Language -> TOON -> DDL)"]
    UploadWizard --> Ingest["Parquet Storage & DuckDB View"]
    PromptToTable --> Ingest
```

#### 1. "Create Schema" in Catalog Explorer
- **UI Trigger:** `+ Schema` button located in the header of each catalog card.
- **Form Controls:**
  - **Catalog Selector:** Pre-selected to current catalog.
  - **Schema Name:** User-defined identifier automatically converted into a valid SQL slug.
  - **Storage Prefix Preview:** Automatically displays the jailed path `workspaces/<ws_slug>/.../<schema_slug>/` enforcing workspace isolation.
  - **AI Generate Description:** 1-click button invoking the workspace LLM to draft concise, professional business descriptions based on the schema's domain name.

#### 2. "Create Table" in Catalog Explorer
Located on each schema row, the `+ Table` dropdown offers three distinct ingestion and definition workflows:

- **A. File Upload Wizard (`CSV`, `TSV`, `JSON`, `NDJSON`, `Parquet`):**
  - **Drag-and-Drop Zone:** Drop any structured dataset to trigger automatic DuckDB schema inference and row sampling.
  - **Interactive Column Preview Grid:** Review inferred columns, edit target column names, choose data types from a dropdown (`VARCHAR`, `BIGINT`, `INTEGER`, `DOUBLE`, `BOOLEAN`, `TIMESTAMP`, `DATE`, `JSON`), toggle column inclusion, and configure nullability (`NOT NULL`).
  - **Managed Ingestion:** Converts data into optimized Parquet files inside `workspaces/<ws>/<catalog>/<schema>/<table>/` and registers the DuckDB view instantly.
- **B. Create in SQL Editor:**
  - Opens the Lake SQL Editor pre-populated with a starter `CREATE TABLE "<schema>"."<table_name>" (...)` DDL template targeted at the active catalog and schema.
- **C. AI-Powered Prompt to Table (Natural Language / TOON):**
  - Enter dataset specifications in plain English (e.g. *"Create a silver customer orders table with order_id, customer_id, line_items JSON, total_amount, and status"*).
  - Generates compact **TOON** specification, presents side-by-side syntax-highlighted TOON and interactive column preview cards, and initializes the table with a single click.

### AI-First TOON Integration (Token-Oriented Object Notation)

To minimize token consumption when injecting lakehouse schemas into autonomous LLM agents or Lake Asset Bundles (LABs), Lake of Tears provides built-in TOON serialization:

- **1-Click Export to TOON:**
  - **Schema Level:** Click `TOON` on any schema row to export the schema definition and its child tables in compact `schema.toon` format.
  - **Table Level:** Click `Export TOON` in the Table Details slide-over drawer to export table columns, types, nullability, and comments as `table.toon`.
  - **Modal Actions:** Copy directly to clipboard or download `.toon` file. Reduces LLM prompt overhead by **30–60%** compared to verbose JSON/YAML schemas.
- **Enrich with AI:**
  - 1-click action in Table Details drawer to automatically generate semantic business summaries and per-column documentation for existing datasets.

### Schema & Table Deletion, CASCADE Drops, and 7-Day UNDROP Recovery

Lake of Tears provides Databricks parity for schema and table lifecycle management, including safety modals, dependency checks, physical trash storage isolation, and a 7-day retention window for instant disaster recovery:

```mermaid
flowchart TD
    UIAction["Delete triggered in Catalog Explorer or SQL Editor"] --> Target{"Asset Type"}
    Target -- "Table" --> TableCheck{"Managed or External?"}
    TableCheck -- "Managed Table" --> MoveTrash["Move Parquet data to workspaces/{ws}/.trash/{asset_id}/<br/>Move vector embeddings to .trash/{asset_id}_embeddings/"]
    TableCheck -- "External Table" --> DropMeta["Drop catalog metadata only<br/>Raw storage left untouched"]
    
    Target -- "Schema" --> CascadeCheck{"Contains child tables?"}
    CascadeCheck -- "No" --> SoftDelSchema["Soft-delete schema record into deleted_catalog_assets"]
    CascadeCheck -- "Yes & cascade=false" --> RestrictErr["Reject with 409 Conflict (RESTRICT)"]
    CascadeCheck -- "Yes & cascade=true" --> BatchDrop["Generate batch_id<br/>Soft-delete child tables to .trash/<br/>Soft-delete schema into deleted_catalog_assets"]

    MoveTrash --> ArchiveRecord[("deleted_catalog_assets<br/>Postgres Table (7-day TTL)")]
    DropMeta --> ArchiveRecord
    SoftDelSchema --> ArchiveRecord
    BatchDrop --> ArchiveRecord

    ArchiveRecord --> Recovery{"Within 7 Days?"}
    Recovery -- "UNDROP executed (UI or SQL)" --> RestoreAction["Move storage back from .trash/<br/>Restore table/schema records to active catalog"]
    Recovery -- "TTL Expired (> 7 days)" --> PurgeAction["Background sweeper permanently deletes .trash/ files & records"]
```

#### 1. Table Deletion in Catalog View
- **UI Trigger:** `Delete` action in the Table Details slide-over drawer (`#table-panel`).
- **Safety & Typing Confirmation Modal:**
  - Requires the user to type the exact table name before confirming deletion.
  - **Managed vs. External Awareness:** Clearly indicates whether raw storage and embeddings will be moved to the 7-day trash or if only catalog metadata is dropped.
  - **Pipeline & DAG Dependency Check:** Dynamically inspects workspace Airflow DAG Python files and `PipelineMetadata` descriptions, warning operators if downstream ETL workflows reference the table.

#### 2. Schema Deletion with CASCADE
- **UI Trigger:** Trash icon action on custom schema rows in Catalog Explorer (locked medallion schemas `bronze`, `silver`, `gold` are strictly protected and cannot be deleted).
- **Interactive Cascade Control:**
  - If child tables or views exist, deletion without CASCADE is blocked (matching standard SQL `RESTRICT` behavior with `409 Conflict`).
  - Checking the `Delete all tables and views contained in this schema (CASCADE)` checkbox soft-deletes the schema and all child assets in a unified batch (`batch_id`).

#### 3. 7-Day Soft-Delete & UNDROP Recovery
- **Dedicated Archive Store (`deleted_catalog_assets`):** Complete snapshots of dropped table schemas, column definitions, vector indices, and storage references are preserved without unique slug collision issues.
- **Top Header Trash Drawer:**
  - Click the `Trash (N)` pill button in the top navigation bar to open the Recently Deleted drawer.
  - View soft-deleted assets, who dropped them, and real-time countdown badges (e.g. `6.8d remaining`).
  - **1-Click Restore:** Restores table or schema (including all cascaded child tables) and moves physical S3 data back instantly.
  - **Purge Now:** Admin action to immediately hard-delete assets without waiting for the 7-day TTL.
- **SQL UNDROP Execution:**
  - Run `UNDROP TABLE <catalog>.<schema>.<table_name>` or `UNDROP SCHEMA <catalog>.<schema>` directly in the Lake SQL Editor (`/sql`).
  - Lake of Tears intercepts and executes the restore pipeline before the DuckDB engine, returning formatted execution success manifests.

### Inline Description Editing & Drag-and-Drop Reordering

Lake of Tears enables users to personalize their Catalog Explorer (`/catalog`) directly in-place:

#### 1. Click-to-Edit Descriptions
- **"No description" Placeholder:** Catalogs created without a description (or with empty text) display a muted italic *"No description"* label instead of being blank.
- **Inline Editing:** Clicking the description text or adjacent pencil icon switches into an inline editing input.
  - **Save:** Click the checkmark (✓) button or press `Enter` (or `Cmd/Ctrl+Enter`).
  - **Cancel:** Click the cross (✕) button or press `Escape`.
- **Permissions:** Editing descriptions is permitted for users with `owner` or `write` access on the catalog (`catalog.my_access in ("owner", "write")`), as well as superadmins. Read-only users view static text without editing affordances.
- **Optimistic Updates:** UI updates instantly with optimistic local feedback, accompanied by a toast notification upon successful persistence via `PATCH /api/catalogs/{catalog_id}`.

#### 2. Drag-and-Drop Catalog Reordering
- **Native HTML5 DnD:** Full card headers can be dragged and dropped into any custom order without external JavaScript libraries. Standard single-click expand/collapse accordion behavior is fully preserved.
- **Section Boundary Preservation:** Catalogs are strictly segregated within their respective sections:
  - *Native Workspace Catalogs:* Reordered within the native workspace section.
  - *Shared with You:* Reordered within the shared section.
  - Dragging across section boundaries is disallowed.
- **Visual Feedback:** A glowing drop indicator line dynamically renders above or below the hovered target card.
- **Per-User View Persistence:** Custom catalog orders are autosaved per user per workspace to the `user_workspace_preferences` table via `PUT /api/workspaces/{workspace_id}/user-preferences/catalog-order`:
  ```json
  {
    "native_catalog_order": ["<catalog-uuid-1>", "<catalog-uuid-2>"],
    "shared_catalog_order": ["<shared-uuid-1>", "<shared-uuid-2>"]
  }
  ```
  Changes made by one user only affect their personal view, preserving personalized workflows without altering teammates' preferences.

---

## 6. UI Asset Isolation & the "Hide Shared Assets" Toggle

When multiple catalogs or workspaces are shared with you, views can become crowded. Lake of Tears provides visual badges and an instant visibility filter to distinguish native assets from shared assets.

### Recognizing Shared vs. Native Assets

Every shared object in the Lake UI is rendered with distinct styling:
- **Visual Badge:** Shared items display `🔗 Shared · <workspace_name>` or `🔗 Shared · Read-Only`.
- **Segregated Sections:** In the Catalog, Notebooks, Pipelines, and Storage explorers, assets are divided into two clear collapsible groups:
  - **Native Workspace Assets:** Objects created and owned by your current workspace.
  - **Shared with You:** Catalogs and assets federated from other workspaces.

### The "Hide Shared Assets" Global UI Toggle

A visibility toggle is located in the top navigation bar whenever shared objects exist:

```
[ ● Shared: Visible ]   <─── Click to toggle ───>   [ ○ Shared: Hidden ]
 (Cyan Dot, Active)                                  (Gray Dot, Muted)
```

- **Persistence:** Your preference is preserved across page navigations in browser `localStorage` (`lake_show_shared_objects`).
- **Instant Filtering:** Toggling to **Hidden** applies the CSS class `hide-shared-objects` to the document `<body>`. All `.shared-with-you-section`, `.shared-object-item`, and `.shared-object-badge` elements fade out immediately without reloading the page.
- **Event Dispatching:** Triggers a window event `lake:shared-objects-toggle` so dynamic components (such as DuckDB schema trees and SQL auto-completers) adjust their displays in real time.

```mermaid
flowchart TD
    Click["User clicks 'Shared: Visible / Hidden' toggle"] --> Check{"Current state visible?"}
    Check -- Yes --> SetHidden["Set localStorage 'lake_show_shared_objects' = false<br/>Add .hide-shared-objects to body<br/>Set button state: 'Shared: Hidden' (Gray dot)"]
    Check -- No --> SetVisible["Set localStorage 'lake_show_shared_objects' = true<br/>Remove .hide-shared-objects from body<br/>Set button state: 'Shared: Visible' (Cyan dot)"]
    SetHidden --> Dispatch["Dispatch window event 'lake:shared-objects-toggle'"]
    SetVisible --> Dispatch
    Dispatch --> Render["Catalog, Notebooks, Storage, and SQL sidebars update instantly"]
```

---

## 7. Best Practices: Multi-Environment & Department Segregation

### Multi-Environment Segregation (Dev, Staging, Prod)

To prevent accidental data loss, schema corruption, or unauthorized production queries, structure your environments into discrete workspaces:

```mermaid
flowchart LR
    subgraph Dev["Workspace: dev"]
        D_Store["s3://datalake/workspaces/dev/"]
        D_User["Developers: admin / write"]
    end

    subgraph Staging["Workspace: staging"]
        S_Store["s3://datalake/workspaces/staging/"]
        S_User["CI/CD Runner: write<br/>Engineers: read"]
    end

    subgraph Prod["Workspace: prod"]
        P_Store["s3://datalake/workspaces/prod/"]
        P_User["Service Accounts: write<br/>Developers: read (or Guest Share)"]
    end

    Dev -.->|"Validate ETL"| Staging
    Staging -.->|"Promote pipelines"| Prod
    Prod -.->|"Federated Read Grant"| Dev
```

1. **Jailed Storage Prefixes:** Test runs in `dev` write to `workspaces/dev/raw/` and can never overwrite `workspaces/prod/`.
2. **Least Privilege Member Roles:**
   - Developers receive `admin` or `write` in `dev`.
   - In `prod`, developers hold `read` (or request temporary User Workspace Shares). Only automated deployment service accounts hold `write`.
3. **Safe Production Modeling:**
   - Rather than syncing production data to staging/dev, share production catalogs via **Catalog Access Grants** (`read-only`).
   - Analysts query production data directly through DuckDB views without copying terabytes of Parquet files.

### Departmental Segregation (Finance, Engineering, HR, SecOps)

```mermaid
flowchart TD
    subgraph HR["Workspace: hr (Sensitive)"]
        HR_Data["Payroll & Personnel Parquet<br/>Prefix: workspaces/hr/"]
    end

    subgraph Finance["Workspace: finance (Sensitive)"]
        Fin_Data["GL & Revenue Parquet<br/>Prefix: workspaces/finance/"]
    end

    subgraph Analytics["Workspace: analytics"]
        BI["Executive Dashboards & Aggregates<br/>Prefix: workspaces/analytics/"]
    end

    Finance -->|"Share Approved Aggregates Catalog"| Analytics
    HR -.->|"Strictly Isolated (No Shares)"| HR
```

1. **Confidentiality:** Workspaces like `hr` and `finance` host sensitive employee and financial records. AST SQL guardrails prevent members of `engineering` or `marketing` from executing raw `read_parquet()` scans across these prefixes.
2. **Controlled Aggregation:** When Analytics needs revenue summaries, Finance exports an aggregated catalog (e.g. `monthly_revenue_summary`) and shares that specific catalog with `analytics`. Raw transaction tables remain strictly sealed within the `finance` workspace jail.

---

## 8. Workspace-Scoped API Reference

All workspace-scoped endpoints authenticate via bearer token (`Authorization: Bearer <token>`) or the `lake_token` session cookie.

### Workspaces API

#### 1. List Accessible Workspaces
```bash
curl -s -X GET "https://lake.company.com/api/workspaces" \
  -H "Authorization: Bearer $LAKE_TOKEN"
```
**Response (`200 OK`):**
```json
[
  {
    "id": "7f8c9b20-6d42-4b8c-8f12-098234756123",
    "name": "Analytics",
    "slug": "analytics",
    "description": "Enterprise Business Intelligence & Data Science",
    "status": "active",
    "is_system": false,
    "my_role": "admin",
    "is_shared": false,
    "has_shared_catalogs": true,
    "created_at": "2026-10-15T08:00:00Z"
  },
  {
    "id": "9a1b2c3d-4e5f-6a7b-8c9d-0e1f2a3b4c5d",
    "name": "Production Core",
    "slug": "prod-core",
    "description": "Primary transactional lakehouse",
    "status": "active",
    "is_system": false,
    "my_role": "read",
    "is_shared": true,
    "has_shared_catalogs": false,
    "created_at": "2026-09-01T12:00:00Z"
  }
]
```

#### 2. Create a Workspace
```bash
curl -s -X POST "https://lake.company.com/api/workspaces" \
  -H "Authorization: Bearer $LAKE_TOKEN" \
  -H "Content-Type: application/json" \
  -d '{
    "name": "Marketing Operations",
    "description": "Campaign telemetry and ad spend analytics"
  }'
```

#### 3. Manage Workspace Members & Roles
```bash
# List members
curl -s -X GET "https://lake.company.com/api/workspaces/7f8c9b20-6d42-4b8c-8f12-098234756123/members" \
  -H "Authorization: Bearer $LAKE_TOKEN"

# Add or update member role ('admin', 'write', 'read')
curl -s -X POST "https://lake.company.com/api/workspaces/7f8c9b20-6d42-4b8c-8f12-098234756123/members" \
  -H "Authorization: Bearer $LAKE_TOKEN" \
  -H "Content-Type: application/json" \
  -d '{
    "email": "analyst@company.com",
    "role": "write"
  }'

# Remove a member
curl -s -X DELETE "https://lake.company.com/api/workspaces/7f8c9b20-6d42-4b8c-8f12-098234756123/members/3fa85f64-5717-4562-b3fc-2c963f66afa6" \
  -H "Authorization: Bearer $LAKE_TOKEN"
```

### User Workspace Sharing API

#### 1. Request Guest Access to a Workspace
```bash
curl -s -X POST "https://lake.company.com/api/workspaces/9a1b2c3d-4e5f-6a7b-8c9d-0e1f2a3b4c5d/shares" \
  -H "Authorization: Bearer $LAKE_TOKEN"
```
**Response (`200 OK`):**
```json
{
  "id": "c1a2b3c4-d5e6-7f8a-9b0c-1d2e3f4a5b6c",
  "workspace_id": "9a1b2c3d-4e5f-6a7b-8c9d-0e1f2a3b4c5d",
  "workspace_name": "Production Core",
  "workspace_slug": "prod-core",
  "user_id": "3fa85f64-5717-4562-b3fc-2c963f66afa6",
  "user_email": "engineer@company.com",
  "status": "pending",
  "requested_at": "2026-11-01T15:30:00Z"
}
```

#### 2. Review Inbound Share Request (Admin)
```bash
# List pending requests
curl -s -X GET "https://lake.company.com/api/workspaces/9a1b2c3d-4e5f-6a7b-8c9d-0e1f2a3b4c5d/shares?status=pending" \
  -H "Authorization: Bearer $LAKE_TOKEN"

# Approve request
curl -s -X PATCH "https://lake.company.com/api/workspaces/9a1b2c3d-4e5f-6a7b-8c9d-0e1f2a3b4c5d/shares/c1a2b3c4-d5e6-7f8a-9b0c-1d2e3f4a5b6c" \
  -H "Authorization: Bearer $LAKE_TOKEN" \
  -H "Content-Type: application/json" \
  -d '{"status": "approved"}'
```

#### 3. Disconnect Workspace Share
```bash
curl -s -X DELETE "https://lake.company.com/api/workspaces/9a1b2c3d-4e5f-6a7b-8c9d-0e1f2a3b4c5d/shares" \
  -H "Authorization: Bearer $LAKE_TOKEN"
# Returns 204 No Content
```

### Workspace Storage Browser API

Browsing storage objects is automatically jailed to the active workspace prefix:

```bash
# Browse files under the workspace's raw/ landing prefix
curl -s -X GET "https://lake.company.com/api/storage/browse?prefix=raw/" \
  -H "Authorization: Bearer $LAKE_TOKEN" \
  -H "X-Workspace-Id: 7f8c9b20-6d42-4b8c-8f12-098234756123"
```
**Response (`200 OK`):**
```json
{
  "prefix": "workspaces/analytics/raw/",
  "workspace": "analytics",
  "folders": ["orders/", "web_events/"],
  "files": [],
  "parent_prefix": null,
  "breadcrumbs": [
    {"label": "raw", "prefix": "raw/"}
  ]
}
```

---

## 9. Quick Reference

### System Settings

| Setting Key | Default | Description |
|---|---|---|
| `catalog_soft_delete_days` | `30` | Retention grace period for soft-deleted catalogs (`0` disables soft delete) |
| `workspace_inactive_grace_period_days` | `30` | Inactive workspace retention window before permanent automated purge |

### Scheduled Maintenance DAGs

| DAG Identifier | Cron Schedule | Execution Purpose |
|---|---|---|
| `purge_inactive_workspaces` | Hourly (`0 * * * *`) | Permanently deletes MinIO S3 prefixes and DB records for expired inactive workspaces |
| `purge_deleted_catalogs` | Daily (`0 2 * * *`) | Permanently purges expired soft-deleted catalogs and their Parquet storage files |
| `refresh_catalog_schemas` | Daily (`0 6 * * *`) | Automatically infers Parquet schemas, detects schema drift, and registers new columns |

---

## 10. Local Development & Port 80 Proxying

When working in local Kubernetes or Helm development environments, always access the Lake UI via the Ingress entry point at **http://localhost** (port 80). 

> [!WARNING]
> Connecting directly to the internal pod port (`http://localhost:3000`) bypasses the Ingress proxy. While the static login HTML will load, `/api/` calls and the `lake_workspace_id` cookie verification will fail with `404 Not Found`. Always connect via port 80.
