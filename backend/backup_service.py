"""Pluggable scheduled backup service for Lake of Tears (Issue #567).

Supports 6 storage backends via a unified rclone execution engine:
  - AWS S3 / S3-compatible (`s3`)
  - Cloudflare R2 (`r2`)
  - Google Cloud Storage (`gcs`)
  - Azure Blob Storage (`azure`)
  - SFTP / SSH (`sftp`)
  - Local PVC / NFS mount (`local`)

Hybrid config model:
  - Primary source of truth is encrypted JSON in `system_settings` (`backup_provider_config`),
    editable live from the Admin Panel.
  - Deploy-time Helm/TOON environment variables (`BACKUP_ENABLED`, `BACKUP_PROVIDER`, ...)
    seed the initial configuration when no DB override has been saved yet, so fresh-cluster
    disaster recovery works without requiring the database being restored.
"""

from __future__ import annotations

import json
import logging
import os
import socket
import uuid
from datetime import UTC, datetime, timedelta
from typing import Any

from auth import decrypt_secret, encrypt_secret
from models import SystemSetting
from sqlalchemy.orm import Session

logger = logging.getLogger("lake.backend.backups")

CONFIG_SETTING_KEY = "backup_provider_config"
HISTORY_SETTING_KEY = "backup_run_history"
K8S_BACKUP_SECRET = "lot-backup-credentials"
K8S_BACKUP_CRONJOB = "lot-offsite-backup"
MASK_PLACEHOLDER = "••••••••"
MAX_RUN_HISTORY = 25

SUPPORTED_BACKUP_PROVIDERS: dict[str, dict[str, Any]] = {
    "s3": {
        "display_name": "AWS S3 / S3-Compatible",
        "description": "Amazon S3, MinIO, Wasabi, Backblaze B2 S3, Hetzner Object Storage, DigitalOcean Spaces",
        "required_fields": ["bucket", "access_key_id", "secret_access_key"],
        "sensitive_fields": ["secret_access_key"],
    },
    "r2": {
        "display_name": "Cloudflare R2",
        "description": "Zero-egress S3-compatible object storage on Cloudflare R2",
        "required_fields": ["account_id", "bucket", "access_key_id", "secret_access_key"],
        "sensitive_fields": ["secret_access_key"],
    },
    "gcs": {
        "display_name": "Google Cloud Storage",
        "description": "Google Cloud Storage bucket authenticated via Service Account JSON",
        "required_fields": ["bucket", "service_account_json"],
        "sensitive_fields": ["service_account_json"],
    },
    "azure": {
        "display_name": "Azure Blob Storage",
        "description": "Microsoft Azure Storage container authenticated via Account Key or SAS URL",
        "required_fields": ["account_name", "container"],
        "sensitive_fields": ["account_key", "sas_url"],
    },
    "sftp": {
        "display_name": "SFTP / SSH",
        "description": "Remote SSH/SFTP server (TrueNAS, Hetzner Storage Box, Linux host)",
        "required_fields": ["host", "user", "path"],
        "sensitive_fields": ["password", "ssh_key"],
    },
    "local": {
        "display_name": "Local PVC / NFS Mount",
        "description": "Local persistent volume or mounted NFS share for air-gapped deployments",
        "required_fields": ["path"],
        "sensitive_fields": [],
    },
}

ALL_SENSITIVE_FIELDS = {
    "secret_access_key",
    "service_account_json",
    "account_key",
    "sas_url",
    "password",
    "ssh_key",
    "encryption_password",
}


def normalize_provider(provider: str | None) -> str:
    norm = (provider or "s3").strip().lower()
    aliases = {
        "aws": "s3",
        "aws_s3": "s3",
        "s3": "s3",
        "cloudflare": "r2",
        "cloudflare_r2": "r2",
        "r2": "r2",
        "gcp": "gcs",
        "google": "gcs",
        "gcs": "gcs",
        "azure_blob": "azure",
        "azure": "azure",
        "ssh": "sftp",
        "sftp": "sftp",
        "pvc": "local",
        "nfs": "local",
        "local": "local",
    }
    if norm not in aliases:
        raise ValueError(
            f"Unsupported backup provider '{provider}'. Supported: {', '.join(SUPPORTED_BACKUP_PROVIDERS)}"
        )
    return aliases[norm]


def _default_config_from_env() -> dict[str, Any]:
    """Build seed backup configuration from Helm/TOON environment variables."""
    env_enabled = os.getenv("BACKUP_ENABLED", "").strip().lower() in ("1", "true", "yes")
    raw_provider = os.getenv("BACKUP_PROVIDER", "s3").strip().lower()
    try:
        provider = normalize_provider(raw_provider)
    except ValueError:
        provider = "s3"

    include_raw = os.getenv("BACKUP_INCLUDE", "postgres,datalake,workspaces")
    include = [item.strip() for item in include_raw.split(",") if item.strip()]

    return {
        "enabled": env_enabled,
        "provider": provider,
        "schedule": os.getenv("BACKUP_SCHEDULE", "0 4 * * *"),
        "retention_days": int(os.getenv("BACKUP_RETENTION_DAYS", "30") or "30"),
        "include": include or ["postgres", "datalake", "workspaces"],
        "encryption_enabled": os.getenv("BACKUP_ENCRYPTION_ENABLED", "").strip().lower()
        in ("1", "true", "yes"),
        "encryption_password": os.getenv("BACKUP_ENCRYPTION_PASSWORD", ""),
        "destination": {
            "bucket": os.getenv("BACKUP_BUCKET", ""),
            "region": os.getenv("BACKUP_REGION", "us-east-1"),
            "endpoint": os.getenv("BACKUP_ENDPOINT", ""),
            "prefix": os.getenv("BACKUP_PREFIX", ""),
            "account_id": os.getenv("BACKUP_R2_ACCOUNT_ID", ""),
            "access_key_id": os.getenv("BACKUP_ACCESS_KEY_ID", ""),
            "secret_access_key": os.getenv("BACKUP_SECRET_ACCESS_KEY", ""),
            "project_number": os.getenv("BACKUP_GCS_PROJECT_NUMBER", ""),
            "service_account_json": os.getenv("BACKUP_GCS_SERVICE_ACCOUNT_JSON", ""),
            "account_name": os.getenv("BACKUP_AZURE_ACCOUNT_NAME", ""),
            "container": os.getenv("BACKUP_AZURE_CONTAINER", ""),
            "account_key": os.getenv("BACKUP_AZURE_ACCOUNT_KEY", ""),
            "sas_url": os.getenv("BACKUP_AZURE_SAS_URL", ""),
            "host": os.getenv("BACKUP_SFTP_HOST", ""),
            "port": int(os.getenv("BACKUP_SFTP_PORT", "22") or "22"),
            "user": os.getenv("BACKUP_SFTP_USER", ""),
            "password": os.getenv("BACKUP_SFTP_PASSWORD", ""),
            "ssh_key": os.getenv("BACKUP_SFTP_SSH_KEY", ""),
            "path": os.getenv("BACKUP_PATH", ""),
        },
        "source": "helm_env" if env_enabled else "default",
    }


def get_backup_config(db: Session) -> dict[str, Any]:
    """Load effective backup config: encrypted DB override if present, else Helm/env defaults."""
    defaults = _default_config_from_env()
    setting = db.query(SystemSetting).filter(SystemSetting.key == CONFIG_SETTING_KEY).first()
    if not setting or not setting.value_str:
        return defaults
    try:
        decrypted = decrypt_secret(setting.value_str)
        if not decrypted:
            return defaults
        stored = json.loads(decrypted)
        merged = {**defaults, **stored}
        merged["destination"] = {**defaults["destination"], **(stored.get("destination") or {})}
        merged["source"] = "admin_panel"
        merged["updated_at"] = setting.updated_at.isoformat() if setting.updated_at else None
        return merged
    except Exception as exc:
        logger.error("Failed to decrypt backup_provider_config: %s", exc)
        return defaults


def mask_backup_config(config: dict[str, Any]) -> dict[str, Any]:
    """Return a copy of backup config with all sensitive credentials masked."""
    masked = dict(config)
    if masked.get("encryption_password"):
        masked["encryption_password"] = MASK_PLACEHOLDER
    dest = dict(config.get("destination") or {})
    for field in ALL_SENSITIVE_FIELDS:
        if dest.get(field):
            dest[field] = MASK_PLACEHOLDER
    masked["destination"] = dest
    return masked


def validate_backup_config(config: dict[str, Any]) -> list[str]:
    """Validate provider-specific required fields when backups are enabled."""
    errors: list[str] = []
    provider = normalize_provider(config.get("provider"))
    if not config.get("enabled"):
        return errors

    schedule = (config.get("schedule") or "").strip()
    if len(schedule.split()) != 5:
        errors.append("Schedule must be a valid 5-field cron expression (e.g. '0 4 * * *').")

    retention = int(config.get("retention_days") or 0)
    if retention < 1 or retention > 3650:
        errors.append("Retention days must be between 1 and 3650.")

    dest = config.get("destination") or {}
    meta = SUPPORTED_BACKUP_PROVIDERS[provider]
    for field in meta["required_fields"]:
        if not str(dest.get(field) or "").strip():
            errors.append(f"Missing required field '{field}' for provider '{provider}'.")

    if provider == "azure" and not (dest.get("account_key") or dest.get("sas_url")):
        errors.append("Azure Blob Storage requires either 'account_key' or 'sas_url'.")
    if provider == "sftp" and not (dest.get("password") or dest.get("ssh_key")):
        errors.append("SFTP requires either 'password' or 'ssh_key'.")
    if config.get("encryption_enabled") and not config.get("encryption_password"):
        errors.append("Client-side encryption requires an encryption password.")

    return errors


def save_backup_config(
    db: Session,
    updates: dict[str, Any],
    user_id: uuid.UUID | None = None,
) -> dict[str, Any]:
    """Merge updates into existing backup config (preserving masked secrets), encrypt, and save."""
    existing = get_backup_config(db)
    provider = normalize_provider(updates.get("provider") or existing.get("provider"))

    merged = dict(existing)
    merged["provider"] = provider
    if "enabled" in updates:
        merged["enabled"] = bool(updates["enabled"])
    if "schedule" in updates and updates["schedule"] is not None:
        merged["schedule"] = str(updates["schedule"]).strip()
    if "retention_days" in updates and updates["retention_days"] is not None:
        merged["retention_days"] = int(updates["retention_days"])
    if "include" in updates and updates["include"] is not None:
        merged["include"] = [str(i).strip() for i in updates["include"] if str(i).strip()]
    if "encryption_enabled" in updates:
        merged["encryption_enabled"] = bool(updates["encryption_enabled"])
    if "encryption_password" in updates:
        val = updates["encryption_password"]
        if val and val != MASK_PLACEHOLDER:
            merged["encryption_password"] = val

    dest = dict(existing.get("destination") or {})
    for key, val in (updates.get("destination") or {}).items():
        if key in ALL_SENSITIVE_FIELDS and (val is None or val == "" or val == MASK_PLACEHOLDER):
            continue
        dest[key] = val
    merged["destination"] = dest

    errors = validate_backup_config(merged)
    if errors:
        raise ValueError("; ".join(errors))

    now = datetime.now(UTC)
    encrypted = encrypt_secret(json.dumps(merged))
    setting = db.query(SystemSetting).filter(SystemSetting.key == CONFIG_SETTING_KEY).first()
    if setting:
        setting.value_str = encrypted
        setting.updated_at = now
        setting.updated_by = user_id
    else:
        db.add(
            SystemSetting(
                key=CONFIG_SETTING_KEY,
                value=None,
                value_str=encrypted,
                updated_at=now,
                updated_by=user_id,
            )
        )
    db.commit()

    sync_backup_to_k8s(merged)
    merged["source"] = "admin_panel"
    merged["updated_at"] = now.isoformat()
    return merged


def build_rclone_env(config: dict[str, Any]) -> dict[str, str]:
    """Translate provider config into rclone environment variables for the backup CronJob."""
    provider = normalize_provider(config.get("provider"))
    dest = config.get("destination") or {}
    prefix = str(dest.get("prefix") or "").strip().strip("/")

    env: dict[str, str] = {
        "BACKUP_PROVIDER": provider,
        "BACKUP_RETENTION_DAYS": str(int(config.get("retention_days") or 30)),
        "BACKUP_INCLUDE": ",".join(config.get("include") or ["postgres", "datalake", "workspaces"]),
    }

    if provider == "s3":
        bucket = str(dest.get("bucket") or "").strip()
        remote = f"dest:{bucket}/{prefix}" if prefix else f"dest:{bucket}"
        env.update(
            {
                "BACKUP_REMOTE": remote,
                "RCLONE_CONFIG_DEST_TYPE": "s3",
                "RCLONE_CONFIG_DEST_PROVIDER": "Other" if dest.get("endpoint") else "AWS",
                "RCLONE_CONFIG_DEST_REGION": str(dest.get("region") or "us-east-1"),
                "RCLONE_CONFIG_DEST_ACCESS_KEY_ID": str(dest.get("access_key_id") or ""),
                "RCLONE_CONFIG_DEST_SECRET_ACCESS_KEY": str(dest.get("secret_access_key") or ""),
                "RCLONE_CONFIG_DEST_ACL": "private",
                "RCLONE_CONFIG_DEST_NO_CHECK_BUCKET": "true",
            }
        )
        if dest.get("endpoint"):
            env["RCLONE_CONFIG_DEST_ENDPOINT"] = str(dest["endpoint"]).strip()

    elif provider == "r2":
        bucket = str(dest.get("bucket") or "").strip()
        account_id = str(dest.get("account_id") or "").strip()
        remote = f"dest:{bucket}/{prefix}" if prefix else f"dest:{bucket}"
        env.update(
            {
                "BACKUP_REMOTE": remote,
                "RCLONE_CONFIG_DEST_TYPE": "s3",
                "RCLONE_CONFIG_DEST_PROVIDER": "Cloudflare",
                "RCLONE_CONFIG_DEST_ENDPOINT": f"https://{account_id}.r2.cloudflarestorage.com",
                "RCLONE_CONFIG_DEST_ACCESS_KEY_ID": str(dest.get("access_key_id") or ""),
                "RCLONE_CONFIG_DEST_SECRET_ACCESS_KEY": str(dest.get("secret_access_key") or ""),
                "RCLONE_CONFIG_DEST_ACL": "private",
                "RCLONE_CONFIG_DEST_NO_CHECK_BUCKET": "true",
            }
        )

    elif provider == "gcs":
        bucket = str(dest.get("bucket") or "").strip()
        remote = f"dest:{bucket}/{prefix}" if prefix else f"dest:{bucket}"
        env.update(
            {
                "BACKUP_REMOTE": remote,
                "RCLONE_CONFIG_DEST_TYPE": "google cloud storage",
                "RCLONE_CONFIG_DEST_SERVICE_ACCOUNT_CREDENTIALS": str(
                    dest.get("service_account_json") or ""
                ),
            }
        )
        if dest.get("project_number"):
            env["RCLONE_CONFIG_DEST_PROJECT_NUMBER"] = str(dest["project_number"]).strip()

    elif provider == "azure":
        container = str(dest.get("container") or "").strip()
        remote = f"dest:{container}/{prefix}" if prefix else f"dest:{container}"
        env.update(
            {
                "BACKUP_REMOTE": remote,
                "RCLONE_CONFIG_DEST_TYPE": "azureblob",
                "RCLONE_CONFIG_DEST_ACCOUNT": str(dest.get("account_name") or "").strip(),
            }
        )
        if dest.get("account_key"):
            env["RCLONE_CONFIG_DEST_KEY"] = str(dest["account_key"])
        if dest.get("sas_url"):
            env["RCLONE_CONFIG_DEST_SAS_URL"] = str(dest["sas_url"])

    elif provider == "sftp":
        path = str(dest.get("path") or "/backups").strip()
        remote = f"dest:{path.rstrip('/')}/{prefix}" if prefix else f"dest:{path}"
        env.update(
            {
                "BACKUP_REMOTE": remote,
                "RCLONE_CONFIG_DEST_TYPE": "sftp",
                "RCLONE_CONFIG_DEST_HOST": str(dest.get("host") or "").strip(),
                "RCLONE_CONFIG_DEST_PORT": str(int(dest.get("port") or 22)),
                "RCLONE_CONFIG_DEST_USER": str(dest.get("user") or "").strip(),
            }
        )
        if dest.get("password"):
            env["RCLONE_CONFIG_DEST_PASS"] = str(dest["password"])
        if dest.get("ssh_key"):
            env["RCLONE_CONFIG_DEST_KEY_PEM"] = str(dest["ssh_key"])

    elif provider == "local":
        path = str(dest.get("path") or "/mnt/backups").strip()
        remote = f"{path.rstrip('/')}/{prefix}" if prefix else path
        env.update(
            {
                "BACKUP_REMOTE": remote,
                "RCLONE_CONFIG_DEST_TYPE": "local",
            }
        )

    if config.get("encryption_enabled") and config.get("encryption_password"):
        env["BACKUP_ENCRYPTION_ENABLED"] = "true"
        env["RCLONE_CONFIG_CRYPT_TYPE"] = "crypt"
        env["RCLONE_CONFIG_CRYPT_REMOTE"] = env["BACKUP_REMOTE"]
        env["RCLONE_CONFIG_CRYPT_PASSWORD"] = str(config["encryption_password"])

    return env


def format_destination_summary(config: dict[str, Any]) -> str:
    """Human-readable non-sensitive summary of the configured backup destination."""
    provider = normalize_provider(config.get("provider"))
    dest = config.get("destination") or {}
    prefix = str(dest.get("prefix") or "").strip().strip("/")
    suffix = f"/{prefix}" if prefix else ""
    if provider == "s3":
        return f"s3://{dest.get('bucket') or '<unset>'}{suffix}"
    if provider == "r2":
        return f"r2://{dest.get('bucket') or '<unset>'}{suffix}"
    if provider == "gcs":
        return f"gs://{dest.get('bucket') or '<unset>'}{suffix}"
    if provider == "azure":
        return f"azure://{dest.get('account_name') or '<account>'}/{dest.get('container') or '<container>'}{suffix}"
    if provider == "sftp":
        return f"sftp://{dest.get('user') or 'user'}@{dest.get('host') or '<host>'}:{dest.get('path') or '/backups'}{suffix}"
    return f"local://{dest.get('path') or '/mnt/backups'}{suffix}"


def test_backup_connection(config: dict[str, Any]) -> dict[str, Any]:
    """Verify destination configuration and test live reachability."""
    provider = normalize_provider(config.get("provider"))
    check_cfg = {**config, "enabled": True}
    errors = validate_backup_config(check_cfg)
    if errors:
        return {
            "ok": False,
            "provider": provider,
            "destination": format_destination_summary(config),
            "message": "; ".join(errors),
        }

    dest = config.get("destination") or {}
    try:
        if provider in ("s3", "r2"):
            import boto3

            endpoint_url = (
                f"https://{dest['account_id']}.r2.cloudflarestorage.com"
                if provider == "r2"
                else (dest.get("endpoint") or None)
            )
            client = boto3.client(
                "s3",
                region_name=dest.get("region") or ("auto" if provider == "r2" else "us-east-1"),
                endpoint_url=endpoint_url,
                aws_access_key_id=dest.get("access_key_id"),
                aws_secret_access_key=dest.get("secret_access_key"),
            )
            client.head_bucket(Bucket=dest["bucket"])
            return {
                "ok": True,
                "provider": provider,
                "destination": format_destination_summary(config),
                "message": f"Successfully connected to bucket '{dest['bucket']}'.",
            }

        if provider == "gcs":
            parsed = json.loads(str(dest["service_account_json"]))
            if not parsed.get("client_email") or not parsed.get("private_key"):
                return {
                    "ok": False,
                    "provider": provider,
                    "destination": format_destination_summary(config),
                    "message": "Service account JSON must contain 'client_email' and 'private_key'.",
                }
            return {
                "ok": True,
                "provider": provider,
                "destination": format_destination_summary(config),
                "message": f"Validated GCS service account ({parsed['client_email']}) for bucket '{dest['bucket']}'.",
            }

        if provider == "azure":
            acct = str(dest["account_name"]).strip()
            socket.getaddrinfo(f"{acct}.blob.core.windows.net", 443)
            return {
                "ok": True,
                "provider": provider,
                "destination": format_destination_summary(config),
                "message": f"Resolved Azure Blob endpoint '{acct}.blob.core.windows.net' for container '{dest['container']}'.",
            }

        if provider == "sftp":
            host = str(dest["host"]).strip()
            port = int(dest.get("port") or 22)
            with socket.create_connection((host, port), timeout=5):
                pass
            return {
                "ok": True,
                "provider": provider,
                "destination": format_destination_summary(config),
                "message": f"TCP handshake succeeded to SFTP host {host}:{port}.",
            }

        if provider == "local":
            path = str(dest["path"]).strip()
            if os.path.isdir(path) and os.access(path, os.W_OK):
                return {
                    "ok": True,
                    "provider": provider,
                    "destination": format_destination_summary(config),
                    "message": f"Local backup path '{path}' is mounted and writable.",
                }
            return {
                "ok": False,
                "provider": provider,
                "destination": format_destination_summary(config),
                "message": f"Local backup path '{path}' does not exist or is not writable.",
            }
    except Exception as exc:
        return {
            "ok": False,
            "provider": provider,
            "destination": format_destination_summary(config),
            "message": f"Connection test failed: {exc}",
        }

    return {"ok": False, "provider": provider, "destination": "", "message": "Unknown provider"}


def _k8s_clients():
    """Load in-cluster Kubernetes CoreV1 + BatchV1 clients when running in K8s."""
    try:
        from kubernetes import client
        from kubernetes import config as k8s_config

        k8s_config.load_incluster_config()
        return client.CoreV1Api(), client.BatchV1Api(), os.getenv("K8S_NAMESPACE", "lake-of-tears")
    except Exception:
        return None, None, os.getenv("K8S_NAMESPACE", "lake-of-tears")


def sync_backup_to_k8s(config: dict[str, Any]) -> bool:
    """Sync backup credentials to Kubernetes Secret and patch CronJob schedule/suspend state."""
    core_v1, batch_v1, ns = _k8s_clients()
    if not core_v1 or not batch_v1:
        return False
    try:
        from kubernetes import client

        env_data = build_rclone_env(config)
        secret_body = client.V1Secret(
            metadata=client.V1ObjectMeta(name=K8S_BACKUP_SECRET, namespace=ns),
            string_data=env_data,
        )
        try:
            core_v1.replace_namespaced_secret(K8S_BACKUP_SECRET, ns, secret_body)
        except Exception:
            core_v1.create_namespaced_secret(ns, secret_body)

        try:
            patch = {
                "spec": {
                    "schedule": config.get("schedule", "0 4 * * *"),
                    "suspend": not bool(config.get("enabled")),
                }
            }
            batch_v1.patch_namespaced_cron_job(K8S_BACKUP_CRONJOB, ns, patch)
        except Exception as exc:
            logger.debug("CronJob %s not present to patch yet: %s", K8S_BACKUP_CRONJOB, exc)
        return True
    except Exception as exc:
        logger.warning("Failed to sync backup config to Kubernetes: %s", exc)
        return False


def get_backup_run_history(db: Session) -> list[dict[str, Any]]:
    setting = db.query(SystemSetting).filter(SystemSetting.key == HISTORY_SETTING_KEY).first()
    if not setting or not setting.value_str:
        return []
    try:
        data = json.loads(setting.value_str)
        return data if isinstance(data, list) else []
    except Exception:
        return []


def record_backup_run(db: Session, entry: dict[str, Any]) -> list[dict[str, Any]]:
    history = get_backup_run_history(db)
    history.insert(0, entry)
    history = history[:MAX_RUN_HISTORY]
    now = datetime.now(UTC)
    payload = json.dumps(history)
    setting = db.query(SystemSetting).filter(SystemSetting.key == HISTORY_SETTING_KEY).first()
    if setting:
        setting.value_str = payload
        setting.updated_at = now
    else:
        db.add(
            SystemSetting(key=HISTORY_SETTING_KEY, value=None, value_str=payload, updated_at=now)
        )
    db.commit()
    return history


def trigger_backup_now(db: Session, triggered_by: str = "admin") -> dict[str, Any]:
    """Trigger an immediate backup Job from the configured Kubernetes CronJob."""
    config = get_backup_config(db)
    if not config.get("enabled"):
        raise ValueError("Backups are currently disabled. Enable and save a destination first.")

    stamp = datetime.now(UTC).strftime("%Y%m%d-%H%M%S")
    job_name = f"lot-backup-manual-{stamp}"
    k8s_dispatched = False

    core_v1, batch_v1, ns = _k8s_clients()
    if batch_v1:
        try:
            from kubernetes import client

            cj = batch_v1.read_namespaced_cron_job(K8S_BACKUP_CRONJOB, ns)
            job = client.V1Job(
                metadata=client.V1ObjectMeta(
                    name=job_name,
                    namespace=ns,
                    labels={
                        "app.kubernetes.io/component": "backup",
                        "backup.lot/trigger": "manual",
                    },
                ),
                spec=cj.spec.job_template.spec,
            )
            batch_v1.create_namespaced_job(ns, job)
            k8s_dispatched = True
        except Exception as exc:
            logger.warning("Could not dispatch K8s backup Job: %s", exc)

    entry = {
        "id": job_name,
        "started_at": datetime.now(UTC).isoformat(),
        "status": "running" if k8s_dispatched else "queued",
        "trigger": "manual",
        "triggered_by": triggered_by,
        "provider": config.get("provider"),
        "destination": format_destination_summary(config),
        "k8s_dispatched": k8s_dispatched,
    }
    record_backup_run(db, entry)
    return entry


def get_backup_status(db: Session) -> dict[str, Any]:
    """Return full Admin Panel backup status, state banner, masked config, and run history."""
    config = get_backup_config(db)
    history = get_backup_run_history(db)
    last_run = history[0] if history else None

    if not config.get("enabled"):
        state = "not_configured"
        state_message = (
            "Offsite backups are not configured. All data lake tables and Postgres metadata "
            "are currently at risk of single-node loss."
        )
    elif last_run and last_run.get("status") == "failed":
        state = "failing"
        state_message = (
            f"Last backup failed at {last_run.get('started_at')}. Check credentials and logs."
        )
    elif last_run and last_run.get("status") in ("success", "running"):
        try:
            ts = datetime.fromisoformat(str(last_run["started_at"]).replace("Z", "+00:00"))
            is_stale = (datetime.now(UTC) - ts) > timedelta(hours=36)
        except Exception:
            is_stale = False
        if is_stale:
            state = "stale"
            state_message = "Last successful backup is older than 36 hours."
        else:
            state = "healthy"
            state_message = f"Scheduled backups active ({config.get('schedule')}) → {format_destination_summary(config)}"
    else:
        state = "stale"
        state_message = "Backups are enabled, awaiting first completed run."

    return {
        "state": state,
        "state_message": state_message,
        "destination_summary": format_destination_summary(config),
        "config": mask_backup_config(config),
        "providers": SUPPORTED_BACKUP_PROVIDERS,
        "last_run": last_run,
        "history": history,
    }
