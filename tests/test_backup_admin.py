"""Unit & integration tests for pluggable scheduled backups (#567)."""

from __future__ import annotations

import json
import sys
from pathlib import Path
from unittest.mock import patch

import pytest

BACKEND_DIR = Path(__file__).resolve().parents[1] / "backend"
if str(BACKEND_DIR) not in sys.path:
    sys.path.insert(0, str(BACKEND_DIR))

import backup_service  # noqa: E402
from models import Base  # noqa: E402
from sqlalchemy import create_engine  # noqa: E402
from sqlalchemy.orm import sessionmaker  # noqa: E402


@pytest.fixture
def db_session():
    engine = create_engine("sqlite:///:memory:")
    Base.metadata.create_all(engine)
    SessionLocal = sessionmaker(bind=engine)
    session = SessionLocal()
    try:
        yield session
    finally:
        session.close()


def test_build_rclone_env_all_six_providers():
    # 1. AWS S3
    s3_env = backup_service.build_rclone_env(
        {
            "provider": "s3",
            "retention_days": 30,
            "destination": {
                "bucket": "lot-backups",
                "region": "us-east-1",
                "prefix": "prod",
                "access_key_id": "AKIA_TEST",
                "secret_access_key": "SECRET_TEST",
            },
        }
    )
    assert s3_env["BACKUP_REMOTE"] == "dest:lot-backups/prod"
    assert s3_env["RCLONE_CONFIG_DEST_TYPE"] == "s3"
    assert s3_env["RCLONE_CONFIG_DEST_PROVIDER"] == "AWS"
    assert s3_env["RCLONE_CONFIG_DEST_NO_CHECK_BUCKET"] == "true"

    # 2. Cloudflare R2
    r2_env = backup_service.build_rclone_env(
        {
            "provider": "r2",
            "destination": {
                "account_id": "abc123",
                "bucket": "lot-r2",
                "access_key_id": "R2_KEY",
                "secret_access_key": "R2_SEC",
            },
        }
    )
    assert r2_env["RCLONE_CONFIG_DEST_PROVIDER"] == "Cloudflare"
    assert r2_env["RCLONE_CONFIG_DEST_ENDPOINT"] == "https://abc123.r2.cloudflarestorage.com"

    # 3. Google Cloud Storage
    gcs_env = backup_service.build_rclone_env(
        {
            "provider": "gcs",
            "destination": {
                "bucket": "lot-gcs",
                "service_account_json": '{"client_email":"sa@proj.iam","private_key":"pem"}',
            },
        }
    )
    assert gcs_env["RCLONE_CONFIG_DEST_TYPE"] == "google cloud storage"
    assert gcs_env["BACKUP_REMOTE"] == "dest:lot-gcs"

    # 4. Azure Blob Storage
    az_env = backup_service.build_rclone_env(
        {
            "provider": "azure",
            "destination": {
                "account_name": "lotacct",
                "container": "backups",
                "account_key": "AZ_KEY",
            },
        }
    )
    assert az_env["RCLONE_CONFIG_DEST_TYPE"] == "azureblob"
    assert az_env["RCLONE_CONFIG_DEST_ACCOUNT"] == "lotacct"
    assert az_env["BACKUP_REMOTE"] == "dest:backups"

    # 5. SFTP / SSH
    sftp_env = backup_service.build_rclone_env(
        {
            "provider": "sftp",
            "destination": {
                "host": "backup.example.com",
                "port": 2222,
                "user": "lot",
                "path": "/srv/backups",
                "password": "pw",
            },
        }
    )
    assert sftp_env["RCLONE_CONFIG_DEST_TYPE"] == "sftp"
    assert sftp_env["RCLONE_CONFIG_DEST_PORT"] == "2222"
    assert sftp_env["BACKUP_REMOTE"] == "dest:/srv/backups"

    # 6. Local PVC / NFS + Client-Side Encryption
    local_env = backup_service.build_rclone_env(
        {
            "provider": "local",
            "encryption_enabled": True,
            "encryption_password": "enc-password",
            "destination": {"path": "/mnt/backups"},
        }
    )
    assert local_env["RCLONE_CONFIG_DEST_TYPE"] == "local"
    assert local_env["BACKUP_REMOTE"] == "/mnt/backups"
    assert local_env["RCLONE_CONFIG_CRYPT_TYPE"] == "crypt"
    assert local_env["RCLONE_CONFIG_CRYPT_REMOTE"] == "/mnt/backups"


def test_validate_backup_config_catches_missing_fields():
    errors = backup_service.validate_backup_config(
        {
            "enabled": True,
            "provider": "s3",
            "schedule": "invalid",
            "retention_days": 0,
            "destination": {},
        }
    )
    assert any("cron" in e.lower() for e in errors)
    assert any("retention" in e.lower() for e in errors)
    assert any("bucket" in e.lower() for e in errors)


def test_save_mask_preserve_secrets_and_status_lifecycle(db_session):
    # Initial state must warn that backups are not configured
    initial = backup_service.get_backup_status(db_session)
    assert initial["state"] == "not_configured"

    with patch.object(backup_service, "sync_backup_to_k8s", return_value=False):
        saved = backup_service.save_backup_config(
            db_session,
            {
                "enabled": True,
                "provider": "s3",
                "schedule": "0 4 * * *",
                "retention_days": 30,
                "include": ["postgres", "datalake", "workspaces"],
                "destination": {
                    "bucket": "lake-of-tears-prod-backups",
                    "region": "us-east-1",
                    "access_key_id": "AKIA_REAL",
                    "secret_access_key": "SUPER_SECRET_VALUE",
                },
            },
        )
        assert saved["enabled"] is True

        # Masked config hides secret
        masked = backup_service.mask_backup_config(saved)
        assert masked["destination"]["secret_access_key"] == backup_service.MASK_PLACEHOLDER

        # Updating schedule with masked placeholder preserves original secret
        updated = backup_service.save_backup_config(
            db_session,
            {
                "enabled": True,
                "provider": "s3",
                "schedule": "30 3 * * *",
                "retention_days": 45,
                "destination": {
                    "bucket": "lake-of-tears-prod-backups",
                    "secret_access_key": backup_service.MASK_PLACEHOLDER,
                },
            },
        )
        assert updated["destination"]["secret_access_key"] == "SUPER_SECRET_VALUE"
        assert updated["retention_days"] == 45

    # Triggering manual backup moves status to healthy
    run = backup_service.trigger_backup_now(db_session, triggered_by="admin@test.io")
    assert run["provider"] == "s3"
    assert run["destination"] == "s3://lake-of-tears-prod-backups"

    # Record a success and verify healthy state
    backup_service.record_backup_run(
        db_session,
        {
            "id": "lot-backup-test-1",
            "started_at": run["started_at"],
            "status": "success",
            "provider": "s3",
            "destination": "s3://lake-of-tears-prod-backups",
        },
    )
    status_after = backup_service.get_backup_status(db_session)
    assert status_after["state"] == "healthy"
    assert len(status_after["history"]) >= 2


def test_local_connection_test(tmp_path):
    res = backup_service.test_backup_connection(
        {
            "enabled": True,
            "provider": "local",
            "schedule": "0 4 * * *",
            "retention_days": 7,
            "destination": {"path": str(tmp_path)},
        }
    )
    assert res["ok"] is True

    bad = backup_service.test_backup_connection(
        {
            "enabled": True,
            "provider": "local",
            "schedule": "0 4 * * *",
            "retention_days": 7,
            "destination": {"path": str(tmp_path / "does-not-exist")},
        }
    )
    assert bad["ok"] is False


def test_gcs_connection_test():
    res = backup_service.test_backup_connection(
        {
            "enabled": True,
            "provider": "gcs",
            "schedule": "0 4 * * *",
            "retention_days": 7,
            "destination": {
                "bucket": "lot-gcs",
                "service_account_json": json.dumps(
                    {
                        "client_email": "backup@proj.iam.gserviceaccount.com",
                        "private_key": "-----KEY-----",
                    }
                ),
            },
        }
    )
    assert res["ok"] is True
