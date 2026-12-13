"""Admin API router for pluggable scheduled backups (Issue #567)."""

from __future__ import annotations

from typing import Any

from auth import require_superadmin
from backup_service import (
    get_backup_config,
    get_backup_run_history,
    get_backup_status,
    mask_backup_config,
    save_backup_config,
    test_backup_connection,
    trigger_backup_now,
)
from database import get_db
from fastapi import APIRouter, Body, Depends, HTTPException, status
from models import User
from sqlalchemy.orm import Session

router = APIRouter()


@router.get("/status")
def backup_status(
    db: Session = Depends(get_db),
    current_user: User = Depends(require_superadmin),
) -> dict[str, Any]:
    """Return overall backup health state, masked config, supported providers, and run history."""
    return get_backup_status(db)


@router.put("/config")
def update_backup_config(
    payload: dict[str, Any] = Body(...),
    db: Session = Depends(get_db),
    current_user: User = Depends(require_superadmin),
) -> dict[str, Any]:
    """Save pluggable backup provider configuration (encrypted) and sync to Kubernetes."""
    try:
        saved = save_backup_config(db, payload, user_id=current_user.id)
    except ValueError as exc:
        raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail=str(exc)) from exc
    return {
        "status": "saved",
        "config": mask_backup_config(saved),
    }


@router.post("/test")
def test_backup(
    payload: dict[str, Any] | None = Body(default=None),
    db: Session = Depends(get_db),
    current_user: User = Depends(require_superadmin),
) -> dict[str, Any]:
    """Test connectivity to the configured (or unsaved draft) backup destination."""
    effective = get_backup_config(db)
    if payload:
        merged = {**effective, **payload}
        dest = dict(effective.get("destination") or {})
        for k, v in (payload.get("destination") or {}).items():
            if v and v != "••••••••":
                dest[k] = v
        merged["destination"] = dest
        effective = merged
    try:
        return test_backup_connection(effective)
    except ValueError as exc:
        raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail=str(exc)) from exc


@router.post("/run", status_code=status.HTTP_202_ACCEPTED)
def run_backup_now(
    db: Session = Depends(get_db),
    current_user: User = Depends(require_superadmin),
) -> dict[str, Any]:
    """Trigger an immediate on-demand backup Job."""
    try:
        run = trigger_backup_now(db, triggered_by=current_user.email)
    except ValueError as exc:
        raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail=str(exc)) from exc
    return run


@router.get("/runs")
def list_backup_runs(
    db: Session = Depends(get_db),
    current_user: User = Depends(require_superadmin),
) -> list[dict[str, Any]]:
    """List recent backup runs."""
    return get_backup_run_history(db)
