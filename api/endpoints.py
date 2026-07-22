import hashlib
import json
import logging
from datetime import datetime, timezone
from fastapi import APIRouter, Depends, HTTPException, Request
from sqlalchemy.orm import Session

from app.models.database import get_db
from app.repositories.workflow_state import (
    WebhookDedupeRepository,
    TicketStatusEventRepository
)
from app.etl.etl_pipeline import run_etl, update_resolution_time

logger = logging.getLogger(__name__)
router = APIRouter()


@router.post("/webhook/jira")
async def jira_webhook(request: Request, db: Session = Depends(get_db)):
    """
    Receives Jira status-change notifications.

    On receiving a webhook:
    1. Deduplicate — skip if this event_id was already processed
    2. Record the status change in ticket_status_events (append-only log)
    3. If ticket is resolved, compute and store resolution_hours in fact_tickets
    4. Run ETL sweep for any unprocessed staging rows

    Why ticket_status_events instead of just updating a status field:
    - Webhooks can arrive out of order — append-only survives this
    - Gives us full audit trail and time-in-status analytics
    - Duplicate events are blocked at DB level via unique webhook_event_id
    """
    body = await request.body()

    try:
        data = json.loads(body)
    except Exception:
        raise HTTPException(status_code=400, detail="Invalid JSON payload")

    # --- Deduplicate ---
    dedupe_repo = WebhookDedupeRepository(db)
    event_id    = data.get("webhookEvent") or hashlib.sha256(body).hexdigest()

    if dedupe_repo.is_duplicate(event_id):
        logger.info(f"Duplicate webhook skipped: {event_id}")
        return {"status": "skipped_duplicate"}

    issue      = data.get("issue", {})
    issue_key  = issue.get("key")
    fields     = issue.get("fields", {})
    new_status = fields.get("status", {}).get("name")

    # Try to extract old status from changelog if Jira provides it
    changelog     = data.get("changelog", {})
    status_change = next(
        (item for item in changelog.get("items", []) if item.get("field") == "status"),
        None
    )
    old_status = status_change.get("fromString") if status_change else None

    if not issue_key or not new_status:
        logger.warning(f"Webhook missing issue_key or status: event_id={event_id}")
        return {"status": "ignored_missing_fields"}

    logger.info(f"Webhook: ticket {issue_key} {old_status} → {new_status}")

    # --- Record status change in append-only event log ---
    status_event_repo = TicketStatusEventRepository(db)
    status_event_repo.record_status_change(
        ticket_id        = issue_key,
        new_status       = new_status,
        old_status       = old_status,
        webhook_event_id = event_id,
        raw_payload      = data
    )

    # --- If resolved, update resolution time in fact table ---
    resolved_statuses = {"resolved", "closed", "done", "completed"}
    if new_status.lower() in resolved_statuses:
        update_resolution_time(db, issue_key, datetime.now(timezone.utc))
        logger.info(f"Resolution time recorded for {issue_key}")

    # --- ETL sweep — picks up any unprocessed staging rows ---
    etl_result = run_etl(db)
    logger.info(f"ETL sweep after webhook: {etl_result}")

    return {
        "status":     "processed",
        "ticket":     issue_key,
        "new_status": new_status,
        "etl":        etl_result
    }
