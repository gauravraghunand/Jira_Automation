"""
etl_pipeline.py — Extract, Transform, Load pipeline.

Reads raw records from staging_tickets, transforms them into
clean dimensional data, and loads them into the star schema.

ETL flow:
  Extract  → read unprocessed rows from staging_tickets
  Transform → resolve dimension keys, parse fields, compute metrics
  Load     → insert into fact_tickets, mark staging row as processed

This runs as a background job — separate from the live chat flow.
The chat flow only writes to staging. This pipeline handles the rest.

Why separate ETL from the live flow?
- Ticket creation stays fast (just one staging insert)
- If ETL has a bug, raw data is safe in staging — reprocess anytime
- Analytics queries always hit clean, pre-joined star schema tables
"""

import logging
from datetime import datetime, timezone
from sqlalchemy.orm import Session

from app.models.schema import (
    StagingTicket, FactTicket,
    DimUser, DimRequestType, DimDate, DimStatus
)

logger = logging.getLogger(__name__)


# =============================================================================
# DIMENSION HELPERS
# Each helper does a "get or create" — if the dimension row exists, return its
# key. If not, create it and return the new key.
# This is called "slowly changing dimension" handling — dimensions grow over
# time as new users, types, and statuses appear.
# =============================================================================

def get_or_create_user(db: Session, user_id: str) -> int:
    """
    Look up user_key for a given user_id.
    Creates a new dim_user row if this user hasn't been seen before.
    Department and location default to Unknown — update from HR system if available.
    """
    user = db.query(DimUser).filter(DimUser.user_id == user_id).first()
    if user:
        return user.user_key

    new_user = DimUser(
        user_id    = user_id,
        department = "Unknown",
        location   = "Unknown"
    )
    db.add(new_user)
    db.flush()  # flush to get the generated user_key without committing yet
    return new_user.user_key


def get_or_create_request_type(db: Session, type_id: str, type_name: str) -> int:
    """
    Look up request_type_key for a given Jira request type ID.
    Creates a new dim_request_type row if unseen.
    Category is inferred from the name — extend this logic as needed.
    """
    rt = db.query(DimRequestType).filter(DimRequestType.request_type_id == type_id).first()
    if rt:
        return rt.request_type_key

    # Simple category inference — extend with a lookup table in production
    category = "General"
    name_lower = type_name.lower()
    if "access" in name_lower:
        category = "Access"
    elif "hardware" in name_lower or "laptop" in name_lower or "equipment" in name_lower:
        category = "Hardware"
    elif "software" in name_lower or "install" in name_lower:
        category = "Software"
    elif "network" in name_lower or "vpn" in name_lower or "wifi" in name_lower:
        category = "Network"

    new_rt = DimRequestType(
        request_type_id   = type_id,
        request_type_name = type_name,
        category          = category
    )
    db.add(new_rt)
    db.flush()
    return new_rt.request_type_key


def get_or_create_date(db: Session, dt: datetime) -> int:
    """
    Look up date_key for a given datetime.
    date_key is formatted as YYYYMMDD integer (e.g. 20240115).
    Creates a new dim_date row if this date hasn't been seen before.
    """
    date_key = int(dt.strftime("%Y%m%d"))
    existing = db.query(DimDate).filter(DimDate.date_key == date_key).first()
    if existing:
        return date_key

    new_date = DimDate(
        date_key    = date_key,
        full_date   = dt,
        day         = dt.day,
        month       = dt.month,
        month_name  = dt.strftime("%B"),     # "January", "February" etc
        quarter     = (dt.month - 1) // 3 + 1,
        year        = dt.year,
        is_weekend  = dt.weekday() >= 5,     # 5=Saturday, 6=Sunday
        week_number = dt.isocalendar()[1]
    )
    db.add(new_date)
    db.flush()
    return date_key


def get_or_create_status(db: Session, status_code: str) -> int:
    """
    Look up status_key for a given status string.
    Creates a new dim_status row if unseen.
    is_resolved is True for terminal statuses like RESOLVED or CLOSED.
    """
    status = db.query(DimStatus).filter(DimStatus.status_code == status_code).first()
    if status:
        return status.status_key

    resolved_statuses = {"RESOLVED", "CLOSED", "DONE", "COMPLETED"}
    new_status = DimStatus(
        status_code  = status_code,
        status_label = status_code.replace("_", " ").title(),  # "IN_PROGRESS" → "In Progress"
        is_resolved  = status_code.upper() in resolved_statuses
    )
    db.add(new_status)
    db.flush()
    return new_status.status_key


# =============================================================================
# MAIN ETL PIPELINE
# =============================================================================

def run_etl(db: Session) -> dict:
    """
    Main ETL entry point. Processes all unprocessed staging rows.

    Returns a summary dict with counts of processed and failed rows
    so callers (scheduled jobs, admin endpoints) know what happened.

    Each row is processed in its own try/except so one bad row doesn't
    stop the entire batch.
    """
    unprocessed = (
        db.query(StagingTicket)
        .filter(StagingTicket.is_processed == False)
        .order_by(StagingTicket.received_at.asc())  # process oldest first
        .all()
    )

    if not unprocessed:
        logger.info("ETL: no unprocessed staging rows found.")
        return {"processed": 0, "failed": 0}

    logger.info(f"ETL: found {len(unprocessed)} unprocessed rows.")
    processed_count = 0
    failed_count    = 0

    for row in unprocessed:
        try:
            _transform_and_load(db, row)
            processed_count += 1
        except Exception as e:
            # Mark the row with the error so it can be investigated and reprocessed
            row.etl_error = str(e)
            db.commit()
            logger.error(f"ETL failed for staging_id={row.id} ticket={row.ticket_id}: {e}")
            failed_count += 1

    logger.info(f"ETL complete. Processed: {processed_count}, Failed: {failed_count}")
    return {"processed": processed_count, "failed": failed_count}


def _transform_and_load(db: Session, row: StagingTicket) -> None:
    """
    Transform one staging row and load it into the star schema.

    Steps:
    1. Resolve all dimension keys (get or create each dimension row)
    2. Check for duplicate (idempotent — safe to rerun)
    3. Insert into fact_tickets
    4. Mark staging row as processed
    """

    # --- TRANSFORM: resolve dimension keys ---
    user_key         = get_or_create_user(db, row.user_id)
    request_type_key = get_or_create_request_type(db, row.request_type_id, row.request_type_name or row.request_type_id)
    date_key         = get_or_create_date(db, row.received_at or datetime.now(timezone.utc))
    status_key       = get_or_create_status(db, row.initial_status or "OPEN")

    # --- IDEMPOTENCY CHECK: skip if already in fact table ---
    existing = db.query(FactTicket).filter(FactTicket.ticket_id == row.ticket_id).first()
    if existing:
        logger.warning(f"ETL: ticket {row.ticket_id} already in fact_tickets — skipping insert.")
        row.is_processed = True
        row.processed_at = datetime.now(timezone.utc)
        db.commit()
        return

    # --- LOAD: insert into fact_tickets ---
    fact_row = FactTicket(
        ticket_id        = row.ticket_id,
        user_key         = user_key,
        request_type_key = request_type_key,
        date_key         = date_key,
        status_key       = status_key,
        conversation_id  = row.conversation_id,
        staging_id       = row.id,
        resolution_hours = None  # populated later when ticket is resolved via webhook
    )
    db.add(fact_row)

    # --- Mark staging row as done ---
    row.is_processed = True
    row.processed_at = datetime.now(timezone.utc)
    row.etl_error    = None  # clear any previous error if reprocessing

    db.commit()
    logger.info(f"ETL: loaded ticket {row.ticket_id} into fact_tickets.")


def update_resolution_time(db: Session, ticket_id: str, resolved_at: datetime) -> None:
    """
    Called when a ticket is resolved via Jira webhook.
    Computes resolution_hours and updates the fact row.

    This is a separate function because resolution happens asynchronously —
    the ticket is created in one ETL run, resolved hours or days later.
    """
    fact_row = db.query(FactTicket).filter(FactTicket.ticket_id == ticket_id).first()
    if not fact_row:
        logger.warning(f"update_resolution_time: fact row not found for {ticket_id}")
        return

    # Compute hours between creation and resolution
    created_at = fact_row.created_at
    if created_at and resolved_at:
        delta = resolved_at - created_at.replace(tzinfo=resolved_at.tzinfo)
        fact_row.resolution_hours = max(0, int(delta.total_seconds() / 3600))

    # Update status dimension key to RESOLVED
    status_key = get_or_create_status(db, "RESOLVED")
    fact_row.status_key = status_key
    fact_row.updated_at = datetime.now(timezone.utc)

    db.commit()
    logger.info(f"ETL: updated resolution_hours for ticket {ticket_id} → {fact_row.resolution_hours}h")
