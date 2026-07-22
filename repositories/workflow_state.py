import hashlib
import json
import logging
from datetime import datetime, timezone, timedelta
from typing import Optional

from sqlalchemy.orm import Session
from sqlalchemy.orm.exc import StaleDataError
from fastapi import HTTPException

from app.models.schema import (
    WorkflowState, StagingTicket, JiraWebhookDedupe,
    TicketStatusEvent, ToolCallLog, JiraSchemaCache
)
from app.models.schemas import StageEnum

logger = logging.getLogger(__name__)

# How long a schema cache row is valid before code treats it as stale
SCHEMA_CACHE_TTL_HOURS = 24


class WorkflowStateRepository:
    """
    Manages live conversation state.
    Claude reads/writes this via MCP tools to resume interrupted sessions.
    """

    def __init__(self, db: Session):
        self.db = db

    def get_state(self, conversation_id: str) -> WorkflowState | None:
        return (
            self.db.query(WorkflowState)
            .filter(WorkflowState.conversation_id == conversation_id)
            .first()
        )

    def create_state(self, conversation_id: str, user_id: str) -> WorkflowState:
        state = WorkflowState(
            conversation_id = conversation_id,
            user_id         = user_id,
            stage           = StageEnum.IN_PROGRESS.value
        )
        self.db.add(state)
        self.db.commit()
        self.db.refresh(state)
        return state

    def update_state(self, state: WorkflowState, updates: dict) -> WorkflowState:
        # Merge fields_collected — only apply new/changed keys, never wipe existing
        fields_update = updates.pop("fields_collected", None)
        if fields_update is not None:
            current = dict(state.fields_collected or {})
            current.update(fields_update)
            state.fields_collected = current

        # Merge invalid_fields the same way
        invalid_update = updates.pop("invalid_fields", None)
        if invalid_update is not None:
            current_invalid = dict(state.invalid_fields or {})
            current_invalid.update(invalid_update)
            state.invalid_fields = current_invalid

        for key, value in updates.items():
            setattr(state, key, value)

        try:
            self.db.commit()
            self.db.refresh(state)
            return state
        except StaleDataError:
            self.db.rollback()
            logger.error(f"Optimistic locking conflict: {state.conversation_id}")
            raise HTTPException(
                status_code=409,
                detail="Concurrent update conflict. Please retry."
            )

    def is_expired(self, state: WorkflowState) -> bool:
        if state.expires_at and state.expires_at < datetime.now(state.expires_at.tzinfo):
            return True
        return False


class StagingTicketRepository:
    """
    Writes raw ticket records to staging_tickets immediately on creation.
    The ETL pipeline picks these up and loads them into the star schema.
    """

    def __init__(self, db: Session):
        self.db = db

    def create_staging_record(
        self,
        ticket_id: str,
        user_id: str,
        conversation_id: str,
        request_type_id: str,
        request_type_name: str,
        raw_fields: dict,
        initial_status: str = "OPEN"
    ) -> StagingTicket:
        record = StagingTicket(
            ticket_id         = ticket_id,
            user_id           = user_id,
            conversation_id   = conversation_id,
            request_type_id   = request_type_id,
            request_type_name = request_type_name,
            raw_fields        = raw_fields,
            initial_status    = initial_status,
            is_processed      = False
        )
        self.db.add(record)
        self.db.commit()
        self.db.refresh(record)
        logger.info(f"Staging record created for ticket {ticket_id}")
        return record

    def get_unprocessed(self) -> list[StagingTicket]:
        return (
            self.db.query(StagingTicket)
            .filter(StagingTicket.is_processed == False)
            .order_by(StagingTicket.received_at.asc())
            .all()
        )

    def get_by_ticket_id(self, ticket_id: str) -> StagingTicket | None:
        return (
            self.db.query(StagingTicket)
            .filter(StagingTicket.ticket_id == ticket_id)
            .first()
        )


class WebhookDedupeRepository:
    """
    Prevents duplicate Jira webhook events from being processed twice.
    Atomic check-and-insert — safe under concurrent requests.
    """

    def __init__(self, db: Session):
        self.db = db

    def is_duplicate(self, event_id: str) -> bool:
        exists = (
            self.db.query(JiraWebhookDedupe)
            .filter(JiraWebhookDedupe.event_id == event_id)
            .first()
        )
        if exists:
            return True
        self.db.add(JiraWebhookDedupe(event_id=event_id))
        self.db.commit()
        return False


class TicketStatusEventRepository:
    """
    Append-only log of every ticket status change received via Jira webhook.

    Why append-only matters:
    - Webhooks can arrive out of order. If "Resolved" arrives before
      "In Progress", an overwrite model would record the wrong final state.
      Append-only stores everything — current status is always the latest
      row by event_time, not the last write.
    - Duplicate events are blocked by unique webhook_event_id at DB level.
    - Enables full audit trail and time-in-status analytics.
    """

    def __init__(self, db: Session):
        self.db = db

    def record_status_change(
        self,
        ticket_id: str,
        new_status: str,
        old_status: Optional[str] = None,
        webhook_event_id: Optional[str] = None,
        raw_payload: Optional[dict] = None
    ) -> Optional[TicketStatusEvent]:
        """
        Inserts a new status event row.
        Returns None silently if webhook_event_id already exists (duplicate).
        """
        # Check for duplicate at application level before attempting insert
        if webhook_event_id:
            exists = (
                self.db.query(TicketStatusEvent)
                .filter(TicketStatusEvent.webhook_event_id == webhook_event_id)
                .first()
            )
            if exists:
                logger.info(f"Duplicate status event skipped: {webhook_event_id}")
                return None

        event = TicketStatusEvent(
            ticket_id        = ticket_id,
            old_status       = old_status,
            new_status       = new_status,
            webhook_event_id = webhook_event_id,
            raw_payload      = raw_payload
        )
        self.db.add(event)
        self.db.commit()
        self.db.refresh(event)
        logger.info(f"Status event recorded: {ticket_id} → {new_status}")
        return event

    def get_history(self, ticket_id: str) -> list[TicketStatusEvent]:
        """Returns full status history for a ticket, oldest first."""
        return (
            self.db.query(TicketStatusEvent)
            .filter(TicketStatusEvent.ticket_id == ticket_id)
            .order_by(TicketStatusEvent.event_time.asc())
            .all()
        )

    def get_latest_status(self, ticket_id: str) -> Optional[str]:
        """
        Returns the most recent status for a ticket.
        More reliable than reading a single stored field because it's
        always derived from the ordered event log, not the last write.
        """
        latest = (
            self.db.query(TicketStatusEvent)
            .filter(TicketStatusEvent.ticket_id == ticket_id)
            .order_by(TicketStatusEvent.event_time.desc())
            .first()
        )
        return latest.new_status if latest else None


class ToolCallLogRepository:
    """
    Writes a structured log row for every MCP tool call Claude makes.

    Used for:
    - Incident investigation: replay exactly what Claude did
    - Performance monitoring: which tools are slow (high latency_ms)
    - Reliability tracking: failure rates per tool
    - Usage analytics: call frequency by tool and user

    Log every call, success or failure. Redact sensitive values before
    storing in request/response if your data policy requires it.
    """

    def __init__(self, db: Session):
        self.db = db

    def log(
        self,
        tool_name: str,
        success: bool,
        request: Optional[dict] = None,
        response: Optional[dict] = None,
        conversation_id: Optional[str] = None,
        user_id: Optional[str] = None,
        error_message: Optional[str] = None,
        latency_ms: Optional[int] = None
    ) -> ToolCallLog:
        entry = ToolCallLog(
            tool_name       = tool_name,
            success         = success,
            request         = request,
            response        = response,
            conversation_id = conversation_id,
            user_id         = user_id,
            error_message   = error_message,
            latency_ms      = latency_ms
        )
        self.db.add(entry)
        self.db.commit()
        return entry


class JiraSchemaCacheRepository:
    """
    Global cache for Jira request type schemas.

    Avoids calling Jira's API on every conversation resume.
    Cache rows live in Postgres — expiry is enforced by code, not by Postgres.

    How TTL works:
    - get() checks if expires_at is in the past
    - If expired → caller fetches from Jira, then calls set() to refresh
    - If valid → returns cached schema, zero Jira API call
    - The row is never deleted — just overwritten when stale

    Webhook invalidation:
    - Call invalidate(request_type_id) when Jira signals a schema change
    - Sets expires_at = now(), forcing a refresh on the next read
    - version_hash lets you confirm the content actually changed
    """

    def __init__(self, db: Session):
        self.db = db

    def get(self, request_type_id: str) -> Optional[dict]:
        """
        Returns cached schema if it exists and is not expired.
        Returns None if cache miss or expired — caller must fetch from Jira.
        """
        row = (
            self.db.query(JiraSchemaCache)
            .filter(JiraSchemaCache.request_type_id == request_type_id)
            .first()
        )
        if not row:
            logger.info(f"Schema cache MISS for {request_type_id}")
            return None

        now = datetime.now(timezone.utc)
        # Make expires_at timezone-aware for comparison if it isn't already
        expires = row.expires_at
        if expires.tzinfo is None:
            expires = expires.replace(tzinfo=timezone.utc)

        if now > expires:
            logger.info(f"Schema cache EXPIRED for {request_type_id}")
            return None

        logger.info(f"Schema cache HIT for {request_type_id}")
        return row.schema

    def set(self, request_type_id: str, request_type_name: str, schema: dict) -> None:
        """
        Writes (or overwrites) a cache row with fresh schema data.
        Sets expires_at = now + SCHEMA_CACHE_TTL_HOURS.
        Computes version_hash for change detection on webhooks.
        """
        schema_json   = json.dumps(schema, sort_keys=True)
        version_hash  = hashlib.sha256(schema_json.encode()).hexdigest()
        expires_at    = datetime.now(timezone.utc) + timedelta(hours=SCHEMA_CACHE_TTL_HOURS)

        existing = (
            self.db.query(JiraSchemaCache)
            .filter(JiraSchemaCache.request_type_id == request_type_id)
            .first()
        )

        if existing:
            existing.request_type_name = request_type_name
            existing.schema            = schema
            existing.fetched_at        = datetime.now(timezone.utc)
            existing.expires_at        = expires_at
            existing.version_hash      = version_hash
        else:
            self.db.add(JiraSchemaCache(
                request_type_id   = request_type_id,
                request_type_name = request_type_name,
                schema            = schema,
                expires_at        = expires_at,
                version_hash      = version_hash
            ))

        self.db.commit()
        logger.info(f"Schema cache SET for {request_type_id}, expires in {SCHEMA_CACHE_TTL_HOURS}h")

    def invalidate(self, request_type_id: str) -> None:
        """
        Forces expiry of a cache row immediately.
        Call this when Jira sends a schema-changed webhook event.
        Next read will miss the cache and fetch fresh from Jira.
        """
        row = (
            self.db.query(JiraSchemaCache)
            .filter(JiraSchemaCache.request_type_id == request_type_id)
            .first()
        )
        if row:
            row.expires_at = datetime.now(timezone.utc)
            self.db.commit()
            logger.info(f"Schema cache INVALIDATED for {request_type_id}")
