from sqlalchemy import Column, String, Integer, DateTime, Boolean, ForeignKey
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.sql import func
from app.models.database import Base


# =============================================================================
# OPERATIONAL TABLES
# Handle live app behaviour — session state, caching, deduplication, logging.
# Not used for analytics queries.
# =============================================================================

class WorkflowState(Base):
    """
    Tracks in-progress conversations so users can resume if they drop off.
    Claude handles fine-grained conversation logic — we only persist what
    cannot be re-derived when a session expires and Claude's memory resets.

    fields_collected  — valid field values confirmed so far
    invalid_fields    — field values the user attempted that were rejected
                        (e.g. wrong format). Persisted because Claude cannot
                        re-derive these on resume — it has no memory of what
                        was tried and rejected in a prior session.

    Why we don't also store missing_fields or last_question_key:
    - On resume, Claude calls get_required_fields() → hits JiraSchemaCache
      (no Jira API cost), then compares against fields_collected and
      re-derives what's missing itself. These don't need to be stored.
    - Only invalid_fields cannot be re-derived, so only that is persisted.
    """
    __tablename__ = "workflow_states"

    conversation_id   = Column(String, primary_key=True, index=True)
    user_id           = Column(String, nullable=False, index=True)
    current_intent    = Column(String, nullable=True)
    request_type_id   = Column(String, nullable=True)
    fields_collected  = Column(JSONB, nullable=False, server_default='{}')
    invalid_fields    = Column(JSONB, nullable=False, server_default='{}')
    # ^ stores {field_name: last_invalid_value_attempted}
    # e.g. {"start_date": "asap", "priority": "whenever"}
    # Claude reads this on resume so it knows what was tried and rejected
    stage             = Column(String, nullable=False, default="in_progress")
    created_ticket_id = Column(String, nullable=True)
    version           = Column(Integer, nullable=False, default=1)
    created_at        = Column(DateTime(timezone=True), server_default=func.now())
    updated_at        = Column(DateTime(timezone=True), server_default=func.now(), onupdate=func.now())
    expires_at        = Column(DateTime(timezone=True), nullable=True)

    __mapper_args__ = {"version_id_col": version}


class JiraSchemaCache(Base):
    """
    Global cache of Jira request type field schemas — shared across all conversations.

    Why this exists:
    - Without it, get_required_fields() would call Jira on every conversation
      resume, wasting API credits and adding latency
    - Jira schemas change rarely — a 24-hour TTL is safe and practical
    - All conversations share one cache row per request_type_id

    How expiry works (TTL = Time To Live):
    - expires_at is a plain timestamp stored in this table
    - When code reads a cache row, it checks: is expires_at in the past?
    - If YES (expired): fetch fresh from Jira, overwrite this row,
      set new expires_at = now + 24 hours
    - If NO (still valid): return cached schema — zero Jira API call
    - Postgres never auto-deletes anything — your code decides based
      on the timestamp. The row just gets overwritten when stale.

    Webhook-based invalidation:
    - If Jira sends a schema-changed event, set expires_at = now()
      to force a refresh on the next read without waiting for TTL
    - version_hash (SHA-256 of schema JSON) lets you confirm the schema
      actually changed before bothering to refresh — avoids false positives
    """
    __tablename__ = "jira_schema_cache"

    request_type_id   = Column(String, primary_key=True, index=True)
    request_type_name = Column(String, nullable=False)
    schema            = Column(JSONB, nullable=False)
    fetched_at        = Column(DateTime(timezone=True), server_default=func.now())
    expires_at        = Column(DateTime(timezone=True), nullable=False)
    # Code checks this timestamp — if in the past, treat cache as stale
    version_hash      = Column(String, nullable=True)
    # SHA-256 of schema content — compare on webhook to detect real changes


class JiraWebhookDedupe(Base):
    """
    Stores IDs of Jira webhook events already processed.
    Prevents the same status-change notification from being applied twice.
    Jira sometimes sends duplicate events — this table is the guard.
    """
    __tablename__ = "jira_webhook_dedupe"

    event_id    = Column(String, primary_key=True, index=True)
    received_at = Column(DateTime(timezone=True), server_default=func.now())


class TicketStatusEvent(Base):
    """
    Append-only log of every status change a ticket goes through.

    Why this is better than overwriting a single status field:
    - Webhooks can arrive out of order — append-only survives this safely
      because current status = latest row by event_time, not last write
    - Duplicate events are blocked at DB level via unique webhook_event_id
    - Full audit trail: "what happened to this ticket and when?"
    - Enables time-in-status analytics: how long did IT-456 sit "In Progress"?

    Relationship to fact_tickets:
    - fact_tickets.status_key always reflects the latest event
    - This table stores the full history that led there
    """
    __tablename__ = "ticket_status_events"

    id               = Column(Integer, primary_key=True, autoincrement=True)
    ticket_id        = Column(String, nullable=False, index=True)
    old_status       = Column(String, nullable=True)   # NULL on first event
    new_status       = Column(String, nullable=False)
    event_time       = Column(DateTime(timezone=True), server_default=func.now())
    webhook_event_id = Column(String, nullable=True, unique=True, index=True)
    # unique constraint deduplicates replayed Jira events at DB level
    raw_payload      = Column(JSONB, nullable=True)
    # full Jira webhook body — invaluable for debugging out-of-order arrivals


class ToolCallLog(Base):
    """
    Structured audit log of every MCP tool call Claude makes.

    Why this matters in production:
    - When something goes wrong, replay exactly what Claude called and got back
    - Identifies slow tools (latency_ms) for performance tuning
    - Tracks failure rates per tool for reliability monitoring
    - Usage analytics: which tools Claude calls most, for which users
    - Required for any serious incident investigation

    All tool calls are logged regardless of success or failure.
    Sensitive field values should be redacted before storing in request/response.
    """
    __tablename__ = "tool_call_logs"

    id              = Column(Integer, primary_key=True, autoincrement=True)
    conversation_id = Column(String, nullable=True, index=True)
    user_id         = Column(String, nullable=True, index=True)
    tool_name       = Column(String, nullable=False, index=True)
    request         = Column(JSONB, nullable=True)   # inputs Claude passed
    response        = Column(JSONB, nullable=True)   # what the tool returned
    success         = Column(Boolean, nullable=False)
    error_message   = Column(String, nullable=True)
    latency_ms      = Column(Integer, nullable=True)
    called_at       = Column(DateTime(timezone=True), server_default=func.now())


# =============================================================================
# STAGING TABLE
# Raw landing zone — every ticket lands here first, exactly as received.
# ETL pipeline reads from here and loads into the star schema.
# =============================================================================

class StagingTicket(Base):
    """
    Raw landing zone for tickets created through this app.

    ETL pattern:
      1. Ticket created → raw record inserted here immediately (fast)
      2. ETL runs → reads is_processed=False rows
      3. Resolves dimension keys, inserts into fact_tickets
      4. Marks row is_processed=True

    Raw data is never modified — safe to reprocess if ETL has bugs.
    etl_error column records failure reason for investigation.
    """
    __tablename__ = "staging_tickets"

    id                = Column(Integer, primary_key=True, autoincrement=True)
    ticket_id         = Column(String, nullable=False, index=True)
    user_id           = Column(String, nullable=False)
    conversation_id   = Column(String, nullable=False)
    request_type_id   = Column(String, nullable=False)
    request_type_name = Column(String, nullable=True)
    raw_fields        = Column(JSONB, nullable=False, server_default='{}')
    initial_status    = Column(String, nullable=False, default="OPEN")
    received_at       = Column(DateTime(timezone=True), server_default=func.now())
    is_processed      = Column(Boolean, nullable=False, default=False)
    processed_at      = Column(DateTime(timezone=True), nullable=True)
    etl_error         = Column(String, nullable=True)


# =============================================================================
# STAR SCHEMA — DIMENSION TABLES
# =============================================================================

class DimRequestType(Base):
    """Dimension: what category of ticket was it?"""
    __tablename__ = "dim_request_type"

    request_type_key  = Column(Integer, primary_key=True, autoincrement=True)
    request_type_id   = Column(String, nullable=False, unique=True, index=True)
    request_type_name = Column(String, nullable=False)
    category          = Column(String, nullable=True)
    created_at        = Column(DateTime(timezone=True), server_default=func.now())


class DimUser(Base):
    """Dimension: who submitted the ticket?"""
    __tablename__ = "dim_user"

    user_key   = Column(Integer, primary_key=True, autoincrement=True)
    user_id    = Column(String, nullable=False, unique=True, index=True)
    department = Column(String, nullable=True)
    location   = Column(String, nullable=True)
    created_at = Column(DateTime(timezone=True), server_default=func.now())


class DimDate(Base):
    """
    Dimension: when was the ticket created?
    Pre-computed attributes eliminate runtime date functions in queries.
    date_key format: YYYYMMDD integer (e.g. 20240115).
    """
    __tablename__ = "dim_date"

    date_key    = Column(Integer, primary_key=True)
    full_date   = Column(DateTime(timezone=True), nullable=False, unique=True)
    day         = Column(Integer, nullable=False)
    month       = Column(Integer, nullable=False)
    month_name  = Column(String, nullable=False)
    quarter     = Column(Integer, nullable=False)
    year        = Column(Integer, nullable=False)
    is_weekend  = Column(Boolean, nullable=False)
    week_number = Column(Integer, nullable=False)


class DimStatus(Base):
    """Dimension: what status does a ticket have?"""
    __tablename__ = "dim_status"

    status_key   = Column(Integer, primary_key=True, autoincrement=True)
    status_code  = Column(String, nullable=False, unique=True)
    status_label = Column(String, nullable=False)
    is_resolved  = Column(Boolean, nullable=False, default=False)
    created_at   = Column(DateTime(timezone=True), server_default=func.now())


# =============================================================================
# STAR SCHEMA — FACT TABLE
#
#   dim_user ──────────────┐
#   dim_request_type ──────┤
#                          ▼
#   dim_date ─────────► fact_tickets ◄──── dim_status
#
# =============================================================================

class FactTicket(Base):
    """
    Central fact table — one row per ticket created.
    Contains only foreign keys to dimension tables and measurable numbers.
    resolution_hours is NULL until the ticket is resolved via webhook.
    """
    __tablename__ = "fact_tickets"

    ticket_key        = Column(Integer, primary_key=True, autoincrement=True)
    ticket_id         = Column(String, nullable=False, unique=True, index=True)
    user_key          = Column(Integer, ForeignKey("dim_user.user_key"), nullable=False)
    request_type_key  = Column(Integer, ForeignKey("dim_request_type.request_type_key"), nullable=False)
    date_key          = Column(Integer, ForeignKey("dim_date.date_key"), nullable=False)
    status_key        = Column(Integer, ForeignKey("dim_status.status_key"), nullable=False)
    conversation_id   = Column(String, nullable=False)
    staging_id        = Column(Integer, ForeignKey("staging_tickets.id"), nullable=False)
    resolution_hours  = Column(Integer, nullable=True)
    created_at        = Column(DateTime(timezone=True), server_default=func.now())
    updated_at        = Column(DateTime(timezone=True), server_default=func.now(), onupdate=func.now())
