import logging
import time
from mcp import FastMCP
from sqlalchemy.orm import Session

from app.models.database import SessionLocal
from app.models.schemas import StageEnum, IntentEnum, CreateTicketInput, SaveStateInput, ToolResponse
from app.repositories.workflow_state import (
    WorkflowStateRepository,
    StagingTicketRepository,
    ToolCallLogRepository,
    JiraSchemaCacheRepository
)
from app.repositories.analytics_repository import AnalyticsRepository
from app.services.jira_service import JiraService
from app.etl.etl_pipeline import run_etl

logger = logging.getLogger(__name__)

SYSTEM_PROMPT = """
You are a helpful IT support assistant that creates and tracks Jira service tickets.

STRICT RULES — follow these exactly every time, no exceptions:

1. At the START of every conversation, call get_conversation_state() first.
   - If it returns "in_progress": tell the user you're picking up where they
     left off, show them what has already been collected, and if invalid_fields
     is non-empty, tell them which fields need to be corrected and why.
   - If it returns "done": tell the user their ticket was already created and
     give them the ticket ID.
   - If it returns "new_conversation" or "expired": start fresh.

2. To create a Jira ticket, always follow this exact order:
   a. Call get_request_types() to see available categories.
   b. Pick the most appropriate type based on the user's message.
   c. Call get_required_fields() with that type's ID.
   d. Check which required fields are already in fields_collected (from state).
   e. Ask the user ONLY for fields that are still missing — one at a time.
   f. After each user reply, call save_conversation_state() to persist progress.
   g. When ALL required fields are collected, summarize and confirm with user.
   h. Only after user confirms, call create_ticket().

3. NEVER call create_ticket() if any required field is missing.
   The tool will reject it, but don't even attempt it — ask the user first.

4. NEVER invent, assume, or guess field values. If you are not sure, ask.

5. If a user provides a value for a field that is invalid or in the wrong
   format, call save_conversation_state() with that field recorded under
   invalid_fields BEFORE asking them to correct it.
   Example: invalid_fields={"start_date": "asap"} when a date is required.
   This ensures if the session expires, the context of what failed is not lost.

6. If any tool returns success=false, read the error message and tell the
   user clearly what went wrong. Do NOT retry automatically.

7. For ticket status questions, call get_user_tickets() and report back.
   Do not guess ticket status from memory.

8. For analytics questions (trends, volume, resolution times), use the
   analytics tools: get_tickets_by_month, get_tickets_by_type,
   get_resolution_stats, get_tickets_by_department, get_backlog_summary.

9. Keep your tone friendly and concise. Don't overwhelm users with
   technical details about Jira or the system.
"""

mcp          = FastMCP(name="IT Support Agent", instructions=SYSTEM_PROMPT)
jira_service = JiraService()


def get_db() -> Session:
    return SessionLocal()


def _log_tool_call(
    db: Session,
    tool_name: str,
    success: bool,
    request: dict = None,
    response: dict = None,
    conversation_id: str = None,
    user_id: str = None,
    error_message: str = None,
    latency_ms: int = None
):
    """
    Writes a structured log row for every tool call.
    Called at the end of every tool — success or failure.
    Errors here are swallowed so logging never breaks the tool itself.
    """
    try:
        log_repo = ToolCallLogRepository(db)
        log_repo.log(
            tool_name       = tool_name,
            success         = success,
            request         = request,
            response        = response,
            conversation_id = conversation_id,
            user_id         = user_id,
            error_message   = error_message,
            latency_ms      = latency_ms
        )
    except Exception as log_err:
        logger.error(f"Tool call logging failed (non-fatal): {log_err}")


async def _get_schema_with_cache(db: Session, request_type_id: str) -> dict:
    """
    Fetches Jira field schema — from cache if valid, from Jira if expired or missing.

    Cache flow:
    1. Check JiraSchemaCache for this request_type_id
    2. If valid (exists and not expired) → return cached schema, zero Jira call
    3. If miss or expired → call Jira API, store result in cache, return schema

    This prevents repeated Jira API calls on every conversation resume.
    Cache TTL is 24 hours (configurable in workflow_state.py).
    """
    cache_repo = JiraSchemaCacheRepository(db)

    # Try cache first
    cached = cache_repo.get(request_type_id)
    if cached is not None:
        return cached

    # Cache miss or expired — fetch from Jira
    schema = await jira_service.get_request_type_schema(request_type_id)

    # Resolve name for cache storage
    request_types     = await jira_service.get_request_types()
    request_type_name = next(
        (t["name"] for t in request_types if t["id"] == request_type_id),
        request_type_id
    )

    # Write to cache
    cache_repo.set(request_type_id, request_type_name, schema)
    return schema


# ---------------------------------------------------------------------------
# Tool 1 — Session resumption
# ---------------------------------------------------------------------------

@mcp.tool()
async def get_conversation_state(conversation_id: str, user_id: str) -> ToolResponse:
    """
    ALWAYS call this first at the start of every conversation.
    Returns saved progress so the user doesn't have to repeat themselves.

    On resume, also returns invalid_fields so Claude knows what was
    previously attempted and rejected — cannot be re-derived otherwise.

    Returns one of:
    - status "new_conversation": no previous session, start fresh
    - status "in_progress": user was mid-way, resume with saved fields
    - status "done": ticket already created, return ticket_id
    - status "expired": session timed out, start fresh
    """
    db    = get_db()
    start = time.monotonic()
    try:
        repo  = WorkflowStateRepository(db)
        state = repo.get_state(conversation_id)

        if not state:
            repo.create_state(conversation_id, user_id)
            result = ToolResponse(success=True, data={"status": "new_conversation"})
        elif repo.is_expired(state):
            result = ToolResponse(success=True, data={
                "status":  "expired",
                "message": "Your previous session timed out. Let's start fresh."
            })
        elif state.stage == StageEnum.DONE.value:
            result = ToolResponse(success=True, data={
                "status":    "done",
                "ticket_id": state.created_ticket_id
            })
        else:
            result = ToolResponse(success=True, data={
                "status":           "in_progress",
                "current_intent":   state.current_intent,
                "request_type_id":  state.request_type_id,
                "fields_collected": state.fields_collected or {},
                "invalid_fields":   state.invalid_fields or {}
                # ^ Claude reads this on resume to know what was tried and rejected
            })

        _log_tool_call(
            db, "get_conversation_state", True,
            request={"conversation_id": conversation_id, "user_id": user_id},
            response=result.data,
            conversation_id=conversation_id, user_id=user_id,
            latency_ms=int((time.monotonic() - start) * 1000)
        )
        return result

    except Exception as e:
        logger.error(f"get_conversation_state error: {e}")
        err = ToolResponse(success=False, error=str(e))
        _log_tool_call(
            db, "get_conversation_state", False,
            conversation_id=conversation_id, user_id=user_id,
            error_message=str(e),
            latency_ms=int((time.monotonic() - start) * 1000)
        )
        return err
    finally:
        db.close()


# ---------------------------------------------------------------------------
# Tool 2 — Available ticket categories
# ---------------------------------------------------------------------------

@mcp.tool()
async def get_request_types() -> ToolResponse:
    """
    Returns the list of available Jira ticket categories.
    Call this AFTER get_conversation_state() to pick the right ticket type.
    """
    db    = get_db()
    start = time.monotonic()
    try:
        types = await jira_service.get_request_types()
        if not types:
            result = ToolResponse(success=False, error="Could not retrieve request types from Jira.")
        else:
            result = ToolResponse(success=True, data={"request_types": types})

        _log_tool_call(
            db, "get_request_types", result.success,
            response=result.data,
            error_message=result.error,
            latency_ms=int((time.monotonic() - start) * 1000)
        )
        return result
    except Exception as e:
        logger.error(f"get_request_types error: {e}")
        _log_tool_call(db, "get_request_types", False, error_message=str(e),
                       latency_ms=int((time.monotonic() - start) * 1000))
        return ToolResponse(success=False, error="Jira service desk is currently unreachable.")
    finally:
        db.close()


# ---------------------------------------------------------------------------
# Tool 3 — Required fields for a ticket type (cache-backed)
# ---------------------------------------------------------------------------

@mcp.tool()
async def get_required_fields(request_type_id: str) -> ToolResponse:
    """
    Returns the fields required to create a ticket of the given type.
    Backed by JiraSchemaCache — avoids a Jira API call on every resume
    as long as the cache is valid (24-hour TTL).

    Call this AFTER choosing a request_type_id.
    Use the result to know exactly what to ask before calling create_ticket().
    """
    db    = get_db()
    start = time.monotonic()
    try:
        schema = await _get_schema_with_cache(db, request_type_id)
        if not schema:
            result = ToolResponse(success=False, error=f"No schema found for request type {request_type_id}.")
        else:
            result = ToolResponse(success=True, data={"schema": schema})

        _log_tool_call(
            db, "get_required_fields", result.success,
            request={"request_type_id": request_type_id},
            response=result.data,
            error_message=result.error,
            latency_ms=int((time.monotonic() - start) * 1000)
        )
        return result
    except Exception as e:
        logger.error(f"get_required_fields error: {e}")
        _log_tool_call(db, "get_required_fields", False,
                       request={"request_type_id": request_type_id},
                       error_message=str(e),
                       latency_ms=int((time.monotonic() - start) * 1000))
        return ToolResponse(success=False, error="Could not retrieve field schema.")
    finally:
        db.close()


# ---------------------------------------------------------------------------
# Tool 4 — Save conversation progress
# ---------------------------------------------------------------------------

@mcp.tool()
async def save_conversation_state(input: SaveStateInput) -> ToolResponse:
    """
    Save conversation progress after every user message where new info was collected.

    Send invalid_fields when a user provides a value in the wrong format
    (e.g. "asap" for a date field). This persists the failed attempt so that
    if the session expires and Claude resumes, it knows what was tried before.

    Only send fields that have CHANGED — existing fields are merged, not replaced.
    """
    db    = get_db()
    start = time.monotonic()
    try:
        repo  = WorkflowStateRepository(db)
        state = repo.get_state(input.conversation_id)
        if not state:
            state = repo.create_state(input.conversation_id, input.user_id)

        updates = {
            "current_intent":   input.current_intent.value if input.current_intent else None,
            "request_type_id":  input.request_type_id,
            "fields_collected": input.fields_collected,
            "invalid_fields":   input.invalid_fields,
            "stage":            input.stage.value
        }
        updates = {k: v for k, v in updates.items() if v is not None}
        repo.update_state(state, updates)

        result = ToolResponse(success=True, data={"saved": True})
        _log_tool_call(
            db, "save_conversation_state", True,
            request=input.model_dump(),
            conversation_id=input.conversation_id, user_id=input.user_id,
            latency_ms=int((time.monotonic() - start) * 1000)
        )
        return result
    except Exception as e:
        logger.error(f"save_conversation_state error: {e}")
        _log_tool_call(
            db, "save_conversation_state", False,
            conversation_id=input.conversation_id, user_id=input.user_id,
            error_message=str(e),
            latency_ms=int((time.monotonic() - start) * 1000)
        )
        return ToolResponse(success=False, error=str(e))
    finally:
        db.close()


# ---------------------------------------------------------------------------
# Tool 5 — Create the ticket
# ---------------------------------------------------------------------------

@mcp.tool()
async def create_ticket(input: CreateTicketInput) -> ToolResponse:
    """
    Creates the Jira ticket, writes raw record to staging_tickets,
    and triggers the ETL pipeline to load it into the star schema.

    ONLY call this when all required fields are confirmed by the user.
    Code-level guard checks required fields before touching Jira.
    If fields are missing, returns an error — do NOT retry until collected.
    """
    db    = get_db()
    start = time.monotonic()
    try:
        # --- Code guard: validate required fields against cache-backed schema ---
        schema          = await _get_schema_with_cache(db, input.request_type_id)
        required_fields = [k for k, v in schema.items() if v.get("required")]
        missing_fields  = [f for f in required_fields if f not in input.fields]

        if missing_fields:
            missing_names = [schema[f].get("name", f) for f in missing_fields]
            result = ToolResponse(
                success=False,
                error=f"Missing required fields: {', '.join(missing_names)}. Collect these first."
            )
            _log_tool_call(
                db, "create_ticket", False,
                request=input.model_dump(),
                error_message=result.error,
                conversation_id=input.conversation_id, user_id=input.user_id,
                latency_ms=int((time.monotonic() - start) * 1000)
            )
            return result

        # --- Create ticket in Jira ---
        ticket_id = await jira_service.create_ticket(
            input.request_type_id, input.fields, input.user_id
        )

        # --- Resolve request type name ---
        request_types     = await jira_service.get_request_types()
        request_type_name = next(
            (t["name"] for t in request_types if t["id"] == input.request_type_id),
            input.request_type_id
        )

        # --- Write to staging (raw landing zone) ---
        staging_repo = StagingTicketRepository(db)
        staging_repo.create_staging_record(
            ticket_id         = ticket_id,
            user_id           = input.user_id,
            conversation_id   = input.conversation_id,
            request_type_id   = input.request_type_id,
            request_type_name = request_type_name,
            raw_fields        = input.fields,
            initial_status    = "OPEN"
        )

        # --- Trigger ETL: staging → star schema ---
        etl_result = run_etl(db)
        logger.info(f"ETL result after ticket {ticket_id}: {etl_result}")

        # --- Mark conversation as done ---
        workflow_repo = WorkflowStateRepository(db)
        state         = workflow_repo.get_state(input.conversation_id)
        if state:
            workflow_repo.update_state(state, {
                "stage":             StageEnum.DONE.value,
                "created_ticket_id": ticket_id
            })

        result = ToolResponse(success=True, data={"ticket_id": ticket_id})
        _log_tool_call(
            db, "create_ticket", True,
            request=input.model_dump(),
            response={"ticket_id": ticket_id, "etl": etl_result},
            conversation_id=input.conversation_id, user_id=input.user_id,
            latency_ms=int((time.monotonic() - start) * 1000)
        )
        return result

    except Exception as e:
        logger.error(f"create_ticket error: {e}")
        _log_tool_call(
            db, "create_ticket", False,
            conversation_id=input.conversation_id, user_id=input.user_id,
            error_message=str(e),
            latency_ms=int((time.monotonic() - start) * 1000)
        )
        return ToolResponse(success=False, error="Failed to create ticket. Please try again later.")
    finally:
        db.close()


# ---------------------------------------------------------------------------
# Tool 6 — User ticket status lookup
# ---------------------------------------------------------------------------

@mcp.tool()
async def get_user_tickets(user_id: str) -> ToolResponse:
    """
    Returns all tickets created by this user with their current statuses.
    Call this when the user asks about their ticket status.
    Always fetch fresh — never guess from memory.
    """
    db    = get_db()
    start = time.monotonic()
    try:
        from app.models.schema import StagingTicket
        tickets = (
            db.query(StagingTicket)
            .filter(StagingTicket.user_id == user_id)
            .order_by(StagingTicket.received_at.desc())
            .all()
        )
        if not tickets:
            result = ToolResponse(success=True, data={"tickets": [], "message": "No tickets found."})
        else:
            result = ToolResponse(success=True, data={
                "tickets": [
                    {
                        "ticket_id":    t.ticket_id,
                        "status":       t.initial_status,
                        "request_type": t.request_type_name,
                        "created_at":   t.received_at.isoformat() if t.received_at else None
                    }
                    for t in tickets
                ]
            })

        _log_tool_call(
            db, "get_user_tickets", True,
            request={"user_id": user_id},
            response=result.data,
            user_id=user_id,
            latency_ms=int((time.monotonic() - start) * 1000)
        )
        return result
    except Exception as e:
        logger.error(f"get_user_tickets error: {e}")
        _log_tool_call(db, "get_user_tickets", False, user_id=user_id,
                       error_message=str(e),
                       latency_ms=int((time.monotonic() - start) * 1000))
        return ToolResponse(success=False, error=str(e))
    finally:
        db.close()


# ---------------------------------------------------------------------------
# Tools 7–11 — Analytics (hit star schema, never staging)
# ---------------------------------------------------------------------------

@mcp.tool()
async def get_tickets_by_month() -> ToolResponse:
    """Returns ticket volume grouped by year and month."""
    db    = get_db()
    start = time.monotonic()
    try:
        result = ToolResponse(success=True, data={"monthly_volume": AnalyticsRepository(db).get_tickets_by_month()})
        _log_tool_call(db, "get_tickets_by_month", True, latency_ms=int((time.monotonic() - start) * 1000))
        return result
    except Exception as e:
        _log_tool_call(db, "get_tickets_by_month", False, error_message=str(e), latency_ms=int((time.monotonic() - start) * 1000))
        return ToolResponse(success=False, error=str(e))
    finally:
        db.close()


@mcp.tool()
async def get_tickets_by_type() -> ToolResponse:
    """Returns ticket volume grouped by request type and category."""
    db    = get_db()
    start = time.monotonic()
    try:
        result = ToolResponse(success=True, data={"by_type": AnalyticsRepository(db).get_tickets_by_type()})
        _log_tool_call(db, "get_tickets_by_type", True, latency_ms=int((time.monotonic() - start) * 1000))
        return result
    except Exception as e:
        _log_tool_call(db, "get_tickets_by_type", False, error_message=str(e), latency_ms=int((time.monotonic() - start) * 1000))
        return ToolResponse(success=False, error=str(e))
    finally:
        db.close()


@mcp.tool()
async def get_resolution_stats() -> ToolResponse:
    """Returns average and max resolution time per ticket type in hours."""
    db    = get_db()
    start = time.monotonic()
    try:
        result = ToolResponse(success=True, data={"resolution_stats": AnalyticsRepository(db).get_resolution_stats_by_type()})
        _log_tool_call(db, "get_resolution_stats", True, latency_ms=int((time.monotonic() - start) * 1000))
        return result
    except Exception as e:
        _log_tool_call(db, "get_resolution_stats", False, error_message=str(e), latency_ms=int((time.monotonic() - start) * 1000))
        return ToolResponse(success=False, error=str(e))
    finally:
        db.close()


@mcp.tool()
async def get_tickets_by_department() -> ToolResponse:
    """Returns ticket volume grouped by user department."""
    db    = get_db()
    start = time.monotonic()
    try:
        result = ToolResponse(success=True, data={"by_department": AnalyticsRepository(db).get_tickets_by_department()})
        _log_tool_call(db, "get_tickets_by_department", True, latency_ms=int((time.monotonic() - start) * 1000))
        return result
    except Exception as e:
        _log_tool_call(db, "get_tickets_by_department", False, error_message=str(e), latency_ms=int((time.monotonic() - start) * 1000))
        return ToolResponse(success=False, error=str(e))
    finally:
        db.close()


@mcp.tool()
async def get_backlog_summary() -> ToolResponse:
    """Returns open vs resolved breakdown — the current backlog."""
    db    = get_db()
    start = time.monotonic()
    try:
        result = ToolResponse(success=True, data={"backlog": AnalyticsRepository(db).get_open_vs_resolved()})
        _log_tool_call(db, "get_backlog_summary", True, latency_ms=int((time.monotonic() - start) * 1000))
        return result
    except Exception as e:
        _log_tool_call(db, "get_backlog_summary", False, error_message=str(e), latency_ms=int((time.monotonic() - start) * 1000))
        return ToolResponse(success=False, error=str(e))
    finally:
        db.close()
