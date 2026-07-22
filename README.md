# IT Support Agent — MCP + Jira + PostgreSQL

A conversational AI agent that automates IT support ticket creation and tracking.
Users talk to Claude naturally. Claude uses this app's tools to create Jira tickets,
track their status, and answer analytics questions — without any custom chat logic
written by hand.

---

## Table of Contents

1. [What This App Does](#what-this-app-does)
2. [High-Level Architecture](#high-level-architecture)
3. [How Claude and MCP Work Together](#how-claude-and-mcp-work-together)
4. [Project Structure](#project-structure)
5. [File by File Explanation](#file-by-file-explanation)
6. [Database Design — Full Reference](#database-design--full-reference)
7. [The ETL Pipeline](#the-etl-pipeline)
8. [Session Resumption — How It Works](#session-resumption--how-it-works)
9. [Jira Schema Cache — How It Works](#jira-schema-cache--how-it-works)
10. [Ticket Status Events — Why Append-Only](#ticket-status-events--why-append-only)
11. [Tool Call Logging — Observability](#tool-call-logging--observability)
12. [End to End Flows](#end-to-end-flows)
13. [Setup and Running](#setup-and-running)
14. [Environment Variables](#environment-variables)

---

## What This App Does

A user opens a chat with Claude and says something like:

> "Hi, my laptop screen is broken and I need IT help."

Claude figures out what the user needs, asks follow-up questions one at a time
to collect the required information, and creates a real Jira service ticket on
their behalf. If the user provides a value in the wrong format, Claude records
what failed so it can explain exactly what needs to be corrected — even if the
user drops off and comes back in a new session. When Jira updates the ticket
status, the app receives a webhook notification, logs the full status history,
and updates the analytics warehouse so reporting stays accurate.

---

## High-Level Architecture

```
┌──────────────────────────────────────────────────────────────────┐
│                          USER                                     │
│               "my laptop screen is broken"                        │
└───────────────────────────┬──────────────────────────────────────┘
                            │ talks to
                            ▼
┌──────────────────────────────────────────────────────────────────┐
│                         CLAUDE                                    │
│  Understands intent, asks questions, decides what to do.         │
│  Reads SYSTEM_PROMPT for strict rules on how to behave.          │
│  Holds conversation context in its own memory during a session.  │
└───────────────────────────┬──────────────────────────────────────┘
                            │ calls tools via MCP
                            ▼
┌──────────────────────────────────────────────────────────────────┐
│                     YOUR MCP SERVER                               │
│               (app/mcp/mcp_server.py)                             │
│                                                                   │
│  get_conversation_state()    save_conversation_state()            │
│  get_request_types()         create_ticket()                      │
│  get_required_fields()       get_user_tickets()                   │
│  get_tickets_by_month()      get_tickets_by_type()                │
│  get_resolution_stats()      get_tickets_by_department()          │
│  get_backlog_summary()                                            │
└──────────────┬────────────────────────────┬──────────────────────┘
               │                            │
               ▼                            ▼
┌─────────────────────┐        ┌────────────────────────────────┐
│     JIRA API        │        │         POSTGRESQL DB           │
│  (jira_service.py)  │        │                                 │
│                     │        │  OPERATIONAL                    │
│  get_request_types  │        │  ├── workflow_states            │
│  get_field_schema   │        │  ├── jira_schema_cache          │
│  create_ticket      │        │  ├── jira_webhook_dedupe        │
└─────────────────────┘        │  ├── ticket_status_events       │
                               │  └── tool_call_logs             │
                               │                                 │
                               │  STAGING                        │
                               │  └── staging_tickets            │
                               │                                 │
                               │  STAR SCHEMA (analytics)        │
                               │  ├── fact_tickets               │
                               │  ├── dim_user                   │
                               │  ├── dim_request_type           │
                               │  ├── dim_date                   │
                               │  └── dim_status                 │
                               └────────────────────────────────┘
                                              ▲
                               ┌──────────────┴──────────────┐
                               │       JIRA WEBHOOK           │
                               │  (app/api/endpoints.py)      │
                               │  POST /webhook/jira          │
                               │  Jira → your app             │
                               │  (status change events)      │
                               └─────────────────────────────┘
```

**Key point:** Claude never touches your database directly.
It only calls MCP tools. Those tools handle all DB reads and writes internally.
Claude's job is to think and decide. Your app's job is to act on those decisions safely.

---

## How Claude and MCP Work Together

### What is MCP?

**MCP (Model Context Protocol)** is a standard interface that lets Claude connect
to external tools. Instead of building a chatbot engine from scratch, you expose
a set of simple functions that Claude can call whenever it needs to take an action.
Claude discovers the tools automatically and decides when and how to use them.

Think of it like this:
- Claude is a very capable person who can think and reason
- Your MCP server is a toolbox Claude can reach into
- Each tool is a specific capability (look up a ticket, save progress, create a ticket)
- The system prompt is a rulebook Claude reads before starting work

### What you provide

- **Tools** with clear descriptions (in `mcp_server.py`)
- **A system prompt** that tells Claude the exact rules to follow
- **Tool implementations** that talk to Jira and PostgreSQL

### What Claude provides

- Understanding what the user wants
- Deciding which tools to call and in what order
- Asking the right follow-up questions
- Handling unexpected conversation paths gracefully
- Holding conversation context in its own memory during a live session

### The system prompt

The system prompt at the top of `mcp_server.py` is where all conversational rules live:

```
Rule 1: Always call get_conversation_state() first
Rule 2: Follow the exact field collection order
Rule 3: Never call create_ticket() with missing fields
Rule 4: Never invent or guess field values
Rule 5: Save invalid_fields when a user's input fails validation
Rule 6: On success=false, tell the user — do not retry
Rule 7: For status questions, call get_user_tickets()
Rule 8: For analytics questions, use the analytics tools
```

This replaces what a custom state machine would have done — but more flexibly,
because Claude handles edge cases and unexpected conversation paths naturally
without any extra code being written.

### Why Claude doesn't store everything

Claude holds conversation context (what was said, what fields were collected,
what was asked last) in its own session memory while a conversation is live.
Your database only needs to store what Claude **cannot re-derive** if its
session expires and a new session starts. This is a deliberate design decision
that keeps the database lean and purposeful. The exact logic for what gets
persisted and why is explained in the [Session Resumption](#session-resumption--how-it-works) section.

---

## Project Structure

```
support-agent/
├── main.py                              # App entry point
├── requirements.txt
├── .env.example
└── app/
    ├── api/
    │   └── endpoints.py                 # Jira webhook handler
    ├── etl/
    │   └── etl_pipeline.py              # Staging → star schema ETL
    ├── mcp/
    │   └── mcp_server.py                # MCP server + all 11 tools
    ├── models/
    │   ├── database.py                  # SQLAlchemy connection
    │   ├── schema.py                    # All DB table definitions
    │   └── schemas.py                   # Pydantic validation models
    ├── repositories/
    │   ├── analytics_repository.py      # Star schema query methods
    │   └── workflow_state.py            # All DB read/write classes
    └── services/
        └── jira_service.py              # Jira API integration
```

---

## File by File Explanation

### `app/models/database.py`

Sets up the PostgreSQL connection using **SQLAlchemy** — Python's most widely
used database library.

What each piece does:

```python
engine = create_engine(DATABASE_URL)
```
The engine is the connection to Postgres. Think of it as opening a phone line
to the database. It's created once when the app starts.

```python
SessionLocal = sessionmaker(autocommit=False, autoflush=False, bind=engine)
```
A session is a single conversation with the database. `SessionLocal` is a factory
that creates new sessions on demand — one per request, opened and closed cleanly.
`autocommit=False` means nothing is written permanently until you explicitly call
`db.commit()`. This gives you control over when changes are finalized.

```python
Base = declarative_base()
```
The parent class all table models inherit from. When you write
`class WorkflowState(Base)`, you're telling SQLAlchemy "this class represents
a database table."

```python
def get_db():
    db = SessionLocal()
    try:
        yield db
    finally:
        db.close()
```
A FastAPI dependency. When a route function needs a DB session, it declares
`db: Session = Depends(get_db)`. FastAPI calls this function, hands the session
to the route, and guarantees it's closed when the request finishes — even if
the request raises an error.

Nothing in this file changes based on business logic. It is purely infrastructure.

---

### `app/models/schema.py`

Defines every table in the database as a Python class. Divided into four layers.

#### Layer 1: Operational Tables

These handle live app behaviour. They are optimised for fast single-row reads
and writes, not aggregation queries.

---

**`WorkflowState`** — one row per conversation.

```python
conversation_id   = Column(String, primary_key=True)   # unique per session
user_id           = Column(String)                     # who the user is
current_intent    = Column(String)                     # e.g. "service_ticket"
request_type_id   = Column(String)                     # which Jira ticket type
fields_collected  = Column(JSONB)                      # what the user provided
invalid_fields    = Column(JSONB)                      # what the user tried that failed
stage             = Column(String)                     # "in_progress" or "done"
created_ticket_id = Column(String)                     # ticket ID once created
version           = Column(Integer)                    # for optimistic locking
expires_at        = Column(DateTime)                   # when session times out
```

`fields_collected` stores everything the user has successfully provided so far.
For example: `{"summary": "laptop screen broken", "urgency": "high"}`.
This is a `JSONB` column — PostgreSQL's binary JSON format, which is stored
efficiently and can be queried and indexed. Using JSONB instead of individual
columns means the table schema doesn't need to change every time Jira adds a
new ticket field.

`invalid_fields` stores values the user provided that were rejected — for example
if a date field received `"asap"` instead of a valid date format.
This is persisted specifically because Claude **cannot re-derive it on resume**.
When a new session starts, Claude can figure out what fields are still missing
by comparing the Jira schema against `fields_collected`, but it has no memory
of what a previous session already tried and failed. Without `invalid_fields`,
Claude on resume might confusingly ask for a field without knowing the user
already attempted it.

`version` enables **optimistic locking**. Every time a row is updated, `version`
increments by 1. Before writing, SQLAlchemy checks that the version in the
database still matches what was read. If another process updated the row in
between, the versions won't match and a `StaleDataError` is raised — preventing
one update from silently overwriting another. This is important because multiple
messages in quick succession could otherwise corrupt the conversation state.

`expires_at` is a plain timestamp. When code reads a workflow state row, it
checks whether `expires_at` is in the past. If it is, the session is treated
as timed out and the user starts fresh. Postgres never auto-deletes the row —
the application makes this decision based on the timestamp.

---

**`JiraSchemaCache`** — one row per Jira request type, storing the field schema.

```python
request_type_id   = Column(String, primary_key=True)  # Jira's ID e.g. "1"
request_type_name = Column(String)                    # human-readable name
schema            = Column(JSONB)                     # full field definitions
fetched_at        = Column(DateTime)                  # when last fetched
expires_at        = Column(DateTime)                  # when to consider stale
version_hash      = Column(String)                    # SHA-256 of schema content
```

Jira's field schemas almost never change — the fields required for "IT Help"
today are almost certainly the same as last month. Without this cache, every
conversation resume would call Jira's API to fetch the schema again, wasting
API credits and adding latency. With this cache:

- First time a request type is needed → fetch from Jira, store here, set `expires_at = now + 24h`
- Every subsequent time → read from this table instead, zero Jira API call
- After 24 hours → code treats the row as stale, fetches fresh, overwrites it

`expires_at` is a **TTL** — Time To Live. It is just a timestamp. Postgres never
deletes the row automatically. The application code checks the timestamp and
decides whether to trust the cached value or refresh it from Jira. This is
the same mechanism used for `WorkflowState.expires_at` — Postgres is used as
simple storage, and your code enforces the expiry logic.

`version_hash` stores a SHA-256 hash of the schema JSON. If Jira sends a
webhook saying a schema changed, you can compare the new hash against the stored
one to confirm the content actually changed before bothering to invalidate the
cache — avoiding unnecessary refreshes from false-positive webhook events.

---

**`JiraWebhookDedupe`** — one row per processed Jira webhook event.

```python
event_id    = Column(String, primary_key=True)  # unique per Jira event
received_at = Column(DateTime)
```

Jira sometimes sends the same webhook event twice — network retries, delivery
guarantees, etc. This table prevents double-processing. Before handling any
webhook, the app checks if the event ID already exists here. If it does, the
event is skipped. If not, it's inserted and processing continues.
This pattern is called **exactly-once processing** or **idempotent ingestion**.

---

**`TicketStatusEvent`** — one row per status change, append-only.

```python
id               = Column(Integer, primary_key=True, autoincrement=True)
ticket_id        = Column(String)        # e.g. "IT-456"
old_status       = Column(String)        # what the status was before
new_status       = Column(String)        # what it changed to
event_time       = Column(DateTime)      # when the change happened
webhook_event_id = Column(String, unique=True)  # dedupe at DB level too
raw_payload      = Column(JSONB)         # full Jira webhook body
```

Why this exists and why it's append-only is explained in detail in the
[Ticket Status Events](#ticket-status-events--why-append-only) section.
The short version: webhooks can arrive out of order, and an overwrite model
would store the wrong final state if that happens. An append-only log survives
out-of-order delivery correctly — current status is always the latest row by
`event_time`, not the last write.

`webhook_event_id` has a `UNIQUE` constraint. This means Postgres will reject
a duplicate insert at the database level, giving a second layer of deduplication
on top of the application-level check.

---

**`ToolCallLog`** — one row per MCP tool call Claude makes.

```python
id              = Column(Integer, primary_key=True, autoincrement=True)
conversation_id = Column(String)    # which conversation triggered this
user_id         = Column(String)    # which user
tool_name       = Column(String)    # e.g. "create_ticket"
request         = Column(JSONB)     # what Claude sent to the tool
response        = Column(JSONB)     # what the tool returned
success         = Column(Boolean)   # did it succeed?
error_message   = Column(String)    # if not, why?
latency_ms      = Column(Integer)   # how long it took in milliseconds
called_at       = Column(DateTime)  # when
```

Every tool call is logged regardless of whether it succeeded or failed.
When something goes wrong in production, this table lets you replay exactly
what Claude called, in what order, with what inputs, and what came back.
This is explained fully in the [Tool Call Logging](#tool-call-logging--observability) section.

---

#### Layer 2: Staging Table

**`StagingTicket`** — the raw landing zone for new tickets.

```python
id                = Column(Integer, primary_key=True, autoincrement=True)
ticket_id         = Column(String)    # Jira's ticket ID e.g. "IT-456"
user_id           = Column(String)
conversation_id   = Column(String)
request_type_id   = Column(String)
request_type_name = Column(String)
raw_fields        = Column(JSONB)     # everything the user submitted, unmodified
initial_status    = Column(String)    # "OPEN" at creation
received_at       = Column(DateTime)
is_processed      = Column(Boolean)   # has ETL picked this up yet?
processed_at      = Column(DateTime)  # when ETL processed it
etl_error         = Column(String)    # if ETL failed, the error message
```

Every ticket lands here first — immediately, with no transformation.
The ETL pipeline reads from here and loads clean data into the star schema.
The raw data is never modified. If the ETL pipeline has a bug and loads
bad data into `fact_tickets`, you can fix the bug and reprocess the original
staging rows — nothing is lost.

`is_processed` and `etl_error` are control columns for the pipeline:
- `is_processed=False` means the ETL hasn't picked this row up yet
- `is_processed=True` means it was successfully loaded into `fact_tickets`
- `etl_error` records why a row failed, so it can be investigated and retried

---

#### Layer 3 & 4: Star Schema (Dimensions + Fact Table)

The analytics layer. Explained in full in the [Database Design](#database-design--full-reference) section.

---

### `app/models/schemas.py`

Pydantic models — strict data contracts that validate everything Claude sends
to tools before it touches Jira or the database.

**Why validate Claude's input?**
Claude is treated like any external caller. Even though Claude is following
the system prompt, there's no guarantee it never sends a malformed request.
Pydantic validation catches bad input at the boundary before any damage can happen.

```python
class IntentEnum(str, Enum):
    SERVICE_TICKET = "service_ticket"
    TICKET_STATUS  = "ticket_status"
    INFORMATIONAL  = "informational"
    UNKNOWN        = "unknown"
```

An `Enum` is a fixed list of allowed string values. If Claude sends an intent
that isn't in this list, Pydantic raises a `ValidationError` before the code
runs. This prevents Claude from inventing arbitrary intent labels.

```python
class SaveStateInput(BaseModel):
    conversation_id:  str
    user_id:          str
    current_intent:   Optional[IntentEnum] = None
    request_type_id:  Optional[str]        = None
    fields_collected: Dict[str, Any]       = Field(default_factory=dict)
    invalid_fields:   Dict[str, Any]       = Field(default_factory=dict)
    stage:            StageEnum            = StageEnum.IN_PROGRESS
```

`Optional[X] = None` means the field is not required. Claude can send a
partial update and only the provided fields will be applied — existing DB
values are preserved. The `invalid_fields` dict is the validated contract
for Claude to report that a user provided a bad value for a field.

```python
class CreateTicketInput(BaseModel):
    ...
    @validator('fields')
    def fields_must_not_be_empty(cls, v):
        if not v:
            raise ValueError("Cannot create a ticket with empty fields.")
        return v
```

The `@validator` decorator runs custom validation logic on a specific field.
This one ensures `fields` is never an empty dict — a Pydantic-level guard
that runs before the code-level guard inside `create_ticket()` in `mcp_server.py`.
Two independent layers of protection for the most critical operation.

```python
class ToolResponse(BaseModel):
    success: bool
    data:    Optional[Any] = None
    error:   Optional[str] = None
```

Every single tool returns this same shape. `success=True` means proceed normally.
`success=False` means read the `error` field and tell the user what went wrong.
The system prompt explicitly instructs Claude to never auto-retry on `success=False`.
This consistent shape means Claude always knows how to interpret a tool response.

---

### `app/services/jira_service.py`

The only file that knows how to talk to Jira's API. Everything else in the app
treats Jira as a black box — they call methods on `JiraService` and get back
plain Python dicts. This isolation means if Jira's API changes, only this file
needs updating.

**Three methods:**

`get_request_types()` — fetches available ticket categories (IT Help, Access Request, etc).

`get_request_type_schema(request_type_id)` — fetches the field definitions for a
specific ticket type. Returns a dict like:
```python
{
  "summary":     {"name": "Summary",     "type": "string", "required": True},
  "description": {"name": "Description", "type": "string", "required": False}
}
```
This is what `JiraSchemaCache` stores. Every field Claude collects from the user
is validated against this schema before the ticket is created.

`create_ticket(request_type_id, fields, user_id)` — submits the completed ticket
to Jira and returns the ticket ID (e.g. `"IT-456"`).

**MOCK_MODE:**
All three methods check the `MOCK_MODE` environment variable. When `MOCK_MODE=true`,
no real Jira calls are made — fake data is returned instead. This lets you run and
test the entire app locally without Jira credentials.

---

### `app/repositories/workflow_state.py`

Six repository classes that handle all direct database reads and writes.
Claude never calls this file. It calls MCP tools, and the tools call these
repositories internally.

**What is a repository?**
A repository is a class that wraps all database operations for a specific table
or group of related tables. It keeps SQL logic out of the tool layer so each
layer has a single responsibility.

---

**`WorkflowStateRepository`**

`get_state(conversation_id)` — simple SELECT by primary key.

`create_state(conversation_id, user_id)` — inserts a blank row with `stage="in_progress"`.

`update_state(state, updates)` — the most important method.
```python
# Merges fields_collected rather than replacing it
current = dict(state.fields_collected or {})
current.update(fields_update)
state.fields_collected = current
```
Claude only sends the fields that changed in each call. The repository merges
new values into the existing dict so previously collected fields are never
accidentally wiped. The same merge logic applies to `invalid_fields`. Both are
merged separately — a valid field being added never affects the invalid fields record.

The `StaleDataError` catch handles optimistic locking conflicts:
```python
except StaleDataError:
    self.db.rollback()
    raise HTTPException(status_code=409, detail="Concurrent update conflict. Please retry.")
```
If two tool calls try to update the same row simultaneously, SQLAlchemy detects
the version mismatch, rolls back the conflicting write, and returns HTTP 409.
The caller can safely retry.

`is_expired(state)` — checks `expires_at` against the current time.

---

**`StagingTicketRepository`**

Writes raw ticket records to `staging_tickets` immediately on creation.
No transformation. No Jira schema comparison. Just land the data quickly.
The ETL pipeline does the transformation work separately.

---

**`WebhookDedupeRepository`**

`is_duplicate(event_id)` — atomic check-and-insert:
1. Query for the event ID — if it exists, return `True` (duplicate, skip it)
2. If it doesn't exist, insert it and return `False` (not seen before, process it)
Both steps happen in the same DB transaction to prevent race conditions.

---

**`TicketStatusEventRepository`**

`record_status_change(ticket_id, new_status, old_status, webhook_event_id, raw_payload)`
Inserts a new row in the append-only event log. Checks for duplicate
`webhook_event_id` at the application level before attempting the insert.
The DB-level `UNIQUE` constraint on `webhook_event_id` provides a second layer.

`get_history(ticket_id)` — returns all status events for a ticket, oldest first.
Useful for audit trail and "how long was this ticket open?" analytics.

`get_latest_status(ticket_id)` — returns the `new_status` from the most recent
event row, ordered by `event_time DESC`. This is more reliable than reading a
single stored status field because it's derived from the ordered event log —
immune to out-of-order webhook delivery.

---

**`ToolCallLogRepository`**

`log(tool_name, success, request, response, conversation_id, user_id, error_message, latency_ms)`
Writes one structured row per tool call. Errors in logging are caught and
swallowed — logging failure must never break the tool itself.

---

**`JiraSchemaCacheRepository`**

`get(request_type_id)` — checks if a valid (non-expired) cache row exists.
Returns the cached schema dict, or `None` if cache miss or expired.

`set(request_type_id, request_type_name, schema)` — writes or overwrites a
cache row. Computes SHA-256 hash of the schema for change detection. Sets
`expires_at = now + 24 hours`.

`invalidate(request_type_id)` — sets `expires_at = now()` to force a refresh
on the next read. Called when Jira signals a schema change via webhook.

---

### `app/repositories/analytics_repository.py`

All analytics queries against the star schema. Never touches staging or
operational tables — these queries always go through `fact_tickets` joined
to dimension tables.

Each method includes the equivalent raw SQL as a comment:

```python
def get_tickets_by_month(self) -> list[dict]:
    """
    SQL equivalent:
        SELECT d.year, d.month_name, COUNT(*) as ticket_count
        FROM fact_tickets f
        JOIN dim_date d ON f.date_key = d.date_key
        GROUP BY d.year, d.month_name, d.month
        ORDER BY d.year, d.month
    """
```

**Six query methods:**

- `get_tickets_by_month()` — ticket volume over time. Answers: *"how busy were we each month?"*
- `get_tickets_by_type()` — volume by category. Answers: *"what are the most common issues?"*
- `get_resolution_stats_by_type()` — avg and max resolution hours per type. Answers: *"which issues take longest?"*
- `get_tickets_by_department()` — volume by user department. Answers: *"which team raises the most tickets?"*
- `get_open_vs_resolved()` — current backlog count. Answers: *"how much work is outstanding?"*
- `get_weekend_vs_weekday()` — submission pattern split. Answers: *"do users submit outside business hours?"*

---

### `app/etl/etl_pipeline.py`

The Extract, Transform, Load pipeline. Reads raw staging records and loads them
into the clean star schema. Explained in full in the [ETL Pipeline](#the-etl-pipeline) section.

---

### `app/mcp/mcp_server.py`

The heart of the application. Defines the MCP server, the system prompt,
and all 11 tools Claude can call.

**`_get_schema_with_cache(db, request_type_id)`** — internal helper used by
`get_required_fields()` and `create_ticket()`. Always checks `JiraSchemaCache`
first. Only calls Jira's API if the cache misses or is expired. After fetching
from Jira, writes the result to cache for future use. This helper means
schema fetching is always one function call away regardless of whether it
comes from cache or Jira — the caller doesn't need to know or care.

**`_log_tool_call(...)`** — internal helper called at the end of every tool.
Writes a row to `tool_call_logs` with the tool name, inputs, outputs, latency,
and success status. Wrapped in try/except so that a logging failure never
crashes the tool itself.

**Tool 1 — `get_conversation_state(conversation_id, user_id)`**
Always called first. Returns one of four statuses:
- `new_conversation` — no prior session, creates a blank DB row
- `in_progress` — resume with saved `fields_collected` and `invalid_fields`
- `done` — ticket already created, returns the ticket ID
- `expired` — session timed out, start fresh

On `in_progress`, Claude receives both `fields_collected` (what to continue from)
and `invalid_fields` (what to avoid or correct). This gives Claude full context
to resume a session exactly as if it had never ended.

**Tool 2 — `get_request_types()`**
Returns Jira's ticket categories. Claude picks the best match for the user's request.

**Tool 3 — `get_required_fields(request_type_id)`**
Returns field schema from `JiraSchemaCache` if valid, otherwise fetches from Jira
and populates the cache. Claude uses this to know exactly what to ask before
calling `create_ticket()`.

**Tool 4 — `save_conversation_state(SaveStateInput)`**
Saves progress after each user message. Fields are merged, not replaced.
Claude sends `invalid_fields` here when a user provides a value in the wrong
format — for example `{"start_date": "asap"}` when a date was required.

**Tool 5 — `create_ticket(CreateTicketInput)`**
The most critical tool. Three layers of protection:
1. Pydantic rejects empty `fields` or blank `request_type_id` at input
2. Code guard fetches schema and checks every required field is present
3. If both pass, calls Jira, writes to staging, triggers ETL, marks session done
Returns `success=False` with a specific error message if any layer fails.

**Tool 6 — `get_user_tickets(user_id)`**
Queries `staging_tickets` for a user's ticket history. Claude reports
status from here when a user asks about their tickets.

**Tools 7-11 — Analytics tools**
Each calls one method on `AnalyticsRepository` and returns structured data
Claude can summarise for the user or an administrator:
- `get_tickets_by_month()`
- `get_tickets_by_type()`
- `get_resolution_stats()`
- `get_tickets_by_department()`
- `get_backlog_summary()`

---

### `app/api/endpoints.py`

The only HTTP endpoint in the app. Claude handles chat directly via MCP —
there is no `/chat/message` route.

**`POST /webhook/jira`** receives status-change notifications from Jira:

1. **Deduplicate** — check `jira_webhook_dedupe`. If event already seen, return `skipped_duplicate`.
2. **Extract status** — parse `issue.fields.status.name` from Jira's payload. Also extract
   `old_status` from `changelog.items` if Jira provides it.
3. **Record status event** — call `TicketStatusEventRepository.record_status_change()`.
   This inserts a row in the append-only event log regardless of what the status is.
4. **If resolved** — call `update_resolution_time()` to compute `resolution_hours`.
5. **ETL sweep** — call `run_etl()` to process any unprocessed staging rows.

---

### `main.py`

Application entry point.

```python
Base.metadata.create_all(bind=engine)
```
Creates all DB tables on startup based on the SQLAlchemy models in `schema.py`.
In production, use **Alembic migrations** instead — `create_all` doesn't handle
schema changes after initial creation.

```python
app.mount("/mcp", mcp_app)
```
Mounts the MCP server at `/mcp`. Claude connects here to discover and call tools.

---

## Database Design — Full Reference

### Why two separate layers?

The app uses two distinct database layers that serve completely different purposes.

**Operational layer** (`workflow_states`, `jira_schema_cache`, `jira_webhook_dedupe`,
`ticket_status_events`, `tool_call_logs`):
Designed for speed and correctness in live operations. Optimised for single-row
reads and writes by a known key — conversation ID, event ID, request type ID.
These tables are never aggregated across millions of rows.

**Analytics layer** (`staging_tickets` → star schema):
Designed for aggregation queries across all historical data. The star schema
separates descriptive attributes into dimension tables so the fact table stays
lean and joins stay fast. These tables are never written to during live chat —
only the ETL pipeline touches them.

---

### Star Schema

```
              ┌─────────────────┐
              │   dim_user      │
              │  user_key (PK)  │
              │  user_id        │
              │  department     │
              │  location       │
              └───────┬─────────┘
                      │
┌──────────────┐      │      ┌──────────────────────┐
│   dim_date   │      │      │   dim_request_type   │
│ date_key(PK) │      │      │ request_type_key(PK) │
│ full_date    │      ▼      │ request_type_id      │
│ day          ├─►fact_tickets◄─┤ request_type_name    │
│ month        │ ticket_key(PK) │ category             │
│ month_name   │ ticket_id    └──────────────────────┘
│ quarter      │ user_key(FK)
│ year         │ request_type_key(FK)  ┌──────────────┐
│ is_weekend   │ date_key(FK)          │  dim_status  │
│ week_number  │ status_key(FK)───────►│ status_key   │
└──────────────┘ conversation_id       │ status_code  │
                 staging_id(FK)        │ status_label │
                 resolution_hours      │ is_resolved  │
                                       └──────────────┘
```

**`dim_user`** — one row per unique user. `department` and `location` default
to `"Unknown"` at creation and can be enriched from an HR/identity system.

**`dim_request_type`** — one row per Jira ticket category. `category` is inferred
from the name using keyword matching (Hardware, Software, Access, Network, General).

**`dim_date`** — one row per calendar date, pre-populated with attributes:
`day`, `month`, `month_name`, `quarter`, `year`, `is_weekend`, `week_number`.
Pre-computing these once means analytics queries never need to call date functions
like `DATE_TRUNC` or `EXTRACT` on millions of rows at query time. A query like
"tickets per quarter" becomes a simple `GROUP BY dim_date.quarter` instead of
a slow computed expression.

**`dim_status`** — one row per possible ticket status. `is_resolved=True` marks
terminal statuses. Adding a new Jira status requires inserting one row here —
no fact table changes needed.

**`fact_tickets`** — one row per ticket. Contains only integer foreign keys
to the four dimension tables plus measurable numbers (`resolution_hours`).
All descriptive text lives in dimensions and is never repeated in this table.

**Why surrogate integer keys?**
Dimension rows use auto-incrementing integer primary keys (`user_key`, `date_key`, etc.)
instead of the original string IDs from Jira. Integer comparisons in JOIN conditions
are significantly faster than string comparisons at scale. They also insulate the
analytics layer from upstream changes — if Jira renames a user ID or request type,
only the dimension row is updated. The fact table's integer keys point to the same
row and continue working without any changes.

---

### Full Table Reference

| Table | Layer | Rows | Purpose |
|---|---|---|---|
| `workflow_states` | Operational | 1 per conversation | Session state for resume |
| `jira_schema_cache` | Operational | 1 per request type | Caches Jira field schemas |
| `jira_webhook_dedupe` | Operational | 1 per event | Prevents duplicate processing |
| `ticket_status_events` | Operational | 1 per status change | Append-only status history |
| `tool_call_logs` | Operational | 1 per tool call | Full audit log |
| `staging_tickets` | Staging | 1 per ticket | Raw landing zone |
| `fact_tickets` | Star schema | 1 per ticket | Analytics central table |
| `dim_user` | Star schema | 1 per user | User dimension |
| `dim_request_type` | Star schema | 1 per ticket type | Category dimension |
| `dim_date` | Star schema | 1 per calendar date | Date dimension |
| `dim_status` | Star schema | 1 per status | Status dimension |

---

## The ETL Pipeline

**ETL** stands for Extract, Transform, Load. The pipeline reads raw records from
`staging_tickets`, transforms them into clean dimensional data, and loads them
into the star schema.

### Why separate staging from the star schema?

Ticket creation needs to be fast — the user is waiting for a response.
If transformation and dimension resolution were done inline, a slow Jira lookup
or a failed dimension insert could delay the user's confirmation message.

By writing raw data to staging first ("land it fast"), the ticket creation flow
stays simple and fast. The ETL pipeline handles the complex transformation work
asynchronously afterwards. If the ETL has a bug and produces bad data in
`fact_tickets`, you can fix the bug and reprocess the original staging rows —
the raw data is always safe and unchanged.

### The flow

```
Step 1 — EXTRACT
  Read all rows from staging_tickets WHERE is_processed = False
  Ordered by received_at ASC (oldest first)

Step 2 — TRANSFORM (per row)
  For each staging row:
  ├── get_or_create_user(user_id)           → user_key (integer)
  ├── get_or_create_request_type(type_id)   → request_type_key (integer)
  ├── get_or_create_date(received_at)       → date_key (integer)
  └── get_or_create_status(initial_status)  → status_key (integer)

Step 3 — LOAD
  INSERT INTO fact_tickets with the four integer keys
  UPDATE staging row: is_processed=True, processed_at=now()

Step 4 — ERROR HANDLING
  Each row in its own try/except
  If a row fails: write error to staging.etl_error, continue next row
  One bad row never stops the batch
```

### Dimension get-or-create (Slowly Changing Dimensions)

Each dimension helper follows the same pattern:

```python
def get_or_create_user(db, user_id):
    user = db.query(DimUser).filter(DimUser.user_id == user_id).first()
    if user:
        return user.user_key          # already exists, return its key
    new_user = DimUser(user_id=user_id, department="Unknown", location="Unknown")
    db.add(new_user)
    db.flush()                        # get the generated key without committing yet
    return new_user.user_key          # return the new key
```

This is called a **Slowly Changing Dimension** — the dimension table grows over
time as new users, request types, statuses, and dates appear. You never need to
pre-populate these tables. They build themselves naturally as tickets are created.

`db.flush()` sends the INSERT to Postgres within the current transaction but
doesn't commit it yet. This is important — it makes the auto-generated integer
key available in Python immediately (needed for the fact row), while keeping
everything in the same transaction so that if the load step fails, the
dimension insert is rolled back too. Nothing is partially written.

### Idempotency check

Before inserting a fact row, the ETL checks:
```python
existing = db.query(FactTicket).filter(FactTicket.ticket_id == row.ticket_id).first()
if existing:
    row.is_processed = True
    db.commit()
    return  # already loaded, skip insert
```

This makes the pipeline **idempotent** — it's safe to run the same staging row
through the pipeline more than once. If the app crashes after loading the fact
row but before marking `is_processed=True`, the next ETL run will find the row
again but skip the insert instead of creating a duplicate.

### Resolution time (asynchronous)

`update_resolution_time(db, ticket_id, resolved_at)` is called separately from
the main ETL run — it's triggered by the Jira webhook when a ticket is resolved.

```python
delta = resolved_at - created_at
fact_row.resolution_hours = max(0, int(delta.total_seconds() / 3600))
```

`resolution_hours` stays `NULL` in `fact_tickets` until this is called.
Analytics queries that filter `WHERE resolution_hours IS NOT NULL` naturally
exclude unresolved tickets from resolution time statistics.

---

## Session Resumption — How It Works

When a user drops off mid-conversation and comes back later, Claude starts a
new session with no memory of what happened before. The design of `workflow_states`
was carefully considered to store exactly what's needed for a clean resume —
no more, no less.

### What Claude can re-derive on its own

When resuming, Claude calls `get_conversation_state()`, which returns `fields_collected`,
`invalid_fields`, and `request_type_id`. Claude also calls `get_required_fields()`,
which returns the full schema from `JiraSchemaCache` at zero Jira API cost.

With these two pieces, Claude can compute:

- **What fields are still missing** → fields in the schema not yet in `fields_collected`
- **What to ask next** → the first field in the schema that's still missing
- **What was invalid** → whatever is in `invalid_fields`

Because Claude re-derives missing fields on every resume, there's no need to
store `missing_fields` or `last_question_key` in the database. Storing them would
be redundant — they'd be recomputed to the same values anyway.

### What Claude cannot re-derive

`invalid_fields` is the only state that cannot be reconstructed. Here's why:

```
Session 1:
  User asked for start_date.
  User typed "asap".
  Claude validated against schema — expected a date format.
  Claude saved invalid_fields = {"start_date": "asap"}
  Claude asked user to correct it.
  User dropped off.

Session 2 (new session, Claude has no memory):
  Claude resumes, reads fields_collected.
  start_date is NOT in fields_collected (because "asap" was invalid, never saved there).
  
  Without invalid_fields:
    Claude re-derives "start_date is missing" and asks for it normally.
    But it has no idea the user already tried "asap" and was told it's wrong.
    The user sees the same question with no explanation of what went wrong.

  With invalid_fields = {"start_date": "asap"}:
    Claude sees that start_date was attempted with value "asap".
    Claude can say: "Last time you entered 'asap' for the start date,
    which isn't a valid format. Could you provide it as YYYY-MM-DD?"
    Much better user experience. No confusion.
```

This is the precise reason `invalid_fields` is persisted and nothing else.

---

## Jira Schema Cache — How It Works

### The problem

`get_required_fields()` is called multiple times per conversation — once when
the ticket type is first selected, and again every time the conversation is
resumed (to re-derive which fields are still missing). If each call fetched
from Jira directly, a high-volume deployment would generate a large number of
identical API calls for data that almost never changes.

### How the cache solves it

`JiraSchemaCache` stores one row per Jira request type ID. The fetch flow is:

```
Claude calls get_required_fields("1")
               ↓
    JiraSchemaCacheRepository.get("1")
               ↓
    ┌──────────┴──────────┐
  Row exists?          No row
  expires_at future?      │
    │          │          │
   YES        NO         NO
    │          └────┬─────┘
    │           Cache miss/expired
    │               │
  Return         Call Jira API
  cached         Store result in cache
  schema         Return schema
```

The row is never deleted. When the TTL expires, the next call simply overwrites
the row with fresh data and a new `expires_at`. The TTL is 24 hours by default
(configurable in `workflow_state.py`).

### Webhook-based invalidation

If Jira is configured to send a webhook when a request type changes:

```
POST /webhook/jira (with schema-change event)
    ↓
JiraSchemaCacheRepository.invalidate("1")
    ↓
Sets expires_at = now() for request_type_id="1"
    ↓
Next call to get_required_fields("1") misses cache
    ↓
Fetches fresh schema from Jira, stores in cache
```

`version_hash` allows additional verification — the handler can compare the
SHA-256 hash of the incoming schema against the stored hash to confirm the
content actually changed before invalidating.

---

## Ticket Status Events — Why Append-Only

### The problem with overwriting

A naive approach to tracking ticket status would be to store one status
field per ticket and overwrite it on every webhook:

```
fact_tickets.status = "In Progress"   ← webhook 1 arrives
fact_tickets.status = "Resolved"      ← webhook 2 arrives
```

This appears to work — until webhooks arrive out of order:

```
Jira sends "Resolved"   at 10:00 (delayed by network, arrives at 10:05)
Jira sends "In Progress" at 10:01 (arrives at 10:02)

Your app processes them in arrival order:
  10:02 → overwrites status to "In Progress"
  10:05 → overwrites status to "Resolved"

Result: correct by luck

But what if:
  10:05 → overwrites status to "Resolved"
  10:06 → delayed "In Progress" arrives
  10:06 → overwrites status to "In Progress"

Result: ticket shows "In Progress" permanently, even though it was resolved.
```

### How append-only solves it

`ticket_status_events` stores every webhook event as a new row — nothing is
ever overwritten. Current status is always derived from the event with the
latest `event_time`, not the last row inserted:

```sql
SELECT new_status
FROM ticket_status_events
WHERE ticket_id = 'IT-456'
ORDER BY event_time DESC
LIMIT 1
```

Out-of-order arrival doesn't matter — `event_time` is set by Jira (when the change
happened), not by your server (when it arrived). The latest event by Jira time
is always the correct current status.

Duplicate events are blocked at two levels:
1. `WebhookDedupeRepository.is_duplicate()` at the application level
2. `UNIQUE` constraint on `ticket_status_events.webhook_event_id` at the DB level

The full event log also enables audit questions: "what happened to IT-456
and in what order?" and time-in-status analytics: "how long did this ticket
spend in each status before resolution?"

---

## Tool Call Logging — Observability

### Why log every tool call?

In development, `print()` and log files are enough. In production, they're not —
logs aren't queryable, they don't survive restarts, and they're hard to correlate
across a long conversation.

`tool_call_logs` stores every MCP tool call Claude makes as a structured database
row. This provides:

**Incident investigation** — when something goes wrong, you can run:
```sql
SELECT tool_name, request, response, error_message, called_at
FROM tool_call_logs
WHERE conversation_id = 'conv-abc123'
ORDER BY called_at ASC
```
And see every action Claude took, in order, with full inputs and outputs.

**Performance monitoring** — identify slow tools:
```sql
SELECT tool_name, AVG(latency_ms), MAX(latency_ms), COUNT(*)
FROM tool_call_logs
GROUP BY tool_name
ORDER BY AVG(latency_ms) DESC
```

**Reliability tracking** — failure rates per tool:
```sql
SELECT tool_name,
       COUNT(*) FILTER (WHERE success = false) AS failures,
       COUNT(*) AS total,
       ROUND(100.0 * COUNT(*) FILTER (WHERE success = false) / COUNT(*), 1) AS failure_pct
FROM tool_call_logs
GROUP BY tool_name
```

**Usage analytics** — which tools are most frequently called, and by whom.

### Implementation

Every tool calls `_log_tool_call()` at its end — whether it succeeded or failed:

```python
start = time.monotonic()
try:
    # ... tool logic ...
    _log_tool_call(db, "create_ticket", True,
                   request=input.model_dump(),
                   response={"ticket_id": ticket_id},
                   latency_ms=int((time.monotonic() - start) * 1000))
except Exception as e:
    _log_tool_call(db, "create_ticket", False,
                   error_message=str(e),
                   latency_ms=int((time.monotonic() - start) * 1000))
```

`time.monotonic()` is used for latency measurement instead of `datetime.now()`
because it's not affected by system clock changes — it counts elapsed time
from a fixed starting point, giving accurate duration measurements.

Logging errors are caught and swallowed inside `_log_tool_call()`. A failure
to write a log row must never crash the tool itself — the actual work takes
priority over recording it.

---

## End to End Flows

### Flow 1: New user creates a ticket

```
User: "Hi, my laptop screen is broken"
  │
  ▼
Claude calls get_conversation_state("conv-001", "sarah")
  ← No saved state found
  ← Creates blank workflow_states row
  → Returns {status: "new_conversation"}
  │
  ▼
Claude calls get_request_types()
  ← [{id:"1", name:"IT Help"}, {id:"2", name:"Access Request"}]
  │
  ▼
Claude thinks: "IT Help matches best"
Claude calls get_required_fields("1")
  ← Checks JiraSchemaCache → miss (first time)
  ← Calls Jira API, stores in cache
  ← Returns {summary: {required:true}, description: {required:false}}
  │
  ▼
Claude thinks: "User already gave a summary in their first message."
Claude calls save_conversation_state(
    fields_collected={"summary": "laptop screen is broken"},
    request_type_id="1", stage="in_progress"
)
  │
  ▼
Claude: "Just to confirm — I'll create an IT Help ticket:
         Summary: 'laptop screen is broken'. Shall I go ahead?"

User: "Yes"
  │
  ▼
Claude calls create_ticket(
    request_type_id="1", user_id="sarah",
    conversation_id="conv-001",
    fields={"summary": "laptop screen is broken"}
)
  ← Code guard: checks schema from cache, summary present ✓
  ← Jira creates ticket → returns "IT-456"
  ← staging_tickets row inserted (is_processed=False)
  ← ETL runs → fact_tickets row inserted, staging marked processed
  ← workflow_states updated: stage="done", created_ticket_id="IT-456"
  │
  ▼
Claude: "Done! Your ticket IT-456 has been created."
```

---

### Flow 2: User drops off mid-conversation and resumes

```
User started creating a ticket but dropped off after providing summary.
workflow_states has:
  fields_collected = {"summary": "keyboard not working"}
  invalid_fields   = {}
  request_type_id  = "1"
  stage            = "in_progress"

User comes back in a new chat (same conversation_id).
  │
  ▼
Claude calls get_conversation_state("conv-001", "sarah")
  → Returns {
      status: "in_progress",
      fields_collected: {"summary": "keyboard not working"},
      invalid_fields: {},
      request_type_id: "1"
    }
  │
  ▼
Claude calls get_required_fields("1")
  ← Checks JiraSchemaCache → HIT (already cached from before)
  ← Returns {summary: {required:true}, description: {required:false}}
  │
  ▼
Claude compares: required fields vs fields_collected
  summary ✓ already collected
  description ✗ not required, skip

  → All required fields present. Claude can confirm and create.

Claude: "Welcome back! I was helping you create an IT Help ticket.
         Summary: 'keyboard not working'. Ready to submit?"
```

---

### Flow 3: User provides an invalid field value

```
User is creating an HR ticket. One field requires a date in YYYY-MM-DD format.

Claude: "What is the start date for your request?"
User: "asap"
  │
  ▼
Claude sees "asap" is not a valid date format.
Claude calls save_conversation_state(
    invalid_fields={"start_date": "asap"}   ← records the failure
)

Claude: "That doesn't look like a valid date. Could you provide
         the start date in YYYY-MM-DD format, e.g. 2025-04-01?"

User drops off.

[New session]
  │
  ▼
Claude calls get_conversation_state()
  → Returns {
      status: "in_progress",
      fields_collected: {},   ← "asap" was never saved here (it was invalid)
      invalid_fields: {"start_date": "asap"}  ← but this was saved
    }
  │
  ▼
Claude: "Welcome back! I was helping with your request.
         I see you previously entered 'asap' for the start date,
         which isn't a valid format. Could you provide it as YYYY-MM-DD?"
```

---

### Flow 4: Jira resolves a ticket (webhook)

```
IT team resolves IT-456 in Jira
  │
  ▼
Jira sends POST /webhook/jira
  body: {
    webhookEvent: "jira:issue_updated",
    issue: { key: "IT-456", fields: { status: { name: "Resolved" } } },
    changelog: { items: [{ field: "status", fromString: "In Progress", toString: "Resolved" }] }
  }
  │
  ▼
endpoints.py receives it:
  1. WebhookDedupeRepository.is_duplicate(event_id) → False (not seen before)
     → Inserts event_id into jira_webhook_dedupe

  2. Extracts: issue_key="IT-456", new_status="Resolved", old_status="In Progress"

  3. TicketStatusEventRepository.record_status_change(
         ticket_id="IT-456",
         old_status="In Progress",
         new_status="Resolved",
         webhook_event_id=event_id,
         raw_payload=full_body
     )
     → Inserts row into ticket_status_events

  4. "Resolved" is in resolved_statuses set → calls update_resolution_time("IT-456", now)
     → fact_tickets.resolution_hours = 18 (hours since created_at)
     → fact_tickets.status_key → RESOLVED dimension row

  5. run_etl(db) → picks up any other unprocessed staging rows
  │
  ▼
Return: {"status": "processed", "ticket": "IT-456", "new_status": "Resolved"}
```

---

### Flow 5: Admin asks an analytics question

```
Admin: "Which department raises the most tickets?"
  │
  ▼
Claude calls get_tickets_by_department()
  → AnalyticsRepository.get_tickets_by_department()
  → Runs:
      SELECT u.department, COUNT(*) as ticket_count
      FROM fact_tickets f
      JOIN dim_user u ON f.user_key = u.user_key
      GROUP BY u.department
      ORDER BY ticket_count DESC

  → Returns [
      {"department": "Engineering", "ticket_count": 142},
      {"department": "Finance",     "ticket_count": 87},
      {"department": "Unknown",     "ticket_count": 34}
    ]
  │
  ▼
Claude: "Engineering raises the most tickets at 142, followed by
         Finance at 87. 34 tickets came from users whose department
         wasn't recorded at the time of submission."
```

---

## Setup and Running

### Prerequisites

- Python 3.11+
- PostgreSQL running locally or via Docker
- A Jira Service Desk account (or use `MOCK_MODE=true` for local development without Jira)

### Install dependencies

```bash
pip install -r requirements.txt
```

### Set up environment variables

```bash
cp .env.example .env
# Edit .env with your values — see Environment Variables section below
```

### Run the app

```bash
uvicorn main:app --reload
```

The app starts on `http://localhost:8000`.

Available endpoints:
- MCP tools: `http://localhost:8000/mcp`
- Jira webhook: `POST http://localhost:8000/webhook/jira`
- Health check: `GET http://localhost:8000/health`

### Connect Claude to your MCP server

In your Claude MCP configuration, point Claude at:
```
http://localhost:8000/mcp
```
Claude will automatically discover all 11 tools and their descriptions.

### Run with Docker (PostgreSQL)

```bash
docker run --name support-agent-db \
  -e POSTGRES_PASSWORD=postgres \
  -e POSTGRES_DB=support_agent \
  -p 5432:5432 \
  -d postgres:15
```

Then set `DATABASE_URL=postgresql://postgres:postgres@localhost:5432/support_agent` in `.env`.

---

## Environment Variables

| Variable | Required | Default | Description |
|---|---|---|---|
| `DATABASE_URL` | Yes | `postgresql://postgres:postgres@localhost:5432/support_agent` | PostgreSQL connection string |
| `MOCK_MODE` | No | `true` | Set to `false` to use real Jira API |
| `JIRA_DOMAIN` | If not mock | — | Your Jira domain e.g. `yourco.atlassian.net` |
| `JIRA_EMAIL` | If not mock | — | Jira account email for API auth |
| `JIRA_API_TOKEN` | If not mock | — | Jira API token (generate in Atlassian account settings) |
| `JIRA_SERVICEDESK_ID` | If not mock | `1` | Your Jira Service Desk project ID |

When `MOCK_MODE=true`, `jira_service.py` returns hardcoded fake data so you can
run and test the full app without any Jira account. Two mock request types are
returned (`IT Help` with id `"1"`, `Access Request` with id `"2"`) and any
created ticket gets a random ID like `MOCK-A3B9C12D`.
