from pydantic import BaseModel, Field, validator
from typing import Dict, Any, Optional
from enum import Enum


# ---------------------------------------------------------------------------
# Enums — fixed allowed values Claude must use. If Claude sends anything
# outside these values, Pydantic rejects it before it touches the DB or Jira.
# ---------------------------------------------------------------------------

class IntentEnum(str, Enum):
    SERVICE_TICKET = "service_ticket"
    TICKET_STATUS  = "ticket_status"
    INFORMATIONAL  = "informational"
    UNKNOWN        = "unknown"

class StageEnum(str, Enum):
    IN_PROGRESS = "in_progress"   # conversation is active / resumable
    DONE        = "done"          # ticket was created, conversation complete
    EXPIRED     = "expired"       # session timed out


# ---------------------------------------------------------------------------
# Tool Inputs — strict contracts for what Claude must send to each tool.
# Claude is treated like any external caller: we validate everything it sends.
# ---------------------------------------------------------------------------

class SaveStateInput(BaseModel):
    conversation_id:  str
    user_id:          str
    current_intent:   Optional[IntentEnum]  = None
    request_type_id:  Optional[str]         = None
    fields_collected: Dict[str, Any]        = Field(default_factory=dict)
    invalid_fields:   Dict[str, Any]        = Field(default_factory=dict)
    # ^ {field_name: invalid_value_that_was_attempted}
    # Claude sends this when a user's input fails validation (wrong format etc.)
    # Persisted so Claude knows on session resume what was tried and rejected.
    # Only send fields that changed — existing fields are merged, not replaced.
    stage:            StageEnum             = StageEnum.IN_PROGRESS


class CreateTicketInput(BaseModel):
    request_type_id: str
    user_id:         str
    conversation_id: str
    fields:          Dict[str, Any]

    @validator('fields')
    def fields_must_not_be_empty(cls, v):
        if not v:
            raise ValueError("Cannot create a ticket with empty fields. Collect required fields first.")
        return v

    @validator('request_type_id')
    def request_type_must_not_be_empty(cls, v):
        if not v or not v.strip():
            raise ValueError("request_type_id is required. Call get_request_types() first.")
        return v


# ---------------------------------------------------------------------------
# Tool Outputs — consistent response shape Claude always receives back.
# success=False means Claude should read the error and tell the user clearly,
# not retry automatically.
# ---------------------------------------------------------------------------

class ToolResponse(BaseModel):
    success: bool
    data:    Optional[Any] = None
    error:   Optional[str] = None


# ---------------------------------------------------------------------------
# Webhook — shape of incoming Jira status-change notifications
# ---------------------------------------------------------------------------

class JiraWebhookPayload(BaseModel):
    issue_key:  str
    new_status: str
    event_id:   str
