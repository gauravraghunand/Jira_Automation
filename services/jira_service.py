import os
import uuid
import httpx
import logging
from typing import Dict, Any, List

logger = logging.getLogger(__name__)

MOCK_MODE        = os.getenv("MOCK_MODE", "true").lower() == "true"
JIRA_DOMAIN      = os.getenv("JIRA_DOMAIN", "")
JIRA_EMAIL       = os.getenv("JIRA_EMAIL", "")
JIRA_API_TOKEN   = os.getenv("JIRA_API_TOKEN", "")
JIRA_SD_ID       = os.getenv("JIRA_SERVICEDESK_ID", "1")


class JiraService:
    """
    Handles all outbound calls TO Jira.
    This is the only file that knows about Jira's API structure.

    All methods return plain Python dicts/lists so MCP tools
    can pass them straight back to Claude without transformation.
    """

    def __init__(self):
        self.base_url = f"https://{JIRA_DOMAIN}/rest/servicedeskapi"
        self.auth     = (JIRA_EMAIL, JIRA_API_TOKEN)
        self.headers  = {
            "Accept":       "application/json",
            "Content-Type": "application/json"
        }

    async def get_request_types(self) -> List[Dict[str, str]]:
        """Returns list of ticket categories e.g. IT Help, Access Request."""
        if MOCK_MODE:
            logger.info("MOCK: get_request_types")
            return [
                {"id": "1", "name": "IT Help"},
                {"id": "2", "name": "Access Request"}
            ]

        url = f"{self.base_url}/servicedesk/{JIRA_SD_ID}/requesttype"
        try:
            async with httpx.AsyncClient() as client:
                response = await client.get(url, headers=self.headers, auth=self.auth)
                response.raise_for_status()
                data = response.json()
                return [{"id": str(rt["id"]), "name": rt["name"]} for rt in data.get("values", [])]
        except Exception as e:
            logger.error(f"Jira get_request_types error: {e}")
            raise

    async def get_request_type_schema(self, request_type_id: str) -> Dict[str, Any]:
        """
        Returns the fields required for a given ticket type.
        e.g. for IT Help: {summary: {required: true}, description: {required: false}}
        """
        if MOCK_MODE:
            logger.info(f"MOCK: get_request_type_schema for {request_type_id}")
            if request_type_id == "1":
                return {
                    "summary":     {"name": "Summary",     "type": "string", "required": True},
                    "description": {"name": "Description", "type": "string", "required": False}
                }
            return {
                "summary": {"name": "Summary", "type": "string", "required": True},
                "system":  {"name": "System",  "type": "string", "required": True}
            }

        url = f"{self.base_url}/servicedesk/{JIRA_SD_ID}/requesttype/{request_type_id}/field"
        try:
            async with httpx.AsyncClient() as client:
                response = await client.get(url, headers=self.headers, auth=self.auth)
                response.raise_for_status()
                data = response.json()
                schema = {}
                for field in data.get("requestTypeFields", []):
                    schema[field["fieldId"]] = {
                        "name":     field["name"],
                        "required": field["required"],
                        "type":     field["jiraSchema"].get("type", "string")
                    }
                return schema
        except Exception as e:
            logger.error(f"Jira get_request_type_schema error: {e}")
            raise

    async def create_ticket(
        self,
        request_type_id: str,
        fields: Dict[str, Any],
        user_id: str
    ) -> str:
        """Creates the Jira ticket and returns the ticket ID (e.g. IT-456)."""
        if MOCK_MODE:
            ticket_id = f"MOCK-{str(uuid.uuid4())[:8].upper()}"
            logger.info(f"MOCK: create_ticket → {ticket_id}")
            return ticket_id

        url     = f"{self.base_url}/request"
        payload = {
            "serviceDeskId":      JIRA_SD_ID,
            "requestTypeId":      request_type_id,
            "requestFieldValues": fields
        }
        try:
            async with httpx.AsyncClient() as client:
                response = await client.post(url, json=payload, headers=self.headers, auth=self.auth)
                response.raise_for_status()
                return response.json().get("issueKey", "UNKNOWN")
        except Exception as e:
            logger.error(f"Jira create_ticket error: {e}")
            raise
