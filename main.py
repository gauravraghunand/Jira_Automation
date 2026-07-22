"""
main.py — Application entry point.

Much simpler than before:
- Registers the Jira webhook endpoint (the only HTTP route left)
- Creates DB tables on startup (use Alembic in production)
- Mounts the MCP server so Claude can discover and call the tools

What's gone vs old version:
- No Gemini setup (Claude replaces it)
- No state machine startup
- No /chat/message route (Claude handles chat directly via MCP)
"""

import logging
import sys
from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware

from app.models.database import engine, Base
from app.api import endpoints
from app.mcp.mcp_server import mcp

# ---------------------------------------------------------------------------
# Logging
# ---------------------------------------------------------------------------

logging.basicConfig(
    stream=sys.stdout,
    level=logging.INFO,
    format="%(asctime)s - %(name)s - %(levelname)s - %(message)s"
)
logger = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# DB table creation (dev only — use Alembic migrations in production)
# ---------------------------------------------------------------------------

Base.metadata.create_all(bind=engine)

# ---------------------------------------------------------------------------
# FastAPI app — only used for the Jira webhook now
# ---------------------------------------------------------------------------

app = FastAPI(
    title="IT Support Agent",
    description="MCP-based Jira service ticket agent. Chat handled by Claude via MCP."
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

# Jira webhook — the only inbound HTTP route remaining
app.include_router(endpoints.router, tags=["webhooks"])

# Health check
@app.get("/health")
def health_check():
    return {"status": "ok"}

# ---------------------------------------------------------------------------
# MCP Server — Claude connects here to discover and call tools
# ---------------------------------------------------------------------------

# Mount MCP server under /mcp so Claude can reach it
# In production this would be a separate process or deployment target
mcp_app = mcp.get_asgi_app()
app.mount("/mcp", mcp_app)

logger.info("IT Support Agent started. MCP tools available at /mcp")
