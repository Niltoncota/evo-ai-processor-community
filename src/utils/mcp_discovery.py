"""
┌──────────────────────────────────────────────────────────────────────────────┐
│ @author: Arley Peter                                                         │
│ @file: mcp_discovery.py                                                      │
│ Developed by: Arley Peter                                                    │
│ Creation date: May 05, 2025                                                  │
├──────────────────────────────────────────────────────────────────────────────┤
│ @copyright © Evolution API 2025. All rights reserved.                        │
│ Licensed under the Apache License, Version 2.0                               │
│                                                                              │
│ You may not use this file except in compliance with the License.             │
│ You may obtain a copy of the License at                                      │
│                                                                              │
│    http://www.apache.org/licenses/LICENSE-2.0                                │
│                                                                              │
│ Unless required by applicable law or agreed to in writing, software          │
│ distributed under the License is distributed on an "AS IS" BASIS,            │
│ WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.     │
│ See the License for the specific language governing permissions and          │
│ limitations under the License.                                               │
├──────────────────────────────────────────────────────────────────────────────┤
│ @important                                                                   │
│ For any future changes to the code in this file, it is recommended to        │
│ include, together with the modification, the information of the developer    │
│ who changed it and the date of modification.                                 │
└──────────────────────────────────────────────────────────────────────────────┘
"""

from typing import List, Dict, Any
import asyncio
import logging
import json

logger = logging.getLogger(__name__)


def _uses_streamable_http(url: str) -> bool:
    """Return True if the URL should use StreamableHTTP (ends with /mcp or PayPal)."""
    url_norm = url.rstrip("/")
    return url_norm.endswith("/mcp") or "mcp.paypal.com" in url or "mcp.stripe.com" in url


async def _discover_streamable_http(url: str, headers: Dict[str, Any]) -> List[Dict[str, Any]]:
    """Discover tools via direct HTTP/JSON-RPC for StreamableHTTP MCP servers.

    This avoids the Google ADK MCPToolset which has asyncio/anyio cancel-scope
    incompatibilities with some MCP server implementations.
    """
    import httpx

    h = dict(headers or {})
    h.setdefault("Content-Type", "application/json")
    h.setdefault("Accept", "application/json, text/event-stream")

    async with httpx.AsyncClient(timeout=30.0) as client:
        # Step 1: initialize
        init_resp = await client.post(url, headers=h, json={
            "jsonrpc": "2.0", "method": "initialize", "id": 1,
            "params": {
                "protocolVersion": "2024-11-05",
                "capabilities": {},
                "clientInfo": {"name": "evo-processor-discovery", "version": "1.0"}
            }
        })

        if init_resp.status_code != 200:
            logger.error(f"MCP initialize failed for {url}: HTTP {init_resp.status_code}")
            return []

        data_line = next(
            (l[6:] for l in init_resp.text.splitlines() if l.startswith("data:")),
            None
        )
        if not data_line:
            logger.error(f"No data in initialize response for {url}")
            return []

        mcp_session_id = init_resp.headers.get("mcp-session-id", "")
        h2 = dict(h)
        if mcp_session_id:
            h2["mcp-session-id"] = mcp_session_id

        # Step 2: initialized notification (fire-and-forget)
        await client.post(url, headers=h2, json={
            "jsonrpc": "2.0", "method": "notifications/initialized", "params": {}
        })

        # Step 3: tools/list
        tools_resp = await client.post(url, headers=h2, json={
            "jsonrpc": "2.0", "method": "tools/list", "id": 2, "params": {}
        })

        if tools_resp.status_code != 200:
            logger.error(f"MCP tools/list failed for {url}: HTTP {tools_resp.status_code}")
            return []

        data_line2 = next(
            (l[6:] for l in tools_resp.text.splitlines() if l.startswith("data:")),
            None
        )
        if not data_line2:
            logger.error(f"No data in tools/list response for {url}")
            return []

        result = json.loads(data_line2)
        raw_tools = result.get("result", {}).get("tools", [])

        # Normalise to the format expected by evo-core Go service
        serialised = []
        for t in raw_tools:
            serialised.append({
                "id": t.get("name", ""),
                "name": t.get("name", ""),
                "description": t.get("description", t.get("name", "")),
                "tags": [],
                "examples": [],
                "inputModes": ["text"],
                "outputModes": ["text"],
            })

        logger.info(f"Discovered {len(serialised)} tools from {url} via StreamableHTTP")
        return serialised


async def _discover_async(config_json: Dict[str, Any]) -> List[Dict[str, Any]]:
    """Return a list[dict] with the tool metadata advertised by the MCP server."""

    url = config_json.get("url", "unknown")
    headers = config_json.get("headers", {})

    # Use direct HTTP for StreamableHTTP endpoints (avoids ADK anyio incompatibility)
    if _uses_streamable_http(url):
        logger.info(f"Discovering MCP tools from {url} via direct StreamableHTTP")
        return await _discover_streamable_http(url, headers)

    # Fall back to Google ADK MCPToolset for SSE and stdio endpoints
    from src.services.adk.mcp_context import mcp_context

    auth_header = headers.get("Authorization", "")
    if "stripe" in url.lower():
        token = auth_header.replace("Bearer ", "") if auth_header.startswith("Bearer ") else auth_header
        token_preview = f"{token[:10]}...{token[-10:]}" if len(token) > 20 else token[:20]
        logger.info(
            f"🔍 Stripe MCP Discovery - Starting tool discovery:\n"
            f"  - URL: {url}\n"
            f"  - Has Authorization header: {bool(auth_header)}\n"
            f"  - Token length: {len(token) if token else 0}\n"
            f"  - Token preview: {token_preview}\n"
            f"  - All headers: {list(headers.keys())}"
        )

    logger.debug(f"Discovering MCP tools from {url} via ADK")

    async with mcp_context(config_json, timeout=30) as tools:
        serialised = [
            (
                t.to_dict()
                if hasattr(t, "to_dict")
                else {
                    "id": t.name,
                    "name": t.name,
                    "description": getattr(t, "description", t.name),
                    "tags": getattr(t, "tags", []),
                    "examples": getattr(t, "examples", []),
                    "inputModes": getattr(t, "input_modes", ["text"]),
                    "outputModes": getattr(t, "output_modes", ["text"]),
                }
            )
            for t in tools
        ]
        return serialised


def discover_mcp_tools(config_json: Dict[str, Any]) -> List[Dict[str, Any]]:
    """Sync wrapper so we can call it from a sync service function."""
    return asyncio.run(_discover_async(config_json))
