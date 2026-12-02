"""Import shims so the server runs on MCP Python SDK 1.x (FastMCP) and 2.x (MCPServer)."""

from __future__ import annotations

try:  # mcp >= 2.0
    from mcp.server.mcpserver import MCPServer as Server
    from mcp.server.mcpserver.exceptions import ToolError

    MCP_SDK_MAJOR = 2
except ImportError:  # mcp 1.x
    from mcp.server.fastmcp import FastMCP as Server  # type: ignore[no-redef]
    from mcp.server.fastmcp.exceptions import ToolError  # type: ignore[no-redef]

    MCP_SDK_MAJOR = 1

try:
    from mcp.types import ToolAnnotations
except ImportError:  # pragma: no cover - layout of some 2.x builds
    from mcp_types import ToolAnnotations  # type: ignore[no-redef]

__all__ = ["Server", "ToolError", "ToolAnnotations", "MCP_SDK_MAJOR"]
