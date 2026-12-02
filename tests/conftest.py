import json
from urllib.parse import parse_qs

import httpx
import pytest
import respx

from dolphinscheduler_mcp.compat import MCP_SDK_MAJOR
from dolphinscheduler_mcp.config import Settings
from dolphinscheduler_mcp.server import create_server

BASE = "http://ds.test:12345/dolphinscheduler"
PROJECT_CODE = 12345678901234
WORKFLOW_CODE = 98765432109876


def ok(data=None) -> httpx.Response:
    return httpx.Response(200, json={"code": 0, "msg": "success", "data": data, "success": True, "failed": False})


def err(code: int, msg: str) -> httpx.Response:
    return httpx.Response(200, json={"code": code, "msg": msg, "data": None, "success": False, "failed": True})


def form(request: httpx.Request) -> dict[str, str]:
    """Decode an x-www-form-urlencoded request body."""
    return {k: v[0] for k, v in parse_qs(request.content.decode(), keep_blank_values=True).items()}


def form_json(request: httpx.Request, key: str):
    return json.loads(form(request)[key])


@pytest.fixture
def settings() -> Settings:
    return Settings(api_url=BASE, token="t0k3n", default_project="demo", default_timezone="Asia/Shanghai")


@pytest.fixture
def mock():
    with respx.mock(base_url=BASE, assert_all_called=False) as router:
        router.get("/projects/list").mock(
            return_value=ok([{"code": PROJECT_CODE, "name": "demo"}, {"code": 1, "name": "other"}])
        )
        yield router


@pytest.fixture
def server(settings):
    return create_server(settings)


async def call(server, name: str, args: dict | None = None) -> tuple[bool, str]:
    """Call a tool through the MCP protocol (in-process) and return (is_error, text)."""
    args = args or {}
    if MCP_SDK_MAJOR >= 2:
        from mcp import Client

        async with Client(server) as client:
            result = await client.call_tool(name, args)
    else:
        from mcp.shared.memory import create_connected_server_and_client_session

        async with create_connected_server_and_client_session(server._mcp_server) as client:
            result = await client.call_tool(name, args)
    is_error = getattr(result, "is_error", None)
    if is_error is None:
        is_error = getattr(result, "isError", False)
    text = "\n".join(getattr(c, "text", "") for c in result.content)
    return bool(is_error), text


async def call_json(server, name: str, args: dict | None = None):
    is_error, text = await call(server, name, args)
    assert not is_error, text
    return json.loads(text)
