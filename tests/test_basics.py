import json

import httpx
import pytest

from dolphinscheduler_mcp.config import Settings, normalize_api_url
from dolphinscheduler_mcp.server import create_server

from .conftest import BASE, PROJECT_CODE, call, call_json, err, form, ok

WRITE_TOOLS = {
    "create_project",
    "delete_project",
    "create_workflow",
    "update_workflow",
    "release_workflow",
    "delete_workflow",
    "start_workflow",
    "backfill_workflow",
    "control_workflow_instance",
    "rerun_task",
    "delete_workflow_instance",
    "force_success_task_instance",
    "create_schedule",
    "update_schedule",
    "set_schedule_state",
    "delete_schedule",
    "create_resource_directory",
    "create_resource_file",
    "upload_resource",
    "delete_resource",
}


def _schema(tool) -> dict:
    return tool.model_dump(by_alias=True, exclude_none=True)["inputSchema"]


@pytest.mark.parametrize(
    "raw, expected",
    [
        ("http://h:12345", "http://h:12345/dolphinscheduler"),
        ("http://h:12345/", "http://h:12345/dolphinscheduler"),
        ("h:12345", "http://h:12345/dolphinscheduler"),
        ("https://ds.example.com/dolphinscheduler/", "https://ds.example.com/dolphinscheduler"),
        ("https://gw.example.com/ds/api", "https://gw.example.com/ds/api"),
    ],
)
def test_normalize_api_url(raw, expected):
    assert normalize_api_url(raw) == expected


def test_settings_from_env(monkeypatch):
    monkeypatch.setenv("DS_API_URL", "10.0.0.5:12345")
    monkeypatch.setenv("DS_TOKEN", "abc")
    monkeypatch.setenv("DS_READ_ONLY", "yes")
    monkeypatch.setenv("DS_VERIFY_SSL", "false")
    s = Settings.from_env()
    assert s.api_url == "http://10.0.0.5:12345/dolphinscheduler"
    assert s.token == "abc" and s.read_only is True and s.verify_ssl is False


@pytest.mark.parametrize(
    "env, message",
    [
        ({"DS_USERNAME": "mcp_bot", "DS_PASSWORD": ""}, "DS_PASSWORD is empty"),  # keychain read failed
        ({"DS_PASSWORD": "secret"}, "DS_USERNAME is empty"),
        ({}, "No credentials"),
    ],
)
def test_settings_require_credentials(monkeypatch, env, message):
    for name in ("DS_TOKEN", "DS_USERNAME", "DS_PASSWORD"):
        monkeypatch.delenv(name, raising=False)
    for name, value in env.items():
        monkeypatch.setenv(name, value)
    with pytest.raises(ValueError) as exc:
        Settings.from_env()
    assert message in str(exc.value)
    if env:
        assert "DS_USERNAME and DS_PASSWORD must be set together" in str(exc.value)


def test_settings_token_or_password_ok(monkeypatch):
    for name in ("DS_TOKEN", "DS_USERNAME", "DS_PASSWORD"):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setenv("DS_USERNAME", "mcp_bot")
    monkeypatch.setenv("DS_PASSWORD", "secret")
    assert Settings.from_env().describe_auth() == "username/password login as 'mcp_bot'"
    monkeypatch.setenv("DS_TOKEN", "t")  # token wins when both are present
    assert Settings.from_env().describe_auth() == "access token (DS_TOKEN)"


async def test_tool_registration_and_schemas():
    full = await create_server(Settings()).list_tools()
    names = {t.name for t in full}
    assert WRITE_TOOLS <= names
    for t in full:
        dumped = json.dumps(_schema(t))
        # Plain schemas (no anyOf/$ref) work with every MCP client, including Codex.
        for keyword in ("anyOf", "oneOf", "allOf", "$ref"):
            assert keyword not in dumped, (t.name, keyword)

    read_only = await create_server(Settings(read_only=True)).list_tools()
    ro_names = {t.name for t in read_only}
    assert not (WRITE_TOOLS & ro_names)
    api = next(t for t in read_only if t.name == "api_request")
    assert "method" not in _schema(api)["properties"]  # GET only


async def test_list_projects_sends_token(server, mock):
    route = mock.get("/projects").mock(
        return_value=ok(
            {
                "totalList": [{"code": PROJECT_CODE, "name": "demo", "defCount": 3, "perm": 7, "id": 1}],
                "total": 1,
                "totalPage": 1,
                "pageSize": 50,
                "currentPage": 1,
            }
        )
    )
    data = await call_json(server, "list_projects", {"search": "de"})
    req = route.calls.last.request
    assert req.headers["token"] == "t0k3n"
    assert req.url.params["searchVal"] == "de"
    assert data["total"] == 1
    assert data["items"] == [{"code": PROJECT_CODE, "name": "demo", "defCount": 3}]


async def test_project_resolution_by_name_and_code(server, mock):
    mock.get(f"/projects/{PROJECT_CODE}").mock(return_value=ok({"code": PROJECT_CODE, "name": "demo"}))
    wf = mock.get(f"/projects/{PROJECT_CODE}/workflow-definition").mock(
        return_value=ok({"totalList": [], "total": 0, "currentPage": 1, "pageSize": 50, "totalPage": 0})
    )
    await call_json(server, "list_workflows", {"project": "demo"})
    await call_json(server, "list_workflows", {"project": PROJECT_CODE})  # numeric JSON value accepted
    await call_json(server, "list_workflows", {})  # DS_DEFAULT_PROJECT
    assert wf.call_count == 3

    is_error, text = await call(server, "list_workflows", {"project": "nope"})
    assert is_error and "not found" in text and "demo" in text


async def test_api_error_is_reported_to_model(server, mock):
    mock.get(f"/projects/{PROJECT_CODE}").mock(return_value=err(10018, "project demo not found"))
    is_error, text = await call(server, "get_project", {"project": str(PROJECT_CODE)})
    # numeric lookup failed -> falls back to name lookup -> not found
    assert is_error and "not found" in text


async def test_http_401(server, mock):
    mock.get("/users/get-user-info").mock(return_value=httpx.Response(401))
    is_error, text = await call(server, "get_current_user")
    assert is_error and "401" in text and "DS_TOKEN" in text


async def test_username_password_login_and_relogin(mock):
    settings = Settings(api_url=BASE, username="admin", password="dolphinscheduler123")
    server = create_server(settings)
    sessions = iter(["s1", "s2"])
    login = mock.post("/login").mock(
        side_effect=lambda req: ok({"sessionId": next(sessions), "securityConfigType": "PASSWORD"})
    )
    responses = iter([httpx.Response(401), ok({"userName": "admin", "userType": "ADMIN_USER", "userPassword": "x"})])
    info = mock.get("/users/get-user-info").mock(side_effect=lambda req: next(responses))

    data = await call_json(server, "get_current_user")
    assert data["user"] == {"userName": "admin", "userType": "ADMIN_USER"}  # password is never echoed
    assert login.call_count == 2
    assert form(login.calls[0].request) == {"userName": "admin", "userPassword": "dolphinscheduler123"}
    assert info.calls[0].request.headers["sessionId"] == "s1"
    assert info.calls[1].request.headers["sessionId"] == "s2"


async def test_task_log_tail(server, mock):
    lines = [f"line {i}" for i in range(12000)]

    def log(req):
        skip = int(req.url.params["skipLineNum"])
        limit = int(req.url.params["limit"])
        chunk = lines[skip : skip + limit]
        head = ["[LOG-PATH]: /tmp/x.log, [HOST]: worker1"] if skip == 0 else []
        return ok({"lineNum": len(chunk), "message": "\r\n".join(head + chunk)})

    route = mock.get("/log/detail").mock(side_effect=log)
    is_error, text = await call(server, "get_task_log", {"task_instance_id": 7, "tail": 3})
    assert not is_error
    assert text.splitlines()[-3:] == ["line 11997", "line 11998", "line 11999"]
    assert route.call_count == 3

    is_error, text = await call(server, "get_task_log", {"task_instance_id": 7, "limit": 2})
    assert "[LOG-PATH]" in text and "line 1" in text and "line 2" not in text


async def test_api_request_passthrough(server, mock):
    route = mock.post("/projects/1/foo").mock(return_value=ok({"x": 1}))
    data = await call_json(server, "api_request", {"path": "/projects/1/foo", "method": "POST", "params": {"a": 1, "b": True}})
    assert data["data"] == {"x": 1}
    assert form(route.calls.last.request) == {"a": "1", "b": "true"}


async def test_statistics_all_projects(server, mock):
    w = mock.get("/projects/analysis/workflow-state-count").mock(return_value=ok({"totalCount": 5}))
    t = mock.get("/projects/analysis/task-state-count").mock(return_value=ok({"totalCount": 9}))
    data = await call_json(server, "get_statistics")
    assert data == {"workflowInstances": {"totalCount": 5}, "taskInstances": {"totalCount": 9}}
    assert "projectCode" not in w.calls.last.request.url.params
    assert t.called
