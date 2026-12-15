import pytest

from .conftest import call, call_json, err, ok

BASE_DIR = "file:///tmp/dolphinscheduler/default/resources"


@pytest.fixture
def base_dir(mock):
    return mock.get("/resources/base-dir").mock(return_value=ok(BASE_DIR))


async def test_list_resources_root_always_sends_search(server, mock, base_dir):
    route = mock.get("/resources").mock(
        return_value=ok(
            {
                "totalList": [
                    {"alias": "scripts", "fileName": "scripts", "fullName": f"{BASE_DIR}/scripts",
                     "directory": True, "size": 0, "type": "FILE", "userName": None},
                    {"alias": "etl.sql", "fileName": "etl.sql", "fullName": f"{BASE_DIR}/etl.sql",
                     "directory": False, "size": 120, "updateTime": "2025-01-01 00:00:00", "type": "FILE"},
                ],
                "total": 2, "pageNo": 1, "pageSize": 100,
            }
        )
    )
    data = await call_json(server, "list_resources")
    params = route.calls.last.request.url.params
    assert params["fullName"] == BASE_DIR and params["type"] == "FILE"
    # DS 3.4.3 throws a NullPointerException if searchVal is missing, so it is always sent.
    assert "searchVal" in params and params["searchVal"] == ""
    assert data["path"] == BASE_DIR and data["total"] == 2
    assert data["items"] == [
        {"name": "scripts", "fullName": f"{BASE_DIR}/scripts", "isDirectory": True, "size": 0},
        {"name": "etl.sql", "fullName": f"{BASE_DIR}/etl.sql", "isDirectory": False, "size": 120,
         "updateTime": "2025-01-01 00:00:00"},
    ]


async def test_list_resources_relative_and_absolute_path(server, mock, base_dir):
    route = mock.get("/resources").mock(return_value=ok({"totalList": [], "total": 0}))
    await call_json(server, "list_resources", {"path": "scripts/", "search": "etl"})
    params = route.calls.last.request.url.params
    assert params["fullName"] == f"{BASE_DIR}/scripts/" and params["searchVal"] == "etl"

    base_dir.reset()
    await call_json(server, "list_resources", {"path": "hdfs://ns1/ds/default/resources/x"})
    assert route.calls.last.request.url.params["fullName"] == "hdfs://ns1/ds/default/resources/x"
    assert not base_dir.called  # absolute paths are used as-is


async def test_list_resources_recursive(server, mock, base_dir):
    # Tree entries use plain absolute paths while base-dir has a file:// scheme.
    tree = [
        {"name": "scripts", "fullName": "/tmp/dolphinscheduler/default/resources/scripts", "dirctory": True,
         "children": [
             {"name": "etl.sh", "fullName": "/tmp/dolphinscheduler/default/resources/scripts/etl.sh",
              "dirctory": False, "children": []},
             {"name": "sub", "fullName": "/tmp/dolphinscheduler/default/resources/scripts/sub", "dirctory": True,
              "children": [
                  {"name": "etl2.sh", "fullName": "/tmp/dolphinscheduler/default/resources/scripts/sub/etl2.sh",
                   "dirctory": False, "children": []},
              ]},
         ]},
        {"name": "readme.txt", "fullName": "/tmp/dolphinscheduler/default/resources/readme.txt",
         "dirctory": False, "children": []},
    ]
    mock.get("/resources/query-by-type").mock(return_value=ok(tree))

    everything = await call_json(server, "list_resources", {"recursive": True})
    assert everything["total"] == 5

    scoped = await call_json(server, "list_resources", {"recursive": True, "path": "scripts", "search": "etl"})
    assert [i["name"] for i in scoped["items"]] == ["etl.sh", "etl2.sh"]
    assert all(i["isDirectory"] is False for i in scoped["items"])

    paged = await call_json(server, "list_resources", {"recursive": True, "page_size": 2, "page_no": 2})
    assert paged["total"] == 5 and len(paged["items"]) == 2


async def test_view_resource(server, mock, base_dir):
    route = mock.get("/resources/view").mock(return_value=ok({"content": "select 1;\nselect 2;"}))
    is_error, text = await call(server, "view_resource", {"path": "sql/etl.sql", "skip_lines": 10, "limit": 2})
    assert not is_error
    params = route.calls.last.request.url.params
    assert params["fullName"] == f"{BASE_DIR}/sql/etl.sql"
    assert params["skipLineNum"] == "10" and params["limit"] == "2"
    assert text == f"# {BASE_DIR}/sql/etl.sql (lines 11-12)\nselect 1;\nselect 2;"

    mock.get("/resources/view").mock(return_value=err(10180, "The file type: jar cannot be fetched"))
    is_error, text = await call(server, "view_resource", {"path": f"{BASE_DIR}/lib/a.jar"})
    assert is_error and "jar cannot be fetched" in text


# --------------------------------------------------------------------------- create / upload / delete
import email.parser  # noqa: E402

import httpx  # noqa: E402

from dolphinscheduler_mcp.config import Settings  # noqa: E402
from dolphinscheduler_mcp.server import create_server  # noqa: E402

from .conftest import BASE, form  # noqa: E402


def multipart(request: httpx.Request) -> dict[str, tuple[str | None, bytes]]:
    """Decode a multipart/form-data body into {field: (filename, payload)}."""
    raw = b"Content-Type: " + request.headers["content-type"].encode() + b"\r\n\r\n" + request.content
    message = email.parser.BytesParser().parsebytes(raw)
    return {
        part.get_param("name", header="content-disposition"): (part.get_filename(), part.get_payload(decode=True))
        for part in message.get_payload()
    }


def _existing(*names):
    """GET /resources answering the existence check: `names` exist directly under the root."""

    def handler(request):
        keyword = request.url.params.get("searchVal", "")
        items = [
            {"fileName": n, "fullName": f"{BASE_DIR}/{n}", "directory": False}
            for n in names
            if keyword in n
        ]
        return ok({"totalList": items, "total": len(items)})

    return handler


async def test_create_resource_directory(server, mock, base_dir):
    route = mock.post("/resources/directory").mock(return_value=ok(None))
    data = await call_json(server, "create_resource_directory", {"path": "scripts"})
    assert form(route.calls.last.request) == {"type": "FILE", "name": "scripts", "currentDir": "/"}
    assert data == {"created": True, "fullName": f"{BASE_DIR}/scripts", "isDirectory": True}

    await call_json(server, "create_resource_directory", {"path": "scripts/etl/"})
    assert form(route.calls.last.request) == {"type": "FILE", "name": "etl", "currentDir": f"{BASE_DIR}/scripts"}

    is_error, text = await call(server, "create_resource_directory", {"path": "v1.2"})
    assert is_error and "must not contain '.'" in text
    assert route.call_count == 2


async def test_create_resource_file(server, mock, base_dir):
    mock.get("/resources").mock(side_effect=_existing("old.sql"))
    create = mock.post("/resources/online-create").mock(return_value=ok(None))
    update = mock.put("/resources/update-content").mock(return_value=ok(None))

    data = await call_json(server, "create_resource_file", {"path": "etl.sh", "content": "#!/bin/bash\necho hi\n"})
    assert data == {"created": True, "fullName": f"{BASE_DIR}/etl.sh", "lines": 2}
    assert form(create.calls.last.request) == {
        "type": "FILE", "fileName": "etl", "suffix": "sh", "content": "#!/bin/bash\necho hi\n", "currentDir": "/",
    }

    await call_json(server, "create_resource_file", {"path": "sql/daily.v2.sql", "content": "select 1"})
    body = form(create.calls.last.request)
    assert (body["fileName"], body["suffix"], body["currentDir"]) == ("daily.v2", "sql", f"{BASE_DIR}/sql")

    is_error, text = await call(server, "create_resource_file", {"path": "old.sql", "content": "select 2"})
    assert is_error and "overwrite=true" in text and not update.called

    data = await call_json(server, "create_resource_file", {"path": "old.sql", "content": "select 2", "overwrite": True})
    assert data["updated"] is True
    assert form(update.calls.last.request) == {"fullName": f"{BASE_DIR}/old.sql", "content": "select 2"}

    for args, message in [
        ({"path": "Makefile", "content": "x"}, "needs an extension"),
        ({"path": "a.sh", "content": ""}, "must not be empty"),
        ({"path": "../other/a.sh", "content": "x"}, "'..'"),
    ]:
        is_error, text = await call(server, "create_resource_file", args)
        assert is_error and message in text, (args, text)
    assert create.call_count == 2


async def test_upload_resource(server, mock, base_dir, tmp_path):
    jar = tmp_path / "etl-job.jar"
    jar.write_bytes(b"PK\x03\x04 fake jar bytes")
    mock.get("/resources").mock(side_effect=_existing("old.jar"))
    create = mock.post("/resources").mock(return_value=ok(None))
    replace = mock.put("/resources").mock(return_value=ok(None))

    data = await call_json(server, "upload_resource", {"local_path": str(jar), "target_dir": "libs"})
    assert data == {"created": True, "fullName": f"{BASE_DIR}/libs/etl-job.jar", "bytes": jar.stat().st_size}
    parts = multipart(create.calls.last.request)
    assert parts["file"] == ("etl-job.jar", jar.read_bytes())
    assert parts["type"][1] == b"FILE" and parts["name"][1] == b"etl-job.jar"
    assert parts["currentDir"][1] == f"{BASE_DIR}/libs".encode()

    is_error, text = await call(server, "upload_resource", {"local_path": str(jar), "name": "old.jar"})
    assert is_error and "overwrite=true" in text
    await call_json(server, "upload_resource", {"local_path": str(jar), "name": "old.jar", "overwrite": True})
    parts = multipart(replace.calls.last.request)
    assert parts["fullName"][1] == f"{BASE_DIR}/old.jar".encode() and parts["name"][1] == b"old.jar"
    assert parts["file"][1] == jar.read_bytes()

    is_error, text = await call(server, "upload_resource", {"local_path": str(tmp_path / "missing.jar")})
    assert is_error and "Local file not found" in text


async def test_upload_resends_whole_file_after_relogin(mock, tmp_path):
    server = create_server(Settings(api_url=BASE, username="u", password="p"))
    mock.post("/login").mock(return_value=ok({"sessionId": "s"}))
    mock.get("/resources/base-dir").mock(return_value=ok(BASE_DIR))
    mock.get("/resources").mock(side_effect=_existing())
    attempts = iter([httpx.Response(401), ok(None)])
    create = mock.post("/resources").mock(side_effect=lambda req: next(attempts))
    script = tmp_path / "a.py"
    script.write_text("print('hello')\n" * 100)

    await call_json(server, "upload_resource", {"local_path": str(script)})
    assert create.call_count == 2
    assert multipart(create.calls[1].request)["file"][1] == script.read_bytes()


async def test_delete_resource(server, mock, base_dir):
    route = mock.delete("/resources").mock(return_value=ok(None))
    data = await call_json(server, "delete_resource", {"path": "scripts/old.sh"})
    assert data == {"deleted": True, "fullName": f"{BASE_DIR}/scripts/old.sh"}
    assert route.calls.last.request.url.params["fullName"] == f"{BASE_DIR}/scripts/old.sh"

    await call_json(server, "delete_resource", {"path": f"{BASE_DIR}/libs/"})
    assert route.calls.last.request.url.params["fullName"] == f"{BASE_DIR}/libs"

    for path in ("", BASE_DIR, BASE_DIR + "/"):
        is_error, text = await call(server, "delete_resource", {"path": path})
        assert is_error and "resource root" in text
    assert route.call_count == 2
