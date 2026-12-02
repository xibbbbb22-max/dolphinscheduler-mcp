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
