import json

from .conftest import PROJECT_CODE, WORKFLOW_CODE, call, call_json, err, form, form_json, ok

P = f"/projects/{PROJECT_CODE}"


def _dag(release_state="OFFLINE", schedule_state=None):
    return {
        "workflowDefinition": {
            "code": WORKFLOW_CODE,
            "name": "etl",
            "version": 3,
            "releaseState": release_state,
            "scheduleReleaseState": schedule_state,
            "description": "daily etl",
            "globalParamList": [{"prop": "dt", "direct": "IN", "type": "VARCHAR", "value": "$[yyyy-MM-dd]"}],
            "globalParams": '[{"prop":"dt","direct":"IN","type":"VARCHAR","value":"$[yyyy-MM-dd]"}]',
            "locations": '[{"taskCode":111,"x":10,"y":20},{"taskCode":222,"x":300,"y":20}]',
            "timeout": 0,
            "executionType": "PARALLEL",
        },
        "taskDefinitionList": [
            {
                "id": 1,
                "code": 111,
                "version": 2,
                "name": "extract",
                "taskType": "SHELL",
                "taskParams": {"localParams": [], "rawScript": "echo e", "resourceList": []},
                "flag": "YES",
                "taskPriority": "MEDIUM",
                "workerGroup": "default",
                "environmentCode": -1,
                "failRetryTimes": 1,
                "failRetryInterval": 1,
                "timeoutFlag": "CLOSE",
                "timeout": 0,
                "delayTime": 0,
                "createTime": "2025-01-01 00:00:00",
            },
            {
                "id": 2,
                "code": 222,
                "version": 1,
                "name": "load",
                "taskType": "SHELL",
                "taskParams": '{"localParams":[],"rawScript":"echo l","resourceList":[]}',
                "flag": "YES",
                "taskPriority": "MEDIUM",
                "workerGroup": "default",
                "environmentCode": -1,
                "failRetryTimes": 0,
                "failRetryInterval": 1,
                "timeoutFlag": "CLOSE",
                "timeout": 0,
                "delayTime": 0,
            },
        ],
        "workflowTaskRelationList": [
            {"preTaskCode": 0, "postTaskCode": 111, "conditionType": "NONE", "conditionParams": {}},
            {"preTaskCode": 111, "postTaskCode": 222, "conditionType": "NONE", "conditionParams": {}},
        ],
    }


def _mock_lookup(mock, dag=None):
    dag = dag or _dag()
    mock.get(f"{P}/workflow-definition/query-by-name").mock(return_value=ok(dag))
    mock.get(f"{P}/workflow-definition/{WORKFLOW_CODE}").mock(return_value=ok(dag))


def _relations(rels):
    return sorted((r["preTaskCode"], r["postTaskCode"]) for r in rels)


async def test_get_workflow_summary(server, mock):
    _mock_lookup(mock)
    data = await call_json(server, "get_workflow", {"workflow": "etl"})
    assert data["workflow"]["code"] == WORKFLOW_CODE
    assert data["workflow"]["globalParams"][0]["prop"] == "dt"
    tasks = {t["name"]: t for t in data["tasks"]}
    assert tasks["extract"]["upstream"] == []
    assert tasks["load"]["upstream"] == ["extract"]
    assert tasks["load"]["taskParams"]["rawScript"] == "echo l"  # string taskParams decoded


async def test_create_workflow_payload(server, mock):
    mock.get(f"{P}/task-definition/gen-task-codes").mock(return_value=ok([501, 502, 503]))
    create = mock.post(f"{P}/workflow-definition").mock(
        return_value=ok({"code": WORKFLOW_CODE, "name": "new_etl", "version": 1, "releaseState": "OFFLINE"})
    )
    release = mock.post(f"{P}/workflow-definition/{WORKFLOW_CODE}/release").mock(return_value=ok(True))

    data = await call_json(
        server,
        "create_workflow",
        {
            "name": "new_etl",
            "global_params": {"dt": "$[yyyy-MM-dd-1]"},
            "online": True,
            "tasks": [
                {"name": "a", "script": "echo a"},
                {"name": "b", "type": "python", "script": "print(1)", "upstream": ["a"], "timeout": 10},
                {
                    "name": "c",
                    "type": "SQL",
                    "params": {"type": "MYSQL", "datasource": 3, "sql": "select 1", "sqlType": "0"},
                    "deps": ["a", "b"],
                    "workerGroup": "etl",
                    "local_params": {"x": "1"},
                    "enabled": False,
                },
            ],
        },
    )
    assert data["workflow"]["releaseState"] == "ONLINE"
    assert release.called and form(release.calls.last.request)["releaseState"] == "ONLINE"

    req = create.calls.last.request
    body = form(req)
    assert body["name"] == "new_etl" and body["executionType"] == "PARALLEL"
    assert json.loads(body["globalParams"]) == [
        {"prop": "dt", "direct": "IN", "type": "VARCHAR", "value": "$[yyyy-MM-dd-1]"}
    ]
    tasks = {t["name"]: t for t in form_json(req, "taskDefinitionJson")}
    assert [tasks[n]["code"] for n in "abc"] == [501, 502, 503]
    assert tasks["a"]["taskType"] == "SHELL" and tasks["a"]["taskParams"]["rawScript"] == "echo a"
    assert tasks["b"]["taskType"] == "PYTHON"
    assert tasks["b"]["timeoutFlag"] == "OPEN" and tasks["b"]["timeoutNotifyStrategy"] == "WARN"
    assert tasks["c"]["workerGroup"] == "etl" and tasks["c"]["flag"] == "NO"
    assert tasks["c"]["taskParams"]["datasource"] == 3
    assert tasks["c"]["taskParams"]["localParams"] == [{"prop": "x", "direct": "IN", "type": "VARCHAR", "value": "1"}]
    assert all(t["version"] == 0 for t in tasks.values())

    rels = form_json(req, "taskRelationJson")
    assert _relations(rels) == [(0, 501), (501, 502), (501, 503), (502, 503)]
    assert all(r["conditionType"] == "NONE" for r in rels)
    locs = {loc["taskCode"]: (loc["x"], loc["y"]) for loc in form_json(req, "locations")}
    assert locs[501][0] < locs[502][0] < locs[503][0]  # layered left-to-right


async def test_create_workflow_validation(server, mock):
    cases = [
        ([{"name": "a", "script": "x", "upstream": ["zzz"]}], "unknown task"),
        ([{"name": "a", "script": "x", "upstream": ["b"]}, {"name": "b", "script": "y", "upstream": ["a"]}], "cycle"),
        ([{"name": "a"}], "needs a non-empty `script`"),
        ([{"name": "a", "script": "x", "scirpt": "typo"}], "scirpt"),
        ([{"name": "a", "script": "x"}, {"name": "a", "script": "y"}], "Duplicate"),
    ]
    mock.get(f"{P}/task-definition/gen-task-codes").mock(return_value=ok([1, 2]))
    create = mock.post(f"{P}/workflow-definition").mock(return_value=ok({}))
    for tasks, message in cases:
        is_error, text = await call(server, "create_workflow", {"name": "w", "tasks": tasks})
        assert is_error and message in text, (tasks, text)
    assert not create.called


async def test_update_workflow_upsert(server, mock):
    _mock_lookup(mock)
    mock.get(f"{P}/task-definition/gen-task-codes").mock(return_value=ok([333]))
    put = mock.put(f"{P}/workflow-definition/{WORKFLOW_CODE}").mock(
        return_value=ok({"code": WORKFLOW_CODE, "name": "etl", "version": 4, "releaseState": "OFFLINE"})
    )
    data = await call_json(
        server,
        "update_workflow",
        {
            "workflow": "etl",
            "tasks": [
                {"name": "load", "script": "echo load v2"},
                {"name": "report", "script": "echo r", "upstream": ["load"]},
            ],
        },
    )
    assert data["workflow"]["version"] == 4
    req = put.calls.last.request
    body = form(req)
    assert body["name"] == "etl" and body["description"] == "daily etl" and body["releaseState"] == "OFFLINE"
    assert json.loads(body["globalParams"])[0]["prop"] == "dt"  # kept
    tasks = {t["name"]: t for t in form_json(req, "taskDefinitionJson")}
    assert set(tasks) == {"extract", "load", "report"}
    assert tasks["extract"] == {**tasks["extract"], "code": 111, "version": 2, "failRetryTimes": 1}
    assert "createTime" not in tasks["extract"] and "id" not in tasks["extract"]
    assert tasks["load"]["code"] == 222 and tasks["load"]["version"] == 1
    assert tasks["load"]["taskParams"]["rawScript"] == "echo load v2"
    assert tasks["report"]["code"] == 333 and tasks["report"]["version"] == 0
    assert _relations(form_json(req, "taskRelationJson")) == [(0, 111), (111, 222), (222, 333)]
    locs = {loc["taskCode"]: (loc["x"], loc["y"]) for loc in form_json(req, "locations")}
    assert locs[111] == (10, 20) and locs[222] == (300, 20)  # hand-made layout preserved


async def test_update_workflow_remove_and_online_guard(server, mock):
    dag = _dag(release_state="ONLINE", schedule_state="ONLINE")
    _mock_lookup(mock, dag)
    put = mock.put(f"{P}/workflow-definition/{WORKFLOW_CODE}").mock(return_value=ok({"code": WORKFLOW_CODE}))
    release = mock.post(f"{P}/workflow-definition/{WORKFLOW_CODE}/release").mock(return_value=ok(True))
    mock.post(f"{P}/schedules/list").mock(return_value=ok([{"id": 9, "workflowDefinitionCode": WORKFLOW_CODE}]))
    sched_online = mock.post(f"{P}/schedules/9/online").mock(return_value=ok(True))

    is_error, text = await call(server, "update_workflow", {"workflow": "etl", "remove_tasks": ["extract"]})
    assert is_error and "ONLINE" in text and not put.called

    await call_json(server, "update_workflow", {"workflow": "etl", "remove_tasks": ["extract"], "auto_release": True})
    req = put.calls.last.request
    assert [t["name"] for t in form_json(req, "taskDefinitionJson")] == ["load"]
    assert _relations(form_json(req, "taskRelationJson")) == [(0, 222)]
    assert [form(c.request)["releaseState"] for c in release.calls] == ["OFFLINE", "ONLINE"]
    assert sched_online.called


async def test_start_workflow(server, mock):
    _mock_lookup(mock)
    start = mock.post(f"{P}/executors/start-workflow-instance").mock(return_value=ok([4242]))
    data = await call_json(
        server,
        "start_workflow",
        {"workflow": "etl", "params": {"dt": "2025-01-01"}, "start_tasks": ["load"], "dry_run": True},
    )
    assert data == {"workflowCode": WORKFLOW_CODE, "workflowInstanceIds": [4242]}
    body = form(start.calls.last.request)
    assert body["workflowDefinitionCode"] == str(WORKFLOW_CODE)
    assert body["execType"] == "START_PROCESS" and body["scheduleTime"] == ""
    assert body["startNodeList"] == "222" and body["taskDependType"] == "TASK_POST"
    assert json.loads(body["startParams"]) == {"dt": "2025-01-01"}
    assert body["dryRun"] == "1" and body["tenantCode"] == "default" and body["workerGroup"] == "default"
    assert "warningGroupId" not in body

    is_error, text = await call(server, "start_workflow", {"workflow": "etl", "start_tasks": ["nope"]})
    assert is_error and "not found" in text


async def test_start_workflow_reports_ds_error(server, mock):
    _mock_lookup(mock)
    mock.post(f"{P}/executors/start-workflow-instance").mock(
        return_value=err(50004, "workflow definition etl is not online")
    )
    is_error, text = await call(server, "start_workflow", {"workflow": "etl"})
    assert is_error and "50004" in text and "not online" in text


async def test_backfill_workflow(server, mock):
    _mock_lookup(mock)
    start = mock.post(f"{P}/executors/start-workflow-instance").mock(return_value=ok(None))
    await call_json(
        server,
        "backfill_workflow",
        {"workflow": "etl", "start_date": "2025-01-01 00:00:00", "end_date": "2025-01-07 00:00:00",
         "run_mode": "RUN_MODE_PARALLEL", "parallelism": 3},
    )
    body = form(start.calls.last.request)
    assert body["execType"] == "COMPLEMENT_DATA"
    assert json.loads(body["scheduleTime"]) == {
        "complementStartDate": "2025-01-01 00:00:00",
        "complementEndDate": "2025-01-07 00:00:00",
    }
    assert body["runMode"] == "RUN_MODE_PARALLEL" and body["expectedParallelismNumber"] == "3"

    await call_json(server, "backfill_workflow", {"workflow": "etl", "dates": ["2025-01-01 00:00:00", "2025-01-03 00:00:00"]})
    assert json.loads(form(start.calls.last.request)["scheduleTime"]) == {
        "complementScheduleDateList": "2025-01-01 00:00:00,2025-01-03 00:00:00"
    }


async def test_instances_and_control(server, mock):
    mock.get(f"{P}/workflow-instances/77").mock(
        return_value=ok({"id": 77, "state": "FAILURE", "workflowDefinitionCode": WORKFLOW_CODE, "dagData": {"huge": 1}})
    )
    mock.get(f"{P}/workflow-instances/77/tasks").mock(
        return_value=ok({"workflowInstanceState": "FAILURE", "taskList": [
            {"id": 1, "name": "extract", "state": "SUCCESS", "taskParams": "..."},
            {"id": 2, "name": "load", "state": "FAILURE"},
        ]})
    )
    data = await call_json(server, "get_workflow_instance", {"instance_id": 77})
    assert data["instance"] == {"id": 77, "state": "FAILURE", "workflowDefinitionCode": WORKFLOW_CODE}
    assert [t["name"] for t in data["tasks"]] == ["extract", "load"]

    waited = await call_json(server, "wait_for_workflow_instance", {"instance_id": 77, "timeout_seconds": 1})
    assert waited["finished"] is True and "get_task_log" in waited["hint"]

    execute = mock.post(f"{P}/executors/execute").mock(return_value=ok(None))
    await call_json(server, "control_workflow_instance", {"instance_id": 77, "action": "START_FAILURE_TASK_PROCESS"})
    assert form(execute.calls.last.request) == {"workflowInstanceId": "77", "executeType": "START_FAILURE_TASK_PROCESS"}

    _mock_lookup(mock)
    rerun = mock.post(f"{P}/executors/execute-task").mock(return_value=ok(None))
    await call_json(server, "rerun_task", {"instance_id": 77, "task": "load", "scope": "TASK_POST"})
    assert form(rerun.calls.last.request) == {"workflowInstanceId": "77", "startNodeList": "222", "taskDependType": "TASK_POST"}


async def test_schedules(server, mock):
    _mock_lookup(mock)
    create = mock.post(f"{P}/schedules").mock(return_value=ok({"id": 9, "crontab": "0 0 2 * * ? *", "releaseState": "OFFLINE"}))
    online = mock.post(f"{P}/schedules/9/online").mock(return_value=ok(True))
    data = await call_json(server, "create_schedule", {"workflow": "etl", "crontab": "0 0 2 * * ? *", "online": True})
    assert data["releaseState"] == "ONLINE" and online.called
    body = form(create.calls.last.request)
    schedule = json.loads(body["schedule"])
    assert schedule["crontab"] == "0 0 2 * * ? *" and schedule["timezoneId"] == "Asia/Shanghai"
    assert schedule["startTime"] < schedule["endTime"]

    existing = {
        "id": 9, "workflowDefinitionCode": WORKFLOW_CODE, "crontab": "0 0 2 * * ? *", "timezoneId": "UTC",
        "startTime": "2025-01-01 00:00:00", "endTime": "2125-01-01 00:00:00", "releaseState": "ONLINE",
        "failureStrategy": "END", "warningType": "NONE", "warningGroupId": 0, "workflowInstancePriority": "HIGH",
        "workerGroup": "etl", "tenantCode": "hadoop", "environmentCode": -1,
    }
    mock.post(f"{P}/schedules/list").mock(return_value=ok([existing]))
    offline = mock.post(f"{P}/schedules/9/offline").mock(return_value=ok(True))
    put = mock.put(f"{P}/schedules/9").mock(return_value=ok({"id": 9}))

    is_error, text = await call(server, "update_schedule", {"workflow": "etl", "crontab": "0 30 3 * * ? *"})
    assert is_error and "ONLINE" in text

    await call_json(server, "update_schedule", {"workflow": "etl", "crontab": "0 30 3 * * ? *", "auto_release": True})
    body = form(put.calls.last.request)
    assert json.loads(body["schedule"]) == {
        "startTime": "2025-01-01 00:00:00", "endTime": "2125-01-01 00:00:00",
        "crontab": "0 30 3 * * ? *", "timezoneId": "UTC",
    }
    assert body["workerGroup"] == "etl" and body["tenantCode"] == "hadoop" and body["failureStrategy"] == "END"
    assert offline.called and online.call_count == 2

    await call_json(server, "set_schedule_state", {"workflow": "etl", "online": False})
    assert offline.call_count == 2
