"""Turn a compact, LLM-friendly task list into DolphinScheduler workflow JSON (and back)."""

from __future__ import annotations

import json
from collections import defaultdict, deque
from typing import Any, Literal

from pydantic import AliasChoices, BaseModel, ConfigDict, Field, ValidationError

# Task types whose main parameter is `rawScript`.
SCRIPT_TASK_TYPES = {"SHELL", "PYTHON"}

# Keys of a task definition that are sent back on create/update.
TASK_DEFINITION_KEYS = (
    "code",
    "version",
    "name",
    "description",
    "taskType",
    "taskParams",
    "flag",
    "taskPriority",
    "workerGroup",
    "environmentCode",
    "failRetryTimes",
    "failRetryInterval",
    "timeoutFlag",
    "timeoutNotifyStrategy",
    "timeout",
    "delayTime",
    "taskGroupId",
    "taskGroupPriority",
    "cpuQuota",
    "memoryMax",
    "taskExecuteType",
)

RELATION_KEYS = (
    "name",
    "preTaskCode",
    "preTaskVersion",
    "postTaskCode",
    "postTaskVersion",
    "conditionType",
    "conditionParams",
)


class TaskSpec(BaseModel):
    """One task in the simplified workflow format accepted by create_workflow / update_workflow."""

    model_config = ConfigDict(extra="forbid")

    name: str = Field(min_length=1)
    type: str = Field(default="SHELL", validation_alias=AliasChoices("type", "task_type", "taskType"))
    script: str | None = Field(
        default=None, validation_alias=AliasChoices("script", "raw_script", "rawScript")
    )
    params: dict[str, Any] | None = Field(
        default=None, validation_alias=AliasChoices("params", "task_params", "taskParams")
    )
    upstream: list[str] | None = Field(
        default=None, validation_alias=AliasChoices("upstream", "deps", "depends_on", "dependsOn")
    )
    description: str | None = None
    worker_group: str | None = Field(
        default=None, validation_alias=AliasChoices("worker_group", "workerGroup")
    )
    environment_code: int | None = Field(
        default=None, validation_alias=AliasChoices("environment_code", "environmentCode")
    )
    fail_retry_times: int | None = Field(
        default=None, ge=0, validation_alias=AliasChoices("fail_retry_times", "failRetryTimes", "retries")
    )
    fail_retry_interval: int | None = Field(
        default=None, ge=0, validation_alias=AliasChoices("fail_retry_interval", "failRetryInterval")
    )
    timeout: int | None = Field(default=None, ge=0, description="minutes; 0 disables the timeout")
    timeout_strategy: Literal["WARN", "FAILED", "WARNFAILED"] | None = Field(
        default=None, validation_alias=AliasChoices("timeout_strategy", "timeoutNotifyStrategy")
    )
    priority: Literal["HIGHEST", "HIGH", "MEDIUM", "LOW", "LOWEST"] | None = Field(
        default=None, validation_alias=AliasChoices("priority", "taskPriority")
    )
    delay_time: int | None = Field(default=None, ge=0, validation_alias=AliasChoices("delay_time", "delayTime"))
    enabled: bool | None = Field(default=None, description="False = task is skipped (flag NO)")
    local_params: dict[str, Any] | list[dict[str, Any]] | None = Field(
        default=None, validation_alias=AliasChoices("local_params", "localParams")
    )
    task_group_id: int | None = Field(default=None, validation_alias=AliasChoices("task_group_id", "taskGroupId"))
    task_group_priority: int | None = Field(
        default=None, validation_alias=AliasChoices("task_group_priority", "taskGroupPriority")
    )
    cpu_quota: int | None = Field(default=None, validation_alias=AliasChoices("cpu_quota", "cpuQuota"))
    memory_max: int | None = Field(default=None, validation_alias=AliasChoices("memory_max", "memoryMax"))
    code: int | None = None


TASK_SPEC_HELP = (
    "Each task is an object: {name (required), type (default SHELL; e.g. SHELL, PYTHON, SQL, HTTP, "
    "SUB_WORKFLOW, DEPENDENT, CONDITIONS, SWITCH, SPARK, FLINK, DATAX, ...), script (rawScript for "
    "SHELL/PYTHON), params (raw taskParams object, merged over the defaults; required for non-script "
    "types, e.g. SQL: {type: 'MYSQL', datasource: <id>, sql: '...', sqlType: '0'}), upstream (list of "
    "task names this task depends on), description, worker_group, environment_code, fail_retry_times, "
    "fail_retry_interval (minutes), timeout (minutes, 0=off), timeout_strategy (WARN|FAILED|WARNFAILED), "
    "priority (HIGHEST|HIGH|MEDIUM|LOW|LOWEST), delay_time (minutes), enabled (false = skip), "
    "local_params ({name: value} or DS property list), task_group_id, task_group_priority, cpu_quota, "
    "memory_max}."
)


def parse_task_specs(tasks: list[dict[str, Any]]) -> list[TaskSpec]:
    specs: list[TaskSpec] = []
    for i, raw in enumerate(tasks):
        if not isinstance(raw, dict):
            raise ValueError(f"tasks[{i}] must be an object, got {type(raw).__name__}")
        try:
            spec = TaskSpec.model_validate(raw)
        except ValidationError as exc:
            label = raw.get("name") or f"#{i}"
            errors = "; ".join(
                f"{'.'.join(str(p) for p in e['loc']) or '<task>'}: {e['msg']}" for e in exc.errors()
            )
            raise ValueError(f"Invalid task {label!r}: {errors}. {TASK_SPEC_HELP}") from None
        spec.type = spec.type.strip().upper()
        specs.append(spec)
    names = [s.name for s in specs]
    dupes = sorted({n for n in names if names.count(n) > 1})
    if dupes:
        raise ValueError(f"Duplicate task names: {', '.join(dupes)}")
    return specs


def property_list(values: dict[str, Any] | list[dict[str, Any]] | None) -> list[dict[str, Any]]:
    """{k: v} -> DolphinScheduler Property list (IN / VARCHAR). Lists are passed through."""
    if values is None:
        return []
    if isinstance(values, list):
        return values
    return [
        {"prop": str(k), "direct": "IN", "type": "VARCHAR", "value": "" if v is None else str(v)}
        for k, v in values.items()
    ]


def _loads(value: Any) -> Any:
    if isinstance(value, str):
        try:
            return json.loads(value)
        except ValueError:
            return value
    return value


def clean_task_definition(task: dict[str, Any]) -> dict[str, Any]:
    out = {k: task.get(k) for k in TASK_DEFINITION_KEYS if k in task}
    out["taskParams"] = _loads(out.get("taskParams")) or {}
    return out


def new_task_definition(code: int, default_worker_group: str) -> dict[str, Any]:
    return {
        "code": code,
        "version": 0,
        "name": "",
        "description": "",
        "taskType": "SHELL",
        "taskParams": {"localParams": [], "resourceList": []},
        "flag": "YES",
        "taskPriority": "MEDIUM",
        "workerGroup": default_worker_group,
        "environmentCode": -1,
        "failRetryTimes": 0,
        "failRetryInterval": 1,
        "timeoutFlag": "CLOSE",
        "timeoutNotifyStrategy": None,
        "timeout": 0,
        "delayTime": 0,
        "taskGroupId": 0,
        "taskGroupPriority": 0,
        "cpuQuota": -1,
        "memoryMax": -1,
        "taskExecuteType": "BATCH",
    }


def apply_spec(base: dict[str, Any], spec: TaskSpec) -> dict[str, Any]:
    """Overlay the fields the caller actually set in `spec` onto a task definition."""
    task = dict(base)
    task["taskParams"] = dict(_loads(task.get("taskParams")) or {})
    given = spec.model_fields_set

    task["name"] = spec.name
    if "type" in given or not task.get("taskType"):
        task["taskType"] = spec.type
    simple = {
        "description": "description",
        "worker_group": "workerGroup",
        "environment_code": "environmentCode",
        "fail_retry_times": "failRetryTimes",
        "fail_retry_interval": "failRetryInterval",
        "priority": "taskPriority",
        "delay_time": "delayTime",
        "task_group_id": "taskGroupId",
        "task_group_priority": "taskGroupPriority",
        "cpu_quota": "cpuQuota",
        "memory_max": "memoryMax",
    }
    for attr, key in simple.items():
        value = getattr(spec, attr)
        if attr in given and value is not None:
            task[key] = value
    if "enabled" in given and spec.enabled is not None:
        task["flag"] = "YES" if spec.enabled else "NO"
    if "timeout" in given and spec.timeout is not None:
        task["timeout"] = spec.timeout
        task["timeoutFlag"] = "OPEN" if spec.timeout > 0 else "CLOSE"
    if task.get("timeoutFlag") == "OPEN":
        if "timeout_strategy" in given and spec.timeout_strategy:
            task["timeoutNotifyStrategy"] = spec.timeout_strategy
        elif not task.get("timeoutNotifyStrategy"):
            task["timeoutNotifyStrategy"] = "WARN"
    else:
        task["timeoutNotifyStrategy"] = None

    params = task["taskParams"]
    if spec.params:
        params.update(spec.params)
    if spec.script is not None:
        params["rawScript"] = spec.script
    if "local_params" in given:
        params["localParams"] = property_list(spec.local_params)
    params.setdefault("localParams", [])
    params.setdefault("resourceList", [])

    if task["taskType"] in SCRIPT_TASK_TYPES and not str(params.get("rawScript", "")).strip():
        raise ValueError(f"Task {spec.name!r} ({task['taskType']}) needs a non-empty `script`")
    return task


def _check_acyclic(names: list[str], upstream: dict[str, list[str]]) -> None:
    indeg = {n: 0 for n in names}
    children: dict[str, list[str]] = defaultdict(list)
    for node, ups in upstream.items():
        for up in ups:
            indeg[node] += 1
            children[up].append(node)
    queue = deque(n for n in names if indeg[n] == 0)
    seen = 0
    while queue:
        n = queue.popleft()
        seen += 1
        for c in children[n]:
            indeg[c] -= 1
            if indeg[c] == 0:
                queue.append(c)
    if seen != len(names):
        cyclic = sorted(n for n in names if indeg[n] > 0)
        raise ValueError(f"Task dependencies contain a cycle involving: {', '.join(cyclic)}")


def build_relations(
    tasks: list[dict[str, Any]],
    upstream_by_name: dict[str, list[str]],
    existing_relations: dict[tuple[int, int], dict[str, Any]] | None = None,
) -> list[dict[str, Any]]:
    """Every task gets one relation per upstream task, or a single root relation (pre=0)."""
    code_by_name = {t["name"]: t["code"] for t in tasks}
    version_by_code = {t["code"]: t.get("version") or 0 for t in tasks}
    names = [t["name"] for t in tasks]
    for name, ups in upstream_by_name.items():
        for up in ups:
            if up not in code_by_name:
                raise ValueError(f"Task {name!r} depends on unknown task {up!r}")
            if up == name:
                raise ValueError(f"Task {name!r} cannot depend on itself")
    _check_acyclic(names, upstream_by_name)

    existing_relations = existing_relations or {}
    relations: list[dict[str, Any]] = []
    for task in tasks:
        post = task["code"]
        pres = [code_by_name[u] for u in dict.fromkeys(upstream_by_name.get(task["name"], []))] or [0]
        for pre in pres:
            old = existing_relations.get((pre, post), {})
            relations.append(
                {
                    "name": old.get("name") or "",
                    "preTaskCode": pre,
                    "preTaskVersion": version_by_code.get(pre, 0) if pre else 0,
                    "postTaskCode": post,
                    "postTaskVersion": version_by_code.get(post, 0),
                    "conditionType": old.get("conditionType") or "NONE",
                    "conditionParams": _loads(old.get("conditionParams")) or {},
                }
            )
    return relations


def layout_locations(
    tasks: list[dict[str, Any]],
    upstream_by_name: dict[str, list[str]],
    keep: dict[int, dict[str, Any]] | None = None,
) -> list[dict[str, Any]]:
    """Simple left-to-right layered layout so the DAG renders nicely in the web UI."""
    keep = keep or {}
    depth: dict[str, int] = {}

    def level(name: str, stack: frozenset[str] = frozenset()) -> int:
        if name in depth:
            return depth[name]
        ups = [u for u in upstream_by_name.get(name, []) if u not in stack]
        d = 0 if not ups else 1 + max(level(u, stack | {name}) for u in ups)
        depth[name] = d
        return d

    rows: dict[int, int] = defaultdict(int)
    locations = []
    for task in tasks:
        d = level(task["name"])
        row = rows[d]
        rows[d] += 1
        old = keep.get(task["code"])
        if old and "x" in old and "y" in old:
            x, y = old["x"], old["y"]
        else:
            x, y = 80 + d * 280, 80 + row * 120
        locations.append({"taskCode": task["code"], "x": x, "y": y})
    return locations


def upstream_from_relations(
    relations: list[dict[str, Any]], name_by_code: dict[int, str]
) -> dict[str, list[str]]:
    upstream: dict[str, list[str]] = defaultdict(list)
    for rel in relations:
        pre, post = int(rel.get("preTaskCode") or 0), int(rel.get("postTaskCode") or 0)
        if post in name_by_code:
            upstream.setdefault(name_by_code[post], [])
            if pre and pre in name_by_code:
                upstream[name_by_code[post]].append(name_by_code[pre])
    return dict(upstream)


def summarize_dag(dag: dict[str, Any], include_params: bool = True) -> dict[str, Any]:
    """Condense the DagData returned by the API into something easy to read."""
    wf = dag.get("workflowDefinition") or {}
    tasks = dag.get("taskDefinitionList") or []
    relations = dag.get("workflowTaskRelationList") or []
    name_by_code = {int(t["code"]): t.get("name") for t in tasks if t.get("code")}
    upstream = upstream_from_relations(relations, name_by_code)

    global_params = wf.get("globalParamList")
    if global_params is None:
        global_params = _loads(wf.get("globalParams")) or []

    summary_tasks = []
    for t in tasks:
        item = {
            "code": t.get("code"),
            "version": t.get("version"),
            "name": t.get("name"),
            "type": t.get("taskType"),
            "upstream": upstream.get(t.get("name"), []),
            "description": t.get("description") or "",
            "workerGroup": t.get("workerGroup"),
            "environmentCode": t.get("environmentCode"),
            "failRetryTimes": t.get("failRetryTimes"),
            "failRetryInterval": t.get("failRetryInterval"),
            "timeout": t.get("timeout") if t.get("timeoutFlag") == "OPEN" else 0,
            "timeoutStrategy": t.get("timeoutNotifyStrategy"),
            "priority": t.get("taskPriority"),
            "delayTime": t.get("delayTime"),
            "enabled": t.get("flag") != "NO",
        }
        if include_params:
            item["taskParams"] = _loads(t.get("taskParams"))
        summary_tasks.append(item)

    schedule = wf.get("schedule")
    return {
        "workflow": {
            "code": wf.get("code"),
            "name": wf.get("name"),
            "version": wf.get("version"),
            "projectCode": wf.get("projectCode"),
            "projectName": wf.get("projectName"),
            "releaseState": wf.get("releaseState"),
            "scheduleReleaseState": wf.get("scheduleReleaseState"),
            "description": wf.get("description") or "",
            "globalParams": global_params,
            "timeout": wf.get("timeout"),
            "executionType": wf.get("executionType"),
            "userName": wf.get("userName"),
            "createTime": wf.get("createTime"),
            "updateTime": wf.get("updateTime"),
            **({"schedule": schedule} if schedule else {}),
        },
        "tasks": summary_tasks,
    }
