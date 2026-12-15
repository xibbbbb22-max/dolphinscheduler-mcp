"""MCP tools for Apache DolphinScheduler 3.4.x."""

import asyncio
import functools
import json
import logging
import os
import re
import time
from collections import deque
from datetime import datetime
from typing import Annotated, Any, Literal

from pydantic import BeforeValidator, Field

from . import __version__
from .client import DolphinSchedulerClient, DolphinSchedulerError
from .compat import MCP_SDK_MAJOR, Server, ToolAnnotations, ToolError
from .config import Settings
from .workflow import (
    TASK_SPEC_HELP,
    apply_spec,
    build_relations,
    clean_task_definition,
    layout_locations,
    new_task_definition,
    parse_task_specs,
    property_list,
    summarize_dag,
    upstream_from_relations,
)

logger = logging.getLogger(__name__)

INSTRUCTIONS = """\
Tools for Apache DolphinScheduler 3.4.x (workflow scheduling platform).

Identifiers: `project` and `workflow` accept a name or a numeric code. Workflow / task instances
are addressed by integer id. Time strings use "yyyy-MM-dd HH:mm:ss".

Typical flows:
- Explore: list_projects -> list_workflows -> get_workflow.
- Build: create_workflow (tasks + upstream deps) -> release_workflow ONLINE -> start_workflow
  or create_schedule (Quartz cron, 7 fields, e.g. "0 0 2 * * ? *").
- Change: update_workflow (tasks are upserted by name; pass auto_release=true if it is ONLINE).
- Troubleshoot: list_workflow_instances(state=FAILURE) -> get_workflow_instance (task list)
  -> get_task_log(task_instance_id, tail=200) -> control_workflow_instance / rerun_task.
A workflow must be ONLINE to run or schedule, and OFFLINE to edit or delete. A schedule must be
OFFLINE to edit or delete.
"""


# --------------------------------------------------------------------------- helpers
def _to_str(value: Any) -> Any:
    if isinstance(value, bool):
        return value
    if isinstance(value, (int, float)):
        return str(int(value))
    return value


ProjectArg = Annotated[
    str,
    BeforeValidator(_to_str),
    Field(description="Project name or project code. May be omitted when DS_DEFAULT_PROJECT is set."),
]
WorkflowArg = Annotated[
    str, BeforeValidator(_to_str), Field(description="Workflow definition name or code.")
]
PageNo = Annotated[int, Field(ge=1, description="Page number, starting at 1.")]
PageSize = Annotated[int, Field(ge=1, le=500, description="Items per page.")]

Priority = Literal["HIGHEST", "HIGH", "MEDIUM", "LOW", "LOWEST"]
FailureStrategy = Literal["CONTINUE", "END"]
WarningType = Literal["NONE", "SUCCESS", "FAILURE", "ALL"]
WorkflowState = Literal[
    "",
    "SUBMITTED_SUCCESS",
    "RUNNING_EXECUTION",
    "READY_PAUSE",
    "PAUSE",
    "READY_STOP",
    "STOP",
    "FAILURE",
    "SUCCESS",
    "SERIAL_WAIT",
    "FAILOVER",
]
TaskState = Literal[
    "",
    "SUBMITTED_SUCCESS",
    "RUNNING_EXECUTION",
    "PAUSE",
    "FAILURE",
    "SUCCESS",
    "NEED_FAULT_TOLERANCE",
    "KILL",
    "DELAY_EXECUTION",
    "FORCED_SUCCESS",
    "DISPATCH",
]
FINISHED_WORKFLOW_STATES = {"PAUSE", "STOP", "FAILURE", "SUCCESS"}

PROJECT_FIELDS = ("code", "name", "description", "userName", "defCount", "instRunningCount", "createTime", "updateTime")
WORKFLOW_FIELDS = (
    "code",
    "name",
    "version",
    "releaseState",
    "scheduleReleaseState",
    "description",
    "executionType",
    "userName",
    "modifyBy",
    "createTime",
    "updateTime",
)
WORKFLOW_INSTANCE_FIELDS = (
    "id",
    "name",
    "workflowDefinitionCode",
    "workflowDefinitionVersion",
    "state",
    "commandType",
    "runTimes",
    "scheduleTime",
    "startTime",
    "endTime",
    "duration",
    "host",
    "executorName",
    "workerGroup",
    "tenantCode",
    "dryRun",
    "isSubWorkflow",
)
WORKFLOW_INSTANCE_DETAIL_FIELDS = WORKFLOW_INSTANCE_FIELDS + (
    "projectCode",
    "failureStrategy",
    "warningType",
    "warningGroupId",
    "taskDependType",
    "workflowInstancePriority",
    "environmentCode",
    "timeout",
    "commandParam",
    "globalParams",
    "varPool",
    "restartTime",
    "commandStartTime",
)
TASK_INSTANCE_FIELDS = (
    "id",
    "name",
    "taskType",
    "taskCode",
    "state",
    "workflowInstanceId",
    "workflowInstanceName",
    "submitTime",
    "startTime",
    "endTime",
    "duration",
    "host",
    "retryTimes",
    "maxRetryTimes",
    "executorName",
    "dryRun",
)
SCHEDULE_FIELDS = (
    "id",
    "workflowDefinitionCode",
    "workflowDefinitionName",
    "crontab",
    "timezoneId",
    "startTime",
    "endTime",
    "releaseState",
    "failureStrategy",
    "warningType",
    "warningGroupId",
    "workflowInstancePriority",
    "workerGroup",
    "tenantCode",
    "environmentCode",
    "userName",
    "updateTime",
)


def _pick(item: Any, fields: tuple[str, ...]) -> Any:
    if not isinstance(item, dict):
        return item
    return {k: item[k] for k in fields if k in item}


def _page(data: Any, fields: tuple[str, ...] | None, raw: bool = False) -> Any:
    """Normalize a DolphinScheduler PageInfo into {total, pageNo, ..., items}."""
    if not isinstance(data, dict) or "totalList" not in data:
        return data
    items = data.get("totalList") or []
    if fields and not raw:
        items = [_pick(i, fields) for i in items]
    return {
        "total": data.get("total"),
        "pageNo": data.get("currentPage") or data.get("pageNo"),
        "pageSize": data.get("pageSize"),
        "totalPage": data.get("totalPage"),
        "items": items,
    }


def _json_list(value: Any) -> list[Any]:
    """Parse a JSON array that the API may return either as a string or already decoded."""
    if isinstance(value, list):
        return value
    if isinstance(value, str) and value.strip():
        try:
            parsed = json.loads(value)
        except ValueError:
            return []
        return parsed if isinstance(parsed, list) else []
    return []


def _norm_path(path: str) -> str:
    """'hdfs://ns/a//b/' -> '/a/b'; 'file:////tmp/x' -> '/tmp/x' (for prefix comparisons only)."""
    path = re.sub(r"^[A-Za-z][\w+.-]*://[^/]*", "", path.strip())
    return re.sub(r"/+", "/", path).rstrip("/")


def _dump(value: Any) -> str:
    if isinstance(value, str):
        return value
    return json.dumps(value, ensure_ascii=False, indent=2, default=str)


def _now() -> str:
    return datetime.now().strftime("%Y-%m-%d %H:%M:%S")


def _years_later(years: int) -> str:
    now = datetime.now()
    try:
        later = now.replace(year=now.year + years)
    except ValueError:  # Feb 29
        later = now.replace(year=now.year + years, day=28)
    return later.strftime("%Y-%m-%d %H:%M:%S")


READ = ToolAnnotations(readOnlyHint=True, destructiveHint=False, openWorldHint=True)
WRITE = ToolAnnotations(readOnlyHint=False, destructiveHint=False, openWorldHint=True)
DESTRUCTIVE = ToolAnnotations(readOnlyHint=False, destructiveHint=True, openWorldHint=True)


# --------------------------------------------------------------------------- server
def create_server(settings: Settings, client: DolphinSchedulerClient | None = None) -> Any:
    """Build the MCP server. Write tools are skipped when settings.read_only is true."""
    ds = client or DolphinSchedulerClient(settings)
    server = Server(name="dolphinscheduler", instructions=INSTRUCTIONS)
    server.ds_client = ds  # type: ignore[attr-defined]

    def tool(kind: str = "read", title: str | None = None):
        annotations = {"read": READ, "write": WRITE, "destructive": DESTRUCTIVE}[kind]

        def decorator(fn):
            if kind != "read" and settings.read_only:
                return fn

            @functools.wraps(fn)
            async def wrapper(*args, **kwargs):
                try:
                    result = await fn(*args, **kwargs)
                except (DolphinSchedulerError, ValueError) as exc:
                    raise ToolError(str(exc)) from exc
                return _dump(result)

            server.tool(
                name=fn.__name__,
                title=title,
                annotations=annotations,
                structured_output=False,
            )(wrapper)
            return fn

        return decorator

    async def project_code(project: str) -> int:
        return await ds.resolve_project(project)

    async def workflow_code(pc: int, workflow: str) -> int:
        return await ds.resolve_workflow(pc, workflow)

    async def task_codes_by_name(pc: int, wc: int, tasks: list[str]) -> list[int]:
        """Resolve task names (or codes) inside a workflow to task codes."""
        if not tasks:
            return []
        dag = await ds.get_dag(pc, wc)
        by_name = {t.get("name"): int(t["code"]) for t in dag.get("taskDefinitionList") or []}
        codes_in_dag = set(by_name.values())
        result = []
        for t in tasks:
            key = str(t).strip()
            if key in by_name:
                result.append(by_name[key])
            elif key.isdigit() and int(key) in codes_in_dag:
                result.append(int(key))
            else:
                raise ValueError(
                    f"Task {key!r} not found in workflow {wc}. Tasks: {', '.join(map(str, by_name)) or 'none'}"
                )
        return result

    async def find_schedule(pc: int, schedule_id: int, workflow: str) -> dict[str, Any]:
        if not schedule_id and not str(workflow).strip():
            raise ValueError("Pass either `schedule_id` or `workflow`")
        wc = await workflow_code(pc, workflow) if str(workflow).strip() and not schedule_id else 0
        schedules = await ds.post(f"projects/{pc}/schedules/list") or []
        for s in schedules:
            if schedule_id and int(s.get("id") or 0) == schedule_id:
                return s
            if wc and int(s.get("workflowDefinitionCode") or 0) == wc:
                return s
        target = f"id {schedule_id}" if schedule_id else f"workflow {workflow!r}"
        raise ValueError(f"No schedule found for {target} in project {pc}")

    async def resolve_timezone(timezone: str) -> str:
        """Explicit value, else DS_DEFAULT_TIMEZONE, else the DolphinScheduler user's time zone."""
        if timezone or settings.default_timezone:
            return timezone or settings.default_timezone
        info = await ds.get("users/get-user-info") or {}
        return info.get("timeZone") or "UTC"

    def run_options(
        worker_group: str, tenant_code: str, environment_code: int, warning_group_id: int
    ) -> dict[str, Any]:
        return {
            "workerGroup": worker_group or settings.default_worker_group,
            "tenantCode": tenant_code or settings.default_tenant,
            "environmentCode": environment_code,
            "warningGroupId": warning_group_id or None,
        }

    # ======================================================================= read tools
    @tool(title="Current user & connection check")
    async def get_current_user() -> Any:
        """Return the DolphinScheduler user behind the configured credentials. Use it to verify
        connectivity and permissions (userType ADMIN_USER vs GENERAL_USER, tenant, time zone)."""
        info = await ds.get("users/get-user-info") or {}
        user = _pick(
            info,
            ("id", "userName", "userType", "email", "phone", "tenantId", "tenantCode", "queue",
             "queueName", "timeZone", "state", "createTime"),
        )
        return {
            "user": user,
            "server": {
                "api_url": settings.api_url,
                "auth": settings.describe_auth(),
                "read_only": settings.read_only,
                "default_project": settings.default_project,
                "mcp_server_version": __version__,
                "mcp_sdk_major": MCP_SDK_MAJOR,
            },
        }

    @tool(title="List projects")
    async def list_projects(search: str = "", page_no: PageNo = 1, page_size: PageSize = 50) -> Any:
        """List projects visible to the current user (code, name, workflow count, ...)."""
        data = await ds.get("projects", searchVal=search or None, pageNo=page_no, pageSize=page_size)
        return _page(data, PROJECT_FIELDS)

    @tool(title="Get project")
    async def get_project(project: ProjectArg = "") -> Any:
        """Get details of one project."""
        pc = await project_code(project)
        return await ds.get(f"projects/{pc}")

    @tool(title="List workflows")
    async def list_workflows(
        project: ProjectArg = "",
        search: str = "",
        page_no: PageNo = 1,
        page_size: PageSize = 50,
    ) -> Any:
        """List workflow definitions in a project with release state and schedule state."""
        pc = await project_code(project)
        data = await ds.get(
            f"projects/{pc}/workflow-definition",
            searchVal=search or None,
            pageNo=page_no,
            pageSize=page_size,
        )
        page = _page(data, None)
        if isinstance(page, dict) and "items" in page:
            items = []
            for wf in page["items"]:
                item = _pick(wf, WORKFLOW_FIELDS)
                schedule = wf.get("schedule") if isinstance(wf, dict) else None
                if isinstance(schedule, dict) and schedule.get("crontab"):
                    item["crontab"] = schedule.get("crontab")
                items.append(item)
            page["items"] = items
        return page

    @tool(title="Get workflow definition (DAG)")
    async def get_workflow(
        workflow: WorkflowArg,
        project: ProjectArg = "",
        include_task_params: Annotated[
            bool, Field(description="Include each task's taskParams (scripts, SQL, ...).")
        ] = True,
        raw: Annotated[bool, Field(description="Return the unmodified API response (DagData).")] = False,
    ) -> Any:
        """Get a workflow definition: metadata, global params, and its tasks with upstream dependencies."""
        pc = await project_code(project)
        wc = await workflow_code(pc, workflow)
        dag = await ds.get_dag(pc, wc)
        return dag if raw else summarize_dag(dag, include_params=include_task_params)

    @tool(title="List workflow instances (runs)")
    async def list_workflow_instances(
        project: ProjectArg = "",
        workflow: Annotated[str, BeforeValidator(_to_str), Field(description="Filter by workflow name or code.")] = "",
        state: Annotated[WorkflowState, Field(description="Filter by state, e.g. FAILURE or RUNNING_EXECUTION.")] = "",
        search: Annotated[str, Field(description="Filter by instance name.")] = "",
        executor: str = "",
        host: str = "",
        start_date: Annotated[str, Field(description="yyyy-MM-dd HH:mm:ss")] = "",
        end_date: Annotated[str, Field(description="yyyy-MM-dd HH:mm:ss")] = "",
        page_no: PageNo = 1,
        page_size: PageSize = 20,
    ) -> Any:
        """List workflow instances (runs), newest first."""
        pc = await project_code(project)
        wc = await workflow_code(pc, workflow) if str(workflow).strip() else None
        data = await ds.get(
            f"projects/{pc}/workflow-instances",
            workflowDefinitionCode=wc,
            stateType=state or None,
            searchVal=search or None,
            executorName=executor or None,
            host=host or None,
            startDate=start_date or None,
            endDate=end_date or None,
            pageNo=page_no,
            pageSize=page_size,
        )
        return _page(data, WORKFLOW_INSTANCE_FIELDS)

    @tool(title="Get workflow instance")
    async def get_workflow_instance(
        instance_id: Annotated[int, Field(description="Workflow instance id.")],
        project: ProjectArg = "",
        include_tasks: Annotated[bool, Field(description="Also list the task instances of this run.")] = True,
    ) -> Any:
        """Get a workflow instance (state, params, timing) and, by default, its task instances."""
        pc = await project_code(project)
        inst = await ds.get(f"projects/{pc}/workflow-instances/{instance_id}") or {}
        result: dict[str, Any] = {"instance": _pick(inst, WORKFLOW_INSTANCE_DETAIL_FIELDS)}
        if include_tasks:
            tasks = await ds.get(f"projects/{pc}/workflow-instances/{instance_id}/tasks") or {}
            task_list = tasks.get("taskList") if isinstance(tasks, dict) else tasks
            result["tasks"] = [_pick(t, TASK_INSTANCE_FIELDS) for t in task_list or []]
        return result

    @tool(title="Wait for workflow instance to finish")
    async def wait_for_workflow_instance(
        instance_id: Annotated[int, Field(description="Workflow instance id.")],
        project: ProjectArg = "",
        timeout_seconds: Annotated[
            int,
            Field(ge=1, le=3600, description="Give up after this long (keep it below the MCP client's tool timeout)."),
        ] = 50,
        poll_interval_seconds: Annotated[int, Field(ge=1, le=60)] = 5,
    ) -> Any:
        """Poll a workflow instance until it reaches SUCCESS / FAILURE / STOP / PAUSE or the timeout
        expires. Returns the final state and any failed task instances. Call again to keep waiting."""
        pc = await project_code(project)
        deadline = time.monotonic() + timeout_seconds
        while True:
            inst = await ds.get(f"projects/{pc}/workflow-instances/{instance_id}") or {}
            state = inst.get("state")
            if state in FINISHED_WORKFLOW_STATES or time.monotonic() >= deadline:
                break
            await asyncio.sleep(min(poll_interval_seconds, max(0.0, deadline - time.monotonic())))
        finished = state in FINISHED_WORKFLOW_STATES
        result: dict[str, Any] = {
            "finished": finished,
            "instance": _pick(inst, WORKFLOW_INSTANCE_FIELDS),
        }
        if finished:
            tasks = await ds.get(f"projects/{pc}/workflow-instances/{instance_id}/tasks") or {}
            task_list = tasks.get("taskList") if isinstance(tasks, dict) else tasks
            result["tasks"] = [_pick(t, TASK_INSTANCE_FIELDS) for t in task_list or []]
            failed = [t for t in result["tasks"] if t.get("state") in ("FAILURE", "KILL", "NEED_FAULT_TOLERANCE")]
            if failed:
                result["hint"] = "Use get_task_log(task_instance_id=<id>, tail=200) to see why a task failed."
        else:
            result["hint"] = "Still running; call wait_for_workflow_instance again to keep waiting."
        return result

    @tool(title="List task instances")
    async def list_task_instances(
        project: ProjectArg = "",
        workflow_instance_id: Annotated[int, Field(description="Only tasks of this workflow instance (0 = all).")] = 0,
        workflow_instance_name: str = "",
        workflow_name: Annotated[str, Field(description="Filter by workflow definition name.")] = "",
        task_name: str = "",
        task_code: Annotated[int, Field(description="Filter by task definition code (0 = all).")] = 0,
        state: TaskState = "",
        host: str = "",
        executor: str = "",
        start_date: Annotated[str, Field(description="yyyy-MM-dd HH:mm:ss")] = "",
        end_date: Annotated[str, Field(description="yyyy-MM-dd HH:mm:ss")] = "",
        search: str = "",
        page_no: PageNo = 1,
        page_size: PageSize = 20,
    ) -> Any:
        """List task instances in a project, filtered by workflow instance, task, state or time."""
        pc = await project_code(project)
        data = await ds.get(
            f"projects/{pc}/task-instances",
            workflowInstanceId=workflow_instance_id or None,
            workflowInstanceName=workflow_instance_name or None,
            workflowDefinitionName=workflow_name or None,
            taskName=task_name or None,
            taskCode=task_code or None,
            stateType=state or None,
            host=host or None,
            executorName=executor or None,
            startDate=start_date or None,
            endDate=end_date or None,
            searchVal=search or None,
            taskExecuteType="BATCH",
            pageNo=page_no,
            pageSize=page_size,
        )
        return _page(data, TASK_INSTANCE_FIELDS)

    @tool(title="Get task instance log")
    async def get_task_log(
        task_instance_id: Annotated[int, Field(description="Task instance id.")],
        skip_lines: Annotated[int, Field(ge=0, description="Lines to skip from the start.")] = 0,
        limit: Annotated[int, Field(ge=1, le=10000, description="Max lines to return.")] = 1000,
        tail: Annotated[
            int,
            Field(ge=0, le=5000, description="If > 0, return only the last N lines (reads the log in chunks)."),
        ] = 0,
    ) -> Any:
        """Read the log of a task instance. Use tail=200 to see the error at the end of a failed task."""
        if tail <= 0:
            data = await ds.get(
                "log/detail", taskInstanceId=task_instance_id, skipLineNum=skip_lines, limit=limit
            )
            message = data.get("message") if isinstance(data, dict) else data
            return message or "(empty log)"

        chunk = 5000
        last: deque[str] = deque(maxlen=tail)
        skip = 0
        total = 0
        for _ in range(200):  # at most 1,000,000 lines
            data = await ds.get("log/detail", taskInstanceId=task_instance_id, skipLineNum=skip, limit=chunk)
            message = (data.get("message") if isinstance(data, dict) else data) or ""
            lines = message.splitlines()
            if skip == 0 and lines and lines[0].startswith("[LOG-PATH]"):
                header, lines = lines[0], lines[1:]
                last.append(header)
            last.extend(lines)
            total += len(lines)
            if len(lines) < chunk:
                break
            skip += chunk
        prefix = f"(last {len(last)} of ~{total} lines)\n" if total > tail else ""
        return prefix + "\n".join(last) if last else "(empty log)"

    @tool(title="List schedules")
    async def list_schedules(
        project: ProjectArg = "",
        workflow: Annotated[str, BeforeValidator(_to_str), Field(description="Filter by workflow name or code.")] = "",
        search: str = "",
        page_no: PageNo = 1,
        page_size: PageSize = 50,
    ) -> Any:
        """List cron schedules (timing) of a project, optionally for one workflow."""
        pc = await project_code(project)
        wc = await workflow_code(pc, workflow) if str(workflow).strip() else None
        data = await ds.get(
            f"projects/{pc}/schedules",
            workflowDefinitionCode=wc,
            searchVal=search or None,
            pageNo=page_no,
            pageSize=page_size,
        )
        return _page(data, SCHEDULE_FIELDS)

    @tool(title="Preview cron schedule")
    async def preview_schedule(
        crontab: Annotated[str, Field(description="Quartz cron with seconds, e.g. '0 0 2 * * ? *' (daily 02:00).")],
        start_time: Annotated[str, Field(description="yyyy-MM-dd HH:mm:ss (default: now)")] = "",
        end_time: Annotated[str, Field(description="yyyy-MM-dd HH:mm:ss (default: +100 years)")] = "",
        timezone: Annotated[str, Field(description="IANA zone, e.g. Asia/Shanghai (default: user's zone)")] = "",
        project: ProjectArg = "",
    ) -> Any:
        """Show the next fire times of a Quartz cron expression, to validate it before scheduling."""
        tz = await resolve_timezone(timezone)
        schedule = {
            "startTime": start_time or _now(),
            "endTime": end_time or _years_later(100),
            "crontab": crontab,
            "timezoneId": tz,
        }
        pc = 0
        if str(project).strip() or settings.default_project:
            try:
                pc = await project_code(project)
            except DolphinSchedulerError:
                pc = 0
        return await ds.post(f"projects/{pc}/schedules/preview", schedule=schedule)

    @tool(title="List worker groups")
    async def list_worker_groups() -> Any:
        """List all worker group names (used for task/run `worker_group`)."""
        return await ds.get("worker-groups/all")

    @tool(title="List tenants")
    async def list_tenants() -> Any:
        """List tenants (OS users that run tasks; used for `tenant_code`)."""
        data = await ds.get("tenants/list") or []
        return [_pick(t, ("id", "tenantCode", "queueName", "queue", "description")) for t in data]

    @tool(title="List environments")
    async def list_environments() -> Any:
        """List environments (environment_code values for tasks and runs)."""
        data = await ds.get("environment/query-environment-list") or []
        return [_pick(e, ("code", "name", "description", "workerGroups")) for e in data]

    @tool(title="List alert groups")
    async def list_alert_groups() -> Any:
        """List alert groups (warning_group_id values for runs and schedules)."""
        data = await ds.get("alert-groups/list") or []
        return [_pick(a, ("id", "groupName", "description")) for a in data]

    @tool(title="List data sources")
    async def list_datasources(search: str = "", page_no: PageNo = 1, page_size: PageSize = 50) -> Any:
        """List data sources (ids are used as `datasource` in SQL/PROCEDURE task params)."""
        data = await ds.get("datasources", searchVal=search or None, pageNo=page_no, pageSize=page_size)
        return _page(data, ("id", "name", "type", "note", "userName", "createTime", "updateTime"))

    @tool(title="List cluster servers")
    async def list_servers(
        node_type: Literal["MASTER", "WORKER", "ALERT_SERVER"] = "WORKER",
    ) -> Any:
        """List registered master / worker / alert servers with heartbeat and load info."""
        return await ds.get(f"monitor/{node_type}")

    @tool(title="Workflow & task state statistics")
    async def get_statistics(
        project: Annotated[
            str, BeforeValidator(_to_str), Field(description="Project name or code; empty = all projects.")
        ] = "",
        start_date: Annotated[str, Field(description="yyyy-MM-dd HH:mm:ss")] = "",
        end_date: Annotated[str, Field(description="yyyy-MM-dd HH:mm:ss")] = "",
    ) -> Any:
        """Count workflow instances and task instances by state (like the UI home page)."""
        pc = await project_code(project) if str(project).strip() else None
        params = {"projectCode": pc, "startDate": start_date or None, "endDate": end_date or None}
        workflow_counts, task_counts = await asyncio.gather(
            ds.get("projects/analysis/workflow-state-count", **params),
            ds.get("projects/analysis/task-state-count", **params),
        )
        return {"workflowInstances": workflow_counts, "taskInstances": task_counts}

    @tool(title="Workflow lineage")
    async def get_workflow_lineage(
        project: ProjectArg = "",
        workflow: Annotated[
            str, BeforeValidator(_to_str), Field(description="Workflow name or code; empty = whole project.")
        ] = "",
    ) -> Any:
        """Show dependencies between workflows (DEPENDENT / SUB_WORKFLOW tasks)."""
        pc = await project_code(project)
        if str(workflow).strip():
            wc = await workflow_code(pc, workflow)
            return await ds.get(f"projects/{pc}/lineages/{wc}")
        return await ds.get(f"projects/{pc}/lineages/list")

    async def resource_path(path: str) -> tuple[str, str]:
        """Return (absolute path, resource root). Relative paths are joined to the user's root."""
        path = path.strip()
        if path and ("://" in path or path.startswith("/")):
            return path, ""
        base = str(await ds.get("resources/base-dir", type="FILE") or "")
        if not path:
            return base, base
        return base.rstrip("/") + "/" + path.lstrip("/"), base

    def resource_item(item: dict[str, Any]) -> dict[str, Any]:
        is_dir = item.get("directory", item.get("isDirectory", item.get("dirctory", item.get("isDirctory"))))
        out = {
            "name": item.get("fileName") or item.get("name") or item.get("alias"),
            "fullName": item.get("fullName"),
            "isDirectory": bool(is_dir),
        }
        for key in ("size", "updateTime"):
            if key in item:
                out[key] = item[key]
        return out

    @tool(title="List resource files")
    async def list_resources(
        path: Annotated[
            str,
            Field(description="Directory to list: full path from a previous listing, or a path relative to "
                  "your resource root (e.g. 'scripts'). Empty = resource root."),
        ] = "",
        search: Annotated[str, Field(description="Only names containing this text.")] = "",
        recursive: Annotated[
            bool, Field(description="List every file under `path`, including subdirectories.")
        ] = False,
        page_no: PageNo = 1,
        page_size: PageSize = 100,
    ) -> Any:
        """List files and directories in the resource center (shell/python/sql scripts, jars, configs).
        Use the returned fullName with view_resource, or in task params (resourceList)."""
        full_name, _ = await resource_path(path)
        if recursive:
            tree = await ds.get("resources/query-by-type", type="FILE") or []
            files: list[dict[str, Any]] = []

            def walk(nodes: list[dict[str, Any]]) -> None:
                for node in nodes or []:
                    files.append(resource_item(node))
                    walk(node.get("children") or [])

            walk(tree)
            # The tree already covers the user's resource root; narrow it to `path` if one was given.
            # Compare without scheme/authority: base-dir may be "file:///x" while entries are "/x".
            prefix = _norm_path(full_name) + "/" if path.strip() else ""
            files = [
                f for f in files
                if _norm_path(str(f.get("fullName") or "")).startswith(prefix)
                and search in str(f.get("name") or "")
            ]
            start = (page_no - 1) * page_size
            return {
                "path": full_name,
                "total": len(files),
                "pageNo": page_no,
                "pageSize": page_size,
                "items": files[start : start + page_size],
            }

        data = await ds.get(
            "resources",
            fullName=full_name,
            type="FILE",
            # Always sent: DolphinScheduler 3.4.x fails with a NullPointerException when it is missing.
            searchVal=search,
            pageNo=page_no,
            pageSize=page_size,
        )
        page = _page(data, None)
        if isinstance(page, dict) and "items" in page:
            page["items"] = [resource_item(i) if isinstance(i, dict) else i for i in page["items"]]
            page = {"path": full_name, **page}
        return page

    @tool(title="View resource file")
    async def view_resource(
        path: Annotated[
            str,
            Field(description="File to read: fullName from list_resources, or a path relative to your "
                  "resource root (e.g. 'scripts/etl.sh')."),
        ],
        skip_lines: Annotated[int, Field(ge=0, description="Lines to skip from the start.")] = 0,
        limit: Annotated[int, Field(ge=1, le=10000, description="Max lines to return.")] = 500,
    ) -> Any:
        """Read a text file from the resource center. By default the server only allows these
        extensions (configurable via resource.view.suffixs): txt, log, sh, bat, conf, cfg, py, java,
        sql, xml, hql, properties, json, yml, yaml, ini, js."""
        full_name, _ = await resource_path(path)
        data = await ds.get("resources/view", fullName=full_name, skipLineNum=skip_lines, limit=limit)
        content = data.get("content") if isinstance(data, dict) else data
        if content is None or content == "":
            return f"(empty file: {full_name})"
        return f"# {full_name} (lines {skip_lines + 1}-{skip_lines + len(str(content).splitlines())})\n{content}"

    async def resource_target(path: str) -> tuple[str, str, str]:
        """Return (absolute path, currentDir to send, name) for a file/directory to create."""
        full, base = await resource_path(path)
        full = full.rstrip("/")
        if not base:
            base = str(await ds.get("resources/base-dir", type="FILE") or "")
        parent, _, name = full.rpartition("/")
        if not name or _norm_path(full) == _norm_path(base):
            raise ValueError("`path` must name a file or directory inside the resource root")
        if ".." in full.split("/"):
            raise ValueError("`path` must not contain '..'")
        # DolphinScheduler maps currentDir "/" to the user's resource root.
        current_dir = "/" if _norm_path(parent) == _norm_path(base) else parent
        return full, current_dir, name

    async def resource_exists(full: str, name: str) -> bool:
        parent = full.rpartition("/")[0]
        try:
            data = await ds.get(
                "resources", fullName=parent, type="FILE", searchVal=name, pageNo=1, pageSize=500
            )
        except DolphinSchedulerError:
            return False  # e.g. the parent directory does not exist yet
        items = (data.get("totalList") or []) if isinstance(data, dict) else []
        return any(_norm_path(str(i.get("fullName") or "")) == _norm_path(full) for i in items)

    @tool(kind="write", title="Create resource directory")
    async def create_resource_directory(
        path: Annotated[
            str,
            Field(description="Directory to create, relative to your resource root (e.g. 'scripts/etl') "
                  "or a full path. The parent directory must exist."),
        ],
    ) -> Any:
        """Create a directory in the resource center. Directory names must not contain '.'."""
        full, current_dir, name = await resource_target(path)
        if "." in name:
            raise ValueError(f"Directory name {name!r} must not contain '.' (DolphinScheduler treats it as a file)")
        await ds.post("resources/directory", type="FILE", name=name, currentDir=current_dir)
        return {"created": True, "fullName": full, "isDirectory": True}

    @tool(kind="write", title="Create / update text resource file")
    async def create_resource_file(
        path: Annotated[
            str,
            Field(description="File to write, relative to your resource root (e.g. 'scripts/etl.sh') or a "
                  "full path. Needs an extension; the parent directory must exist."),
        ],
        content: Annotated[str, Field(description="Full text content of the file (must not be empty).")],
        overwrite: Annotated[
            bool, Field(description="If the file already exists, replace its content instead of failing.")
        ] = False,
    ) -> Any:
        """Create a text resource (shell/python/sql script, config, ...) from content, or replace an existing
        file's content with overwrite=true. For binary files such as jars use upload_resource."""
        if not content:
            raise ValueError("`content` must not be empty")
        full, current_dir, name = await resource_target(path)
        stem, dot, suffix = name.rpartition(".")
        if not dot or not stem or not suffix:
            raise ValueError(f"File name {name!r} needs an extension, e.g. etl.sh")
        if await resource_exists(full, name):
            if not overwrite:
                raise ValueError(f"{full} already exists; pass overwrite=true to replace its content")
            await ds.put("resources/update-content", fullName=full, content=content)
            return {"updated": True, "fullName": full, "lines": len(content.splitlines())}
        await ds.post(
            "resources/online-create",
            type="FILE",
            fileName=stem,
            suffix=suffix,
            content=content,
            currentDir=current_dir,
        )
        return {"created": True, "fullName": full, "lines": len(content.splitlines())}

    @tool(kind="write", title="Upload local file to resource center")
    async def upload_resource(
        local_path: Annotated[
            str,
            Field(description="Path of a file on the machine running this MCP server, e.g. "
                  "'~/build/etl-job.jar'."),
        ],
        target_dir: Annotated[
            str, Field(description="Destination directory, relative to your resource root or full path; empty = root.")
        ] = "",
        name: Annotated[str, Field(description="File name in the resource center (default: the local file name).")] = "",
        overwrite: Annotated[
            bool, Field(description="Replace the file if it already exists (the extension must stay the same).")
        ] = False,
    ) -> Any:
        """Upload a local file (jar, zip, script, ...) to the resource center. Only upload files the user
        asked for: the file content is sent to the DolphinScheduler server."""
        local = os.path.abspath(os.path.expanduser(local_path))
        if not os.path.isfile(local):
            raise ValueError(f"Local file not found: {local}")
        file_name = name or os.path.basename(local)
        target = f"{target_dir.rstrip('/')}/{file_name}" if target_dir.strip() else file_name
        full, current_dir, file_name = await resource_target(target)
        if "." not in file_name.strip("."):
            raise ValueError(f"File name {file_name!r} needs an extension")
        size = os.path.getsize(local)
        upload_timeout = max(settings.timeout, 600.0)
        if await resource_exists(full, file_name):
            if not overwrite:
                raise ValueError(f"{full} already exists; pass overwrite=true to replace it")
            await ds.request(
                "PUT", "resources", data={"fullName": full, "name": file_name},
                upload=("file", local), timeout=upload_timeout,
            )
            return {"updated": True, "fullName": full, "bytes": size}
        await ds.request(
            "POST", "resources", data={"type": "FILE", "name": file_name, "currentDir": current_dir},
            upload=("file", local), timeout=upload_timeout,
        )
        return {"created": True, "fullName": full, "bytes": size}

    @tool(kind="destructive", title="Delete resource")
    async def delete_resource(
        path: Annotated[
            str,
            Field(description="File or directory to delete: fullName from list_resources, or a path relative "
                  "to your resource root."),
        ],
    ) -> Any:
        """Delete a file or directory from the resource center. A directory is deleted with everything in it.
        Tasks that still reference the resource will fail at runtime."""
        full, base = await resource_path(path)
        full = full.rstrip("/")
        if not base:
            base = str(await ds.get("resources/base-dir", type="FILE") or "")
        if not path.strip() or _norm_path(full) == _norm_path(base):
            raise ValueError("Refusing to delete the resource root; pass a file or directory inside it")
        await ds.delete("resources", fullName=full)
        return {"deleted": True, "fullName": full}

    if settings.read_only:

        @tool(title="Raw API request (GET only)")
        async def api_request(
            path: Annotated[str, Field(description="Path after the API base URL, e.g. 'projects/list'.")],
            params: Annotated[dict[str, Any], Field(description="Query parameters.")] = {},  # noqa: B006
        ) -> Any:
            """Call any GET endpoint of the DolphinScheduler REST API (read-only mode). Returns the
            full JSON envelope. See http://<api-server>:12345/dolphinscheduler/swagger-ui/index.html."""
            return await ds.request("GET", path, params=params or None, raw=True)

    else:

        @tool(kind="destructive", title="Raw API request")
        async def api_request(
            path: Annotated[str, Field(description="Path after the API base URL, e.g. 'projects/list'.")],
            params: Annotated[
                dict[str, Any],
                Field(description="Parameters: query string for GET/DELETE, form body for POST/PUT."),
            ] = {},  # noqa: B006
            method: Literal["GET", "POST", "PUT", "DELETE"] = "GET",
        ) -> Any:
            """Call any DolphinScheduler REST endpoint not covered by the other tools. Returns the full
            JSON envelope. See http://<api-server>:12345/dolphinscheduler/swagger-ui/index.html."""
            if method in ("GET", "DELETE"):
                return await ds.request(method, path, params=params or None, raw=True)
            return await ds.request(method, path, data=params or None, raw=True)

    # ======================================================================= write tools
    @tool(kind="write", title="Create project")
    async def create_project(name: str, description: str = "") -> Any:
        """Create a project."""
        data = await ds.post("projects", projectName=name, description=description or None)
        return _pick(data, PROJECT_FIELDS) if isinstance(data, dict) else data

    @tool(kind="destructive", title="Delete project")
    async def delete_project(project: ProjectArg) -> Any:
        """Delete a project. It must not contain any workflow definitions."""
        pc = await project_code(project)
        await ds.delete(f"projects/{pc}")
        ds.project_codes.clear()
        return {"deleted": True, "projectCode": pc}

    @tool(kind="write", title="Create workflow")
    async def create_workflow(
        name: Annotated[str, Field(description="Workflow name (unique within the project).")],
        tasks: Annotated[list[dict[str, Any]], Field(description="Tasks of the workflow. " + TASK_SPEC_HELP)],
        project: ProjectArg = "",
        description: str = "",
        global_params: Annotated[
            dict[str, str], Field(description="Global parameters {name: value}, usable as ${name} in tasks.")
        ] = {},  # noqa: B006
        timeout: Annotated[int, Field(ge=0, description="Workflow timeout in minutes, 0 = none.")] = 0,
        execution_type: Literal["PARALLEL", "SERIAL_WAIT", "SERIAL_DISCARD", "SERIAL_PRIORITY"] = "PARALLEL",
        online: Annotated[bool, Field(description="Release (ONLINE) right after creating it.")] = False,
    ) -> Any:
        """Create a workflow from a simple task list. Example tasks:
        [{"name": "extract", "script": "echo extract"},
         {"name": "load", "script": "echo load ${dt}", "upstream": ["extract"], "fail_retry_times": 2}]
        The DAG layout for the web UI is generated automatically."""
        if not tasks:
            raise ValueError("`tasks` must contain at least one task. " + TASK_SPEC_HELP)
        specs = parse_task_specs(tasks)
        pc = await project_code(project)
        codes = await ds.gen_task_codes(pc, sum(1 for s in specs if not s.code))
        code_iter = iter(codes)
        definitions = []
        upstream: dict[str, list[str]] = {}
        for spec in specs:
            base = new_task_definition(spec.code or next(code_iter), settings.default_worker_group)
            definitions.append(apply_spec(base, spec))
            upstream[spec.name] = list(spec.upstream or [])
        relations = build_relations(definitions, upstream)
        locations = layout_locations(definitions, upstream)

        created = await ds.post(
            f"projects/{pc}/workflow-definition",
            name=name,
            description=description or None,
            globalParams=property_list(global_params),
            locations=locations,
            timeout=timeout,
            taskRelationJson=relations,
            taskDefinitionJson=definitions,
            executionType=execution_type,
        )
        result = {"workflow": _pick(created, WORKFLOW_FIELDS) if isinstance(created, dict) else created}
        wc = int(created["code"]) if isinstance(created, dict) and created.get("code") else None
        result["tasks"] = [{"name": d["name"], "code": d["code"], "type": d["taskType"]} for d in definitions]
        if online and wc:
            await ds.post(f"projects/{pc}/workflow-definition/{wc}/release", releaseState="ONLINE")
            result["workflow"]["releaseState"] = "ONLINE"
        return result

    @tool(kind="write", title="Update workflow")
    async def update_workflow(
        workflow: WorkflowArg,
        project: ProjectArg = "",
        tasks: Annotated[
            list[dict[str, Any]],
            Field(
                description="Tasks to add or modify, matched by name. For an existing task, fields you omit "
                "(including `upstream`) keep their current values. " + TASK_SPEC_HELP
            ),
        ] = [],  # noqa: B006
        remove_tasks: Annotated[list[str], Field(description="Names of tasks to delete.")] = [],  # noqa: B006
        replace_all_tasks: Annotated[
            bool, Field(description="Delete every existing task that is not listed in `tasks`.")
        ] = False,
        name: Annotated[str, Field(description="New workflow name (empty = keep).")] = "",
        description: Annotated[str, Field(description="New description (empty = keep).")] = "",
        global_params: Annotated[
            dict[str, str], Field(description="Replace global parameters (empty = keep).")
        ] = {},  # noqa: B006
        timeout: Annotated[int, Field(ge=-1, description="Workflow timeout minutes (-1 = keep).")] = -1,
        execution_type: Literal["", "PARALLEL", "SERIAL_WAIT", "SERIAL_DISCARD", "SERIAL_PRIORITY"] = "",
        auto_release: Annotated[
            bool,
            Field(
                description="If the workflow is ONLINE, take it OFFLINE, apply the change, then bring the "
                "workflow (and its schedule, if it was online) back ONLINE."
            ),
        ] = False,
    ) -> Any:
        """Modify a workflow definition: upsert/remove tasks, change dependencies, rename, change global
        params. Each saved change creates a new workflow version. The workflow must be OFFLINE unless
        auto_release is true."""
        pc = await project_code(project)
        wc = await workflow_code(pc, workflow)
        dag = await ds.get_dag(pc, wc)
        wf = dag.get("workflowDefinition") or {}
        old_tasks = [clean_task_definition(t) for t in dag.get("taskDefinitionList") or []]
        old_relations = dag.get("workflowTaskRelationList") or []
        name_by_code = {int(t["code"]): t["name"] for t in old_tasks}
        upstream = upstream_from_relations(old_relations, name_by_code)
        existing = {t["name"]: t for t in old_tasks}

        specs = parse_task_specs(tasks) if tasks else []
        missing = [n for n in remove_tasks if n not in existing]
        if missing:
            raise ValueError(f"remove_tasks: unknown task(s) {', '.join(missing)}")

        keep_names = [t["name"] for t in old_tasks if t["name"] not in set(remove_tasks)]
        if replace_all_tasks:
            listed = {s.name for s in specs}
            keep_names = [n for n in keep_names if n in listed]
        merged: dict[str, dict[str, Any]] = {n: existing[n] for n in keep_names}

        new_specs = [s for s in specs if s.name not in existing and not s.code]
        codes = iter(await ds.gen_task_codes(pc, len(new_specs)))
        for spec in specs:
            if spec.name in remove_tasks:
                raise ValueError(f"Task {spec.name!r} is both in `tasks` and `remove_tasks`")
            base = existing.get(spec.name) or new_task_definition(
                spec.code or next(codes), settings.default_worker_group
            )
            merged[spec.name] = apply_spec(base, spec)
            if spec.upstream is not None or spec.name not in existing:
                upstream[spec.name] = list(spec.upstream or [])

        definitions = list(merged.values())
        if not definitions:
            raise ValueError("The workflow would have no tasks left")
        # Tasks whose upstream was not given explicitly silently lose edges to removed tasks;
        # explicit references to unknown tasks are reported by build_relations.
        names = set(merged)
        explicit = {s.name for s in specs if s.upstream is not None}
        upstream = {
            n: (ups if n in explicit else [u for u in ups if u in names])
            for n, ups in upstream.items()
            if n in names
        }

        old_rel_map = {
            (int(r.get("preTaskCode") or 0), int(r.get("postTaskCode") or 0)): r for r in old_relations
        }
        relations = build_relations(definitions, upstream, old_rel_map)
        old_locations = {
            int(loc["taskCode"]): loc
            for loc in _json_list(wf.get("locations"))
            if isinstance(loc, dict) and loc.get("taskCode")
        }
        locations = layout_locations(definitions, upstream, keep=old_locations)

        if global_params:
            global_list = property_list(global_params)
        elif wf.get("globalParamList") is not None:
            global_list = wf["globalParamList"]
        else:
            global_list = _json_list(wf.get("globalParams"))

        was_online = wf.get("releaseState") == "ONLINE"
        schedule_was_online = wf.get("scheduleReleaseState") == "ONLINE"
        schedule_id = None
        if was_online:
            if not auto_release:
                raise ValueError(
                    "Workflow is ONLINE and cannot be edited. Call release_workflow(state='OFFLINE') first, "
                    "or pass auto_release=true."
                )
            if schedule_was_online:
                schedule_id = (await find_schedule(pc, 0, str(wc))).get("id")
            await ds.post(f"projects/{pc}/workflow-definition/{wc}/release", releaseState="OFFLINE")

        try:
            updated = await ds.put(
                f"projects/{pc}/workflow-definition/{wc}",
                name=name or wf.get("name"),
                description=description or wf.get("description") or "",
                globalParams=global_list,
                locations=locations,
                timeout=wf.get("timeout", 0) if timeout < 0 else timeout,
                taskRelationJson=relations,
                taskDefinitionJson=definitions,
                executionType=execution_type or wf.get("executionType") or "PARALLEL",
                releaseState="OFFLINE",
            )
        finally:
            if was_online:
                await ds.post(f"projects/{pc}/workflow-definition/{wc}/release", releaseState="ONLINE")
                if schedule_id:
                    await ds.post(f"projects/{pc}/schedules/{schedule_id}/online")

        return {
            "workflow": _pick(updated, WORKFLOW_FIELDS) if isinstance(updated, dict) else updated,
            "tasks": [
                {"name": d["name"], "code": d["code"], "type": d["taskType"], "upstream": upstream.get(d["name"], [])}
                for d in definitions
            ],
            "released_again": was_online,
        }

    @tool(kind="write", title="Release workflow (online/offline)")
    async def release_workflow(
        workflow: WorkflowArg,
        state: Literal["ONLINE", "OFFLINE"],
        project: ProjectArg = "",
    ) -> Any:
        """Put a workflow ONLINE (required to run or schedule it) or OFFLINE (required to edit or delete it).
        Going OFFLINE also takes its schedule offline."""
        pc = await project_code(project)
        wc = await workflow_code(pc, workflow)
        await ds.post(f"projects/{pc}/workflow-definition/{wc}/release", releaseState=state)
        return {"workflowCode": wc, "releaseState": state}

    @tool(kind="destructive", title="Delete workflow")
    async def delete_workflow(workflow: WorkflowArg, project: ProjectArg = "") -> Any:
        """Delete a workflow definition (must be OFFLINE and have no running instances)."""
        pc = await project_code(project)
        wc = await workflow_code(pc, workflow)
        await ds.delete(f"projects/{pc}/workflow-definition/{wc}")
        return {"deleted": True, "workflowCode": wc}

    @tool(kind="write", title="Run workflow")
    async def start_workflow(
        workflow: WorkflowArg,
        project: ProjectArg = "",
        params: Annotated[
            dict[str, str], Field(description="Startup parameters {name: value}; override global params.")
        ] = {},  # noqa: B006
        start_tasks: Annotated[
            list[str], Field(description="Start from these tasks (names or codes) instead of the whole DAG.")
        ] = [],  # noqa: B006
        task_depend_type: Annotated[
            Literal["TASK_POST", "TASK_PRE", "TASK_ONLY"],
            Field(description="With start_tasks: run the tasks and downstream (TASK_POST), upstream (TASK_PRE) or only them."),
        ] = "TASK_POST",
        failure_strategy: FailureStrategy = "CONTINUE",
        warning_type: WarningType = "NONE",
        warning_group_id: Annotated[int, Field(ge=0, description="Alert group id (0 = none).")] = 0,
        priority: Priority = "MEDIUM",
        worker_group: Annotated[str, Field(description="Default: DS_DEFAULT_WORKER_GROUP or 'default'.")] = "",
        tenant_code: Annotated[str, Field(description="Default: DS_DEFAULT_TENANT or 'default'.")] = "",
        environment_code: Annotated[int, Field(description="-1 = none.")] = -1,
        dry_run: Annotated[bool, Field(description="Create the instance without executing task logic.")] = False,
    ) -> Any:
        """Run a workflow now (the workflow must be ONLINE). Returns the new workflow instance id;
        follow it with wait_for_workflow_instance or get_workflow_instance."""
        pc = await project_code(project)
        wc = await workflow_code(pc, workflow)
        start_codes = await task_codes_by_name(pc, wc, start_tasks)
        data = await ds.post(
            f"projects/{pc}/executors/start-workflow-instance",
            workflowDefinitionCode=wc,
            scheduleTime="",
            execType="START_PROCESS",
            failureStrategy=failure_strategy,
            warningType=warning_type,
            workflowInstancePriority=priority,
            startNodeList=",".join(map(str, start_codes)) or None,
            taskDependType=task_depend_type,
            startParams=params or None,
            dryRun=1 if dry_run else 0,
            **run_options(worker_group, tenant_code, environment_code, warning_group_id),
        )
        ids = data if isinstance(data, list) else [data]
        return {"workflowCode": wc, "workflowInstanceIds": ids}

    @tool(kind="write", title="Backfill workflow (complement data)")
    async def backfill_workflow(
        workflow: WorkflowArg,
        project: ProjectArg = "",
        start_date: Annotated[str, Field(description="Range start, yyyy-MM-dd HH:mm:ss.")] = "",
        end_date: Annotated[str, Field(description="Range end, yyyy-MM-dd HH:mm:ss.")] = "",
        dates: Annotated[
            list[str], Field(description="Explicit schedule dates instead of a range (yyyy-MM-dd HH:mm:ss).")
        ] = [],  # noqa: B006
        run_mode: Literal["RUN_MODE_SERIAL", "RUN_MODE_PARALLEL"] = "RUN_MODE_SERIAL",
        parallelism: Annotated[int, Field(ge=0, description="Max parallel instances in parallel mode (0 = default).")] = 0,
        execution_order: Literal["DESC_ORDER", "ASC_ORDER"] = "DESC_ORDER",
        dependent_mode: Annotated[
            Literal["OFF_MODE", "ALL_DEPENDENT"], Field(description="ALL_DEPENDENT also backfills downstream workflows.")
        ] = "OFF_MODE",
        all_level_dependent: bool = False,
        params: Annotated[dict[str, str], Field(description="Startup parameters {name: value}.")] = {},  # noqa: B006
        start_tasks: Annotated[list[str], Field(description="Only run from these tasks (names or codes).")] = [],  # noqa: B006
        task_depend_type: Literal["TASK_POST", "TASK_PRE", "TASK_ONLY"] = "TASK_POST",
        failure_strategy: FailureStrategy = "CONTINUE",
        warning_type: WarningType = "NONE",
        warning_group_id: Annotated[int, Field(ge=0)] = 0,
        priority: Priority = "MEDIUM",
        worker_group: str = "",
        tenant_code: str = "",
        environment_code: int = -1,
        dry_run: bool = False,
    ) -> Any:
        """Backfill (complement) a workflow for past schedule dates: either a date range
        (start_date + end_date, following the workflow's cron schedule, or daily if it has none) or an
        explicit list of dates. The workflow must be ONLINE."""
        if dates:
            backfill = {"complementScheduleDateList": ",".join(dates)}
        elif start_date and end_date:
            backfill = {"complementStartDate": start_date, "complementEndDate": end_date}
        else:
            raise ValueError("Pass start_date and end_date, or a list of dates")
        pc = await project_code(project)
        wc = await workflow_code(pc, workflow)
        start_codes = await task_codes_by_name(pc, wc, start_tasks)
        data = await ds.post(
            f"projects/{pc}/executors/start-workflow-instance",
            workflowDefinitionCode=wc,
            scheduleTime=backfill,
            execType="COMPLEMENT_DATA",
            failureStrategy=failure_strategy,
            warningType=warning_type,
            workflowInstancePriority=priority,
            startNodeList=",".join(map(str, start_codes)) or None,
            taskDependType=task_depend_type,
            runMode=run_mode,
            expectedParallelismNumber=parallelism or None,
            executionOrder=execution_order,
            complementDependentMode=dependent_mode,
            allLevelDependent=all_level_dependent,
            startParams=params or None,
            dryRun=1 if dry_run else 0,
            **run_options(worker_group, tenant_code, environment_code, warning_group_id),
        )
        return {"workflowCode": wc, "result": data}

    @tool(kind="write", title="Stop / pause / rerun workflow instance")
    async def control_workflow_instance(
        instance_id: Annotated[int, Field(description="Workflow instance id.")],
        action: Annotated[
            Literal["STOP", "PAUSE", "REPEAT_RUNNING", "RECOVER_SUSPENDED_PROCESS", "START_FAILURE_TASK_PROCESS"],
            Field(
                description="STOP / PAUSE a running instance; REPEAT_RUNNING reruns a finished instance; "
                "RECOVER_SUSPENDED_PROCESS resumes a paused/stopped one; START_FAILURE_TASK_PROCESS "
                "resumes from the failed tasks."
            ),
        ],
        project: ProjectArg = "",
    ) -> Any:
        """Stop, pause, rerun, resume, or recover-from-failure a workflow instance."""
        pc = await project_code(project)
        await ds.post(f"projects/{pc}/executors/execute", workflowInstanceId=instance_id, executeType=action)
        return {"workflowInstanceId": instance_id, "action": action, "submitted": True}

    @tool(kind="write", title="Rerun a task in a finished instance")
    async def rerun_task(
        instance_id: Annotated[int, Field(description="Finished workflow instance id.")],
        task: Annotated[str, BeforeValidator(_to_str), Field(description="Task name or task code to run.")],
        scope: Annotated[
            Literal["TASK_ONLY", "TASK_POST", "TASK_PRE"],
            Field(description="Only this task, or with its downstream (TASK_POST) / upstream (TASK_PRE) tasks."),
        ] = "TASK_ONLY",
        project: ProjectArg = "",
    ) -> Any:
        """Execute one task (optionally with its downstream/upstream) inside an existing, finished
        workflow instance."""
        pc = await project_code(project)
        inst = await ds.get(f"projects/{pc}/workflow-instances/{instance_id}") or {}
        wc = int(inst.get("workflowDefinitionCode") or 0)
        if not wc:
            raise ValueError(f"Workflow instance {instance_id} not found")
        code = (await task_codes_by_name(pc, wc, [task]))[0]
        data = await ds.post(
            f"projects/{pc}/executors/execute-task",
            workflowInstanceId=instance_id,
            startNodeList=str(code),
            taskDependType=scope,
        )
        return {"workflowInstanceId": instance_id, "taskCode": code, "scope": scope, "result": data}

    @tool(kind="destructive", title="Delete workflow instance")
    async def delete_workflow_instance(
        instance_id: Annotated[int, Field(description="Workflow instance id (must not be running).")],
        project: ProjectArg = "",
    ) -> Any:
        """Delete a finished workflow instance and its task instances."""
        pc = await project_code(project)
        await ds.delete(f"projects/{pc}/workflow-instances/{instance_id}")
        return {"deleted": True, "workflowInstanceId": instance_id}

    @tool(kind="write", title="Force task instance success")
    async def force_success_task_instance(
        task_instance_id: Annotated[int, Field(description="Id of a failed/killed task instance.")],
        project: ProjectArg = "",
    ) -> Any:
        """Mark a failed task instance as FORCED_SUCCESS (e.g. before recovering the workflow)."""
        pc = await project_code(project)
        await ds.post(f"projects/{pc}/task-instances/{task_instance_id}/force-success")
        return {"taskInstanceId": task_instance_id, "state": "FORCED_SUCCESS"}

    @tool(kind="write", title="Create schedule")
    async def create_schedule(
        workflow: WorkflowArg,
        crontab: Annotated[
            str,
            Field(description="Quartz cron with seconds: 'sec min hour day month weekday [year]', "
                  "e.g. '0 0 2 * * ? *' = daily 02:00, '0 */10 * * * ? *' = every 10 minutes."),
        ],
        project: ProjectArg = "",
        start_time: Annotated[str, Field(description="yyyy-MM-dd HH:mm:ss (default: now)")] = "",
        end_time: Annotated[str, Field(description="yyyy-MM-dd HH:mm:ss (default: +100 years)")] = "",
        timezone: Annotated[str, Field(description="IANA zone, e.g. Asia/Shanghai (default: user's zone)")] = "",
        failure_strategy: FailureStrategy = "CONTINUE",
        warning_type: WarningType = "NONE",
        warning_group_id: Annotated[int, Field(ge=0)] = 0,
        priority: Priority = "MEDIUM",
        worker_group: str = "",
        tenant_code: str = "",
        environment_code: int = -1,
        online: Annotated[bool, Field(description="Activate the schedule (workflow must be ONLINE).")] = False,
    ) -> Any:
        """Create a cron schedule for a workflow (one schedule per workflow)."""
        pc = await project_code(project)
        wc = await workflow_code(pc, workflow)
        tz = await resolve_timezone(timezone)
        schedule = {
            "startTime": start_time or _now(),
            "endTime": end_time or _years_later(100),
            "crontab": crontab,
            "timezoneId": tz,
        }
        data = await ds.post(
            f"projects/{pc}/schedules",
            workflowDefinitionCode=wc,
            schedule=schedule,
            failureStrategy=failure_strategy,
            warningType=warning_type,
            workflowInstancePriority=priority,
            **run_options(worker_group, tenant_code, environment_code, warning_group_id),
        )
        result = _pick(data, SCHEDULE_FIELDS) if isinstance(data, dict) else data
        if online and isinstance(data, dict) and data.get("id"):
            await ds.post(f"projects/{pc}/schedules/{data['id']}/online")
            result["releaseState"] = "ONLINE"
        return result

    @tool(kind="write", title="Update schedule")
    async def update_schedule(
        project: ProjectArg = "",
        schedule_id: Annotated[int, Field(description="Schedule id (or pass `workflow`).")] = 0,
        workflow: Annotated[str, BeforeValidator(_to_str), Field(description="Workflow name or code.")] = "",
        crontab: Annotated[str, Field(description="New Quartz cron (empty = keep).")] = "",
        start_time: str = "",
        end_time: str = "",
        timezone: str = "",
        failure_strategy: Literal["", "CONTINUE", "END"] = "",
        warning_type: Literal["", "NONE", "SUCCESS", "FAILURE", "ALL"] = "",
        warning_group_id: Annotated[int, Field(ge=-1, description="-1 = keep, 0 = none.")] = -1,
        priority: Literal["", "HIGHEST", "HIGH", "MEDIUM", "LOW", "LOWEST"] = "",
        worker_group: str = "",
        tenant_code: str = "",
        environment_code: Annotated[int, Field(description="-2 = keep, -1 = none.")] = -2,
        auto_release: Annotated[
            bool, Field(description="If the schedule is ONLINE, take it offline, update, and put it back online.")
        ] = False,
    ) -> Any:
        """Change a schedule's cron, time range or run options. Fields left empty keep their value.
        The schedule must be OFFLINE unless auto_release is true."""
        pc = await project_code(project)
        current = await find_schedule(pc, schedule_id, workflow)
        sid = int(current["id"])
        schedule = {
            "startTime": start_time or current.get("startTime"),
            "endTime": end_time or current.get("endTime"),
            "crontab": crontab or current.get("crontab"),
            "timezoneId": timezone or current.get("timezoneId"),
        }
        was_online = current.get("releaseState") == "ONLINE"
        if was_online:
            if not auto_release:
                raise ValueError("Schedule is ONLINE; set it OFFLINE first (set_schedule_state) or pass auto_release=true")
            await ds.post(f"projects/{pc}/schedules/{sid}/offline")
        try:
            data = await ds.put(
                f"projects/{pc}/schedules/{sid}",
                schedule=schedule,
                failureStrategy=failure_strategy or current.get("failureStrategy"),
                warningType=warning_type or current.get("warningType"),
                warningGroupId=current.get("warningGroupId") if warning_group_id < 0 else warning_group_id,
                workflowInstancePriority=priority or current.get("workflowInstancePriority"),
                workerGroup=worker_group or current.get("workerGroup"),
                tenantCode=tenant_code or current.get("tenantCode"),
                environmentCode=current.get("environmentCode") if environment_code == -2 else environment_code,
            )
        finally:
            if was_online:
                await ds.post(f"projects/{pc}/schedules/{sid}/online")
        return _pick(data, SCHEDULE_FIELDS) if isinstance(data, dict) else {"scheduleId": sid, "updated": True}

    @tool(kind="write", title="Activate / deactivate schedule")
    async def set_schedule_state(
        online: Annotated[bool, Field(description="true = ONLINE (active), false = OFFLINE.")],
        project: ProjectArg = "",
        schedule_id: Annotated[int, Field(description="Schedule id (or pass `workflow`).")] = 0,
        workflow: Annotated[str, BeforeValidator(_to_str), Field(description="Workflow name or code.")] = "",
    ) -> Any:
        """Turn a schedule on or off. Turning it on requires the workflow to be ONLINE."""
        pc = await project_code(project)
        sid = schedule_id or int((await find_schedule(pc, 0, workflow))["id"])
        await ds.post(f"projects/{pc}/schedules/{sid}/{'online' if online else 'offline'}")
        return {"scheduleId": sid, "releaseState": "ONLINE" if online else "OFFLINE"}

    @tool(kind="destructive", title="Delete schedule")
    async def delete_schedule(
        project: ProjectArg = "",
        schedule_id: Annotated[int, Field(description="Schedule id (or pass `workflow`).")] = 0,
        workflow: Annotated[str, BeforeValidator(_to_str), Field(description="Workflow name or code.")] = "",
    ) -> Any:
        """Delete a schedule (it must be OFFLINE)."""
        pc = await project_code(project)
        sid = schedule_id or int((await find_schedule(pc, 0, workflow))["id"])
        await ds.delete(f"projects/{pc}/schedules/{sid}")
        return {"deleted": True, "scheduleId": sid}

    return server
