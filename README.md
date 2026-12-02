# dolphinscheduler-mcp

适用于 **Apache DolphinScheduler 3.4.x**（已按 3.4.3 源码核对接口）的 MCP 服务，可直接接入 **Claude Code**、**Codex** 以及其他支持 MCP 的客户端。用自然语言即可查看项目和工作流、创建/修改 DAG、运行与补数、管理定时、排查失败任务日志。

- 基于 DolphinScheduler REST API（`/dolphinscheduler/...`），使用访问令牌或用户名/密码认证
- 默认 stdio 传输（Claude Code / Codex 自动拉起进程），也支持 `streamable-http` 远程部署
- 项目、工作流参数既可以传 **名称** 也可以传 **code**
- 用简化的任务列表创建工作流：自动生成 task code、依赖关系和 Web UI 中的 DAG 布局
- `DS_READ_ONLY=true` 时只注册只读工具，适合生产环境排障
- 兼容 MCP Python SDK 1.x 与 2.x；工具参数 schema 不使用 `anyOf`/`$ref`，Codex 也能正常解析

## 1. 准备

1. 安装 [uv](https://docs.astral.sh/uv/)（推荐），或使用 Python ≥ 3.10 + pip。
2. 在 DolphinScheduler UI 中创建访问令牌：**安全中心 → 令牌管理 → 创建令牌**。工具的权限与令牌所属用户一致。
3. 确认 API 地址，形如 `http://<api-server>:12345/dolphinscheduler`（只填 `http://host:12345` 时会自动补上 `/dolphinscheduler`）。

验证连通性：

```bash
DS_API_URL=http://your-ds-host:12345/dolphinscheduler DS_TOKEN=xxx uvx --from git+https://github.com/xibbbbb22-max/dolphinscheduler-mcp dolphinscheduler-mcp --check
```

> 仓库若为私有，`uvx --from git+https://...` 需要本机 git 能拉取该仓库；也可以先 clone，再用
> `uv tool install /path/to/dolphinscheduler-mcp`（或 `pip install /path/to/dolphinscheduler-mcp`），之后命令就是 `dolphinscheduler-mcp`。

## 2. 接入 Claude Code

命令行添加（`--scope user` 对所有项目生效；去掉则只对当前项目）：

```bash
claude mcp add dolphinscheduler --scope user -e DS_API_URL=http://your-ds-host:12345/dolphinscheduler -e DS_TOKEN=your-token -- uvx --from git+https://github.com/xibbbbb22-max/dolphinscheduler-mcp dolphinscheduler-mcp
```

或者在项目根目录放一个 `.mcp.json`（见 [`examples/claude-code.mcp.json`](examples/claude-code.mcp.json)），令牌通过环境变量 `${DS_TOKEN}` 注入，不要写进仓库。

在 Claude Code 中执行 `/mcp` 可查看连接状态。

## 3. 接入 Codex

命令行添加：

```bash
codex mcp add dolphinscheduler --env DS_API_URL=http://your-ds-host:12345/dolphinscheduler --env DS_TOKEN=your-token -- uvx --from git+https://github.com/xibbbbb22-max/dolphinscheduler-mcp dolphinscheduler-mcp
```

或编辑 `~/.codex/config.toml`（完整示例见 [`examples/codex-config.toml`](examples/codex-config.toml)）：

```toml
[mcp_servers.dolphinscheduler]
command = "uvx"
args = ["--from", "git+https://github.com/xibbbbb22-max/dolphinscheduler-mcp", "dolphinscheduler-mcp"]
startup_timeout_sec = 60
tool_timeout_sec = 120

[mcp_servers.dolphinscheduler.env]
DS_API_URL = "http://your-ds-host:12345/dolphinscheduler"
DS_TOKEN = "your-token"
```

在 Codex 中执行 `/mcp` 可查看已加载的工具。

## 4. 配置项（环境变量）

| 变量 | 说明 | 默认值 |
| --- | --- | --- |
| `DS_API_URL` | API 地址，含 `/dolphinscheduler` 上下文路径 | `http://localhost:12345/dolphinscheduler` |
| `DS_TOKEN` | 访问令牌（推荐） | – |
| `DS_USERNAME` / `DS_PASSWORD` | 不用令牌时使用账号密码登录，会话过期自动重新登录 | – |
| `DS_DEFAULT_PROJECT` | 默认项目（名称或 code），设置后工具可省略 `project` | – |
| `DS_READ_ONLY` | `true` 时只注册只读工具，`api_request` 仅允许 GET | `false` |
| `DS_DEFAULT_TENANT` | 运行/定时默认租户 | `default` |
| `DS_DEFAULT_WORKER_GROUP` | 新任务与运行的默认 Worker 分组 | `default` |
| `DS_DEFAULT_TIMEZONE` | 定时默认时区；不设置时使用当前用户的时区 | – |
| `DS_TIMEOUT` | HTTP 超时（秒） | `30` |
| `DS_VERIFY_SSL` | `true` / `false` / CA 证书路径 | `true` |

命令行参数：`--transport {stdio,streamable-http,sse}`、`--host`、`--port`、`--read-only`、`--api-url`、`--check`、`--log-level`。

远程部署示例（客户端连接 `http://<host>:8000/mcp`；该端口本身不做鉴权，请只在内网或加反向代理鉴权后暴露）：

```bash
DS_API_URL=http://ds:12345/dolphinscheduler DS_TOKEN=xxx dolphinscheduler-mcp --transport streamable-http --host 0.0.0.0 --port 8000
```

## 5. 工具列表

只读（`DS_READ_ONLY=true` 时仅这些）：

| 工具 | 作用 |
| --- | --- |
| `get_current_user` | 当前用户与连接信息（用于自检） |
| `list_projects` / `get_project` | 项目列表 / 详情 |
| `list_workflows` / `get_workflow` | 工作流列表 / DAG 详情（任务、脚本、上游依赖、全局参数） |
| `list_workflow_instances` / `get_workflow_instance` | 运行实例列表（可按状态、时间过滤）/ 实例详情 + 任务实例 |
| `wait_for_workflow_instance` | 轮询实例直到结束或超时，返回失败任务 |
| `list_task_instances` / `get_task_log` | 任务实例 / 任务日志（`tail=200` 直接看结尾报错） |
| `list_schedules` / `preview_schedule` | 定时列表 / 预览 cron 触发时间 |
| `list_worker_groups` / `list_tenants` / `list_environments` / `list_alert_groups` / `list_datasources` | 运行配置所需的各类 ID |
| `list_servers` | Master / Worker / Alert 节点状态 |
| `get_statistics` | 工作流 / 任务实例状态统计 |
| `get_workflow_lineage` | 工作流血缘（DEPENDENT / 子工作流） |
| `list_resources` / `view_resource` | 资源中心：列目录（`recursive=true` 列出全部文件）/ 查看文本文件内容；路径可写完整路径，也可写相对资源根目录的路径如 `scripts/etl.sh` |
| `api_request` | 调用任意 REST 接口（兜底；只读模式下仅 GET） |

写操作：

| 工具 | 作用 |
| --- | --- |
| `create_project` / `delete_project` | 创建 / 删除项目 |
| `create_workflow` | 用任务列表创建工作流（可选立即上线） |
| `update_workflow` | 按任务名增改任务、删除任务、改依赖/名称/全局参数；`auto_release=true` 可自动下线→修改→重新上线（含定时） |
| `release_workflow` | 上线 / 下线 |
| `delete_workflow` | 删除工作流（需先下线） |
| `start_workflow` | 立即运行（启动参数、从指定任务开始、dry run 等） |
| `backfill_workflow` | 补数：日期区间或日期列表，串行/并行 |
| `control_workflow_instance` | 停止、暂停、重跑、恢复暂停、从失败处恢复 |
| `rerun_task` | 在已结束的实例中重跑某个任务（可带上/下游） |
| `delete_workflow_instance` / `force_success_task_instance` | 删除实例 / 任务强制成功 |
| `create_schedule` / `update_schedule` / `set_schedule_state` / `delete_schedule` | 定时的增改、上下线、删除（可用 `workflow` 代替定时 id） |

### 创建工作流的任务格式

```json
[
  {"name": "extract", "script": "echo extract ${dt}"},
  {"name": "load", "type": "PYTHON", "script": "print('load')", "upstream": ["extract"], "fail_retry_times": 2},
  {"name": "check", "type": "SQL", "upstream": ["load"],
   "params": {"type": "MYSQL", "datasource": 1, "sql": "select count(*) from t", "sqlType": "0"}}
]
```

字段：`name`（必填）、`type`（默认 `SHELL`）、`script`（SHELL/PYTHON 的脚本）、`params`（原始 `taskParams`，非脚本类任务必填）、`upstream`（上游任务名）、`description`、`worker_group`、`environment_code`、`fail_retry_times`、`fail_retry_interval`、`timeout`（分钟）、`timeout_strategy`、`priority`、`delay_time`、`enabled`、`local_params`、`task_group_id`、`task_group_priority`、`cpu_quota`、`memory_max`。拼错的字段名会直接报错，不会被静默忽略。

非脚本类任务的 `params` 结构可以先用 `get_workflow` 查看一个在 UI 中建好的同类任务，再照着写。

## 6. 使用示例（直接对 Claude / Codex 说）

- “列出 数据仓库 项目里昨天失败的工作流实例，并告诉我失败原因”
- “在 demo 项目建一个工作流 daily_etl：extract → transform → load，都是 shell，打印各自名称，然后上线并每天凌晨 2 点跑”
- “把 daily_etl 的 load 任务重试次数改成 3，保持在线”
- “给 daily_etl 补 2025-01-01 到 2025-01-07 的数据，并行度 3”
- “实例 12345 从失败的任务继续跑”

## 7. 开发

```bash
uv venv && . .venv/bin/activate
uv pip install -e ".[dev]"
pytest
```

测试使用 respx 模拟 DolphinScheduler API，并通过真实的 MCP 协议（进程内）调用工具。

## 说明

- 工作流必须 **上线** 才能运行或设置定时，必须 **下线** 才能修改或删除；定时必须下线才能修改或删除。
- 定时使用 Quartz cron（7 段，含秒），例如 `0 0 2 * * ? *` 表示每天 02:00。
- 资源中心默认只允许在线查看这些后缀的文件：txt、log、sh、bat、conf、cfg、py、java、sql、xml、hql、properties、json、yml、yaml、ini、js（服务端 `resource.view.suffixs` 可改）；jar 等二进制文件只能列出，不能查看内容。
- 每次 `update_workflow` 会生成工作流的新版本，可在 UI 的版本信息中回滚。
- 删除类工具带 `destructiveHint` 标注，客户端会据此提示确认；生产环境建议使用 `DS_READ_ONLY=true` 或权限受限的令牌。
