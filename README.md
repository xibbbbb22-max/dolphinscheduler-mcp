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

## 4. 长期使用：密码存进 macOS 钥匙串（推荐）

只配置 `DS_TOKEN` 时，令牌到了创建时设定的失效时间就会失效（接口返回 401），需要到「安全中心 → 令牌管理」重新生成并更新配置。配置账号密码（`DS_USERNAME` + `DS_PASSWORD`）后，服务自己登录获取会话；DolphinScheduler 的会话 2 小时过期，过期后会自动重新登录，无需处理。为了不把密码明文写在配置文件里，可以把它存进 macOS 钥匙串，启动时再读取。

1. 存入本地钥匙串（把下面命令中的 `your_ds_user` 换成你的 DolphinScheduler 登录名；按提示输入两次密码，输入时不显示）：

   ```bash
   security add-generic-password -a your_ds_user -s dolphinscheduler-mcp -w
   ```

   「密码」App 或 Safari 保存的网站密码通常同步在 iCloud 钥匙串中，`security` 命令读取不到（报 `could not be found`），所以需要单独存一份。以后修改了 DolphinScheduler 密码，在上面的命令中加 `-U` 重新执行一次以覆盖。

2. 确认能读出（打印 `ok` 即可；如弹窗询问是否允许访问，选「始终允许」，否则 Codex 在后台启动时会卡在弹窗上）：

   ```bash
   security find-generic-password -s dolphinscheduler-mcp -w >/dev/null && echo ok
   ```

3. 确认账号能用密码登录 API（打印 `OK: connected to ...` 即可）：

   ```bash
   DS_API_URL=http://your-ds-host:12345/dolphinscheduler DS_USERNAME=your_ds_user DS_PASSWORD="$(security find-generic-password -s dolphinscheduler-mcp -w)" uvx --from git+https://github.com/xibbbbb22-max/dolphinscheduler-mcp dolphinscheduler-mcp --check
   ```

   如果密码确认无误却报 `user name or password error`（`用户名或密码错误`，错误码 10013），通常是服务端开启了 SSO 登录（`security.authentication.type` 为 `OIDC` 或 `CASDOOR_SSO`，`LDAP` 模式可以用密码），这种模式下接口不接受密码登录。此时请管理员为 MCP 专用账号生成一个失效时间较长的令牌，按下方「只用令牌」的方式存进钥匙串。

4. Codex 配置：通过 `/bin/sh` 先从钥匙串读出密码再启动服务，配置文件里不出现密码：

   ```toml
   [mcp_servers.dolphinscheduler]
   command = "/bin/sh"
   args = ["-c", "DS_PASSWORD=\"$(security find-generic-password -s dolphinscheduler-mcp -w)\" exec uvx --from git+https://github.com/xibbbbb22-max/dolphinscheduler-mcp dolphinscheduler-mcp"]
   startup_timeout_sec = 120
   tool_timeout_sec = 120

   [mcp_servers.dolphinscheduler.env]
   DS_API_URL = "http://your-ds-host:12345/dolphinscheduler"
   DS_USERNAME = "your_ds_user"
   DS_READ_ONLY = "true"   # 需要创建/运行/修改工作流时去掉这一行
   ```

   Claude Code 同理（单引号内整体作为一个参数交给 `/bin/sh -c`）：

   ```bash
   claude mcp add dolphinscheduler --scope user -e DS_API_URL=http://your-ds-host:12345/dolphinscheduler -e DS_USERNAME=your_ds_user -e DS_READ_ONLY=true -- /bin/sh -c 'DS_PASSWORD="$(security find-generic-password -s dolphinscheduler-mcp -w)" exec uvx --from git+https://github.com/xibbbbb22-max/dolphinscheduler-mcp dolphinscheduler-mcp'
   ```

   重启 Codex / Claude Code 后调用一次 `get_current_user` 验证（`auth` 字段应显示 `username/password login as 'your_ds_user'`）。如果读取钥匙串失败，服务会报 `DS_USERNAME and DS_PASSWORD must be set together` 并拒绝启动，回到第 2 步检查即可。从 Dock 或启动台打开的桌面端 / IDE 插件，`PATH` 里可能没有 `uvx`（报 `uvx: not found`），把命令里的 `uvx` 换成终端里 `which uvx` 输出的绝对路径即可。

**只用令牌**（服务端是 SSO 模式，或者不想用密码）：同样可以把令牌存进钥匙串，启动时注入 `DS_TOKEN`；令牌到期后用 `-U` 覆盖成新令牌即可，配置文件不用改：

```bash
security add-generic-password -a your_ds_user -s dolphinscheduler-mcp-token -w
```

```toml
[mcp_servers.dolphinscheduler]
command = "/bin/sh"
args = ["-c", "DS_TOKEN=\"$(security find-generic-password -s dolphinscheduler-mcp-token -w)\" exec uvx --from git+https://github.com/xibbbbb22-max/dolphinscheduler-mcp dolphinscheduler-mcp"]
startup_timeout_sec = 120

[mcp_servers.dolphinscheduler.env]
DS_API_URL = "http://your-ds-host:12345/dolphinscheduler"
```

令牌读取失败时服务会报 `No credentials` 并拒绝启动。同时配置了令牌和账号密码时优先使用令牌。

建议为 MCP 使用专用的低权限账号（普通用户，只授权需要的项目）：用个人账号时，DolphinScheduler 审计日志里无法区分人工操作和 AI 操作。

## 5. 更新与重新安装

### 更新到最新版本（配置不变）

用 `uvx --from git+https://...` 启动时，uv 每次启动都会拉取分支上的最新提交，一般**重启 Claude Code / Codex 即可**（Claude Code 也可以在 `/mcp` 里选中 dolphinscheduler 重新连接）。如果重启后工具列表还是旧的（较旧的 uv 可能沿用缓存），先强制刷新一次再重启：

```bash
uvx --refresh --from git+https://github.com/xibbbbb22-max/dolphinscheduler-mcp dolphinscheduler-mcp --version
```

用 `uv tool install` 安装的（包括从本地 clone 安装的，先在 clone 目录 `git pull`）：

```bash
uv tool upgrade dolphinscheduler-mcp
```

重启后在 `/mcp` 里查看 dolphinscheduler 的工具列表，确认新工具（例如 `create_resource_file`）已出现。

### 修改配置（换令牌/账号、去掉只读等）

Claude Code 不能原地修改，先删除，再按第 2 节或第 4 节的命令重新添加（不写 `--scope` 时会从所在的作用域删除）：

```bash
claude mcp remove dolphinscheduler
```

Codex 直接编辑 `~/.codex/config.toml` 里的 `[mcp_servers.dolphinscheduler]` 段（例如删掉 `DS_READ_ONLY = "true"` 这一行），保存后重启 Codex；也可以先删除，再按第 3 节或第 4 节重新添加：

```bash
codex mcp remove dolphinscheduler
```

### 彻底重装

依次删除两个客户端里的配置、清掉 uv 缓存，然后按第 2～4 节重新添加。存在钥匙串里的密码不受影响，不用重新存。

```bash
claude mcp remove dolphinscheduler
```

```bash
codex mcp remove dolphinscheduler
```

```bash
uv cache clean dolphinscheduler-mcp
```

## 6. 配置项（环境变量）

| 变量 | 说明 | 默认值 |
| --- | --- | --- |
| `DS_API_URL` | API 地址，含 `/dolphinscheduler` 上下文路径 | `http://localhost:12345/dolphinscheduler` |
| `DS_TOKEN` | 访问令牌；到创建时设定的失效时间后需手动更换。与账号密码同时配置时优先使用令牌 | – |
| `DS_USERNAME` / `DS_PASSWORD` | 账号密码登录，会话过期自动重新登录；长期使用推荐，密码放钥匙串见第 4 节。两者须同时设置 | – |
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

## 7. 工具列表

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
| `create_workflow` | 用任务列表创建工作流（可选立即上线）。DolphinScheduler 3.x 的任务都隶属于工作流，没有单独创建任务的接口 |
| `update_workflow` | 给已有工作流新增任务，或按任务名修改/删除任务、改依赖/名称/全局参数；`auto_release=true` 可自动下线→修改→重新上线（含定时） |
| `release_workflow` | 上线 / 下线 |
| `delete_workflow` | 删除工作流（需先下线） |
| `start_workflow` | 立即运行（启动参数、从指定任务开始、dry run 等） |
| `backfill_workflow` | 补数：日期区间或日期列表，串行/并行 |
| `control_workflow_instance` | 停止、暂停、重跑、恢复暂停、从失败处恢复 |
| `rerun_task` | 在已结束的实例中重跑某个任务（可带上/下游） |
| `delete_workflow_instance` / `force_success_task_instance` | 删除实例 / 任务强制成功 |
| `create_schedule` / `update_schedule` / `set_schedule_state` / `delete_schedule` | 定时的增改、上下线、删除（可用 `workflow` 代替定时 id） |
| `create_resource_directory` | 资源中心新建目录（目录名不能含 `.`） |
| `create_resource_file` | 用文本内容新建脚本/配置文件，`overwrite=true` 时覆盖已有文件内容 |
| `upload_resource` | 把 MCP 服务所在机器上的本地文件（jar、zip 等）上传到资源中心，`overwrite=true` 时替换同名文件 |
| `delete_resource` | 删除资源文件或目录（目录连同内容一起删除；拒绝删除资源根目录） |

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

## 8. 使用示例（直接对 Claude / Codex 说）

- “列出 数据仓库 项目里昨天失败的工作流实例，并告诉我失败原因”
- “在 demo 项目建一个工作流 daily_etl：extract → transform → load，都是 shell，打印各自名称，然后上线并每天凌晨 2 点跑”
- “把 daily_etl 的 load 任务重试次数改成 3，保持在线”
- “给 daily_etl 补 2025-01-01 到 2025-01-07 的数据，并行度 3”
- “实例 12345 从失败的任务继续跑”

## 9. 开发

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
- 资源路径可以写相对资源根目录的路径（如 `scripts/etl.sh`），也可以写 `list_resources` 返回的完整路径；新建文件或目录时父目录需已存在。`upload_resource` 读取的是运行 MCP 服务那台机器上的文件，客户端通常会在调用写操作前请你确认，请只批准你要求上传的文件。
- 删除类工具带 `destructiveHint` 标注，客户端会据此提示确认；生产环境建议使用 `DS_READ_ONLY=true` 或权限受限的令牌。
