# AutoConsole

AutoConsole 是一个图形化控制台，用来把「部署 flow / 启动 Prefect worker / 下发代码」三件事从一排命令压缩成一次点击。

- **控制端**：一个 FastAPI 服务 + 浏览器 GUI。选择 worker 机器，上传脚本或整个文件夹，一键部署并启动 worker。
- **Worker 端**：一个常驻 agent。自动重连，执行文件同步和 Prefect 操作，并把日志与进度实时回传。

它直接调用 Prefect 官方 API，不引入自己的调度层：AutoConsole 只负责「替你点按钮」。

---

## 1. 一键准备环境

可以用项目自带的脚本一键准备 Python + Prefect 环境（需要本机已安装 Python 3.10+）：

```bat
setup_env.bat            :: 创建 .venv 并安装 Prefect + 项目依赖
setup_env.bat runtime    :: 在上面基础上继续打包 runtime\python（推荐，打包后可直接双击 AutoConsole.bat）
```

- 默认模式会在项目根目录创建 `.venv`，并安装 `prefect` 和项目依赖（使用清华 PyPI 镜像）。
- `runtime` 模式会调用 `tools\build_runtime.py --clean` 生成 `runtime\python`，生成后即可按上面的方式双击 `AutoConsole.bat` 启动。
- 如果本机没有 Python，请先安装 Python 3.10+（建议 3.12/3.14），并勾选 “Add python.exe to PATH”。

**把整个文件夹拷到任意 Windows 机器，双击即可，不需要装 Python，也不需要装 Prefect。**

双击 `AutoConsole.bat`：

```
==========================================================
   AutoConsole   -   Prefect control plane
==========================================================

   1  Start the server and open the web GUI
   3  Show the bundled runtime
   0  Quit
```

选择 1 会先弹出一个 **Prefect Server** 窗口，再在当前窗口启动控制端，所以一共两个黑窗口。
直接回车等同于选择 1。

也可以绕过菜单，用命令行参数：

```bat
AutoConsole.bat serve     :: 控制端 + GUI
AutoConsole.bat agent     :: Worker 端 agent
AutoConsole.bat info      :: 查看内置 Python / Prefect 版本
AutoConsole.bat help      :: 帮助
```

需要临时改端口或名字时，用环境变量：

```bat
set SERVER_ARGS=--port 9000
set AGENT_ARGS=--name gpu-01
AutoConsole.bat serve
```

查看内置环境：

```
  Project folder : D:\Code\AutoConsole
   Python        : 3.14.7  Windows-10-10.0.19045-SP0
   sys.prefix    : D:\Code\AutoConsole\runtime\python
  Bundled packages:
     prefect     : 3.8.7
     fastapi     : 0.142.1
     uvicorn     : 0.53.0
```

### 想用 pip 安装？

仍然支持，但不是必须的：

```bash
pip install -e .
```

---

## 2. 控制端和 Worker 端怎么配合

**控制端机器**：双击 `AutoConsole.bat` → `[1]`。浏览器打开 `http://127.0.0.1:8787/`，把启动时打印的 token 粘进去。

**每台 Worker 机器**：

1. 把整个文件夹拷过去。
2. 编辑根目录的 `agent.conf`，填上控制端地址和 token。
3. 双击 `start_agent.bat`（无菜单版，适合长期运行）。

```ini
# agent.conf
server = http://10.0.0.5:8787
token = <控制端启动时打印的 token>
name = gpu-box-01
prefect_api_url = http://prefect.internal:4200/api
work_pool = autoconsole
worker_type = process
```

- `token` 留空时，会自动读取同目录 `data\token.txt`（把控制端的数据目录一起拷过去就不用手填）。
- `prefect_api_url` 留空时，使用该机器自身的 Prefect 设置（已有的 `PREFECT_API_URL` / `PREFECT_PROFILE`）。
- **`work_dir` 留空 = 下发的脚本落到本项目的 `Scripts\` 目录。**

配置优先级：命令行参数 > 环境变量（`AUTOCONSOLE_*`）> `agent.conf` > 默认值。

Agent 启动后，GUI 的机器列表里就会出现这台机器。agent 会自动重连（1s → 20s 退避），并把机器 ID 存在用户目录，所以重启后历史记录仍然对得上。

`agent.conf` 支持的键：

| 键                    | 对应参数                                                                                                           |
| --------------------- | ------------------------------------------------------------------------------------------------------------------ |
| `server`              | `--server`                                                                                                         |
| `token`               | `--token`                                                                                                          |
| `name`                | `--name`                                                                                                           |
| `work_dir`            | `--work-dir`                                                                                                       |
| `pip_index_url`       | `--pip-index-url`（install_deps 默认 pip 源，默认清华镜像 `https://mirrors.tuna.tsinghua.edu.cn/pypi/web/simple`） |
| `prefect_api_url`     | `--prefect-api-url`                                                                                                |
| `prefect_api_key`     | `--prefect-api-key`                                                                                                |
| `prefect_profile`     | `--prefect-profile`                                                                                                |
| `work_pool`           | `--work-pool`                                                                                                      |
| `worker_type`         | `--worker-type`                                                                                                    |
| `worker_limit`        | `--worker-limit`                                                                                                   |
| `screen_enabled`      | `--screen / --no-screen`（默认开）                                                                                 |
| `screen_fps`          | 默认 2，范围 0.5–10                                                                                                |
| `screen_quality`      | 默认 55，范围 25–90                                                                                                |
| `screen_max_width`    | 默认 1280，范围 320–1920                                                                                           |
| `screenshot_on_error` | 任务失败时自动截图，默认开                                                                                         |

---

## 3. 项目目录

```
AutoConsole\
  AutoConsole.bat        一键启动（菜单）
  setup_env.bat          一键准备 Python + Prefect 环境 / 打包 runtime
  start_agent.bat        Worker 端一键启动（无菜单）
  agent.conf             Worker 端连接配置
  runtime\               内置 Python 3.14 + Prefect 3.8（约 160 MB）
  Scripts\               ★ 控制端下发的脚本都放这里
  data\                  控制端数据：自动生成的 token、上传的制品
  autoconsole\           源码
  tools\build_runtime.py 重新打包 runtime
```

**`Scripts\` 就是默认的同步目标目录。** 从 GUI 推送单个文件或整个文件夹，都会落到这里，目录结构原样保留。

> 注意：`Scripts\` 是纯同步目录。GUI 里勾了「镜像」模式后，目标端多余的文件会被删除，所以不要往里放工具脚本。
> Worker 机器只想共享同一份代码时，也可以用 `--work-dir` / `agent.conf` 里的 `work_dir` 指到任意目录。

---

## 4. GUI 能做什么

### 代码分发

- 单文件上传，或直接选中**整个文件夹**（`webkitdirectory`）。
- 目录结构原样保留，目标机器得到一模一样的内容。
- 自动跳过噪声目录/文件：`__pycache__`、`*.pyc`、`.git`、`.venv`、`node_modules`、`.prefect`、`.idea` 等。
- 增量同步：内容没变就跳过；勾选镜像模式会删除目标端多余文件。
- 传输走 ZIP，server 端解压存储，agent 端按 SHA-256 比对。

### 部署与运行

一条流程依次完成：

1. `ensure_work_pool` —— work pool 不存在就建（默认类型 `process`）。
2. `start_worker` —— 在这台机器上拉起 Prefect worker。
3. `deploy_flow` —— 创建/更新 process deployment。
4. 可选 `trigger_deployment` —— 立即触发一次运行。

Deployment 会自动写入：

- `entrypoint`：形如 `flow.py:my_flow`
- `job_variables.working_dir`：同步后的项目目录
- pull step：`prefect.deployments.steps.set_working_directory`

所以部署后的 flow 在**自己的项目目录**里运行，不会跑到 agent 的启动目录。

### 脚本里的第三方依赖

内置 runtime 只带 Prefect + AutoConsole 自己的依赖，下发的脚本一旦 `import` 了别的库就会报 `ModuleNotFoundError`。解决方式是**项目级虚拟环境**：

1. 项目目录里放 `requirements.txt`，同步后由 `install_deps` 任务执行：在 `<项目>\.venv` 建一个带 `--system-site-packages` 的 venv（能直接复用内置 Prefect），用 venv 里的 pip 装依赖。
2. `deploy_flow` 检测到 `.venv` 时自动把 `job_variables.command` 指到 `\.venv\Scripts\python.exe -m prefect.engine`，flow run 就在 venv 里执行。
3. `install_deps` 按 `requirements.txt` 的 SHA-256 指纹做幂等：内容没变直接跳过，改了才重装。

GUI 部署表单默认勾选「同步后安装依赖」，步骤顺序是 同步 → 安装依赖 → 部署。也可以直接通过任务 API 单独下发：

```bash
curl -X POST http://127.0.0.1:8787/api/tasks \
  -H "Authorization: Bearer <token>" \
  -H "Content-Type: application/json" \
  -d '{
        "agent_ids": ["..."],
        "steps": [{"kind": "install_deps", "params": {"project": "my-etl"}}]
      }'
```

`install_deps` 的参数：

| 参数           | 默认                                            | 说明                                                       |
| -------------- | ----------------------------------------------- | ---------------------------------------------------------- |
| `project`      | `default`                                       | 项目目录                                                   |
| `requirements` | `requirements.txt`                              | 相对项目目录的依赖文件                                     |
| `packages`     | 空                                              | 额外指定包（如 `["pandas>=2"]`），可不带 requirements 文件 |
| `index_url`    | `agent.conf` 的 `pip_index_url`（默认清华镜像） | 覆盖 pip 源                                                |
| `extra_args`   | 空                                              | 追加给 pip 的参数，如 `--find-links D:\wheels`             |
| `recreate`     | `false`                                         | 删掉 `.venv` 重建                                          |
| `required`     | `false`                                         | 找不到依赖文件时报错而不是跳过                             |

约束：

- venv 在目标机器上**现场创建**，不参与文件同步（`.venv/` 已在排除列表里，镜像模式也不会删它），所以换机器拷贝项目不会带过去失效的 venv。
- 目标机器需要能访问 `pip_index_url` 指定的镜像（默认清华 `https://mirrors.tuna.tsinghua.edu.cn/pypi/web/simple`，runtime 与项目 `.venv` 内也各有 `pip.ini` 指向它）；带 C 扩展的包需要匹配 Windows x64 + Python 3.14 的 wheel。
- 不想用 venv 时，可在部署 spec 里传 `use_venv: false` 关掉注入，或用 `command` 字段直接指定启动命令。

### 观察

- 每台机器的在线状态、Prefect 版本、work pool 列表。
- worker 状态（来自 Prefect API）与 agent 本地托管的 worker 日志。
- Worker 日志页：输入项目目录（如 `chuku/` 或 `chuku/logs/`），列出该机器 `Scripts/` 下的日志文件并分页查看，支持刷新与跳到最新。
- deployment 列表、运行记录、单个任务的实时日志与结果。
- 屏幕监看（见下一节）。

### 屏幕监看

GUI 的「屏幕监看」页可以同时看多台机器，用来确认自动化到底跑成了什么样：

- **只读**：只传 JPEG 画面，不发送鼠标键盘事件，物理上不可能误操作。
- **按需**：只有打开监看页并且窗口可见时才推流；切走标签页、控制台窗口隐藏、关闭控制台都会让 agent 立刻停止抓屏。
- **可调**：1–5 fps、640–1280 px 宽、三档画质；多显示器可逐台切换（`全部屏幕` 或单块屏）。
- **放大查看**：双击画面或点卡片上的「放大」进入大屏模式；滚轮缩放、拖拽平移、`1:1` / `适应窗口` / 浏览器全屏，`Esc` 退出。
- **走现有连接**：帧复用 agent 的 WebSocket，不额外开端口，NAT / 防火墙后面也能用。
- 同一台机器可以被多个控制台同时监看，服务端只维持一条抓屏流并转发给所有观看者。
- 抓屏依赖内置 runtime 里的 `mss` + `Pillow`（已打包）；agent 侧参数在 `agent.conf` 的 `screen_*` 项里。

带宽参考：1280×720 / 2 fps / 画质 55 约 100–200 KB/s 每台。多机网格建议降到 640 px、1 fps。

任务失败时 agent 会自动抓一张桌面图存到 `~/.autoconsole/screenshots/<task_id>.jpg`，路径会写进任务日志（可用 `screenshot_on_error = false` 关闭）。也可以直接下发 `screenshot` 任务按需取图。

> 限制：抓屏要求 agent 跑在**交互式登录会话**里（`start_agent.bat` 默认如此）。若把 agent 改成 Windows 服务（session 0），桌面永远抓不到 —— 这是 GDI 抓屏的固有限制，不是故障。锁屏、RDP 会话断开时会暂停并自动重试。
>
> **RDP 最小化**：抓屏抓的是 agent 所在会话的桌面。RDP 窗口一旦最小化（或锁屏、会话断开），Windows 会暂停该会话的显示表面，抓屏随之暂停；恢复窗口后会自动续流，不需要重新点「开始监看」。需要长时间离开又不想保留 RDP 窗口时，可管理员执行 `tscon <会话ID> /dest:console` 把会话还给物理控制台，或改用第二个虚拟桌面（`Win+Ctrl+D`）放置 RDP 窗口，而不是最小化。

---

## 5. 部署参数

GUI 的部署表单对应 `deploy_flow` 任务的 spec：

| 字段              | 必填 | 说明                                                                                                                                                         |
| ----------------- | ---- | ------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| `flow_name`       | 否   | flow 名称，不存在会自动注册；留空时先用入口文件所在项目的 `.venv` 加载入口函数，读取 `@flow(name=...)`，导入失败会回退为入口函数名并在任务日志里给出导入错误 |
| `deployment_name` | 是   | deployment 名称，最终标识为 `flow/deployment`                                                                                                                |
| `entrypoint`      | 是   | 例如 `flow.py:hello`                                                                                                                                         |
| `work_pool`       | 否   | 默认取 `agent.conf` 的 `work_pool`                                                                                                                           |
| `work_dir`        | 是   | 同步后的项目目录                                                                                                                                             |
| `paused`          | 否   | 创建后是否暂停                                                                                                                                               |
| `tags`            | 否   | 字符串数组                                                                                                                                                   |
| `parameters`      | 否   | 默认参数                                                                                                                                                     |
| `schedules`       | 否   | cron 字符串数组                                                                                                                                              |
| `job_variables`   | 否   | 追加到 `working_dir` 之外的 job 变量                                                                                                                         |

> `flow_name` 留空时，部署会在项目 `.venv` 的子进程里 import 入口文件来读取 `@flow` 名称，文件顶层代码会被执行一次（与 `prefect deploy` 一致）。导入失败时先用 AST 静态解析出 decorator 名继续部署，并在任务日志里给出导入错误；静态解析也失败才回退为入口函数名。

---

## 6. 任务 API

GUI 本身也是普通 HTTP 客户端，便于脚本化。

```bash
# 健康检查
curl http://127.0.0.1:8787/api/health

# 查看在线机器
curl -H "Authorization: Bearer <token>" http://127.0.0.1:8787/api/agents

# 对某台机器下发一个任务
curl -X POST http://127.0.0.1:8787/api/tasks \
  -H "Authorization: Bearer <token>" \
  -H "Content-Type: application/json" \
  -d '{
        "agent_id": "...",
        "steps": [{"kind": "list_work_pools"}]
      }'

# 查询任务结果
curl -H "Authorization: Bearer <token>" http://127.0.0.1:8787/api/tasks/<task_id>
```

一次 `POST /api/tasks` 可以给多台机器、每个机器多个 step。同一次提交的 step **按顺序执行**：前一个成功后才执行下一个；失败或取消会跳过该机器上剩余的 step。需要并行的独立任务请分多次提交。

交互式 API 文档：<http://127.0.0.1:8787/api/docs>

### Agent 任务类型

文件类：`agent_info`、`sync_files`、`install_deps`、`list_projects`、`browse_files`、`read_file`、`write_file`、`delete_path`、`list_logs`、`read_log`、`screenshot`

Prefect 类：`prefect_info`、`ensure_work_pool`、`start_worker`、`stop_worker`、`list_workers`、`deploy_flow`、`undeploy_flow`、`pause_deployment`、`resume_deployment`、`trigger_deployment`、`list_deployments`、`list_flow_runs`

### 制品接口

| 方法     | 路径                           | 说明                       |
| -------- | ------------------------------ | -------------------------- |
| `POST`   | `/api/artifacts/upload`        | 上传 ZIP 制品（multipart） |
| `GET`    | `/api/artifacts`               | 列出制品                   |
| `GET`    | `/api/artifacts/{id}/download` | 下载 ZIP                   |
| `DELETE` | `/api/artifacts/{id}`          | 删除制品                   |

---

## 7. 源码结构

```
autoconsole/
  __main__.py            serve / agent CLI，UTF-8 控制台适配
  config.py              ServerConfig / AgentConfig / agent.conf
  protocol.py            WebSocket 消息与任务状态定义
  fsutil.py              路径安全、ZIP、manifest、文件同步
  server/
    app.py               FastAPI 路由
    state.py             Registry / AgentSession / TaskRecord / GUI Hub
    connection.py        agent 侧 WebSocket 协议处理
    web/                 index.html / app.js / style.css
  agent/
    connection.py        AgentClient：重连、心跳、任务执行
    handlers.py          任务 handler 注册表
    prefect_ops.py       Prefect API / worker / deployment 封装
    screen.py            桌面抓屏 / JPEG 编码 / 推流线程
tools/
  build_runtime.py       重新打包 runtime\python
  runtime_sitecustomize.py  注入到 runtime 的隔离 shim
```

---

## 8. 重新打包 runtime

`runtime\` 是用**当前的** Python + Prefect 生成的。想升级 Python / Prefect，或换台机器重新生成：

````bat
setup_env.bat runtime         :: ??????? .venv??? Prefect ??? runtime
```

??????? Python ?????? Prefect?????????

```bat
AutoConsole.bat info            :: ??????
python tools\build_runtime.py --clean
AutoConsole.bat info            :: ????
````

脚本会做三件事：

1. 按依赖闭包算出需要的包（`prefect` + AutoConsole 的依赖，实测 104 个），不会把无关的包（playwright、opencv 之类）打进去。
2. 复制解释器与这些包到 `runtime\python`。
3. 写入 `runtime\manifest.json` 记录版本清单。

常用参数：

| 参数                  | 说明                          |
| --------------------- | ----------------------------- |
| `--clean`             | 先删掉整个 `runtime\` 再构建  |
| `--dry-run`           | 只打印依赖闭包，不复制        |
| `--prefect-extras uv` | 额外打进 Prefect 的可选依赖组 |

注入的 `sitecustomize.py` 会把本机用户级 site-packages 从 `sys.path` 里剔掉，避免目标电脑上碰巧装了同版本 Python 时发生包串味，保证内置环境行为一致。

---

## 9. 排错

| 现象                                                       | 排查                                                                                                                                                                                                                                                                                                      |
| ---------------------------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| 双击 bat 提示找不到 `runtime\python\python.exe`            | 拷贝时漏了 `runtime\` 文件夹，必须整个目录一起拷                                                                                                                                                                                                                                                          |
| GUI 里看不到机器                                           | agent 的 `server` 是否可达；token 是否一致；两边防火墙                                                                                                                                                                                                                                                    |
| `prefect_info` 失败                                        | 该机器能否 import `prefect`、`prefect_api_url` 是否正确                                                                                                                                                                                                                                                   |
| Prefect 启动报 `Can't locate revision identified by '...'` | 数据库被更高版本的 Prefect 迁移过（例如用系统 Python 的 Prefect 对同一个库执行过 `prefect server start`），而 `runtime` 里的 Prefect 版本较旧。用与数据库同版本的 Prefect 启动服务，或升级 `runtime` 的 Prefect 后再跑 `tools/patch_prefect_runtime.py`；不要把不同版本的 Prefect server 指向同一个数据库 |
| 部署成功但 flow 报找不到模块                               | 确认 entrypoint 形如 `flow.py:flow_name`，且 `work_dir` 指向同步后的目录                                                                                                                                                                                                                                  |
| flow 报 `ModuleNotFoundError`（脚本用了第三方库）          | 项目里放 `requirements.txt` 并执行 `install_deps`（GUI 部署默认勾选），确认部署后 `job_variables.command` 指向 `.venv`                                                                                                                                                                                    |
| worker 状态 `NotReady`                                     | worker 正在注册或 Prefect API 不可达，看 agent 日志                                                                                                                                                                                                                                                       |
| 同步后文件对不上                                           | 确认没有命中排除规则；镜像模式会删除目标端多余文件                                                                                                                                                                                                                                                        |
| 日志里有 `coerced ... to str`                              | 内部序列化告警，已在 Prefect 3.8.x 上清零；若再次出现请附上具体任务                                                                                                                                                                                                                                       |
| 屏幕监看一直黑屏                                           | agent 是否跑在登录会话（不是 Windows 服务）；机器是否锁屏 / 显示器休眠                                                                                                                                                                                                                                    |
| RDP 最小化后画面中断                                       | 正常现象：显示表面被暂停，1.5 秒重试一次，恢复窗口后自动续流；长期离开用 `tscon <会话ID> /dest:console` 或把 RDP 窗口放到第二个虚拟桌面                                                                                                                                                                   |
| 监看提示缺少 mss / pillow                                  | 该机器的 `runtime\` 是旧版本，用新版整个文件夹覆盖，或 `pip install mss pillow`                                                                                                                                                                                                                           |
| 控制台中文乱码                                             | bat 已内置 UTF-8；若仍乱码，先执行 `chcp 65001`                                                                                                                                                                                                                                                           |

调试：

```bat
AutoConsole.bat serve            :: 前台运行，直接看日志
python -m compileall -q autoconsole
```

---

## 10. 已知边界

- worker 生命周期保存在 agent 进程内存中：agent 进程退出，随它启动的 worker 也会停止。需要长期常驻请用任务计划 / 服务托管 agent 进程。
- 代码分发依赖 ZIP，不保留符号链接与文件权限位。
- 认证是单一共享 token，适合内网；暴露到公网请自行加反向代理与 TLS。
- 内置 runtime 只针对 Windows x64 + CPython 3.14 构建；其他平台请自行 `pip install -e .`。
- 屏幕监看是「慢速截图」而不是视频：1–5 fps、有压缩、无声音。需要实时操作请另配 VNC / 远控工具。
- 屏幕监看要求 agent 在交互式登录会话中运行。Windows 服务（session 0）无法抓屏；RDP 窗口最小化、锁屏、会话断开时抓屏会暂停，恢复后自动继续。
- 屏幕帧走 agent 的 WebSocket，单机带宽约 0.1–0.5 MB/s；多机同时监看请降低帧率和宽度。
