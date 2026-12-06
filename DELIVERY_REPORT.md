# 交付修复报告：启动失败计数/补测与快速退出误报

日期：2026-12-06
分支：`main`（未创建提交；按要求仅改动工作区）

## 一、问题复核（修复前实测复现）

在基线代码上用最小复现确认了任务描述的两个缺陷：

1. **启动失败仍扣额度且被当成断言失败**：注册一条命令指向不存在程序的用例
   `collect-launchfail-001`，再放一条可通过的采集补测用例，用旧调度器跑
   `["collect"] / max_launches=3`，结果为：
   - `started_count = 1`（命令根本没拉起，额度已扣）；
   - `failed_case_ids = ["collect-launchfail-001"]`，事件出现
     `error ... 执行异常: FileNotFoundError(2, 'No such file or directory')` 与 `abort`；
   - 补测用例从未派发，轮次 `failed`、采集缺测。
   根因：旧代码在创建子进程任务**之前**就 `started_count += 1`；而
   `asyncio.create_subprocess_exec` 的 `FileNotFoundError` 在任务内抛出，
   被 `_on_done` 的 `task.result()` 异常分支统一记为“执行异常”并置
   `_assertion_abort = True`。
2. **快速退出被误报执行异常**：并发跑 60 条 `/bin/true` 时，
   `app/runner.py:69` 的 `os.getpgid(proc.pid)` 全部抛
   `ProcessLookupError: [Errno 3] No such process`；30 条并发秒退
   `python -c "exit(0)"` 中 18 条同样抛出。根因：进程退出极快时，
   asyncio 子进程回收线程在 `create_subprocess_exec` 返回后、`getpgid`
   之前就回收了 pid；该异常逃逸出 `run_command` 任务，被调度器当成执行异常并熔断。

## 二、修复内容（按文件）

### `app/runner.py`（启动/监控拆分 + 竞态防护）

- 新增 `LaunchError`：封装 exec 阶段失败（`FileNotFoundError`/`PermissionError`
  等 `OSError`），携带 `case_id / command / reason`，语义明确区别于“启动后非零退出”。
- 新增 `launch_command(...) -> LaunchedProcess`：只负责真正拉起进程；
  启动失败抛 `LaunchError`；`os.getpgid` 命中 `ProcessLookupError` 时
  置 `pgid=None`（进程确实启动过、只是已快速退出回收），不再让异常逃逸。
- 新增 `monitor_command(handle, timeout, on_event)`：承接原等待退出、
  超时 SIGTERM→宽限 2s→SIGKILL 整组、轮询 `/proc` 确认全退、输出截断采集逻辑；
  状态仍为 `passed / failed / timeout`，严格按退出码与时限判定。
- `run_command(...)` 保留为兼容入口（现有 `tests/test_runner.py` 与外部调用不变）：
  启动失败时返回 `status="launch_failed"` 的 `RunResult`（`exit_code=None`、
  `launch_error=原因`），不抛异常。`RunResult.to_dict()` 新增 `launch_error` 字段。

### `app/scheduler.py`（计数时机、启动失败跳过补测、上限守恒）

- 调度循环改为**启动握手**：先做可行性/名额判定（在途 ≥ 2 先等名额），再
  `await launch_command(...)`；**只有启动成功才 `started_count += 1`** 并记录
  `launch_count` 事件，随后创建 `monitor_command` 任务纳入 `_in_flight`。
  启动 await 期间调度协程不并发派发，因此“等待启动结果”时并行上限 2 与额度上限
  都不会被突破；名额检查在启动之前。
- 启动失败捕获 `LaunchError`：`_record_launch_failure` 写入
  `Round.launch_failures`（`case_id/title/modules/command/reason/at`）与
  `launch_failed_case_ids`，记录 `launch_failed` 事件；该用例 id 同时进入
  `used`，**本轮跳过、不会重复选中**；不增计数、不置熔断，循环按原剩余额度
  重新做集合覆盖可行性并另选补测用例。
- `Round.to_dict()` 新增 `launch_failures`、`launch_failed_case_ids`、`case_ids`；
  `RoundManager.start_round(..., case_ids=None)` 支持把候选限定为指定用例
  （页面一键样例）。
- `_on_done` 增加防御性 `launch_failed` 分支：任何路径下启动失败都不会被
  误归类为断言失败。真正的非零退出仍走 `failed_case_ids + _assertion_abort`，
  熔断语义不变；监控任务本身的意外异常仍按执行异常兜底。
- 顺手修正不可行事件在 `need is None` 时打印“至少还需 None 条”的文案。
- 收尾放行判定不变：选中模块全部有**通过**覆盖且 `failed_case_ids` 为空才放行；
  启动失败不阻断放行，但若模块最终缺测仍列出模块。

### `app/main.py`（API 与页面）

- `POST /api/rounds` 请求体新增可选 `case_ids: list[str] | null`；
  非空时校验 id 必须存在于注册表（未知 id / 空列表返回 400），透传调度器。
- 单页前端：
  - 控制区新增三个一键样例按钮：**① 启动失败后补测（采集）**、
    **② 快速退出（缓存秒退）**、**③ 超时补测（采集）**；按钮与“实跑一轮”
    在轮次期间统一禁用、`settled` 后恢复。
  - 指标栏新增“启动失败跳过”计数；新增“未能启动的用例”卡片，表格展示
    用例/标题/命令/失败原因/发生时刻。
  - 结果状态映射增加 `launch_failed`；事件时间线为 `LAUNCH_FAILED`、
    `LAUNCH_COUNT` 增加配色；轮询渲染逻辑适配新字段。
  - 内联脚本通过 `node --check` 语法校验。

### 内置用例与脚本

- `app/tests/registry.py`：注册表 8 → 10 条。
  - 新增 `collect-launch-fail-001`（priority 5）：命令
    `/opt/gateway-ci/bin/collect-check`（镜像与本机均不存在的采集检查程序），
    稳定触发 exec 阶段 `FileNotFoundError`；
  - 新增 `cache-quick-001`（priority 5）：运行新脚本
    `app/tests/scripts/quick_exit_pass.py`，不 sleep、立即 `exit 0`，
    作为快速退出样例；它是缓存模块优先级最高的候选，普通勾选“缓存”即可秒跑。
  - 排序经过刻意安排：两条新样例不改变既有 `collect-timeout-001 →
    collect-basic-002` 的结果序列（启动失败只进 `launch_failures` 不进
    `results`；秒退样例属缓存模块且不插入采集超时补测路径），原有 17 个
    测试的契约保持成立。
- `README.md`：调度规则扩为 10 条（新增启动失败/快速退出条款），更新目录结构、
  页面操作、五个演示样例、API 新字段与自测数量。

### 测试

- 新增 `tests/test_launch_fast.py`（15 个用例）：
  - runner：缺失程序返回 `launch_failed` 结果 / `LaunchError`；24+24 条并发
    秒退命令零异常；秒退非零码按退出码 7 判 `failed`；
  - scheduler（monkeypatch 合成用例）：启动失败不扣额度且补测通过、
    额度为 1 时唯一额度留给补测、所有候选都启动失败时 `started_count=0`
    并列出缺测模块且 `failed_case_ids=[]`、启动失败夹杂两条 1s 并行慢命令时
    峰值 ≤ 2 且真并行（总用时 < 2.5s）、启动失败后遇到真断言失败仍只熔断一次；
  - API（真实 ASGI + 真实子进程）：meta 含新样例、两个一键样例全链路、
    普通勾选缓存首条即秒退样例、普通勾选采集默认流（启动失败→超时回收→
    基础补测）最终放行且 `started_count=2`、未知 `case_ids` 返回 400。

## 三、实测结果

### 1. 自动化测试

- 修复前基线：`pytest -q` → **17 passed in 26.57s**（环境先安装
  `requirements.txt` 与 pytest/pytest-asyncio/httpx 到用户 site）。
- 修复后全量：`pytest -q` → **32 passed in 32.28s**
  （原 17 个全部保持通过 + 新增 15 个）；`python -m compileall app tests` 通过。

### 2. 缺陷修复的定向复测（修复后）

- 并发秒退竞态：60 条 `/bin/true` + 30 条秒退 Python 经 `run_command`
  并发 → 全部 `passed`，异常数 0（修复前分别为 60/60 与 18/30 异常）。
- 启动失败样例经调度器（限定候选）：`passed`，`started_count=1/2`，
  `launch_failed_case_ids=['collect-launch-fail-001']`，原因
  `FileNotFoundError: [Errno 2] No such file or directory: '/opt/gateway-ci/...'`，
  `results=[collect-basic-002(passed)]`，`failed_case_ids=[]`。
- 快速退出样例：`cache-quick-001 passed exit_code=0 duration≈0.013–0.019s`。
- 普通勾选采集（全量顺序）：事件序列为
  `collect-launch-fail-001(launch_failed，不计数) → collect-timeout-001(timeout，
  回收 PID) → collect-basic-002(passed)`，最终 `passed`、`started_count=2`，
  结果 id 序列与既有契约完全一致。
- 普通勾选上报：`report-assert-001` 退出码 1 → `failed`、`started_count=1`、
  熔断不补测，行为不变。

### 3. 真实 HTTP 服务（按容器 CMD 启动 uvicorn）

以 `python3 -m uvicorn app.main:app --host 127.0.0.1 --port 8000`
（与 Dockerfile 的 CMD 等价，工作目录对应容器 `/app`）启动后，用 HTTP 脚本
模拟页面轮询完成 6 组核对，全部通过：

- `GET /` 首页含三个样例按钮、`launchCard`、`rLaunchFail` 等标记；
- 样例① API：`200 → settled → passed`，`started=1/2`，启动失败明细含原因；
- 样例② API：`passed`，结果行 `cache-quick-001 / code 0 / duration 0.015`；
- 一轮一跑：采集轮进行中再次 `POST /api/rounds` → **409**
  “上一轮测试尚未收尾…”；原轮约 4.28s 收尾放行（含 2s 时限 + 2s 宽限 +
  SIGKILL 回收），gate 事件仅 1 条；
- 上报断言轮 → `failed / started=1 / failed_case_ids=['report-assert-001']`；
- 未知 `case_ids` → **400**；`GET /api/rounds` 历史快照正常累积。
- uvicorn 日志无 5xx、无 traceback（仅有上述预期的 409/400 访问行）。

### 4. 页面真实脚本交互（jsdom）

用 jsdom 24 加载服务器返回的完整首页、以 Node 22 fetch 桥接真实后端并执行
页面内联脚本，模拟点击按钮：

- 三个样例按钮与 3 个模块勾选框正常渲染（`node --check` 对内联脚本语法校验通过）；
- 点击“① 启动失败后补测”：状态徽章 **放行**，`实际启动次数=1`，
  `启动失败跳过=1`，启动失败卡片可见且行内容为
  `collect-launch-fail-001 … /opt/gateway-ci/bin/collect-check … FileNotFoundError… 0.006s`，
  结果表仅 `collect-basic-002`，时间线含 `LAUNCH_FAILED`；
- 点击“② 快速退出”：**放行**，启动失败卡片隐藏，结果行
  `cache-quick-001 / 退出码 0 / 通过`。

## 四、Docker Compose 情况与复现方式

本交付沙箱内**没有 Docker CLI、没有 daemon、也没有 `/var/run/docker.sock`**，
当前用户为 `node`（无 sudo/root），非特权用户命名空间被沙箱拒绝
（`unshare -Urn` → Operation not permitted），因此无法在本环境实际执行
`docker compose up --build`。已做的等价核对：

- `docker-compose.yml` 通过 YAML 解析，服务/端口 `8000:8000`、`init: true`、
  healthcheck 与单 uvicorn worker 配置完好；`Dockerfile` 未改动，
  `COPY app ./app` 会把新增的 `app/tests/scripts/quick_exit_pass.py` 一并打入镜像；
- `requirements.txt` 三个固定版本（fastapi 0.115.6 / uvicorn[standard] 0.34.0 /
  pydantic 2.10.4）已实际安装并驱动上述全部测试与服务；
- 容器启动命令与本地实测命令一致。

在具备 Docker 的环境中按 README 执行即可完成最终页面验收：

```bash
cd /workspace
docker compose up --build      # 打开 http://localhost:8000
# 点击“① 启动失败后补测（采集，约 1 秒）”应见：放行、实际启动 1/2、
#   启动失败卡片列出 collect-launch-fail-001 与 FileNotFoundError、结果仅 collect-basic-002
# 点击“② 快速退出（缓存秒退）”应见：放行、cache-quick-001 通过、退出码 0、耗时约 0.02s
# 也可手动勾选“采集”+额度 3 点“实跑一轮”，观察 启动失败→超时杀组→补测 全链路
```

## 五、未完成项与说明

1. **未在本沙箱内真正运行 Docker Compose / 真实浏览器**（环境无容器运行时与
   root，见上节）；页面逻辑已用等价的 uvicorn + HTTP E2E + jsdom 点击验证，
   但 `docker compose up --build` 后的浏览器目视验收建议在评测/部署环境执行一次。
2. 为跑测试，在当前容器的用户 site（`~/.local/lib/python3.11/site-packages`）
   安装了 pytest 9、pytest-asyncio 1.5、httpx 及运行时依赖；这些是环境依赖，
   未写入仓库（运行时依赖仍以 `requirements.txt` 为准，测试依赖见 README）。
3. 未创建 git 提交（遵循“仅在用户要求时提交”）；仅执行过
   `git reset --mixed HEAD` 把平台快照遗留的空索引/暂存删除状态规范化，
   **工作区文件未受影响**；当前改动为 5 个修改文件 + 2 个新增代码/测试文件
   + 本报告与新脚本。
4. 设计上把“启动失败明细”放在独立字段 `launch_failures` 而不混入 `results`
   （`results` 严格表示“实际启动的命令结果”），以保持既有 API 结果序列契约；
   页面已同时提供专属卡片与时间线事件，若后续评测约定要求启动失败也出现在
   `results` 中，可在 `_record_launch_failure` 处追加一条 `launch_failed`
   结果记录（runner 已支持该状态）。
