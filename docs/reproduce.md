# 从干净克隆复现项目

仓库提供应用源码、配置模板、版本锁、零售发布门禁使用的修订清单以及已经取得的逐题成绩。安装时从公开发行渠道获取依赖与源数据，个人凭据只在本机配置。

## 启动两个工作区

在 Windows 安装 `uv`，启动 Docker Desktop 的 Linux 引擎，并保证 GitHub、镜像仓库和模型资产分发站点可访问。准备足够磁盘空间。仅零售源库约 489 MB，镜像、Python 环境和运行副本还会占用空间。

```powershell
uv run --no-project --python 3.12 python scripts/bootstrap.py --check-only
```

```powershell
uv run --no-project --python 3.12 python scripts/bootstrap.py
```

脚本使用 [版本锁](../locks/upstream-commits.txt) 下载所需源码，按 [招聘数据锁](../locks/data-sha256.txt) 和 [零售数据锁](../locks/retail-source.txt) 校验数据，并从锁定镜像提取 dbt 包缓存。已有完整输入可复用。遇到校验失败或不完整目录时，脚本会报出对应路径，原文件仍保留供排查。脚本首次从模板创建 `.env`，后续运行保留现有配置。

在 `.env` 中设置 `PLATFORM_DB_PASSWORD` 和 `PLATFORM_API_TOKEN`。使用对话功能时填写自己的 `DASHSCOPE_API_KEY`，正式 DeepSeek 评测使用自己的 `DEEPSEEK_API_KEY`。模型权限、额度和服务可用性以使用者账户为准。

```powershell
docker compose --env-file .env -f deploy/compose.yaml --profile metadata --profile retail up -d --build --wait
.venv/Scripts/python.exe -m uvicorn platform_app.api:app --host 127.0.0.1 --port 8010
```

另开一个终端启动 Worker，然后使用 `PLATFORM_API_TOKEN` 登录。 [本地工作台](http://127.0.0.1:8010/)

```powershell
.venv/Scripts/python.exe -m platform_app.worker --workers 2
```

零售工作区先运行「全仓处理」生成模型和血缘，再执行开发联调。要启用调度和看板，按 `.env.example` 设置 Airflow、Serving 和 Superset 的本地密码，再启动相应服务。正式业务发布仍须登记本机审批。 [部署与业务操作](operations.md)

```powershell
docker compose --env-file .env -f deploy/compose.yaml --profile operations --profile bi up -d --build airflow serving superset
```

## 可选语义校验与评测

### S0 联调证据

工作台和两个 Agent 服务启动后，可以核对本机工作台、PostgreSQL、两套 Agent 接口、页面资源和源库隔离性。通过后，`--register` 将新证据登记为 S0，并保留历史证据文件。

```powershell
.venv/Scripts/python.exe -m platform_app.runtime.verify_s0 --register
```

### Harbor 首次独立评测

使用现有评测运行器预览固定的 30 题和当前联调门禁。每次提交一题，每题一个正式判定。以同一报告继续时保留已执行场次，包括未通过的场次。Agent 可以在该场次内修复自己的候选 SQL。

```powershell
.venv-eval/Scripts/python.exe -m evaluation.run_deepseek --first-pass --fresh --list-only --sample evaluation/harbor-first-pass-fast30.json
```

确认联调门禁和 API 计费设置后，移除 `--list-only` 启动首题。继续时把 `--fresh` 换成 `--resume <报告路径>`，沿用同一题单和运行版本。 [固定题单](../evaluation/harbor-first-pass-fast30.json)

正式运行前，可用参考解和原版评分脚本预检同一题单。运行容器不接入网络，结果单独保存在预检目录。参考解的成绩用于检查评分链路。

```powershell
.venv-eval/Scripts/python.exe -m evaluation.harbor_preflight --sample evaluation/harbor-first-pass-fast30.json --task dbt-customer-lifetime-value
```

查看整套参考预检进度时使用 `--coverage`。继续预检时可加 `--pending-only`，仅跳过最近一次有可核验通过证据的题。预览时同时加 `--list-only` 可检查筛选结果。

如需按固定题单一次预检一题，使用 `--next`。报告只汇总评分器明确输出且日志摘要可核验的检查数。早期缺少日志摘要的报告仍可用原生结果确认参考解是否通过。

有同一题单的基线和新版本首次评测报告后，可离线核对两组原生证据，比较配对的首次通过数、Token 和验证后续跑次数。报告会列出缺少配对结果的题。

```powershell
.venv-eval/Scripts/python.exe -m evaluation.compare_first_pass baseline.json candidate.json
```

控制台中断后，续跑会用预先登记的运行 ID 找回完整、可核验的评分。如果原进程尚未写完结果，续跑会显示运行 ID，并等待下次执行时再检查。评分已写完的题保留原判定。工作台和预览命令会报告哪一阶段的证据校验失败及其原因。

```powershell
uv run --no-project --python 3.12 python scripts/bootstrap.py --evaluation --semantic-check
```

如只需要其中一个能力，可以只传入对应参数。DAComp DE 的任务库和独立评分库在评测时按锁定版本下载，完整工作台日常运行不需要这些数据。下载会占用额外磁盘空间。 [评测操作](operations.md#正式测评入口)

```powershell
.venv-eval/Scripts/python.exe -m platform_app.runtime.prepare_dacomp tasks gold
```

已发布的 30 题结果记录了模型、题号和各题成功时的执行版本。重新运行会产生新结果，模型输出、服务额度与执行日期均可能影响成绩。 [固定样本](../evaluation/harbor-sample-fast30-scale.json) · [历史成绩](../evaluation/harbor-results.json)
