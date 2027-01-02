# 观潮项目索引

观潮用于跟踪 ETF 行情、份额、披露与政策，提供手机仪表盘、定时简报和价格预警。
先按下方「AI 资源地图」定位域与读写边界，再查任务入口与 [文档索引](ai-plan/INDEX.md)。安装和配置见 [README](README.md)。

面向用户的长期路线、进度和阶段总结放在 `Doc/`，统一从[观潮进度总览](Doc/README.md)进入。这里只存脱敏内容，技术任务与验收原件沿用原目录。

五策略 QQ 提醒见[文案与对账](tools/strategy_brief.py)、[事件去重](tools/strategy_qq.py)、[启动器](deploy/run_strategy_qq.sh)、[调度](deploy/strategy_qq.cron)。独立读取模拟账本，运行和停用步骤见[五策略 QQ 提醒](ai-plan/五策略QQ提醒.md)。本地[手机排版验收](tools/check_strategy_qq_mobile.py)仅使用模拟数据，配套[消息测试](tests/test_strategy_qq.py)。

## AI 资源地图（先定域、再读文件，避免扫描冻结区）

| 域 | 核心路径 | 状态 | AI 读写边界 |
|---|---|---|---|
| **1. 生产监控与推送** | `etf_monitor/`、`deploy/`、`compose.yaml` | 线上活跃 | 精简核心包（~22 文件），改云端前先只读 `pull_cloud_monitor` |
| **2. 纸面前瞻与发布验收** | `tools/paper_forward*.py`、`tools/check_validation_bundle.py`、`tools/validation_publish_plan.py`、`tools/execution_deviation.py`、`tools/strategy_validation.py` | 活跃开发 | 单体较大，禁止再向 >100KB 文件堆新特性；真实副本优先只读验证 |
| **3. 仪表盘与日常运维** | `tools/app.html`、`tools/dashboard.py`、`tools/trends.py`、`tools/cloud_collect.py`、`tools/check_*ui.py` | 稳定维护 | 改源模板勿改 `dist/` 生成物；UI 检查需 Playwright |
| **4. 冻结/归档研究区** | `tools/q007_*.py`、`tools/q006_*.py`、`tools/*equipment*.py`、`tools/national_team_*.py`、`ai-plan/archive/` | **已冻结（默认跳过）** | 未被点名时**禁止加载上下文或新增代码**（仅 `q007_observations.py` 按需沉淀日频观测） |
| **5. 私人投资助理** | `tools/personal_cio/`、`tests/test_personal_cio*.py` | B1–B4 本地合成验收 | 估值、归因与简报只读。禁止读取私人档案、联网或外发 |

## 从任务找入口

| 任务 | 从这里开始 | 改动后重点核对 |
|---|---|---|
| 私人投资助理 B1（纯合成、离线） | [接口](tools/personal_cio/__init__.py)、[模型](tools/personal_cio/models.py)、[事件字段](tools/personal_cio/events.py)、[账本](tools/personal_cio/ledger.py)、[批次记账](tools/personal_cio/book.py)、[按日重放](tools/personal_cio/reconcile.py) | [命令行](tools/personal_cio/cli.py)、[合成样例](tools/personal_cio/demo.py)、[专项测试](tests/test_personal_cio_ledger.py)。仅在临时目录或 B1 演练目录操作，不读取私人档案 |
| 私人投资助理 B2（只读估值） | [离线观测与截止时刻](tools/personal_cio/market_feed.py) → [账本回执、四层估值与对账](tools/personal_cio/valuation.py) → [午晚演练](tools/personal_cio/valuation_demo.py) | [估值测试](tests/test_personal_cio_valuation.py)、[同日补录与复算](tests/test_personal_cio_capture.py)、[验收回执](ai-docs/collab/inbox-gemini/20270101-私人投资助理B1微调与B2估值快照验收回执.md)。运行 `python -B -m tools.personal_cio.cli demo-valuation` |
| 私人投资助理 B3（离线合成） | [损益与回撤](tools/personal_cio/attribution.py)、[代理与行业](tools/personal_cio/exposure.py)、[约束](tools/personal_cio/risk.py)、[压力测试](tools/personal_cio/stress.py)、[合成演练](tools/personal_cio/risk_demo.py) | [归因测试](tests/test_personal_cio_attribution.py)、[风险测试](tests/test_personal_cio_risk.py)、[回执](ai-docs/collab/inbox-gemini/20270101-私人投资助理B3账户归因与压力测试验收回执.md)。运行 `python -B -m tools.personal_cio.cli demo-risk` |
| 私人投资助理 B4（离线简报） | [信号与计划](tools/personal_cio/signals.py) → [四态裁决与模板](tools/personal_cio/brief.py) → [离线页面](tools/personal_cio/render_html.py)。另见[合成演练](tools/personal_cio/brief_demo.py)和[备份核验](tools/personal_cio/backup_check.py) | [简报测试](tests/test_personal_cio_brief.py)、[时点与完整性反例](tests/test_personal_cio_freshness.py)、[B3.1 与 B4 回执](ai-docs/collab/inbox-gemini/20270101-私人投资助理B3.1微调与B4简报验收回执.md)。运行 `python -B -m tools.personal_cio.cli demo-brief` |
| 五日试用准备（合成） | [独立公共采集](tools/cio_public_feed.py) → [只读验包与演练](tools/personal_cio/trial.py) → [加密恢复](tools/cio_trial_rehearsal.py) → [试读页](tools/personal_cio/trial_preview.py) | [试读与授权清单](Doc/五日离线试用准备.md)、[反例测试](tests/test_personal_cio_trial.py)、[离线手机验收](tools/check_cio_trial_ui.py)。`python -B -m tools.cio_trial_rehearsal` 无真实账户入口 |
| 四路信号只读导出 | [命令、雷达与基金](tools/cio_signal_export.py) · [只读文件与回执](tools/cio_signal_inputs.py) · [纸面计划和结算](tools/cio_signal_paper.py) · [价格预警](tools/cio_signal_alerts.py) | `python -B -m tools.cio_signal_export --help`。仅显式离线副本。[专项测试](tests/test_cio_signal_export.py)与[验收回执](ai-docs/collab/inbox-gemini/20270102-四路真实信号只读导出适配器验收回执.md) |
| 价格预警收盘留存 | [独立留存与核验](tools/cio_alert_close.py) · [字段和摘要](tools/cio_alert_evidence.py) · [服务模板](tools/cio_alert_units/guanchao-alert-close.service) · [定时模板](tools/cio_alert_units/guanchao-alert-close.timer) | [合成测试](tests/test_cio_alert_close.py)与[收盘留证清单](Doc/预警收盘自动留存.md)。留存器独立读取监控卷，晚间只读已关闭副本。未安装、未启用 |
| 私人简报的外部来源 | [来源时点、完整性与版本](tools/personal_cio/signal_receipts.py) → [账本及信号核对](tools/personal_cio/brief.py) | [来源掉线、修订和计数反例](tests/test_personal_cio_sources.py)。四路独立，缺回执不能判定无事件 |
| 私人简报的账本时点 | [留存流水回执](tools/personal_cio/valuation.py) → [分时重放](tools/personal_cio/brief_demo.py) → [离线命令](tools/personal_cio/cli.py) | [三时点测试](tests/test_personal_cio_bundle_capture.py)和[使用说明](Doc/五日离线试用准备.md)。期初、期末及可选盘中回执，最新简报拒绝隐藏后续流水 |
| 五日反馈核对（合成） | [逐日回执、计数与暂停条件](tools/personal_cio/trial_review.py) | [缺答、重复、修订与暂停测试](tests/test_personal_cio_trial_review.py)。`python -B -m tools.cio_trial_rehearsal --review-demo` 只演示虚构回答 |
| 最近收盘公开源验收 | [日历核对与独立采集子进程](tools/cio_close_probe.py) | [跨年、迟到与时点测试](tests/test_cio_close_probe.py)。`--probe` 联网检查固定清单，`--check` 仅从标准输入离线复核，跨日补采隔离 |
| 全市场雷达（本地待审） | [采集](tools/market_radar_fetch.py) → [独立库](tools/market_radar_store.py) → [增量校验](tools/market_radar_incremental.py) → [日更](tools/market_radar_data.py) → [导出](tools/market_radar.py) → [首页](tools/app.html) | [数据测试](tests/test_market_radar_data.py)、[增量测试](tests/test_market_radar_incremental.py)、[指标测试](tests/test_market_radar.py)、[手机验收](tools/check_market_radar_ui.py)、[审批单](ai-plan/观潮-全市场雷达-部署审批单.md) |
| 五策略稳健性复核（离线） | [成本、回撤和收益集中度](tools/strategy_robustness.py) | [反例测试](tests/test_strategy_robustness.py)、[口径和结果](ai-plan/观潮-五策略稳健性复核.md) |
| Q002 与 Q003 期初风险预算对照 | [独立重算整手、成本和逐日损益](tools/strategy_risk_pair.py) → [本机交互对照](tools/strategy_risk_view.py) | [方法](ai-plan/观潮-Q002与Q003同风险复核方案.md)、[结论](Doc/Q002与Q003同风险复核.md)、[反例](tests/test_strategy_risk_pair.py)。固定两段已知历史，不写前瞻 |
| 护盾、左侧与轮动分项复核 | [隔离回放](tools/strategy_event_study.py) → [下行、轮次、换仓与重叠](tools/strategy_events.py) → [离线交互页](tools/strategy_event_view.py) | [登记方案](ai-plan/观潮-护盾左侧与轮动分项复核方案.md)、[复核结论](Doc/护盾左侧与轮动分项复核.md)、[反例](tests/test_strategy_events.py)。已知历史，不改原规则 |
| 修改定时简报 | [调度与命令](etf_monitor/__main__.py) → [生成与保存](etf_monitor/report.py) → [短版](etf_monitor/outlook.py) | [短版测试](tests/test_outlook.py)、原文与短版的日期 |
| 修改 QQ 投递 | [投递状态](etf_monitor/push.py)、[QQ 客户端](etf_monitor/qq.py) | [监控测试](tests/test_monitor.py)、同一时点不重复发送 |
| 场外基金退出复核 | `etf_monitor/fund_review.py`、[检查与停用](README.md#场外基金仓位复核) | `tests/test_fund_review.py`，同日净值、只退不进、4只合并总览 |
| 多源极速行情与个人量化回测原型 | `tools/quant_engine.py`、`tools/splits.py` | `tests/test_quant_engine.py`，双源量对齐、除权份额修复、T+1 与零未来函数 |
| 本地极速批量行情（仅本地分析，禁上云） | `tools/local_quotes.py` | `tests/test_local_quotes.py`，东财 `push2` 批量主源 + 腾讯 `qt.gtimg.cn` 自动兜底与 502/403/429 短冷却熔断；严禁接入云端 `etf_monitor/` |
| 纸面前瞻台账、多策略与排行榜（P0-P2） | `tools/paper_forward.py`、`tools/paper_forward_integrity.py`、`tools/paper_forward_strategies.py`、`tools/paper_forward_leaderboard.py`、`tools/pull_paper_forward.py` | `tests/test_paper_forward.py`、`tests/test_paper_forward_integrity.py`、`tests/test_paper_forward_strategies.py`、`tests/test_paper_forward_leaderboard.py`，单快照、逐键对账、Q004/Q005、全量台账榜单 |
| 五策略历史回放与全收益基准 | [只读回放](tools/paper_forward_replay.py)、[独立 H00300 缓存](tools/paper_forward_benchmark.py)、[运行方法](README.md#五策略历史回放与全收益基准) | [回放测试](tests/test_paper_forward_replay.py)、[基准测试](tests/test_paper_forward_benchmark.py)，份额滞后、公告采集时间、拆分与分红，基准缺失只暂停排名 |
| Q006 v1 组合策略离线回测与消融（研究态） | `tools/q006_replay.py`、`tools/q006_ablation.py` | `tests/test_q006_replay.py`、`tests/test_q006_ablation.py`，只读快照复现、原五套对账、消融隔离与零未来函数，结果仅写 `data/q006-v1/` |
| Q007 跨资产轮动盘点与预注册方案（研究态） | `tools/q007_asset_study.py` | `tests/test_q007_asset_study.py`，只读历史库盘点、相关性与缺口阻断，结果仅写 `data/q007-research/` |
| Q007 独立行情份额、净值行动与时点核验 | `tools/q007_market_collect.py`、`tools/q007_fund_evidence.py`、`tools/q007_evidence_check.py` | `tests/test_q007_market_collect.py`、`tests/test_q007_fund_evidence.py`、`tests/test_q007_evidence_check.py`，统一 JSONL 与 `time-evidence.jsonl` 版本摘要绑定契约、管理人净值交叉核验、外部日历与 `ready_for_full_q007_backtest=false` |
| Q007 多年历史数据离线联验 | `tools/q007_history_diagnostic.py` | `tests/test_q007_history_diagnostic.py`，只读合并分年原件，对照开市日、上市日及跨源成交差异，分别输出五年和压力段的缺口与时间证据。仅用于数据诊断 |
| Q007 多年分红与份额变更 | [公告核对](tools/q007_action_history.py) | [测试](tests/test_q007_action_history.py)，按公告页码、代码、文档与 F10 逐项对照，含两笔无除权日严格留空、全窗口反向跳变扫描与时间证据防倒填 |
| Q007 本地接收记录 | [一次采集与截止时点重放](tools/q007_observations.py) | [测试](tests/test_q007_observations.py)，核验原件、失败不沿用旧值、多时点截点重放矩阵、字段级修订追踪与外部检查点；接收时刻不替代历史发布时间 |
| 前瞻副本与手机进度卡一体联验 | `tools/check_validation_bundle.py`、`tools/check_strategy_validation_ui.py` | `tests/test_check_validation_bundle.py`，同目录隔离、拒绝 WAL/拼接、交易日历截止日防过期（节假日/盘中宽限不误报）、5/20/40/60/120 日节点与 360/390px 手机验收 |
| 进度卡真实接入与自动报告离线预演（本地未跟踪） | `tools/validation_publish_plan.py` | `tests/test_validation_publish_plan.py`，只读派生、门禁复算、模拟禁入线上槽位、原子目录切换与一键回退演练；方案见 `ai-plan/五策略进度卡真实接入与自动报告方案.md` |
| 盘初开盘复盘与板块强弱静态报告 | `tools/opening_review.py` | `tests/test_opening_review.py`，09:35/09:45/10:00 因果采样、三文件防覆盖合并回放、A 股广度隔离、离线 360px/390px 静态页 |
| Windows 回归环境与隐私检查归属诊断 | `tools/check_regression_env.py` | `tests/test_check_regression_env.py`，独立子进程空值复现、环境错误不记通过、脱敏分类归属 |
| Q007 独立历史暂存与交易日缺口 | [暂存脚本](tools/q007_history_stage.py) | [暂存测试](tests/test_q007_history_stage.py)，只读历史快照，分开列出日期覆盖、静态字段契约和时点可见性。暂存结果不授权回测 |
| 闲置现金管理离线敏感性评估（研究态） | `tools/cash_management.py` | `tests/test_cash_management.py`，0% 基线不变、逆回购占款与 T+0 货基摩擦，结果仅写 `data/cash-mgmt-study/` |
| 统一状态灯与人工成交偏差追踪（离线原型） | `tools/system_health.py`、`tools/execution_deviation.py` | `tests/test_system_health.py`、`tests/test_execution_deviation.py`，交易日历防误报、脱敏聚合与滑点漏单统计 |
| 状态灯离线手机验收 | [状态灯验收脚本](tools/check_health_ui.py) | 使用合成服务快照检查过期、降级、错误标签和空计数 |
| 国家队资金信号 R1/R2 离线研究（只读） | `tools/national_team_signal_study.py`、`tools/national_team_risk_study.py` | `tests/test_national_team_signal_study.py`、`tests/test_national_team_risk_study.py`，因果协变量匹配、多重检验校正与分年度复核，结果仅写 `data/national-team-study-r2/` |
| 首日结算只读验收脚本（离线运维） | `tools/verify_first_day_settlement.py` | `tests/test_verify_first_day_settlement.py`，全程 SQLite `?mode=ro`、双批次独立对账、`H00300` 覆盖、状态灯联验及临时库偏差导入演练 |
| 五策略验证进度卡与 20 日自动报告（本地预览） | `tools/strategy_validation.py`、[页面模板](tools/app.html)（默认关闭，仅 `?sv_preview=1` 启用） | `tests/test_strategy_validation.py`、`tools/check_strategy_validation_ui.py`，只读隔离台账、截止日零未来泄漏、幂等留痕、360px/390px/1280px 验收，产物仅写 `data/strategy-validation-local/` |
| 阶段报告独立复算 | [复算工具](tools/validation_milestones.py) 的 `--compare-dir` | [节点测试](tests/test_validation_milestones.py)、`tests/test_strategy_validation_fills.py`，逐期重建原排行榜，对照本期和累计的五策略七项指标 |
| 改价格预警 | [实时快照](etf_monitor/quotes.py) → [规则与事件](etf_monitor/alerts.py) → [同源 API](etf_monitor/alerts_api.py) | [预警测试](tests/test_alerts.py)、观察规则授权与去重 |
| 改手机首页 | [页面模板](tools/app.html)、[数据打包](tools/dashboard.py) | [首页验收](tools/check_dashboard.py)、[预警交互](tools/check_alerts_ui.py) |
| 补采历史数据 | [日内数据](tools/guanchao_daily.py)、[历史库](tools/history.py)、[云端采集](tools/cloud_collect.py) | [更新测试](tests/test_history_update.py)、[截止日测试](tests/test_cloud_collect.py) |
| 份额晚到时的前瞻日线与自动补结 | [只导出日线](deploy/daily_channel.py)、[前瞻日线校验与备用源](tools/paper_daily.py)、[发布后补跑服务](deploy/guanchao-paper-forward-retry.service)、[锁内检查](deploy/pf_release_retry.py)、[运行脚本](deploy/run_paper_forward.sh) | [日线导出测试](tests/test_daily_channel.py)、[行情切换与停牌](tests/test_paper_daily.py)、[截止与去重](tests/test_pf_release_retry.py)，只读日线、原滞后份额门槛和两批共用快照 |
| 做历史研究 | [价份与跨年](tools/observations.py)、[宽基与设备对照](tools/outlook_research.py)、[研究归档](tools/research_archive.py) | 数据可用时间、样本去重、基准与版本 |
| 查页面发布 | [自动刷新](deploy/refresh.py)、[手动发布](tools/publish_dashboard.py)、[简报快照同步](tools/outlook_sync.py) | [刷新测试](tests/test_refresh.py)、页面和快照的日期与摘要 |
| 改线上监控 | [云端只读比对](tools/pull_cloud_monitor.py)、[容器编排](compose.yaml)、[预警反代](deploy/nginx-guanchao-alerts.conf) | 先看文末发布约束及 [审批单](ai-plan/观潮-自定义价格预警-部署审批单.md) |

## 数据流向

全市场雷达独立使用 `market_radar.sqlite`，日线与份额分开更新，首页仅读取同源 `market-radar.json`。[发布脚本](deploy/run_market_radar.sh)、[服务](deploy/guanchao-market-radar.service) 与 [定时器](deploy/guanchao-market-radar.timer) 待审批，禁止接入主刷新或策略台账。

```text
行情与公告 → monitor.sqlite → reports → deliveries → QQ 简报
实时报价 → 规则判断 → alert_events → 仅记录或按授权推送
4只场外基金已公布单位净值 → fund-review.sqlite → 新状态时晚间 QQ 退出复核
历史采集 → history.sqlite → 统计与研究 → research.sqlite（版本与快照）
只读历史库 + 冻结规则 → paper_forward.sqlite → 组合对账 + 独立 H00300 缓存 → paper-forward.json
离线历史回放 → 独立 JSON 结果，禁止混入前瞻台账
历史统计与详情页 + 页面模板 → dashboard → dist/guanchao-app.html → 手机页面
云端刷新 → 校验候选构建 → 发布页面、同步简报快照 → 切换 current
```

## 公共能力

| 需要 | 复用方式 |
|---|---|
| 时间、时点与监控库 | [core](etf_monitor/core.py) 的 `local_now()` 返回北京时间，`WINDOWS` 定义五个时点，`connect()` 管理 WAL 和建表 |
| 交易日 | [calendar](etf_monitor/calendar.py) 的 `TradingCalendar` 用于监控，`archive_session` 确定归档交易日 |
| 行情 | [market](etf_monitor/market.py) 取 5 分钟 K 线，实时批量快照用 [quotes](etf_monitor/quotes.py) 的 `fetch_snapshots` |
| 价格精度 | `classify_security` 判定证券和小数位，`parse_price_int`、`format_price` 处理定点整数价 |
| 通知 | `QQBot` 负责授权缓存加锁和发送，简报经 `push.send` 记录投递，预警单独记录事件 |
| 路径与产物 | [paths](tools/paths.py) 提供 `ROOT`、`DIST` 和 `write_dist`，改模板或生成器，避免直接修改生成文件 |

## 核心 SQLite 契约

下表只列主要表。括号内为主键，另列的唯一约束用于去重。库名按本地默认配置列出。

| 数据库 | 表与键 | 结构归属 |
|---|---|---|
| `monitor.sqlite` | `bars(provider, code, ended)`、`trade_days(day)` | [core](etf_monitor/core.py) |
| `monitor.sqlite` | `reports(mode, day, slot)`、`report_events(mode, event_id)` | [core](etf_monitor/core.py) |
| `monitor.sqlite` | `deliveries(day, slot)`，键中不含模式或渠道 | [core](etf_monitor/core.py) |
| `fund-review.sqlite` | `reviews(day)`，仅净值日期、发送状态和检查时间 | `etf_monitor/fund_review.py` |
| `monitor.sqlite` | `alert_rules(id)`、`alert_events(id)`，事件另有 `UNIQUE(rule_id, rule_version, delivery_mode, dedup_period)` | [alerts](etf_monitor/alerts.py) |
| `history.sqlite` | `daily(symbol, day)`、`units(code, day)`、`articles(url)` | [history](tools/history.py) |
| `q007-receipts.sqlite`（独立本地） | `identity`（唯一模式及版本）、`packets(seq)`，摘要唯一，保留原始响应 | [接收隔离与重放](tools/q007_observations.py) |
| `research.sqlite` | `rules(id, version)`、`snapshots(hash)` | [research_archive](tools/research_archive.py) |
| `paper_forward.sqlite` | `forward_runs(run_id)`、`forward_states(state_key)`、`forward_plans(plan_key)`、`forward_settlements(settle_key)`、`forward_batches(batch_id)`、`forward_batch_events(event_id)`、`forward_market_snapshots(snapshot_id)`、`forward_reconciliations(reconcile_id)`、`forward_alerts(alert_id)` | `tools/paper_forward.py`、`tools/paper_forward_integrity.py` |

## tools 按职责使用

- **采集与历史库**　云端由 `cloud_collect` 统一截止日，调用 `guanchao_daily` 和 `history`。早间用 `previous`，晚间用 `update`。
- **仪表盘与 UI**　[trends](tools/trends.py) 构建研究页并调用 `dashboard` 打包，`check_*` 用于页面验收。
- **云端发布与核对**　区分静态页面发布、简报快照同步和监控代码比对，任一步成功都不能证明另两步已完成。
- **历史研究**　`equipment_*`、`audit_equipment_*`、`verify_equipment_*` 对应 588170 专题、审计与复核。按专题查阅。

## 常用命令

在仓库根目录运行。PowerShell 使用本机备用依赖时可设置 `$env:PYTHONPATH='.deps;data/dashboard-test-deps'`。
若 Windows 临时路径含 `#`，研究测试可能无法打开 SQLite 文件。可在当前 PowerShell 会话设置 `$env:TMPDIR=(Get-Location).Path` 后重跑，确保仓库路径也不含 `#`。

| 目的 | 命令 |
|---|---|
| 全量单测 | `python -m unittest discover -s tests` |
| 纸面前瞻与备份 | [版本切换与核验](README.md#纸面前瞻的版本切换与核验)、[五策略验证进度与备份](README.md#五策略验证进度与备份)。`tools.pull_paper_forward --validation-snapshot` 可选独立目录联验。运行 `python -m unittest discover -s tests -p "test_paper*.py"` 和 `python -m unittest discover -s tests -p test_pull_paper_forward.py`。Linux 发布测试需在 Linux 或 WSL 执行 |
| 仅查 [索引链接](tests/test_project_index.py) | `python -m unittest discover -s tests -p test_project_index.py` |
| 提交前查 Git 收录 | `python tests/test_project_index.py --check-git`，检查两份索引、Doc 文档与本地链接目标，含已暂存文件 |
| 本地重建页面 | `python -m tools.trends`，需要本地历史库及配套数据，会写入研究归档和生成目录 |
| Playwright 手机验收 | `python -m tools.check_dashboard` 读本地产物，`python -m tools.check_alerts_ui` 用本地服务模拟行情与 QQ，均使用 Edge |
| 查看本地状态 | `python -m etf_monitor delivery-status`、`python -m etf_monitor alert-status`，默认连接本地监控库 |

## 业务约束

- ETF 扩份、成交放量与机构持仓披露分开解释，不能据扩份认定国家队买入。
- 回放以当时可获得的数据为准，区分行情日、份额日和披露时间。探索结果不得直接用作交易信号。
- 简报生成、平台受理、用户实收分别取证。`accepted` 只能证明平台受理。
- 预警配置 `ALERT_PUSH_MODE` 使用 `record` / `push`，事件表按 `record` / `qq` 分开去重。未经审批不切换、不补发，观察规则还须单独授权才能推送。

## 云端与安全红线

1. 改云端 monitor 前先运行 `python -m tools.pull_cloud_monitor`，需本机部署配置和 SSH 凭据。核对快照差异，禁止整目录覆盖。
2. [定时器](deploy/guanchao-refresh.timer) 在北京时间 08:30 补采、20:30 更新。[份额补采定时器](deploy/guanchao-units-retry.timer) 仅在份额缺失阻断更新后通过[补采服务](deploy/guanchao-units-retry.service) 检查沪深份额。[worker](deploy/guanchao-refresh.service) 从 `current` 构建，须同步 `current/tools/app.html`，仅改线上静态页会被后续构建覆盖。
3. 云端 `current/data` 是更新主库，本地研究前取一致性备份，不用本地旧库覆盖。中断恢复按 [云端手册](ai-plan/观潮云端更新方案.md) 核对页面和快照。
4. [2026-12-22 上线实测](ai-plan/观潮-自定义价格预警-仅记录上线验收记录.md) 中腾讯实时行情返回 HTTP OK、新浪返回 403，云端监控代码与本地有差异。变更前重新核对。
5. [Nginx 预警路由](deploy/nginx-guanchao-alerts.conf) 为 `/guanchao/api/alerts`，设 `no-referrer`。由反代注入内部令牌，后端校验 `ALERT_PROXY_TOKEN`，勿将令牌发给浏览器。
6. [预警写接口](etf_monitor/alerts_api.py) 要求 `X-Guanchao-Action: 1`。若带 `Sec-Fetch-Site` 必须同源，有 `Origin` 且配置允许列表时校验来源。
7. 本地测试不得外发真实 QQ。个人持仓、密钥、口令及接收人信息不得入仓、入日志或写入页面。
