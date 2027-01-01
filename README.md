# 国家队 ETF 动向监测

查看[观潮进度总览与发展路线](Doc/README.md)，了解五策略验证节点和私人投资助理 V1 的计划。

服务按沪深交易日历，在北京时间 09:00、11:00、13:00、14:30、15:00 生成简报，并通过 QQ 官方机器人「追追」主动发送到绑定账号的 **QQ 单聊**。清单包含 51 只境内交易的 ETF，分为 27 组。持仓方向按组内首只 ETF 较昨收的涨跌展示，主动基金只作行业近似，海外代理还受汇率和折溢价影响。回撤观察从具备完整历史收盘样本的组中，列出较近 20 个交易日最高收盘价下跌至少 5% 的前三组，附当日涨跌。计算使用场内未复权价格，分红或拆分会影响比较。四家机构官网公开披露、五分钟行情、简报和投递记录写入 SQLite。[完整时段及内容安排](ai-plan/国家队ETF动向监测实施计划.md#定时简报)

## 观潮手机仪表盘

手机浏览器打开 [观潮](https://tt-insight.com/guanchao/)，按本机 `data/guanchao-access.txt` 第二、三行输入独立用户名和密码。可从浏览器菜单添加到主屏幕。凭据文件仅供本机查看，请勿转发或提交。首页日期对应收盘快照，五分钟复盘另列数据日期。刷新按钮读取最近一次发布，离线版直接打开 `dist/guanchao-app.html`。

在已配置 SSH 主机密钥和发布凭据的电脑上，先运行 `python -m tools.guanchao_daily` 更新盘中复盘，再运行 `python -m tools.history update`。确认历史库更新成功、数据齐全后运行 `python tools/publish_dashboard.py`，无需重复初始化。发布和页面检查依赖见 `requirements-dev.txt`（Paramiko、Bcrypt、Playwright），主机地址沿用本机 `data/deploy_upgrade.py`。脚本核对独立认证、上传文件摘要及公网响应。可用安装了 Playwright 和 Edge 的环境运行 `python tools/check_dashboard.py --online` 检查线上页面。

QQ 详情链接默认关闭。仅在启用新版机器人并同时设置 `QQ_ALLOW_URLS=1` 和 `QQ_DASHBOARD_LINK=1` 时，简报会附上观潮网址。开启前请确认 QQ 允许发送相关域名，开启后简报也会保留原有公告链接。

### 全市场雷达（本地待审）

首页策略卡下方异步读取同目录的 `market-radar.json`。展开可查看六类风格和 14 只 ETF 的 5、20、60 日排名。行情与份额分列日期，申赎缺数显示「待补」。直接打开本地 HTML 时雷达不可用，其余页面仍可使用。

本地日更用 `python -m tools.market_radar_data update-core --day YYYY-MM-DD`，份额单独用 `update-units`。连续交易日逐只校验收盘快照、81 日复权行情、已核验的公司行动与当日净值注释。发现事件、快照不全或历史修订迹象时补查原始来源。交叉校验不通过时暂停该标的，禁止发布不完整日线。

同一目录下，12 小时内已核验的同日数据可复用。命令输出中的 `network` 和 `units_network` 分源统计请求次数，含失败与重试。加 `--refresh` 可主动复核修订，仍遵守 `market-radar-cooldown.json` 中的分源冷却时间。严禁将该文件或独立库放入网页目录。

在仓库根目录使用已有独立库离线导出，日期换成库内已收盘日。预览时将输出放在本地 HTTP 预览页旁，勿公开数据库目录。

```sh
python -m tools.market_radar_data verify --day 2026-12-30
python -m tools.market_radar export --as-of 2026-12-30 --output data/_scratch/market_radar/market-radar.json
python tools/check_market_radar_ui.py
```

参见[大池摸底研究报告](ai-plan/观潮-全市场ETF大池摸底研究报告.md)和[独立部署审批单](ai-plan/观潮-全市场雷达-部署审批单.md)。当前仅供观察，不改变五策略或 QQ 投递。

## 本地预览和回放

在项目根目录使用 Python 3.12 或 3.13。

~~~bash
python -m pip install -r requirements.txt
python -m etf_monitor preview --date 2026-11-27 --slot 13:00 --collect --check-notices
python -m etf_monitor --db data/replay.sqlite replay --date 2026-11-27 --collect --check-notices --output data/replay.md
python -m unittest discover -s tests -v
~~~

历史回放的行情使用实际五分钟线。公告回放使用当前仍可访问的原文和公告时间。只有发布日期、当天盘中先后未知的公告，从后续交易日窗口起纳入历史回放。[2026-11-27 新时点回放](ai-plan/2026-11-27新时点回放.md)

## 云端部署

将项目放在可出站访问行情源、机构官网和 QQ 官方机器人接口的 Linux 主机上，使用 Docker Compose 启动。

~~~bash
cp .env.example .env
docker compose up -d --build
docker compose logs --tail=100 monitor
~~~

默认模式为 `record`，定时生成简报并保存到持久卷。各时点默认等待 8 秒再处理行情，并再次检查公告。09:00 回顾上一交易日行情，13:00 行情截至上午 11:30，15:00 纳入收盘线和全天的放量重点。收盘线未齐且行情源已有返回时，按采集情况于 15:00:30 或此后重试一次。实际生成和投递时刻取决于数据返回速度。进程重启后可补跑近 15 分钟的时点。全年休市日期优先使用随项目发布的交易所安排，当前包含 2025、2026 年。未来年份由新浪交易日历补充，日期未覆盖时暂停该日出报并记录原因。交易所临时安排可在 `monitor.toml` 的 `calendar` 部分更新。

### 旧版个人微信配置

在 PushPlus 关注公众号、完成实名认证，并在主机的 `.env` 加入 `PUSHPLUS_TOKEN`。要让程序自动查询回执，使用用户 Token，开启 PushPlus 开放接口，将云主机出口 IP 加入安全 IP，并填写 `PUSHPLUS_SECRET_KEY`。密钥留在主机的 `.env`。[PushPlus 发送接口](https://www.pushplus.plus/doc/guide/api.html) · [PushPlus 开放接口](https://pushplus.plus/doc/guide/openApi.html)

~~~bash
docker compose run --rm monitor test-wechat
docker compose run --rm monitor delivery-status --refresh
~~~

确认测试消息在个人微信中可读后，将 `.env` 的 `MONITOR_MODE` 改为 `push`，运行 `docker compose up -d monitor` 应用配置。首份定时微信简报回顾最近 30 天，也会纳入该时段内仅落库的公告。发送状态 `accepted` 表示 PushPlus 已接单，`delivered` 表示 PushPlus 回执已发送。发送超时会先核对已有消息并保留未知状态。明确失败后可运行下面的重试命令。状态一直未知时，先在 PushPlus 和个人微信核对，确认此前消息未送达后，可加 `--confirmed-not-sent`。

~~~bash
docker compose run --rm monitor retry-wechat --date 2026-11-27 --slot 15:00
~~~

### 场外基金仓位复核

独立入口 `python -m etf_monitor.fund_review` 只预览 4 只场外基金（`025500`、`011840`、`014320`、`016708`）最近同日已公布的单位净值与退出复核状态，不写入投递库。来源为天天基金历史净值（单页上限 20 条，循环拉取 3 页拼接去重，共最近 60 条），和项目官网净值表分开。单日规则使用最近 10 个交易日（与前一净值日对照共 11 条），连续反弹续窗计数回溯最近 60 条，均线和高低点包含各自当日。单只基金发生分红折算、涨幅校验偏差或日期序列偏离严格多数时仅隔离标注该标的为「人工核对」，不阻断其余正常标的；当出现无严格多数（如 2-2 日期分裂）或全部标的不可用时停止判断。无需读取个人持仓，采用**只退不进**规则，绝不发出场外加仓提示。

| 新状态（按顺序判断） | 条件 |
|---|---|
| 破位控险复核 | 连续两天低于各自 5 日均线，且距最近 10 日高点回落至少 8%，且开放赎回。提示严禁补仓并核对降险。 |
| 反弹减仓窗口 | 站上 5 日及 10 日均线且高于 10 日均线至少 1%（或距 10 日低点反弹至少 2%），或连涨两日且距 10 日低点反弹至少 3%，且开放赎回。提示次日 15:00 前借红盘分批赎回（逐批核对份额类别、确认日及适用费率）或 14:30 后平替迁至场内 ETF。 |
| 弱势禁买 | 跌破此前 5 个净值日低点，或破位控险时暂停赎回。提示严禁补仓，静待反弹窗口。 |
| 观察不动 | 其余情形静默（或反弹窗口暂停赎回时降级观察）。 |
| 人工核对 / 数据未到 | 单只分红折算、净值校验异常或最终窗口仍未到齐时隔离标注，不参与触发，不阻断其余标的。 |

这是未验证收益的复核规则。公布净值只作次日参考，不能按该价格成交。系统看不到全账户实际亏损、个人可用资金或真实交易，不自动执行。切勿把预览当成实收。

经用户同意后，在云端 monitor 容器环境运行独立脚本，参数 `--send-from YYYY-MM-DD` 指定首个可发净值日。要求 `MONITOR_MODE=push`、`PUSH_CHANNEL=qq`、`FUND_REVIEW_PUSH_MODE=push`（未设置时回退检查 `ALERT_PUSH_MODE=push`）且已绑定。北京时间当晚 20:15、21:15、22:15、23:15 检查，次日 08:15 再查昨晚缺报。只接受对应日期的数据，未到齐返回 waiting，过期不回补。周末和假期无新净值不发。

同一净值日 4 只合并最多一条：当任一只出现相对上一净值日新增的非观察状态，或持续处于「反弹减仓窗口」且创近 10 日净值新高/每逢第 3、5、7…个连续交易日时触发推送，并附上其余标的次日状态总览。状态库在 MONITOR_DB 同目录的 `fund-review.sqlite`，按净值日先占位后投递。quiet 是无新提示，duplicate 是已处理，accepted 是平台受理，rejected、unknown 或遗留 sending 须人工核实，不自动重发。用 `python -m unittest discover -s tests -p test_fund_review.py` 离线验证。

云端专用脚本目录为 `~/.local/share/guanchao-fund-review`，使用现有 monitor 容器的依赖及 QQ 绑定。更新时需单独核对脚本与仓库版本。查看 `last-status` 了解最近一次运行结果。停用时只移除部署用户 crontab 中含 `guanchao-fund-review/run.sh` 的专用行，保留去重库、原简报和行情预警。

### 纸面前瞻的版本切换与核验

修订版使用 Q003 v3、Q001/Q002 v4、Q004/Q005 v2。旧版 Q003 v2、Q001/Q002 v3 曾对应两套源码摘要，不能仅凭版本号判断是否兼容。新版本保留原研究库的旧定义，只追加新版本。已运行的旧台账继续留给对应旧代码，在独立目录建立新台账，从新的信号日开始记录，不延续或拼接旧批次的排名。

以下命令用于隔离环境。先准备可写的独立目录、研究库副本和只读历史库，核对四项路径及信号日。示例中 `pf-new` 是新建的运行目录。冻结命令只写所指研究库，不采集行情。初始化须在下一交易日 09:25 前完成，首次计划也要满足滞后份额和交易日历要求。

```bash
python -m tools.paper_forward freeze-core --research pf-new/research.sqlite
python -m tools.paper_forward freeze-extensions --research pf-new/research.sqlite
python -m tools.paper_forward init --ledger pf-new/paper_forward.sqlite --research pf-new/research.sqlite --history-db data/history.sqlite --no-fetch
python -m tools.paper_forward init-batch --batch-id cmp-v2 --ledger pf-new/paper_forward.sqlite --research pf-new/research.sqlite --history-db data/history.sqlite --no-fetch
```

- `daily` 处理同一快照下的所有批次，最后统一发布一次。主卡保留三策略，默认榜显示同日起跑的五策略。任一批次阻断或等待都会在页面标出，缺沪深 300 全收益指数的窗口不排正式名次。
- 只撮合已留存且通过复核的订单。历史修订导致订单变化时阻断，开盘退出先于盘中止损。Q004 按限价确定买入份数，Q005 和买入持有基准按信号日收盘价加一档滑点确定整手数。无法足额支付时整单取消。Q005 要求基准和候选池均覆盖连续的 41 个交易日。
- `settle` 只负责结算。用 `reconcile` 核对当日结算和次日计划，不补写订单。等待数据返回 75，阻断返回 78。保留原始台账，先核对错误键和源数据，禁止改写原订单。
- `watchdog --published-json` 直接核对站点文件，`--json-out` 指向待发布文件。运行脚本需要 Bash、Docker、flock 和站点发布权限。部署前用 `systemd-analyze verify` 检查两个 timer，另用 `bash -n deploy/run_paper_forward.sh` 验证换行与语法。备份工具在本地恢复校验成功后才替换当日备份。

### 五策略验证进度与备份

本地模拟演示不连接云端。下面的命令在独立目录生成 61 个有效共同交易日的合成台账和 3 份阶段报告。安装了 Playwright 和 Edge 时，可追加 `--ui-check` 验证手机预览。

```bash
python -m tools.check_validation_bundle --demo --demo-days 61 --out-dir data/validation-demo-61
```

已有只读副本时，直接使用下方第二条命令。需要新拉取且具备云端访问授权时，第一条命令使用现有 SSH 配置读取数据，通过 SQLite 在线备份接口生成临时副本，完成传输后清理远端临时文件。原有无参数备份方式保留。

```bash
python -m tools.pull_paper_forward --validation-snapshot
python -m tools.check_validation_bundle --snapshot-dir "<validation_snapshot 输出的目录>" --mode readonly_local --out-dir data/validation-check
```

严格模式要求台账、榜单和 H00300 三件齐全，前后两次下载的榜单与基准逐字节一致，且本地联验通过。它在 `data/paper-forward-backups/<日期>/` 下生成独立的 `pf-checked-*` 目录并写入输入摘要清单。复验使用这一级目录，每次选择独立输出目录。清单用于发现意外混用或文件改动，不证明数据源的发布时间。详见[节点口径及本地验收](ai-docs/collab/inbox-gpt/20261230-五策略验证节点与只读副本联验.md)。

### 五策略历史回放与全收益基准

独立服务 `guanchao-paper-forward.service` 以只读方式挂载云端历史库。工作日北京时间 21:10 开始结算，至 23:10 每 10 分钟复核，早间 08:45、09:05、09:10 补查。独立巡检在 08:50、09:15、21:35、23:15 读回站点文件。是否应当结算以交易日历和时间为准。首次计划齐备但还没有共同交易日时，首页列出版本与首日计划进度。五策略批次的 25 条计划含观望或持有；原三策略主卡另外保留 15 条。一次触发不会重复结算同一计划。

完整历史库未更新时，`daily` 依次尝试经过核对的五只 ETF 独立日线、腾讯前复权日线和新浪原始日线。独立文件不含份额，不能用于替换历史库。完整发布后，`guanchao-paper-forward-retry.service` 仅在同一交易日的前瞻仍因数据等待、站点读回一致且未到次交易日 09:10 时，经发布锁和去重检查调用原 `daily`。服务由发布程序触发，无额外定时器。详见[异常处理与回退](ai-plan/观潮云端更新方案.md#前瞻日线与发布后补结)。

部署脚本仅在 `daily` 时启用 `--sync-csi300-tr`，从中证指数官网下载 H00300 日收盘，写入台账旁的 `paper_forward.H00300.json`。按代码、名称、交易日和点位校验，已有点位冲突时保留原文件。基准缺失会暂停对应窗口的正式排名，模拟交易照常独立结算。价格指数 000300 与 ETF 510300 不可替代全收益指数。备份保留独立缓存、台账和冻结研究库，按同批次恢复。

回放使用历史库的一致性副本。可用下列命令复现最近一年的示例，目录 `study` 内先放好 `history.sqlite`。第一条命令单独联网读取全收益基准，已有缓存可跳过。第二条命令只读本地输入，要求新输出路径，既不发布也不发送消息。

```bash
python -c "from pathlib import Path; from tools.paper_forward_benchmark import sync; sync(Path('study/H00300.json'), '2025-12-25', '2026-12-25', timeout=35)"
python -m tools.paper_forward_replay --history-db study/history.sqlite --benchmark-file study/H00300.json --base 2025-12-25 --end 2026-12-25 --json-out study/replay-1y.json
```

基期取 `--base` 当日或之前最近的交易日收盘，省略则按结束日向前一年。至少需要包括基期在内的 41 个预热交易日。策略按信号日生成下一交易日计划，ETF 份额至少滞后一交易日。默认遇到缺行情、缺必需份额或未核实的拆分即中止。只在单独探索时使用 `--allow-missing-shares`，结果会列出缺口。若未指定 `--benchmark-file` 且库中也没有全收益指数，报告将明确列出缺失日期。

主结果与纸面撮合规则一致。`with_dividends` 是另一列收益，按已核实权益登记日持仓计算应收现金，除息日起计入资产，不改变下单资金。跨其他时间段前，先核实新拆分和分红，补齐 `SPLITS` 和 `DIVIDENDS`。详见[上线和回放验收](ai-plan/观潮-五策略前瞻上线与近一年回放验收.md)。

### QQ 单聊

在 `.env` 设 `PUSH_CHANNEL=qq`，填写 QQ 开放平台的 `QQ_APP_ID` 和 `QQ_APP_SECRET`。在 QQ 打开或扫码添加自己的机器人，允许它主动发送。配对时生成一次性绑定码，等监听命令显示已连接，再把码单独发给该机器人的 QQ 单聊。完成后运行主动发送测试。[QQ 单聊消息文档](https://bot.q.qq.com/wiki/develop/api-v2/autogen/api/v2_users_user_openid_messages.post.html)

~~~bash
code=$(python3 -c 'import secrets; print("ETF-"+secrets.token_hex(4).upper())')
printf '%s\n' "$code"
docker compose run --rm --no-deps monitor qq-pair --code "$code"
docker compose run --rm --no-deps monitor test-qq
~~~

确认 QQ 实收后，将 `MONITOR_MODE` 改为 `push`，运行 `docker compose up -d monitor`。QQ 的 `accepted` 表示平台受理。接收账号绑定在 SQLite 同一数据卷中。QQ 简报默认显示公告标题，原文链接保存在归档简报。将公告网址在 QQ 开放平台注册后，可设 `QQ_ALLOW_URLS=1` 随简报发送。

### 自定义价格预警与 QQ 单聊提醒

手机端在观潮首页「价格预警」或 ETF 详情页入口设置沪深场内 ETF（保留 3 位小数）与 A 股个股（保留 2 位小数）的目标价。规则保存在云端 `monitor` 持久卷，交易日北京时间 09:30–11:30、13:00–15:00（每段结束保留 30 秒末笔抓取窗口）默认每 10 秒轮询一次，与原有五次简报独立运行、独立记账。

- **独立开关**：默认 `ALERT_ENABLED=0`、`ALERT_API_BIND=`（不监听接口）、`ALERT_PUSH_MODE=record`（仅记录）。开启 API 须同时配置非空随机 `ALERT_PROXY_TOKEN`（空令牌拒绝所有访问）；开启 QQ 实发须同时满足 `MONITOR_MODE=push`、`PUSH_CHANNEL=qq`、`ALERT_ENABLED=1`、`ALERT_PUSH_MODE=push`、QQ 已绑定且后台轮询心跳正常。`record` 与 `qq` 分开去重计次，切换 `push` 时不自动补发历史记录。
- **线上路由**：将 `deploy/nginx-guanchao-alerts.conf` 中的 `/guanchao/api/alerts` 反代片段加入 Nginx（与 `/guanchao/` 共用 `auth_basic` 并配置 `ALERT_PROXY_TOKEN`），写操作额外校验同源头 `X-Guanchao-Action: 1`、`Origin` 与 `Sec-Fetch-Site`。
- **排查失败与状态**：手机端「最近触发记录」或命令行 `docker compose exec monitor python -m etf_monitor alert-status` 可查每条事件的 `QQ 已受理`、`仅记录`、`平台拒绝`、`结果未知`、`过期未发`、`已取消` 状态。结果未知时禁止自动盲重发，须先在 QQ 单聊人工核对。
- **停用与回退**：在 `.env` 设置 `ALERT_ENABLED=0` 并运行 `docker compose up -d monitor`，后端即立刻拒绝所有新增/编辑/删除写操作（返回 `503`），同时保留经认证的只读历史查询；清空 `ALERT_API_BIND=` 则彻底关闭监听端口。历史规则、触发记录和原有五次简报均不受影响。

### 收盘白话简报试验

2026 年 12 月 8 日用当天 15:00 的正式简报做了一次试验。WorkBuddy 使用 Kimi K3.1 Pro 生成白话试稿，经人工核对后由「追追」单独发到 QQ，已确认实收。反馈是内容没讲到点子上。这次试稿主要重述了原报的涨跌、份额和缺数，简报究竟要回答哪个问题，还需要重新想清楚。

白话简报停在单次试验阶段，尚未创建每日定时任务。试验使用本机 WorkBuddy，需要电脑唤醒并联网。原有 15:00 数据简报由云服务器单独运行。后续先明确希望收盘后弄清哪件事，再决定要不要恢复试验。

## 数据配置

### 稳市政策与同指数 ETF 份额

国务院、证监会及人民银行官网的政策线索优先显示在 QQ 简报首屏。系统按正文中的主体和措施识别政策，用原文链接和正文判断转载。政策部署、落实进展、已实施流动性操作和机构实名 ETF 买卖分别标注。先报已能确认的政策，再在获得同交易日份额时更新同一线索。休市日发文另标下一交易日观察。首屏显示一天的样本覆盖、扩份只数和增长率中位数，归档保留三个指数的 1/5/20 个交易日明细。

样本与证据在 `etf_monitor/unit_samples.json`，其中 `named` 是有历史实名证据的 ETF，`control` 表示查阅的披露尚未核实监测主体实名持有。日期型披露证据从次日起用于分组。新增份额沿用原 SQLite 缓存，按交易所和统计日采集。已知拆分或合并日期填入 `unit_changes`，跨越这些日期且未经调整的比较会排除该产品。

补采、回放及上线回滚见[稳市功能验收记录](ai-plan/稳市政策与同指数资金对照-验收.md)。`stability-preview` 默认按实际首次采集和公开时间回放。`--reconstruct` 只允许按官网明示的发布时间提前显示补采政策，份额仍按实际首次采集时间筛选。

### 持仓、异动后续和候选记录

简报包含持仓方向、回撤观察、异动后续走势、候选连续跟踪和持仓净值核对。异动后续以异动五分钟的结束价为起点、当期截止价为终点，按组内收益率等权平均。科创50同时核对半导体设备材料和人工智能的同期表现。起止任一成员缺线就标“待确认”；15:00异动保存后，在下一交易日有数据的简报中核对到09:35（含隔夜跳空）。09:00仍回顾前一交易日，不提前使用当天行情。

正式15:00简报将当日回撤前三候选的首次入选日、收盘价、回撤和沪深300基准写入独立SQLite表。每个方向仅建立一次首次入选记录，不会每日重置；后续展示1、3、5个A股交易日的收盘收益及相对沪深300的百分点差。未到收盘标“待到期”，缺目标日收盘线标“待确认”。跟踪数值使用未复权价格，分红/拆分需另核对，不代表总回报或加仓建议。预览和回放只读这些观察记录，不创建候选或异动事件。

`holdings.toml`独立维护持仓代码、C类份额、代理方向及官方净值URL。用户已确认天弘人工智能011840、华夏科创半导体材料设备联接024418、摩根纳斯达克100人民币C 019173、摩根标普500人民币C 019305。默认已接入德邦、东方阿尔法的官网产品表和华夏的官网历史净值表。天弘人工智能、易方达黄金及两只摩根基金的官方采集适配仍待完成，栏目明确标记。标准表格按基金代码过滤，避免混入同名A类；禁止把累计净值当单位净值。

服务在北京时间20:00至次日09:00之间每小时后台采集已配置的官方净值（休市日也尝试，以覆盖海外产品的延迟公布），不增加QQ推送频次，结果进入后续例行简报。手动采集可运行：

~~~bash
docker compose exec monitor python -m etf_monitor collect-nav
~~~

净值归属日、官网来源、首次采集时间一起保存；报表只使用本期截止前已采集的记录，并用净值归属日对齐境内代表ETF。晚间新采集的数据不会倒灌到过去的15:00回放。官网日涨跌幅缺省时，只展示明确标注的未复权单位净值变化。官网原文链接保存在SQLite的`fund_nav.source_url`，采集失败记录在日志中。新增表不修改原有行情、公告或投递表。

- 修改 `monitor.toml` 可调整基金分组、历史天数、最少样本量和放量阈值。每只 ETF 只属于一个分组。每组取完整成员在同一五分钟内的成交额之和，对比历史同期中位数。每组最多展示放量倍数最高的一个时段，最多展示三个分组。价格方向按该时段组内 ETF 开收盘收益率的等权平均判定。机构归属以具名披露原文为准。
- 首次启动扫描最近 30 天的官网栏目。仅有发布日期的当天公告按官网列表中的首次发现时刻归入简报，收盘后首次发现的公告纳入下一交易日首报。网页不可达、正文不可读或分页受限时在简报标注。基金定期报告内经核验的期末持仓可用 `python -m etf_monitor import-holdings 文件名.json` 归档。该入口保留披露来源、期末日期和份额，买卖时点填“未知”。JSON 文件为对象数组，每条提供 `issuer`、`subject`、`fund`、`title`、`source_url`、`published`、`as_of`、`shares` 和 `original`。
- 默认使用新浪公开五分钟行情，以接口返回的成交额（元）统计。首次采集请求最近 1023 根线，实际可用历史受返回范围限制。已存齐该基金的历史基线后，当天只请求最近 64 根。缺线由 AKShare 东方财富接口补采。若东方财富限流，首次退避 60 秒，连续触发时逐次翻倍，最长 15 分钟。两源按来源入库，同一时间优先取主源。[新浪接口示例](https://quotes.sina.cn/cn/api/openapi.php/CN_MarketDataService.getKLineData?symbol=sh510300&scale=5&ma=no&datalen=6) · [AKShare 行情源码](https://github.com/akfamily/akshare/blob/main/akshare/fund/fund_etf_em.py)
- 如需 Tushare，注册后在权限中心分别核对“ETF分钟RT”和“ETF历史分钟”，在主机 `.env` 设置 `TUSHARE_TOKEN`。把 `monitor.toml` 中现有的 `fallback_provider` 值改为 `"tushare"`，然后运行 `docker compose up -d --force-recreate monitor`。收盘后用 `rt_etf_min_daily`（`5MIN`）核对当日沪深两只代表 ETF 的 15:00 末线；用 `etf_mins`（`5min`）核对上一交易日相同时段的成交额。两项权限独立，账号和 Token 本身不能证明接口可用。[注册说明](https://tushare.pro/document/1?doc_id=38) · [获取 Token](https://tushare.pro/document/1?doc_id=39) · [ETF 历史分钟](https://tushare.pro/document/2?doc_id=387) · [ETF 当日分钟](https://tushare.pro/document/2?doc_id=470)
- 米筐 RQData 可通过 `MarketProvider.fetch` 接入，设置 `market.provider` 或 `market.fallback_provider` 为 `模块名:工厂名`。返回的 `Bar` 至少含基金代码、北京时间五分钟结束时间、开盘价、收盘价、成交量和以元计的成交额。[米筐行情接口](https://www.ricequant.com/doc/rqdata/python/generic-api)
## 国家队资金踪迹的取证入口

| 路径 | 检索及记录方法 | 可支持的结论 |
|---|---|---|
| 汇金、证金、诚通、国新官网 | 同时检索法人全称、投资平台名、ETF、申购、增持、已买入；记录披露时间与操作区间 | 原文明确的主体和动作；计划另记 |
| [证监会要闻](https://www.csrc.gov.cn/)及国务院会议通稿 | 查“中央汇金”“类平准基金”“稳市”；同一会议多处转发只记一次 | 政策意图和工具变化 |
| [上交所每日ETF份额](https://www.sse.com.cn/assortment/fund/etf/list/scale/)和[深交所基金规模](https://www.szse.cn/market/fund/volume/etf/index.html) | 取历史实名篮子相邻交易日总份额，按代码核对，同步检查拆分公告 | 产品份额增减；不能识别申赎方，也观察不到投资者之间的全部二级市场换手 |
| 基金管理人、交易所、巨潮资讯的定期报告 | 查持有人表、份额变动、拆分记录；按法人及代码比对，未列名不计零 | 期末实名快照或持有上限 |
| 券商原始研究、财经通讯社报道 | 保存作者、样本代码、统计期、净流入口径，转述标明出处 | 扩大候选篮子、交叉检查；与同源交易所数据不重复计为独立证据 |
| 分钟成交、折溢价、同指数多只ETF的同步异动 | 先记录时点、幅度，收盘后复核份额；区分指数调样、分红、拆分等事件 | 定位待核查时段，不能据此判定买方 |

核对两个交易日的已知汇金直接持仓样本可运行：
```powershell
python -m etf_monitor.trace_units 2026-11-26 2026-11-27
```

金额估算使用各产品自身的份额变化乘对应单位净值，再求和。直接相加得到的单位仍是份，不能写成资金流入亿元。简报按“实名动作／政策动向／产品资金线索”标注事件日期和来源，同源转载不增加证据强度。
