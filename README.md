# 国家队 ETF 动向监测

服务按沪深交易日历，在北京时间 09:00、11:00、13:00、14:30、15:00 生成简报，并通过 QQ 官方机器人「追追」主动发送到绑定账号的 **QQ 单聊**。首版清单包含 51 只沪深 ETF，按 27 个宽基、行业和主题分组。四家机构官网公开披露、五分钟行情、简报和投递记录写入 SQLite。[完整时段及内容安排](ai-plan/国家队ETF动向监测实施计划.md#定时简报)

## 本地预览和回放

在项目根目录使用 Python 3.12 或 3.13。

~~~bash
python -m pip install -r requirements.txt
python -m etf_monitor preview --date 2026-11-27 --slot 13:00 --collect --check-notices
python -m etf_monitor preview --date 2026-12-07 --slot 09:00 --check-southbound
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

### QQ 单聊

在 `.env` 设 `PUSH_CHANNEL=qq`，填写 QQ 开放平台的 `QQ_APP_ID` 和 `QQ_APP_SECRET`。在 QQ 打开或扫码添加自己的机器人，允许它主动发送。配对时生成一次性绑定码，等监听命令显示已连接，再把码单独发给该机器人的 QQ 单聊。完成后运行主动发送测试。[QQ 单聊消息文档](https://bot.q.qq.com/wiki/develop/api-v2/autogen/api/v2_users_user_openid_messages.post.html)

~~~bash
code=$(python3 -c 'import secrets; print("ETF-"+secrets.token_hex(4).upper())')
printf '%s\n' "$code"
docker compose run --rm --no-deps monitor qq-pair --code "$code"
docker compose run --rm --no-deps monitor test-qq
~~~

确认 QQ 实收后，将 `MONITOR_MODE` 改为 `push`，运行 `docker compose up -d monitor`。QQ 的 `accepted` 表示平台受理。接收账号绑定在 SQLite 同一数据卷中。QQ 简报默认显示公告标题，原文链接保存在归档简报。将公告网址在 QQ 开放平台注册后，可设 `QQ_ALLOW_URLS=1` 随简报发送。

## 数据配置

- 修改 `monitor.toml` 可调整基金分组、历史天数、最少样本量和放量阈值。每只 ETF 只属于一个分组。每组取完整成员在同一五分钟内的成交额之和，对比历史同期中位数。每组最多展示放量倍数最高的一个时段，最多展示三个分组。价格方向按该时段组内 ETF 开收盘收益率的等权平均判定。机构归属以具名披露原文为准。
- 首次启动扫描最近 30 天的官网栏目。仅有发布日期的当天公告按官网列表中的首次发现时刻归入简报，收盘后首次发现的公告纳入下一交易日首报。网页不可达、正文不可读或分页受限时在简报标注。基金定期报告内经核验的期末持仓可用 `python -m etf_monitor import-holdings 文件名.json` 归档。该入口保留披露来源、期末日期和份额，买卖时点填“未知”。JSON 文件为对象数组，每条提供 `issuer`、`subject`、`fund`、`title`、`source_url`、`published`、`as_of`、`shares` 和 `original`。
- 09:00 简报读取港交所最近可用交易日的盘后统计，列出南向合计及沪、深通道的净买卖额。`monitor.toml` 的 `[southbound.watch]` 指定关注证券，使用五位港股代码。单只证券金额只统计其进入的前十榜，缺席通道标记为未上榜。预览时加 `--check-southbound` 可取数。[港交所历史每日统计](https://www.hkex.com.hk/Mutual-Market/Stock-Connect/Statistics/Historical-Daily?sc_lang=en)
- 默认使用新浪公开五分钟行情，以接口返回的成交额（元）统计。首次采集请求最近 1023 根线，实际可用历史受返回范围限制。已存齐该基金的历史基线后，当天只请求最近 64 根。缺线由 AKShare 东方财富接口补采。若东方财富限流，首次退避 60 秒，连续触发时逐次翻倍，最长 15 分钟。两源按来源入库，同一时间优先取主源。[新浪接口示例](https://quotes.sina.cn/cn/api/openapi.php/CN_MarketDataService.getKLineData?symbol=sh510300&scale=5&ma=no&datalen=6) · [AKShare 行情源码](https://github.com/akfamily/akshare/blob/main/akshare/fund/fund_etf_em.py)
- 如需 Tushare，注册后在权限中心分别核对“ETF分钟RT”和“ETF历史分钟”，在主机 `.env` 设置 `TUSHARE_TOKEN`。把 `monitor.toml` 中现有的 `fallback_provider` 值改为 `"tushare"`，然后运行 `docker compose up -d --force-recreate monitor`。收盘后用 `rt_etf_min_daily`（`5MIN`）核对当日沪深两只代表 ETF 的 15:00 末线；用 `etf_mins`（`5min`）核对上一交易日相同时段的成交额。两项权限独立，账号和 Token 本身不能证明接口可用。[注册说明](https://tushare.pro/document/1?doc_id=38) · [获取 Token](https://tushare.pro/document/1?doc_id=39) · [ETF 历史分钟](https://tushare.pro/document/2?doc_id=387) · [ETF 当日分钟](https://tushare.pro/document/2?doc_id=470)
- 米筐 RQData 可通过 `MarketProvider.fetch` 接入，设置 `market.provider` 或 `market.fallback_provider` 为 `模块名:工厂名`。返回的 `Bar` 至少含基金代码、北京时间五分钟结束时间、开盘价、收盘价、成交量和以元计的成交额。[米筐行情接口](https://www.ricequant.com/doc/rqdata/python/generic-api)

## 持仓与回撤跟踪

服务支持公开机构持仓、ETF 份额、回撤候选和异动后续走势。个人持仓可复制 holdings.example.toml 为 holdings.toml，填写名称、六位代码、对应分组及基金公司净值页。Docker 部署时在 monitor 服务的 volumes 中添加只读挂载 `./holdings.toml:/app/holdings.toml:ro`。
