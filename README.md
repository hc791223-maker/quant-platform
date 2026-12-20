# QuantPlatform — 加密量化盯盘平台（阶段一：实时采集底座）

D 盘安装位置：`D:\QuantPlatform`　｜　节点：`node-local-001`　｜　数据：USDT 永续合约（5 所）

## 目录结构

```
D:\QuantPlatform\
├─ config\exchanges.json          # 引擎配置：node.id / collection / exchanges / proxy
├─ market-engine\                 # 采集引擎（TypeScript，GPT 架构 + 3 号修正合稿版）
│  ├─ src\adapters\               # binance / okx / bybit / bitget / gate 五所适配器 + resilient-ws
│  ├─ src\core\                   # instrument / normalizer / quality / snapshot / manifest
│  ├─ src\storage\                # jsonl（原始行情 gzip 小时分片 + 采样）+ archive（历史归档）
│  ├─ src\network\proxy.ts        # 代理支持（undici ProxyAgent / https-proxy-agent）
│  ├─ src\market-discovery.ts     # 五所全市场合约发现
│  ├─ src\index.ts                # 入口（含 runtime/stop.request 优雅停止）
│  ├─ scripts\smoke-a3.mjs        # 冒烟校验（快照 / raw gzip 完整性）
│  └─ data\                       # 运行产物
│     ├─ latest\<ex>.json         # 各所最新快照（15s 一刷）
│     ├─ latest\index.json        # 快照索引
│     ├─ history\YYYY\MM\DD\      # 历史快照 gzip（5 分钟，保留 30 天）
│     ├─ raw\market-YYYY-MM-DD-HH.jsonl.gz  # 原始行情采样（15s 合并，保留 7 天）
│     └─ manifest.json            # 文件清单（sha256 / size / latest 原地更新 / history 上限 500）
├─ tools\                         # 运维与研究工具（独立进程，不阻塞采集）
│  ├─ status.mjs                  # 运行状态 + 五所覆盖 / 质量统计
│  ├─ selfcheck.mjs               # G01–G10 验收自检 → reports\selfcheck.json
│  └─ cross-validate.mjs          # 双节点交叉校验 --a <dirA> --b <dirB>
├─ scripts\                       # install.ps1 / start.ps1 / stop.ps1 / status.ps1
├─ worker\                        # Cloudflare Worker 只读边缘网关（wrangler.toml）
├─ .github\workflows\snapshot.yml # GitHub Actions 免费云节点采集
├─ reports\selfcheck.json         # 最近一次自检结果
├─ runtime\engine.pid             # 运行中进程号（stop.ps1 用）
└─ logs\engine.out.log|err.log    # 引擎日志
```

## 常用命令（PowerShell，Node 用 D:\Tools\node-v24.24.0）

```powershell
D:\QuantPlatform\scripts\install.ps1   # npm install + tsc 类型检查 + 构建
D:\QuantPlatform\scripts\start.ps1     # 后台启动（代理优先级：config.proxy > 环境变量 > 系统代理 > 直连）
D:\QuantPlatform\scripts\status.ps1    # 进程 + 五所快照覆盖/质量
D:\QuantPlatform\scripts\stop.ps1      # 优雅停止（写 runtime\stop.request，引擎 flush gzip/最终快照后退出）
node D:\QuantPlatform\tools\selfcheck.mjs
node D:\QuantPlatform\market-engine\scripts\smoke-a3.mjs
```

> 停止请用 `stop.ps1`（或 Ctrl+C），不要 `Stop-Process -Force` 直接杀：强杀会让 raw gzip 尾未 flush，导致 `smoke-a3.mjs` 报 `Z_BUF_ERROR`。`stop.ps1` 15 秒未退出才兜底强杀。

## 实测结果（2026-12-20，本机 + 系统代理 127.0.0.1:65532）

| 交易所 | 合约数 | 记录数 | 数据类型 | 平均质量分 | 传输 |
|---|---|---|---|---|---|
| binance | 922 | 2620 | ticker 776 / mark_price 922 / funding_rate 922 | 64.0 | REST 3s（WS 静默自动降级） |
| okx | 559 | 1671 | ticker 559 / open_interest 556 / funding_rate 556 | 65.4 | WS 1465 + REST 206 |
| bybit | 848 | 848 | ticker 848 | 99.4 | WS 643 + REST 205 |
| bitget | 922 | 3688 | ticker / mark_price / open_interest / funding_rate 各 922 | 71.3 | WS |
| gate | 1036 | 3697 | ticker 1036 / funding_rate·mark_price·open_interest 各 ~887 | 67.8 | WS 2667 + REST 529 |

- 合计 4287 合约、12554 条记录；G01 PASS、G06 来源可追溯 100% PASS、G07 质量标记 PASS、G10 PASS；`smoke-a3.mjs` PASS（69483 条有效 raw JSONL）。
- raw gzip 约 2.1–2.2 MB / 75s ≈ 100 MB/h ≈ 2.3 GB/天（保留 7 天约 16 GB；`config.collection.raw_sample_interval_ms` 可调大降量）。
- 网络事实：直连 Binance/OKX/Bybit/Bitget 超时，走代理全部 200；**Binance 期货 WS（fstream，443/9443）握手成功后 0 消息，已证实不可用**，故 Binance 走 REST 每 3s 全市场轮询（ticker 24h + premiumIndex）。
- GitHub Actions 免费节点在美国：Binance 返回 HTTP 451，其余 4 所正常；含 Binance 的连续 72h（G09）需海外 VPS（新加坡/东京）。

## 验收状态（G01–G10）

G01 PASS ｜ G02 PENDING（history 5 分钟归档，跨节点同步待第二节点）｜ G03 PENDING（需 Actions/VPS 实跑）｜ G04 PENDING（需第二节点）｜ G05 INFO ｜ G06 PASS ｜ G07 PASS ｜ G08 PASS（订单簿引擎 5 所 50 合约，2026-12-21 实测）｜ G09 PENDING（需真实 72h）｜ G10 PASS

## G08 订单簿引擎（2026-12-21 已落地并实测）

- 入口：`market-engine/src/orderbook.ts`（`src/orderbook/book.ts` 指标与簿状态、`src/orderbook/collectors.ts` 五所采集器）；配置 `config/orderbook.json`。
- 监控范围：每所按 `turnover_24h` 取成交额 Top-N（`top_n=10`）USDT 永续；OKX 的 `turnover_24h` 是 base 币计，已乘 `last_price` 换算成 USDT 口径排序。
- 采集协议：OKX `books5`（WS 全量 5 档快照）、Bybit `orderbook.50`（WS 快照+增量）、Bitget `books15`（WS 全量 15 档快照）、Gate REST `/futures/usdt/order_book` 每 1s、Binance REST `/fapi/v1/depth` 每 1s（本机 Binance WS 不通，沿用 REST）。
- 订单簿重建（2026-12-21 GPT 二审 P0 修复版）：Bybit **只用 WS 自身完整 snapshot 重建**（不再用 REST `/v5/market/orderbook` 的 `u` 对接 50 档流，官方 REST 的 `u` 对应 1000 档流）。收到 WS snapshot 一律重置本地簿；`u=1` 为交易所重初始化信号；增量缺口/倒退/缺失时该合约**立即**标 `RESYNCING` 发布失效标记（旧盘口不得冒充 VALID），取消订阅再重订阅等新 snapshot；连续 5 次重订无快照则主动断开重连整个 WS；连续 2 轮未恢复记 `resync_failures`；WS 断线时全部合约立即失效，重连后靠新 snapshot 恢复并计 `reconnect_recovery_ms`。Bybit 统计：`ws_snapshots / book_reinitializations / resync_attempts / resync_successes / resync_failures / reconnect_recovery_ms / reconnect_recovery_max_ms / reconnect_recovery_failures / delta_buffer_overflow`。Binance/Gate REST 每合约独立异步轮询（单合约串行无重叠、每次请求 8s 超时、成功率节奏 `intervalMs - elapsed`，失败后从失败时刻完整等待指数退避 500ms→10s，`Update ID/id` 倒退计数 `seq_regressions`，停止时等待所有轮询循环退出），`stats.per_symbol` 记录每合约 `updates/errors/avg_interval_ms/max_interval_ms`。OKX/Bitget 增加序列号单调检查，倒退计数 `seq_regressions`。
- 时间语义：`exchange_ts_basis` 标明来源——Binance `event`（`T||E`）、Gate `last_change`（用 `update` 最后变化时间而非 `current`，不凭它判 stale）、OKX/Bybit/Bitget `event`；stale 判定一律用本地 `age_ms = now - updated_at(接收时间)`。
- 合约规格校验：仅 USDT 线性永续入 G08。OKX 校验 `instType=SWAP, settleCcy=USDT, ctValCcy==base, ctVal>0`；Gate `/futures/usdt/contracts` 校验 `type=direct, status=trading, quanto_multiplier>0`（`status` 缺失记 `SPEC_STATUS_UNKNOWN` 并排除，不默认放行）；Binance/Bybit/Bitget 用 `^[A-Z0-9]+USDT$`。抓不到规格的合约被过滤，不兜底乘数 1。规格抓取启动时最多重试 4 次（20s 超时），失败则该所本轮跳过并计入 G08 缺失。
- 指标字段（`metrics`）：`best_bid/ best_ask/ mid_price/ spread/ spread_bps/ bid_levels/ ask_levels/ bid_depth_size/ ask_depth_size/ bid_depth_notional/ ask_depth_notional/ imbalance/ imbalance_notional/ crossed`。数量统一为 base 币（`base_multiplier = OKX ctVal×ctMult / Gate quanto_multiplier / 其他 1`），`size_unit: "base"`。
- 统一深度层 `depth_layers`（L1/L5/L10/L20 notional imbalance）：`available / imbalance_notional / imbalance / bid_notional / ask_notional / levels_used`；档位不足时 `available:false, reason:"INSUFFICIENT_DEPTH"`，不补 0。另有 `native_levels_capacity`（OKX 5 / Bitget 15 / Binance·Gate 20 / Bybit 50）与 `depth_coverage`。信号引擎优先用 L5 notional imbalance。
- 数据可信度 `credibility`：单簿 `L2 VALID`（status OK）/ `L1 DEGRADED`（STALE）/ `L0 INVALID`（交叉、空簿、价格数量非法、`resync_state=RESYNCING`）；每所汇总 `invalid_count / missing_count / credibility`。
- 产物（payload `schema_version 1.1.0`）：`market-engine/data/orderbook/latest/<exchange>.json` + `index.json`（每 `snapshot_interval_ms=2000` 串行原子重写，tmp 文件名带序号防并发冲突）；`data/orderbook/history/YYYY/MM/DD/ob-<node>-<ex>-<ts>.json.gz`（每 `history_interval_ms=300000`，保留 7 天）；`logs/orderbook-status.jsonl` 每 30 秒追加一份结构化运行状态（uptime/rss/每所 valid·stale·invalid·missing/reconnects/ws_snapshots/resync_*/sequence_errors/REST 间隔）；`index.json` 的 `history` 记录 `write_success / write_errors / skipped / last_success_at`。
- 启停：`scripts/start-orderbook.ps1`（写 `runtime/orderbook.pid`，日志 `logs/orderbook.out.log|err.log`）与 `scripts/stop-orderbook.ps1`（写 `runtime/stop-ob.request` 优雅退出，15s 兜底）；`npm run orderbook` 等价于 `node dist/orderbook.js`；单元测试 `npm run test:orderbook`（`tools/ob-unit-tests.mjs`，11 项：严格排序/重复价/交叉/零量删档/深度层不足与非法排序/notional 计算）。
- 实测（2026-12-21，本机+系统代理，P0 修复后）：五所 10/10 合约 valid=50/50、stale 0、crossed 0、invalid 0、missing 0；OKX 556/571、Gate 1036/1036 合约规格通过；REST 实测更新间隔 Binance≈1005ms、Gate≈1030ms；BTC 中间价五所互差 ≤7 USD（约 1.5bps）。
- selfcheck：`G08` 严格版（GPT P0-5）：强制五所 `binance/okx/bybit/bitget/gate` 全部存在（任一所缺失即 `DEGRADED`，缺失所按 `watching` 计满 expected/missing）；要求 `index_age ≤ 10s`、`valid_books == expected_books == 50`、stale/crossed/invalid/missing/sequence_errors 全 0、每所有效 ≥9/10 且快照 ≤10s、买盘严格递减/卖盘严格递增（重复价视为异常）、价格数量有限正数、RESYNCING/INVALID 不计 valid；索引 >60s 为 `STALE`；输出 `{status, expected_exchanges, present_exchanges, expected_books, valid_books, stale_books, crossed_books, invalid_books, missing_books, sequence_errors, index_age_s}`。
- 已知限制：OKX 仅 5 档、Bitget 15 档（交易所频道上限）；depth 仅覆盖各自档位数；增量深度的跨所合并不可直接做（协议不同，深度档位不同）。

## 合稿说明（与 GPT 交付的差异）

- 底：GPT A-3（存储/入口/快照结构/smoke）。
- 覆盖回 GPT A-2b 的 okx/bybit/bitget/gate 适配器 + resilient-ws（A-3 ZIP 内是旧版 okx，会抛 `Cannot normalize trading symbol` 并刷 150 万行错误）。
- 修 A-3 `adapters/binance.ts`：watchdog `lastWsMessage || Date.now()` 永不触发 → 改为 `lastWsMessage || wsOpenedAt`；REST ticker 时间戳改用 premiumIndex 服务器时间（closeTime 对冷门合约过旧会被判 STALE）；删未使用 `bySymbol`。
- 修 `storage/jsonl.ts` `output.once("open", resolve)` → `() => resolve()`。
- `adapter-utils.ts` emit 逐字段 Number 化（替代 A-2b 的 cast 补丁）。
- 3 号新增：`runtime/stop.request` 优雅停止；tools/{status,selfcheck,cross-validate}.mjs；scripts/*.ps1；worker 适配新快照结构（exchanges.<ex>.instruments）与 history 命名；workflow 适配新引擎（jq 改 node.id、timeout -s INT、market-engine 路径）。

## A-4 最小修复（GPT 1号 2026-12-20 确认「以3号合稿版为唯一基线」，3号已实施并实测）

- `src/adapters/binance.ts` 重构：WS 首次连接后 8 秒无消息也降级 REST；WS 断开(code 1006)立即降级；静默超过 16 秒终止死连接强制走 close；每 30 秒重连尝试，一旦 WS 恢复有消息自动停 REST 切回 WS。实测日志：WS connected → silent/closed REST active → silent >16s terminate → closed(1006) → WS reconnect attempt → WS connected。
- `src/core/normalizer.ts` 新增 `exchange_ts_basis`（`event` 交易所事件时间(WS) / `server` 交易所服务器响应时间(REST) / `local` 本地接收时间兜底），响应 GPT 第 4 条「服务器响应时间不等于最后成交时间，必须区分」。
- 停止只用 `scripts\stop.ps1`（runtime\stop.request 优雅退出），禁止用 Stop-Process 强杀验证正常关闭。
- A-4 验收（2026-12-20 14:15 本机+系统代理，56s 实跑）：五所 4287 合约，binance 922/2620 条（全 REST，basis=server），okx 559/1671，bybit 848/848，bitget 922/3688，gate 1036/3232；tsc 0 错误；smoke PASS；优雅停止 complete。

## GPT 确认的阶段二路线（2026-12-20）

1. G08 订单簿（2–4 天，无需 API Key）：L2 订单簿、买卖盘深度、盘口价差、深度金额、订单簿不平衡度、本地订单簿重建、快照+增量、序列号连续性验证、断线重取快照；统一 Normalized Order Book 结构并保留原始交易所序列号；不同所增量协议不能直接合并。
2. 双节点交叉校验（1–2 天，需云服务器账号 + SSH 密钥 + 节点认证密钥）。
3. Cloudflare Worker 辅助服务（1–2 天，需 Cloudflare 账号/Account ID/API Token/Wrangler）：只做状态管理、节点心跳、数据质量监控、故障通知、轻量转发、协调；不做全天候 WS 采集。
4. GitHub Actions 免费云采集（0.5–1 天，需 GitHub 仓库）：不适合长期实时采集，用作回归测试/备份；公开仓库免费、私有库 2000 分钟/月，cron 最短 5 分钟且有延迟。
5. 72h 实跑（最后）：需监控指标；raw 约 6.9GB/72h，建议预留 20GB 磁盘。
阶段三 数据分析与信号引擎 → 阶段四 模拟交易 → 阶段五 可选自动交易（与采集解耦；GPT 当前不批准实盘自动交易开发）。

## 云端部署结果（2026-12-20/21 已上线）

- GitHub 仓库（公开）：https://github.com/hc791223-maker/quant-platform
  - GitHub Actions「quant-collector」：每 30 分钟自动跑 90s，手动 workflow_dispatch 可改 duration；跑完自动把 latest/manifest 推到 `data-latest` 分支；artifacts 保留 90 天。
  - 美国 runner 实测（run 50639678021）：okx / bitget / gate 三家正常采到；**binance HTTP 451、bybit HTTP 403** 被美国 IP 拒（已写进日志）。
- Cloudflare Worker 网关（已部署）：https://quant-platform-gateway.hc791223.workers.dev
  - 环境变量：GITHUB_RAW_BASE=https://raw.githubusercontent.com/hc791223-maker/quant-platform/data-latest/market-engine/data ，CACHE_TTL_SEC=15
  - 路由：/health、/v1/manifest、/v1/latest/<ex>、/v1/instrument/<instrument_id>、/v1/history/YYYY/MM/DD/snapshot-<node>-<ex>-<ts>.json.gz
  - 实测：/health 200；/v1/manifest 200（entries 来自 gh-actions-001）；/v1/latest/okx 200（559 合约 1671 条，1.06MB）；/v1/instrument/OKX:USDT-PERP:KBLAMINATES-USDT 200（返回 ticker/mark_price/funding_rate 记录）。直连与走代理均 200。
  - 注：云端 data-latest 目前只有 okx/bitget/gate 三家（美国节点限制）；binance/bybit 需本机或亚洲 VPS 采集后另推。
- 本机部署备注：wrangler 4.176.0 装在 worker/node_modules（devDependencies）；本机 Windows 缺 @cloudflare/workerd-windows-64 时需从 npmmirror 补装；wrangler login 为 OAuth 设备授权（2 分钟时限），token 保存在 %APPDATA%\xdg.config\.wrangler\config\default.toml；账号需先验证邮箱，workers.dev 子域名 hc791223 已注册（PUT /accounts/<id>/workers/subdomain）。
