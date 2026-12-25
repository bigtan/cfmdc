# CFMDC 架构设计

## 1. 项目定位

CFMDC 是面向国内期货与期权行情的高性能自动化采集器，使用 CTP 行情与交易接口，以无锁异步流水线将深度行情持久化为高压缩列式 Parquet 文件。

## 2. 模块划分

### Core

- `Application`: 生命周期管理、信号处理、严格主备顺序初始化、流目录拆分（`0700` 权限）、合约过滤、分批订阅及主循环健康巡检
- `TraderSpi`: 认证、登录、结算确认、全市场合约查询（完成后立即销毁以归还 TD 会话槽位）
- `MdSpi`: 单前置确定性接入、行情登录、分批订阅（每批最多 500 合约）、零中间拷贝行情回调及重连状态机驱动
- `InitializationTracker` / `SubscriptionTracker` / `ReconnectTracker`: 一次性初始化追踪、非阻塞重连重订阅状态机与盘中长断线超时容灾追踪器

### Config

- `Config`: TOML 加载与校验，支持环境变量凭据覆盖（`CFMDC_BROKER_ID`、`CFMDC_USER_ID`、`CFMDC_PASSWORD`、`CFMDC_AUTH_CODE`、`CFMDC_APP_ID`）及初始化完成后主动擦除堆内敏感凭据

### Utils & Storage

- `AsyncFileManager`: 单队列异步 Parquet 存储管线（65536 槽位 SPSC 无锁环形队列 + 独立后台落盘线程 + 统计计数）
- `ParquetBatchWriter` / `ParquetMarketDataWriter`: Parquet 列式写入（每次会话一个时间戳文件，43 列 CTP Schema，`NULL` 表示无效 CTP 价格，索引排列稳定排序 + `BYTE_STREAM_SPLIT` + `ZSTD`）
- `LockFreeQueue`: SPSC 无锁队列（128 字节缓存行对齐，`try_emplace` 原地槽位写入，`overflow_count_` 独立缓存行隔离）
- `MarketDataTimePolicy` / `TimeUtils`: 固定 `UTC+8`（`Asia/Shanghai`）纯整数历法时间计算、UpdateTime 过滤与 ActionDay 修正
- `Helpers` / `Error`: 异常体系、`secure_zero_memory` 安全内存擦除、有界字符串工具、UTF-8 跨平台路径转换、CTP 价格/合约/交易所安全校验与 cpuset 感知核心解析

### Types

- `MarketTick`: 紧凑且可平凡复制的 43 字段行情快照结构体（`instrument_id[81]` 完整对齐 CTP `TThostFtdcInstrumentIDType`，杜绝先截断后校验问题）
- `FrontServer`: 前置配置与连接凭据封装（支持 `clear_auth_code()` 与 `clear_secrets()` 安全擦除）

## 3. 启动与容灾流程

1. `main` 解析命令行，按固定 `UTC+8` 的 `06:00` 计算宿主机本地轮转时刻初始化 `spdlog`，创建 `Application`
2. `Application::run` 注册信号，将 `Application.FlowPath` 拆分为 `<FlowPath>/td` 与 `<FlowPath>/md`
3. 初始化 `TraderSpi`（`<FlowPath>/td`）：按 `[[Front]]` 配置顺序严格主备重试，获取权威 `TradingDay`
4. 发起单次全市场 `ReqQryInstrument("")` 查询；按 `SubList`、`IncludeOptions` 及 `is_safe_instrument_id` 本地过滤后立即销毁 `TraderSpi`
5. 初始化 `MdSpi`（`<FlowPath>/md`）：按 `[[Front]]` 严格主备顺序连接首个可用前置，随后立即擦除 `Config` 与 `MdSpi` 中不再需要的敏感凭据，并分批订阅目标合约
6. **盘中长断线容灾**：短暂网络闪断由 CTP 底层在当前主前置上自动重连并由 `SubscriptionTracker` 非阻塞重订阅；若当前前置宕机或重连登录持续失败达到 `Application.DisconnectTimeout`（默认 `60s`），`ReconnectTracker` 触发超时，`Application` 立即停止采集、排空队列并将当前 Parquet 文件**写出完整 Footer 优雅封口**，随后以非零状态码退出，交由外部守护进程（`systemd` / `NSSM`）重拉进程自动切换至下一个存活备用 `[[Front]]`。

## 4. 行情数据流

```
CTP 行情推送 (OnRtnDepthMarketData)
   │  (try_emplace 直接在环形队列槽位原地填充 MarketTick，无锁零中间拷贝)
   ▼
LockFreeQueue<MarketTick, 65536> (SPSC)
   │
   ▼
AsyncFileManager::worker_loop (cfmdc-parquet 线程)
   │  (校验 InstrumentID/ExchangeID -> UpdateTime 窗口过滤 -> 修正 TradingDay/ActionDay)
   ▼
ParquetBatchWriter (Row Group 缓冲 -> 零分配索引排列稳定排序 -> BYTE_STREAM_SPLIT + ZSTD 落盘)
```

## 5. 时间与交易日策略

- **固定 `UTC+8` 历法计算**：启动窗口、`ActionDay`、Parquet 时间戳文件名及日志 `06:00` 轮转均对齐 `UTC+8`（`Asia/Shanghai`），不依赖容器 `TZ`。
- **TradingDay 来源**：以 `TraderSpi` 登录返回的 `TradingDay` 为唯一权威值。
- **UpdateTime 过滤窗口**（当 `Application.FilterUpdateTime = true` 默认开启时）：
  - 启动时间 `< 07:00:00`: 保留 `00:00:00 - 07:00:00`
  - 启动时间 `07:00:00 - 17:00:00`: 保留 `08:55:00 - 15:30:00`
  - 启动时间 `> 17:00:00`: 保留 `20:55:00 - 23:59:59` 和 `00:00:00 - 03:00:00`
  - 若将 `Application.FilterUpdateTime` 设为 `false`（如 7x24 仿真回放联调），则仅校验 `HH:MM:SS` 格式合法性而保留全时段行情。
