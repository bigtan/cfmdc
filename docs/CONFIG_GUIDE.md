# CFMDC 配置说明

配置文件为 TOML 格式，默认文件名为 `config.toml`，模板见 `config.toml.example`。

## 1. 完整示例

```toml
[[Front]]
MD_Url = "tcp://180.168.146.187:10131"
TD_Url = "tcp://180.168.146.187:10130"
BrokerID = "9999"
UserID = "your_user_id"
Password = "your_password"
UserProductInfo = "your_product_info"
AuthCode = "your_auth_code"
AppID = "your_app_id"

[History]
ParquetPath = "./data/parquet/{tradingday}"
ParquetRowGroupSize = 200000

[Application]
InitTimeout = 60
DisconnectTimeout = 60
FlowPath = "./flow"
SubList = "null"
IncludeOptions = false
FilterUpdateTime = true
WorkerThreadCore = "auto"
```

## 2. Front（前置服务器）

- 支持单服务器 `[Front]` 或多服务器 `[[Front]]`。
- 多服务器在启动时**严格按配置先后顺序**（主 -> 备）尝试认证与登录，确保优先接入低延迟主线路；所有项的账户与认证字段必须一致。
- 支持环境变量覆盖（非空时优先级高于 TOML，TOML 对应字段可留空或省略）：
  `CFMDC_BROKER_ID`、`CFMDC_USER_ID`、`CFMDC_PASSWORD`、`CFMDC_AUTH_CODE`、`CFMDC_APP_ID`。

## 3. History（Parquet 存储配置）

CFMDC 采用纯 Parquet 存储引擎（旧版 `CSV` 与 `Hybrid` 模式已移除；为兼容平滑升级，旧配置中若保留 `StorageMode = "Parquet"` 或 `CSVPath` 会输出废弃告警并继续运行，配置为 `"CSV"` 或 `"Hybrid"` 将直接报错拒绝启动）。

- `ParquetPath`（必填）：Parquet 输出目录，支持 `{tradingday}`、`{year}`、`{month}`、`{day}` 占位符。
- `ParquetRowGroupSize`（可选）：每个 Row Group 的行数，默认 `200000`，有效范围 `1 - 1000000`。

## 4. Application（应用与自动化运维配置）

- `InitTimeout`：单前置初始化（连接/认证/登录/合约查询/首次订阅）超时时间（秒），范围 `1 - 3600`，默认 `60`。
- `DisconnectTimeout`：盘中行情前置断线/未认证恢复超时时间（秒），范围 `0 - 3600`，**默认 `60`（默认开启）**：
  - `> 0`：盘中若当前 MD 前置断线（或 TCP 重连后登录失败）持续达到该秒数仍未恢复登录，程序会排空队列、**将当前 Parquet 文件写出完整 Footer 安全封口**并以非零码退出，交由进程守护器（如 `systemd Restart=on-failure`）自动重拉并按顺序切换至存活的备用 `[[Front]]`。
  - `0`：禁用盘中断线超时退出，无限等待当前前置恢复。
- `FlowPath`：CTP 流文件根目录，默认 `./flow`（内部自动拆分为 `<FlowPath>/td` 与 `<FlowPath>/md`）。
- `SubList`：订阅列表，`"null"`（默认）表示订阅全部匹配合约，或以 `|` 分隔指定合约（如 `"rb2505|IC2501"`）。
- `IncludeOptions`：全市场订阅时是否包含期权合约（布尔值，默认 `false`）。由于采用单文件 Parquet 存储，开启全市场期权不会增加文件句柄消耗。
- `FilterUpdateTime`：是否按启动时间对应的交易时段窗口过滤 `UpdateTime`（布尔值，**默认 `true`**，保持自动化运维开箱即用；在 7x24 仿真环境联调时可设为 `false` 采集全时段数据）。
- `WorkerThreadCore`：后台 Parquet 处理与压缩写线程的 CPU 绑核配置，支持 `-1`（默认，不绑核）、`"auto"`（cpuset 感知，自动选择非 0 可用核）或具体核心编号 `0, 1...`。
