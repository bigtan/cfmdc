# CFMDC 存储设计

## 1. 设计目标

- 行情回调热路径无锁、零中间拷贝、不阻塞 CTP 网络线程
- 纯 Parquet 列式高压缩存储，单会话单文件句柄，轻松支撑全市场期货 + 期权（2 万+ 合约）
- 多实例或进程重启不会覆盖已有文件，优雅停机/断线容灾退出保证 Parquet Footer 完整封口

## 2. 文件布局与路径占位符

- 每次会话在 `History.ParquetPath` 目录下生成唯一时间戳文件（固定 `UTC+8`）：`YYYYMMDD_HHMMSS_mmm.parquet`
- `ParquetPath` 支持占位符：`{tradingday}`、`{year}`、`{month}`、`{day}`

示例：

```
./data/parquet/20250110/
  20250110_085012_123.parquet
  20250110_205005_456.parquet
```

## 3. 异步写入管线

```
OnRtnDepthMarketData
  -> LockFreeQueue<MarketTick, 65536>::try_emplace (直接在队列槽位原地填充)
  -> AsyncFileManager::worker_loop (cfmdc-parquet 线程)
       -> InstrumentID (81B) & ExchangeID 安全校验 [invalid]
       -> UpdateTime 窗口过滤 [filtered]
       -> TradingDay / ActionDay 修正
       -> ParquetBatchWriter Row Group 缓冲与列式压缩落盘
```

关键性能设计：

- **零中间拷贝入队**：`try_emplace` 直接向 128 字节缓存行对齐的 SPSC 环形槽位填充 `MarketTick`，省去栈临时对象到队列的二次拷贝。
- **65,536 槽位大容量缓冲**：队列可缓冲 65,536 条快照（约 24 MiB），从容吸收单次 Row Group 压缩与云盘 I/O 抖动期间的全市场突发流量。
- **零分配索引排列稳定排序（Index-Permutation Sort）**：Row Group 刷盘时不搬移 384 字节的 `MarketTick` 数组，而是单次线性扫描构建 24 字节 `(string_view, index)` 索引键并累加精确字符串字节长度，通过 `std::sort`（利用原始下标平局决胜保证同合约严格到达顺序）实现零 72 MB 归并内存分配的高速排序。
- **预留容量 + `UnsafeAppend`**：所有 `float64` / `int32` 列与变长 `utf8` 字符串列均按精确长度一次性预留 Arrow Builder 容量，数值列使用 `UnsafeAppend` / `UnsafeAppendNull` 消除数百万次边界与状态分支。
- **编码与压缩**：Parquet 2.6，压缩算法 `ZSTD`（level 3），`float64` 价格/金额/持仓列禁用字典编码并开启 `BYTE_STREAM_SPLIT`，字符串列启用字典编码。

## 4. 43 列 Schema 与数据清洗

- 完整保留 43 个原始 CTP 行情字段（从 `TradingDay`、`InstrumentID`、`ExchangeID` 到 `AveragePrice`、`ActionDay`）。
- **无效哨兵价格转 `NULL`**：`DBL_MAX`、`-DBL_MAX`、`NaN`、`±Inf` 自动写入 Parquet `NULL`；真实的 `0.0`（含 `-0.0` 归一化为 `+0.0`）以及跨期套利合法负价差均无损保留。
- **优雅封口要求**：Parquet 文件末尾的元数据 Footer 在关闭时写出；运维停机请始终发送 `SIGTERM` / `SIGINT`（切勿使用 `kill -9`）。
