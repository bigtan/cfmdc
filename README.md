# CFMDC - CTP Market Data Recorder

CFMDC is a C++23 market data recorder for China futures and options using the CTP API.
It focuses on zero-copy lock-free ingestion, high-ratio columnar Parquet storage, and automated production operations.

Current project version: `0.1.9`.

## Highlights

- Strict primary-to-backup multi-front failover at startup, split `flow/td` & `flow/md` directories, immediate `TraderSpi` teardown after startup query to release the TD session slot, and mid-session `DisconnectTimeout` (gracefully seals Parquet and exits so your supervisor fails over to a backup front)
- Single-shot full-market `ReqQryInstrument("")` with local filtering (`SubList`, `IncludeOptions`), batched `SubscribeMarketData` requests, and full 81-byte `InstrumentID` + `ExchangeID` safety validation
- Environment variable credential overrides (`CFMDC_BROKER_ID`, `CFMDC_USER_ID`, `CFMDC_PASSWORD`, `CFMDC_AUTH_CODE`, `CFMDC_APP_ID`) and immediate post-startup memory scrubbing of unused secrets
- Pure Parquet async storage pipeline: zero-intermediate-copy `LockFreeQueue<MarketTick, 65536>` (`try_emplace`), cpuset-aware thread affinity (`WorkerThreadCore`), zero-allocation index-permutation stable sorting by `InstrumentID`, `BYTE_STREAM_SPLIT` float64 encoding, and ZSTD level 3 compression
- Exact 43 CTP columns (ending with `ActionDay`), Parquet `NULL` for invalid CTP sentinel prices (`DBL_MAX`, `-DBL_MAX`, `NaN`, `±Inf`), and preserved `0.0` / negative spread prices
- Fixed `UTC+8` (`Asia/Shanghai`) startup session window, `ActionDay` calculation, and `06:00 CST` daily log rotation (safe in UTC Docker containers without `TZ`), with optional `FilterUpdateTime = false` override for 7x24 replay environments

## Quick Start

### Prerequisites

- CMake 3.31+
- C++23 compiler (MSVC 2022+, GCC 13+, Clang 16+)
- vcpkg (for spdlog, tomlplusplus, Taywee/args, Arrow/Parquet, Catch2)
- CTP SDK (already vendored under `3rd/ctp`)

### Build (Windows)

```powershell
git clone https://github.com/microsoft/vcpkg C:\vcpkg
cd C:\vcpkg
.\bootstrap-vcpkg.bat
$env:VCPKG_ROOT = "C:\vcpkg"

cmake -S . -B build -G Ninja `
  -DCMAKE_BUILD_TYPE=Release `
  -DCMAKE_C_COMPILER=clang-cl `
  -DCMAKE_CXX_COMPILER=clang-cl `
  -DCMAKE_TOOLCHAIN_FILE="$env:VCPKG_ROOT\scripts\buildsystems\vcpkg.cmake" `
  -DVCPKG_TARGET_TRIPLET=x64-windows-static

cmake --build build
```

### Build (Linux)

```bash
git clone https://github.com/microsoft/vcpkg ~/vcpkg
cd ~/vcpkg
./bootstrap-vcpkg.sh
export VCPKG_ROOT=~/vcpkg

cmake -S . -B build -G Ninja \
  -DCMAKE_BUILD_TYPE=Release \
  -DCMAKE_TOOLCHAIN_FILE="$VCPKG_ROOT/scripts/buildsystems/vcpkg.cmake"

cmake --build build
```

### Notes

- GitHub CI and Release Linux archives (`cfmdc-*-x64-linux.tar.gz`) are built
  and tested in Debian 13 containers with Clang and the system libstdc++.
  Run these archives on Debian 13 amd64 with `libstdc++6` and `libgcc-s1`
  installed; keep the bundled CTP `.so` files beside `cfmdc`.
- Output binary: `build/bin/cfmdc` (`build\bin\cfmdc.exe` on Windows)
- Default build enables x86-64-v3 (AVX2). Disable for older CPUs:
  `-DCFMDC_ENABLE_ARCH_V3=OFF`

## Configuration

Create `config.toml` from `config.toml.example` and edit it:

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
DisconnectTimeout = 60 # 0 = disabled; >0 seals Parquet & exits after N seconds disconnected for supervisor failover
FlowPath = "./flow" # Splits internally into <FlowPath>/td and <FlowPath>/md
SubList = "null" # "null" = all queried contracts, or "rb2505|IC2501"
IncludeOptions = false # Set true to include options alongside futures
FilterUpdateTime = true # Default automated window filter; set false for 7x24 replay testing
WorkerThreadCore = "auto" # -1, "auto", or core index (default: -1)
```

Placeholders supported in `ParquetPath`: `{tradingday}`, `{year}`, `{month}`, `{day}`.

Environment variable credential overrides (take precedence over `Front` fields when set):
`CFMDC_BROKER_ID`, `CFMDC_USER_ID`, `CFMDC_PASSWORD`, `CFMDC_AUTH_CODE`, `CFMDC_APP_ID`.

## Run

```bash
# Default config.toml
./build/bin/cfmdc

# Custom config
./build/bin/cfmdc -c /path/to/config.toml

# Help and version
./build/bin/cfmdc --help
./build/bin/cfmdc --version
```

## Deployment Notes

- Run `cfmdc` under a process supervisor (`systemd` with `Restart=on-failure`, NSSM, Docker `restart: on-failure`).
  Always stop `cfmdc` via `SIGTERM` / `SIGINT` (never `SIGKILL` / `kill -9`) so the Parquet file footer is written cleanly.
- At startup, front retry walks `[[Front]]` strictly in primary-to-backup order. During a session, transient disconnects auto-reconnect in place; if the active MD front stays disconnected or fails re-login for `Application.DisconnectTimeout` seconds (default `60`), `cfmdc` flushes and seals the current Parquet file cleanly and exits non-zero so the supervisor immediately restarts and fails over to the next live `[[Front]]`.
- Pipeline statistics (`stored`, `queue`, `dropped`, `filtered`, `invalid`, `write_failures`) are logged once per minute.
- Logs are written to the console and to `logs/cfmdc_YYYY-MM-DD.log` (rotated at `06:00 UTC+8`, 30 days kept).

## Tests

```bash
cmake -S . -B build -G Ninja \
  -DCMAKE_BUILD_TYPE=Release \
  -DCMAKE_TOOLCHAIN_FILE="$VCPKG_ROOT/scripts/buildsystems/vcpkg.cmake" \
  -DCFMDC_BUILD_TESTS=ON

cmake --build build
ctest --test-dir build --output-on-failure
```

## Documentation

- `docs/ARCHITECTURE.md`
- `docs/BUILD_GUIDE.md`
- `docs/CONFIG_GUIDE.md`
- `docs/STORAGE_DESIGN.md`
