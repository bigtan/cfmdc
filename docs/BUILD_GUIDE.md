# CFMDC 编译指南

## 1. 环境要求

- CMake 3.31+
- C++23 编译器（MSVC 2022+ / GCC 13+ / Clang 16+）
- vcpkg（依赖管理）
- CTP SDK（项目已内置于 `3rd/ctp`）

## 2. vcpkg 依赖

项目使用 vcpkg manifest 模式（`vcpkg.json`），自动安装：
`args`、`spdlog`、`tomlplusplus`、`catch2` 以及 `arrow`（含 `parquet`、`filesystem`；非 `staticcrt` 平台自动启用 `mimalloc`）。

### Windows

```powershell
git clone https://github.com/microsoft/vcpkg C:\vcpkg
cd C:\vcpkg
.\bootstrap-vcpkg.bat
$env:VCPKG_ROOT = "C:\vcpkg"
```

### Linux

```bash
git clone https://github.com/microsoft/vcpkg ~/vcpkg
cd ~/vcpkg
./bootstrap-vcpkg.sh
export VCPKG_ROOT=~/vcpkg
```

## 3. 构建步骤

### Windows (Ninja + clang-cl / MSVC)

```powershell
cmake -S . -B build -G Ninja `
  -DCMAKE_BUILD_TYPE=Release `
  -DCMAKE_C_COMPILER=clang-cl `
  -DCMAKE_CXX_COMPILER=clang-cl `
  -DCMAKE_TOOLCHAIN_FILE="$env:VCPKG_ROOT\scripts\buildsystems\vcpkg.cmake" `
  -DVCPKG_TARGET_TRIPLET=x64-windows-static

cmake --build build
```

### Linux (Ninja)

```bash
cmake -S . -B build -G Ninja \
  -DCMAKE_BUILD_TYPE=Release \
  -DCMAKE_TOOLCHAIN_FILE="$VCPKG_ROOT/scripts/buildsystems/vcpkg.cmake"

cmake --build build
```

构建产物位于 `build/bin/cfmdc`（Windows 为 `build\bin\cfmdc.exe`），CTP 运行时库会被自动拷贝到同目录。

## 4. 关键 CMake 选项

| 选项 | 默认值 | 说明 |
| --- | --- | --- |
| `CFMDC_BUILD_TESTS` | `ON` | 构建 Catch2 单元测试（`cfmdc_tests`） |
| `CFMDC_ENABLE_ARCH_V3` | `ON` | 启用 x86-64-v3（AVX2）指令集优化 |
| `CFMDC_ENABLE_ASAN` | `OFF` | 为全部静态库与可执行目标启用 AddressSanitizer |
| `CFMDC_ENABLE_TSAN` | `OFF` | 为全部静态库与可执行目标启用 ThreadSanitizer |
| `VCPKG_TARGET_TRIPLET` | `x64-windows-static` / `x64-linux` | vcpkg 目标三元组 |

## 5. 运行测试

```bash
ctest --test-dir build --output-on-failure
```
