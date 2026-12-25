#pragma once

#include <cstddef>
#include <limits>
#include <string_view>

namespace cfmdc
{

#ifndef CFMDC_VERSION
#define CFMDC_VERSION "unknown"
#endif

// Constants
constexpr int DEFAULT_REQUEST_ID = 0;
constexpr size_t MAX_SUBSCRIBE_BATCH_SIZE = 500;
constexpr double INVALID_PRICE = (std::numeric_limits<double>::max)();
constexpr std::string_view APP_VERSION = CFMDC_VERSION;

// File paths
constexpr std::string_view CONFIG_FILE = "config.toml";

} // namespace cfmdc
