#pragma once

// Umbrella header: Logger (producer), Channel (consumer), and the LogEvent protocol.
// The .flog decoder lives in "flatlog/decoder.hpp".
#include "flatlog/channel.hpp"
#include "flatlog/logger.hpp"
#include "flatlog/protocol.hpp"
#include "flatlog/ring_buffer.hpp"
#include "flatlog/tsc_clock.hpp"
