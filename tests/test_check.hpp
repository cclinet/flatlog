#pragma once

#include <cstdlib>
#include <iostream>

// Always-active test assertion macro (never stripped by -DNDEBUG in Release builds).
#define CHECK(expr)                                                            \
  do {                                                                         \
    if (!(expr)) {                                                             \
      std::cerr << "[FAIL] " << __FILE__ << ":" << __LINE__                    \
                << " CHECK(" #expr ") failed\n";                               \
      std::abort();                                                            \
    }                                                                          \
  } while (false)
