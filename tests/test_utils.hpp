#pragma once

#include <cstdlib>
#include <iostream>
#include <source_location>

namespace md::test {

inline void check(
    bool condition,
    std::source_location location = std::source_location::current()
) {
    if (!condition) {
        std::cerr << "Test failure in " << location.function_name()
                  << " at " << location.file_name()
                  << ':' << location.line() << '\n';
        std::abort();
    }
}

} // namespace md::test