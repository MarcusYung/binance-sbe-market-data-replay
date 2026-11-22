#pragma once

#include <cstdint>
#include <string>
#include <vector>

#include "md/market_data/depth_event.hpp"

namespace md::market_data {

struct DepthSnapshot {
    std::string symbol;
    std::uint64_t last_update_id = 0;

    std::int8_t price_exponent = 0;
    std::int8_t quantity_exponent = 0;

    std::vector<PriceLevelUpdate> bids;
    std::vector<PriceLevelUpdate> asks;
    
    [[nodiscard]]
    bool empty() const noexcept {
        return bids.empty() && asks.empty();
    }

    [[nodiscard]]
    bool valid() const noexcept {
        return !symbol.empty() && last_update_id != 0;
    }
};

} //namespace md::market data
