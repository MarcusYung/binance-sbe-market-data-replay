#pragma once

#include <span>
#include <cstdint>
#include <string>
#include <utility>

#include "md/market_data/depth_snapshot.hpp"

namespace md::decoder {

class BinanceDepthSnapshotDecoder {

public:

    explicit BinanceDepthSnapshotDecoder(std::string symbol)
        : symbol_(std::move(symbol)) {}

    // Takes a read-only view of the raw bytes, and a reference to the output struct
    bool decode(std::span<const std::uint8_t> bytes, md::market_data::DepthSnapshot& output) const;

private:
    std::string symbol_;
};

} // namespace md::decoder
