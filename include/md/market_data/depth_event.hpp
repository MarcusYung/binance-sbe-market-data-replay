#pragma once

#include <cstdint>
#include <array>
#include <cstddef>

namespace md::market_data {

struct PriceLevelUpdate{
    std::int64_t price = 0;
    std::int64_t qty = 0;
};

template <std::size_t MaxUpdates>
struct DepthEvent {
    std::uint64_t receive_timestamp_ns = 0;
    std::uint64_t exchange_event_time = 0;

    std::uint64_t first_update_id = 0;
    std::uint64_t last_update_id  = 0;

    std::int8_t price_exponent      = 0;
    std::int8_t quantity_exponent   = 0;

    std::uint32_t bid_count = 0;
    std::uint32_t ask_count = 0;

    /*
    Container for bids and asks
    
    Bids occupy indices [0, bid_count).
    Asks occupy indices [bid_count, bid_count + ask_count).
    Total populated entries must not exceed MaxUpdates.
    */
    std::array<PriceLevelUpdate, MaxUpdates> updates{};

    static constexpr std::size_t max_updates = MaxUpdates;

    [[nodiscard]] bool valid_counts() const noexcept {
        const std::size_t bids = bid_count;
        const std::size_t asks = ask_count;

        return bids <= MaxUpdates &&
            asks <= MaxUpdates - bids;
    }
};

} // namespace md::market_data
