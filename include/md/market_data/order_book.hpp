#pragma once

#include <cstddef>
#include <cstdint>
#include <functional>
#include <map>
#include <optional>

#include "md/market_data/depth_event.hpp"
#include "md/market_data/depth_snapshot.hpp"

namespace md::market_data {

enum class BookState {
    Empty,
    SnapshotInstalled,
    Live
};

class OrderBook {
public:
    using Event  = DepthEvent<256>;
    using BidMap = std::map<std::int64_t, std::int64_t, std::greater<std::int64_t>>;
    using AskMap = std::map<std::int64_t, std::int64_t>;

    OrderBook() = default;

    [[nodiscard]] bool install_snapshot(const DepthSnapshot& snapshot);

    [[nodiscard]] bool apply_event(const Event& event);

    [[nodiscard]] bool mark_live() noexcept;

    void invalidate() noexcept;

    [[nodiscard]] BookState state() const noexcept { return state_; }
    [[nodiscard]] bool has_snapshot() const noexcept { return state_ != BookState::Empty; }
    [[nodiscard]] bool is_live() const noexcept { return state_ == BookState::Live; }

    [[nodiscard]] std::uint64_t last_applied_update_id() const noexcept {
        return last_applied_update_id_;
    }

    [[nodiscard]] std::int8_t price_exponent() const noexcept { return price_exponent_; }
    [[nodiscard]] std::int8_t quantity_exponent() const noexcept { return quantity_exponent_; }

    [[nodiscard]] std::size_t bid_level_count() const noexcept { return bids_.size(); }
    [[nodiscard]] std::size_t ask_level_count() const noexcept { return asks_.size(); }

    [[nodiscard]] std::optional<PriceLevelUpdate> best_bid() const noexcept;
    [[nodiscard]] std::optional<PriceLevelUpdate> best_ask() const noexcept;

    [[nodiscard]] const BidMap& bids() const noexcept { return bids_; }
    [[nodiscard]] const AskMap& asks() const noexcept { return asks_; }

private:
    BookState state_ = BookState::Empty;
    std::int8_t price_exponent_           = 0;
    std::int8_t quantity_exponent_        = 0;
    std::uint64_t last_applied_update_id_ = 0;

    BidMap bids_;
    AskMap asks_;   
};

} // namespace md::market_data