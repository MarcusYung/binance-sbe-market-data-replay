#include <utility>

#include "md/market_data/order_book.hpp"

namespace md::market_data {

bool OrderBook::install_snapshot(const DepthSnapshot& snapshot) {
    if (!snapshot.valid()) {
        invalidate();
        return false;
    }

    try {
        BidMap next_bids;
        AskMap next_asks;

        for (const PriceLevelUpdate& level : snapshot.bids) {
            if (level.price <= 0 || level.qty < 0) {
                invalidate();
                return false;
            }

            if (level.qty > 0) {
                next_bids[level.price] = level.qty;
            } else {
                next_bids.erase(level.price);
            }
        }

        for (const PriceLevelUpdate& level : snapshot.asks) {
            if (level.price <= 0 || level.qty < 0) {
                invalidate();
                return false;
            }

            if (level.qty > 0) {
                next_asks[level.price] = level.qty;
            } else {
                next_asks.erase(level.price);
            }
        }

        bids_                   = std::move(next_bids);
        asks_                   = std::move(next_asks);
        price_exponent_         = snapshot.price_exponent; 
        quantity_exponent_      = snapshot.quantity_exponent;
        last_applied_update_id_ = snapshot.last_update_id;
        state_                  = BookState::SnapshotInstalled;
        return true;
    } catch (...) {
        invalidate();
        throw;
    }
}

bool OrderBook::apply_event(const Event& event) {
    if (state_ == BookState::Empty) {
        return false;
    }

    if (!event.valid_counts() ||
        event.first_update_id > event.last_update_id ||
        event.price_exponent != price_exponent_ ||
        event.quantity_exponent != quantity_exponent_) {
        invalidate();
        return false;
    }

    // Pre-validate EVERY update in [0, event.bid_count + event.ask_count):
    const std::size_t total_updates = 
        static_cast<std::size_t>(event.bid_count) + static_cast<std::size_t>(event.ask_count);

    for (std::size_t i = 0; i < total_updates; ++i) {
        const auto& level = event.updates[i];
        if (level.price <= 0 || level.qty < 0) {
            invalidate();
            return false;
        }
    }

    try {
        for(std::size_t i = 0; i < event.bid_count; ++i) {
            const auto& level = event.updates[i];
            if (level.qty > 0) {
                bids_[level.price] = level.qty;
            } else {
                bids_.erase(level.price);
            }
        }

        for(std::size_t i = event.bid_count; i < total_updates; ++i) {
            const auto& level = event.updates[i];
            if (level.qty > 0) {
                asks_[level.price] = level.qty;
            } else {
                asks_.erase(level.price);
            }
        }

        last_applied_update_id_ = event.last_update_id;
        return true;
    } catch (...) {
        invalidate();
        throw;
    }
}

bool OrderBook::mark_live() noexcept {
    if (state_ == BookState::Empty) {
        return false;
    }

    state_ = BookState::Live;
    return true;
}

void OrderBook::invalidate() noexcept {
    bids_.clear();
    asks_.clear();
    price_exponent_     = 0;
    quantity_exponent_  = 0;
    last_applied_update_id_ = 0;

    state_ = BookState::Empty;
}

std::optional<PriceLevelUpdate> OrderBook::best_bid() const noexcept {
    if (bids_.empty()) {
        return std::nullopt;
    }
    return PriceLevelUpdate{bids_.begin()->first, bids_.begin()->second};
}

std::optional<PriceLevelUpdate> OrderBook::best_ask() const noexcept {
    if (asks_.empty()) {
        return std::nullopt;
    }
    return PriceLevelUpdate{asks_.begin()->first, asks_.begin()->second};
}

} // md::market_data