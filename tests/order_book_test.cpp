#include <cstdint>
#include <iostream>
#include <vector>

#include "md/market_data/depth_event.hpp"
#include "md/market_data/depth_snapshot.hpp"
#include "md/market_data/depth_synchronizer.hpp"
#include "md/market_data/order_book.hpp"
#include "test_utils.hpp"

using md::market_data::BookState;
using md::market_data::DepthEvent;
using md::market_data::DepthSnapshot;
using md::market_data::DepthSynchronizer;
using md::market_data::OrderBook;
using md::market_data::PriceLevelUpdate;
using md::market_data::SyncAction;
using md::test::check;

namespace {

DepthSnapshot make_snapshot(
    std::uint64_t last_id,
    std::vector<PriceLevelUpdate> bids,
    std::vector<PriceLevelUpdate> asks,
    std::int8_t price_exp = -8,
    std::int8_t qty_exp = -8
) {
    DepthSnapshot snap{};
    snap.symbol            = "BTCUSDT";
    snap.last_update_id    = last_id;
    snap.price_exponent    = price_exp;
    snap.quantity_exponent = qty_exp;
    snap.bids              = std::move(bids);
    snap.asks              = std::move(asks);
    return snap;
}

DepthEvent<256> make_event(
    std::uint64_t first_id,
    std::uint64_t last_id,
    const std::vector<PriceLevelUpdate>& bids,
    const std::vector<PriceLevelUpdate>& asks,
    std::int8_t price_exp = -8,
    std::int8_t qty_exp = -8
) {
    DepthEvent<256> ev{};
    ev.first_update_id   = first_id;
    ev.last_update_id    = last_id;
    ev.price_exponent    = price_exp;
    ev.quantity_exponent = qty_exp;
    ev.bid_count         = static_cast<std::uint32_t>(bids.size());
    ev.ask_count         = static_cast<std::uint32_t>(asks.size());

    std::size_t idx = 0;
    for (const auto& b : bids) {
        ev.updates[idx++] = b;
    }
    for (const auto& a : asks) {
        ev.updates[idx++] = a;
    }
    return ev;
}

void verify_invalidated(const OrderBook& book) {
    check(book.state() == BookState::Empty);
    check(!book.has_snapshot());
    check(!book.is_live());
    check(book.last_applied_update_id() == 0);
    check(book.price_exponent() == 0);
    check(book.quantity_exponent() == 0);
    check(book.bid_level_count() == 0);
    check(book.ask_level_count() == 0);
    check(!book.best_bid().has_value());
    check(!book.best_ask().has_value());
}

void test_snapshot_install_ordering_and_replacement() {
    OrderBook book;
    verify_invalidated(book);

    // Install unsorted levels; verify descending bids and ascending asks
    const auto snap1 = make_snapshot(
        100,
        {{1000, 10}, {1020, 30}, {1010, 20}},
        {{1050, 50}, {1030, 35}, {1040, 40}}
    );
    const bool ok1 = book.install_snapshot(snap1);
    check(ok1);
    check(book.state() == BookState::SnapshotInstalled);
    check(book.has_snapshot());
    check(!book.is_live());
    check(book.last_applied_update_id() == 100);
    check(book.price_exponent() == -8);
    check(book.quantity_exponent() == -8);
    check(book.bid_level_count() == 3);
    check(book.ask_level_count() == 3);

    const auto best_bid1 = book.best_bid();
    const auto best_ask1 = book.best_ask();
    check(best_bid1.has_value() && best_bid1->price == 1020 && best_bid1->qty == 30);
    check(best_ask1.has_value() && best_ask1->price == 1030 && best_ask1->qty == 35);

    std::vector<std::int64_t> bid_prices;
    for (const auto& [price, qty] : book.bids()) {
        (void)qty;
        bid_prices.push_back(price);
    }
    check(bid_prices == std::vector<std::int64_t>({1020, 1010, 1000}));

    std::vector<std::int64_t> ask_prices;
    for (const auto& [price, qty] : book.asks()) {
        (void)qty;
        ask_prices.push_back(price);
    }
    check(ask_prices == std::vector<std::int64_t>({1030, 1040, 1050}));

    // Installing a new snapshot replaces both sides and resets live state
    check(book.mark_live());
    check(book.is_live());

    const auto snap2 = make_snapshot(
        200,
        {{2000, 5}},
        {{2010, 8}},
        -6,
        -4
    );
    const bool ok2 = book.install_snapshot(snap2);
    check(ok2);
    check(!book.is_live());
    check(book.last_applied_update_id() == 200);
    check(book.price_exponent() == -6);
    check(book.quantity_exponent() == -4);
    check(book.bid_level_count() == 1);
    check(book.ask_level_count() == 1);
    check(book.best_bid()->price == 2000 && book.best_bid()->qty == 5);
    check(book.best_ask()->price == 2010 && book.best_ask()->qty == 8);
}

void test_quantity_replacement_insertion_and_deletion() {
    OrderBook book;
    const auto snap = make_snapshot(
        100,
        {{1000, 10}, {990, 20}},
        {{1010, 15}, {1020, 25}}
    );
    check(book.install_snapshot(snap));

    // Replace existing, insert new, delete existing, and delete absent levels
    const auto ev = make_event(
        101,
        105,
        {{1000, 50}, {990, 0}, {980, 0}, {1005, 7}},
        {{1010, 0}, {1030, 35}, {1099, 0}}
    );
    const bool applied = book.apply_event(ev);
    check(applied);
    check(!book.is_live());
    check(book.last_applied_update_id() == 105);

    check(book.bid_level_count() == 2);
    check(book.best_bid()->price == 1005 && book.best_bid()->qty == 7);
    check(book.bids().at(1000) == 50);

    check(book.ask_level_count() == 2);
    check(book.best_ask()->price == 1020 && book.best_ask()->qty == 25);
    check(book.asks().at(1030) == 35);
}

void test_invalid_inputs_invalidate_book() {
    // Applying before any snapshot fails and remains empty
    {
        OrderBook book;
        const auto ev = make_event(101, 102, {{1000, 5}}, {});
        check(!book.apply_event(ev));
        verify_invalidated(book);
        check(!book.mark_live());
    }

    auto make_live_book = []() {
        OrderBook book;
        const auto snap = make_snapshot(100, {{1000, 10}}, {{1010, 15}});
        check(book.install_snapshot(snap));
        check(book.mark_live());
        check(book.is_live());
        return book;
    };

    // Invalid counts (> MaxUpdates)
    {
        OrderBook book = make_live_book();
        DepthEvent<256> bad{};
        bad.first_update_id   = 101;
        bad.last_update_id    = 102;
        bad.price_exponent    = -8;
        bad.quantity_exponent = -8;
        bad.bid_count         = 200;
        bad.ask_count         = 100;
        check(!book.apply_event(bad));
        verify_invalidated(book);
    }

    // Mismatched price exponent
    {
        OrderBook book = make_live_book();
        const auto bad = make_event(101, 102, {{1000, 5}}, {}, -6, -8);
        check(!book.apply_event(bad));
        verify_invalidated(book);
    }

    // Mismatched quantity exponent
    {
        OrderBook book = make_live_book();
        const auto bad = make_event(101, 102, {{1000, 5}}, {}, -8, -4);
        check(!book.apply_event(bad));
        verify_invalidated(book);
    }

    // Non-positive price (0 and negative) after a valid first update
    for (std::int64_t bad_price : {std::int64_t{0}, std::int64_t{-50}}) {
        OrderBook book = make_live_book();
        const auto bad = make_event(101, 102, {{1005, 5}, {bad_price, 10}}, {});
        check(!book.apply_event(bad));
        verify_invalidated(book);
    }

    // Negative quantity
    {
        OrderBook book = make_live_book();
        const auto bad = make_event(101, 102, {}, {{1010, -1}});
        check(!book.apply_event(bad));
        verify_invalidated(book);
    }

    // Invalid snapshot invalidates previously live book
    {
        OrderBook book = make_live_book();
        const auto bad_snap = make_snapshot(200, {{0, 10}}, {{1010, 5}});
        check(!book.install_snapshot(bad_snap));
        verify_invalidated(book);
    }
}

void test_entered_live_path_with_synchronizer() {
    DepthSynchronizer sync;
    OrderBook book;

    // Buffer two events, then receive snapshot that bridges them
    check(sync.on_event(make_event(100, 105, {{1005, 12}}, {})) == SyncAction::Buffered);
    check(sync.on_event(make_event(106, 110, {}, {{1010, 0}, {1015, 22}})) == SyncAction::Buffered);

    const auto snap = make_snapshot(102, {{1000, 10}}, {{1010, 15}});
    check(sync.on_snapshot(snap) == SyncAction::EnteredLive);
    check(sync.accepted_snapshot() != nullptr);

    // Install snapshot, apply buffered events in order, mark live only after whole batch succeeds
    check(book.install_snapshot(*sync.accepted_snapshot()));
    check(!book.is_live());

    for (const auto& ev : sync.ready_events()) {
        check(book.apply_event(ev));
        check(!book.is_live());
    }

    check(book.mark_live());
    check(book.is_live());
    check(book.last_applied_update_id() == sync.last_update_id());
    check(book.last_applied_update_id() == 110);
    check(book.best_bid()->price == 1005 && book.best_bid()->qty == 12);
    check(book.best_ask()->price == 1015 && book.best_ask()->qty == 22);
    sync.clear_ready_events();
}

void test_snapshot_accepted_then_bridge_found_and_ready_to_apply() {
    DepthSynchronizer sync;
    OrderBook book;

    // SnapshotAccepted: install snapshot, do not publish live book yet
    const auto snap = make_snapshot(120, {{2000, 10}, {1990, 20}}, {{2010, 30}});
    check(sync.on_snapshot(snap) == SyncAction::SnapshotAccepted);
    check(book.install_snapshot(*sync.accepted_snapshot()));
    check(book.has_snapshot());
    check(!book.is_live());
    check(book.last_applied_update_id() == 120);

    // BridgeFound: apply bridge to already-installed snapshot without reinstalling
    const auto bridge = make_event(121, 125, {{2005, 8}}, {});
    check(sync.on_event(bridge) == SyncAction::BridgeFound);

    for (const auto& ev : sync.ready_events()) {
        check(book.apply_event(ev));
    }
    check(book.mark_live());
    check(book.is_live());
    check(book.last_applied_update_id() == sync.last_update_id());
    check(book.last_applied_update_id() == 125);
    check(book.bid_level_count() == 3);
    check(book.best_bid()->price == 2005 && book.best_bid()->qty == 8);
    sync.clear_ready_events();

    // ReadyToApply: apply subsequent live update
    const auto live_ev = make_event(126, 130, {{2005, 0}}, {{2010, 45}});
    check(sync.on_event(live_ev) == SyncAction::ReadyToApply);

    for (const auto& ev : sync.ready_events()) {
        check(book.apply_event(ev));
    }
    check(book.is_live());
    check(book.last_applied_update_id() == sync.last_update_id());
    check(book.last_applied_update_id() == 130);
    check(book.best_bid()->price == 2000 && book.best_bid()->qty == 10);
    check(book.best_ask()->price == 2010 && book.best_ask()->qty == 45);
    sync.clear_ready_events();
}

} // namespace

int main() {
    test_snapshot_install_ordering_and_replacement();
    test_quantity_replacement_insertion_and_deletion();
    test_invalid_inputs_invalidate_book();
    test_entered_live_path_with_synchronizer();
    test_snapshot_accepted_then_bridge_found_and_ready_to_apply();

    std::cout << "All OrderBook tests passed!\n";
    return 0;
}