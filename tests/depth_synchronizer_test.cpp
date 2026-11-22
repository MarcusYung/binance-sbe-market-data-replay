#include <cstdint>
#include <cstdlib>
#include <iostream>
#include <limits>
#include <source_location>

#include "md/market_data/depth_synchronizer.hpp"

using namespace md::market_data;

namespace {

void check(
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

DepthEvent<256> make_event(
    std::uint64_t first_id,
    std::uint64_t last_id,
    std::int8_t price_exp = -8,
    std::int8_t qty_exp = -8
) {
    DepthEvent<256> event{};
    event.first_update_id   = first_id;
    event.last_update_id    = last_id;
    event.price_exponent    = price_exp;
    event.quantity_exponent = qty_exp;
    return event;
}

DepthSnapshot make_snapshot(
    std::uint64_t last_id,
    std::int8_t price_exp = -8,
    std::int8_t qty_exp = -8
) {
    DepthSnapshot snapshot{};
    snapshot.symbol            = "BTCUSDT";
    snapshot.last_update_id    = last_id;
    snapshot.price_exponent    = price_exp;
    snapshot.quantity_exponent = qty_exp;
    return snapshot;
}

void test_successful_synchronization() {
    DepthSynchronizer sync;

    const auto a1 = sync.on_event(make_event(90, 99));
    const auto a2 = sync.on_event(make_event(100, 105));
    const auto a3 = sync.on_event(make_event(106, 110));
    check(a1 == SyncAction::Buffered);
    check(a2 == SyncAction::Buffered);
    check(a3 == SyncAction::Buffered);
    check(sync.buffered_count() == 3);

    const auto snap_action = sync.on_snapshot(make_snapshot(102));
    check(snap_action == SyncAction::EnteredLive);
    check(sync.state() == SyncState::Live);
    check(sync.buffered_count() == 0);
    check(sync.last_update_id() == 110);
    check(sync.accepted_snapshot() != nullptr);
    check(sync.accepted_snapshot()->last_update_id == 102);

    const auto& ready = sync.ready_events();
    check(ready.size() == 2);
    check(ready[0].first_update_id == 100 && ready[0].last_update_id == 105);
    check(ready[1].first_update_id == 106 && ready[1].last_update_id == 110);

    sync.clear_ready_events();
    const auto live_action = sync.on_event(make_event(111, 115));
    check(live_action == SyncAction::ReadyToApply);
    check(sync.ready_events().size() == 1);
    check(sync.last_update_id() == 115);
}

void test_snapshot_too_old() {
    DepthSynchronizer sync;

    const auto a1 = sync.on_event(make_event(200, 205));
    check(a1 == SyncAction::Buffered);

    const auto snap1 = sync.on_snapshot(make_snapshot(150));
    check(snap1 == SyncAction::DiscardedStale);
    check(sync.state() == SyncState::AwaitingSnapshot);
    check(sync.buffered_count() == 1);
    check(sync.accepted_snapshot() == nullptr);

    const auto a2 = sync.on_event(make_event(206, 210));
    check(a2 == SyncAction::Buffered);

    const auto snap2 = sync.on_snapshot(make_snapshot(202));
    check(snap2 == SyncAction::EnteredLive);
    check(sync.state() == SyncState::Live);
    check(sync.last_update_id() == 210);
}

void test_snapshot_newer_than_buffered_events_and_overlapping_bridge() {
    DepthSynchronizer sync;

    const auto a1 = sync.on_event(make_event(100, 110));
    const auto a2 = sync.on_event(make_event(111, 120));
    check(a1 == SyncAction::Buffered);
    check(a2 == SyncAction::Buffered);

    const auto snap_action = sync.on_snapshot(make_snapshot(120));
    check(snap_action == SyncAction::SnapshotAccepted);
    check(sync.state() == SyncState::ReplayingBufferedEvents);
    check(sync.buffered_count() == 0);
    check(sync.ready_events().empty());
    check(sync.accepted_snapshot() != nullptr);
    check(sync.accepted_snapshot()->last_update_id == 120);

    // Stale event at or before snapshot 120 is ignored
    const auto stale_action = sync.on_event(make_event(115, 120));
    check(stale_action == SyncAction::DiscardedStale);

    // Delayed bridge with overlap: snapshot 120, event 118-125 covers target 121
    const auto bridge_action = sync.on_event(make_event(118, 125));
    check(bridge_action == SyncAction::BridgeFound);
    check(sync.state() == SyncState::Live);
    check(sync.last_update_id() == 125);
    check(sync.ready_events().size() == 1);
}

void test_gap_during_replay_leaves_output_empty() {
    DepthSynchronizer sync;

    const auto a1 = sync.on_event(make_event(99, 105));
    const auto a2 = sync.on_event(make_event(110, 115));
    check(a1 == SyncAction::Buffered);
    check(a2 == SyncAction::Buffered);

    const auto snap_action = sync.on_snapshot(make_snapshot(100));
    check(snap_action == SyncAction::ResyncRequired);
    check(sync.state() == SyncState::ResyncRequired);

    // Contract check: failed initialization publishes no snapshot and no ready events
    check(sync.ready_events().empty());
    check(sync.accepted_snapshot() == nullptr);
}

void test_no_bridge() {
    DepthSynchronizer sync;

    const auto a1 = sync.on_event(make_event(90, 98));
    const auto a2 = sync.on_event(make_event(105, 110));
    check(a1 == SyncAction::Buffered);
    check(a2 == SyncAction::Buffered);

    const auto snap_action = sync.on_snapshot(make_snapshot(100));
    check(snap_action == SyncAction::ResyncRequired);
    check(sync.state() == SyncState::ResyncRequired);
    check(sync.ready_events().empty());
    check(sync.accepted_snapshot() == nullptr);
}

void test_gap_while_waiting_for_bridge() {
    DepthSynchronizer sync;

    const auto snap_action = sync.on_snapshot(make_snapshot(120));
    check(snap_action == SyncAction::SnapshotAccepted);
    check(sync.state() == SyncState::ReplayingBufferedEvents);

    // Expected 121, but received 125-130
    const auto ev_action = sync.on_event(make_event(125, 130));
    check(ev_action == SyncAction::ResyncRequired);
    check(sync.state() == SyncState::ResyncRequired);
    check(sync.ready_events().empty());
    check(sync.accepted_snapshot() == nullptr);
}

void test_invalid_event_range() {
    DepthSynchronizer sync;

    // first_update_id > last_update_id
    const auto action = sync.on_event(make_event(110, 100));
    check(action == SyncAction::ResyncRequired);
    check(sync.state() == SyncState::ResyncRequired);
    check(sync.ready_events().empty());
}

void test_stale_and_overlapping_events_while_live() {
    DepthSynchronizer sync;

    const auto a1 = sync.on_event(make_event(100, 105));
    const auto s1 = sync.on_snapshot(make_snapshot(102));
    check(a1 == SyncAction::Buffered);
    check(s1 == SyncAction::EnteredLive);

    sync.clear_ready_events();
    check(sync.state() == SyncState::Live);
    check(sync.last_update_id() == 105);

    // Stale event while Live
    const auto stale_action = sync.on_event(make_event(101, 105));
    check(stale_action == SyncAction::DiscardedStale);
    check(sync.ready_events().empty());
    check(sync.last_update_id() == 105);

    // Overlapping event while Live (104-110 overlaps 105 and advances to 110)
    const auto overlap_action = sync.on_event(make_event(104, 110));
    check(overlap_action == SyncAction::ReadyToApply);
    check(sync.ready_events().size() == 1);
    check(sync.last_update_id() == 110);
}

void test_snapshot_received_while_live() {
    DepthSynchronizer sync;

    const auto a1 = sync.on_event(make_event(100, 105));
    const auto s1 = sync.on_snapshot(make_snapshot(102));
    check(a1 == SyncAction::Buffered);
    check(s1 == SyncAction::EnteredLive);
    check(sync.state() == SyncState::Live);

    // Another snapshot arriving while already Live must be ignored
    const auto duplicate_snap = sync.on_snapshot(make_snapshot(200));
    check(duplicate_snap == SyncAction::SnapshotIgnored);
    check(sync.state() == SyncState::Live);
    check(sync.last_update_id() == 105);
    check(sync.accepted_snapshot()->last_update_id == 102);
}

void test_older_snapshot_received_while_waiting_for_bridge() {
    DepthSynchronizer sync;

    const auto snap1 = sync.on_snapshot(make_snapshot(120));
    check(snap1 == SyncAction::SnapshotAccepted);
    check(sync.state() == SyncState::ReplayingBufferedEvents);

    // Delayed older snapshot (100) arrives after 120 was already accepted
    const auto delayed_snap = sync.on_snapshot(make_snapshot(100));
    check(delayed_snap == SyncAction::SnapshotIgnored);
    check(sync.state() == SyncState::ReplayingBufferedEvents);
    check(sync.accepted_snapshot()->last_update_id == 120);

    // Event 121-125 still bridges snapshot 120 cleanly
    const auto bridge_action = sync.on_event(make_event(121, 125));
    check(bridge_action == SyncAction::BridgeFound);
    check(sync.state() == SyncState::Live);
    check(sync.last_update_id() == 125);
}

void test_buffer_capacity_exceeded() {
    DepthSynchronizer sync(3); // Max 3 buffered events

    const auto a1 = sync.on_event(make_event(100, 101));
    const auto a2 = sync.on_event(make_event(102, 103));
    const auto a3 = sync.on_event(make_event(104, 105));
    check(a1 == SyncAction::Buffered);
    check(a2 == SyncAction::Buffered);
    check(a3 == SyncAction::Buffered);
    check(sync.buffered_count() == 3);

    // Exceeding capacity triggers explicit ResyncRequired instead of dropping silently
    const auto overflow_action = sync.on_event(make_event(106, 107));
    check(overflow_action == SyncAction::ResyncRequired);
    check(sync.state() == SyncState::ResyncRequired);
    check(sync.buffered_count() == 0);
}

void test_snapshot_overflow_and_reset() {
    DepthSynchronizer sync;

    const auto a1 = sync.on_event(make_event(100, 105));
    check(a1 == SyncAction::Buffered);

    const auto max_id = std::numeric_limits<std::uint64_t>::max();
    const auto action = sync.on_snapshot(make_snapshot(max_id));
    check(action == SyncAction::ResyncRequired);
    check(sync.state() == SyncState::ResyncRequired);
    check(sync.accepted_snapshot() == nullptr);
    check(sync.ready_events().empty());

    sync.reset();
    check(sync.state() == SyncState::Buffering);
    check(sync.buffered_count() == 0);
    check(sync.ready_events().empty());
    check(sync.last_update_id() == 0);
}

// Verify the complete failure contract, not just the state.
void check_failed_state(const DepthSynchronizer& sync) {
    check(sync.state() == SyncState::ResyncRequired);
    check(sync.buffered_count() == 0);
    check(sync.ready_events().empty());
    check(sync.accepted_snapshot() == nullptr);
    check(sync.last_update_id() == 0);
}

// Establish Live state with one pending bridge event.
void initialize_live(DepthSynchronizer& sync) {
    check(sync.on_event(make_event(100, 105)) == SyncAction::Buffered);
    check(sync.on_snapshot(make_snapshot(102)) == SyncAction::EnteredLive);
    check(sync.state() == SyncState::Live);
    check(sync.ready_events().size() == 1);
    check(sync.last_update_id() == 105);
}

// Invalid input must clear an already populated input buffer.
void test_invalid_event_clears_existing_buffer() {
    DepthSynchronizer sync;

    check(sync.on_event(make_event(100, 105)) == SyncAction::Buffered);
    check(sync.buffered_count() == 1);

    check(sync.on_event(make_event(110, 100)) ==
          SyncAction::ResyncRequired);

    check_failed_state(sync);
}

// Test cleanup after Live state has published a snapshot and event.
void test_live_failures_clear_all_state() {
    const auto verify_failure = [](std::uint64_t first_id,
                                   std::uint64_t last_id) {
        DepthSynchronizer sync;
        initialize_live(sync);

        check(sync.on_event(make_event(first_id, last_id)) ==
              SyncAction::ResyncRequired);

        check_failed_state(sync);
    };

    verify_failure(110, 100); // Invalid range.
    verify_failure(110, 115); // Gap: expected 106.

    verify_failure(
        106,
        std::numeric_limits<std::uint64_t>::max()
    ); // Rejected maximum ID.
}

// Cover output capacity, not just input capacity.
void test_ready_queue_capacity_exceeded() {
    DepthSynchronizer sync(2);
    initialize_live(sync); // One ready event.

    check(sync.on_event(make_event(106, 110)) ==
          SyncAction::ReadyToApply);
    check(sync.ready_events().size() == 2);

    check(sync.on_event(make_event(111, 115)) ==
          SyncAction::ResyncRequired);

    check_failed_state(sync);
}

// Draining output must preserve sequence tracking.
void test_draining_ready_queue_preserves_sequence() {
    DepthSynchronizer sync(2);
    initialize_live(sync);

    check(sync.on_event(make_event(106, 110)) ==
          SyncAction::ReadyToApply);
    check(sync.ready_events().size() == 2);

    sync.clear_ready_events();

    check(sync.on_event(make_event(111, 115)) ==
          SyncAction::ReadyToApply);
    check(sync.state() == SyncState::Live);
    check(sync.last_update_id() == 115);
    check(sync.ready_events().size() == 1);
}

// A stale event needs no output space and must not trigger overflow.
void test_stale_event_when_ready_queue_full() {
    DepthSynchronizer sync(1);
    initialize_live(sync); // Queue is full.

    check(sync.on_event(make_event(101, 105)) ==
          SyncAction::DiscardedStale);

    check(sync.state() == SyncState::Live);
    check(sync.last_update_id() == 105);
    check(sync.ready_events().size() == 1);
}

// Verify terminal behavior and successful reuse after reset.
void test_terminal_state_and_successful_recovery() {
    DepthSynchronizer sync;
    initialize_live(sync);

    check(sync.on_event(make_event(110, 115)) ==
          SyncAction::ResyncRequired);
    check_failed_state(sync);

    check(sync.on_event(make_event(106, 110)) ==
          SyncAction::ResyncRequired);
    check(sync.on_snapshot(make_snapshot(110)) ==
          SyncAction::ResyncRequired);
    check_failed_state(sync);

    sync.reset();
    initialize_live(sync);

    check(sync.on_event(make_event(106, 110)) ==
          SyncAction::ReadyToApply);
    check(sync.last_update_id() == 110);
}

// Document and test zero-capacity behavior.
void test_zero_capacity_rejects_event() {
    DepthSynchronizer sync(0);

    check(sync.on_event(make_event(100, 105)) ==
          SyncAction::ResyncRequired);

    check_failed_state(sync);
}

void test_buffered_event_exponent_mismatch() {
    // Case A: Bridge event itself has mismatched price exponent (-6 vs -8)
    {
        DepthSynchronizer sync;
        check(sync.on_event(make_event(100, 105, -6, -8)) == SyncAction::Buffered);

        const auto res = sync.on_snapshot(make_snapshot(102, -8, -8));
        check(res == SyncAction::ResyncRequired);
        check_failed_state(sync);
    }

    // Case B: Bridge matches (-8, -8), but second buffered event mismatches (-8, -6)
    {
        DepthSynchronizer sync;
        check(sync.on_event(make_event(100, 105, -8, -8)) == SyncAction::Buffered);
        check(sync.on_event(make_event(106, 110, -8, -6)) == SyncAction::Buffered);

        const auto res = sync.on_snapshot(make_snapshot(102, -8, -8));
        check(res == SyncAction::ResyncRequired);
        check_failed_state(sync);
    }
}

void test_future_bridge_exponent_mismatch() {
    DepthSynchronizer sync;

    check(sync.on_snapshot(make_snapshot(120, -8, -8)) == SyncAction::SnapshotAccepted);

    const auto res = sync.on_event(make_event(121, 125, -8, -4));
    check(res == SyncAction::ResyncRequired);
    check_failed_state(sync);
}

void test_live_event_exponent_mismatch() {
    DepthSynchronizer sync;
    initialize_live(sync);

    const auto res = sync.on_event(make_event(106, 110, -7, -8));
    check(res == SyncAction::ResyncRequired);
    check_failed_state(sync);
}

} // namespace

int main() {
    test_successful_synchronization();
    test_snapshot_too_old();
    test_snapshot_newer_than_buffered_events_and_overlapping_bridge();
    test_gap_during_replay_leaves_output_empty();
    test_no_bridge();
    test_gap_while_waiting_for_bridge();
    test_invalid_event_range();
    test_stale_and_overlapping_events_while_live();
    test_snapshot_received_while_live();
    test_older_snapshot_received_while_waiting_for_bridge();
    test_buffer_capacity_exceeded();
    test_snapshot_overflow_and_reset();

    test_invalid_event_clears_existing_buffer();
    test_live_failures_clear_all_state();
    test_ready_queue_capacity_exceeded();
    test_draining_ready_queue_preserves_sequence();
    test_stale_event_when_ready_queue_full();
    test_terminal_state_and_successful_recovery();
    test_zero_capacity_rejects_event();

    test_buffered_event_exponent_mismatch();
    test_future_bridge_exponent_mismatch();
    test_live_event_exponent_mismatch();
    std::cout << "All Depth Synchronizer tests passed!\n";
    return 0;
}