#pragma once

#include <cstddef>
#include <cstdint>
#include <deque>
#include <optional>
#include <vector>

#include "md/market_data/depth_event.hpp"
#include "md/market_data/depth_snapshot.hpp"
#include "md/market_data/sequence_validator.hpp"

namespace md::market_data {

/*
   Lifecycle state of the order book depth synchronizer:

     Buffering               - Initial state; accumulating incoming WebSocket diff events
                               in memory before a snapshot arrives.
     AwaitingSnapshot        - Previous snapshot was older than the earliest buffered event;
                               continuing to buffer while waiting for a newer snapshot.
     ReplayingBufferedEvents - Snapshot accepted; either replaying buffered events or waiting
                               for a live diff event that bridges snapshot.last_update_id + 1.
     Live                    - Synchronized with the exchange stream; validating contiguous
                               diff events in real time.
     ResyncRequired          - Unrecoverable sequence gap, exponent mismatch, queue overflow,
                               or invalid data detected; requires reset() and a new snapshot.
 */
enum class SyncState {
    Buffering,
    AwaitingSnapshot,
    ReplayingBufferedEvents,
    Live,
    ResyncRequired
};

/*
    Decision reported by DepthSynchronizer after processing an event or snapshot:
 
    Buffered         - Event was stored in the internal buffer while waiting for a snapshot.
    DiscardedStale   - Event or snapshot was older than the synchronization point and ignored.
    SnapshotAccepted - Snapshot was installed, but all buffered events were older; waiting
                       for a future live event to bridge snapshot.last_update_id + 1.
    SnapshotIgnored  - Snapshot was ignored because the synchronizer is already Live or holds
                       a newer accepted snapshot.
    BridgeFound      - Live event bridged a previously accepted snapshot; state is now Live.
    ReadyToApply     - Live event is contiguous with the current state and queued in ready_events().
    EnteredLive      - Snapshot bridged buffered events and replayed cleanly; state is now Live.
    ResyncRequired   - Synchronization failed; caller must clear book state and resynchronize.
*/
enum class SyncAction {
    Buffered,
    DiscardedStale,
    SnapshotAccepted,
    SnapshotIgnored,
    BridgeFound,
    ReadyToApply,
    EnteredLive,
    ResyncRequired
};

class DepthSynchronizer {
public:
    using Event = DepthEvent<256>;
    static constexpr std::size_t default_max_queue_size = 4096;

    explicit DepthSynchronizer(std::size_t max_queue_size = default_max_queue_size)
        : max_queue_size_(max_queue_size) {}

    // Processes a decoded WebSocket depth diff event
    SyncAction on_event(const Event& event);

    // Processes a decoded REST depth snapshot
    SyncAction on_snapshot(DepthSnapshot snapshot);

    // Resets synchronizer back to initial Buffering state
    void reset();

    [[nodiscard]] SyncState state() const noexcept { return state_; }
    [[nodiscard]] std::size_t buffered_count() const noexcept { return buffer_.size(); }
    [[nodiscard]] std::uint64_t last_update_id() const noexcept { return last_update_id_; }

    [[nodiscard]] const DepthSnapshot* accepted_snapshot() const noexcept {
        return snapshot_ ? &(*snapshot_) : nullptr;
    }

    // Allows caller/tests to inspect events that were validated and approved to apply
    [[nodiscard]] const std::vector<Event>& ready_events() const noexcept { return ready_events_; }
    
    void clear_ready_events() noexcept { ready_events_.clear(); }

private:
    void enter_resync_required() noexcept;

    std::size_t max_queue_size_  = default_max_queue_size;
    SyncState state_             = SyncState::Buffering;

    std::deque<Event> buffer_;
    std::vector<Event> ready_events_;
    std::optional<DepthSnapshot> snapshot_;
    SequenceValidator validator_;
    std::uint64_t last_update_id_ = 0;

    // Check if the unit scale is matched
    [[nodiscard]] static bool exponents_match(
        const Event& event,
        const DepthSnapshot& snapshot
    ) noexcept {
        return event.price_exponent == snapshot.price_exponent &&
               event.quantity_exponent == snapshot.quantity_exponent;
    }
};

} // namespace md::market_data