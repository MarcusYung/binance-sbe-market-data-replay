#include <limits>
#include <utility>

#include "md/market_data/depth_synchronizer.hpp"

namespace md::market_data {

void DepthSynchronizer::enter_resync_required() noexcept {
    state_ = SyncState::ResyncRequired;
    buffer_.clear();
    ready_events_.clear();
    snapshot_.reset();
    validator_.reset();
    last_update_id_ = 0;
}

SyncAction DepthSynchronizer::on_event(const Event& event) {
    try{
        if(state_ == SyncState::ResyncRequired) {
            return SyncAction::ResyncRequired;
        }

        if (!event.valid_counts() ||
            event.first_update_id > event.last_update_id ||
            event.last_update_id ==
                std::numeric_limits<std::uint64_t>::max()) {

            enter_resync_required();
            return SyncAction::ResyncRequired;
        }

        if(state_ == SyncState::Buffering || state_ == SyncState::AwaitingSnapshot) {
            if (buffer_.size() >= max_queue_size_) {
                enter_resync_required();
                return SyncAction::ResyncRequired;
            }
            buffer_.push_back(event);
            return SyncAction::Buffered;
        }

        // Snapshot was newer than all buffered events; waiting for a live event to bridge
        if (state_ == SyncState::ReplayingBufferedEvents) {
            const std::uint64_t target_id = snapshot_->last_update_id + 1;

            if (event.last_update_id <= snapshot_->last_update_id) {
                return SyncAction::DiscardedStale;
            }

            if (event.first_update_id > target_id) {
                enter_resync_required();
                return SyncAction::ResyncRequired;
            }


            if (ready_events_.size() >= max_queue_size_) {
                enter_resync_required();
                return SyncAction::ResyncRequired;
            }

            if (!exponents_match(event, *snapshot_)){
                enter_resync_required();
                return SyncAction::ResyncRequired;
            }

            validator_.reset();
            const SequenceResult seq_res = validator_.validate(
                event.first_update_id,
                event.last_update_id
            );

            if (seq_res != SequenceResult::AcceptedFirst) {
                enter_resync_required();
                return SyncAction::ResyncRequired;
            }

            ready_events_.push_back(event);

            last_update_id_ = event.last_update_id;
            state_ = SyncState::Live;
            return SyncAction::BridgeFound;
        }

        // Handle Live state
        const SequenceResult seq_res = validator_.validate(
            event.first_update_id,
            event.last_update_id
        );

        switch (seq_res) {
            case SequenceResult::AcceptedContiguous:
            case SequenceResult::AcceptedOverlap:
                if (!exponents_match(event, *snapshot_) || ready_events_.size() >= max_queue_size_) {
                    enter_resync_required();
                    return SyncAction::ResyncRequired;
                }
                last_update_id_ = validator_.last_update_id();
                ready_events_.push_back(event);
                return SyncAction::ReadyToApply;

            case SequenceResult::Stale:
                return SyncAction::DiscardedStale;

            default:
                enter_resync_required();
                return SyncAction::ResyncRequired;
        }
    } catch (...) {
        enter_resync_required();
        throw;
    }
}

SyncAction DepthSynchronizer::on_snapshot(DepthSnapshot snapshot) {
    try{
        if (state_ == SyncState::ResyncRequired) {
            return SyncAction::ResyncRequired;
        }
        
        if (state_ == SyncState::Live) {
            return SyncAction::SnapshotIgnored;
        }

        // Validate the range of snapshot
        if(!snapshot.valid() || snapshot.last_update_id == std::numeric_limits<std::uint64_t>::max()) {
            enter_resync_required();
            return SyncAction::ResyncRequired;
        }

        // Ignore older or duplicate delayed snapshots when already waiting for a bridge.
        if (state_ == SyncState::ReplayingBufferedEvents && 
            snapshot_.has_value() && 
            snapshot.last_update_id <= snapshot_->last_update_id) {
            return SyncAction::SnapshotIgnored;
        }

        // Check if Snapshot data is old
        if (!buffer_.empty() && snapshot.last_update_id + 1 < buffer_.front().first_update_id) {
            state_ = SyncState::AwaitingSnapshot;
            return SyncAction::DiscardedStale;
        }

        // Discard events already covered by the snapshot.
        while(!buffer_.empty() && buffer_.front().last_update_id <= snapshot.last_update_id) {
            buffer_.pop_front();
        }

        // No bridge is available yet.
        if(buffer_.empty()) {
            snapshot_       = std::move(snapshot);
            last_update_id_ = snapshot_->last_update_id;
            state_          = SyncState::ReplayingBufferedEvents;
            return SyncAction::SnapshotAccepted;
        }

        const std::uint64_t target_id = snapshot.last_update_id + 1;
        if (buffer_.front().first_update_id > target_id) {
            enter_resync_required();
            return SyncAction::ResyncRequired;
        }

        // Validate replay using temporary state.
        SequenceValidator temp_validator;
        std::vector<Event> temp_ready;
        temp_ready.reserve(buffer_.size());

        Event bridge = buffer_.front();
        buffer_.pop_front();

        if(!exponents_match(bridge, snapshot)){
            enter_resync_required();
            return SyncAction::ResyncRequired;
        }

        if (temp_validator.validate(bridge.first_update_id, bridge.last_update_id) != 
            SequenceResult::AcceptedFirst) {
            enter_resync_required();
            return SyncAction::ResyncRequired;
        }
        temp_ready.push_back(bridge);

        while (!buffer_.empty()) {
            const Event next_event = buffer_.front();
            buffer_.pop_front();

            const SequenceResult seq_res = temp_validator.validate(
                next_event.first_update_id,
                next_event.last_update_id
            );

            if (seq_res == SequenceResult::AcceptedContiguous ||
                seq_res == SequenceResult::AcceptedOverlap) {
                if (!exponents_match(next_event, snapshot) || temp_ready.size() >= max_queue_size_) {
                    enter_resync_required();
                    return SyncAction::ResyncRequired;
                }
                temp_ready.push_back(next_event);
            } else if (seq_res != SequenceResult::Stale) {
                enter_resync_required();
                return SyncAction::ResyncRequired;
            }
        }

        validator_      = temp_validator;
        ready_events_   = std::move(temp_ready);
        snapshot_       = std::move(snapshot);
        last_update_id_ = validator_.last_update_id();
        state_          = SyncState::Live;
        return SyncAction::EnteredLive;
    } catch (...) {
        enter_resync_required();
        throw;
    }
}

void DepthSynchronizer::reset() {
    state_ = SyncState::Buffering;
    buffer_.clear();
    ready_events_.clear();
    snapshot_.reset();
    validator_.reset();
    last_update_id_ = 0;
}


} // namespace md::market_data