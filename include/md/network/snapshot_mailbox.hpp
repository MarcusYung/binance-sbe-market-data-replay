#pragma once

#include <mutex>
#include <optional>
#include <utility>

#include "md/market_data/depth_snapshot.hpp"
#include "md/network/binance_sbe_depth_snapshot_client.hpp"

namespace md::network {

struct SnapshotResult {
    SnapshotFetchStatus status = SnapshotFetchStatus::Success;
    md::market_data::DepthSnapshot snapshot{};

    [[nodiscard]] bool success() const noexcept {
        return status == SnapshotFetchStatus::Success && snapshot.valid();
    }
};

class SnapshotMailbox {

public:
    SnapshotMailbox() = default;

    SnapshotMailbox(const SnapshotMailbox&) = delete;
    SnapshotMailbox& operator=(const SnapshotMailbox&) = delete;

    // Called by the Snapshot Worker thread to store the result
    void publish(SnapshotResult result) {
        std::lock_guard<std::mutex> lock(mutex_);
        slot_ = std::move(result);
    }

    // Called by the Consumer thread to poll for a completed snapshot
    [[nodiscard]] std::optional<SnapshotResult> try_take() {
        std::lock_guard<std::mutex> lock(mutex_);
        return std::exchange(slot_, std::nullopt);
    }

private:
    std::mutex mutex_;
    std::optional<SnapshotResult> slot_;

};

} // md::network