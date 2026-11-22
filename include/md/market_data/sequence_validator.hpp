
/*
    This validator is to check whether the decoded depth event logcially follow the events already accepted?

    Gap example:
        Event 1: 100–105
        Event 2: 108–112
        Missing: 106, 107
*/
#pragma once

#include <cstdint>

namespace md::market_data {

/*
   Status of an incoming depth event's [first_id, last_id] update range
   relative to the previously accepted update ID:

     AcceptedFirst      - First valid event used to initialize sequence tracking.
     AcceptedContiguous - Event starts immediately at last_accepted_id + 1.
     AcceptedOverlap    - Event overlaps last_accepted_id and advances to a newer last_id.
     Stale              - Event ends at or before last_accepted_id and should be ignored.
     Gap                - Event starts after last_accepted_id + 1; missing updates detected.
     InvalidRange       - Malformed event where first_id > last_id.
     NeedsResync        - Validator is already desynchronized and requires reset().
 */
enum class SequenceResult {
    AcceptedFirst,
    AcceptedContiguous,
    AcceptedOverlap,
    Stale,
    Gap,
    InvalidRange,
    NeedsResync
};

class SequenceValidator {

public:
    SequenceValidator() = default;

    [[nodiscard]] SequenceResult validate(std::uint64_t first_id, std::uint64_t last_id) noexcept {

        if (first_id > last_id){
            return SequenceResult::InvalidRange;
        }

        if (desynchronized_) {
            return SequenceResult::NeedsResync;
        }

        if (!initialized_) {
            initialized_      = true;
            last_accepted_id_ = last_id;
            return SequenceResult::AcceptedFirst;
        }

        if (last_id <= last_accepted_id_) { return SequenceResult::Stale; }

        const std::uint64_t expected_next = last_accepted_id_ + 1;

        if (first_id > expected_next) {
            desynchronized_ = true;
            return SequenceResult::Gap;
        }

        last_accepted_id_ = last_id;

        if (first_id == expected_next) {
            return SequenceResult::AcceptedContiguous;
        }

        return SequenceResult::AcceptedOverlap;
    }

    void reset() noexcept {
        initialized_        = false;
        desynchronized_     = false;
        last_accepted_id_   = 0;
    }

    bool is_initialized() const noexcept { return initialized_; }
    bool is_desynchronized() const noexcept { return desynchronized_; }
    std::uint64_t last_update_id() const noexcept { return last_accepted_id_; }

private:
    bool initialized_      = false;
    bool desynchronized_  = false;
    std::uint64_t last_accepted_id_ = 0;
};

constexpr const char* to_string(SequenceResult result) {
    switch (result) {
        case SequenceResult::AcceptedFirst:      return "AcceptedFirst";
        case SequenceResult::AcceptedContiguous: return "AcceptedContiguous";
        case SequenceResult::AcceptedOverlap:    return "AcceptedOverlap";
        case SequenceResult::Stale:              return "Stale";
        case SequenceResult::Gap:                return "Gap";
        case SequenceResult::InvalidRange:       return "InvalidRange";
        case SequenceResult::NeedsResync:        return "NeedsResync";
        default:                                 return "Unknown";
    }
}

} // namespace md::market_data