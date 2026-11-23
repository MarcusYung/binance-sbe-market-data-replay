#include <iostream>

#include "md/market_data/sequence_validator.hpp"
#include "test_utils.hpp"

using md::market_data::SequenceResult;
using md::market_data::SequenceValidator;
using md::test::check;

void test_contiguous_sequence() {
    SequenceValidator v;
    const auto r1 = v.validate(100, 105);
    const auto r2 = v.validate(106, 110);
    const auto r3 = v.validate(111, 120);

    check(r1 == SequenceResult::AcceptedFirst);
    check(r2 == SequenceResult::AcceptedContiguous);
    check(r3 == SequenceResult::AcceptedContiguous);
    check(v.last_update_id() == 120);
}

void test_overlap_sequence() {
    SequenceValidator v;
    const auto r1 = v.validate(100, 110);
    const auto r2 = v.validate(108, 115);

    check(r1 == SequenceResult::AcceptedFirst);
    check(r2 == SequenceResult::AcceptedOverlap);
    check(v.last_update_id() == 115);
}

void test_duplicate_sequence() {
    SequenceValidator v;
    const auto r1 = v.validate(100, 110);
    const auto r2 = v.validate(100, 110);

    check(r1 == SequenceResult::AcceptedFirst);
    check(r2 == SequenceResult::Stale);
    check(v.last_update_id() == 110);
}

void test_stale_sequence() {
    SequenceValidator v;
    const auto r1 = v.validate(100, 110);
    const auto r2 = v.validate(90, 99);

    check(r1 == SequenceResult::AcceptedFirst);
    check(r2 == SequenceResult::Stale);
    check(v.last_update_id() == 110);
}

void test_gap_and_needs_resync() {
    SequenceValidator v;
    const auto r1 = v.validate(100, 110);
    const auto r2 = v.validate(115, 120);
    const auto r3 = v.validate(121, 125);

    check(r1 == SequenceResult::AcceptedFirst);
    check(r2 == SequenceResult::Gap);
    check(v.is_desynchronized());
    check(r3 == SequenceResult::NeedsResync);
}

void test_gap_and_reset() {
    SequenceValidator v;
    const auto r1 = v.validate(100, 110);
    const auto r2 = v.validate(115, 120);

    check(r1 == SequenceResult::AcceptedFirst);
    check(r2 == SequenceResult::Gap);
    check(v.is_desynchronized());

    v.reset();
    check(!v.is_initialized());
    check(!v.is_desynchronized());

    const auto r3 = v.validate(200, 210);
    check(r3 == SequenceResult::AcceptedFirst);
    check(v.last_update_id() == 210);
}

void test_invalid_range() {
    SequenceValidator v;
    const auto r1 = v.validate(120, 110);

    check(r1 == SequenceResult::InvalidRange);
    check(!v.is_initialized());
}

void test_single_id_sequence() {
    SequenceValidator v;
    const auto r1 = v.validate(100, 100);
    const auto r2 = v.validate(101, 101);

    check(r1 == SequenceResult::AcceptedFirst);
    check(r2 == SequenceResult::AcceptedContiguous);
    check(v.last_update_id() == 101);
}

int main() {
    test_contiguous_sequence();
    test_overlap_sequence();
    test_duplicate_sequence();
    test_stale_sequence();
    test_gap_and_needs_resync();
    test_gap_and_reset();
    test_invalid_range();
    test_single_id_sequence();

    std::cout << "All Sequence Validator tests passed!\n";
    return 0;
}