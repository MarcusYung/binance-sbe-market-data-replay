#include <cassert>
#include <iostream>
#include "md/market_data/sequence_validator.hpp"

using md::market_data::SequenceValidator;
using md::market_data::SequenceResult;

// test accepted contiguous case
void test_scenario_a() {
    SequenceValidator v;
    assert(v.validate(100, 105) == SequenceResult::AcceptedFirst);
    assert(v.validate(106, 110) == SequenceResult::AcceptedContiguous);
    assert(v.validate(111, 120) == SequenceResult::AcceptedContiguous);
    assert(v.last_update_id() == 120);
}

// test overlap case
void test_scenario_b() {
    SequenceValidator v;
    assert(v.validate(100, 110) == SequenceResult::AcceptedFirst);
    // overlap
    assert(v.validate(108, 115) == SequenceResult::AcceptedOverlap);
    assert(v.last_update_id() == 115);
}

// test duplicate sequence
void test_scenario_c() {
    SequenceValidator v;
    assert(v.validate(100, 110) == SequenceResult::AcceptedFirst);
    assert(v.validate(100, 110) == SequenceResult::Stale); // Duplicate
    assert(v.last_update_id() == 110); // ID shouldn't change
}

// test Stale
void test_scenario_d() {
    SequenceValidator v;
    assert(v.validate(100, 110) == SequenceResult::AcceptedFirst);
    assert(v.validate(90, 99) == SequenceResult::Stale); // Older event
    assert(v.last_update_id() == 110); // ID shouldn't change
}

// test Gap
void test_scenario_e() {
    SequenceValidator v;
    assert(v.validate(100, 110) == SequenceResult::AcceptedFirst);
    assert(v.validate(115, 120) == SequenceResult::Gap); // Missed 111-114
    assert(v.is_desynchronized() == true);
    assert(v.validate(121, 125) == SequenceResult::NeedsResync); // Must reject after desync
}

// test gap and reset
void test_scenario_f() {
    SequenceValidator v;
    assert(v.validate(100, 110) == SequenceResult::AcceptedFirst);
    assert(v.validate(115, 120) == SequenceResult::Gap);
    assert(v.is_desynchronized() == true);
    
    v.reset();
    assert(v.is_initialized() == false);
    assert(v.is_desynchronized() == false);
    
    assert(v.validate(200, 210) == SequenceResult::AcceptedFirst); // Works again!
    assert(v.last_update_id() == 210);
}

// test invalidRange
void test_scenario_g() {
    SequenceValidator v;
    assert(v.validate(120, 110) == SequenceResult::InvalidRange); // Malformed
    assert(v.is_initialized() == false);
}

// test single id
void test_scenario_h() {
    SequenceValidator v;
    assert(v.validate(100, 100) == SequenceResult::AcceptedFirst); // Single ID
    assert(v.validate(101, 101) == SequenceResult::AcceptedContiguous); // Single ID contiguous
    assert(v.last_update_id() == 101);
}

int main() {
    test_scenario_a();
    test_scenario_b();
    test_scenario_c();
    test_scenario_d();
    test_scenario_e();
    test_scenario_f();
    test_scenario_g();
    test_scenario_h();
    
    std::cout << "All Sequence Validator tests passed!\n";
    return 0;
}