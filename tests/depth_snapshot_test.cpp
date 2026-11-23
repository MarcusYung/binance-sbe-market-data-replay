#include <cstdint>
#include <iostream>

#include "md/market_data/depth_snapshot.hpp"
#include "test_utils.hpp"

using md::test::check;

int main() {
    md::market_data::DepthSnapshot snapshot;

    check(snapshot.empty());
    check(!snapshot.valid());

    snapshot.symbol         = "BTCUSDT";
    snapshot.last_update_id = 1000;

    check(snapshot.valid());
    check(snapshot.last_update_id == 1000);

    std::cout << "All Depth Snapshot model tests passed!\n";
    return 0;
}