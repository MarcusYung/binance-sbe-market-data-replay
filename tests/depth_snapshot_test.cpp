#include <cassert>
#include <cstdint>

#include "md/market_data/depth_snapshot.hpp"

int main() {
    md::market_data::DepthSnapshot snapshot;

    assert(snapshot.empty());
    assert(!snapshot.valid());

    snapshot.symbol = "BTCUSDT";
    snapshot.last_update_id = 1000;

    assert(snapshot.valid());
    assert(snapshot.last_update_id == 1000);

    return 0;
}