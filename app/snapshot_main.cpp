#include <iostream>
#include <cstdlib>

#include "md/network/binance_sbe_depth_snapshot_client.hpp"
#include "md/decoder/binance_sbe_depth_snapshot_decoder.hpp"

using namespace md::network;
using namespace md::decoder;
using namespace md::market_data;

int main() {
    try{
        // Cilent for REST API host: api.binance.com
        BinanceDepthSnapshotClient client("api.binance.com", "443");

        std::string symbol = "BTCUSDT";

        std::cout << "Fetchiung snapshot for "<< symbol <<'\n';

        // Fetch the Raw Response (Limit = 100)
        RawSnapshotResponse response = client.fetch("BTCUSDT", 100);

        // Check Network Status
        if (response.status != SnapshotFetchStatus::Success) {
            std::cerr << "Network Fetch Failed! Status Code: " << static_cast<int>(response.status) << '\n';
            return EXIT_FAILURE;
        }

        // Decode the Payload
        BinanceDepthSnapshotDecoder decoder(symbol);
        DepthSnapshot snapshot;

        if (!decoder.decode(response.payload, snapshot)) {
            std::cerr << "Failed to decode the SBE Snapshot!\n";
            return EXIT_FAILURE;
        }

        // Brief Summary
        std::cout << "\n--- SNAPSHOT SUCCESS ---\n";
        std::cout << "Symbol:         " << snapshot.symbol << '\n';
        std::cout << "Last update ID: " << snapshot.last_update_id << '\n';
        std::cout << "Bid levels:     " << snapshot.bids.size() << '\n';
        std::cout << "Ask levels:     " << snapshot.asks.size() << '\n';

        if (!snapshot.bids.empty()) {
            std::cout << "Best bid:       price=" << snapshot.bids[0].price 
                      << ", qty=" << snapshot.bids[0].qty << '\n';
        }
        if (!snapshot.asks.empty()) {
            std::cout << "Best ask:       price=" << snapshot.asks[0].price 
                      << ", qty=" << snapshot.asks[0].qty << '\n';
        }

    } catch (const std::exception& e) {
        std::cerr << "Exception: " << e.what() << '\n';
        return EXIT_FAILURE;
    }

    return EXIT_SUCCESS;
}