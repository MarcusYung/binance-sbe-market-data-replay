#include <iostream>
#include <cstdlib>
#include <cstdint>

#include "md/recording/frame_reader.hpp"
#include "md/decoder/binance_sbe_decoder.hpp"
#include "md/market_data/sequence_validator.hpp"

using WsFrame = md::transport::Frame<16384>;
using DepthEvent = md::market_data::DepthEvent<256>;

using md::market_data::SequenceResult;

int main() {

    try {
        md::recording::FrameReader reader("market_data.dat");
        md::decoder::BinanceSbeDecoder decoder("BTCUSDT");
        md::market_data::SequenceValidator validator;

        WsFrame frame;
        int frame_count = 0;
        std::uint64_t accepted_events = 0;

        // Loop until next() returns false (Clean EOF)
        while (reader.next(frame)) {
            frame_count++;
            DepthEvent depth_event;

            const auto status = decoder.decode(frame, depth_event);
            if (status != md::decoder::DecodeStatus::Success) {
                std::cerr << "Frame " << frame_count << " failed to decode: "
                          << md::decoder::to_string(status) << '\n';
                return EXIT_FAILURE;
            }

            auto seq_status = validator.validate(
                depth_event.first_update_id,
                depth_event.last_update_id
            );
            bool should_apply = false;

            switch (seq_status) {
                case SequenceResult::AcceptedFirst:
                case SequenceResult::AcceptedContiguous:
                case SequenceResult::AcceptedOverlap:
                    should_apply = true;
                    break;

                case SequenceResult::Stale:
                    std::cerr << "Frame " << frame_count << " is Stale. Skipped.\n";
                    break;

                case SequenceResult::InvalidRange:
                    std::cerr << "Frame " << frame_count << " has an invalid update range! Replay halted.\n";
                    return EXIT_FAILURE;

                case SequenceResult::Gap:
                case SequenceResult::NeedsResync:
                    std::cerr << "Frame " << frame_count << " caused a Sequence Gap! Replay halted.\n";
                    return EXIT_FAILURE;
            }

           if (should_apply) {
                accepted_events++;
                std::cout  << "Replayed Frame " << frame_count << " (" 
                           << md::market_data::to_string(seq_status) << "): "
                           << depth_event.bid_count << " bids, "
                           << depth_event.ask_count << " asks.\n";
           }
        }

        if (accepted_events == 0) {
            std::cerr << "Error! empty accepted events\n";
            return EXIT_FAILURE;
        }

        std::cout << "Successfully replayed " << frame_count << " frames ("
                  << accepted_events << " accepted events) from disk!\n";
        std::cout << "Sequence remained continuous.\n";
        std::cout << "Last update ID: " << validator.last_update_id() << "\n";

    } catch (const std::exception& e) {
        std::cerr << "Replay error: " << e.what() << '\n';
        return EXIT_FAILURE;
    }

    return EXIT_SUCCESS;
}