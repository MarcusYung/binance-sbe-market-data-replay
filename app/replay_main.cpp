#include <iostream>
#include <cstdlib>

#include "md/recording/frame_reader.hpp"
#include "md/decoder/binance_sbe_decoder.hpp"
#include "md/market_data/sequence_validator.hpp"

using WsFrame = md::transport::Frame<4096>;
using DepthEvent = md::market_data::DepthEvent<256>;

using md::market_data::SequenceResult;

int main() {

    try {
        md::recording::FrameReader reader("market_data.dat");
        md::decoder::BinanceSbeDecoder decoder("BTCUSDT");
        md::market_data::SequenceValidator validator;

        WsFrame frame;
        int frame_count = 0;


        // Loop until next() returns false (Clean EOF)
        while (reader.next(frame)) {
            frame_count++;
            DepthEvent depth_event;

            auto status = decoder.decode(frame, depth_event);

            if (status != md::decoder::DecodeStatus::Success) {
                std::cerr << "Frame " << frame_count << " failed to decode.\n";
                continue;
            }

            auto seq_status = validator.validate(depth_event.first_update_id, depth_event.last_update_id);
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
                    std::cerr << "InvalidRange Sequence" << '\n';
                    break;
                case md::market_data::SequenceResult::Gap:
                case md::market_data::SequenceResult::NeedsResync:
                    std::cerr << "Frame " << frame_count << " caused a Sequence Gap! Replay halted.\n";
                    return EXIT_FAILURE;

            }

           if (should_apply) {
                std::cout  << "Replayed Frame " << frame_count << " (" 
                           << md::market_data::to_string(seq_status) << "): "
                           << depth_event.bid_count << " bids, "
                           << depth_event.ask_count << " asks.\n";
           }
        }

        std::cout << "Successfully replayed " << frame_count << " frames from disk!\n";
        std::cout << "Sequence remained continuous.\n";
        std::cout << "Last update ID: " << validator.last_update_id() << "\n";

    } catch (const std::exception& e) {
        std::cerr << "Replay error: " << e.what() << '\n';
        return EXIT_FAILURE;
    }

    return EXIT_SUCCESS;
}