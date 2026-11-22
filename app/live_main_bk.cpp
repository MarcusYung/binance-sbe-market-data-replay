#include <iostream>
#include <cstdlib>
#include <string>
#include <thread>
#include <atomic>
#include <cstdint>
#include "spot_stream/MessageHeader.h"
#include "spot_stream/DepthDiffStreamEvent.h"

#include "md/market_data/depth_event.hpp"
#include "network/binance_sbe_websocket.hpp"
#include "md/transport/spsc_ring_buffer.hpp"

int main() {

	using WsFrame = md::transport::Frame<4096>;
	using WsQueue = md::transport::SPSCRingBuffer<WsFrame, 256>;
    std::atomic<bool> producer_done{false};

    WsQueue queue;

    const char* raw_api = std::getenv("BINANCE_API_KEY");

    if(raw_api == nullptr || raw_api[0] == '\0') {
		std::cerr << "Error: BINANCE_API_KEY is missing or empty. \n";
		return EXIT_FAILURE;
	}
    
    std::string api_key = raw_api;

    md::network::BinanceSbeWebSocket client("stream-sbe.binance.com", "443", "/ws/btcusdt@depth", api_key);
    client.connect();

    auto consumer_task = [&queue, &producer_done] {
        int consumed_count = 0;

        while(true) {
            bool success = queue.try_consume([&consumed_count](WsFrame& frame) {
                consumed_count++;
                if (frame.frame_type != md::transport::FrameType::Binary){
                    return;
                }

                if (frame.payload_size < spot_stream::MessageHeader::encodedLength()) {
                    std::cerr << "Frame too small for header!\n";
                    return;
                }

                char* buffer_ptr = reinterpret_cast<char*>(frame.payload.data());

                spot_stream::MessageHeader header;

                // wrap it around the payload
                header.wrap(
                    buffer_ptr, 
                    0,          // offset = 0 (header is at the very beginning)
                    spot_stream::MessageHeader::sbeSchemaVersion(),
                    frame.payload_size  // bufferLength
                );

                // use DepthDiffStreamEvent as it is the specific message Binance sends for btcusdt@depth
                if (header.schemaId() != spot_stream::DepthDiffStreamEvent::sbeSchemaId() ||
                    header.templateId() != spot_stream::DepthDiffStreamEvent::sbeTemplateId()) {
                    std::cerr << "Warning: Unknown message schema/template received!\n";
                    return;
                }

                // event decoder
                spot_stream::DepthDiffStreamEvent sbe_event;

                sbe_event.wrapForDecode(
                    buffer_ptr,
                    spot_stream::MessageHeader::encodedLength(),  // Offset: 8 to skip the header
                    header.blockLength(),                       
                    header.version(),
                    frame.payload_size
                );

                md::market_data::DepthEvent<256> depth_event;

                depth_event.receive_timestamp_ns = frame.receive_timestamp_ns;
                depth_event.exchange_event_time  = sbe_event.eventTime();
                depth_event.first_update_id      = sbe_event.firstBookUpdateId();
                depth_event.last_update_id       = sbe_event.lastBookUpdateId();
                depth_event.price_exponent       = sbe_event.priceExponent();
                depth_event.qty_exponent         = sbe_event.qtyExponent();

                auto& bids = sbe_event.bids();
                depth_event.bid_count = bids.count();

                if (depth_event.bid_count > depth_event.max_updates) {
                    std::cerr << "Error: Bid updates exceed capacity!\n";
                    return;
                }

                for (std::uint32_t i = 0; i < depth_event.bid_count; ++i) {
                    bids.next();
                    depth_event.updates[i].price = bids.price();
                    depth_event.updates[i].qty   = bids.qty();
                }

                auto& asks = sbe_event.asks();
                depth_event.ask_count = asks.count();

                if (depth_event.bid_count + depth_event.ask_count > depth_event.max_updates) {
                    std::cerr << "Error: Total updates exceed capacity!\n";
                    return;
                }

                for (std::uint32_t i = 0; i < depth_event.ask_count; ++i) {
                    asks.next(); // Moves pointer forward
                    depth_event.updates[depth_event.bid_count + i].price = asks.price();
                    depth_event.updates[depth_event.bid_count + i].qty = asks.qty();
                }

                std::string symbol = sbe_event.getSymbolAsString();
        
                std::cout << "Frame " << consumed_count << ":\n"
                          << "  Update IDs: " << depth_event.first_update_id << "-" << depth_event.last_update_id << '\n'
                          << "  Bid count: " << depth_event.bid_count << '\n';

                if (depth_event.bid_count > 0) {
                    std::cout << "  First bid: price=" << depth_event.updates[0].price 
                              << ", qty=" << depth_event.updates[0].qty << '\n';
                }

                std::cout << "  Ask count: " << depth_event.ask_count << '\n';

                if (depth_event.ask_count > 0) {
                    // The first ask is located exactly at the bid_count index!
                    std::uint32_t first_ask_idx = depth_event.bid_count;
                    std::cout << "  First ask: price=" << depth_event.updates[first_ask_idx].price 
                              << ", qty=" << depth_event.updates[first_ask_idx].qty << '\n';
                }

                std::cout << "----------------------------------------\n";
            });

            if (success) {
                continue; // Go immediately to the next frame
            }

            // If queue is empty (success == false), check if producer is done
            if (producer_done.load()) {
                break;
            }

            std::this_thread::yield();
        }
    };

    // the consumer thread
    std::thread consumer(consumer_task);

    try {
        for (int i = 1; i <= 5; ++i) {
            bool success = false;
            while (!success) {
                // Capture the 'client' by reference
                success = queue.try_write([&client](WsFrame& frame) {
                    client.read(frame);
                });

                if (!success){
                    std::this_thread::yield();
                }    
            }
        }
    } catch (const std::exception& e) {
        std::cerr << "Stream interrupted: " << e.what() << '\n';
    }

    producer_done.store(true);

    client.close();
    consumer.join();

    if (queue.empty()) {
        std::cout << "Queue is empty\n";
    }
}