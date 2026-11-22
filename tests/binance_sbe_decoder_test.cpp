#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <iostream>
#include <limits>
#include <source_location>
#include <string>

#include "md/decoder/binance_sbe_decoder.hpp"
#include "md/market_data/depth_event.hpp"
#include "md/transport/frame.hpp"
#include "spot_stream/DepthDiffStreamEvent.h"
#include "spot_stream/MessageHeader.h"

using namespace md::decoder;
using namespace md::market_data;
using namespace md::transport;

namespace {

void check(
    bool condition,
    std::source_location location = std::source_location::current()
) {
    if (!condition) {
        std::cerr << "Test failure in " << location.function_name()
                  << " at " << location.file_name()
                  << ':' << location.line() << '\n';
        std::abort();
    }
}

Frame<256> make_diff_frame(
    std::int64_t first_id = 100,
    std::int64_t last_id = 105,
    std::int64_t bid_qty = 150,
    std::int64_t ask_qty = 250,
    const std::string& symbol = "BTCUSDT"
) {
    Frame<256> frame{};
    frame.receive_timestamp_ns = 777;
    frame.frame_type           = FrameType::Binary;

    char* ptr = reinterpret_cast<char*>(frame.payload.data());

    spot_stream::MessageHeader header;
    header.wrap(ptr, 0, spot_stream::MessageHeader::sbeSchemaVersion(), Frame<256>::capacity)
          .blockLength(spot_stream::DepthDiffStreamEvent::sbeBlockLength())
          .templateId(spot_stream::DepthDiffStreamEvent::sbeTemplateId())
          .schemaId(spot_stream::DepthDiffStreamEvent::sbeSchemaId())
          .version(spot_stream::DepthDiffStreamEvent::sbeSchemaVersion());

    spot_stream::DepthDiffStreamEvent event;
    event.wrapForEncode(ptr, header.encodedLength(), Frame<256>::capacity)
         .eventTime(1600000000000)
         .firstBookUpdateId(first_id)
         .lastBookUpdateId(last_id)
         .priceExponent(-8)
         .qtyExponent(-8);

    auto bids = event.bidsCount(1);
    bids.next().price(6500000000000).qty(bid_qty);

    auto asks = event.asksCount(1);
    asks.next().price(6500100000000).qty(ask_qty);

    event.putSymbol(symbol);

    frame.payload_size = static_cast<std::uint32_t>(
        header.encodedLength() + event.encodedLength()
    );
    return frame;
}

DepthEvent<16> make_sentinel_event() {
    DepthEvent<16> event{};
    event.receive_timestamp_ns = 999;
    event.first_update_id      = 123;
    event.last_update_id       = 456;
    event.bid_count            = 7;
    return event;
}

void verify_sentinel_unchanged(const DepthEvent<16>& event) {
    check(event.receive_timestamp_ns == 999);
    check(event.first_update_id == 123);
    check(event.last_update_id == 456);
    check(event.bid_count == 7);
}

void test_valid_stream_decode_and_boundaries() {
    BinanceSbeDecoder decoder("BTCUSDT");

    // Standard valid fixture
    {
        auto frame = make_diff_frame(100, 105);
        DepthEvent<16> out{};
        const auto status = decoder.decode(frame, out);

        check(status == DecodeStatus::Success);
        check(out.receive_timestamp_ns == 777);
        check(out.first_update_id == 100);
        check(out.last_update_id == 105);
        check(out.price_exponent == -8);
        check(out.quantity_exponent == -8);
        check(out.bid_count == 1);
        check(out.ask_count == 1);
        check(out.updates[0].price == 6500000000000);
        check(out.updates[0].qty == 150);
        check(out.updates[1].price == 6500100000000);
        check(out.updates[1].qty == 250);
    }

    // Valid nonnegative boundary: 0 and INT64_MAX
    {
        const auto max_i64 = std::numeric_limits<std::int64_t>::max();
        auto frame = make_diff_frame(0, max_i64);
        DepthEvent<16> out{};
        const auto status = decoder.decode(frame, out);

        check(status == DecodeStatus::Success);
        check(out.first_update_id == 0);
        check(out.last_update_id == static_cast<std::uint64_t>(max_i64));
    }
}

void test_frame_too_large_and_too_small() {
    BinanceSbeDecoder decoder("BTCUSDT");
    auto event = make_sentinel_event();

    // Non-binary frame
    Frame<256> text_frame{};
    text_frame.frame_type   = FrameType::Text;
    text_frame.payload_size = 0;
    const auto text_status = decoder.decode(text_frame, event);
    check(text_status == DecodeStatus::NotBinary);
    verify_sentinel_unchanged(event);

    // Oversized payload_size (> FrameCapacity)
    Frame<256> oversized_frame = make_diff_frame();
    oversized_frame.payload_size = 257;
    const auto large_status = decoder.decode(oversized_frame, event);
    check(large_status == DecodeStatus::FrameTooLarge);
    verify_sentinel_unchanged(event);

    // Undersized payload_size (< MessageHeader)
    Frame<256> small_frame{};
    small_frame.frame_type   = FrameType::Binary;
    small_frame.payload_size = 1;
    const auto small_status = decoder.decode(small_frame, event);
    check(small_status == DecodeStatus::FrameTooSmall);
    verify_sentinel_unchanged(event);
}

void test_negative_update_ids_and_quantities() {
    BinanceSbeDecoder decoder("BTCUSDT");
    auto event = make_sentinel_event();

    // Negative first_update_id (-1 and -2)
    for (std::int64_t bad_first : {-1, -2}) {
        auto frame = make_diff_frame(bad_first, 105);
        const auto status = decoder.decode(frame, event);
        check(status == DecodeStatus::MalformedMessage);
        verify_sentinel_unchanged(event);
    }

    // Negative last_update_id (-1 and -2)
    for (std::int64_t bad_last : {-1, -2}) {
        auto frame = make_diff_frame(100, bad_last);
        const auto status = decoder.decode(frame, event);
        check(status == DecodeStatus::MalformedMessage);
        verify_sentinel_unchanged(event);
    }

    // Negative bid quantity
    {
        auto frame = make_diff_frame(100, 105, -10, 250);
        const auto status = decoder.decode(frame, event);
        check(status == DecodeStatus::MalformedMessage);
        verify_sentinel_unchanged(event);
    }

    // Negative ask quantity
    {
        auto frame = make_diff_frame(100, 105, 150, -10);
        const auto status = decoder.decode(frame, event);
        check(status == DecodeStatus::MalformedMessage);
        verify_sentinel_unchanged(event);
    }

    // Wrong symbol
    {
        auto frame = make_diff_frame(100, 105, 150, 250, "ETHUSDT");
        const auto status = decoder.decode(frame, event);
        check(status == DecodeStatus::WrongSymbol);
        verify_sentinel_unchanged(event);
    }
}

} // namespace

int main() {
    test_valid_stream_decode_and_boundaries();
    test_frame_too_large_and_too_small();
    test_negative_update_ids_and_quantities();

    std::cout << "All Binance SBE stream decoder tests passed!\n";
    return 0;
}