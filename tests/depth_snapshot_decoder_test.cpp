#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <iostream>
#include <limits>
#include <source_location>
#include <vector>

#include "md/decoder/binance_sbe_depth_snapshot_decoder.hpp"
#include "spot_sbe/DepthResponse.h"
#include "spot_sbe/MessageHeader.h"

using namespace md::decoder;
using namespace md::market_data;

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

std::vector<std::uint8_t> create_snapshot(
    std::size_t bid_count = 2,
    std::size_t ask_count = 1,
    bool negative_qty = false,
    std::uint16_t schema_id = spot_sbe::DepthResponse::sbeSchemaId(),
    std::uint16_t template_id = spot_sbe::DepthResponse::sbeTemplateId(),
    std::int64_t last_update_id = 999999999999
) {
    std::vector<std::uint8_t> buffer(64 + (bid_count + ask_count) * 16, 0);
    char* ptr = reinterpret_cast<char*>(buffer.data());

    spot_sbe::MessageHeader header;
    header.wrap(ptr, 0, spot_sbe::MessageHeader::sbeSchemaVersion(), buffer.size())
          .blockLength(spot_sbe::DepthResponse::sbeBlockLength())
          .templateId(template_id)
          .schemaId(schema_id)
          .version(spot_sbe::DepthResponse::sbeSchemaVersion());

    spot_sbe::DepthResponse event;
    event.wrapForEncode(ptr, header.encodedLength(), buffer.size())
         .lastUpdateId(last_update_id)
         .priceExponent(-8)
         .qtyExponent(-8);

    auto bids = event.bidsCount(static_cast<std::uint32_t>(bid_count));
    for (std::size_t i = 0; i < bid_count; ++i) {
        std::int64_t qty = (negative_qty && i == 0) ? -100 : 150000000;
        bids.next()
            .price(6500000000000 - static_cast<std::int64_t>(i) * 100000000)
            .qty(qty);
    }

    auto asks = event.asksCount(static_cast<std::uint32_t>(ask_count));
    for (std::size_t i = 0; i < ask_count; ++i) {
        asks.next()
            .price(6600000000000 + static_cast<std::int64_t>(i) * 100000000)
            .qty(300000000);
    }

    buffer.resize(header.encodedLength() + event.encodedLength());
    return buffer;
}

void test_valid_response_and_boundaries() {
    BinanceDepthSnapshotDecoder decoder("BTCUSDT");

    // Standard valid fixture
    {
        auto buf = create_snapshot();
        DepthSnapshot output;
        const bool ok = decoder.decode(buf, output);

        check(ok);
        check(output.last_update_id == 999999999999);
        check(output.symbol == "BTCUSDT");
        check(output.bids.size() == 2);
        check(output.asks.size() == 1);
        check(output.price_exponent == -8);
        check(output.quantity_exponent == -8);
    }

    // Valid positive boundaries: 1 and INT64_MAX
    for (std::int64_t valid_id : {std::int64_t{1}, std::numeric_limits<std::int64_t>::max()}) {
        auto buf = create_snapshot(1, 1, false,
            spot_sbe::DepthResponse::sbeSchemaId(),
            spot_sbe::DepthResponse::sbeTemplateId(),
            valid_id);
        DepthSnapshot output;
        const bool ok = decoder.decode(buf, output);

        check(ok);
        check(output.last_update_id == static_cast<std::uint64_t>(valid_id));
    }
}

void test_negative_and_zero_snapshot_update_id() {
    BinanceDepthSnapshotDecoder decoder("BTCUSDT");

    for (std::int64_t bad_id : {std::int64_t{0}, std::int64_t{-1}, std::int64_t{-2}}) {
        DepthSnapshot sentinel;
        sentinel.symbol         = "ETHUSDT";
        sentinel.last_update_id = 77;

        auto buf = create_snapshot(1, 1, false,
            spot_sbe::DepthResponse::sbeSchemaId(),
            spot_sbe::DepthResponse::sbeTemplateId(),
            bad_id);

        const bool ok = decoder.decode(buf, sentinel);
        check(!ok);
        check(sentinel.symbol == "ETHUSDT");
        check(sentinel.last_update_id == 77);
    }
}

void test_empty_and_truncated_responses() {
    BinanceDepthSnapshotDecoder decoder("BTCUSDT");
    DepthSnapshot output;

    // Empty input
    std::vector<std::uint8_t> empty_buf;
    const bool ok_empty = decoder.decode(empty_buf, output);
    check(!ok_empty);

    // Header-only input
    auto header_only = create_snapshot();
    header_only.resize(spot_sbe::MessageHeader::encodedLength());
    const bool ok_header = decoder.decode(header_only, output);
    check(!ok_header);

    // Truncated bid group
    auto trunc_bids = create_snapshot(2, 1);
    trunc_bids.resize(30);
    const bool ok_bids = decoder.decode(trunc_bids, output);
    check(!ok_bids);

    // Truncated ask group
    auto trunc_asks = create_snapshot(2, 1);
    trunc_asks.resize(65);
    const bool ok_asks = decoder.decode(trunc_asks, output);
    check(!ok_asks);
}

void test_schema_template_qty_and_bounds_failures() {
    BinanceDepthSnapshotDecoder decoder("BTCUSDT");
    DepthSnapshot output;

    // Wrong schema ID
    const auto wrong_schema = create_snapshot(2, 1, false, 999, spot_sbe::DepthResponse::sbeTemplateId());
    const bool ok_schema = decoder.decode(wrong_schema, output);
    check(!ok_schema);

    // Wrong template ID
    const auto wrong_template = create_snapshot(2, 1, false, spot_sbe::DepthResponse::sbeSchemaId(), 9999);
    const bool ok_template = decoder.decode(wrong_template, output);
    check(!ok_template);

    // Negative quantity
    const auto neg_qty = create_snapshot(2, 1, true);
    const bool ok_neg = decoder.decode(neg_qty, output);
    check(!ok_neg);

    // Excessive bid count (> 5000)
    const auto many_bids = create_snapshot(5001, 1);
    const bool ok_many_bids = decoder.decode(many_bids, output);
    check(!ok_many_bids);

    // Excessive ask count (> 5000)
    const auto many_asks = create_snapshot(2, 5001);
    const bool ok_many_asks = decoder.decode(many_asks, output);
    check(!ok_many_asks);

    // Extra trailing byte
    auto trailing = create_snapshot();
    trailing.push_back(0x00);
    const bool ok_trailing = decoder.decode(trailing, output);
    check(!ok_trailing);
}

void test_output_unchanged_after_failure() {
    BinanceDepthSnapshotDecoder decoder("BTCUSDT");

    DepthSnapshot original;
    original.symbol            = "ETHUSDT";
    original.last_update_id    = 42;
    original.price_exponent    = -4;
    original.quantity_exponent = -2;
    original.bids.push_back({1000, 50});
    original.asks.push_back({1005, 60});

    const auto bad_bytes = create_snapshot(2, 1, true);
    const bool result = decoder.decode(bad_bytes, original);

    check(!result);
    check(original.symbol == "ETHUSDT");
    check(original.last_update_id == 42);
    check(original.price_exponent == -4);
    check(original.quantity_exponent == -2);
    check(original.bids.size() == 1);
    check(original.bids[0].price == 1000);
    check(original.asks.size() == 1);
    check(original.asks[0].price == 1005);
}

} // namespace

int main() {
    test_valid_response_and_boundaries();
    test_negative_and_zero_snapshot_update_id();
    test_empty_and_truncated_responses();
    test_schema_template_qty_and_bounds_failures();
    test_output_unchanged_after_failure();

    std::cout << "All Depth Snapshot Decoder tests passed!\n";
    return 0;
}