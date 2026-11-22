#include <cstddef>
#include <exception>
#include <utility>   

#include "md/decoder/binance_sbe_depth_snapshot_decoder.hpp"
#include "spot_sbe/MessageHeader.h"
#include "spot_sbe/DepthResponse.h"

namespace md::decoder {

namespace {
    constexpr std::size_t max_snapshot_levels = 5000;
}

bool BinanceDepthSnapshotDecoder::decode(
        std::span<const std::uint8_t> bytes,
        md::market_data::DepthSnapshot& output) const 
{
    
    if(bytes.size() < spot_sbe::MessageHeader::encodedLength()) {
        return false;
    }

    try {
        
        // Generated SBE decoder requires char*, but decoding must not mutate the payload
        auto* buffer_ptr = reinterpret_cast<char*>(const_cast<std::uint8_t*>(bytes.data()));

        spot_sbe::MessageHeader header;
        header.wrap(buffer_ptr, 0, spot_sbe::MessageHeader::sbeSchemaVersion(), bytes.size());

        // Schmea/template validation
        if(header.schemaId() != spot_sbe::DepthResponse::sbeSchemaId()) return false;
        if(header.templateId() != spot_sbe::DepthResponse::sbeTemplateId()) return false;

        md::market_data::DepthSnapshot temp_snapshot;

        spot_sbe::DepthResponse sbe_event;
        sbe_event.wrapForDecode(
            buffer_ptr,
            spot_sbe::MessageHeader::encodedLength(),
            header.blockLength(),
            header.version(),
            bytes.size()
        );

        temp_snapshot.symbol = symbol_;

        const std::int64_t raw_last_update_id = sbe_event.lastUpdateId();
        if (raw_last_update_id <= 0) return false;
        temp_snapshot.last_update_id = static_cast<std::uint64_t>(raw_last_update_id);

        temp_snapshot.price_exponent = sbe_event.priceExponent();
        temp_snapshot.quantity_exponent = sbe_event.qtyExponent();

        // Iterate over Bids
        auto& bids = sbe_event.bids();
        if (bids.count() > max_snapshot_levels) return false;
        temp_snapshot.bids.reserve(bids.count());

        while (bids.hasNext()) {
            bids.next();
            if (bids.qty() < 0) return false;
            temp_snapshot.bids.push_back({bids.price(), bids.qty()});
        }

        // Iterate over Asks
        auto& asks = sbe_event.asks();
        if (asks.count() > max_snapshot_levels) return false;
        temp_snapshot.asks.reserve(asks.count());
        
        while(asks.hasNext()) {
            asks.next();
            if(asks.qty() < 0) return false;
            temp_snapshot.asks.push_back({asks.price(), asks.qty()});
        }

        // Complete Message Size Validation
        std::uint64_t total_decoded = spot_sbe::MessageHeader::encodedLength() + sbe_event.encodedLength();
        if (total_decoded != bytes.size()) return false;

        // If it success, move the temppory object into the output object.
        output = std::move(temp_snapshot);
        return true;
    } catch (const std::exception&) {
        // SBE Bounds Checking caught a truncated frame
        return false;
    }
}

} // namespace md::decoder