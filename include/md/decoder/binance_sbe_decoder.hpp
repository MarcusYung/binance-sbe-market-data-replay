#pragma once

#include <exception>
#include <stdexcept>
#include <string>
#include <utility>

#include "md/transport/frame.hpp"
#include "md/market_data/depth_event.hpp"
#include "spot_stream/MessageHeader.h"
#include "spot_stream/DepthDiffStreamEvent.h"

namespace md::decoder{

enum class DecodeStatus {
    Success,
    NotBinary,
    FrameTooSmall,
    WrongSchema,
    WrongTemplate,
    TooManyUpdates,
    WrongSymbol,
    IncompleteMessage,
    MalformedMessage,
    FrameTooLarge
};

// Helper function to print decode status
constexpr const char* to_string(DecodeStatus status) {
    switch (status) {
        case DecodeStatus::Success:           return "Success";
        case DecodeStatus::NotBinary:         return "NotBinary";
        case DecodeStatus::FrameTooSmall:     return "FrameTooSmall";
        case DecodeStatus::WrongSchema:       return "WrongSchema";
        case DecodeStatus::WrongTemplate:     return "WrongTemplate";
        case DecodeStatus::TooManyUpdates:    return "TooManyUpdates";
        case DecodeStatus::WrongSymbol:       return "WrongSymbol";
        case DecodeStatus::IncompleteMessage: return "IncompleteMessage";
        case DecodeStatus::MalformedMessage:  return "MalformedMessage";
        case DecodeStatus::FrameTooLarge:     return "FrameTooLarge";
        default:                              return "UnknownError";
    }
}

class BinanceSbeDecoder {

public:

    explicit BinanceSbeDecoder(std::string expected_symbol)
    : expected_symbol_(std::move(expected_symbol)) {
        if (expected_symbol_.empty()) {
            throw std::invalid_argument("Expected symbol cannot be empty");
        }
    }

    template<std::size_t FrameCapacity, std::size_t MaxUpdates>
    DecodeStatus decode(
        md::transport::Frame<FrameCapacity>& frame,
        md::market_data::DepthEvent<MaxUpdates>& output
    ) const {
        md::market_data::DepthEvent<MaxUpdates> candidate{};

        try {
            const DecodeStatus status = decode_into(frame, candidate);

            if (status == DecodeStatus::Success) {
                output = std::move(candidate);
            }

            return status;
        } catch (const std::exception&) {
            return DecodeStatus::MalformedMessage;
        }
    }

private:

    template<std::size_t FrameCapacity, std::size_t MaxUpdates>
    DecodeStatus decode_into (
        md::transport::Frame<FrameCapacity>& frame,
        md::market_data::DepthEvent<MaxUpdates>& depth_event
    ) const {

        if (frame.frame_type != md::transport::FrameType::Binary){
            return DecodeStatus::NotBinary;
        }

        if (frame.payload_size > FrameCapacity) {
            return DecodeStatus::FrameTooLarge;
        }

        if (frame.payload_size < spot_stream::MessageHeader::encodedLength()) {
            return DecodeStatus::FrameTooSmall;
        }

        char* buffer_ptr = reinterpret_cast<char*>(frame.payload.data());

        spot_stream::MessageHeader header;

        header.wrap(
            buffer_ptr, 
            0,          // offset = 0 (header is at the very beginning)
            spot_stream::MessageHeader::sbeSchemaVersion(),
            frame.payload_size  // bufferLength
        );

        if (header.schemaId() != spot_stream::DepthDiffStreamEvent::sbeSchemaId()) {
            return DecodeStatus::WrongSchema;
        }

        if(header.templateId() != spot_stream::DepthDiffStreamEvent::sbeTemplateId()) {
            return DecodeStatus::WrongTemplate;
        }

        spot_stream::DepthDiffStreamEvent sbe_event;

        sbe_event.wrapForDecode(
            buffer_ptr,
            spot_stream::MessageHeader::encodedLength(),    // Offset: 8 to skip the header
            header.blockLength(),
            header.version(),
            frame.payload_size
        );

        depth_event.receive_timestamp_ns = frame.receive_timestamp_ns;
        depth_event.exchange_event_time  = sbe_event.eventTime();
        const std::int64_t raw_first_id = sbe_event.firstBookUpdateId();
        const std::int64_t raw_last_id  = sbe_event.lastBookUpdateId();

        if (raw_first_id < 0 || raw_last_id < 0) {
            return DecodeStatus::MalformedMessage;
        }
        
        depth_event.first_update_id      = static_cast<std::uint64_t>(raw_first_id);
        depth_event.last_update_id       = static_cast<std::uint64_t>(raw_last_id);
        depth_event.price_exponent       = sbe_event.priceExponent();
        depth_event.quantity_exponent    = sbe_event.qtyExponent();

        auto& bids = sbe_event.bids();
        depth_event.bid_count = bids.count();

        if (depth_event.bid_count > depth_event.max_updates) {
            return DecodeStatus::TooManyUpdates;
        }

        for (std::uint32_t i = 0; i < depth_event.bid_count; ++i) {
            bids.next();  // Moves pointer forward
            depth_event.updates[i].price = bids.price();
            if (bids.qty() < 0) {
                return DecodeStatus::MalformedMessage;
            }
            depth_event.updates[i].qty   = bids.qty();
        }

        auto& asks = sbe_event.asks();
        depth_event.ask_count = asks.count();

        if (!depth_event.valid_counts()) {
            return DecodeStatus::TooManyUpdates;
        }

        const std::size_t ask_offset = static_cast<std::size_t>(depth_event.bid_count);

        for (std::uint32_t i = 0; i < depth_event.ask_count; ++i) {
            asks.next();

            const std::size_t index = ask_offset + i;
            depth_event.updates[index].price = asks.price();
            if (asks.qty() < 0) {
                return DecodeStatus::MalformedMessage;
            }
            depth_event.updates[index].qty = asks.qty();
        }

        std::string symbol = sbe_event.getSymbolAsString();

        if (symbol != expected_symbol_) {
            return DecodeStatus::WrongSymbol;
        }

        std::uint64_t total_decoded = spot_stream::MessageHeader::encodedLength() + sbe_event.encodedLength();

        if (total_decoded != frame.payload_size) {
            return DecodeStatus::IncompleteMessage;
        }

         return DecodeStatus::Success;
    }

    std::string expected_symbol_;
};

} // namespace md::decoder