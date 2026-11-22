#pragma once

#include <cstdint>
#include <array>
#include <cstddef>

namespace md::transport {

enum class FrameType : std::uint8_t {
    Binary, 
    Text,
    Unknown
};

// Frame struct represents a single received WebSocket frame and its associated metadata.
// A payload is the actual data carried inside a network message. For binance WebSocket depth update, the payload is typically JSON.
template<std::size_t Capacity>
struct Frame{
    std::uint64_t receive_timestamp_ns = 0;
    std::uint32_t payload_size = 0;
    FrameType     frame_type = FrameType::Unknown;
    std::array<std::byte, Capacity> payload{};
    static constexpr std::size_t capacity = Capacity;
};

}