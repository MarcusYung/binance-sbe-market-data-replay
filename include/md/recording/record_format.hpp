#pragma once

#include <cstdint>

namespace md::recording {

/*
 File layout:
 [File Header]
 [Frame Header][Payload]
 [Frame Header][Payload]
  ...
*/

// All integers in this file format are written in Little-Endian byte order
inline constexpr std::uint32_t recording_magic_number = 0x4D444652; // "MDFR" Market Data Frame Recorder
inline constexpr std::uint32_t recording_format_version = 1;

enum class RecordedFrameType: std::uint8_t {
    Binary = 0,
    Text = 1,
    Unknown = 2
};

struct RecordingFileHeader {
    std::uint32_t magic_number;     // unique signatured in hex used to identify a file type
    std::uint32_t format_version;   
};

struct RecordedFrameHeader {
    std::uint64_t      receive_timestamp_ns; // Nanoseconds from the producer's steady clock.
    std::uint32_t      payload_size;
    RecordedFrameType  frame_type;            // 0 for binary, 1 for Text
};


} // namespace md::recording
