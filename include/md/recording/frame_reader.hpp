#pragma once

#include <string>
#include <fstream>
#include <stdexcept>
#include "md/recording/record_format.hpp"
#include "md/transport/frame.hpp"

namespace md::recording {

class FrameReader {

public:

    explicit FrameReader(const std::string& path);
    ~FrameReader() = default;

    FrameReader(const FrameReader&) = delete;
    FrameReader& operator=(const FrameReader&) = delete;

    /*
        in_file_ maintains an internal current read position

        [magic: 4][version: 4][timestamp: 8][payload_size: 4][type: 1][payload...]
        ^ current position when file opens

        read_u32(); // reads bytes 0-3; cursor becomes 4
    */
    template<std::size_t Capacity>
    bool next(md::transport::Frame<Capacity>& frame) {
        const int next_byte = in_file_.peek();

        if (next_byte == std::char_traits<char>::eof()) {
            if (in_file_.eof()) {
                return false;
            }

            throw std::runtime_error("I/O error while checking for next frame");
        }

        const std::uint64_t timestamp = read_u64();
        const std::uint32_t payload_size = read_u32();
        const std::uint8_t frame_type_raw = read_u8();

        if (payload_size > Capacity) {
            throw std::runtime_error("Payload size exceeds frame capacity");
        }

        if (frame_type_raw != static_cast<std::uint8_t>(RecordedFrameType::Binary) &&
            frame_type_raw != static_cast<std::uint8_t>(RecordedFrameType::Text)) {
            throw std::runtime_error("Corrupt file: Invalid frame type");
        }

        read_bytes(frame.payload.data(), payload_size);

        frame.receive_timestamp_ns  = timestamp;
        frame.payload_size          = payload_size;
        frame.frame_type = 
                frame_type_raw == static_cast<std::uint8_t>(RecordedFrameType::Binary)
                ? md::transport::FrameType::Binary 
                : md::transport::FrameType::Text;

        return true;
    }

private:

    std::uint8_t  read_u8();
    std::uint32_t read_u32();
    std::uint64_t read_u64();
    void read_bytes(void* data, std::size_t size);
    
    std::ifstream in_file_;
};

} // namespace md::recording