#pragma once

#include <cstddef>
#include <cstdint>
#include <fstream>
#include <stdexcept>
#include <string>

#include "md/recording/record_format.hpp"
#include "md/transport/frame.hpp"

namespace md::recording {

class FrameRecorder {

public:
    explicit FrameRecorder(const std::string& path);
    ~FrameRecorder() = default;

    FrameRecorder(const FrameRecorder&) = delete;
    FrameRecorder& operator=(const FrameRecorder&) = delete;
    
    bool is_open() const;

    template<std::size_t Capacity>
    void record(const md::transport::Frame<Capacity>& frame) {
        if (frame.payload_size > Capacity) {
            throw std::runtime_error("Record failed: payload size exceeds capacity");
        }

        md::recording::RecordedFrameType recorded_type;

        switch (frame.frame_type) {
            case md::transport::FrameType::Binary:
                recorded_type = md::recording::RecordedFrameType::Binary;
                break;
            case md::transport::FrameType::Text:
                recorded_type = md::recording::RecordedFrameType::Text;
                break;
            default:
                throw std::runtime_error("Record failed: unsupported frame type");
        }

        write_u64(frame.receive_timestamp_ns);
        write_u32(frame.payload_size);
        write_u8(static_cast<std::uint8_t>(recorded_type));
        write_bytes(frame.payload.data(), frame.payload_size);
    }

    void flush();

private:
    void write_u8(std::uint8_t value);
    void write_u32(std::uint32_t value);
    void write_u64(std::uint64_t value);
    void write_bytes(const void* data, std::size_t size);
    
    std::ofstream out_file_;
};

} //namespace md::recording