#include <stdexcept>
#include <array>
#include "md/recording/frame_recorder.hpp"

namespace md::recording {

    FrameRecorder::FrameRecorder(const std::string& path)
        : out_file_(path, std::ios::binary | std::ios::trunc) {     // bitwsie or to glues those two rules
            if(!out_file_.is_open()) {
                throw std::runtime_error("Failed to open file");
            }

            write_u32(recording_magic_number);
            write_u32(recording_format_version);
        }

    bool FrameRecorder::is_open() const {
        return out_file_.is_open();
    }

    void FrameRecorder::flush() {
        out_file_.flush();      // tell os to take value in the RAM buffer immediately and burn it onto on SSD
        
        if (!out_file_) {
            throw std::runtime_error("Failed to flush");
        }
    }

    void FrameRecorder::write_bytes(const void* data, std::size_t size) {
        if(size == 0) return;

        out_file_.write(static_cast<const char*>(data), size);

        if(!out_file_) {
            throw std::runtime_error("Failed to write bytes");
        }
    }

    void FrameRecorder::write_u8(std::uint8_t value) {
        write_bytes(&value, sizeof(value));
    }

    void FrameRecorder::write_u32(std::uint32_t value) {
        const std::array<std::uint8_t, 4> bytes = {
            static_cast<std::uint8_t>(value),
            static_cast<std::uint8_t>(value >> 8),
            static_cast<std::uint8_t>(value >> 16),
            static_cast<std::uint8_t>(value >> 24)
        };
        write_bytes(bytes.data(), bytes.size());
    }

    void FrameRecorder::write_u64(std::uint64_t value) {
        const std::array<std::uint8_t, 8> bytes = {
            static_cast<std::uint8_t>(value),
            static_cast<std::uint8_t>(value >> 8),
            static_cast<std::uint8_t>(value >> 16),
            static_cast<std::uint8_t>(value >> 24),
            static_cast<std::uint8_t>(value >> 32),
            static_cast<std::uint8_t>(value >> 40),
            static_cast<std::uint8_t>(value >> 48),
            static_cast<std::uint8_t>(value >> 56)
        };
        write_bytes(bytes.data(), bytes.size());
    }
} // namespace md::recording