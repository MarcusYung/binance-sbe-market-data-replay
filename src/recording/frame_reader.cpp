#include <stdexcept>
#include <array>

#include "md/recording/frame_reader.hpp"

namespace md::recording {

FrameReader::FrameReader(const std::string& path)
    : in_file_(path, std::ios::binary) {
        if(!in_file_.is_open()) {
            throw std::runtime_error("Failed to open file: " + path);
        }

        std::uint32_t magic = read_u32();
        std::uint32_t version = read_u32();

        if(magic != recording_magic_number) {
            throw std::runtime_error("Invalid file format (magic mismatch)");
        }

        if(version != recording_format_version) {
            throw std::runtime_error("Unsupported format version");
        }
}

void FrameReader::read_bytes(void* data, std::size_t size) 
{
    
    in_file_.read(reinterpret_cast<char*>(data), static_cast<std::streamsize>(size));

    if (in_file_.gcount() != static_cast<std::streamsize>(size)) {
        if (in_file_.eof()) {
            throw std::runtime_error("Truncated input");
        }

        throw std::runtime_error("I/O error while reading input");
    }
}

std::uint8_t FrameReader::read_u8() {
    std::uint8_t bytes{};
    read_bytes(&bytes, sizeof(bytes));
    return bytes;
}

std::uint32_t FrameReader::read_u32() {
    std::uint8_t bytes[4]{};
    read_bytes(bytes, sizeof(bytes));

    return static_cast<std::uint32_t>(bytes[0])         
        | static_cast<std::uint32_t>(bytes[1]) << 8    
        | static_cast<std::uint32_t>(bytes[2]) << 16  
        | static_cast<std::uint32_t>(bytes[3]) << 24;
}

std::uint64_t FrameReader::read_u64()
{
    std::uint8_t bytes[8]{};
    read_bytes(bytes, sizeof(bytes));

    return static_cast<std::uint64_t>(bytes[0])
        | (static_cast<std::uint64_t>(bytes[1]) << 8)
        | (static_cast<std::uint64_t>(bytes[2]) << 16)
        | (static_cast<std::uint64_t>(bytes[3]) << 24)
        | (static_cast<std::uint64_t>(bytes[4]) << 32)
        | (static_cast<std::uint64_t>(bytes[5]) << 40)
        | (static_cast<std::uint64_t>(bytes[6]) << 48)
        | (static_cast<std::uint64_t>(bytes[7]) << 56);
}

} // namepsace md::recording
