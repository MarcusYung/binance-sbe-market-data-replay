#include <cassert>
#include <iostream>
#include <cstring>
#include <filesystem>

#include "md/transport/frame.hpp"
#include "md/recording/frame_recorder.hpp"
#include "md/recording/frame_reader.hpp"

int main() {

    const std::string test_file = "test_roundtrip.dat";

    {
        md::recording::FrameRecorder recorder(test_file);
        
        md::transport::Frame<256> frame;

        // Frame 1: Binary
        frame.receive_timestamp_ns = 100;
        frame.frame_type = md::transport::FrameType::Binary;
        frame.payload_size = 3;
        frame.payload[0] = std::byte{0xAA};
        frame.payload[1] = std::byte{0xBB};
        frame.payload[2] = std::byte{0xCC};
        recorder.record(frame);

        // Frame 2: Text
        frame.receive_timestamp_ns = 200;
        frame.frame_type = md::transport::FrameType::Text;
        frame.payload_size = 5;
        frame.payload[0] = static_cast<std::byte>('H'); // Must cast char to std::byte
        frame.payload[1] = static_cast<std::byte>('E');
        frame.payload[2] = static_cast<std::byte>('L');
        frame.payload[3] = static_cast<std::byte>('L'); // Fixed array index typos
        frame.payload[4] = static_cast<std::byte>('O');
        recorder.record(frame);

        // Frame 3: Zero-size
        frame.receive_timestamp_ns = 300;
        frame.frame_type = md::transport::FrameType::Binary;
        frame.payload_size = 0;
        recorder.record(frame);
    }

    // READ and ASSERT
    {
        md::recording::FrameReader reader(test_file);
        md::transport::Frame<256> read_frame;

        // Verify Frame 1 (Binary)
        assert(reader.next(read_frame) == true);
        assert(read_frame.receive_timestamp_ns == 100);
        assert(read_frame.frame_type == md::transport::FrameType::Binary);
        assert(read_frame.payload_size == 3);
        assert(read_frame.payload[0] == std::byte{0xAA});
        assert(read_frame.payload[1] == std::byte{0xBB});
        assert(read_frame.payload[2] == std::byte{0xCC});

        // Verify Frame 2 (Text)
        assert(reader.next(read_frame) == true);
        assert(read_frame.receive_timestamp_ns == 200);
        assert(read_frame.frame_type == md::transport::FrameType::Text);
        assert(read_frame.payload_size == 5);
        assert(read_frame.payload[0] == static_cast<std::byte>('H'));
        assert(read_frame.payload[4] == static_cast<std::byte>('O'));

        // Verify Frame 3 (Zero-size)
        assert(reader.next(read_frame) == true);
        assert(read_frame.receive_timestamp_ns == 300);
        assert(read_frame.payload_size == 0);

        // Verify Clean EOF
        assert(reader.next(read_frame) == false);
    }
    
    // CAPACITY FAILURE TEST
    {
        md::recording::FrameReader fail_reader(test_file);

        // Frame 1 has a payload size of 3, but this frame only has capacity for 2!
        md::transport::Frame<2> tiny_frame;

        bool caught_exception = false;
        try {
            fail_reader.next(tiny_frame);
        } catch (const std::runtime_error& e) {
            caught_exception = true;
        }

        assert(caught_exception == true);
    }

    std::filesystem::remove(test_file);

    std::cout << "All round-trip recording tests passed successfully!\n";
    return 0;
}