#include <cstddef>
#include <filesystem>
#include <iostream>
#include <stdexcept>
#include <string>

#include "md/recording/frame_reader.hpp"
#include "md/recording/frame_recorder.hpp"
#include "md/transport/frame.hpp"
#include "test_utils.hpp"

using md::test::check;

int main() {
    const std::string test_file = "test_roundtrip.dat";

    {
        md::recording::FrameRecorder recorder(test_file);
        md::transport::Frame<256> frame;

        // Binary frame
        frame.receive_timestamp_ns = 100;
        frame.frame_type           = md::transport::FrameType::Binary;
        frame.payload_size         = 3;
        frame.payload[0]           = std::byte{0xAA};
        frame.payload[1]           = std::byte{0xBB};
        frame.payload[2]           = std::byte{0xCC};
        recorder.record(frame);

        // Text frame
        frame.receive_timestamp_ns = 200;
        frame.frame_type           = md::transport::FrameType::Text;
        frame.payload_size         = 5;
        frame.payload[0]           = static_cast<std::byte>('H');
        frame.payload[1]           = static_cast<std::byte>('E');
        frame.payload[2]           = static_cast<std::byte>('L');
        frame.payload[3]           = static_cast<std::byte>('L');
        frame.payload[4]           = static_cast<std::byte>('O');
        recorder.record(frame);

        // Zero-size binary frame
        frame.receive_timestamp_ns = 300;
        frame.frame_type           = md::transport::FrameType::Binary;
        frame.payload_size         = 0;
        recorder.record(frame);
    }

    // Read back and verify every frame
    {
        md::recording::FrameReader reader(test_file);
        md::transport::Frame<256> read_frame;

        const bool got_first = reader.next(read_frame);
        check(got_first);
        check(read_frame.receive_timestamp_ns == 100);
        check(read_frame.frame_type == md::transport::FrameType::Binary);
        check(read_frame.payload_size == 3);
        check(read_frame.payload[0] == std::byte{0xAA});
        check(read_frame.payload[1] == std::byte{0xBB});
        check(read_frame.payload[2] == std::byte{0xCC});

        const bool got_second = reader.next(read_frame);
        check(got_second);
        check(read_frame.receive_timestamp_ns == 200);
        check(read_frame.frame_type == md::transport::FrameType::Text);
        check(read_frame.payload_size == 5);
        check(read_frame.payload[0] == static_cast<std::byte>('H'));
        check(read_frame.payload[4] == static_cast<std::byte>('O'));

        const bool got_third = reader.next(read_frame);
        check(got_third);
        check(read_frame.receive_timestamp_ns == 300);
        check(read_frame.payload_size == 0);

        // Clean EOF
        const bool got_eof = reader.next(read_frame);
        check(!got_eof);
    }

    // Capacity overflow failure test
    {
        md::recording::FrameReader fail_reader(test_file);
        md::transport::Frame<2> tiny_frame;

        bool caught_exception = false;
        try {
            (void)fail_reader.next(tiny_frame);
        } catch (const std::runtime_error&) {
            caught_exception = true;
        }

        check(caught_exception);
    }

    std::filesystem::remove(test_file);

    std::cout << "All round-trip recording tests passed successfully!\n";
    return 0;
}