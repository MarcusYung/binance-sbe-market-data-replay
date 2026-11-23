#include <cstddef>
#include <cstdint>
#include <iostream>
#include <thread>

#include "md/transport/frame.hpp"
#include "md/transport/spsc_ring_buffer.hpp"
#include "test_utils.hpp"

using md::test::check;

int main() {
    {
        std::cout << "=== Basic int test ===\n";
        md::transport::SPSCRingBuffer<int, 8> rb;

        check(rb.empty());
        check(!rb.full());
        check(rb.size() == 0);

        for (int i = 0; i < 8; ++i) {
            const bool pushed = rb.try_push(i);
            check(pushed);
        }

        check(!rb.empty());
        check(rb.full());
        check(rb.size() == 8);

        const bool overflow_push = rb.try_push(99);
        check(!overflow_push);

        for (int i = 0; i < 8; ++i) {
            int popped_value = -1;
            const bool popped = rb.try_pop(popped_value);
            check(popped);
            check(popped_value == i);
        }

        check(rb.empty());
        check(!rb.full());
        check(rb.size() == 0);

        int value = 0;
        const bool empty_pop = rb.try_pop(value);
        check(!empty_pop);
    }

    {
        std::cout << "=== Wraparound test ===\n";
        md::transport::SPSCRingBuffer<int, 4> rb;

        for (int i = 1; i < 5; ++i) {
            const bool pushed = rb.try_push(i * 10);
            check(pushed);
        }

        for (int i = 0; i < 2; ++i) {
            int value = 0;
            const bool popped = rb.try_pop(value);
            check(popped);
        }

        check(rb.try_push(50));
        check(rb.try_push(60));

        for (int i = 3; i < 7; ++i) {
            int value = 0;
            const bool popped = rb.try_pop(value);
            check(popped);
            check(value == i * 10);
        }

        check(rb.empty());
    }

    {
        std::cout << "=== Thread test ===\n";
        md::transport::SPSCRingBuffer<int, 1024> rb;
        constexpr int total_integers = 1'000'000;

        auto producer_task = [&rb]() {
            for (int i = 0; i < total_integers; ++i) {
                while (!rb.try_push(i)) {
                }
            }
        };

        auto consumer_task = [&rb]() {
            for (int expected_id = 0; expected_id < total_integers; ++expected_id) {
                int received_id = -1;
                while (!rb.try_pop(received_id)) {
                }
                check(received_id == expected_id);
            }
        };

        std::thread producer(producer_task);
        std::thread consumer(consumer_task);

        producer.join();
        consumer.join();

        check(rb.empty());
    }

    {
        std::cout << "=== Threaded Frame test ===\n";
        using TestFrame = md::transport::Frame<1500>;
        md::transport::SPSCRingBuffer<TestFrame, 1024> queue;
        constexpr std::uint64_t total_frames = 10'000;

        auto producer_task = [&queue]() {
            for (std::uint64_t id = 0; id < total_frames; ++id) {
                while (!queue.try_write([id](TestFrame& frame) noexcept {
                    frame.receive_timestamp_ns = id;
                    frame.payload_size = static_cast<std::uint32_t>(
                        (id % TestFrame::capacity) + 1
                    );
                    for (std::size_t i = 0; i < frame.payload_size; ++i) {
                        frame.payload[i] = static_cast<std::byte>((id + i) & 0xFFU);
                    }
                })) {
                    std::this_thread::yield();
                }
            }
        };

        auto consumer_task = [&queue]() {
            for (std::uint64_t expected_id = 0; expected_id < total_frames; ++expected_id) {
                bool consumed = false;
                while (!consumed) {
                    consumed = queue.try_consume([expected_id](const TestFrame& frame) {
                        check(frame.receive_timestamp_ns == expected_id);
                        const auto expected_size = static_cast<std::uint32_t>(
                            (expected_id % TestFrame::capacity) + 1
                        );
                        check(frame.payload_size == expected_size);
                        for (std::size_t i = 0; i < frame.payload_size; ++i) {
                            const std::byte expected_byte = static_cast<std::byte>(
                                (expected_id + i) & 0xFFU
                            );
                            check(frame.payload[i] == expected_byte);
                        }
                    });

                    if (!consumed) {
                        std::this_thread::yield();
                    }
                }
            }
        };

        std::thread producer(producer_task);
        std::thread consumer(consumer_task);

        producer.join();
        consumer.join();

        check(queue.empty());
        std::cout << "Transferred and verified " << total_frames << " frames\n";
    }

    std::cout << "All SPSC Ring Buffer tests passed!\n";
    return 0;
}