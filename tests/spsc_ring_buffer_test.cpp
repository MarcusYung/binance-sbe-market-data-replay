#include <iostream>
#include <cassert> // assert
#include <thread>
#include <string>
#include "md/transport/spsc_ring_buffer.hpp"
#include "md/transport/frame.hpp"
#include <cstdlib>
#include <array>
#include <cstddef>
#include <cstdint>

int main() {
	{

		std::cout << "=== Basic int test ===\n";

		md::transport::SPSCRingBuffer<int, 8> rb;

		assert(rb.empty());
		assert(!rb.full());
		assert(rb.size() == 0);

		for(int i = 0; i < 8; ++i) {
			assert(rb.try_push(i));
		}

		assert(!rb.empty());
		assert(rb.full());
		assert(rb.size() == 8);

		assert(!rb.try_push(99));

		for(int i = 0; i < 8; ++i) {
			int popped_value;
			assert(rb.try_pop(popped_value));
			assert(popped_value == i);
		}

		assert(rb.empty());
		assert(!rb.full());
		assert(rb.size() == 0);

		int value = 0;
		assert(!rb.try_pop(value));

		std::cout << "=== end of Basic int test ===\n";

	}

	{
        std::cout << "=== Wraparound test ===\n";
        md::transport::SPSCRingBuffer<int, 4> rb;

        for (int i = 1; i < 5; i++) {
            const bool pushed = rb.try_push(i * 10);
            assert(pushed);
        }

        for (int i = 0; i < 2; i++) {
            int value = 0;
            const bool popped = rb.try_pop(value);
            assert(popped);
        }

        const bool pushed_50 = rb.try_push(50);
        const bool pushed_60 = rb.try_push(60);
        assert(pushed_50);
        assert(pushed_60);

        for (int i = 3; i < 7; i++) {
            int value = 0;
            const bool popped = rb.try_pop(value);
            assert(popped);
            assert(value == i * 10);
        }

        assert(rb.empty());
    }

	{
		std::cout << "=== Thread test ===\n";
		md::transport::SPSCRingBuffer<int, 1024> rb;
		const int TOTAL_INTEGER = 1'000'000;
		// PRODUCDER LAMBDA
		auto producer_task = [&rb, TOTAL_INTEGER]() {
			for( int i = 0; i < TOTAL_INTEGER; ++i) {
				// Spinning
				while(!rb.try_push(i)) {}

			}
		};

		// CONSUMER LAMBDA
		auto consumer_task = [&rb, TOTAL_INTEGER]() {
			for( int expected_id = 0; expected_id < TOTAL_INTEGER; ++expected_id) {

				// Spinning
				int received_id = -1;
				while(!rb.try_pop(received_id)) {}

				if (received_id != expected_id){
					                std::cerr << "FAIL! Expected pizza " << expected_id 
                          << " but got " << received_id << "\n";
                std::abort();
				}

			}
		};

		std::thread producer(producer_task);
		std::thread consumer(consumer_task);

		producer.join();
		consumer.join();

		assert(rb.empty());
		std::cout << "=== end of Thread test ===\n";
	}

	{
		std::cout << "=== Threaded Frame test ===\n";

		using TestFrame = md::transport::Frame<1500>;

		// FIX: Queue stores Frame objects, not int.
		md::transport::SPSCRingBuffer<TestFrame, 1024> queue;

		constexpr std::uint64_t TOTAL_FRAMES = 10'000;

		auto producer_task = [&queue]() {
			for (std::uint64_t id = 0; id < TOTAL_FRAMES; ++id) {

				while (!queue.try_write([id](TestFrame& frame) noexcept {
					frame.receive_timestamp_ns = id;

					frame.payload_size = static_cast<std::uint32_t>(
						(id % TestFrame::capacity) + 1
					);

					for (std::size_t i = 0; i < frame.payload_size; ++i) {
						frame.payload[i] = static_cast<std::byte>(
							(id + i) & 0xFFU
						);
					}
				})) {
					std::this_thread::yield();
				}
			}
		};

		auto consumer_task = [&queue]() {
			for (std::uint64_t expected_id = 0; expected_id < TOTAL_FRAMES; ++expected_id) {
				bool consumed = false;

				while (!consumed) {
					consumed = queue.try_consume( [expected_id](const TestFrame& frame) {
						assert(frame.receive_timestamp_ns == expected_id);

						const auto expected_size = static_cast<std::uint32_t>(
							(expected_id % TestFrame::capacity) + 1
						);

						assert(frame.payload_size == expected_size);

						for (std::size_t i = 0; i < frame.payload_size; ++i) {
							const std::byte expected_byte = static_cast<std::byte>(
								(expected_id + i) & 0xFFU
							);

							assert(frame.payload[i] == expected_byte);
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

		assert(queue.empty());

		std::cout << "Transferred and verified " << TOTAL_FRAMES << " frames\n";

		std::cout << "=== end of Threaded Frame test ===\n";
	}
}

// g++ -std=c++17 -Wall -Wextra -pedantic -pthread main.cpp -o test_ringbuffer

/*
	-fsanitize=thread: The main switch. It tells the compiler to inject monitoring code into every memory access and thread operation.
	-g: Generates debug information. If TSan finds a bug, this flag allows it to tell you the exact file and line number where the bug happened.
	-fno-omit-frame-pointer: Forces the compiler to keep track of the "call stack." If a bug happens deep inside a function, TSan will print the exact path of functions that led to the crash.

	g++ -std=c++17 -pthread -g -fno-omit-frame-pointer -fsanitize=thread test_ringbuffer.cpp -o test_ringbuffer_tsan
*/