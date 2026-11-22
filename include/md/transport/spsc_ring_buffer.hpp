#pragma once

#include <array>	// std::array
#include <atomic>	// std::atomic
#include <cstddef>	// std
#include <utility>	// std::forward
#include <cstdint>
#include <limits>
#include <type_traits>

namespace md::transport{

// Single Producer Single Consumer Ring Buffer
template <typename T, std::size_t Capacity>
class SPSCRingBuffer {
private:
	static_assert(Capacity > 0);
	static_assert((Capacity & (Capacity - 1)) == 0, "Capacity must be a power of two");

	static_assert(
		Capacity <= std::numeric_limits<std::uint64_t>::max(),
		"Capacity is too large for the counter type"
	);

	static_assert(
		std::is_default_constructible_v<T>,
		"T must be default-constructible"
	);

	using Counter = std::uint64_t;

	// to prevent false sharing
	// CPUs move memory in chunks called cache lines (64 bytes)
	// alignas(64) pad until each variables starts on a separate 64-byte boundary
	// alignas(N): place this object at an address that is a mutiple of N
	static constexpr std::size_t cache_line_size = 64;

	static constexpr std::size_t mask = Capacity - 1;

	// All slots are constructed when the queue is constructed.
	std::array<T, Capacity> buffer_{};

	alignas(cache_line_size) std::atomic<Counter> head_{0};
	alignas(cache_line_size) std::atomic<Counter> tail_{0};

	[[nodiscard]]
	static constexpr std::size_t index(Counter counter) noexcept {
		return static_cast<std::size_t>(counter & mask);
	}

	template <typename U>
	bool try_push_impl(U&& value) noexcept(std::is_nothrow_assignable_v<T&, U&&>) {
		const Counter current_tail = tail_.load(std::memory_order_relaxed);
		const Counter current_head = head_.load(std::memory_order_acquire);
	
		if((current_tail - current_head) >= static_cast<Counter>(Capacity)) return false;

		buffer_[index(current_tail)] = std::forward<U>(value);
		tail_.store(current_tail + 1, std::memory_order_release);
		return true;
	}

public:
	SPSCRingBuffer() = default;
	~SPSCRingBuffer() = default;

	SPSCRingBuffer(const SPSCRingBuffer&) = delete;
	SPSCRingBuffer& operator=(const SPSCRingBuffer&) = delete;
	SPSCRingBuffer(SPSCRingBuffer&&) = delete;
	SPSCRingBuffer& operator=(SPSCRingBuffer&&) = delete;

	// Copy semantic with lvalue
	[[nodiscard]]
	bool try_push(const T& value) 
		noexcept(std::is_nothrow_copy_assignable_v<T>) 
	{
		return try_push_impl(value);
	}

	// Move semantic with rvalue
	// variable are still considered as lvalue even the type is rvalue
	[[nodiscard]]
	bool try_push(T&& value) 
		noexcept(std::is_nothrow_move_assignable_v<T>)
	{
		return try_push_impl(std::move(value));
	}

	/*
		This helper method lets the producer fill a Frame directly inside the queue, avoiding:
			local Frame -> queue slot
	*/
	template <typename Writer>
	[[nodiscard]]
	bool try_write(Writer&& writer)
		noexcept(std::is_nothrow_invocable_v<Writer&&, T&>)
	{
		const Counter current_tail = tail_.load(std::memory_order_relaxed);
		const Counter current_head = head_.load(std::memory_order_acquire);

		if ((current_tail - current_head) >= static_cast<Counter>(Capacity)) {
			return false;
		}

		T& slot = buffer_[index(current_tail)];
		std::forward<Writer>(writer)(slot);
		tail_.store(current_tail + 1, std::memory_order_release);
		return true;
	}

	[[nodiscard]]
	bool try_pop(T& value)
		noexcept(std::is_nothrow_move_assignable_v<T>)
	{
		const Counter current_head = head_.load(std::memory_order_relaxed);
		const Counter current_tail = tail_.load(std::memory_order_acquire);

		if(current_tail == current_head) return false;

		value = std::move(buffer_[index(current_head)]);
		head_.store(current_head + 1, std::memory_order_release);
		return true;
	}

	/*
		Direct-consume API
		The consumer processes the object while it is still in the queue, avoding:
			queue slot -> local frame
	*/
	template <typename Consumer>
	[[nodiscard]]
	bool try_consume(Consumer&& consumer)
		noexcept(noexcept(std::forward<Consumer>(consumer)(std::declval<T&>())))
	{
		const Counter current_head = head_.load(std::memory_order_relaxed);
		const Counter current_tail = tail_.load(std::memory_order_acquire);

		if (current_tail == current_head) return false;

		T& slot = buffer_[index(current_head)];
		std::forward<Consumer>(consumer)(slot);

		head_.store(current_head + 1, std::memory_order_release);
		return true;
	}

	[[nodiscard]]
	bool empty() const {
		const Counter current_head = head_.load(std::memory_order_relaxed);
		const Counter current_tail = tail_.load(std::memory_order_acquire);
	
		return current_tail == current_head;
	}

	[[nodiscard]]
	bool full() const {
		Counter current_tail = tail_.load(std::memory_order_relaxed);
		Counter current_head = head_.load(std::memory_order_acquire);

		return (current_tail - current_head) == static_cast<Counter>(Capacity);
	}

	// Diagnostic snapshot only; do not use for synchronization.
	[[nodiscard]]
	std::size_t size() const noexcept {
		while(true) {
            const Counter head_before = head_.load(std::memory_order_acquire);

            const Counter current_tail = tail_.load(std::memory_order_acquire);

            const Counter head_after = head_.load(std::memory_order_acquire);

            if (head_before == head_after) {
                const Counter result = current_tail - head_before;

                // Defensive guard against misuse or an inconsistent state.
                if (result > static_cast<Counter>(Capacity)) {
                    return Capacity;
                }

                return static_cast<std::size_t>(result);
            }
		}
	}

    [[nodiscard]]
    static constexpr std::size_t capacity() noexcept {
        return Capacity;
    }
};

}