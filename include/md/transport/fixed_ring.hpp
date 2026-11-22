#pragma once

#include <array>
#include <cstddef>
#include <utility>

namespace md::transport {

template<typename T, std::size_t Capacity>
class FixedRing {

private:
    static_assert(Capacity > 0);
    static_assert((Capacity & (Capacity - 1)) == 0, "Capacity must be a power of two");

    static constexpr std::size_t mask = Capacity - 1;

    std::array<T, Capacity> buffer{};

    std::size_t tail = 0;   // for write position, it points to the next empty position. Use monotonic increment
    std::size_t head = 0;   // for read position, it points to the first current existing element for read.

public:

    FixedRing() = default; // ask the compiler to generate the default constuctor 

    static constexpr std::size_t index(std::size_t i) noexcept {
        return i & mask;
    }

    bool empty() const noexcept {
        return tail == head;
    }

    bool full() const noexcept {
        return (tail - head == Capacity);
    }

    bool try_push(const T& value) {
        if(full()) return false;
        buffer[index(tail)] = value;
        tail++;
        return true; 
    }

    bool try_push(T&& value) {
        if(full()) return false;
        buffer[index(tail)] = std::move(value);
        tail++;
        return true;
    }

    bool try_pop(T& out){
        if(empty()) return false;
        out = std::move(buffer[index(head)]);
        head++;
        return true;
    }

};

}