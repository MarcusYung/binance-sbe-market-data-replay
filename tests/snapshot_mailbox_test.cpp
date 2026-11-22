#include <cstdlib>
#include <iostream>
#include <source_location>
#include <thread>

#include "md/network/snapshot_mailbox.hpp"

using namespace md::network;
using namespace md::market_data;

namespace {

void check(
    bool condition,
    std::source_location location = std::source_location::current()
) {
    if (!condition) {
        std::cerr << "Test failure in " << location.function_name()
                  << " at " << location.file_name()
                  << ':' << location.line() << '\n';
        std::abort();
    }
}

void test_empty_mailbox() {
    SnapshotMailbox mailbox;
    const auto res = mailbox.try_take();
    check(!res.has_value());
}

void test_publish_and_take_once() {
    SnapshotMailbox mailbox;

    SnapshotResult input{};
    input.status = SnapshotFetchStatus::Success;
    input.snapshot.symbol = "BTCUSDT";
    input.snapshot.last_update_id = 500;

    mailbox.publish(std::move(input));

    const auto first_take = mailbox.try_take();
    check(first_take.has_value());
    check(first_take->success());
    check(first_take->snapshot.symbol == "BTCUSDT");
    check(first_take->snapshot.last_update_id == 500);

    // Second take must be empty after draining
    const auto second_take = mailbox.try_take();
    check(!second_take.has_value());
}

void test_concurrent_worker_delivery() {
    SnapshotMailbox mailbox;

    std::thread worker([&mailbox] {
        SnapshotResult res{};
        res.status = SnapshotFetchStatus::DecodeFailure;
        mailbox.publish(std::move(res));
    });

    std::optional<SnapshotResult> received;
    while (!received.has_value()) {
        received = mailbox.try_take();
        if (!received.has_value()) {
            std::this_thread::yield();
        }
    }

    worker.join();
    check(!received->success());
    check(received->status == SnapshotFetchStatus::DecodeFailure);
}

} // namespace

int main() {
    test_empty_mailbox();
    test_publish_and_take_once();
    test_concurrent_worker_delivery();

    std::cout << "All Snapshot Mailbox tests passed!\n";
    return 0;
}