#include <atomic>
#include <chrono>
#include <cstdint>
#include <cstdlib>
#include <exception>
#include <iostream>
#include <mutex>
#include <string>
#include <thread>
#include <utility>
#include <functional>
#include <optional>

#include "md/decoder/binance_sbe_decoder.hpp"
#include "md/decoder/binance_sbe_depth_snapshot_decoder.hpp"
#include "md/market_data/depth_event.hpp"
#include "md/market_data/depth_synchronizer.hpp"
#include "md/network/binance_sbe_depth_snapshot_client.hpp"
#include "md/network/binance_sbe_websocket.hpp"
#include "md/network/snapshot_mailbox.hpp"
#include "md/recording/frame_recorder.hpp"
#include "md/transport/spsc_ring_buffer.hpp"
#include "md/market_data/order_book.hpp"

namespace {

std::string current_exception_message() {
    try {
        throw; // Re-throws the currently active exception to inspect its type
    } catch (const std::exception& e) {
        return e.what();
    } catch (...) {
        return "unknown exception";
    }
}

struct LiveSessionConfig {
    std::string symbol               = "BTCUSDT";
    std::string ws_host              = "stream-sbe.binance.com";
    std::string ws_port              = "443";
    std::string ws_target            = "/ws/btcusdt@depth";
    std::string rest_host            = "api.binance.com";
    std::string rest_port            = "443";
    std::string api_key;
    std::string record_path          = "market_data.dat";
    int snapshot_limit               = 1000;
    std::uint64_t target_live_events = 20;
    std::chrono::seconds max_runtime{15};
    std::size_t max_snapshot_attempts = 3;
};

struct LiveSessionResult {
    bool reached_live                         = false;
    bool completed_cleanly                    = false;
    std::string shutdown_reason;

    std::uint64_t frames_received             = 0;
    std::uint64_t frames_consumed             = 0;
    std::uint64_t frames_recorded             = 0;
    std::uint64_t frames_decoded              = 0;
    std::uint64_t decode_failures             = 0;

    std::uint64_t snapshots_requested         = 0;
    std::uint64_t snapshots_accepted          = 0;
    std::uint64_t snapshots_rejected_stale    = 0;
    std::uint64_t accepted_snapshot_update_id = 0;
    std::uint64_t final_update_id             = 0;

    std::uint64_t approved_events             = 0;
    std::uint64_t live_events_after_sync      = 0;
    std::uint64_t stale_events                = 0;

    bool book_live                            = false;
    std::uint64_t book_last_applied_update_id = 0;
    std::size_t book_bid_levels               = 0;
    std::size_t book_ask_levels               = 0;
    std::int8_t book_price_exponent           = 0;
    std::int8_t book_quantity_exponent        = 0;
    std::optional<md::market_data::PriceLevelUpdate> best_known_bid;
    std::optional<md::market_data::PriceLevelUpdate> best_known_ask;
};

struct SessionThreadsGuard {
    std::function<void()> stop_fn;
    std::thread snapshot_worker;
    std::thread consumer;
    std::thread producer;

    ~SessionThreadsGuard() {
        stop_fn();
        if (producer.joinable()) producer.join();
        if (snapshot_worker.joinable()) snapshot_worker.join();
        if (consumer.joinable()) consumer.join();
    }
};

LiveSessionResult run_live_session(const LiveSessionConfig& config) {
    using WsFrame = md::transport::Frame<16384>;
    using WsQueue = md::transport::SPSCRingBuffer<WsFrame, 256>;
    using md::market_data::SyncAction;
    using md::network::SnapshotFetchStatus;
    using md::network::SnapshotResult;

    LiveSessionResult result;
    WsQueue queue;
    md::network::SnapshotMailbox mailbox;
    md::network::BinanceDepthSnapshotClient rest_client(config.rest_host, config.rest_port);

    std::atomic<bool> stop_requested{false};
    std::atomic<bool> producer_done{false};
    std::atomic<bool> need_snapshot{false};
    std::atomic<std::uint64_t> frames_received_atomic{0};
    std::mutex stop_mutex;
    bool has_failure = false;

    md::network::BinanceSbeWebSocket ws_client(
        config.ws_host,
        config.ws_port,
        config.ws_target,
        config.api_key
    );

    auto request_stop = [&](std::string reason, bool clean) 
    {
        std::lock_guard<std::mutex> lock(stop_mutex);
        if (!stop_requested.exchange(true)) {
            result.shutdown_reason   = std::move(reason);
            result.completed_cleanly = clean;
            if(!clean) has_failure   = true;
        } else if(!clean && !has_failure) {
                has_failure              = true;
                result.completed_cleanly = false;
                result.shutdown_reason   = std::move(reason);
        }
        ws_client.cancel();
        rest_client.cancel();
    };

    // Snapshot Worker Thread: fetches and decodes REST snapshots when need_snapshot is set
    auto snapshot_worker_task = [&] {
        try{
            md::decoder::BinanceDepthSnapshotDecoder snapshot_decoder(config.symbol);

            while (!stop_requested.load()) {
                if (!need_snapshot.exchange(false)) {
                    std::this_thread::sleep_for(std::chrono::milliseconds(10));
                    continue;
                }

                const md::network::RawSnapshotResponse raw_resp =
                    rest_client.fetch(config.symbol, config.snapshot_limit);

                SnapshotResult snap_res{};
                snap_res.status = raw_resp.status;

                if (raw_resp.status == SnapshotFetchStatus::Success &&
                    !snapshot_decoder.decode(raw_resp.payload, snap_res.snapshot)) {
                        snap_res.status = SnapshotFetchStatus::DecodeFailure;
                }

                mailbox.publish(std::move(snap_res));
            }
        } catch (...) {
            request_stop("Snapshot worker exception: " + current_exception_message(), false);
        }
    };

    // Consumer Thread: exclusively owns FrameRecorder, BinanceSbeDecoder, and DepthSynchronizer
    auto consumer_task = [&] {
        md::market_data::OrderBook book;
        try {
            md::recording::FrameRecorder recorder(config.record_path);
            md::decoder::BinanceSbeDecoder stream_decoder(config.symbol);
            md::market_data::DepthSynchronizer sync;

            // apply -> verify -> clear Helper
            auto apply_ready_events = [&](bool mark_live_after) -> bool {
                const auto& ready = sync.ready_events();

                // Apply every approved event in order
                for(const auto& ev: ready) {
                    if (!book.apply_event(ev)) {
                        book.invalidate();
                        request_stop("OrderBook failed to apply approved event", false);
                        return false;
                    }
                }

                // Verify book state matches synchronizer state
                if (book.last_applied_update_id() != sync.last_update_id()) {
                    book.invalidate();
                    request_stop("OrderBook last applied ID diverged from synchronizer", false);
                    return false;
                }

                // Promote to Live only after the entire batch succeeded
                if (mark_live_after && !book.mark_live()) {
                    book.invalidate();
                    request_stop("OrderBook failed to enter Live state", false);
                    return false;
                }

                // Record counts before clearing ready_events()
                result.approved_events += ready.size();
                sync.clear_ready_events();
                result.final_update_id = sync.last_update_id();
                return true;
            };

            auto publish_final_book_snapshot = [&] () {
                result.book_live = book.is_live();
                result.book_last_applied_update_id = book.last_applied_update_id();
                result.book_bid_levels = book.bid_level_count();
                result.book_ask_levels = book.ask_level_count();
                result.book_price_exponent = book.price_exponent();
                result.book_quantity_exponent = book.quantity_exponent();
                result.best_known_bid = book.best_bid();
                result.best_known_ask = book.best_ask();
            };

            while (!stop_requested.load()) {
                // Poll SnapshotMailbox for a completed REST snapshot
                auto maybe_snap = mailbox.try_take();
                
                if (maybe_snap) {
                    if (!maybe_snap->success()) {
                        book.invalidate();
                        request_stop(
                            std::string("REST snapshot failed: ") + md::network::to_string(maybe_snap->status),
                            false
                        );
                        break;
                    }

                    const SyncAction snap_action =
                        sync.on_snapshot(std::move(maybe_snap->snapshot));

                switch (snap_action) {
                    case SyncAction::EnteredLive:
                        result.snapshots_accepted++;
                        result.accepted_snapshot_update_id = sync.accepted_snapshot()->last_update_id;
                        if (!book.install_snapshot(*sync.accepted_snapshot())) {
                            book.invalidate();
                            request_stop("OrderBook failed to install snapshot", false);
                            break;
                        }
                        if (!apply_ready_events(true)) {
                            break;
                        }
                        result.reached_live = true;
                        std::cout << "Snapshot bridged buffered events and entered Live\n";
                        break;

                    case SyncAction::SnapshotAccepted:
                        result.snapshots_accepted++;
                        result.accepted_snapshot_update_id = sync.accepted_snapshot()->last_update_id;
                        if (!book.install_snapshot(*sync.accepted_snapshot())) {
                            book.invalidate();
                            request_stop("OrderBook failed to install snapshot", false);
                            break;
                        }
                        std::cout << "Snapshot accepted (waiting for live bridge event)\n";
                        break;

                    case SyncAction::DiscardedStale:
                        result.snapshots_rejected_stale++;
                        if (result.snapshots_requested < config.max_snapshot_attempts) {
                            result.snapshots_requested++;
                            need_snapshot.store(true);
                            std::cout << "Snapshot was older than buffered stream; requesting new snapshot\n";
                        } else {
                            book.invalidate();
                            request_stop(
                                "Snapshot retry limit exceeded (snapshots too old)",
                                false
                            );
                        }
                        break;

                    case SyncAction::SnapshotIgnored:
                        break;

                    default:
                        book.invalidate();
                        request_stop(
                            "Synchronizer entered ResyncRequired on snapshot",
                            false
                        );
                        break;
                }

                if (stop_requested.load()) {
                    break;
                }

            }

                // Consume next WebSocket frame from the SPSC queue
                const bool consumed = queue.try_consume([&](WsFrame& frame) {
                    result.frames_consumed++;

                    recorder.record(frame);
                    result.frames_recorded++;

                    md::market_data::DepthEvent<256> depth_event;
                    const auto decode_status = stream_decoder.decode(frame, depth_event);

                    if (decode_status != md::decoder::DecodeStatus::Success) {
                        book.invalidate();
                        result.decode_failures++;
                        request_stop(
                            std::string("Stream decode failed: ") + md::decoder::to_string(decode_status),
                            false
                        );
                        return;
                    }

                    result.frames_decoded++;

                    const SyncAction event_action = sync.on_event(depth_event);

                    switch (event_action) {
                        case SyncAction::Buffered:
                            if (result.snapshots_requested == 0) {
                                result.snapshots_requested = 1;
                                need_snapshot.store(true);
                            }
                            break;

                        case SyncAction::BridgeFound:
                            if (!apply_ready_events(true)) {
                                return;
                            }
                            result.reached_live = true;
                            std::cout << "Live bridge event found and entered Live\n";
                            break;

                        case SyncAction::ReadyToApply:
                            if (!apply_ready_events(false)) {
                                return;
                            }
                            result.reached_live = true;
                            result.live_events_after_sync++;
                            if (result.live_events_after_sync >= config.target_live_events) {
                                request_stop("Target live events validated", true);
                            }
                            break;

                        case SyncAction::DiscardedStale:
                            result.stale_events++;
                            break;

                        default:
                            book.invalidate();
                            request_stop(
                                "Synchronizer entered ResyncRequired on event",
                                false
                            );
                            break;
                    }
                });

                if (stop_requested.load()) {
                    break;
                }

                if (!consumed) {
                    if (producer_done.load()) {
                        break;
                    }
                    std::this_thread::yield();
                }
            }

            recorder.flush();
            if (book.is_live()) {
                publish_final_book_snapshot();
            }
        } catch (...) {
            book.invalidate();
            request_stop("Consumer exception: " + current_exception_message(), false);
        }
    };

    // Producer Thread: reads WebSocket frames into local_frame, then pushes to SPSC queue
    auto producer_task = [&] {
        bool connected = false;
        try {
            WsFrame local_frame;
            ws_client.connect();
            connected = true;
            while (!stop_requested.load()) {
                const auto status = ws_client.read(local_frame);
                if (status == md::network::WsReadStatus::Cancelled) {
                    break;
                }
                if (status != md::network::WsReadStatus::Success) {
                    request_stop(
                        std::string("WebSocket read failed: ") + md::network::to_string(status),
                        false
                    );
                    break;
                }

                frames_received_atomic.fetch_add(1, std::memory_order_relaxed);

                while (!stop_requested.load()) {
                    if (queue.try_push(local_frame)) {
                        break;
                    }
                    std::this_thread::yield();
                }
            }
        } catch (...) {
            if (!stop_requested.load()) {
                const char* prefix = connected
                    ? "WebSocket read error: "
                    : "WebSocket connect failed: ";
                request_stop(std::string(prefix) + current_exception_message(), false);
            }
        }
        producer_done.store(true);
    };

    {
        SessionThreadsGuard threads{
            [&] {
                if (!stop_requested.load()) {
                    request_stop("Session exited unexpectedly during startup", false);
                }
            },
            {}, {}, {}
        };

        threads.snapshot_worker = std::thread(snapshot_worker_task);
        threads.consumer        = std::thread(consumer_task);
        threads.producer        = std::thread(producer_task);

        // Controller Watchdog: enforce overall session deadline
        const auto deadline = std::chrono::steady_clock::now() + config.max_runtime;
        while (!stop_requested.load()) {
            if (std::chrono::steady_clock::now() >= deadline) {
                request_stop("Session deadline timed out before completion", false);
                break;
            }
            std::this_thread::sleep_for(std::chrono::milliseconds(20));
        }
    }   // ~SessionThreadsGuard() automatically join all 3 threads

    if (!result.completed_cleanly) {
        result.book_live                    = false;
        result.book_last_applied_update_id  = 0;
        result.book_bid_levels              = 0;
        result.book_ask_levels              = 0;
        result.book_price_exponent          = 0;
        result.book_quantity_exponent       = 0;
        result.best_known_bid.reset();
        result.best_known_ask.reset();
    }

    ws_client.close();
    result.frames_received = frames_received_atomic.load(std::memory_order_relaxed);
    return result;
}

void print_session_summary(const LiveSessionResult& res) {
    auto format_level = [&](const std::optional<md::market_data::PriceLevelUpdate>& level) -> std::string {
        if (!res.book_live || !level.has_value()) {
            return "N/A";
        }
        return "price=" + std::to_string(level->price) +
            " (1e" + std::to_string(static_cast<int>(res.book_price_exponent)) + "), " +
            "qty=" + std::to_string(level->qty) +
            " (1e" + std::to_string(static_cast<int>(res.book_quantity_exponent)) + ")";
    };

    std::cout << "\n=== Live Synchronization Summary ===\n"
              << "Status:                   " << (res.completed_cleanly ? "SUCCESS" : "FAILED") << '\n'
              << "Shutdown reason:          " << res.shutdown_reason << '\n'
              << "Reached Live:             " << (res.reached_live ? "Yes" : "No") << '\n'
              << "Frames received:          " << res.frames_received << '\n'
              << "Frames consumed:          " << res.frames_consumed << '\n'
              << "Frames recorded:          " << res.frames_recorded << '\n'
              << "Frames decoded:           " << res.frames_decoded << '\n'
              << "Decode failures:          " << res.decode_failures << '\n'
              << "Snapshots requested:      " << res.snapshots_requested << '\n'
              << "Snapshots accepted:       " << res.snapshots_accepted << '\n'
              << "Snapshots rejected stale: " << res.snapshots_rejected_stale << '\n'
              << "Snapshot update ID:       " << res.accepted_snapshot_update_id << '\n'
              << "Final synchronized ID:    " << res.final_update_id << '\n'
              << "Approved events:          " << res.approved_events << '\n'
              << "Live events after sync:   " << res.live_events_after_sync << '\n'
              << "Stale events:             " << res.stale_events << '\n'
              << "Book live:                " << (res.book_live ? "Yes" : "No") << '\n'
              << "Book last applied ID:     " << res.book_last_applied_update_id << '\n'
              << "Book bid levels:          " << res.book_bid_levels << '\n'
              << "Book ask levels:          " << res.book_ask_levels << '\n'
              << "Best known bid:           " << format_level(res.best_known_bid) << '\n'
              << "Best known ask:           " << format_level(res.best_known_ask) << "\n\n";
}

} // namespace

int main() {
    const char* raw_api = std::getenv("BINANCE_API_KEY");
    if (raw_api == nullptr || raw_api[0] == '\0') {
        std::cerr << "Error: BINANCE_API_KEY is missing or empty.\n";
        return EXIT_FAILURE;
    }

    LiveSessionConfig config;
    config.api_key = raw_api;

    const LiveSessionResult result = run_live_session(config);
    print_session_summary(result);

    return (result.completed_cleanly && result.reached_live && result.book_live) ? EXIT_SUCCESS : EXIT_FAILURE;
}