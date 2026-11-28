#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <fstream>
#include <iostream>
#include <memory>
#include <mutex>
#include <sstream>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include <boost/asio.hpp>
#include <boost/asio/ssl.hpp>
#include <boost/beast/core.hpp>
#include <boost/beast/http.hpp>
#include <boost/beast/ssl.hpp>

#include "md/network/binance_sbe_depth_snapshot_client.hpp"
#include "test_utils.hpp"

namespace asio  = boost::asio;
namespace ssl   = boost::asio::ssl;
namespace beast = boost::beast;
namespace http  = boost::beast::http;

using md::network::BinanceDepthSnapshotClient;
using md::network::RawSnapshotResponse;
using md::network::SnapshotFetchStatus;
using md::test::check;

namespace {

struct TlsMaterial {
    std::string cert_pem;
    std::string key_pem;
};

std::string read_text_file(const std::string& path) {
    std::ifstream in(path, std::ios::binary);
    check(in.is_open());
    std::ostringstream ss;
    ss << in.rdbuf();
    return ss.str();
}

TlsMaterial load_test_tls_material() {
    const std::string cert_dir = MD_TEST_CERT_DIR;
    return {
        read_text_file(cert_dir + "/localhost.crt"),
        read_text_file(cert_dir + "/localhost.key")
    };
}

enum class ConnectionBehavior {
    WithholdResponse,
    RespondOk
};

class LocalHttpsFixture {
public:
    LocalHttpsFixture(
        const TlsMaterial& tls,
        std::vector<ConnectionBehavior> script,
        std::vector<std::uint8_t> response_body = {}
    )
        : script_(std::move(script)),
          response_body_(std::move(response_body)),
          server_ioc_(),
          ssl_ctx_(ssl::context::tls_server),
          acceptor_(server_ioc_)
    {
        ssl_ctx_.use_certificate_chain(asio::buffer(tls.cert_pem));
        ssl_ctx_.use_private_key(asio::buffer(tls.key_pem), ssl::context::pem);

        const asio::ip::tcp::endpoint bind_ep(asio::ip::make_address_v4("127.0.0.1"), 0);
        acceptor_.open(bind_ep.protocol());
        acceptor_.set_option(asio::socket_base::reuse_address(true));
        acceptor_.bind(bind_ep);
        acceptor_.listen();

        port_ = acceptor_.local_endpoint().port();

        do_accept();
        server_thread_ = std::thread([this]() {
            server_ioc_.run();
        });
    }

    ~LocalHttpsFixture() {
        stop();
    }

    LocalHttpsFixture(const LocalHttpsFixture&) = delete;
    LocalHttpsFixture& operator=(const LocalHttpsFixture&) = delete;

    [[nodiscard]] std::string port_string() const {
        return std::to_string(port_);
    }

    [[nodiscard]] std::size_t http_requests_received() const {
        std::lock_guard<std::mutex> lock(notify_mutex_);
        return http_requests_received_;
    }

    [[nodiscard]] bool wait_for_http_requests(
        std::size_t expected_count,
        std::chrono::milliseconds timeout
    ) const {
        std::unique_lock<std::mutex> lock(notify_mutex_);
        return notify_cv_.wait_for(lock, timeout, [&]() {
            return http_requests_received_ >= expected_count;
        });
    }

    void stop() {
        if (stopped_.exchange(true)) {
            return;
        }

        asio::post(server_ioc_, [this]() {
            boost::system::error_code ec;
            acceptor_.close(ec);
            for (const auto& weak_session : sessions_) {
                if (auto session = weak_session.lock()) {
                    session->force_close();
                }
            }
            sessions_.clear();
        });

        if (server_thread_.joinable()) {
            server_thread_.join();
        }
    }

private:
    class Session : public std::enable_shared_from_this<Session> {
    public:
        Session(
            asio::ip::tcp::socket socket,
            ssl::context& ssl_ctx,
            ConnectionBehavior behavior,
            std::vector<std::uint8_t> response_body,
            LocalHttpsFixture& owner
        )
            : stream_(std::move(socket), ssl_ctx),
              behavior_(behavior),
              response_body_(std::move(response_body)),
              owner_(owner)
        {}

        void start() {
            stream_.async_handshake(
                ssl::stream_base::server,
                [self = shared_from_this()](const boost::system::error_code& ec) {
                    self->on_handshake(ec);
                }
            );
        }

        void force_close() {
            boost::system::error_code ec;
            beast::get_lowest_layer(stream_).close(ec);
        }

    private:
        void on_handshake(const boost::system::error_code& ec) {
            if (ec) {
                return;
            }

            http::async_read(
                stream_,
                buffer_,
                req_,
                [self = shared_from_this()](const boost::system::error_code& read_ec, std::size_t) {
                    self->on_read(read_ec);
                }
            );
        }

        void on_read(const boost::system::error_code& ec) {
            if (ec) {
                return;
            }

            owner_.record_http_request();

            if (behavior_ == ConnectionBehavior::WithholdResponse) {
                wait_for_peer_close();
                return;
            }

            res_.version(req_.version());
            res_.result(http::status::ok);
            res_.set(http::field::content_type, "application/sbe");
            res_.set(http::field::connection, "close");
            res_.body().assign(response_body_.begin(), response_body_.end());
            res_.prepare_payload();

            http::async_write(
                stream_,
                res_,
                [self = shared_from_this()](const boost::system::error_code& write_ec, std::size_t) {
                    self->on_write(write_ec);
                }
            );
        }

        void wait_for_peer_close() {
            stream_.async_read_some(
                asio::buffer(drain_buf_),
                [self = shared_from_this()](const boost::system::error_code& ec, std::size_t) {
                    if (!ec) {
                        self->wait_for_peer_close();
                    }
                }
            );
        }

        void on_write(const boost::system::error_code& ec) {
            if (ec) {
                return;
            }

            stream_.async_shutdown(
                [self = shared_from_this()](const boost::system::error_code&) {
                    self->force_close();
                }
            );
        }

        beast::ssl_stream<asio::ip::tcp::socket> stream_;
        beast::flat_buffer buffer_;
        http::request<http::empty_body> req_;
        http::response<http::vector_body<unsigned char>> res_;
        char drain_buf_[64]{};

        ConnectionBehavior behavior_;
        std::vector<std::uint8_t> response_body_;
        LocalHttpsFixture& owner_;
    };

    void do_accept() {
        acceptor_.async_accept(
            [this](const boost::system::error_code& ec, asio::ip::tcp::socket socket) {
                if (ec) {
                    return;
                }

                const ConnectionBehavior behavior =
                    next_script_index_ < script_.size()
                        ? script_[next_script_index_++]
                        : ConnectionBehavior::RespondOk;

                auto session = std::make_shared<Session>(
                    std::move(socket),
                    ssl_ctx_,
                    behavior,
                    response_body_,
                    *this
                );
                sessions_.push_back(session);
                session->start();

                do_accept();
            }
        );
    }

    void record_http_request() {
        {
            std::lock_guard<std::mutex> lock(notify_mutex_);
            ++http_requests_received_;
        }
        notify_cv_.notify_all();
    }

    std::vector<ConnectionBehavior> script_;
    std::vector<std::uint8_t> response_body_;
    std::size_t next_script_index_ = 0;

    asio::io_context server_ioc_;
    ssl::context ssl_ctx_;
    asio::ip::tcp::acceptor acceptor_;
    std::uint16_t port_ = 0;

    std::vector<std::weak_ptr<Session>> sessions_;
    std::thread server_thread_;
    std::atomic<bool> stopped_{false};

    mutable std::mutex notify_mutex_;
    mutable std::condition_variable notify_cv_;
    std::size_t http_requests_received_ = 0;
};

void test_timeout_then_retry_same_client(const TlsMaterial& tls) {
    const std::vector<std::uint8_t> expected_payload = {
        0x11, 0x22, 0x33, 0x44, 0x55, 0x66, 0x77, 0x88, 0x99, 0xAA
    };

    LocalHttpsFixture fixture(
        tls,
        {ConnectionBehavior::WithholdResponse, ConnectionBehavior::RespondOk},
        expected_payload
    );

    BinanceDepthSnapshotClient client(
        "localhost",
        fixture.port_string(),
        std::chrono::milliseconds(400),
        tls.cert_pem
    );

    const auto t1_start = std::chrono::steady_clock::now();
    const RawSnapshotResponse first = client.fetch("BTCUSDT", 100);
    const auto t1_ms = std::chrono::duration_cast<std::chrono::milliseconds>(
        std::chrono::steady_clock::now() - t1_start
    ).count();

    std::cout << "[timeout-then-retry] fetch 1: status=" << md::network::to_string(first.status)
              << ", elapsed=" << t1_ms << " ms\n";

    check(first.status == SnapshotFetchStatus::TimedOut);
    check(first.payload.empty());
    check(fixture.http_requests_received() == 1);

    const auto t2_start = std::chrono::steady_clock::now();
    const RawSnapshotResponse second = client.fetch("BTCUSDT", 100);
    const auto t2_ms = std::chrono::duration_cast<std::chrono::milliseconds>(
        std::chrono::steady_clock::now() - t2_start
    ).count();

    std::cout << "[timeout-then-retry] fetch 2: status=" << md::network::to_string(second.status)
              << ", bytes=" << second.payload.size()
              << ", elapsed=" << t2_ms << " ms\n";

    check(second.status == SnapshotFetchStatus::Success);
    check(second.payload == expected_payload);
    check(fixture.http_requests_received() == 2);
}

void test_cancel_from_other_thread_and_post_cancel_fetch(const TlsMaterial& tls) {
    LocalHttpsFixture fixture(
        tls,
        {ConnectionBehavior::WithholdResponse}
    );

    BinanceDepthSnapshotClient client(
        "localhost",
        fixture.port_string(),
        std::chrono::seconds(5),
        tls.cert_pem
    );

    RawSnapshotResponse first{};

    std::thread fetch_thread([&]() {
        first = client.fetch("BTCUSDT", 100);
    });

    const bool got_get = fixture.wait_for_http_requests(1, std::chrono::seconds(3));
    check(got_get);

    const auto cancel_start = std::chrono::steady_clock::now();
    client.cancel();
    fetch_thread.join();
    const auto cancel_to_join_ms = std::chrono::duration_cast<std::chrono::milliseconds>(
        std::chrono::steady_clock::now() - cancel_start
    ).count();

    std::cout << "[cancel-and-sticky]  fetch 1: status=" << md::network::to_string(first.status)
              << ", cancel_to_join=" << cancel_to_join_ms << " ms\n";

    check(first.status == SnapshotFetchStatus::Cancelled);
    check(first.payload.empty());

    const auto t2_start = std::chrono::steady_clock::now();
    const RawSnapshotResponse second = client.fetch("BTCUSDT", 100);
    const auto t2_ms = std::chrono::duration_cast<std::chrono::milliseconds>(
        std::chrono::steady_clock::now() - t2_start
    ).count();

    std::cout << "[cancel-and-sticky]  fetch 2: status=" << md::network::to_string(second.status)
              << ", elapsed=" << t2_ms << " ms\n";

    check(second.status == SnapshotFetchStatus::Cancelled);
    check(second.payload.empty());
    check(fixture.http_requests_received() == 1);
}

void test_completion_vs_cancel_race(const TlsMaterial& tls) {
    const std::vector<std::uint8_t> expected_payload = {
        0xDE, 0xAD, 0xBE, 0xEF, 0x01, 0x02, 0x03, 0x04
    };

    LocalHttpsFixture fixture(tls, {}, expected_payload);

    constexpr int iterations = 40;
    int success_count   = 0;
    int cancelled_count = 0;

    const auto race_start = std::chrono::steady_clock::now();

    for (int i = 0; i < iterations; ++i) {
        BinanceDepthSnapshotClient client(
            "localhost",
            fixture.port_string(),
            std::chrono::seconds(5),
            tls.cert_pem
        );

        RawSnapshotResponse inflight{};
        std::thread fetch_thread([&]() {
            inflight = client.fetch("BTCUSDT", 100);
        });

        // Vary cancellation timing so both Success and Cancelled outcomes are exercised
        const int delay_us = (i % 5) * 500;
        if (delay_us > 0) {
            std::this_thread::sleep_for(std::chrono::microseconds(delay_us));
        } else {
            std::this_thread::yield();
        }

        client.cancel();
        fetch_thread.join();

        if (inflight.status == SnapshotFetchStatus::Success) {
            check(inflight.payload == expected_payload);
            ++success_count;
        } else {
            check(inflight.status == SnapshotFetchStatus::Cancelled);
            check(inflight.payload.empty());
            ++cancelled_count;
        }

        const RawSnapshotResponse after_cancel = client.fetch("BTCUSDT", 100);
        check(after_cancel.status == SnapshotFetchStatus::Cancelled);
        check(after_cancel.payload.empty());
    }

    const auto total_ms = std::chrono::duration_cast<std::chrono::milliseconds>(
        std::chrono::steady_clock::now() - race_start
    ).count();

    std::cout << "[completion-vs-cancel] iterations=" << iterations
              << ", success=" << success_count
              << ", cancelled=" << cancelled_count
              << ", elapsed=" << total_ms << " ms\n";
}

} // namespace

int main() {
    const TlsMaterial tls = load_test_tls_material();

    test_timeout_then_retry_same_client(tls);
    test_cancel_from_other_thread_and_post_cancel_fetch(tls);
    test_completion_vs_cancel_race(tls);

    std::cout << "All Depth Snapshot Client tests passed!\n";
    return 0;
}