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
#include <stdexcept>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include <boost/asio.hpp>
#include <boost/asio/ssl.hpp>
#include <boost/beast/core.hpp>
#include <boost/beast/http.hpp>
#include <boost/beast/ssl.hpp>
#include <boost/beast/websocket.hpp>
#include <boost/beast/websocket/ssl.hpp>

#include "md/network/binance_sbe_websocket.hpp"
#include "md/transport/frame.hpp"
#include "test_utils.hpp"

namespace asio  = boost::asio;
namespace ssl   = boost::asio::ssl;
namespace beast = boost::beast;
namespace http  = boost::beast::http;
namespace ws    = boost::beast::websocket;

using md::network::BinanceSbeWebSocket;
using md::network::WsReadStatus;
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

enum class WsServerMode {
    UpgradeAndStaySilent,
    StallUpgrade,
    SendOneBinaryFrame
};

class LocalWssFixture {
public:
    LocalWssFixture(
        const TlsMaterial& tls,
        WsServerMode mode,
        std::vector<std::uint8_t> binary_payload = {}
    )
        : mode_(mode),
          binary_payload_(std::move(binary_payload)),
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

    ~LocalWssFixture() {
        stop();
    }

    LocalWssFixture(const LocalWssFixture&) = delete;
    LocalWssFixture& operator=(const LocalWssFixture&) = delete;

    [[nodiscard]] std::string port_string() const {
        return std::to_string(port_);
    }

    [[nodiscard]] std::size_t stage_reached_count() const {
        std::lock_guard<std::mutex> lock(notify_mutex_);
        return stage_reached_count_;
    }

    [[nodiscard]] bool wait_for_stage(
        std::size_t expected_count,
        std::chrono::milliseconds timeout
    ) const {
        std::unique_lock<std::mutex> lock(notify_mutex_);
        return notify_cv_.wait_for(lock, timeout, [&]() {
            return stage_reached_count_ >= expected_count;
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
            WsServerMode mode,
            std::vector<std::uint8_t> binary_payload,
            LocalWssFixture& owner
        )
            : ws_(std::move(socket), ssl_ctx),
              mode_(mode),
              binary_payload_(std::move(binary_payload)),
              owner_(owner)
        {}

        void start() {
            ws_.next_layer().async_handshake(
                ssl::stream_base::server,
                [self = shared_from_this()](const boost::system::error_code& ec) {
                    self->on_tls_handshake(ec);
                }
            );
        }

        void force_close() {
            boost::system::error_code ec;
            beast::get_lowest_layer(ws_).close(ec);
        }

    private:
        void on_tls_handshake(const boost::system::error_code& ec) {
            if (ec) {
                return;
            }

            if (mode_ == WsServerMode::StallUpgrade) {
                http::async_read(
                    ws_.next_layer(),
                    http_buf_,
                    http_req_,
                    [self = shared_from_this()](
                        const boost::system::error_code& read_ec,
                        std::size_t
                    ) {
                        self->on_stalled_upgrade_request(read_ec);
                    }
                );
                return;
            }

            ws_.async_accept(
                [self = shared_from_this()](const boost::system::error_code& accept_ec) {
                    self->on_ws_accept(accept_ec);
                }
            );
        }

        void on_stalled_upgrade_request(const boost::system::error_code& ec) {
            if (ec) {
                return;
            }

            // Record that TLS completed and HTTP Upgrade arrived, then withhold 101 response
            owner_.record_stage_reached();
            wait_for_raw_close();
        }

        void on_ws_accept(const boost::system::error_code& ec) {
            if (ec) {
                return;
            }

            owner_.record_stage_reached();

            if (mode_ == WsServerMode::UpgradeAndStaySilent) {
                wait_for_ws_close();
                return;
            }

            ws_.binary(true);
            ws_.async_write(
                asio::buffer(binary_payload_),
                [self = shared_from_this()](
                    const boost::system::error_code& write_ec,
                    std::size_t
                ) {
                    if (!write_ec) {
                        self->wait_for_ws_close();
                    }
                }
            );
        }

        void wait_for_raw_close() {
            ws_.next_layer().async_read_some(
                asio::buffer(raw_drain_),
                [self = shared_from_this()](const boost::system::error_code& ec, std::size_t) {
                    if (!ec) {
                        self->wait_for_raw_close();
                    }
                }
            );
        }

        void wait_for_ws_close() {
            ws_.async_read(
                ws_drain_buf_,
                [self = shared_from_this()](const boost::system::error_code& ec, std::size_t) {
                    if (!ec) {
                        self->ws_drain_buf_.consume(self->ws_drain_buf_.size());
                        self->wait_for_ws_close();
                    }
                }
            );
        }

        ws::stream<beast::ssl_stream<asio::ip::tcp::socket>> ws_;
        beast::flat_buffer http_buf_;
        http::request<http::empty_body> http_req_;
        beast::flat_buffer ws_drain_buf_;
        char raw_drain_[64]{};

        WsServerMode mode_;
        std::vector<std::uint8_t> binary_payload_;
        LocalWssFixture& owner_;
    };

    void do_accept() {
        acceptor_.async_accept(
            [this](const boost::system::error_code& ec, asio::ip::tcp::socket socket) {
                if (ec) {
                    return;
                }

                auto session = std::make_shared<Session>(
                    std::move(socket),
                    ssl_ctx_,
                    mode_,
                    binary_payload_,
                    *this
                );
                sessions_.push_back(session);
                session->start();

                do_accept();
            }
        );
    }

    void record_stage_reached() {
        {
            std::lock_guard<std::mutex> lock(notify_mutex_);
            ++stage_reached_count_;
        }
        notify_cv_.notify_all();
    }

    WsServerMode mode_;
    std::vector<std::uint8_t> binary_payload_;

    asio::io_context server_ioc_;
    ssl::context ssl_ctx_;
    asio::ip::tcp::acceptor acceptor_;
    std::uint16_t port_ = 0;

    std::vector<std::weak_ptr<Session>> sessions_;
    std::thread server_thread_;
    std::atomic<bool> stopped_{false};

    mutable std::mutex notify_mutex_;
    mutable std::condition_variable notify_cv_;
    std::size_t stage_reached_count_ = 0;
};

void test_cancel_pending_read_lets_producer_join(const TlsMaterial& tls) {
    LocalWssFixture fixture(tls, WsServerMode::UpgradeAndStaySilent);

    BinanceSbeWebSocket client(
        "localhost",
        fixture.port_string(),
        "/ws/btcusdt@depth",
        "test-api-key",
        std::chrono::seconds(5),
        tls.cert_pem
    );

    std::mutex ready_mutex;
    std::condition_variable ready_cv;
    bool entering_read = false;

    WsReadStatus read_status = WsReadStatus::Error;
    bool connect_failed      = false;

    std::thread producer([&]() {
        try {
            client.connect();
            {
                std::lock_guard<std::mutex> lock(ready_mutex);
                entering_read = true;
            }
            ready_cv.notify_all();

            md::transport::Frame<256> frame{};
            read_status = client.read(frame);
        } catch (...) {
            connect_failed = true;
            {
                std::lock_guard<std::mutex> lock(ready_mutex);
                entering_read = true;
            }
            ready_cv.notify_all();
        }
    });

    const bool upgraded = fixture.wait_for_stage(1, std::chrono::seconds(3));
    check(upgraded);

    {
        std::unique_lock<std::mutex> lock(ready_mutex);
        const bool reached_read = ready_cv.wait_for(
            lock, std::chrono::seconds(3), [&]() { return entering_read; }
        );
        check(reached_read);
    }

    // Give the producer thread a brief moment to park inside async_read
    std::this_thread::sleep_for(std::chrono::milliseconds(20));

    const auto cancel_start = std::chrono::steady_clock::now();
    client.cancel();
    producer.join();
    const auto cancel_to_join_ms = std::chrono::duration_cast<std::chrono::milliseconds>(
        std::chrono::steady_clock::now() - cancel_start
    ).count();

    std::cout << "[ws-cancel-read]    status=" << md::network::to_string(read_status)
              << ", cancel_to_join=" << cancel_to_join_ms << " ms\n";

    check(!connect_failed);
    check(read_status == WsReadStatus::Cancelled);

    // Sticky cancellation: a later read must return Cancelled immediately
    md::transport::Frame<256> second_frame{};
    const WsReadStatus second_status = client.read(second_frame);
    check(second_status == WsReadStatus::Cancelled);

    client.close();
}

void test_stalled_upgrade_cancel_and_timeout(const TlsMaterial& tls) {
    // Cancel during stalled WebSocket upgrade
    {
        LocalWssFixture fixture(tls, WsServerMode::StallUpgrade);

        BinanceSbeWebSocket client(
            "localhost",
            fixture.port_string(),
            "/ws/btcusdt@depth",
            "test-api-key",
            std::chrono::seconds(5),
            tls.cert_pem
        );

        std::string connect_error;
        std::thread producer([&]() {
            try {
                client.connect();
            } catch (const std::exception& e) {
                connect_error = e.what();
            }
        });

        const bool upgrade_received = fixture.wait_for_stage(1, std::chrono::seconds(3));
        check(upgrade_received);

        const auto cancel_start = std::chrono::steady_clock::now();
        client.cancel();
        producer.join();
        const auto cancel_to_join_ms = std::chrono::duration_cast<std::chrono::milliseconds>(
            std::chrono::steady_clock::now() - cancel_start
        ).count();

        std::cout << "[ws-stalled-cancel] error=\"" << connect_error
                  << "\", cancel_to_join=" << cancel_to_join_ms << " ms\n";

        check(!connect_error.empty());
        check(connect_error.find("cancelled") != std::string::npos);

        md::transport::Frame<256> frame{};
        const WsReadStatus after_cancel = client.read(frame);
        check(after_cancel == WsReadStatus::Cancelled);
        client.close();
    }

    // Timeout during stalled WebSocket upgrade
    {
        LocalWssFixture fixture(tls, WsServerMode::StallUpgrade);

        BinanceSbeWebSocket client(
            "localhost",
            fixture.port_string(),
            "/ws/btcusdt@depth",
            "test-api-key",
            std::chrono::milliseconds(400),
            tls.cert_pem
        );

        const auto t_start = std::chrono::steady_clock::now();
        std::string connect_error;
        try {
            client.connect();
        } catch (const std::exception& e) {
            connect_error = e.what();
        }
        const auto elapsed_ms = std::chrono::duration_cast<std::chrono::milliseconds>(
            std::chrono::steady_clock::now() - t_start
        ).count();

        std::cout << "[ws-stalled-timeout] error=\"" << connect_error
                  << "\", elapsed=" << elapsed_ms << " ms\n";

        check(fixture.stage_reached_count() == 1);
        check(connect_error.find("timed out") != std::string::npos);
        client.close();
    }
}

void test_receive_binary_frame_and_close_returns(const TlsMaterial& tls) {
    const std::vector<std::uint8_t> expected = {0xAA, 0xBB, 0xCC, 0xDD, 0x11, 0x22};
    LocalWssFixture fixture(tls, WsServerMode::SendOneBinaryFrame, expected);

    BinanceSbeWebSocket client(
        "localhost",
        fixture.port_string(),
        "/ws/btcusdt@depth",
        "test-api-key",
        std::chrono::seconds(5),
        tls.cert_pem
    );

    client.connect();

    md::transport::Frame<256> frame{};
    const WsReadStatus status = client.read(frame);

    check(status == WsReadStatus::Success);
    check(frame.frame_type == md::transport::FrameType::Binary);
    check(frame.payload_size == expected.size());
    for (std::size_t i = 0; i < expected.size(); ++i) {
        check(frame.payload[i] == static_cast<std::byte>(expected[i]));
    }

    client.close();
    std::cout << "[ws-binary-frame]   bytes=" << frame.payload_size << ", clean close ok\n";
}

} // namespace

int main() {
    const TlsMaterial tls = load_test_tls_material();

    test_cancel_pending_read_lets_producer_join(tls);
    test_stalled_upgrade_cancel_and_timeout(tls);
    test_receive_binary_frame_and_close_returns(tls);

    std::cout << "All WebSocket tests passed!\n";
    return 0;
}