#include <openssl/err.h>
#include <stdexcept>
#include <iostream>

#include "md/network/binance_sbe_websocket.hpp"

namespace asio = boost::asio;

namespace md::network {

struct ActiveIoGuard {
    std::mutex& mutex;
    bool& op_active;
    ~ActiveIoGuard() {
        std::lock_guard<std::mutex> lock(mutex);
        io_active = false;
    }
};

// Constructor
BinanceSbeWebSocket::BinanceSbeWebSocket(
    std::string host,
    std::string port,
    std::string target,
    std::string api_key,
    std::chrono::milliseconds connect_timeout)
    : host_(std::move(host)),
      port_(std::move(port)),
      target_(std::move(target)),
      api_key_(std::move(api_key)),
      connect_timeout_(connect_timeout),
      ioc_(),
      ctx_(boost::asio::ssl::context::tls_client),
      ws_(ioc_, ctx_)
{
    ctx_.set_default_verify_paths();
}

BinanceSbeWebSocket::~BinanceSbeWebSocket() = default;

void BinanceSbeWebSocket::connect() {
    // resolver translate human-readable web addresses into computer-readable IP addresses
    boost::asio::ip::tcp::resolver resolver(ioc_);

    // TSL Hostname verficiation config
    ws_.next_layer().set_verify_callback(boost::asio::ssl::host_name_verification(host_));
    ws_.next_layer().set_verify_mode(boost::asio::ssl::verify_peer);

    // Configure SNI so that the server know which certificate to serve
    if (!SSL_set_tlsext_host_name(ws_.next_layer().native_handle(), host_.c_str())) {
        boost::system::error_code ec{static_cast<int>(::ERR_get_error()),
            boost::asio::error::get_ssl_category()};
        throw std::runtime_error("Failed to set SNI: " + ec.message());
    }

    // Add the API-key header
    ws_.set_option(boost::beast::websocket::stream_base::decorator(
        [this](boost::beast::websocket::request_type& req) {
            req.set("X-MBX-APIKEY", this->api_key_);
        }
    ));

    // Checks cancelled_ and restarts ioc_ before launching an async operation
    auto prepare_step = [&]() -> bool {
        std::lock_guard<std::mutex> lock(state_mutex_);
        if (cancelled_) {
            return false;
        }
        ioc_.restart();
        return true;
    };

    // Runs ioc_ for at most onnect_timeout_; cancels pending operations if timed out or stopped
    auto run_step = [&](bool& completed) -> bool {
        boost::system::error_code close_ec;

        ioc_.run_for(connect_timeout_);
        if (!completed) {
            resolver.cancel();
            ws_.next_layer().next_layer().close(close_ec);
            ioc_.restart();
            ioc_.run_for(std::chrono::milliseconds(50));
            return false;
        }
        std::lock_guard<std::mutex> lock(state_mutex_);
        return !cancelled_;
    };

    // Async DNS Resolve
    boost::system::error_code ec;
    asio::ip::tcp::resolver::results_type dns_results;
    bool done = false;

    if (!prepare_step()) throw std::runtime_error("DNS resolve fail");
    resolver.async_resolve(
        host_,
        port_,
        [&] (const boost::system::error_code& res_ec,
             asio::ip::tcp::resolver::results_type results) {
                ec = res_ec;
                dns_results = std::move(results);
                done = true;
            }
    );
    if (!run_step(done) || ec) throw std::runtime_error("DNS resolve fail");

    // Async TCP Connect
    if (!prepare_step() || ec) throw std::runtime_error("TCP connection fail");
    done = false;

    asio::async_connect(
        ws_.next_layer().next_layer(),
        dns_results,
        [&] (const boost::system::error_code& conn_ec, const asio::ip::tcp::endpoint&) {
            ec   = conn_ec;
            done = true; 
        }
    );

    if (!run_step(done) || ec) throw std::runtime_error("TCP connection fail");

    // Async TLS Handshake
    if (!prepare_step()) throw std::runtime_error("TLS Handshake fail");
    done = false;

    ws_.next_layer().async_handshake(
        asio::ssl::stream_base::client,
        [&](const boost::system::error_code& hs_ec) {
            ec   = hs_ec;
            done = true;
        }
    );

    if (!run_step(done) || ec) throw std::runtime_error("TLS Handshake fail");

    // Async WebSocket Handshake
    if (!prepare_step()) throw std::runtime_error("WebSocket Handshake fail");
    done = false;

    ws_.async_handshake(
        host_,
        target_,
        [&](const boost::system::error_code& ws_ec) {
            ec   = ws_ec;
            done = true;
        }
    );

    if (!run_step(done) || ec) throw std::runtime_error("WebSocket Handshake fail");

}

WsReadStatus BinanceSbeWebSocket::read_into_buffer() noexcept {
    try {
        {
            std::lock_guard<std::mutex> lock(state_mutex_);
            if (cancelled_) {
                return WsReadStatus::Cancelled;
            }
            ioc_.restart();
        }

        boost::system::error_code ec;
        bool done = false;

        ws_.async_read(
            buffer_,
            [&] (const boost::system::error_code& read_ec, std::size_t) {
                ec   = read_ec;
                done = true;
            }
        );

        // Blocks until a frame arrives OR cancel() calls ioc_.stop()
        ioc_.run();

        if (!done) {
            boost::system::error_code close_ec;
            ws_.next_layer().next_layer().close(close_ec);
            ioc_.restart();
            ioc_.run_for(std::chrono::milliseconds(50));
            return WsReadStatus::Cancelled;
        }

        {
            std::lock_guard<std::mutex> lock(state_mutex_);
            if (cancelled_) {
                return WsReadStatus::Cancelled;
            }
        }

        if (ec) {
            return WsReadStatus::Error;
        }

        return WsReadStatus::Success;
    } catch (...) {
        return WsReadStatus::Error;
    }
}

void BinanceSbeWebSocket::close() {
    {
        std::lock_guard<std::mutex> lock(state_mutex_);
        if (cancelled_ || !ws_.next_layer().next_layer().is_open()) {
            boost::system::error_code ec;
            ws_.next_layer().next_layer().close(ec);
            return;
        }
        ioc_.restart();
    }

    boost::system::error_code ec;
    bool done = false;

    ws_.async_close(
        boost::beast::websocket::close_code::normal,
        [&](const boost::system::error_code& close_ec) {
            ec   = close_ec;
            done = true;
        }
    );

    ioc_.run_for(std::chrono::seconds(2));
    
    if (!done) {
        boost::system::error_code close_ec;
        ws_.next_layer().next_layer().close(close_ec);
        ioc_.restart();
        ioc_.run_for(std::chrono::milliseconds(50));
        return;
    }

    if (!ec || ec == boost::asio::ssl::error::stream_truncated) {
        std::cout << "WebSocket closed normally\n";
        return;
    }

    std::cerr << "WebSocket closed with error: " << ec.message() << '\n';
}

void BinanceSbeWebSocket::cancel() noexcept {
    std::lock_guard<std::mutex> lock(state_mutex_);
    cancelled_ = true;
    if (io_active_ && !cancel_posted_) {
        cancel_posted_ = true;
        try {
            asio::post(ioc_.get_executor(), [this]() noexcept {
                on_cancel();
            });
        } catch (...) {}
    }
}

void on_cancel() noexcept {
    op_cancelled_ = true;
    abort_pending_io();
}

void abort_pending_io() noexcept {
    ignore_exceptions(timer_.cancel());
    ignore_exceptions(resolver_.cancel());

    boost::system::error_code ec;
    ignore_exceptions(ws_.next_layer().next_layer().close(ec));
}

template <class F>
static void ignore_exceptions(F&& f) noexcept {
    try { f(); } catch (...) {}
}

} // md::network