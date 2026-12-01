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

enum class ConnectOutcome {
    Pending,
    Connected,
    TimedOut,
    Cancelled,
    ResolveFailed,
    ConnectFailed,
    TlsFailed,
    WsHandshakeFailed
};

struct BinanceSbeWebSocket::ConnectOp {
    BinanceSbeWebSocket& owner;
    ConnectOutcome outcome = ConnectOutcome::Pending;
    bool terminal = false;

    void start() {
        if (owner.op_cancelled_) {
            finish(ConnectOutcome::Cancelled);
            return;
        }

        // Arm whole-connect deadline timer
        owner.timer_.expires_after(owner.connect_timeout_);
        owner.timer_.async_wait(
            [this](const boost::system::error_code& ec) {
                on_timeout(ec);
            }
        );

        // Starts DNS resolve
        onwer.resolver_.async_resolve(
            owner.host_,
            owner.port_,
            [this](
                const boost::system::error_code& ec,
                asio::ip::tcp::resolver::results_type results
            ) {
                on_resolve(ec, std::move(results));
            }
        );
    }

    void on_timeout(const boost::system::error_code& ec) {
        if (ec || terminal_) {
            return;
        }

        finish(ConnectOutcome::TimedOut);
    }

    void on_resolve(
        const boost::system::error_code& ec,
        aiso::ip::tcp::resolver::results_type results
    ) {
        if (terminal_ || owner.op_cancelled_) {
            return;
        }

        if (ec) {
            finish(ConnectOutcome::ResolveFailed);
            return;
        }

        asio::async_connect(
            owner.ws_.next_layer().next_layer(),
            results,
            [this](const boost::system::error_code& connect_ec,
                   const asio::ip::tcp::endpoint& ep) {
                    on_connect(connect_ec, ep);
            }
        );
    }

    void on_connect(
        const boost::system::error_code& ec,
        const asio::ip::tcp::endpoint&
    ) {
        if (terminal || owner.op_cancelled_) {
            return;
        }

        if (ec) {
            finish(ConnectOutcome::ResolveFailed);
            return;
        }

        if (!SSL_set_tlsext_host_name(owner.ws_.next_layer().native_handle(), owner.host_.c_str())) {
            finish(ConnectOutcome::TlsFailed);
            return;
        }

        owner.ws_.next_layer().set_verify_callback(asio::ssl::host_name_verification(owner.host_));
        owner.ws_.next_layer().async_handshake(asio::ssl::stream_base::client,
            [this](const boost::system::errorcode& hs_ec) {
                on_tls_handshake(hs_ec);
            });
    }

    void on_tls_handshake(const boost::system::error_code& ec) {
        if (terminal_ || owner.op_cancelled_) {
            return;
        }

        if (ec) {
            finish(ConnectOutcome::TlsFailed);
            return;
        }

        
    }
}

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

    if (tls_init_failed_) {
        throw std::runtime_error("WebSocket TLS context init failed");
    }

    // Add the API-key header
    ws_.set_option(boost::beast::websocket::stream_base::decorator(
        [this](boost::beast::websocket::request_type& req) {
            req.set("X-MBX-APIKEY", this->api_key_);
        }
    ));

    auto start() = [] () {
        if (op_cancelled_) {
            outcome = ConnectOutcome::Cancelled;
            return;
        }

        timer_.expires_after(connect_timeout_);
        timer_.async_wait(
            () [] {
                !terminal = true;
                outcome = ConnectOutcome::TimedOut;
                abort_pending_io();
            }
        )

        resolver_.async_resolve(host_, port_, 
            [self = shared_from_this()](const auto)
        
        
        );


    }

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

void BinanceSbeWebSocket::on_cancel() noexcept {
    op_cancelled_ = true;
    abort_pending_io();
}

void BinanceSbeWebSocket::abort_pending_io() noexcept {
    ignore_exceptions(timer_.cancel());
    ignore_exceptions(resolver_.cancel());

    boost::system::error_code ec;
    ignore_exceptions(ws_.next_layer().next_layer().close(ec));
}

void BinanceSbeWebSocket::drain_ioc(std::exception_ptr& first_exception) noexcept {
    while (true) {
        try {
            ioc_.run();
            break;
        } catch (...) {
            if (!first_exception) {
                first_exception = std::current_exception();
                op_cancelled_ = true;
                abort_pending_io();
            }
        }
    }
}

template <class F>
static void ignore_exceptions(F&& f) noexcept {
    try { f(); } catch (...) {}
}

} // md::network