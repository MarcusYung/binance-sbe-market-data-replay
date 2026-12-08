#include <openssl/err.h>
#include <stdexcept>
#include <iostream>
#include <exception>
#include <openssl/tls1.h>
#include <utility>
#include "md/network/binance_sbe_websocket.hpp"

namespace asio = boost::asio;

namespace md::network {

template <class F>
static void ignore_exceptions(F&& f) noexcept {
    try { 
        f();
    } catch (...) {}
}

struct ActiveIoGuard {
    std::mutex& mutex;
    bool& io_active;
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
    bool terminal_ = false;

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
        owner.resolver_.async_resolve(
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
        asio::ip::tcp::resolver::results_type results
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
        if (terminal_ || owner.op_cancelled_) {
            return;
        }

        if (ec) {
            finish(ConnectOutcome::ConnectFailed);
            return;
        }

        if (!SSL_set_tlsext_host_name(owner.ws_.next_layer().native_handle(), owner.host_.c_str())) {
            finish(ConnectOutcome::TlsFailed);
            return;
        }

        owner.ws_.next_layer().set_verify_callback(asio::ssl::host_name_verification(owner.host_));
        owner.ws_.next_layer().async_handshake(asio::ssl::stream_base::client,
            [this](const boost::system::error_code& hs_ec) {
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

        owner.ws_.async_handshake(owner.host_, owner.target_,
            [this](const boost::system::error_code& ws_ec) {
                on_ws_handshake(ws_ec);
            });
    }

    void on_ws_handshake(const boost::system::error_code& ec) {
        if (terminal_ || owner.op_cancelled_) {
            return;
        }

        if (ec) {
            finish(ConnectOutcome::WsHandshakeFailed);
            return;
        }

        terminal_ = true;
        outcome = ConnectOutcome::Connected;
        owner.timer_.cancel();
    }

    // Failure/timeout/cancel helper (closes socket + cancels timer & resolver)
    void finish(ConnectOutcome result) noexcept {
        if (!terminal_) {
            terminal_ = true;
            outcome  = result;
        }
        owner.abort_pending_io();
    }
};

asio::ssl::context BinanceSbeWebSocket::make_ssl_context(
    const std::string& ca_cert_pem,
    bool& init_failed
) {
    asio::ssl::context ctx(asio::ssl::context::tls_client);
    boost::system::error_code ec;

    if (!ca_cert_pem.empty()) {
        ctx.add_certificate_authority(asio::buffer(ca_cert_pem), ec);
    } else {
        ctx.set_default_verify_paths(ec);
    }

    if (!ec) {
        ctx.set_verify_mode(asio::ssl::verify_peer, ec);
    }

    if (ec) {
        init_failed = true;
    }

    return ctx;
}

// Constructor
BinanceSbeWebSocket::BinanceSbeWebSocket(
    std::string host,
    std::string port,
    std::string target,
    std::string api_key,
    std::chrono::milliseconds connect_timeout,
    std::string ca_cert_pem
)
    : host_(std::move(host)),
      port_(std::move(port)),
      target_(std::move(target)),
      api_key_(std::move(api_key)),
      connect_timeout_(connect_timeout),
      ca_cert_pem_(std::move(ca_cert_pem)),
      tls_init_failed_(false),
      ioc_(),
      ctx_(make_ssl_context(ca_cert_pem_, tls_init_failed_)),
      timer_(ioc_),
      resolver_(ioc_),
      ws_(ioc_, ctx_)
{}

BinanceSbeWebSocket::~BinanceSbeWebSocket() = default;

void BinanceSbeWebSocket::connect() {
    if (tls_init_failed_) {
        throw std::runtime_error("WebSocket TLS context init failed");
    }

    {
        std::lock_guard<std::mutex> lock(state_mutex_);
        if (cancelled_) {
            throw std::runtime_error("Connection cancelled");
        }
        op_cancelled_ = false;
        ioc_.restart();
        io_active_ = true;
        cancel_posted_ = false;
    }

    ActiveIoGuard active_guard{state_mutex_, io_active_};

    // Add the API-key header
    ws_.set_option(boost::beast::websocket::stream_base::decorator(
        [this](boost::beast::websocket::request_type& req) {
            req.set("X-MBX-APIKEY", this->api_key_);
        }
    ));

    ConnectOp op{*this};
    asio::post(ioc_, [&op]() {
        op.start();
    });

    std::exception_ptr first_exception;
    drain_ioc(first_exception);
    if (first_exception) {
        std::rethrow_exception(first_exception);
    }

    if (op.outcome == ConnectOutcome::Connected) {
        return;
    } 

    if (op_cancelled_ || op.outcome == ConnectOutcome::Cancelled) {
        throw std::runtime_error("WebSocket connect cancelled");
    }

    switch (op.outcome) {
        case ConnectOutcome::TimedOut:
            throw std::runtime_error("WebSocket connect timed out");
        case ConnectOutcome::ResolveFailed:
            throw std::runtime_error("WebSocket DNS resolve failed");
        case ConnectOutcome::ConnectFailed:
            throw std::runtime_error("WebSocket TCP connect failed");
        case ConnectOutcome::TlsFailed:
            throw std::runtime_error("WebSocket TLS handshake failed");
        case ConnectOutcome::WsHandshakeFailed:
            throw std::runtime_error("WebSocket handshake failed");
        default:
            throw std::runtime_error("WebSocket connect failed");
    }
}

WsReadStatus BinanceSbeWebSocket::read_into_buffer() noexcept {
    try {
        {
            std::lock_guard<std::mutex> lock(state_mutex_);
            if (cancelled_) {
                return WsReadStatus::Cancelled;
            }
            op_cancelled_  = false;
            ioc_.restart();
            io_active_     = true;
            cancel_posted_ = false;
        }

        ActiveIoGuard active_guard{state_mutex_, io_active_};
        WsReadStatus status = WsReadStatus::Error;

        ws_.async_read(buffer_, [&](const boost::system::error_code& read_ec, std::size_t) {
            if(op_cancelled_) {
                buffer_.consume(buffer_.size());
                status = WsReadStatus::Cancelled;
            } else if (read_ec) {
                buffer_.consume(buffer_.size());
                status = WsReadStatus::Error;
            } else {
                status = WsReadStatus::Success;
            }
        });

        std::exception_ptr first_exception;
        drain_ioc(first_exception);
        if (first_exception) {
            buffer_.consume(buffer_.size());
            return WsReadStatus::Error;
        }

        return status;
    } catch (...) {
        buffer_.consume(buffer_.size());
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
        op_cancelled_  = false;
        ioc_.restart();
        io_active_     = true;
        cancel_posted_ = false;
    }

    ActiveIoGuard active_guard{state_mutex_, io_active_};

    bool done = false;
    boost::system::error_code close_ec;
    std::exception_ptr first_exception;

    try {
        // Bound graceful WebSocket close handshake to 2 seconds
        timer_.expires_after(std::chrono::seconds(2));
        timer_.async_wait([&](const boost::system::error_code& timer_ec) {
            if (!timer_ec && !done) {
                abort_pending_io();
            }
        });

        // Initiate graceful WebSocket close handshake
        ws_.async_close(
            boost::beast::websocket::close_code::normal,
            [&](const boost::system::error_code& ec) {
                done     = true;
                close_ec = ec;
                ignore_exceptions([&] { timer_.cancel(); });
            }
        );

    } catch (...) {
        first_exception = std::current_exception();
        op_cancelled_ = true;
        abort_pending_io();
    }

    drain_ioc(first_exception);

    // Ensure the underlying TCP socket is closed even if handshake timed out or failed
    ignore_exceptions([&] {
        boost::system::error_code ec;
        ws_.next_layer().next_layer().close(ec);
    });

    if (first_exception) {
        std::rethrow_exception(first_exception);
    }

    if (!close_ec || close_ec == asio::ssl::error::stream_truncated) {
        std::cout << "WebSocket closed normally\n";
        return;
    }

    if (!op_cancelled_) {
        std::cerr << "WebSocket closed with error: " << close_ec.message() << '\n';
    }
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
    ignore_exceptions([&] { timer_.cancel(); });
    ignore_exceptions([&] { resolver_.cancel(); });
    ignore_exceptions([&] {
        boost::system::error_code ec;
        ws_.next_layer().next_layer().close(ec);
    });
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

} // md::network