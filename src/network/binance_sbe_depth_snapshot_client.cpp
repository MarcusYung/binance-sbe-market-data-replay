#include <iostream>
#include <chrono>
#include <openssl/tls1.h>
#include <utility>  
#include <memory>
#include <stdexcept>
#include <exception>

#include <boost/asio.hpp>
#include <boost/asio/ssl.hpp>
#include <boost/beast/core.hpp>
#include <boost/beast/http.hpp>
#include <boost/beast/ssl.hpp>

#include "spot_sbe/DepthResponse.h"

#include "md/network/binance_sbe_depth_snapshot_client.hpp"

namespace asio  = boost::asio;
namespace ssl   = boost::asio::ssl;
namespace beast = boost::beast;
namespace http  = boost::beast::http;

namespace md::network {

class BinanceDepthSnapshotClient::FetchOperation
    : public std::enable_shared_from_this<FetchOperation> {

public:
    FetchOperation(
        std::string host,
        std::string port,
        std::string target,
        std::chrono::milliseconds timeout,
        std::string ca_cert_pem
    )
        : host_(std::move(host)),
          port_(std::move(port)),
          target_(std::move(target)),
          timeout_(timeout),
          ca_cert_pem_(std::move(ca_cert_pem)),
          tls_init_failed_(false),
          ioc_(),
          ctx_(make_ssl_context(ca_cert_pem_, tls_init_failed_)),
          deadline_timer_(ioc_),
          resolver_(ioc_),
          stream_(ioc_, ctx_)
    {}

    // Drives the fetch operation to completion on the calling thread
    RawSnapshotResponse run() {
        asio::post(ioc_, [self = shared_from_this()]() {
            self->start();
        });

        std::exception_ptr first_exception;
        
        // Drain all handlers. Keep only the first exception; ignore any that cleanup throws.
        while (true) {
            try {
                ioc_.run();
                break;
            } catch (...) {
                if (!first_exception) {
                    first_exception = std::current_exception();
                    terminal_ = true;
                    abort_pending_io();
                }
            }
        }

        if (first_exception) {
            std::rethrow_exception(first_exception);
        }
        
        return std::move(result_);
    }

    // Thread-safe cancellation entry point invoked by client::cancel()
    void request_cancel() noexcept {
        try{
            asio::post(ioc_.get_executor(), [weak_self = weak_from_this()]() {
                if (auto self = weak_self.lock()) {
                    self->on_cancel();
                }
            });
        } catch (...) {
            // Keep noexcept guarantee if posting fails under memory pressure
        }
    }

private:

    static ssl::context make_ssl_context(
        const std::string& ca_cert_pem,
        bool& init_failed
    ) {
        ssl::context ctx(ssl::context::tls_client);
        boost::system::error_code ec;

        if (!ca_cert_pem.empty()) {
            ctx.add_certificate_authority(asio::buffer(ca_cert_pem), ec);
        } else {
            ctx.set_default_verify_paths(ec);
        }

        if (!ec) {
            ctx.set_verify_mode(ssl::verify_peer, ec);
        }

        if (ec) {
            init_failed = true;
        }

        return ctx;
    }

    // Arms the whole-fetch deadline and starts DNS resolution
    void start() {

        if (terminal_) {
            return;
        }

        if (tls_init_failed_) {
            finish_failure(SnapshotFetchStatus::TlsFailure);
            return;
        }

        deadline_timer_.expires_after(timeout_);
        deadline_timer_.async_wait(
            [self = shared_from_this()](const auto& ec) {
                self->on_timeout(ec);
            }
        );

        resolver_.async_resolve(
            host_,
            port_,
            [self = shared_from_this()](const auto& ec, auto results) {
                self->on_resolve(ec, std::move(results));
            }
        );
    }

    // Handles whole-fetch deadline expiration
    void on_timeout(const boost::system::error_code& ec) {
        if (ec) {
            return;
        }
        finish_with_abort(SnapshotFetchStatus::TimedOut);
    }

    // Handles client cancellation on the fetch executor
    void on_cancel() {
        finish_with_abort(SnapshotFetchStatus::Cancelled);
    }

    // Handles async DNS resolution and starts TCP connect
    void on_resolve(
        const boost::system::error_code& ec,
        asio::ip::tcp::resolver::results_type results
    ) {
        if (terminal_) return;

        if (ec) {
            finish_failure(SnapshotFetchStatus::ResolveFailure);
            return;
        }

        beast::get_lowest_layer(stream_).async_connect(
            results,
            [self = shared_from_this()] (
                const auto& connect_ec, 
                const asio::ip::tcp::resolver::results_type::endpoint_type& endpoint
            ) {
                self->on_connect(connect_ec, endpoint);
            }
        );
    }

    // Handles async TCP connect, configures SNI/hostname verification, and starts TLS handshake
    void on_connect(
        const boost::system::error_code& ec,
        const asio::ip::tcp::resolver::results_type::endpoint_type&
    ) {
        if (terminal_) return;

        if (ec) {
            finish_failure(SnapshotFetchStatus::ConnectFailure);
            return;
        }

        if (!SSL_set_tlsext_host_name(stream_.native_handle(), host_.c_str())) {
            finish_failure(SnapshotFetchStatus::TlsFailure);
            return;
        }

        stream_.set_verify_callback(ssl::host_name_verification(host_));

        stream_.async_handshake(
            asio::ssl::stream_base::client,
            [self = shared_from_this()] (const boost::system::error_code& hs_ec) {
                self->on_handshake(hs_ec);
            }
        );
    }

    // Handles async TLS handshake and sends the HTTP GET request
    void on_handshake(const boost::system::error_code& ec){
        if (terminal_) {
            return;
        }

        if (ec) {
            finish_failure(SnapshotFetchStatus::TlsFailure);
            return;
        }

        req_.method(http::verb::get);
        req_.target(target_);
        req_.version(11);
        req_.set(http::field::host, host_);
        req_.set(http::field::user_agent, "MD_Client");

        const std::string sbe_schema_header = 
            std::to_string(spot_sbe::DepthResponse::sbeSchemaId()) + ":" + 
            std::to_string(spot_sbe::DepthResponse::sbeSchemaVersion());

        req_.set("Accept", "application/sbe");
        req_.set("X-MBX-SBE", sbe_schema_header);
        req_.set(http::field::connection, "close");

        http::async_write(
            stream_,
            req_,
            [self = shared_from_this()] (
                const boost::system::error_code& write_ec, 
                std::size_t bytes_transferred
            ) {
                self->on_write(write_ec, bytes_transferred);
            }
        );
    }

    // Handles async HTTP write completion and starts reading the HTTP response
    void on_write(const boost::system::error_code& ec, std::size_t) {
        if (terminal_) return;

        if (ec) {
            finish_failure(SnapshotFetchStatus::WriteFailure);
            return;
        }

        http::async_read(
            stream_,
            buffer_,
            res_,
            [self = shared_from_this()](const auto& read_ec, std::size_t bytes_transferred) {
                self->on_read(read_ec, bytes_transferred);
            }
        );
    }

    // Validates the HTTP response, commits Success, and performs bounded TLS shutdown
    void on_read(const boost::system::error_code& ec, std::size_t) {
        if (terminal_) return;

        if (ec) {
            finish_failure(SnapshotFetchStatus::ReadFailure);
            return;
        }

        if (res_.result() != http::status::ok) {
            std::cerr << "HTTP Bad Status: " << res_.result_int() << '\n';
            finish_failure(SnapshotFetchStatus::HttpFailure);
            return;
        }

        const auto it = res_.find(http::field::content_type);
        if (it == res_.end() || !it->value().starts_with("application/sbe")) {
            finish_failure(SnapshotFetchStatus::UnexpectedContentType);
            return;
        }

        if (res_.body().empty()) {
            finish_failure(SnapshotFetchStatus::EmptyResponse);
            return;
        }

        // Commit Success before TLS shutdown so shutdown errors or timeouts cannot overwrite it
        result_.status = SnapshotFetchStatus::Success;
        result_.payload.assign(res_.body().begin(), res_.body().end());
        terminal_ = true;

        stream_.async_shutdown(
            [self = shared_from_this()] (const boost::system::error_code& shutdown_ec) {
                self->on_shutdown(shutdown_ec);
            }
        );

    }

    // Final timer and socket cleanup
    void on_shutdown(const boost::system::error_code&) {
        deadline_timer_.cancel();
        beast::get_lowest_layer(stream_).close();
    }
    
    // Records first failure on a stage callback and cancels the deadline timer
    void finish_failure(SnapshotFetchStatus status) {
        if (!terminal_) {
            terminal_ = true;
            result_.status = status;
        }
        deadline_timer_.cancel();
        beast::get_lowest_layer(stream_).close();
    }

    // Records TimedOut/Cancelled if not already terminal, and aborts active I/O
    void finish_with_abort(SnapshotFetchStatus status) noexcept {
        if (!terminal_) {
            terminal_      = true;
            result_.status = status;
        }
        abort_pending_io();
    }

    void abort_pending_io() noexcept {
        ignore_exceptions([&] { deadline_timer_.cancel(); });
        ignore_exceptions([&] { resolver_.cancel(); });
        ignore_exceptions([&] { beast::get_lowest_layer(stream_).close(); });
    }

    template <class F>
    static void ignore_exceptions(F&& f) noexcept {
        try { f(); } catch (...) {}
    }

    std::string host_;
    std::string port_;
    std::string target_;
    std::chrono::milliseconds timeout_;
    std::string ca_cert_pem_;
    bool tls_init_failed_ = false;

    asio::io_context ioc_;
    ssl::context ctx_;
    asio::steady_timer deadline_timer_;
    asio::ip::tcp::resolver resolver_;
    beast::ssl_stream<beast::tcp_stream> stream_;

    http::request<http::empty_body> req_;
    beast::flat_buffer buffer_;
    http::response<http::vector_body<unsigned char>> res_;

    bool terminal_ = false;
    RawSnapshotResponse result_{SnapshotFetchStatus::ReadFailure, {}};
};

BinanceDepthSnapshotClient::~BinanceDepthSnapshotClient() = default;

BinanceDepthSnapshotClient::BinanceDepthSnapshotClient(
    std::string host, 
    std::string port, 
    std::chrono::milliseconds timeout,
    std::string ca_cert_pem
)
    : host_(std::move(host)), 
      port_(std::move(port)), 
      timeout_(timeout),
      ca_cert_pem_(std::move(ca_cert_pem)) {}

RawSnapshotResponse BinanceDepthSnapshotClient::fetch(const std::string& symbol, int limit){
    
    // Binance depth endpoint
    std::string target = "/api/v3/depth?symbol=" + symbol + "&limit=" + std::to_string(limit);

    std::shared_ptr<FetchOperation> op;
    
    {
        std::lock_guard<std::mutex> lock(mutex_);

        if (cancelled_) {
            return {SnapshotFetchStatus::Cancelled, {}};
        }

        // keeps track of one active_op_ at a time
        if (!active_op_.expired()) {
            throw std::logic_error("Concurrent fetch() is not supported on BinanceDepthSnapshotClient");
        }

        op = std::make_shared<FetchOperation>(host_, port_, std::move(target), timeout_, ca_cert_pem_);
        active_op_ = op;
    }

    struct ActiveOpGuard {
        std::mutex& mutex;
        std::weak_ptr<FetchOperation>& active_op;
        ~ActiveOpGuard() {
            std::lock_guard<std::mutex> lock(mutex);
            active_op.reset();
        }
    };
    
    ActiveOpGuard guard{mutex_, active_op_};

    return op->run();
}

void BinanceDepthSnapshotClient::cancel() noexcept {
    std::shared_ptr<FetchOperation> op;

    {
        std::lock_guard<std::mutex> lock(mutex_);
        cancelled_ = true;
        op = active_op_.lock(); // promotes weak_ptr to shared_ptr
    }

    if (op) {
        op->request_cancel();
    }
}

} // namespace md::network