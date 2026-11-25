#include <iostream>
#include <chrono>
#include <openssl/tls1.h>
#include <utility>  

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
          ioc_(),
          ctx_(ssl::context::tls_client),
          deadline_timer_(ioc_),
          resolver_(ioc_),
          stream_(ioc_, ctx_)
    {
        if(ca_cert_pem_.empty()) {
            ctx_.add_certificate_authority(boost::asio::buffer(ca_cert_pem));
        } else {
            ctx.set_default_verify_paths();
        }
    }

    RawSnapshotResponse run() {
        start();
        ioc_.run();
        return std::move(result_);
    }

    // Thread-safe cancellation entry point invoked by client::cancel()
    void request_cancel() noexcept {
        try{
            auto self = shared_from_this();
            asio::post(ioc_.get_executor(), [self = std::move(self)]() {
                self->on_cancel();
            });
        } catch (...) {}
    }

private:
    void start() {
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

    void on_timeout(const boost::system::error_code& ec) {
        deadline_timer_.cancel();
        finish_with_abort(SnapshotFetchStatus::Cancelled);
    }

    void on_resolve(
        const boost::system::error_code& ec,
        asio::ip::tcp::resolver::results_type results
    ) {
        if (terminal_) return;

        if (ec) {
            finish_failure(SnapshotFetchStatus::ResolveFailure);
            return;
        }


        asio::async_connect(
            stream_.lowest_layer(),
            results,
            [self = shared_from_this()] (const auto& ec,const auto& endpoint) {
                self->on_connect(ec, endpoint);
            }
        );
        
    }

    void on_connect(
        const boost::system::error_code& ec,
        const asio::ip::tcp::resolver::results_type::endpoint_type&
    ) {
        if (terminal_) return;

        if (ec) {
            finish_failure(SnapshotFetchStatus::ConnectFailure);
            return;
        }

        if (!SSL_set_tlsext_host_name(stream.native_handle(), host_.c_str())) {
            finish_failure(SnapshotFetchStatus::TlsFailure);
        }

        stream_.set_verify_callback(ssl::host_name_verification(host_));

        stream_.async_handshake(
            asio::ssl::stream_base::client,
            [self = shared_from_this()] (const auto& ec) {
                self->on_handshake(ec);
            }
        );
    }

    void on_handshake(const boost::system::error_code& ec){
        if (terminal_) return;
        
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
            req,
            [self = shared_from_this()] (ec, std::size_t bytes_transferred) {
                self->on_write(ec, bytes_transferred);
            }
        );
    }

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
            [self = shared_from_this()](const auto& ec, std::size_t bytes_transferred) {
                self->on_read(ec, bytes_transferred);
            }
        );
    }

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

        // Convert unsigned char back to uint8_t safely
        std::vector<std::uint8_t> payload(res.body().begin(), res.body().end());

        result_.status  = SnapshotFetchStatus::Success;
        result_.payload = payload;
        terminal_ = true;

        stream_.async_shutdown(
            [self = shared_from_this()] (const boost::system::error_code& ec) {
                self.on_shutdown(ec);
            }
        );

    }

    void on_shutdown(const boost::system::error_code&) {
        deadline_timer_.cancel();
    }
    
    // Records TimedOut/Cancelled if not already terminal, and aborts active I/O
    void finish_failure(SnapshotFetchStatus status) {
        
    }

    void finish_with_abort(SnapshotFetchStatus status) {}

    std::string host_;
    std::string port_;
    std::string target_;
    std::chrono::milliseconds timeout_;
    std::string ca_cert_pem_;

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

BinanceDepthSnapshotClient::BinanceDepthSnapshotClient(
    std::string host, std::string port, std::chrono::milliseconds timeout): 
    host_(std::move(host)), port_(std::move(port)), timeout_(timeout) {}

RawSnapshotResponse BinanceDepthSnapshotClient::fetch(const std::string& symbol, int limit){
    ssl::context ctx(ssl::context::tls_client);
    ctx.set_default_verify_paths();
    ctx.set_verify_mode(ssl::verify_peer);

    asio::ip::tcp::resolver resolver(ioc_);
    beast::ssl_stream<beast::tcp_stream> stream(ioc_, ctx);

    // Binance depth endpoint
    std::string target = "/api/v3/depth?symbol=" + symbol + "&limit=" + std::to_string(limit);

    // Checks cancelled_ and restarts ioc_ before launching an async operation
    auto prepare_step = [&]() -> bool {
        std::lock_guard<std::mutex> lock(mutex_);
        if (cancelled_) {
            return false;
        }
        ioc_.restart();
        return true;
    };

    // Runs ioc_ for at most timeout_; cancels pending operations if timed out or stopped
    auto run_step = [&](bool& completed) -> bool {
        ioc_.run_for(timeout_);
        if (!completed) {
            resolver.cancel();
            beast::get_lowest_layer(stream).close();
            ioc_.restart();
            ioc_.run_for(std::chrono::milliseconds(50));
            return false;
        }
        std::lock_guard<std::mutex> lock(mutex_);
        return !cancelled_;
    };

    // Async DNS Resolve
    boost::system::error_code ec;
    asio::ip::tcp::resolver::results_type dns_results;
    bool done = false;

    if (!prepare_step()) return {SnapshotFetchStatus::ResolveFailure, {}};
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
    if (!run_step(done) || ec) return {SnapshotFetchStatus::ResolveFailure, {}};

    // Async TCP Connect
    if (!prepare_step()) return {SnapshotFetchStatus::ConnectFailure, {}};
    done = false;

    beast::get_lowest_layer(stream).async_connect(
        dns_results, 
        [&](const boost::system::error_code& conn_ec, 
            const asio::ip::tcp::resolver::results_type::endpoint_type&){
                ec = conn_ec;
                done = true;
            });
    if (!run_step(done) || ec) return {SnapshotFetchStatus::ConnectFailure, {}};

    // SNI and hostname verification
    if (!SSL_set_tlsext_host_name(stream.native_handle(), host_.c_str())) {
        return {SnapshotFetchStatus::TlsFailure, {}};
    }
    stream.set_verify_callback(ssl::host_name_verification(host_));

    // Async TLS Handshake
    if (!prepare_step()) return {SnapshotFetchStatus::TlsFailure, {}};
    done = false;

    stream.async_handshake(
        ssl::stream_base::client,
        [&](const boost::system::error_code& hs_ec) {
            ec   = hs_ec;
            done = true;
        });
    if (!run_step(done) || ec) return {SnapshotFetchStatus::TlsFailure, {}};

    // Build HTTP GET request before http::async_write
    http::request<http::empty_body> req{http::verb::get, target, 11};
    req.set(http::field::host, host_);
    req.set(http::field::user_agent, "MD_Client");

    const std::string sbe_schema_header = std::to_string(spot_sbe::DepthResponse::sbeSchemaId()) + ":" + std::to_string(spot_sbe::DepthResponse::sbeSchemaVersion());

    req.set("Accept", "application/sbe");
    req.set("X-MBX-SBE", sbe_schema_header);

    // Async HTTP Write
    if (!prepare_step()) return {SnapshotFetchStatus::WriteFailure, {}};
    done = false;

    http::async_write(
        stream,
        req,
        [&](const boost::system::error_code& write_ec,
            std::size_t) {
                ec   = write_ec;
                done = true;
            }
    );

    if (!run_step(done) || ec) return {SnapshotFetchStatus::WriteFailure, {}};

    // buffer and res for http::async_read
    beast::flat_buffer buffer;
    http::response<http::vector_body<unsigned char>> res;

    // Async HTTP Read
    if (!prepare_step()) return {SnapshotFetchStatus::ReadFailure, {}};
    done = false;

    http::async_read(
        stream,
        buffer,
        res,
        [&](const boost::system::error_code& read_ec,
            std::size_t) {
                ec   = read_ec;
                done = true; 
            }
    );

    if (!run_step(done) || ec) return {SnapshotFetchStatus::ReadFailure, {}};
    
    if (res.result() != http::status::ok) {
        std::cerr << "HTTP Bad Status: " << res.result_int() << '\n';
        return {SnapshotFetchStatus::HttpFailure, {}};
    }

    const auto it = res.find(http::field::content_type);
    if (it == res.end() || !it->value().starts_with("application/sbe")) {
        return {SnapshotFetchStatus::UnexpectedContentType, {}};
    }

    if (res.body().empty()) {
        return {SnapshotFetchStatus::EmptyResponse, {}};
    }

    // Bounded Async TLS shutdone
    if (prepare_step()) {
        done = false;
        stream.async_shutdown([&] (const boost::system::error_code& shut_ec) {
            ec   = shut_ec;
            done = true;
        });
        run_step(done);
    }

    // Convert unsigned char back to uint8_t safely
    std::vector<std::uint8_t> payload(res.body().begin(), res.body().end());
    return {SnapshotFetchStatus::Success, std::move(payload)};
}

void BinanceDepthSnapshotClient::cancel() noexcept {
    std::lock_guard<std::mutex> lock(mutex_);
    cancelled_ = true;
    ioc_.stop();
}

} // namespace md::network