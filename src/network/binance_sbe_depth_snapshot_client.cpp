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

BinanceDepthSnapshotClient::BinanceDepthSnapshotClient(
    std::string host, std::string port, std::chrono::milliseconds timeout): 
    host_(std::move(host)), port_(std::move(port)), timeout_(timeout) {}

RawSnapshotResponse BinanceDepthSnapshotClient::fetch(const std::string& symbol, int limit){
    asio::io_context ioc;
    ssl::context ctx(ssl::context::tls_client);
    ctx.set_default_verify_paths();
    ctx.set_verify_mode(ssl::verify_peer);

    asio::ip::tcp::resolver resolver(ioc);
    beast::ssl_stream<beast::tcp_stream> stream(ioc, ctx);

    // Binance depth endpoint
    std::string target = "/api/v3/depth?symbol=" + symbol + "&limit=" + std::to_string(limit);

    struct activeIocGuard {
        std::mutex& m;
        asio::io_context*& ptr;
        ~activeIocGuard(){ 
            std::lock_guard<std::mutex> lock(m);
            ptr = nullptr;
        }
    };

    {
        std::lock_guard<std::mutex> lock(mutex_);
        if (cancelled_) {
            return {SnapshotFetchStatus::ConnectFailure, {}};
        }
        active_ioc_ = &ioc;
    }

    activeIocGuard guard{mutex_, active_ioc_};

    // Checks cancelled_ and restarts ioc before launching an async operation
    auto prepare_step = [&]() -> bool {
        std::lock_guard<std::mutex> lock(mutex_);
        if (cancelled_) {
            return false;
        }
        ioc.restart();
        return true;
    };

    // Runs ioc for at most timeout_; cancels pending operations if timed out or stopped
    auto run_step = [&](bool& completed) -> bool {
        ioc.run_for(timeout_);
        if (!completed) {
            resolver.cancel();
            beast::get_lowest_layer(stream).close();
            ioc.restart();
            ioc.run_for(std::chrono::milliseconds(50));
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
    if (active_ioc_ != nullptr) {
        active_ioc_->stop();
    }
}

} // namespace md::network