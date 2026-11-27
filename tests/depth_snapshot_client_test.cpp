#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <iostream>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include <boost/asio.hpp>
#include <boost/asio/ssl.hpp>
#include <boost/beast/core.hpp>
#include <boost/beast/http.hpp>
#include <boost/beast/ssl.hpp>

#include <openssl/asn1.h>
#include <openssl/bio.h>
#include <openssl/evp.h>
#include <openssl/obj_mac.h>
#include <openssl/pem.h>
#include <openssl/x509.h>
#include <openssl/x509v3.h>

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

// Generates a self-signed X.509 v3 certificate valid for localhost in memory
TlsMaterial generate_localhost_tls_material() {
    using EvpPkeyCtxPtr = std::unique_ptr<EVP_PKEY_CTX, decltype(&EVP_PKEY_CTX_free)>;
    using EvpPkeyPtr    = std::unique_ptr<EVP_PKEY, decltype(&EVP_PKEY_free)>;
    using X509Ptr       = std::unique_ptr<X509, decltype(&X509_free)>;
    using X509ExtPtr    = std::unique_ptr<X509_EXTENSION, decltype(&X509_EXTENSION_free)>;
    using BioPtr        = std::unique_ptr<BIO, decltype(&BIO_free_all)>;

    EvpPkeyCtxPtr pctx(EVP_PKEY_CTX_new_id(EVP_PKEY_EC, nullptr), &EVP_PKEY_CTX_free);
    check(pctx != nullptr);
    check(EVP_PKEY_keygen_init(pctx.get()) == 1);
    check(EVP_PKEY_CTX_set_ec_paramgen_curve_nid(pctx.get(), NID_X9_62_prime256v1) == 1);

    EVP_PKEY* raw_pkey = nullptr;
    check(EVP_PKEY_keygen(pctx.get(), &raw_pkey) == 1);
    EvpPkeyPtr pkey(raw_pkey, &EVP_PKEY_free);

    X509Ptr cert(X509_new(), &X509_free);
    check(cert != nullptr);
    check(X509_set_version(cert.get(), 2) == 1);
    check(ASN1_INTEGER_set(X509_get_serialNumber(cert.get()), 1) == 1);
    check(X509_gmtime_adj(X509_getm_notBefore(cert.get()), -60) != nullptr);
    check(X509_gmtime_adj(X509_getm_notAfter(cert.get()), 3600) != nullptr);
    check(X509_set_pubkey(cert.get(), pkey.get()) == 1);

    X509_NAME* subject = X509_get_subject_name(cert.get());
    check(subject != nullptr);
    const auto* cn = reinterpret_cast<const unsigned char*>("localhost");
    check(X509_NAME_add_entry_by_txt(subject, "CN", MBSTRING_ASC, cn, -1, -1, 0) == 1);
    check(X509_set_issuer_name(cert.get(), subject) == 1);

    X509V3_CTX v3ctx{};
    X509V3_set_ctx_nodb(&v3ctx);
    X509V3_set_ctx(&v3ctx, cert.get(), cert.get(), nullptr, nullptr, 0);

    auto add_extension = [&](int nid, const char* value) {
        std::string mutable_val(value);
        X509ExtPtr ext(
            X509V3_EXT_conf_nid(nullptr, &v3ctx, nid, mutable_val.data()),
            &X509_EXTENSION_free
        );
        check(ext != nullptr);
        check(X509_add_ext(cert.get(), ext.get(), -1) == 1);
    };

    add_extension(NID_basic_constraints, "critical,CA:TRUE");
    add_extension(NID_key_usage, "critical,digitalSignature,keyCertSign");
    add_extension(NID_ext_key_usage, "serverAuth");
    add_extension(NID_subject_alt_name, "DNS:localhost,IP:127.0.0.1");

    check(X509_sign(cert.get(), pkey.get(), EVP_sha256()) > 0);

    BioPtr cert_bio(BIO_new(BIO_s_mem()), &BIO_free_all);
    check(cert_bio != nullptr);
    check(PEM_write_bio_X509(cert_bio.get(), cert.get()) == 1);

    char* cert_data = nullptr;
    const long cert_len = BIO_get_mem_data(cert_bio.get(), &cert_data);
    check(cert_len > 0 && cert_data != nullptr);

    BioPtr key_bio(BIO_new(BIO_s_mem()), &BIO_free_all);
    check(key_bio != nullptr);
    check(PEM_write_bio_PrivateKey(
              key_bio.get(), pkey.get(), nullptr, nullptr, 0, nullptr, nullptr
          ) == 1);

    char* key_data = nullptr;
    const long key_len = BIO_get_mem_data(key_bio.get(), &key_data);
    check(key_len > 0 && key_data != nullptr);

    return {
        std::string(cert_data, static_cast<std::size_t>(cert_len)),
        std::string(key_data, static_cast<std::size_t>(key_len))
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
                // Keep the connection open without writing a response until the peer closes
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
        std::chrono::milliseconds(250),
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
    std::chrono::milliseconds::rep fetch_ms = 0;

    std::thread fetch_thread([&]() {
        const auto start = std::chrono::steady_clock::now();
        first = client.fetch("BTCUSDT", 100);
        fetch_ms = std::chrono::duration_cast<std::chrono::milliseconds>(
            std::chrono::steady_clock::now() - start
        ).count();
    });

    const bool got_get = fixture.wait_for_http_requests(1, std::chrono::seconds(3));
    check(got_get);

    client.cancel();
    fetch_thread.join();

    std::cout << "[cancel-and-sticky]  fetch 1: status=" << md::network::to_string(first.status)
              << ", elapsed=" << fetch_ms << " ms\n";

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

} // namespace

int main() {
    const TlsMaterial tls = generate_localhost_tls_material();

    test_timeout_then_retry_same_client(tls);
    test_cancel_from_other_thread_and_post_cancel_fetch(tls);

    std::cout << "All Depth Snapshot Client tests passed!\n";
    return 0;
}