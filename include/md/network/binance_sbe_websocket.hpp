#pragma once

// standard 
#include <string>
#include <cstddef>
#include <stdexcept>
#include <chrono>
#include <cstdint>
#include <mutex>

// Boost.Asio
#include <boost/asio.hpp>
#include <boost/asio/ssl.hpp>
#include <boost/beast/core.hpp>
#include <boost/beast/websocket.hpp>
#include <boost/beast/websocket/ssl.hpp>

// custom
#include "md/transport/frame.hpp"

/*
    Threading contract:
    connect(), read(), and close() are not thread-safe with each other and must run
    on a single owning thread (call close() only after the producer thread has joined)
    Only cancel() may be called concurrently from another thread
*/

namespace md::network{

enum class WsReadStatus {
    Success,
    Cancelled,
    FrameOverflow,
    Error
};

constexpr const char* to_string(WsReadStatus status) noexcept {
    switch (status) {
        case WsReadStatus::Success:       return "Success";
        case WsReadStatus::Cancelled:     return "Cancelled";
        case WsReadStatus::FrameOverflow: return "FrameOverflow";
        case WsReadStatus::Error:         return "Error";
        default:                          return "Unknown";
    }
}

class BinanceSbeWebSocket {

public:
    BinanceSbeWebSocket(
        std::string host, 
        std::string port, 
        std::string target, 
        std::string api_key,
        std::chrono::milliseconds connect_timeout = std::chrono::seconds(10),
        std::string ca_cert_pem = {}
    );

    ~BinanceSbeWebSocket();

    // Disable copy/move to prevent accidental network duplication
    BinanceSbeWebSocket(const BinanceSbeWebSocket&) = delete;
    BinanceSbeWebSocket& operator=(const BinanceSbeWebSocket&) = delete;

    // Prevent moving
    BinanceSbeWebSocket(BinanceSbeWebSocket&&) = delete;
    BinanceSbeWebSocket& operator=(BinanceSbeWebSocket&&) = delete;

    // Establish connections (DNS, TCP, TLS, WS Handshake)
    void connect();

    template<std::size_t Capacity>
    [[nodiscard]] WsReadStatus read(md::transport::Frame<Capacity>& frame) noexcept {
        const WsReadStatus status = read_into_buffer();

        if (status != WsReadStatus::Success) {
            return status;
        }

        if(buffer_.size() > Capacity) {
            buffer_.consume(buffer_.size());
            return WsReadStatus::FrameOverflow;
        }

        auto now = std::chrono::steady_clock::now();
        auto ns = std::chrono::duration_cast<std::chrono::nanoseconds>(now.time_since_epoch()).count();

        frame.receive_timestamp_ns = ns;
        frame.payload_size = buffer_.size();
        frame.frame_type = ws_.got_text() ? md::transport::FrameType::Text : md::transport::FrameType::Binary;

        boost::asio::buffer_copy (
            boost::asio::buffer(frame.payload.data(), frame.payload_size),
            buffer_.data()
        );

        buffer_.consume(buffer_.size());

        return WsReadStatus::Success;
    }
    
    // Safely interrupts a blocking read() from another via TCP socket shutdown
    void cancel() noexcept;

    void close();

private:

    struct ConnectOp;
    
    static boost::asio::ssl::context make_ssl_context(
        const std::string& ca_cert_pem,
        bool& init_failed
    );

    void on_cancel() noexcept;
    void abort_pending_io() noexcept;
    void drain_ioc(std::exception_ptr& first_exception) noexcept;

    WsReadStatus read_into_buffer() noexcept;

    std::string host_;
    std::string port_;
    std::string target_;
    std::string api_key_;
    std::chrono::milliseconds connect_timeout_;
    std::string ca_cert_pem_;
    bool tls_init_failed_ = false;

    std::mutex state_mutex_;
    bool cancelled_     = false;
    bool io_active_     = false;
    bool cancel_posted_ = false;

    // Touched only on the owning executor thread
    bool op_cancelled_ = false;

    boost::asio::io_context ioc_;
    boost::asio::ssl::context ctx_;
    boost::asio::steady_timer timer_;
    boost::asio::ip::tcp::resolver resolver_;
    boost::beast::websocket::stream<boost::asio::ssl::stream<boost::asio::ip::tcp::socket>> ws_;
    boost::beast::flat_buffer buffer_;
};


}