#pragma once

#include <string>
#include <vector>
#include <cstdint>
#include <mutex>
#include <chrono>
#include <memory>

namespace md::network {

/*
   Outcome of fetching an SBE depth snapshot over HTTPS REST:

     Success               - HTTP 200 OK received with a non-empty SBE payload.
     ResolveFailure        - DNS resolution failed for the configured host and port.
     ConnectFailure        - TCP connection to the resolved endpoint failed or timed out.
     TlsFailure            - SNI configuration or TLS handshake/verification failed.
     WriteFailure          - Sending the HTTP GET request over the TLS stream failed.
     ReadFailure           - Reading the HTTP response from the TLS stream failed or timed out.
     HttpFailure           - Server returned a non-200 HTTP status code (e.g., 400, 404, 429).
     UnexpectedContentType - Response is missing Content-Type or is not application/sbe.
     EmptyResponse         - HTTP 200 response contained an empty body.
     DecodeFailure         - SBE binary payload failed schema or structural decoding.
 */
enum class SnapshotFetchStatus {
    Success,
    ResolveFailure,
    ConnectFailure,
    TlsFailure,
    WriteFailure,
    ReadFailure,        
    HttpFailure,       
    UnexpectedContentType,
    EmptyResponse,
    DecodeFailure,
    TimedOut,
    Cancelled
};

constexpr const char* to_string(SnapshotFetchStatus status) noexcept {
    switch (status) {
        case SnapshotFetchStatus::Success:               return "Success";
        case SnapshotFetchStatus::ResolveFailure:        return "ResolveFailure";
        case SnapshotFetchStatus::ConnectFailure:        return "ConnectFailure";
        case SnapshotFetchStatus::TlsFailure:            return "TlsFailure";
        case SnapshotFetchStatus::WriteFailure:          return "WriteFailure";
        case SnapshotFetchStatus::ReadFailure:           return "ReadFailure";
        case SnapshotFetchStatus::HttpFailure:           return "HttpFailure";
        case SnapshotFetchStatus::UnexpectedContentType: return "UnexpectedContentType";
        case SnapshotFetchStatus::EmptyResponse:         return "EmptyResponse";
        case SnapshotFetchStatus::DecodeFailure:         return "DecodeFailure";
        case SnapshotFetchStatus::TimedOut:              return "TimedOut";
        case SnapshotFetchStatus::Cancelled:             return "Cancelled";
        default:                                         return "UnknownFailure";
    }
}

struct RawSnapshotResponse {
    SnapshotFetchStatus status;
    std::vector<std::uint8_t> payload;
};

class BinanceDepthSnapshotClient {

public:
    BinanceDepthSnapshotClient(
        std::string host, 
        std::string port, 
        std::chrono::milliseconds timeout = std::chrono::seconds(10),
        std::string ca_cert_pem = {}
    );

    ~BinanceDepthSnapshotClient();

    BinanceDepthSnapshotClient(const BinanceDepthSnapshotClient&) = delete;
    BinanceDepthSnapshotClient& operator=(const BinanceDepthSnapshotClient&) = delete;

    RawSnapshotResponse fetch(const std::string& symbol, int limit);
    void cancel() noexcept;

private:
    class FetchOperation;

    std::string host_;
    std::string port_;
    std::chrono::milliseconds timeout_;
    std::string ca_cert_pem_;
    
    std::mutex mutex_;
    bool cancelled_ = false;
    std::weak_ptr<FetchOperation> active_op_;
};

} // namespace md::network