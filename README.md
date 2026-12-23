# Binance Spot SBE Market Data Pipeline

A C++20 market-data pipeline for Binance Spot using Simple Binary Encoding (SBE). It ingests real-time WebSocket depth diffs and REST depth snapshots, records raw binary frames to disk for offline sequence validation, and maintains a synchronized local L2 order book.

`C++20` · `Boost.Asio` · `Boost.Beast` · `OpenSSL` · `SBE` · `CMake` · `CTest`

## Architecture

```mermaid
flowchart TB
    WS["Binance SBE WebSocket<br/>stream-sbe.binance.com"]
    REST["Binance SBE REST API<br/>api.binance.com"]

    subgraph Producer["Producer Thread"]
        WSC["BinanceSbeWebSocket"]
    end

    subgraph SnapshotWorker["Snapshot Worker Thread"]
        RC["BinanceDepthSnapshotClient"]
        SD["BinanceDepthSnapshotDecoder"]
        RC --> SD
    end

    SPSC(["SPSCRingBuffer<br/>lock-free"])
    MB(["SnapshotMailbox<br/>mutex-guarded"])

    subgraph Consumer["Consumer Thread (single owner, no hot-path locks)"]
        REC["FrameRecorder -> market_data.dat"]
        DEC["BinanceSbeDecoder"]
        SYNC["DepthSynchronizer"]
        BOOK["OrderBook<br/>std::map bids/asks"]
        REC --> DEC --> SYNC --> BOOK
    end

    CTRL["Main / Controller Thread<br/>Session deadline & executor-posted cancel()"]

    WS --> WSC --> SPSC --> REC
    REST --> RC
    SD --> MB --> SYNC
    CTRL -. "cancel()" .-> WSC
    CTRL -. "cancel()" .-> RC
    CTRL -. "stop_requested" .-> Consumer
```

### Thread Ownership
* **Main / Controller Thread**: Owns session lifetime, worker threads, and shared transport/network objects (`queue`, `mailbox`, `ws_client`, `rest_client`). Enforces the session runtime deadline, triggers executor-posted cancellation, joins all threads via RAII, and closes the WebSocket only after the producer has joined.
* **Producer Thread**: Exclusively drives `BinanceSbeWebSocket` reads and the write side of `SPSCRingBuffer` to move raw frames off the network.
* **Snapshot Worker Thread**: Exclusively owns `BinanceDepthSnapshotDecoder` and uses `BinanceDepthSnapshotClient` and the write side of `SnapshotMailbox` so REST snapshot I/O never stalls WebSocket ingestion.
* **Consumer Thread**: Exclusively owns `FrameRecorder`, `BinanceSbeDecoder`, `DepthSynchronizer`, and `OrderBook`, processing market data on a single thread with no locks on book state.

## Key Features

* **Lock-free hot-path handoff** — Single-producer, single-consumer ring buffer (`SPSCRingBuffer`) with cache-line-aligned atomic indices, acquire/release memory ordering, and in-place `try_write` / `try_consume` APIs (`md_live` consumes frames in-place via `try_consume`).
* **Native SBE binary decoding** — Decodes Binance Spot WebSocket `DepthDiffStreamEvent` (schema `1:0`) and REST `DepthResponse` (schema `3:5`) with schema/template, bounds, signed-ID, and exact-length validation.
* **Transactional synchronization** — `DepthSynchronizer` buffers pre-snapshot events, bridges `snapshot.last_update_id + 1`, enforces price/quantity exponent compatibility, and clears all state into `ResyncRequired` on gaps or overflow.
* **Fail-closed L2 order book** — `OrderBook` stores integer price mantissas (`std::map` descending bids, ascending asks), quantities, and exponents. It is promoted to live only after a snapshot and bridging batch succeed and match the synchronizer's update ID.
* **Raw binary recording and sequence replay** — Little-endian `MDFR` binary format (`FrameRecorder` / `FrameReader`) persists raw WebSocket frames for deterministic offline sequence validation.

## Build and Run

### Prerequisites
* C++20 compiler (GCC, Clang, or MSVC)
* CMake (`>= 3.15`)
* Boost headers (Boost.Asio, Boost.Beast)
* OpenSSL (`libssl`, `libcrypto`)
* POSIX Threads
* Java (`>= 17`, only required if regenerating the checked-in SBE C++ headers)

### Regenerating SBE C++ Codecs (Optional)
Generated C++ headers are checked in under `external/binance_sbe/generated/` (`spot_sbe/` and `spot_stream/`). To regenerate them from the Binance XML schemas using Real Logic's `sbe-tool`:

```bash
java -Dsbe.target.language=cpp \
     -Dsbe.output.dir=external/binance_sbe/generated \
     -jar external/sbe-tool/sbe-all-1.37.1.jar \
     external/binance_sbe/schemas/spot_3_5.xml \
     external/binance_sbe/schemas/stream_1_0.xml
```

### Configure and Build

Debug build:
```bash
cmake -S . -B build -DCMAKE_BUILD_TYPE=Debug
cmake --build build
```

Release build (`-DNDEBUG`):
```bash
cmake -S . -B build-release -DCMAKE_BUILD_TYPE=Release
cmake --build build-release
```

### Executables

* **`md_live`** — Connects to `stream-sbe.binance.com` (`/ws/btcusdt@depth`) and `api.binance.com` (`/api/v3/depth?symbol=BTCUSDT&limit=1000`), records raw frames to `market_data.dat`, synchronizes and maintains the local `OrderBook`, and prints a session summary. Requires a Binance API key for SBE streams:
  ```bash
  export BINANCE_API_KEY="your_api_key_here"
  ./build/md_live
  ```
* **`md_replay`** — Reads `market_data.dat` produced by `md_live`, decodes each recorded SBE frame, and validates diff sequence continuity (`SequenceValidator`). Fails on decode errors, invalid update ranges, sequence gaps, or zero accepted events. *Note: `md_replay` validates the recorded diff stream only; it does not rebuild the order book because the REST snapshot is not stored in the recording.*
  ```bash
  ./build/md_replay
  ```
* **`md_snapshot`** — Standalone diagnostic utility that fetches and decodes a single REST SBE depth snapshot for `BTCUSDT`:
  ```bash
  ./build/md_snapshot
  ```

## Example Output

Real live-session summary captured from `./build/md_live` against Binance Spot (`BTCUSDT`, `limit=1000`, `target_live_events=20`):

```text
Snapshot bridged buffered events and entered Live

=== Live Synchronization Summary ===
Status:                   SUCCESS
Shutdown reason:          Target live events validated
Reached Live:             Yes
Frames received:          30
Frames consumed:          30
Frames recorded:          30
Frames decoded:           30
Decode failures:          0
Snapshots requested:      1
Snapshots accepted:       1
Snapshots rejected stale: 0
Snapshot update ID:       105241935841
Final synchronized ID:    105241936045
Approved events:          25
Live events after sync:   20
Stale events:             0
Book live:                Yes
Book last applied ID:     105241936045
Book bid levels:          1017
Book ask levels:          1015
Best known bid:           price=4821936000000 (1e-8), qty=286256000 (1e-8)
Best known ask:           price=4821937000000 (1e-8), qty=103957000 (1e-8)
```

* 30 WebSocket frames were received, recorded, and decoded with 0 failures (5 pre-snapshot frames pruned during alignment, 5 buffered frames replayed to bridge snapshot `105241935841`, and 20 subsequent live events advancing to `105241936045`).
* Top of book shows a 1-tick spread (`$48,219.36` bid × `2.86256 BTC` vs. `$48,219.37` ask × `1.03957 BTC`) with `Book last applied ID == Final synchronized ID`.
* Quotes are labeled **best known** because the initial REST snapshot covers only the top 1,000 price levels per side rather than the entire exchange order book.

## Design Decisions

* **Executor-owned async cancellation**: Neither network client calls `io_context::stop()` or uses fixed sleep drains. `BinanceDepthSnapshotClient` allocates a per-fetch `FetchOperation` (owning its own `io_context`, deadline timer, resolver, and TLS stream) and captures a `std::weak_ptr` in posted cancellation callbacks so late cancellations cannot leak finished fetches. `BinanceSbeWebSocket` owns its stream and `io_context` across calls (avoiding per-frame heap allocations on the hot path) and posts `cancel()` onto the owning executor while draining every operation completely, including on exception paths.
* **No hot-path exceptions**: `BinanceSbeWebSocket::read(...)` is `noexcept` and reports `WsReadStatus` (`Success`, `Cancelled`, `FrameOverflow`, `Error`), keeping the producer loop exception-free.
* **Separation of synchronization and book state**: `DepthSynchronizer` owns buffering, bridging, and sequence validation; `OrderBook` owns only price-level state and tracks what it has actually applied. `live_main.cpp` applies approved batches, verifies `book.last_applied_update_id() == sync.last_update_id()`, promotes to live only after verification succeeds, and gates final live quotes on a clean session outcome.
* **Fixed-point integer prices**: Storing SBE mantissas (`int64_t`) with explicit `int8_t` exponents avoids floating-point key drift in `std::map`.

## Testing

The test suite runs offline using `CTest` and release-safe assertions (`md::test::check` in `tests/test_utils.hpp`), including local TLS loopback fixtures for both REST and WebSocket with peer and hostname verification enabled against `tests/certs/localhost.crt`.

### Test Coverage
* `spsc_ring_buffer_test` — single-threaded bounds/wraparound and multi-threaded 1M int & 10K frame stress tests
* `frame_recording_test` — binary/text/empty round-trip recording and capacity-overflow rejection
* `binance_sbe_decoder_test` & `depth_snapshot_decoder_test` — valid bounds, signed ID/quantity checks, schema/template/trailing-byte validation, and unchanged-output-on-failure guarantees
* `sequence_validator_test` & `depth_synchronizer_test` — contiguous/overlap/stale/gap transitions, stale snapshot retries, transactional replay rollback, exponent mismatches, and queue bounds
* `order_book_test` — snapshot replacement & ordering, quantity updates/deletions (including absent levels), invalid-input invalidation, and both paths into Live (`EnteredLive` and `SnapshotAccepted` → `BridgeFound` → `ReadyToApply`)
* `snapshot_mailbox_test` — concurrent worker-to-consumer delivery
* `depth_snapshot_client_test` — local HTTPS fixture testing timeout-then-retry on the same client, cross-thread `cancel()` + sticky post-cancel, and completion-vs-cancel races
* `binance_sbe_websocket_test` — local WSS fixture testing pending-read cancellation (producer join), stalled-upgrade cancel and timeout, and binary frame reception

### Running Tests

Generate the local loopback TLS test certificate first (ignored by `.gitignore`, required by `depth_snapshot_client_test` and `binance_sbe_websocket_test`):

```bash
mkdir -p tests/certs
openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:prime256v1 \
  -keyout tests/certs/localhost.key -out tests/certs/localhost.crt \
  -days 3650 -nodes -subj "/CN=localhost" \
  -addext "basicConstraints=critical,CA:TRUE" \
  -addext "subjectAltName=DNS:localhost,IP:127.0.0.1"
```

Run Debug and Release suites:

```bash
ctest --test-dir build --output-on-failure
ctest --test-dir build-release --output-on-failure
```

Sanitizer runs (ASan/UBSan and TSan in separate build directories):

```bash
# AddressSanitizer + UndefinedBehaviorSanitizer
cmake -S . -B build-asan -DCMAKE_BUILD_TYPE=Debug \
  -DCMAKE_CXX_FLAGS="-fsanitize=address,undefined -fno-omit-frame-pointer -g"
cmake --build build-asan
ctest --test-dir build-asan --output-on-failure
ctest --test-dir build-asan -R "depth_snapshot_client_test|binance_sbe_websocket_test" --repeat until-fail:20 --output-on-failure

# ThreadSanitizer
cmake -S . -B build-tsan -DCMAKE_BUILD_TYPE=Debug \
  -DCMAKE_CXX_FLAGS="-fsanitize=thread -fno-omit-frame-pointer -g"
cmake --build build-tsan
ctest --test-dir build-tsan --output-on-failure
ctest --test-dir build-tsan -R "depth_snapshot_client_test|binance_sbe_websocket_test" --repeat until-fail:10 --output-on-failure
```

*(If `tests/certs/localhost.crt` and `localhost.key` are regenerated locally, use `openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:prime256v1 -keyout tests/certs/localhost.key -out tests/certs/localhost.crt -days 3650 -nodes -subj "/CN=localhost" -addext "basicConstraints=critical,CA:TRUE" -addext "subjectAltName=DNS:localhost,IP:127.0.0.1"`.)*

## Limitations and Roadmap

The following are intentionally out of scope for this release so the core synchronization, recording, and async cancellation invariants remain small and verifiable:

* **Automatic reconnection and resync loop** — On a sequence gap, book invalidation, or network failure, `md_live` fails closed and exits cleanly rather than reconnecting and rebuilding the book automatically.
* **Snapshot-aware offline replay** — `market_data.dat` stores raw WebSocket diff frames only; persisting the REST snapshot alongside diffs to reconstruct the full `OrderBook` offline is left for a future release.
* **Order book container optimization** — `OrderBook` uses `std::map` for clarity and correctness; replacing it with a cache-friendly flat or tick-indexed structure is deferred until benchmarked against real workloads. For a companion cache-conscious, non-STL matching engine (hierarchical bitmaps, intrusive FIFO queues, pre-allocated storage), see [CPP-Limit-Order-Book](https://github.com/MarcusYung/CPP-Limit-Order-Book).
* **Multi-symbol fan-out** — The pipeline currently tracks a single configured Spot symbol (`BTCUSDT`).