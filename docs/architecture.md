# Architecture Overview

## Components

### WebSocket Receiver (`BinanceSbeWebSocket`)
Receives binary SBE messages from Binance over TLS/WebSocket.
It does not know:
- How SBE messages are decoded
- How an order book or sequence synchronization works

### SPSC Queue (`SPSCRingBuffer`)
Transfers raw `Frame` objects from the WebSocket Producer thread to the Processing (Consumer) thread lock-free.
It does not know:
- What Binance or SBE is
- What bids, asks, or update IDs are

### REST Snapshot Client & Mailbox (`BinanceDepthSnapshotClient`, `SnapshotMailbox`)
Fetches `/api/v3/depth` in SBE format on a background worker thread, decodes it via `BinanceDepthSnapshotDecoder`, and publishes the `SnapshotResult` to the Processing thread via a mutex-protected `SnapshotMailbox`.

### Frame Recorder & Reader (`FrameRecorder`, `FrameReader`)
Persists raw WebSocket frames in a binary little-endian format (`MDFR`) for deterministic offline replay.

### Stream Decoder (`BinanceSbeDecoder`)
Reads a binary WebSocket SBE frame and extracts a validated `DepthEvent`.

### Synchronizer (`DepthSynchronizer` & `SequenceValidator`)
Coordinates buffered WebSocket `DepthEvent`s with a REST `DepthSnapshot`:
- Buffers events while waiting for a snapshot
- Discards stale events or requests a newer snapshot if the snapshot is too old
- Finds the bridge event covering `snapshot.last_update_id + 1`
- Enforces contiguous update IDs and matching price/quantity exponents
- Flags `ResyncRequired` on any sequence gap or invalid data

### L2 Order Book (Next Milestone)
Stores aggregate quantity at each price level (bids sorted descending, asks sorted ascending), initialized from the accepted `DepthSnapshot` and updated exclusively by synchronizer-approved `DepthEvent`s.

---

## Thread Ownership

| Resource | Owner Thread |
| :--- | :--- |
| `BinanceSbeWebSocket` (`read`) | WebSocket Producer thread |
| `SPSCRingBuffer` producer (`tail_`) | WebSocket Producer thread |
| `BinanceDepthSnapshotClient` & `BinanceDepthSnapshotDecoder` | Snapshot Worker thread |
| `SnapshotMailbox` (`publish`) | Snapshot Worker thread |
| `SnapshotMailbox` (`try_take`) | Processing (Consumer) thread |
| `SPSCRingBuffer` consumer (`head_`) | Processing (Consumer) thread |
| `FrameRecorder` | Processing (Consumer) thread |
| `BinanceSbeDecoder` | Processing (Consumer) thread |
| `DepthSynchronizer` & `SequenceValidator` | Processing (Consumer) thread |
| L2 Order Book | Processing (Consumer) thread |
| Session Watchdog & `ws_client.cancel()` | Main / Controller thread |