# Real-Time Lock-Free Telemetry, 1M-Entity ECS, WAL & Sharded Go Metadata Benchmark

<p>
  <a href="https://github.com/zuhalsicim/rt-lockfree-telemetry-bench/actions/workflows/ci.yml"><img src="https://github.com/zuhalsicim/rt-lockfree-telemetry-bench/actions/workflows/ci.yml/badge.svg" alt="CI"></a>
  <a href="https://codespaces.new/zuhalsicim/rt-lockfree-telemetry-bench"><img src="https://img.shields.io/badge/Open_in-GitHub_Codespaces-black?logo=github" alt="Open in GitHub Codespaces"></a>
  <a href="LICENSE"><img src="https://img.shields.io/badge/License-Apache_2.0-blue.svg" alt="License: Apache-2.0"></a>
</p>

Zero-dependency **Rust (`rustc 1.100.1`)** and **Go (`go 1.27.5`)** systems benchmark targeting low-latency robotics pipelines, game engines, security-critical WAL storage, and concurrent search/index servers. Measured on **AMD Ryzen 5 7600X (12 hardware threads)**.

## 1. Wait-Free Cache-Padded SPSC Ring Buffer vs `Mutex<VecDeque>` (Rust, `4,000,000` 32-Byte Frames)

| Queue Implementation | Elapsed (ms) | Throughput (M frames/s) | Speedup | p50 Batch (ns) | p99 Batch (ns) |
| :--- | :---: | :---: | :---: | :---: | :---: |
| `Mutex<VecDeque>` | `206.663` | `19.355` | `1.00x` | `1,200` | `70,300` |
| **Wait-Free `SpscRing` (`align(64)`)** | **`66.916`** | **`59.777`** | **`3.09x`** | `1,500` | **`8,800` (`8.0x` lower)** |

## 2. `1,000,000`-Entity 3D Kinematics Step (`AoS` vs `SoA`, Rust, `20` Frames)

| Layout | Mean Frame Time (ms) | Effective Bandwidth (GB/s) | Max Float Diff |
| :--- | :---: | :---: | :---: |
| `AoS` (`EntityAoS`, 64 B) | `3.841` | - | `0.000e+00` |
| `SoA` (6 contiguous `f32` arrays) | `3.876` | `12.38` | `0.000e+00` |

*(At `1M` entities, the working set exceeds the 32 MB L3 cache and becomes single-thread DDR5 memory-bandwidth-bound with identical `0.0` numerical drift.)*

## 3. CRC32 Framed Append-Only WAL Crash-Recovery Fault Injection (Rust, `10,000` Records)

- **Write `10,000` CRC32-framed records:** `3.276 ms` | **Full sequential recovery:** `2.662 ms`
- **Fault 1 (Torn tail write, `-9` bytes):** Recovered exact `9,999` valid records, stopped cleanly (`0` silent corruptions).
- **Fault 2 (Single-bit flip in record #5001):** Recovered exact `5,000` valid records, rejected corrupted frame (`0` silent corruptions).
- **Fault 3 (Corrupted header magic in record #2501):** Recovered exact `2,500` valid records (`0` silent corruptions).

## 4. Concurrent 64-Shard Tombstone & Metadata Contention (Go `1.27.5`, `32` Goroutines, `2,000,000` Ops, 95% Read / 5% Write)

| Store Implementation | Elapsed (ms) | Throughput (Mops/s) | Speedup | Lost Writes |
| :--- | :---: | :---: | :---: | :---: |
| Global `sync.RWMutex` | `69.35` | `28.84` | `1.00x` | `0` |
| **64-Shard FNV-1a Striped `RWMutex`** | **`58.43`** | **`34.23`** | **`1.19x`** | **`0`** |

## Reproducing
```bash
cd rust && cargo test --release --offline && cargo run --release --offline
cd ../go && go test -v ./...
```

## Architecture

```mermaid
flowchart LR
    P["Producer Thread"] -->|"Acquire/Release align(64)"| R["Wait-Free SPSC Ring"]
    R --> C["Consumer Thread"]
    C --> ECS["1M-Entity SoA Kinematics"]
    C --> WAL["CRC32 Write-Ahead Log"]
    WAL -->|"Crash Recovery Replay"| S["Verified State"]
    G["Go 64-Shard Store"] -->|"Tombstone Compaction"| M["Contention Benchmark"]
```

## Multi-Architecture Bare-Metal Verification

Verified on 2026-12-29 across bare-metal GCC Compile Farm servers (including two independent big-endian architectures: IBM `s390x` and POWER10 `ppc64`) via `cargo test --manifest-path rust/Cargo.toml --workspace`:

| Host | Architecture | Endianness | Toolchain | Result |
| :--- | :--- | :--- | :--- | :--- |
| `cfarm192` | `s390x` (IBM Z) | Big-endian | `rustc 1.93.1` / Ubuntu 26.04 | 3 passed, 0 failed (0.06s) |
| `cfarm121` | `ppc64` (POWER10) | Big-endian | `rustc 1.99.1` / Debian forky | 3 passed, 0 failed (0.03s) |
| `cfarm103` | `aarch64` (Apple M1) | Little-endian | `rustc 1.97.1` / Asahi Debian | 3 passed, 0 failed (0.05s) |
