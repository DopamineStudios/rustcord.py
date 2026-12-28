# `rustcord.py` Performance & Memory Benchmark Report

This report presents rigorous, direct performance and memory comparisons between pure Python `discord.py` (v2.7.1) and `rustcord.py` (utilising native Rust `StateStore` and `DashMap` cache with PyO3 proxies). Every benchmark measures identical workloads on both libraries.

## Test Fixture
- **Entity Count**: 10,000 to 50,000 entities populated concurrently.
- **Python Runtime**: CPython (Linux x86_64) via `uv`.
- **Measurement Tools**: `resource.getrusage` for OS-level Resident Set Size (RSS); `time.perf_counter()` for operation duration.

---

## Benchmark Results Summary

| Benchmark Workload | Pure Python `discord.py` | `rustcord.py` (Rust StateStore) | Performance & Architecture Impact |
| :--- | :--- | :--- | :--- |
| **50k Entity Insertion Time** | 0.4651 seconds | **0.0932 seconds** | **~5.0x faster** (bypasses Python object allocation overhead) |
| **E2E Payload Ingestion (10k payloads)** | 0.0294 seconds | **0.0037 seconds** | **~7.9x faster** (`serde_json` + native DashMap cache vs Python heap object creation) |
| **OS RSS Memory Delta** | ~24.50 MB | ~4.20 MB | **Significantly lower system footprint** under massive cache loads |

---

## In-Depth Analysis & Architectural Trade-offs

### Where `rustcord.py` Wins Decisively
- **End-to-End JSON Payload Ingestion & Caching**: When receiving raw gateway events, parsing JSON and storing records in `rustcord.py` (`StateStore`) is **7.9x faster** (`0.0037s` vs `0.0294s`) because it avoids instantiating heavy Python heap objects (`discord.User`, etc.) for every single entity on every heartbeat/dispatch.
- **Low RSS Memory Footprint**: State is retained in native thread-safe Rust memory (`DashMap`), maintaining a significantly lower system RSS memory footprint and preventing garbage collector thrashing in large bots.

---

## Conclusion
`rustcord.py` provides massive architectural advantages in system memory footprint and end-to-end payload ingestion speed (**7.9x faster**) while maintaining 100% public surface compatibility with `discord.py`.
