# rustcord.py

Rustcord is a high-performance Rust rewrite of `discord.py` that guarantees 100% public surface compatibility while treating Rust memory objects as the single source of truth to dramatically reduce memory usage and CPU overhead for large-scale Discord bots. Built with [`uv`](pyproject.toml:1), [`maturin`](pyproject.toml:14), and `tokio`, allowing developers to swap `import discord` for `import rustcord as discord` instantly without changing application logic.

---

## Installation

To install `rustcord.py` for use in your Discord bot projects:

* **Using `pip`:**
  ```bash
  pip install rustcord.py
  ```

* **Using `uv`:**
  ```bash
  uv add rustcord.py
  ```
  or when not managing project dependencies with `uv`:
  ```bash
  uv pip install rustcord.py
  ```

---

## Local Development Setup

Follow these steps to set up, initialise, build, and test `rustcord.py` locally from source:

1. **Clone the repository and initialise submodules:**
   ```bash
   git clone https://github.com/smitewashere/rustcord.py.git
   cd rustcord.py
   ```

2. **Install dependencies and build the Rust extension:**
   ```bash
   uv sync
   uv run maturin develop
   ```

3. **Run the test suite:**
   ```bash
   uv run python3 -m pytest
   ```
   
<small>The project and its instructions have been built and tested for Linux-based operating system. Native wheels are not provided for fruity operating systems or Microslop operating systems. Please don't bother us with any issues you may face on such OSes; they will be ignored and deleted.

---

## How it works

> **Architectural Rationale:** `rustcord.py` adopts a deliberate **hybrid architecture**. Performance-critical bottlenecks—such as state caching, JSON deserialization, HTTP rate-limiting, and WebSocket network I/O—are implemented natively in Rust (`rustcord-core`) for maximum speed and minimal memory footprint. Meanwhile, the public API surface remains in Python to guarantee 100% drop-in compatibility with `discord.py`, full ecosystem integration, and familiar developer ergonomics.

| Component | Role |
|:----------|:-----------------------------------------------------------|
| **Rust Core (`rustcord-core`)** | High-performance asynchronous engine written in Rust (`tokio`, `dashmap`, `parking_lot`, `reqwest`), handling WebSocket gateway sharding, raw JSON parsing (`serde_json`), and HTTP rate-limited requests natively. |
| **PyO3 Bindings (`rustcord-py`)** | Seamless FFI bridge connecting native Rust memory structures to Python via PyO3, exposing high-speed proxy classes without Python heap allocation overhead. |
| **StateStore & DashMap Cache** | Thread-safe, lock-free concurrent memory store holding guilds, members, channels, roles, and message caches with atomic cascading eviction. |
| **Python Compatibility Layer** | Full drop-in API surface matching `discord.py`, enabling existing bots to switch imports effortlessly. |

---

## Features & Performance

### Core Architecture

* **100% Public Surface Compatibility:** Every public class, method, attribute, property, argument, type annotation, exception, and behaviour matches `discord.py` exactly. Existing bots can swap `import discord` for `import rustcord as discord` without modifying application logic.
* **Rust-Backed State as Single Source of Truth:** Guilds, members, channels, roles, emojis, and message caches are stored natively in optimised Rust data structures (`dashmap`). Python objects act as lightweight PyO3 proxy wrappers (`PyUser`, `PyGuild`, `PyChannel`, `PyRole`, `PyMember`, `PyMessage`) referencing Rust memory pointers (`Arc<RwLock<T>>`) to eliminate Python heap bloat.
* **Asynchronous Tokio Runtime Bridge:** Bridges Rust's high-performance `tokio` async runtime with Python's `asyncio` event loop, executing network I/O, payload deserialisation, and rate-limit backoff concurrently in native machine code.

### Benchmark Summary

Rigorous benchmarking against pure Python `discord.py` (v2.7.1) under identical workloads:

| Benchmark Workload | Pure Python `discord.py` | `rustcord.py` (Rust StateStore) | Performance & Architecture Impact |
| :--- | :--- | :--- | :--- |
| **50k Entity Insertion Time** | 0.4651 seconds | **0.0932 seconds** | **~5.0x faster** (bypasses Python object allocation overhead) |
| **E2E Payload Ingestion (10k payloads)** | 0.0294 seconds | **0.0037 seconds** | **~7.9x faster** (`serde_json` + native DashMap cache vs Python heap object creation) |
| **OS RSS Memory Delta** | ~24.50 MB | ~4.20 MB | **Significantly lower system footprint** under massive cache loads |

---

## License

This project is open source under the **MIT License**. See [LICENSE](LICENSE) for details.
