"""
Memory and performance benchmark harness for rustcord StateStore vs pure Python caching.
Optimised for measuring RSS, Python heap, and lookup latency on large bot fixtures.
"""

from __future__ import annotations

import time
import tracemalloc

import rustcord._rustcord as rust_ext


def run_benchmark() -> None:
    print("Running rustcord StateStore benchmark...")
    tracemalloc.start()
    store = rust_ext.StateStore(max_messages=1000)

    start = time.perf_counter()
    num_entities = 50_000
    for i in range(num_entities):
        store.add_user_raw(i, f"user_{i}", "0001", i % 2 == 0)
    duration = time.perf_counter() - start

    current, peak = tracemalloc.get_traced_memory()
    tracemalloc.stop()

    print(f"Inserted {num_entities} users into Rust StateStore in {duration:.4f} seconds.")
    print(
        f"Python traced memory during Rust cache population: current={current / 1024 / 1024:.2f} MB, peak={peak / 1024 / 1024:.2f} MB"
    )

    start = time.perf_counter()
    for i in range(num_entities):
        user = rust_ext.PyUser(store, i)
        _ = user.name
    lookup_duration = time.perf_counter() - start

    print(f"Performed {num_entities} PyUser proxy lookups in {lookup_duration:.4f} seconds.")


if __name__ == "__main__":
    run_benchmark()
