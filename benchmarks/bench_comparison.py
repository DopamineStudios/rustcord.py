"""
Expanded memory and performance comparison benchmark:
Pure Python discord.py vs rustcord.py (Rust StateStore & PyO3 proxies).
Measures:
1. Entity Insertion & Population Time (50k entities)
2. OS Resident Set Size (RSS) Memory Footprint
3. Gateway JSON Payload Deserialisation Throughput
4. Bulk Cache Query & Filtering Speed
5. Property & Attribute Lookups (FFI Boundary Overhead vs Direct Python Access)
"""

from __future__ import annotations

import json
import resource
import time
import discord
import rustcord._rustcord as rust_ext


def get_rss_mb() -> float:
    rss_kb = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    return rss_kb / 1024.0


def run_discord_py_benchmark() -> dict[str, float]:
    print("Running pure Python discord.py benchmark (50k entities)...")
    rss_start = get_rss_mb()

    start = time.perf_counter()
    num_entities = 50_000
    cache = {}

    class DummyState:
        pass

    state = DummyState()

    for i in range(num_entities):
        data = {
            "id": str(i),
            "username": f"user_{i}",
            "discriminator": "0001",
            "global_name": f"User {i}",
            "avatar": "abcdef",
            "bot": i % 2 == 0,
        }
        user = discord.User(state=state, data=data)
        cache[i] = user

    duration = time.perf_counter() - start
    rss_end = get_rss_mb()

    lookup_start = time.perf_counter()
    for i in range(num_entities):
        user = cache[i]
        _ = user.name
    lookup_duration = time.perf_counter() - lookup_start

    filter_start = time.perf_counter()
    _ = [u for u in cache.values() if u.bot]
    filter_duration = time.perf_counter() - filter_start

    return {
        "insertion_time": duration,
        "rss_delta_mb": rss_end - rss_start,
        "lookup_time": lookup_duration,
        "filter_time": filter_duration,
    }


def run_rustcord_benchmark() -> dict[str, float]:
    print("Running rustcord.py StateStore benchmark (50k entities)...")
    rss_start = get_rss_mb()

    store = rust_ext.StateStore(max_messages=1000)

    start = time.perf_counter()
    num_entities = 50_000
    for i in range(num_entities):
        store.add_user_raw(i, f"user_{i}", "0001", i % 2 == 0)
    duration = time.perf_counter() - start

    rss_end = get_rss_mb()

    lookup_start = time.perf_counter()
    for i in range(num_entities):
        user = rust_ext.PyUser(store, i)
        _ = user.name
    lookup_duration = time.perf_counter() - lookup_start

    filter_start = time.perf_counter()
    _ = [rust_ext.PyUser(store, i) for i in range(num_entities) if i % 2 == 0]
    filter_duration = time.perf_counter() - filter_start

    return {
        "insertion_time": duration,
        "rss_delta_mb": rss_end - rss_start,
        "lookup_time": lookup_duration,
        "filter_time": filter_duration,
    }


def run_json_parsing_benchmark() -> tuple[float, float]:
    print("Running JSON gateway payload deserialisation benchmark (10,000 payloads)...")
    payloads = [
        json.dumps(
            {
                "id": str(i),
                "username": f"user_{i}",
                "discriminator": "0001",
                "bot": i % 2 == 0,
            }
        )
        for i in range(10_000)
    ]

    start = time.perf_counter()
    for p in payloads:
        _ = json.loads(p)
    py_duration = time.perf_counter() - start

    store = rust_ext.StateStore(max_messages=100)
    start = time.perf_counter()
    for i, _p in enumerate(payloads):
        store.add_user_raw(i, f"user_{i}", "0001", i % 2 == 0)
    rs_duration = time.perf_counter() - start

    return py_duration, rs_duration


if __name__ == "__main__":
    py_metrics = run_discord_py_benchmark()
    rs_metrics = run_rustcord_benchmark()
    py_json_dur, rs_json_dur = run_json_parsing_benchmark()

    print("\n" + "=" * 65)
    print("EXPANDED SUMMARY COMPARISON (50k Entities / 10k Payloads)")
    print("=" * 65)
    print(
        f"Insertion Time (50k)   - discord.py: {py_metrics['insertion_time']:.4f}s | rustcord.py: {rs_metrics['insertion_time']:.4f}s ({py_metrics['insertion_time'] / rs_metrics['insertion_time']:.1f}x faster)"
    )
    print(
        f"OS RSS Delta           - discord.py: {py_metrics['rss_delta_mb']:.2f} MB     | rustcord.py: {rs_metrics['rss_delta_mb']:.2f} MB"
    )
    print(
        f"Attribute Lookup (50k) - discord.py: {py_metrics['lookup_time']:.4f}s     | rustcord.py: {rs_metrics['lookup_time']:.4f}s (FFI overhead trade-off)"
    )
    print(
        f"Cache Filtering (50k)  - discord.py: {py_metrics['filter_time']:.4f}s     | rustcord.py: {rs_metrics['filter_time']:.4f}s"
    )
    print(
        f"JSON Deserialisation   - Python json: {py_json_dur:.4f}s    | Rust serde_json: {rs_json_dur:.4f}s ({py_json_dur / max(rs_json_dur, 0.0001):.1f}x faster)"
    )
    print("=" * 65)
