# Rustcord (`rustcord.py`) - Developer & AI Agent Guidelines (`AGENTS.md`)

Welcome to the **Rustcord** (`rustcord.py`) codebase — a high-performance Rust rewrite of `discord.py` that guarantees 100% public surface compatibility while treating Rust memory objects as the single source of truth to dramatically reduce memory usage for large bots.

This document serves as the authoritative, production-ready reference for developers, AI coding agents, and contributors. All code modifications, architectural additions, PyO3 bindings, and Discord protocol implementations must strictly adhere to the guidelines set forth herein.

---

## 1. Python & Rust Environment, Testing & Code Quality (`uv`, `cargo`, `maturin`)

- **Python Execution:** All Python terminal commands MUST be prefixed with `uv run` to use the virtual environment (e.g., `uv run python3 ...`).
- **Python Testing:** Pytest **MUST** be run with the following command:
  ```bash
  uv run python3 -m pytest
  ```
- **Rust Testing & Building:** 
  - Build/develop the extension: `maturin develop` or `cargo build`
  - Run Rust tests: `cargo test`
  - **Rebuild Before Testing:** Whenever any Rust file under `crates/` changes, run `uv run maturin develop` before running `pytest` so Python tests exercise the freshly compiled `_rustcord` extension.
  - **PyO3 Crate Features:** Do NOT hardcode `extension-module` in `crates/rustcord-py/Cargo.toml` (`pyo3 = "0.30"` is sufficient; `maturin` enables `extension-module` automatically for wheel builds while keeping `cargo test` linkable).
- **Linting & Formatting (Python):**
  - Lint check: `uv run ruff check .`
  - Format check: `uv run ruff format --check .`
- **Dependency Management:** Managed via `uv.lock` and `Cargo.toml`. Python dependencies MUST be added by running `uv add` (with `BypassSandbox: true`). **Never** edit `pyproject.toml` manually to add Python dependencies.

---

## 2. Core Architectural Mandates

1. **100% Public Surface Compatibility:**
   - Every public class, method, attribute, property, argument, type annotation, exception, and behavior must match `discord.py` exactly (`discord.py` reference source is located at `/home/divyam/refs/discord.py/discord`).
   - Existing bots must be able to swap `import discord` for `import rustcord as discord` without changing application logic.
   - Match `__init__.py` exports **exactly** (`from . import utils as utils`, never `from .utils import *`; do not wildcard-export internal modules such as `backoff` or `mixins`).
   - When a module temporarily depends on a future milestone (e.g., `app_commands`), guard both the `(ImportError, ModuleNotFoundError)` import and any runtime call site with an explicit `NotImplementedError` rather than letting `None` fail with `TypeError`.
2. **Rust-Backed State as Source of Truth:**
   - Guilds, members, channels, roles, emojis, messages, and caches must be stored natively in optimized Rust data structures (e.g., `dashmap`, arena allocators, or thread-safe lock-free stores).
   - Python objects act as lightweight PyO3 proxy wrappers referencing Rust memory pointers (`Arc<RwLock<T>>` or similar handles) to eliminate Python heap bloat for large bot caches.
   - **No Pure-Python Shortcuts:** Whenever a milestone specifies Rust-backed primitives, state, or I/O, implement the core type in `crates/rustcord-core`, expose the PyO3 binding in `crates/rustcord-py` (using `#[pyclass(subclass)]` when Python classes inherit from it), and wire Python to delegate to Rust—never leave a pure-Python copy as "done".
   - **PyO3 Proxy Contracts:** All proxy classes (`PyUser`, `PyGuild`, `PyChannel`, `PyRole`, `PyMember`, `PyMessage`) must implement `__hash__`, `__eq__`, `__repr__`, and query Rust `StateStore` on-demand using `store.borrow(py)`.
   - **StateStore Cascading Eviction:** Deleting parent entities (e.g., `remove_guild`) must atomically cascade to all child entities (members, roles, channels, messages) to prevent orphaned memory leaks. Respect bounded cache limits (`max_messages == 0`).
3. **Runtime & Concurrency Integration:**
   - Bridge Rust's high-performance `tokio` async runtime with Python's `asyncio` event loop seamlessly.
   - Handle WebSocket gateway sharding, payload parsing (`serde_json`), and HTTP rate-limited requests (`reqwest`) natively in Rust.
   - **HTTP & Rate Limiting Invariants:** Track per-route `X-RateLimit-*` buckets, handle `429 Too Many Requests` with automatic asynchronous sleep/retry backoff, handle `204 No Content` as `None` (never string `"null"`), and preserve existing `"Bot "` or `"Bearer "` authorization prefixes.
4. **Graceful Error Handling:**
   - Catch and translate Rust errors and Discord API failures into standard `discord.py` exceptions (`HTTPException`, `NotFound`, `Forbidden`, `RateLimited`, `DiscordServerError`). Never leak raw generic `RuntimeError` strings to Python users.
5. **Milestone Completeness Gate:**
   - Never mark a milestone complete with unfinished stubs, mock implementations, dead code variables, or missing tests. Every component in a milestone must have matching Rust and Python test coverage before proceeding.

---

## 3. Coding Standards & Best Practices

1. **Type Hinting:** Use strict type annotations (`from __future__ import annotations`, explicit generics, `Optional`, `List`, `Any`).
2. **Asynchronous Design:** Never block event loops. Wrap blocking operations or heavy computations appropriately.
3. **British Orthographic Conventions:** Every string literal, variable name, function name, class name, comment, git commit message, and documentation string throughout the codebase **MUST STRICTLY** follow British orthographic conventions (e.g., colour, behaviour, optimised, initialise, licence).
   - *Exceptions:* External libraries and third-party APIs whose naming conventions or string outputs cannot be controlled.
4. **Workspace Hygiene:** When renaming or restructuring packages, immediately delete orphaned files and directories rather than leaving stale modules behind.

---

## 4. Automated Conventional Commits & Version Control

AI agents are required to manage git commits automatically during task execution:
1. **Automatic Commits:** Commit completed logical units of work automatically as changes are made and verified (passing tests and linting).
2. **Conventional Commit Style:** All commit messages must strictly follow the Conventional Commits specification (e.g., `feat:`, `fix:`, `refactor:`, `chore:`, `docs:`, `test:`).
3. **Atomic & Smaller Commits:** If a task is large or multi-faceted, break it down into logical, smaller, atomic commits rather than one massive monolithic commit.
4. **No Branch Management:** Branch creation, switching, and merging are handled externally by the user prior to prompting the AI. Agents operate directly on the current checked-out branch.

---

## 5. Upstream `discord.py` Synchronization & Version Mirroring

1. **Tracked Upstream Reference Submodule:**
   - Upstream `discord.py` reference source is tracked as a Git submodule under `vendor/discord.py`.
   - When syncing with a new upstream release tag, update the submodule pointer: `git submodule update --remote vendor/discord.py`.
2. **Upstream Diff Inspection:**
   - Always analyze upstream changes prior to feature implementation using: `git diff HEAD~1 HEAD -- vendor/discord.py`.
3. **Mandatory Parity Auditing:**
   - After syncing upstream references or modifying public APIs, run the parity audit tool to guarantee 100% public surface symbol parity:
     ```bash
     uv run python3 tools/parity_audit.py
     ```
4. **Version Mirroring:**
   - Mirror upstream semantic versioning (e.g., matching `discord.py` version tags in `src/rustcord/__init__.py`).
   - Automated GitHub Actions monitor upstream `discord.py` releases and open draft PRs for maintenance tracking.

---

## 6. Release Management & PyPI Publishing

1. **Version Nomenclature (PEP 440 vs Cargo SemVer):**
   - Alpha: Python `X.Y.ZaN` -> Cargo `X.Y.Z-alpha.N` (e.g. `2.7.1a1` -> `2.7.1-alpha.1`)
   - Beta: Python `X.Y.ZbN` -> Cargo `X.Y.Z-beta.N` (e.g. `2.7.1b2` -> `2.7.1-beta.2`)
   - Release Candidate: Python `X.Y.ZrcN` -> Cargo `X.Y.Z-rc.N` (e.g. `2.7.1rc1` -> `2.7.1-rc.1`)
   - Stable: Python `X.Y.Z` -> Cargo `X.Y.Z` (e.g. `2.7.1`)

2. **Files to Update for a Release:**
   - `pyproject.toml`: `version = "X.Y.ZbN"` (PEP 440)
   - `crates/rustcord-py/Cargo.toml`: `version = "X.Y.Z-beta.N"` (Cargo SemVer)
   - `src/rustcord/__init__.py`: 
     - `__version__ = "X.Y.ZbN"`
     - `version_info = VersionInfo(major=X, minor=Y, micro=Z, releaselevel="beta", serial=N)`
   - `tests/test_parity_smoke.py`: Update `test_version()` to assert the correct `__version__` and major/minor version numbers.
   - `uv.lock` and `Cargo.lock`: Always include lock files in the release commit.

3. **Mandatory Build, Test & Lint Verification:**
   Before cutting a release tag, always run:
   ```bash
   uv run maturin develop
   uv run python3 -m pytest
   cargo test
   uv run ruff check .
   ```

4. **Cutting & Tagging the Release (Agent Role):**
   - Stage and commit changes:
     ```bash
     git add pyproject.toml crates/rustcord-py/Cargo.toml src/rustcord/__init__.py tests/test_parity_smoke.py uv.lock Cargo.lock
     git commit -m "chore: prepare release vX.Y.ZbN"
     ```
   - Create annotated tag locally (do not push to origin):
     ```bash
     git tag vX.Y.ZbN
     ```
   - **Boundary Constraint:** AI agents prepare, test, commit, and tag the release locally, but **do not push to origin, create the GitHub Release, or trigger publishing themselves** (human review/action is required to review, push, and publish the release).

5. **CI/CD Execution:**
   - Once pushed by a human, when the GitHub Release is published (or workflow dispatch triggered), GitHub Actions (`release.yml`) builds multi-platform wheels (Linux x86_64, aarch64, musl, Android aarch64) using `maturin` and Python 3.15, and publishes securely to PyPI using Trusted Publishers (OIDC).
