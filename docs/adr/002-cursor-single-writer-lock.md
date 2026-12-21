# ADR 002: Single-Writer Locking for the Cursor Store

## Status
Accepted

## Context
`cursor_file` persists each contract's last-seen Horizon paging token to disk so polling can resume after a restart without reprocessing already-seen transactions. `CursorMap::save_to_file` writes atomically (temp file + fsync + rename), which protects against a single writer crashing mid-write, but it does nothing to prevent two separate `txwatch-poller` processes from being pointed at the same `cursor_file` concurrently.

If that happens, both processes load the same starting state, poll independently, and periodically overwrite the same file with their own in-memory view of the cursor — "last writer wins" with no detection. Depending on timing this can silently discard the more advanced process's progress (causing duplicate transactions/alerts) or vice versa (causing silently skipped transactions). This is a real operational risk: e.g. a deploy that briefly runs the old and new process side by side, or an operator accidentally starting a second instance against a shared config/volume.

## Options Considered

1. **Document "don't do that" and rely on deployment discipline.**
   - *Pros*: No code changes.
   - *Cons*: Silent data corruption is possible and the failure mode (missed or duplicated alerts) is hard to diagnose after the fact. Not acceptable for an alerting system.

2. **Process-level advisory file lock (`flock`) on a sibling `<cursor_file>.lock`.**
   - *Pros*: Standard Unix mechanism; held for the process's lifetime and released automatically on exit (including a crash, since the kernel releases `flock`s when the holding fd closes); fails fast at startup rather than corrupting data later; no new runtime dependency ancestors (only a single `extern "C"` call to `flock`, no new crate).
   - *Cons*: Advisory, not mandatory — a process that doesn't go through `CursorFileLock` could still write concurrently. Unix-specific as implemented; non-Unix targets are refused outright at startup rather than silently unprotected.

3. **Distributed lock (e.g. a lock row in a shared database).**
   - *Pros*: Works across hosts, not just one filesystem.
   - *Cons*: TxWatch has no database dependency today; adding one solely for this would be a large increase in operational surface for a problem that is in practice single-host (the cursor file itself is host-local).

## Decision
Adopt **Option 2**: `txwatch_poller::cursor::CursorFileLock::acquire(cursor_file)` takes an exclusive, non-blocking `flock` on `<cursor_file>.lock` and is held for the lifetime of the watch loop (`run_watch` in the CLI). If another process already holds the lock, `acquire` returns an error immediately and the CLI refuses to start, rather than silently running with an un-synchronized cursor store.

This is enforced at the CLI entry point (`crates/cli/src/main.rs::run_watch`), ahead of spawning the poller, so a misconfigured duplicate process fails before it ever touches Horizon or the cursor file.

## Consequences
- Two `txwatch-poller` processes configured with the same `cursor_file` can no longer both run: the second to start exits with a clear "already locked by another process" error instead of silently racing writes.
- Operators doing a rolling deploy against a shared `cursor_file` must fully stop the old process before starting the new one (a brief overlap will now fail loudly rather than corrupt the cursor file).
- The lock is per-`cursor_file` path, so distinct pollers with distinct cursor files remain fully independent.
- This is advisory locking: it only protects processes that go through `CursorFileLock`. It does not protect against, e.g., a human directly editing the cursor file while the poller runs — that was already undefined behavior before this change.
