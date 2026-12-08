//! Allocator-aware memory release ("purge").
//!
//! The global allocator is declared by the *binary* — mimalloc on Windows,
//! jemalloc on Linux/macOS (see `nexrade-cli/src/main.rs`) — not by this
//! library crate. So core exposes this small hook registry: the binary
//! installs the implementation matching its allocator at startup, and
//! `MEMORY PURGE` plus the background tick call through it.
//!
//! Why this exists: under write-then-delete churn (short TTLs, expiry
//! storms) the allocators retain freed pages instead of returning them to
//! the OS. Measured on the Windows/mimalloc build (1.4.7): 5 rounds of
//! 200k × 100 B keys with 5 s TTLs, fully expired between rounds, grew
//! RSS without bound — 176 MB and climbing at round 5 — while `dbsize=0`
//! and `used_memory=0` (Redis, whose jemalloc purges dirty pages, stays
//! flat at ~26 MB). With the purges wired in, the same test plateaus at
//! a bounded ~120 MB (mimalloc v3 keeps a reusable abandoned-page pool
//! at roughly the burst's working set — subsequent rounds reuse it
//! instead of growing).
//!
//! Thread placement matters on mimalloc: `mi_collect` only reclaims the
//! calling thread's heap plus the process-wide arena purge (measured: a
//! freeing thread's collect reclaims 100 %, a bystander's ≈ 0). So the
//! listener's tick purges in the same iteration as its expiry frees, and
//! the purge *epoch* below lets connection loops run the hook on their
//! own worker threads.

use std::cell::Cell;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::OnceLock;

/// What the binary installs: run the allocator-specific purge.
/// Returns whether the purge ran. The allocators report almost nothing
/// about what was reclaimed, so this is "attempted successfully", not
/// "bytes freed" — callers re-read RSS for the observable delta.
pub type PurgeFn = fn() -> bool;

static PURGE_HOOK: OnceLock<PurgeFn> = OnceLock::new();

/// Global purge epoch. Purges must run on the threads that own the
/// allocations — mimalloc's `mi_collect` only reclaims the *calling
/// thread's* heap (verified empirically: 31.7 MB → 5.7 MB from the
/// owning thread, ~0 from any other) — so `MEMORY PURGE` and the
/// background tick bump this counter and let each connection loop run
/// the hook on its own thread.
static PURGE_EPOCH: AtomicU64 = AtomicU64::new(0);

thread_local! {
    /// Epoch this thread last purged in. Marks each worker thread as
    /// needing one purge per epoch, regardless of which connection
    /// happens to be running on it.
    static LAST_PURGED_EPOCH: Cell<u64> = const { Cell::new(0) };
}

/// Install the purge implementation matching the binary's global
/// allocator. The first installation wins; later calls are ignored so
/// nothing can silently swap a tested implementation mid-process.
pub fn set_allocator_purge(f: PurgeFn) -> bool {
    PURGE_HOOK.set(f).is_ok()
}

/// Run the installed purge on the calling thread. `None` when no binary
/// installed a hook (library / wasm embeds): there is nothing to do,
/// and callers keep Redis-compatible `+OK` semantics.
pub fn allocator_purge() -> Option<bool> {
    PURGE_HOOK.get().map(|f| f())
}

/// Ask every connection thread to purge: bump the epoch. Threads
/// observe it via [`thread_purge_if_due`] in the connection loop —
/// busy threads on their next command, idle ones within their 50 ms
/// wake — and each purges its own heap once per epoch.
pub fn request_purge_on_threads() {
    PURGE_EPOCH.fetch_add(1, Ordering::AcqRel);
}

/// Run the purge hook on the calling thread if it has not already
/// purged in the current epoch. The connection loop calls this every
/// iteration; together with task migration that covers every worker
/// thread hosting connections.
pub fn thread_purge_if_due() -> bool {
    let epoch = PURGE_EPOCH.load(Ordering::Acquire);
    if LAST_PURGED_EPOCH.with(|c| c.get()) == epoch {
        return false;
    }
    LAST_PURGED_EPOCH.with(|c| c.set(epoch));
    allocator_purge().unwrap_or(false)
}

/// Minimum retained bytes (RSS − live) before the background tick warns
/// about allocator retention. Below this, purging is not worth the
/// sweep cost — idle processes legitimately sit at a few tens of MB.
pub const AUTO_PURGE_MIN_RETAINED: usize = 64 * 1024 * 1024;

/// Minimum RSS/live ratio before the background tick warns. 4× keeps
/// steady-state servers — live data plus per-entry allocator overhead is
/// ~2× live — out of the path, and targets the churn shape: dataset
/// gone, pages retained.
pub const AUTO_PURGE_MIN_RATIO: usize = 4;

/// Decide whether the background tick should warn about allocator
/// retention (the tick purges on expiry drains directly; this policy
/// covers retention no drain tick could release — e.g. churn freed on a
/// client thread that then disconnected). Kept pure so tests can pin
/// the policy: retained ≥ [`AUTO_PURGE_MIN_RETAINED`] **and**
/// RSS ≥ [`AUTO_PURGE_MIN_RATIO`] × live.
pub fn should_auto_purge(rss: usize, live: usize) -> bool {
    rss.saturating_sub(live) >= AUTO_PURGE_MIN_RETAINED
        && rss >= live.saturating_mul(AUTO_PURGE_MIN_RATIO)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn churn_shape_triggers() {
        // The measured reproduction: dataset fully expired, RSS retained.
        assert!(should_auto_purge(176 * 1024 * 1024, 0));
        // Mid-churn: most of the dataset live, pages still retained.
        assert!(should_auto_purge(200 * 1024 * 1024, 20 * 1024 * 1024));
    }

    #[test]
    fn steady_state_shape_does_not_trigger() {
        // Production shape: ~2.2× live (per-entry allocation overhead).
        assert!(!should_auto_purge(4_600_000_000, 2_100_000_000));
        // Even a transient save spike at 3× stays out of the sweep path.
        assert!(!should_auto_purge(6_000_000_000, 2_100_000_000));
    }

    #[test]
    fn small_processes_are_below_the_floor() {
        assert!(!should_auto_purge(40 * 1024 * 1024, 5 * 1024 * 1024));
        assert!(!should_auto_purge(8 * 1024 * 1024, 0));
    }

    #[test]
    fn epoch_marks_threads_due_exactly_once() {
        // Before any request, threads are up to date.
        assert!(!thread_purge_if_due());
        request_purge_on_threads();
        // First observation after the bump purges (no hook → false, but
        // "ran" is not observable here; the second call must be a no-op).
        let _ = thread_purge_if_due();
        assert!(!thread_purge_if_due());
        request_purge_on_threads();
        let _ = thread_purge_if_due();
        assert!(!thread_purge_if_due());
    }
}
