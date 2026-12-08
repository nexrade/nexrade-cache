//! 1.4.8 — `MEMORY PURGE` runs the allocator hook installed by the binary;
//! the auto-purge policy itself is unit-tested in `alloc_purge`.

use std::sync::atomic::{AtomicUsize, Ordering};

use nexrade_core::command::dispatch_with_user;
use nexrade_core::db::Db;
use nexrade_core::resp::Resp;

fn cmd(args: &[&str]) -> Vec<Resp> {
    args.iter().map(|s| Resp::bulk_str(*s)).collect()
}

static PURGE_CALLS: AtomicUsize = AtomicUsize::new(0);

fn probe() -> bool {
    PURGE_CALLS.fetch_add(1, Ordering::SeqCst);
    true
}

#[tokio::test]
async fn memory_purge_invokes_installed_hook_and_replies_ok() {
    // This test binary is its own process, so installing the hook here
    // cannot leak into other test files.
    assert!(
        nexrade_core::alloc_purge::set_allocator_purge(probe),
        "hook install must win in a fresh process"
    );

    let before = PURGE_CALLS.load(Ordering::SeqCst);
    let r = dispatch_with_user(
        &Db::default(),
        cmd(&["MEMORY", "PURGE"]),
        0,
        None,
        "default",
    )
    .await;
    assert!(
        matches!(r, Resp::SimpleString(ref s) if s == "OK"),
        "MEMORY PURGE must stay Redis-compatible, got {r:?}"
    );
    assert_eq!(
        PURGE_CALLS.load(Ordering::SeqCst),
        before + 1,
        "MEMORY PURGE must run the installed hook exactly once"
    );
}

#[tokio::test]
async fn info_reports_honest_fragmentation_on_empty_dataset() {
    // An empty dataset with retained RSS is exactly the churn shape; the
    // floored denominator makes the ratio loud instead of a flat 1.0.
    // (RSS here is the test process's own, which is always > 0 on this
    // platform — the empty store guarantees live == 0.)
    let db = Db::default();
    let r = dispatch_with_user(&db, cmd(&["INFO", "memory"]), 0, None, "default").await;
    let bulk = match &r {
        Resp::BulkString(Some(b)) => String::from_utf8_lossy(b).into_owned(),
        other => panic!("expected bulk INFO reply, got {other:?}"),
    };
    assert!(bulk.contains("mem_fragmentation_ratio:"), "{bulk}");
    assert!(bulk.contains("mem_fragmentation_bytes:"), "{bulk}");
    let ratio: f64 = bulk
        .lines()
        .find_map(|l| l.strip_prefix("mem_fragmentation_ratio:"))
        .and_then(|v| v.parse().ok())
        .expect("ratio must be numeric");
    // `1.00` was the old misleading fallback for an empty dataset; with
    // real RSS the ratio must now exceed it. (Gated like resource.rs's
    // platform tests: the exotic-platform RSS reader returns 0.)
    #[cfg(any(target_os = "linux", target_os = "macos", windows))]
    assert!(
        ratio > 1.0,
        "empty-but-fat process must not report 1.0: {bulk}"
    );
    #[cfg(not(any(target_os = "linux", target_os = "macos", windows)))]
    let _ = ratio;
}
