//! Opaque server-side snapshot store for stateful Python REPL turns.

use super::quota::{LogEvictor, LogQuota, lock, private_file};
use super::state::TaskError;
use crate::id::random_chars;
use crate::lease::{BytePool, Owned, Owner};
use std::collections::HashMap;
use std::io::{Read, Write};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

/// Maximum byte size of a single serialized REPL snapshot (64 MiB).
pub(crate) const MAX_SNAPSHOT_BYTES: usize = 64 * 1024 * 1024;

struct ReplEntry {
    path: PathBuf,
    bytes: u64,
    last_used: Instant,
    in_use: bool,
    committed: bool,
}

/// Exclusive per-session turn lock. Dropping an uncommitted guard clears `in_use`
/// (and removes an uncommitted brand-new session entry).
pub(crate) struct ReplTurnGuard {
    entries: Arc<Mutex<HashMap<String, ReplEntry>>>,
    session_id: String,
    had_prior_snapshot: bool,
    active: bool,
}

impl ReplTurnGuard {
    #[allow(dead_code)]
    pub(crate) fn session_id(&self) -> &str {
        &self.session_id
    }

    #[allow(dead_code)]
    pub(crate) fn had_prior_snapshot(&self) -> bool {
        self.had_prior_snapshot
    }

    fn release(&mut self) {
        if !self.active {
            return;
        }
        self.active = false;
        let mut entries = lock(&self.entries);
        if let Some(entry) = entries.get_mut(&self.session_id) {
            if entry.committed {
                entry.in_use = false;
            } else {
                entries.remove(&self.session_id);
            }
        }
    }
}

impl Drop for ReplTurnGuard {
    fn drop(&mut self) {
        self.release();
    }
}

/// Manages opaque `<Tasks.dir>/repl/<sessionId>.monty` snapshot blobs.
pub(super) struct ReplStore {
    dir: PathBuf,
    max_sessions: usize,
    entries: Arc<Mutex<HashMap<String, ReplEntry>>>,
}

impl ReplStore {
    pub(super) fn new(tasks_dir: &std::path::Path, max_sessions: usize) -> Self {
        Self {
            dir: tasks_dir.join("repl"),
            max_sessions,
            entries: Arc::new(Mutex::new(HashMap::new())),
        }
    }

    /// Atomically reserves a turn on an existing committed session or allocates a fresh
    /// 12-character Crockford base32 session ID.
    pub(super) fn reserve_turn(
        &self,
        session_id: Option<&str>,
    ) -> Result<ReplTurnGuard, TaskError> {
        let mut entries = lock(&self.entries);
        match session_id {
            Some(id) => {
                let Some(entry) = entries.get_mut(id) else {
                    return Err(TaskError::Validation(format!(
                        "Unknown or expired Python sessionId '{id}'; omit sessionId to start a new session."
                    )));
                };
                if entry.in_use {
                    return Err(TaskError::Validation(format!(
                        "Python session '{id}' is currently running another turn."
                    )));
                }
                if !entry.committed {
                    return Err(TaskError::Validation(format!(
                        "Unknown or expired Python sessionId '{id}'; omit sessionId to start a new session."
                    )));
                }
                entry.in_use = true;
                Ok(ReplTurnGuard {
                    entries: Arc::clone(&self.entries),
                    session_id: id.to_owned(),
                    had_prior_snapshot: true,
                    active: true,
                })
            }
            None => {
                let mut id = None;
                for _ in 0..8 {
                    let candidate = random_chars(12).map_err(|error| {
                        TaskError::Io(format!("Cannot generate Python sessionId: {error}"))
                    })?;
                    if !entries.contains_key(&candidate) {
                        id = Some(candidate);
                        break;
                    }
                }
                let id = id.ok_or_else(|| {
                    TaskError::Io("Cannot allocate a unique Python sessionId.".into())
                })?;
                entries.insert(
                    id.clone(),
                    ReplEntry {
                        path: self.dir.join(format!("{id}.monty")),
                        bytes: 0,
                        last_used: Instant::now(),
                        in_use: true,
                        committed: false,
                    },
                );
                Ok(ReplTurnGuard {
                    entries: Arc::clone(&self.entries),
                    session_id: id,
                    had_prior_snapshot: false,
                    active: true,
                })
            }
        }
    }

    /// Loads the committed snapshot for `guard`, charging `memory` before allocating the buffer.
    pub(super) fn load_snapshot(
        &self,
        guard: &ReplTurnGuard,
        memory: &Arc<BytePool>,
    ) -> Result<Option<Owned<Vec<u8>>>, TaskError> {
        if !guard.had_prior_snapshot {
            return Ok(None);
        }
        let path = {
            let entries = lock(&self.entries);
            let Some(entry) = entries.get(&guard.session_id) else {
                return Err(TaskError::Validation(format!(
                    "Unknown or expired Python sessionId '{}'; omit sessionId to start a new session.",
                    guard.session_id
                )));
            };
            entry.path.clone()
        };
        let file = std::fs::File::open(&path).map_err(|error| {
            TaskError::Io(format!(
                "Cannot open Python session '{}' snapshot: {error}.",
                guard.session_id
            ))
        })?;
        let len = file
            .metadata()
            .map_err(|error| {
                TaskError::Io(format!(
                    "Cannot stat Python session '{}' snapshot: {error}.",
                    guard.session_id
                ))
            })?
            .len();
        if len > MAX_SNAPSHOT_BYTES as u64 {
            return Err(TaskError::Io(format!(
                "Python session '{}' snapshot exceeds the 64 MiB limit.",
                guard.session_id
            )));
        }
        let size = len as usize;
        let lease = memory.try_acquire(size).ok_or_else(|| {
            TaskError::Overload(format!(
                "Server active memory budget ({} bytes) is full while loading Python session '{}'.",
                memory.limit(),
                guard.session_id
            ))
        })?;
        let mut bytes = Vec::new();
        bytes.try_reserve_exact(size).map_err(|_| {
            TaskError::Overload(format!(
                "Cannot allocate {size} bytes for Python session '{}' snapshot.",
                guard.session_id
            ))
        })?;
        let mut limited = file.take(len.saturating_add(1));
        limited.read_to_end(&mut bytes).map_err(|error| {
            TaskError::Io(format!(
                "Cannot read Python session '{}' snapshot: {error}.",
                guard.session_id
            ))
        })?;
        if bytes.len() > MAX_SNAPSHOT_BYTES {
            return Err(TaskError::Io(format!(
                "Python session '{}' snapshot exceeds the 64 MiB limit.",
                guard.session_id
            )));
        }
        if bytes.len() != size {
            return Err(TaskError::Io(format!(
                "Python session '{}' snapshot size changed while reading.",
                guard.session_id
            )));
        }
        Ok(Some(Owned::new(bytes, Owner::new(lease))))
    }

    /// Transactionally commits `bytes` for `guard`'s session without holding the store lock
    /// across disk I/O or `LogQuota::reserve`.
    pub(super) fn commit_snapshot(
        &self,
        mut guard: ReplTurnGuard,
        bytes: &[u8],
        quota: &LogQuota,
        evictor: &dyn LogEvictor,
        stopping: &AtomicBool,
    ) -> Result<String, TaskError> {
        if bytes.len() > MAX_SNAPSHOT_BYTES {
            return Err(TaskError::Io(format!(
                "Python session snapshot exceeds the {} MiB limit.",
                MAX_SNAPSHOT_BYTES / (1024 * 1024)
            )));
        }
        if stopping.load(Ordering::Acquire) {
            return Err(TaskError::Io(
                "The server is shutting down; the Python session was not saved.".into(),
            ));
        }

        let new_bytes = bytes.len() as u64;
        if !quota.reserve(new_bytes, evictor) {
            return Err(TaskError::Overload(
                "Python session snapshot exceeds the 4 GiB total task output limit.".into(),
            ));
        }
        let refund_uncreated = |quota: &LogQuota| {
            if new_bytes > 0 {
                quota.log_bytes.fetch_sub(new_bytes, Ordering::SeqCst);
            }
        };

        if stopping.load(Ordering::Acquire) {
            refund_uncreated(quota);
            return Err(TaskError::Io(
                "The server is shutting down; the Python session was not saved.".into(),
            ));
        }
        if let Err(error) = crate::platform::runtime::create_private(&self.dir) {
            refund_uncreated(quota);
            return Err(TaskError::Io(format!(
                "Cannot create Python session snapshot directory: {error}."
            )));
        }

        let nonce = match random_chars(8) {
            Ok(nonce) => nonce,
            Err(error) => {
                refund_uncreated(quota);
                return Err(TaskError::Io(format!(
                    "Cannot name Python session temp file: {error}."
                )));
            }
        };
        let id = guard.session_id.clone();
        let tmp_path = self.dir.join(format!("{id}.monty.tmp.{nonce}"));
        let target_path = self.dir.join(format!("{id}.monty"));

        let mut file = match private_file(&tmp_path) {
            Ok(file) => file,
            Err(error) => {
                refund_uncreated(quota);
                return Err(TaskError::Io(format!(
                    "Cannot create Python session snapshot temp file: {error}."
                )));
            }
        };
        if let Err(error) = file.write_all(bytes).and_then(|()| file.sync_data()) {
            drop(file);
            quota.reclaim_file(tmp_path, new_bytes);
            return Err(TaskError::Io(format!(
                "Cannot write Python session snapshot: {error}."
            )));
        }
        drop(file);

        if stopping.load(Ordering::Acquire) {
            quota.reclaim_file(tmp_path, new_bytes);
            return Err(TaskError::Io(
                "The server is shutting down; the Python session was not saved.".into(),
            ));
        }

        if let Err(error) = crate::files::write::replace_file_atomic(&tmp_path, &target_path) {
            quota.reclaim_file(tmp_path, new_bytes);
            return Err(TaskError::Io(format!(
                "Cannot commit Python session snapshot: {error}."
            )));
        }

        let evicted = {
            let mut entries = lock(&self.entries);
            let old_bytes = if let Some(entry) = entries.get_mut(&id) {
                let prev = if entry.committed { entry.bytes } else { 0 };
                entry.path = target_path;
                entry.bytes = new_bytes;
                entry.last_used = Instant::now();
                entry.in_use = false;
                entry.committed = true;
                prev
            } else {
                entries.insert(
                    id.clone(),
                    ReplEntry {
                        path: target_path,
                        bytes: new_bytes,
                        last_used: Instant::now(),
                        in_use: false,
                        committed: true,
                    },
                );
                0
            };
            guard.active = false;
            if old_bytes > 0 {
                quota.log_bytes.fetch_sub(old_bytes, Ordering::SeqCst);
            }

            let committed_count = entries.values().filter(|entry| entry.committed).count();
            let mut victims = Vec::new();
            if committed_count > self.max_sessions {
                let mut excess = committed_count - self.max_sessions;
                let mut idle: Vec<(Instant, String)> = entries
                    .iter()
                    .filter(|(key, entry)| entry.committed && !entry.in_use && key.as_str() != id)
                    .map(|(key, entry)| (entry.last_used, key.clone()))
                    .collect();
                idle.sort();
                for (_, victim_id) in idle {
                    if excess == 0 {
                        break;
                    }
                    if let Some(victim) = entries.remove(&victim_id) {
                        victims.push((victim.path, victim.bytes));
                        excess -= 1;
                    }
                }
            }
            victims
        };

        for (path, bytes) in evicted {
            quota.reclaim_file(path, bytes);
        }
        Ok(id)
    }

    /// Releases an active turn without modifying any previously committed snapshot.
    pub(super) fn rollback_turn(&self, mut guard: ReplTurnGuard) {
        guard.release();
    }

    /// Returns the oldest idle committed session `(id, last_used)`.
    pub(super) fn oldest_idle(&self) -> Option<(String, Instant)> {
        let entries = lock(&self.entries);
        entries
            .iter()
            .filter(|(_, entry)| entry.committed && !entry.in_use)
            .min_by(|(id_a, a), (id_b, b)| {
                a.last_used.cmp(&b.last_used).then_with(|| id_a.cmp(id_b))
            })
            .map(|(id, entry)| (id.clone(), entry.last_used))
    }

    /// Evicts a single idle committed session, reclaiming its disk bytes via `quota`.
    pub(super) fn evict_idle(&self, id: &str, quota: &LogQuota) -> bool {
        let removed = {
            let mut entries = lock(&self.entries);
            match entries.get(id) {
                Some(entry) if entry.committed && !entry.in_use => entries.remove(id),
                _ => None,
            }
        };
        if let Some(entry) = removed {
            quota.reclaim_file(entry.path, entry.bytes);
            true
        } else {
            false
        }
    }

    /// Expires idle committed sessions whose `last_used` is at least `ttl` before `now`.
    pub(super) fn expire_idle_at(&self, now: Instant, ttl: Duration, quota: &LogQuota) {
        let expired: Vec<(PathBuf, u64)> = {
            let mut entries = lock(&self.entries);
            let expired_ids: Vec<String> = entries
                .iter()
                .filter(|(_, entry)| {
                    entry.committed
                        && !entry.in_use
                        && now.saturating_duration_since(entry.last_used) >= ttl
                })
                .map(|(id, _)| id.clone())
                .collect();
            let mut removed = Vec::with_capacity(expired_ids.len());
            for id in expired_ids {
                if let Some(entry) = entries.remove(&id) {
                    removed.push((entry.path, entry.bytes));
                }
            }
            removed
        };
        for (path, bytes) in expired {
            quota.reclaim_file(path, bytes);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::AtomicUsize;

    struct NoopEvictor;

    impl LogEvictor for NoopEvictor {
        fn evict_oldest_logs(&self) {}
    }

    struct ReplEvictor<'a> {
        store: &'a ReplStore,
        quota: &'a LogQuota,
    }

    impl LogEvictor for ReplEvictor<'_> {
        fn evict_oldest_logs(&self) {
            while self.quota.log_bytes.load(Ordering::SeqCst) > self.quota.log_limit {
                let Some((id, _)) = self.store.oldest_idle() else {
                    break;
                };
                if !self.store.evict_idle(&id, self.quota) {
                    break;
                }
            }
        }
    }

    fn temp_root(tag: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!(
            "fastexec-repl-test-{tag}-{}-{}",
            std::process::id(),
            random_chars(8).unwrap()
        ));
        crate::platform::runtime::create_private(&dir).unwrap();
        dir
    }

    #[test]
    fn commit_reload_and_overwrite_preserve_exact_bytes() {
        let root = temp_root("commit-reload");
        let store = ReplStore::new(&root, 8);
        let quota = LogQuota::new();
        let stopping = AtomicBool::new(false);
        let pool = BytePool::new(1024 * 1024);

        let guard = store.reserve_turn(None).unwrap();
        assert!(!guard.had_prior_snapshot());
        assert_eq!(guard.session_id().len(), 12);
        assert!(store.load_snapshot(&guard, &pool).unwrap().is_none());

        let id = store
            .commit_snapshot(guard, b"turn-1-state", &quota, &NoopEvictor, &stopping)
            .unwrap();
        assert_eq!(quota.log_bytes.load(Ordering::SeqCst), 12);

        let guard2 = store.reserve_turn(Some(&id)).unwrap();
        assert!(guard2.had_prior_snapshot());
        let loaded = store.load_snapshot(&guard2, &pool).unwrap().unwrap();
        assert_eq!(loaded.value, b"turn-1-state");
        assert_eq!(pool.used(), 12);
        drop(loaded);
        assert_eq!(pool.used(), 0);

        let id2 = store
            .commit_snapshot(
                guard2,
                b"turn-2-longer-state",
                &quota,
                &NoopEvictor,
                &stopping,
            )
            .unwrap();
        assert_eq!(id2, id);
        assert_eq!(quota.log_bytes.load(Ordering::SeqCst), 19);

        let guard3 = store.reserve_turn(Some(&id)).unwrap();
        let loaded2 = store.load_snapshot(&guard3, &pool).unwrap().unwrap();
        assert_eq!(loaded2.value, b"turn-2-longer-state");
        store.rollback_turn(guard3);

        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn rollback_and_drop_preserve_prior_snapshot_and_remove_uncommitted_new() {
        let root = temp_root("rollback");
        let store = ReplStore::new(&root, 8);
        let quota = LogQuota::new();
        let stopping = AtomicBool::new(false);
        let pool = BytePool::new(1024 * 1024);

        // Dropping an uncommitted new session removes it completely.
        let uncommitted_id = {
            let guard = store.reserve_turn(None).unwrap();
            guard.session_id().to_owned()
        };
        let err = store.reserve_turn(Some(&uncommitted_id)).err().unwrap();
        assert!(matches!(err, TaskError::Validation(msg) if msg.contains("Unknown or expired")));

        // Commit turn 1, then roll back turn 2.
        let guard1 = store.reserve_turn(None).unwrap();
        let id = store
            .commit_snapshot(guard1, b"stable-v1", &quota, &NoopEvictor, &stopping)
            .unwrap();

        let guard2 = store.reserve_turn(Some(&id)).unwrap();
        store.rollback_turn(guard2);

        // Turn 3 still sees turn 1's snapshot.
        let guard3 = store.reserve_turn(Some(&id)).unwrap();
        let loaded = store.load_snapshot(&guard3, &pool).unwrap().unwrap();
        assert_eq!(loaded.value, b"stable-v1");
        drop(loaded);
        drop(guard3);

        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn concurrent_turn_on_same_session_is_rejected() {
        let root = temp_root("in-use");
        let store = ReplStore::new(&root, 8);
        let quota = LogQuota::new();
        let stopping = AtomicBool::new(false);

        let guard1 = store.reserve_turn(None).unwrap();
        let id = store
            .commit_snapshot(guard1, b"v1", &quota, &NoopEvictor, &stopping)
            .unwrap();

        let active = store.reserve_turn(Some(&id)).unwrap();
        let busy = store.reserve_turn(Some(&id)).err().unwrap();
        assert!(
            matches!(busy, TaskError::Validation(msg) if msg.contains("currently running another turn")),
            "expected busy validation error"
        );
        drop(active);

        // Released after drop.
        let next = store.reserve_turn(Some(&id)).unwrap();
        store.rollback_turn(next);

        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn oversized_snapshot_is_rejected_and_preserves_prior_state() {
        let root = temp_root("oversized");
        let store = ReplStore::new(&root, 8);
        let quota = LogQuota::new();
        let stopping = AtomicBool::new(false);
        let pool = BytePool::new(1024 * 1024);

        let guard1 = store.reserve_turn(None).unwrap();
        let id = store
            .commit_snapshot(guard1, b"small-ok", &quota, &NoopEvictor, &stopping)
            .unwrap();

        let guard2 = store.reserve_turn(Some(&id)).unwrap();
        let huge = vec![0u8; MAX_SNAPSHOT_BYTES + 1];
        let err = store
            .commit_snapshot(guard2, &huge, &quota, &NoopEvictor, &stopping)
            .unwrap_err();
        assert!(matches!(err, TaskError::Io(msg) if msg.contains("64 MiB")));
        assert_eq!(quota.log_bytes.load(Ordering::SeqCst), 8);

        let guard3 = store.reserve_turn(Some(&id)).unwrap();
        let loaded = store.load_snapshot(&guard3, &pool).unwrap().unwrap();
        assert_eq!(loaded.value, b"small-ok");
        store.rollback_turn(guard3);

        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn log_quota_peak_accounting_and_deferred_reclaim_work_cleanly() {
        let root = temp_root("quota-peak");
        let store = ReplStore::new(&root, 8);
        let mut quota = LogQuota::new();
        Arc::get_mut(&mut quota).unwrap().set_log_limit(100);
        let stopping = AtomicBool::new(false);

        let guard1 = store.reserve_turn(None).unwrap();
        let id = store
            .commit_snapshot(guard1, &[b'a'; 60], &quota, &NoopEvictor, &stopping)
            .unwrap();
        assert_eq!(quota.log_bytes.load(Ordering::SeqCst), 60);

        // Peak during overwrite is old (60) + new (50) = 110 > 100, so reserve fails cleanly.
        let guard2 = store.reserve_turn(Some(&id)).unwrap();
        let err = store
            .commit_snapshot(guard2, &[b'b'; 50], &quota, &NoopEvictor, &stopping)
            .unwrap_err();
        assert!(matches!(err, TaskError::Overload(_)));
        assert_eq!(quota.log_bytes.load(Ordering::SeqCst), 60);

        // Peak 60 + 40 = 100 fits; after replace succeeds, old 60 is refunded -> 40.
        let guard3 = store.reserve_turn(Some(&id)).unwrap();
        store
            .commit_snapshot(guard3, &[b'c'; 40], &quota, &NoopEvictor, &stopping)
            .unwrap();
        assert_eq!(quota.log_bytes.load(Ordering::SeqCst), 40);

        // Failed unlink on eviction keeps bytes charged until retry succeeds.
        let fail_once = Arc::new(AtomicUsize::new(0));
        let counter = Arc::clone(&fail_once);
        quota.set_remove_hook(Some(Arc::new(move |path| {
            if counter.fetch_add(1, Ordering::SeqCst) == 0 {
                Err(std::io::Error::new(
                    std::io::ErrorKind::PermissionDenied,
                    "busy",
                ))
            } else {
                std::fs::remove_file(path)
            }
        })));
        assert!(store.evict_idle(&id, &quota));
        assert_eq!(quota.log_bytes.load(Ordering::SeqCst), 40);
        quota.retry_pending_deletes();
        assert_eq!(quota.log_bytes.load(Ordering::SeqCst), 0);

        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn lru_eviction_and_quota_eviction_skip_in_use_sessions() {
        let root = temp_root("lru-in-use");
        let store = ReplStore::new(&root, 2);
        let mut quota = LogQuota::new();
        Arc::get_mut(&mut quota).unwrap().set_log_limit(1000);
        let stopping = AtomicBool::new(false);

        let g1 = store.reserve_turn(None).unwrap();
        let id1 = store
            .commit_snapshot(g1, &[1u8; 10], &quota, &NoopEvictor, &stopping)
            .unwrap();
        std::thread::sleep(Duration::from_millis(5));
        let g2 = store.reserve_turn(None).unwrap();
        let id2 = store
            .commit_snapshot(g2, &[2u8; 20], &quota, &NoopEvictor, &stopping)
            .unwrap();

        // Hold id1 in_use; committing id3 must evict idle id2, NOT in-use id1.
        let hold1 = store.reserve_turn(Some(&id1)).unwrap();
        let g3 = store.reserve_turn(None).unwrap();
        let id3 = store
            .commit_snapshot(g3, &[3u8; 30], &quota, &NoopEvictor, &stopping)
            .unwrap();
        drop(hold1);

        assert!(store.reserve_turn(Some(&id2)).is_err());
        let check1 = store.reserve_turn(Some(&id1)).unwrap();
        store.rollback_turn(check1);
        let check3 = store.reserve_turn(Some(&id3)).unwrap();
        store.rollback_turn(check3);
        assert_eq!(quota.log_bytes.load(Ordering::SeqCst), 40);

        // Quota-driven eviction also skips in-use sessions.
        Arc::get_mut(&mut quota).unwrap().set_log_limit(50);
        let hold1_again = store.reserve_turn(Some(&id1)).unwrap();
        let evictor = ReplEvictor {
            store: &store,
            quota: &quota,
        };
        let g4 = store.reserve_turn(None).unwrap();
        let _id4 = store
            .commit_snapshot(g4, &[4u8; 40], &quota, &evictor, &stopping)
            .unwrap();
        drop(hold1_again);
        assert!(store.reserve_turn(Some(&id3)).is_err());
        let still1 = store.reserve_turn(Some(&id1)).unwrap();
        store.rollback_turn(still1);

        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn ttl_expiry_removes_only_idle_expired_sessions() {
        let root = temp_root("ttl");
        let store = ReplStore::new(&root, 8);
        let quota = LogQuota::new();
        let stopping = AtomicBool::new(false);

        let g1 = store.reserve_turn(None).unwrap();
        let id1 = store
            .commit_snapshot(g1, b"idle-old", &quota, &NoopEvictor, &stopping)
            .unwrap();
        let g2 = store.reserve_turn(None).unwrap();
        let id2 = store
            .commit_snapshot(g2, b"busy-old", &quota, &NoopEvictor, &stopping)
            .unwrap();

        let active2 = store.reserve_turn(Some(&id2)).unwrap();
        let future = Instant::now() + Duration::from_secs(60);
        store.expire_idle_at(future, Duration::from_secs(30), &quota);

        // id1 expired and refunded; id2 was in_use so it survived.
        assert!(store.reserve_turn(Some(&id1)).is_err());
        assert_eq!(quota.log_bytes.load(Ordering::SeqCst), 8);
        drop(active2);

        let still2 = store.reserve_turn(Some(&id2)).unwrap();
        store.rollback_turn(still2);

        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn byte_pool_exhaustion_on_load_returns_overload() {
        let root = temp_root("pool-full");
        let store = ReplStore::new(&root, 8);
        let quota = LogQuota::new();
        let stopping = AtomicBool::new(false);
        let tiny_pool = BytePool::new(4);

        let g1 = store.reserve_turn(None).unwrap();
        let id = store
            .commit_snapshot(g1, b"ten-bytes!", &quota, &NoopEvictor, &stopping)
            .unwrap();

        let g2 = store.reserve_turn(Some(&id)).unwrap();
        let err = store.load_snapshot(&g2, &tiny_pool).unwrap_err();
        assert!(matches!(err, TaskError::Overload(_)));
        assert_eq!(tiny_pool.used(), 0);
        store.rollback_turn(g2);

        let _ = std::fs::remove_dir_all(&root);
    }
}
