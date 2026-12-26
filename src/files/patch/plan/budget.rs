//! Incremental Phase-1 metadata leasing (old+new rehash peaks) and Phase-2 commit-pool estimation.

use crate::lease::Lease;
use std::collections::HashMap;
use std::hash::Hash;
use std::io;

/// Native path input byte cost matching `src/files/path.rs::native_path_bytes`.
pub(crate) fn native_path_bytes_len(encoded_len: usize) -> Option<usize> {
    encoded_len
        .checked_add(8)?
        .checked_mul(16)?
        .checked_add(1024)
}

/// Worst-case transient `BytePool` peak inside `canonical_target(named_path, pool)` when the
/// resulting canonical path has `canonical_len` encoded bytes.
pub(crate) fn canonical_target_peak(named_len: usize, canonical_len: usize) -> Option<usize> {
    let input = native_path_bytes_len(named_len)?;
    #[cfg(unix)]
    {
        let _ = canonical_len;
        input.checked_add(libc::PATH_MAX as usize)
    }
    #[cfg(windows)]
    {
        // `GetFinalPathNameByHandleW` buffer (u16) + `OsString::from_wide` peak lease
        // `(count * 3 + 8) * 4` while the UTF-16 buffer is still live.
        let units = canonical_len.checked_add(16)?;
        let wide_bytes = units.checked_mul(2)?;
        let conv_bytes = units.checked_mul(3)?.checked_add(8)?.checked_mul(4)?;
        input.checked_add(wide_bytes)?.checked_add(conv_bytes)
    }
}

/// Worst-case retained `BytePool` bytes held by a `LiveFile::verified_target` produced in
/// Phase 2 (`canonical_target` + `append_path` + `with_path_lease`).
pub(crate) fn retained_target_bytes(canonical_len: usize) -> Option<usize> {
    let cap_upper = canonical_len.checked_mul(2)?.checked_add(64)?;
    #[cfg(unix)]
    {
        Some((libc::PATH_MAX as usize).max(cap_upper))
    }
    #[cfg(not(unix))]
    {
        Some(cap_upper)
    }
}

/// Conservative raw bucket count backing a `HashMap` with `cap` usable slots (hashbrown 7/8 load).
pub(crate) fn hashmap_raw_buckets(cap: usize) -> Option<usize> {
    if cap == 0 {
        return Some(0);
    }
    let min_buckets = cap.checked_mul(8)?.checked_add(6)? / 7;
    Some(min_buckets.checked_next_power_of_two()?.max(4))
}

fn raw_table_bytes<K, V>(buckets: usize) -> Option<usize> {
    if buckets == 0 {
        return Some(0);
    }
    let stride = std::mem::size_of::<(K, V)>().checked_add(1)?;
    buckets
        .checked_mul(stride)?
        .checked_add(32 + std::mem::align_of::<(K, V)>())
}

/// Conservative backing allocation bytes for a `HashMap<K, V>` of usable capacity `cap`,
/// including raw power-of-two buckets, control bytes, mirror control group, and alignment padding.
pub(crate) fn hashmap_table_bytes<K, V>(cap: usize) -> Option<usize> {
    raw_table_bytes::<K, V>(hashmap_raw_buckets(cap)?)
}

fn oom(memory_limit: usize) -> io::Error {
    io::Error::new(
        io::ErrorKind::OutOfMemory,
        format!("Server active memory budget ({memory_limit} bytes) is full while applying patch."),
    )
}

/// Reserves `additional` entries in `map` while charging the complete old+new table allocation
/// peak before growth, then shrinks `lease` to the actual post-reserve table allocation.
pub(crate) fn leased_hashmap_reserve<K, V>(
    map: &mut HashMap<K, V>,
    additional: usize,
    lease: &mut Lease,
    retained: &mut usize,
    memory_limit: usize,
) -> io::Result<()>
where
    K: Eq + Hash,
{
    if additional == 0 {
        return Ok(());
    }
    let needed = map
        .len()
        .checked_add(additional)
        .ok_or_else(|| oom(memory_limit))?;
    if needed <= map.capacity() {
        return Ok(());
    }
    let old_cap = map.capacity();
    let old_buckets = hashmap_raw_buckets(old_cap).ok_or_else(|| oom(memory_limit))?;
    let old_table = raw_table_bytes::<K, V>(old_buckets).ok_or_else(|| oom(memory_limit))?;
    let target_buckets = hashmap_raw_buckets(needed).ok_or_else(|| oom(memory_limit))?;
    let next_buckets = if old_buckets == 0 {
        target_buckets.max(4)
    } else {
        target_buckets.max(
            old_buckets
                .checked_mul(2)
                .ok_or_else(|| oom(memory_limit))?,
        )
    };
    let new_table = raw_table_bytes::<K, V>(next_buckets).ok_or_else(|| oom(memory_limit))?;
    // Both old and new hash tables are live simultaneously during rehash.
    let peak = retained
        .checked_add(new_table)
        .ok_or_else(|| oom(memory_limit))?;
    if !lease.try_resize(peak) {
        return Err(oom(memory_limit));
    }
    if map.try_reserve(additional).is_err() {
        lease.shrink_to(*retained);
        return Err(oom(memory_limit));
    }
    let actual_table =
        hashmap_table_bytes::<K, V>(map.capacity()).ok_or_else(|| oom(memory_limit))?;
    let next_retained = retained
        .saturating_sub(old_table)
        .checked_add(actual_table)
        .ok_or_else(|| oom(memory_limit))?;
    if next_retained > lease.bytes() && !lease.try_resize(next_retained) {
        return Err(oom(memory_limit));
    }
    *retained = next_retained;
    lease.shrink_to(*retained);
    Ok(())
}

pub(crate) struct MapInsertCharge {
    pub(crate) new_heap: usize,
    pub(crate) replaced_heap: usize,
}

/// Inserts `(key, value)` into an append-only `map`, charging the complete old+new table peak
/// before any rehash plus `charge.new_heap` (actual heap capacities owned by the inserted entry)
/// and crediting back `charge.replaced_heap` if an existing value was replaced.
pub(crate) fn leased_hashmap_insert<K, V>(
    map: &mut HashMap<K, V>,
    key: K,
    value: V,
    charge: MapInsertCharge,
    lease: &mut Lease,
    retained: &mut usize,
    memory_limit: usize,
) -> io::Result<()>
where
    K: Eq + Hash,
{
    if let Some(slot) = map.get_mut(&key) {
        // Replace in place so hashbrown never triggers `reserve(1)` on a full table.
        // Lease `new_heap` while both old and new values coexist, drop old first, then shrink.
        let peak = retained
            .checked_add(charge.new_heap)
            .ok_or_else(|| oom(memory_limit))?;
        if !lease.try_resize(peak) {
            return Err(oom(memory_limit));
        }
        let old = std::mem::replace(slot, value);
        drop(old);
        let next_retained = retained
            .saturating_sub(charge.replaced_heap)
            .checked_add(charge.new_heap)
            .ok_or_else(|| oom(memory_limit))?;
        *retained = next_retained;
        lease.shrink_to(*retained);
        return Ok(());
    }

    let old_cap = map.capacity();
    let old_buckets = hashmap_raw_buckets(old_cap).ok_or_else(|| oom(memory_limit))?;
    let old_table = raw_table_bytes::<K, V>(old_buckets).ok_or_else(|| oom(memory_limit))?;
    let will_grow = map.len() >= old_cap;

    let new_table_est = if will_grow {
        let next_buckets = if old_buckets == 0 {
            4
        } else {
            old_buckets
                .checked_mul(2)
                .ok_or_else(|| oom(memory_limit))?
        };
        raw_table_bytes::<K, V>(next_buckets).ok_or_else(|| oom(memory_limit))?
    } else {
        0
    };

    // Peak holds `retained` (which already includes `old_table`) + `new_table_est` + `new_heap`.
    let peak = retained
        .checked_add(new_table_est)
        .and_then(|n| n.checked_add(charge.new_heap))
        .ok_or_else(|| oom(memory_limit))?;
    if !lease.try_resize(peak) {
        return Err(oom(memory_limit));
    }
    if will_grow && map.try_reserve(1).is_err() {
        lease.shrink_to(*retained);
        return Err(oom(memory_limit));
    }

    let _ = map.insert(key, value);
    let actual_table =
        hashmap_table_bytes::<K, V>(map.capacity()).ok_or_else(|| oom(memory_limit))?;
    let next_retained = retained
        .saturating_sub(old_table)
        .saturating_sub(charge.replaced_heap)
        .checked_add(actual_table)
        .and_then(|n| n.checked_add(charge.new_heap))
        .ok_or_else(|| oom(memory_limit))?;
    if next_retained > lease.bytes() && !lease.try_resize(next_retained) {
        return Err(oom(memory_limit));
    }
    *retained = next_retained;
    lease.shrink_to(*retained);
    Ok(())
}

/// Pushes `item` onto `vec`, charging complete old+new backing array peak before growth plus
/// `item_heap_bytes`, then shrinking `lease` to actual post-push capacity.
pub(crate) fn leased_vec_push<T>(
    vec: &mut Vec<T>,
    item: T,
    item_heap_bytes: usize,
    lease: &mut Lease,
    retained: &mut usize,
    memory_limit: usize,
) -> io::Result<()> {
    let elem = std::mem::size_of::<T>();
    let old_cap = vec.capacity();
    let old_bytes = old_cap.checked_mul(elem).ok_or_else(|| oom(memory_limit))?;
    let will_grow = vec.len() >= old_cap;
    let new_bytes_est = if will_grow {
        let next_cap = if old_cap == 0 {
            4
        } else {
            old_cap.checked_mul(2).ok_or_else(|| oom(memory_limit))?
        };
        next_cap
            .checked_mul(elem)
            .ok_or_else(|| oom(memory_limit))?
    } else {
        0
    };

    let peak = retained
        .checked_add(new_bytes_est)
        .and_then(|n| n.checked_add(item_heap_bytes))
        .ok_or_else(|| oom(memory_limit))?;
    if !lease.try_resize(peak) {
        return Err(oom(memory_limit));
    }
    if will_grow && vec.try_reserve(1).is_err() {
        lease.shrink_to(*retained);
        return Err(oom(memory_limit));
    }

    vec.push(item);
    let actual_bytes = vec
        .capacity()
        .checked_mul(elem)
        .ok_or_else(|| oom(memory_limit))?;
    let next_retained = retained
        .saturating_sub(old_bytes)
        .checked_add(actual_bytes)
        .and_then(|n| n.checked_add(item_heap_bytes))
        .ok_or_else(|| oom(memory_limit))?;
    if next_retained > lease.bytes() && !lease.try_resize(next_retained) {
        return Err(oom(memory_limit));
    }
    *retained = next_retained;
    lease.shrink_to(*retained);
    Ok(())
}

pub(crate) enum StepCost {
    Add {
        slot: usize,
        named_len: usize,
        parent_named_len: usize,
        canonical_len: usize,
        canonical_parent_len: usize,
        anc_named_len: usize,
        anc_canonical_len: usize,
        dir_default_scratch: usize,
        keep_live: bool,
    },
    Update {
        slot: usize,
        parent_named_len: usize,
        canonical_parent_len: usize,
        keep_live: bool,
    },
    Delete {
        slot: usize,
        parent_named_len: usize,
        canonical_parent_len: usize,
    },
    Move {
        src_slot: usize,
        src_parent_named_len: usize,
        src_canonical_parent_len: usize,
        dest_slot: usize,
        dest_named_len: usize,
        dest_parent_named_len: usize,
        dest_canonical_len: usize,
        dest_canonical_parent_len: usize,
        anc_named_len: usize,
        anc_canonical_len: usize,
        has_updated_bytes: bool,
        keep_dest: bool,
    },
}

/// Upper bound on temporary scratch tables/vectors allocated during `compute_commit_budget`
/// and `estimate_commit_budget` for `origin_count` origins and `step_count` steps.
pub(crate) fn commit_estimator_scratch_bytes(
    origin_count: usize,
    step_count: usize,
) -> Option<usize> {
    let max_slots = origin_count.checked_add(step_count.checked_mul(2)?)?;
    let key_to_slot = hashmap_table_bytes::<usize, usize>(max_slots)?;
    let origin_meta = hashmap_table_bytes::<usize, usize>(origin_count)?;
    let canon_parents = hashmap_table_bytes::<usize, usize>(max_slots)?;
    let costs_vec = step_count.checked_mul(std::mem::size_of::<StepCost>())?;
    let live_dests = hashmap_table_bytes::<usize, usize>(step_count)?;
    let live_meta = hashmap_table_bytes::<usize, usize>(max_slots)?;
    key_to_slot
        .checked_add(origin_meta)?
        .checked_add(canon_parents)?
        .checked_add(costs_vec)?
        .checked_add(live_dests)?
        .checked_add(live_meta)
}

/// Simulates Phase-2 `commit_pool` occupancy step by step to compute `(commit_budget, total_inserts)`
/// so commit never hits `OVERLOAD` from retained live destinations, revalidation paths,
/// metadata preservation buffers, or `live` hash-table growth.
pub(crate) fn estimate_commit_budget(
    origin_meta_scratch: &HashMap<usize, usize>,
    steps: &[StepCost],
) -> Option<(usize, usize)> {
    let max_slots = origin_meta_scratch
        .len()
        .checked_add(steps.len().checked_mul(2)?)?;
    let mut live_dest_leases: HashMap<usize, usize> = HashMap::new();
    live_dest_leases.try_reserve(steps.len()).ok()?;
    let mut live_meta_scratch: HashMap<usize, usize> = HashMap::new();
    live_meta_scratch.try_reserve(max_slots).ok()?;
    for (&k, &v) in origin_meta_scratch {
        live_meta_scratch.insert(k, v);
    }
    let mut retained_live = 0usize;
    let mut peak = 0usize;
    let mut total_phase2_inserts = 0usize;

    for step in steps {
        match *step {
            StepCost::Add {
                slot,
                named_len,
                parent_named_len,
                canonical_len,
                canonical_parent_len,
                anc_named_len,
                anc_canonical_len,
                dir_default_scratch,
                keep_live,
            } => {
                let anc_peak = canonical_target_peak(anc_named_len, anc_canonical_len)?;
                let parent_peak = canonical_target_peak(parent_named_len, canonical_parent_len)?;
                let mkdir_peak = native_path_bytes_len(named_len)?;
                let retained_dest = retained_target_bytes(canonical_len)?;

                let before_dest = anc_peak.max(parent_peak).max(mkdir_peak);
                let with_dest = retained_dest
                    .checked_add(anc_peak.max(parent_peak).max(dir_default_scratch))?;
                let step_peak = retained_live.checked_add(before_dest.max(with_dest))?;
                peak = peak.max(step_peak);

                if keep_live {
                    total_phase2_inserts += 1;
                    if let Some(prev) = live_dest_leases.insert(slot, retained_dest) {
                        retained_live = retained_live.saturating_sub(prev);
                    }
                    retained_live = retained_live.checked_add(retained_dest)?;
                    live_meta_scratch.insert(slot, dir_default_scratch);
                }
            }
            StepCost::Update {
                slot,
                parent_named_len,
                canonical_parent_len,
                keep_live,
            } => {
                let parent_peak = canonical_target_peak(parent_named_len, canonical_parent_len)?;
                let meta_scratch = live_meta_scratch.get(&slot).copied().unwrap_or(16 * 1024);
                let step_peak = retained_live.checked_add(parent_peak.max(meta_scratch))?;
                peak = peak.max(step_peak);

                if !keep_live {
                    if let Some(freed) = live_dest_leases.remove(&slot) {
                        retained_live = retained_live.saturating_sub(freed);
                    }
                    live_meta_scratch.remove(&slot);
                }
            }
            StepCost::Delete {
                slot,
                parent_named_len,
                canonical_parent_len,
            } => {
                let parent_peak = canonical_target_peak(parent_named_len, canonical_parent_len)?;
                let step_peak = retained_live.checked_add(parent_peak)?;
                peak = peak.max(step_peak);

                if let Some(freed) = live_dest_leases.remove(&slot) {
                    retained_live = retained_live.saturating_sub(freed);
                }
                live_meta_scratch.remove(&slot);
            }
            StepCost::Move {
                src_slot,
                src_parent_named_len,
                src_canonical_parent_len,
                dest_slot,
                dest_named_len,
                dest_parent_named_len,
                dest_canonical_len,
                dest_canonical_parent_len,
                anc_named_len,
                anc_canonical_len,
                has_updated_bytes,
                keep_dest,
            } => {
                let anc_peak = canonical_target_peak(anc_named_len, anc_canonical_len)?;
                let dest_parent_peak =
                    canonical_target_peak(dest_parent_named_len, dest_canonical_parent_len)?;
                let src_parent_peak =
                    canonical_target_peak(src_parent_named_len, src_canonical_parent_len)?;
                let mkdir_peak = native_path_bytes_len(dest_named_len)?;
                let retained_dest = retained_target_bytes(dest_canonical_len)?;
                let src_meta = live_meta_scratch
                    .get(&src_slot)
                    .copied()
                    .unwrap_or(16 * 1024);

                let before_dest = anc_peak.max(dest_parent_peak).max(mkdir_peak);
                let inner_scratch = anc_peak
                    .max(dest_parent_peak)
                    .max(src_parent_peak)
                    .max(if has_updated_bytes { src_meta } else { 0 });
                let with_dest = retained_dest.checked_add(inner_scratch)?;
                let step_peak = retained_live.checked_add(before_dest.max(with_dest))?;
                peak = peak.max(step_peak);

                if let Some(freed) = live_dest_leases.remove(&src_slot) {
                    retained_live = retained_live.saturating_sub(freed);
                }
                let propagated_meta = live_meta_scratch.remove(&src_slot).unwrap_or(src_meta);
                if keep_dest {
                    total_phase2_inserts += 1;
                    if let Some(prev) = live_dest_leases.insert(dest_slot, retained_dest) {
                        retained_live = retained_live.saturating_sub(prev);
                    }
                    retained_live = retained_live.checked_add(retained_dest)?;
                    live_meta_scratch.insert(dest_slot, propagated_meta);
                }
            }
        }
    }

    // Reserve at least 1 byte so `BytePool::new(commit_budget)` is always non-empty.
    Some((peak.max(1), total_phase2_inserts))
}
