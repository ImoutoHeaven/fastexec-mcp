//! Two-phase patch planning orchestrator: pre-lock preparation and in-memory simulation.

mod budget;
mod io;
mod key;
mod vfs;

#[cfg(test)]
pub(super) use self::budget::{
    MapInsertCharge as TestMapInsertCharge, StepCost as TestStepCost,
    estimate_commit_budget as test_estimate_commit_budget,
    leased_hashmap_insert as test_leased_hashmap_insert,
};
use self::budget::{
    StepCost, commit_estimator_scratch_bytes, estimate_commit_budget, hashmap_table_bytes,
    leased_hashmap_reserve,
};
#[cfg(test)]
pub(super) use self::io::sanitize_cause;
pub(super) use self::io::{
    DIAGNOSTIC_RESERVE, ResolvedSection, SectionPos, acquire_extra_path_lease, empty_receipt,
    map_commit_io_error, open_no_follow, path_hint, split_parent_and_leaf, with_path_lease,
};
pub use self::io::{PatchData, PatchError, PatchOutcome, PatchReceipt};
use self::io::{
    map_add_encode_error, map_apply_error, map_source_io_error, overload_at, resolve_all_sections,
};
#[cfg(all(test, windows))]
pub(super) use self::key::fold_virtual_key;
#[cfg(test)]
pub(super) use self::key::{
    DirPolicy, DirTrie, build_virtual_path_parts, dir_trie_children_rehash_peak, fold_unicode_bytes,
};
pub(super) use self::key::{VirtualKey, is_windows_reparse_point, tail_matches_policy};
#[cfg(test)]
pub(super) use self::vfs::BeforeOpenHook;
use self::vfs::{
    BytesSource, LiveState, PlanCtx, VirtualEntry, VirtualFs, assert_absent, load_source,
    resolve_virtual_path, step_heap_bytes,
};
pub(super) use self::vfs::{CommitPlan, DestAnchor, LiveFile, PlannedStep};
use super::super::FileError;
use super::super::encoding::{
    EncodeError, encode_strict_into, extend_leased, reserve_leased, resolve_text_encoding,
};
use super::super::path::target_workspace_bytes;
use super::apply::{ApplyBudget, apply_update_blocks};
use super::parse::{ParsedPatch, PatchOp, parse_patch};
use crate::env::LaunchContext;
use crate::lease::{BytePool, Lease, Owned, Owner};
use encoding_rs::Encoding;
use std::collections::HashMap;
use std::path::Path;
use std::sync::Arc;
use tokio_util::sync::CancellationToken;

pub(super) struct PreparedPatch<'a> {
    pub(super) encoding: &'static Encoding,
    pub(super) parsed: ParsedPatch<'a>,
    pub(super) resolved: Vec<ResolvedSection>,
}

pub(super) fn prepare<'a>(
    patch: &'a str,
    encoding_label: Option<&str>,
    launch: &LaunchContext,
    cancel: Option<&CancellationToken>,
) -> Result<(PreparedPatch<'a>, Lease, Lease), (PatchError, Lease)> {
    let pool = launch.memory();
    if cancel.is_some_and(CancellationToken::is_cancelled) {
        return Err((
            PatchError::new(
                FileError::Cancelled("Cancelled before applying patch.".into()),
                empty_receipt(),
            ),
            Lease::empty(pool),
        ));
    }

    if !launch.patch_enabled() {
        return Err((
            PatchError::new(
                FileError::Validation("Patch mode is disabled; set FASTEXEC_PATCH=on.".into()),
                empty_receipt(),
            ),
            Lease::empty(pool),
        ));
    }

    let memory_limit = pool.limit();
    let mut reserve = Lease::empty(pool);
    if !reserve.try_grow(DIAGNOSTIC_RESERVE) {
        return Err((
            PatchError::new(
                FileError::Overload(format!(
                    "Server active memory budget ({memory_limit} bytes) is full while preparing patch."
                )),
                empty_receipt(),
            ),
            reserve,
        ));
    }

    let encoding = match resolve_text_encoding(encoding_label) {
        Ok(enc) => enc,
        Err(err) => return Err((PatchError::new(err, empty_receipt()), reserve)),
    };

    let mut work_lease = Lease::empty(pool);
    let parsed = match parse_patch(patch, &mut work_lease, memory_limit) {
        Ok(parsed) => parsed,
        Err(err) => {
            drop(work_lease);
            return Err((err.into(), reserve));
        }
    };

    let resolved = match resolve_all_sections(&parsed, launch, &mut work_lease, memory_limit) {
        Ok(resolved) => resolved,
        Err(err) => {
            drop(parsed);
            drop(work_lease);
            return Err((err, reserve));
        }
    };

    Ok((
        PreparedPatch {
            encoding,
            parsed,
            resolved,
        },
        work_lease,
        reserve,
    ))
}

pub(super) fn build_plan(
    prepared: PreparedPatch<'_>,
    cancel: Option<&CancellationToken>,
    work_limit: usize,
    pool: &Arc<BytePool>,
    work_lease: &mut Lease,
    #[cfg(test)] before_open: Option<BeforeOpenHook<'_>>,
    #[cfg(test)] policy_override: Option<DirPolicy>,
) -> Result<CommitPlan, PatchError> {
    let memory_limit = pool.limit();
    let initial_retained = work_lease.bytes();
    let mut ctx = PlanCtx {
        encoding: prepared.encoding,
        vfs: VirtualFs::new(),
        work_used: 0,
        work_limit,
        pool,
        work_lease,
        meta_retained: initial_retained,
        cancel,
        #[cfg(test)]
        before_open,
        #[cfg(test)]
        policy_override,
    };

    for (idx, (section, paths)) in prepared
        .parsed
        .sections
        .iter()
        .zip(&prepared.resolved)
        .enumerate()
    {
        let pos = SectionPos {
            section: idx + 1,
            line: section.line,
        };
        if cancel.is_some_and(CancellationToken::is_cancelled) {
            return Err(PatchError::new(
                FileError::Cancelled("Cancelled before section.".into()),
                PatchReceipt {
                    applied: 0,
                    section: Some(pos.section),
                    line: Some(pos.line),
                    source_updated: false,
                },
            ));
        }
        match &section.op {
            PatchOp::Add { lines, .. } => {
                plan_add(&mut ctx, pos, &paths.path, lines)?;
            }
            PatchOp::Update {
                move_to: None,
                blocks,
                ..
            } => {
                plan_update(&mut ctx, pos, &paths.path, blocks)?;
            }
            PatchOp::Delete { .. } => {
                plan_delete(&mut ctx, pos, &paths.path)?;
            }
            PatchOp::Update {
                move_to: Some(_),
                blocks,
                ..
            } => {
                let dest = paths
                    .move_to
                    .as_deref()
                    .expect("move section resolved destination path");
                plan_move(&mut ctx, pos, &paths.path, dest, blocks)
                    .map_err(PatchError::for_move)?;
            }
        }
    }

    drop(prepared);
    let VirtualFs {
        entries,
        mut origins,
        opened_ids,
        dir_trie,
        unknown_dir_trie,
        unknown_case_folded,
        dir_default_cache,
        steps,
    } = ctx.vfs;
    drop(entries);
    drop(opened_ids);
    drop(dir_trie);
    drop(unknown_dir_trie);
    drop(unknown_case_folded);
    drop(dir_default_cache);

    let mut current_meta =
        surviving_plan_meta_bytes(&origins, &steps, steps.capacity(), memory_limit)?;
    let estimator_scratch = commit_estimator_scratch_bytes(origins.len(), steps.len())
        .ok_or_else(|| overload_at(0, None, None, false, memory_limit))?;
    let estimator_peak = current_meta
        .checked_add(estimator_scratch)
        .ok_or_else(|| overload_at(0, None, None, false, memory_limit))?;
    if !work_lease.try_resize(estimator_peak) {
        return Err(overload_at(0, None, None, false, memory_limit));
    }
    let (commit_budget, total_phase2_inserts) =
        compute_commit_budget(&origins, &steps, memory_limit)?;
    work_lease.shrink_to(current_meta);
    // Pre-size `origins` (`live`) to hold every Phase-2 Add/Move insertion without rehashing.
    leased_hashmap_reserve(
        &mut origins,
        total_phase2_inserts,
        work_lease,
        &mut current_meta,
        memory_limit,
    )
    .map_err(|_| overload_at(0, None, None, false, memory_limit))?;
    let plan_meta_bytes =
        surviving_plan_meta_bytes(&origins, &steps, steps.capacity(), memory_limit)?;
    let error_workspace_bytes = max_error_workspace_bytes(&origins, &steps, memory_limit)?;

    let retained_phase2 = plan_meta_bytes
        .checked_add(error_workspace_bytes)
        .ok_or_else(|| overload_at(0, None, None, false, memory_limit))?;
    let total_phase2 = retained_phase2
        .checked_add(commit_budget)
        .ok_or_else(|| overload_at(0, None, None, false, memory_limit))?;
    if !work_lease.try_resize(total_phase2) {
        return Err(overload_at(0, None, None, false, memory_limit));
    }
    let commit_lease = work_lease.split_off(commit_budget);
    debug_assert_eq!(work_lease.bytes(), retained_phase2);

    Ok(CommitPlan {
        origins,
        steps,
        commit_lease,
    })
}

fn surviving_plan_meta_bytes(
    origins: &HashMap<VirtualKey, LiveFile>,
    steps: &[PlannedStep],
    steps_capacity: usize,
    memory_limit: usize,
) -> Result<usize, PatchError> {
    let origins_table = hashmap_table_bytes::<VirtualKey, LiveFile>(origins.capacity())
        .ok_or_else(|| overload_at(0, None, None, false, memory_limit))?;
    let steps_vec = steps_capacity
        .checked_mul(std::mem::size_of::<PlannedStep>())
        .ok_or_else(|| overload_at(0, None, None, false, memory_limit))?;
    let mut total = origins_table
        .checked_add(steps_vec)
        .ok_or_else(|| overload_at(0, None, None, false, memory_limit))?;
    for key in origins.keys() {
        total = total.saturating_add(key.capacity());
    }
    for step in steps {
        total = total.saturating_add(step_heap_bytes(step));
    }
    Ok(total)
}

fn max_error_workspace_bytes(
    origins: &HashMap<VirtualKey, LiveFile>,
    steps: &[PlannedStep],
    memory_limit: usize,
) -> Result<usize, PatchError> {
    let mut max_ws = 0usize;
    let mut account = |p: &Path| -> Result<(), PatchError> {
        let ws = target_workspace_bytes(p)
            .ok_or_else(|| overload_at(0, None, None, false, memory_limit))?;
        max_ws = max_ws.max(ws);
        Ok(())
    };
    for live in origins.values() {
        account(&live.verified_target.value)?;
    }
    for step in steps {
        match step {
            PlannedStep::Add {
                key,
                resolved,
                anchor,
                ..
            } => {
                account(resolved)?;
                account(Path::new(key.as_os_str()))?;
                account(&anchor.named_ancestor)?;
                account(&anchor.canonical_ancestor)?;
            }
            PlannedStep::Update { resolved, .. } | PlannedStep::Delete { resolved, .. } => {
                account(resolved)?;
            }
            PlannedStep::Move {
                src_resolved,
                dest_key,
                dest_resolved,
                dest_anchor,
                ..
            } => {
                account(src_resolved)?;
                account(dest_resolved)?;
                account(Path::new(dest_key.as_os_str()))?;
                account(&dest_anchor.named_ancestor)?;
                account(&dest_anchor.canonical_ancestor)?;
            }
        }
    }
    Ok(max_ws)
}

fn path_parent_len(path: &Path) -> usize {
    path.parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."))
        .as_os_str()
        .as_encoded_bytes()
        .len()
}

pub(super) fn has_later_consumer(rest: &[PlannedStep], key: &VirtualKey) -> bool {
    rest.iter().any(|step| match step {
        PlannedStep::Update { key: k, .. } | PlannedStep::Delete { key: k, .. } => k == key,
        PlannedStep::Move { src_key, .. } => src_key == key,
        PlannedStep::Add { .. } => false,
    })
}

fn compute_commit_budget<'a>(
    origins: &'a HashMap<VirtualKey, LiveFile>,
    steps: &'a [PlannedStep],
    memory_limit: usize,
) -> Result<(usize, usize), PatchError> {
    let max_slots = origins
        .len()
        .checked_add(
            steps
                .len()
                .checked_mul(2)
                .ok_or_else(|| overload_at(0, None, None, false, memory_limit))?,
        )
        .ok_or_else(|| overload_at(0, None, None, false, memory_limit))?;
    let mut key_to_slot: HashMap<&'a VirtualKey, usize> = HashMap::new();
    key_to_slot
        .try_reserve(max_slots)
        .map_err(|_| overload_at(0, None, None, false, memory_limit))?;
    let mut next_slot = 0usize;
    let mut slot_of = |key: &'a VirtualKey| -> usize {
        if let Some(&id) = key_to_slot.get(key) {
            id
        } else {
            let id = next_slot;
            next_slot += 1;
            key_to_slot.insert(key, id);
            id
        }
    };

    let mut origin_meta: HashMap<usize, usize> = HashMap::new();
    origin_meta
        .try_reserve(origins.len())
        .map_err(|_| overload_at(0, None, None, false, memory_limit))?;
    let mut canonical_parent_lens: HashMap<usize, usize> = HashMap::new();
    canonical_parent_lens
        .try_reserve(max_slots)
        .map_err(|_| overload_at(0, None, None, false, memory_limit))?;
    for (key, live) in origins {
        let slot = slot_of(key);
        origin_meta.insert(slot, live.meta_scratch);
        canonical_parent_lens.insert(slot, path_parent_len(&live.verified_target.value));
    }

    let mut costs = Vec::new();
    costs
        .try_reserve_exact(steps.len())
        .map_err(|_| overload_at(0, None, None, false, memory_limit))?;
    for (idx, step) in steps.iter().enumerate() {
        let rest = &steps[idx + 1..];
        match step {
            PlannedStep::Add {
                key,
                resolved,
                anchor,
                canonical_len,
                dir_default_scratch,
                ..
            } => {
                let slot = slot_of(key);
                let canon_parent_len = anchor.canonical_parent_len();
                canonical_parent_lens.insert(slot, canon_parent_len);
                costs.push(StepCost::Add {
                    slot,
                    named_len: resolved.as_os_str().as_encoded_bytes().len(),
                    parent_named_len: path_parent_len(resolved),
                    canonical_len: *canonical_len,
                    canonical_parent_len: canon_parent_len,
                    anc_named_len: anchor.named_ancestor.as_os_str().as_encoded_bytes().len(),
                    anc_canonical_len: anchor
                        .canonical_ancestor
                        .as_os_str()
                        .as_encoded_bytes()
                        .len(),
                    dir_default_scratch: *dir_default_scratch,
                    keep_live: has_later_consumer(rest, key),
                });
            }
            PlannedStep::Update { key, resolved, .. } => {
                let slot = slot_of(key);
                let canon_parent_len = canonical_parent_lens
                    .get(&slot)
                    .copied()
                    .unwrap_or_else(|| path_parent_len(resolved));
                costs.push(StepCost::Update {
                    slot,
                    parent_named_len: path_parent_len(resolved),
                    canonical_parent_len: canon_parent_len,
                    keep_live: has_later_consumer(rest, key),
                });
            }
            PlannedStep::Delete { key, resolved, .. } => {
                let slot = slot_of(key);
                let canon_parent_len = canonical_parent_lens
                    .get(&slot)
                    .copied()
                    .unwrap_or_else(|| path_parent_len(resolved));
                costs.push(StepCost::Delete {
                    slot,
                    parent_named_len: path_parent_len(resolved),
                    canonical_parent_len: canon_parent_len,
                });
            }
            PlannedStep::Move {
                src_key,
                src_resolved,
                dest_key,
                dest_resolved,
                dest_anchor,
                dest_canonical_len,
                updated_bytes,
                ..
            } => {
                let src_slot = slot_of(src_key);
                let dest_slot = slot_of(dest_key);
                let src_canon_parent = canonical_parent_lens
                    .get(&src_slot)
                    .copied()
                    .unwrap_or_else(|| path_parent_len(src_resolved));
                let dest_canon_parent = dest_anchor.canonical_parent_len();
                canonical_parent_lens.insert(dest_slot, dest_canon_parent);
                costs.push(StepCost::Move {
                    src_slot,
                    src_parent_named_len: path_parent_len(src_resolved),
                    src_canonical_parent_len: src_canon_parent,
                    dest_slot,
                    dest_named_len: dest_resolved.as_os_str().as_encoded_bytes().len(),
                    dest_parent_named_len: path_parent_len(dest_resolved),
                    dest_canonical_len: *dest_canonical_len,
                    dest_canonical_parent_len: dest_canon_parent,
                    anc_named_len: dest_anchor
                        .named_ancestor
                        .as_os_str()
                        .as_encoded_bytes()
                        .len(),
                    anc_canonical_len: dest_anchor
                        .canonical_ancestor
                        .as_os_str()
                        .as_encoded_bytes()
                        .len(),
                    has_updated_bytes: updated_bytes.is_some(),
                    keep_dest: has_later_consumer(rest, dest_key),
                });
            }
        }
    }

    estimate_commit_budget(&origin_meta, &costs)
        .ok_or_else(|| overload_at(0, None, None, false, memory_limit))
}

fn plan_add(
    ctx: &mut PlanCtx<'_>,
    pos: SectionPos,
    resolved: &Path,
    lines: &[&str],
) -> Result<(), PatchError> {
    let hint = path_hint(resolved);
    let map_err = |err: std::io::Error| map_source_io_error(err, 0, pos, &hint);

    let target = resolve_virtual_path(
        resolved,
        &ctx.vfs,
        ctx.pool,
        #[cfg(test)]
        ctx.policy_override,
    )
    .map_err(map_err)?;
    assert_absent(&target, &ctx.vfs, "target path").map_err(map_err)?;
    let dir_default_scratch = ctx
        .dir_default_scratch(&target.anchor.canonical_ancestor)
        .map_err(map_err)?;

    let memory_limit = ctx.pool.limit();
    let baseline = ctx.meta_retained;
    debug_assert_eq!(ctx.work_lease.bytes(), baseline);
    let mut retained = baseline;
    let mut bytes = Vec::new();
    let utf8_len = lines
        .iter()
        .try_fold(0usize, |acc, line| {
            acc.checked_add(line.len())?.checked_add(1)
        })
        .ok_or_else(|| {
            map_add_encode_error(
                EncodeError::Overload(memory_limit),
                pos.section,
                pos.line,
                &hint,
            )
        })?;
    if utf8_len > 0
        && let Err(err) = reserve_leased(
            &mut bytes,
            utf8_len,
            ctx.work_lease,
            &mut retained,
            memory_limit,
        )
    {
        drop(bytes);
        ctx.work_lease.shrink_to(baseline);
        return Err(map_add_encode_error(err, pos.section, pos.line + 1, &hint));
    }

    for (idx, &line) in lines.iter().enumerate() {
        let line_no = pos.line + 1 + idx;
        if idx & 4095 == 0 && ctx.cancel.is_some_and(CancellationToken::is_cancelled) {
            drop(bytes);
            ctx.work_lease.shrink_to(baseline);
            return Err(PatchError::new(
                FileError::Cancelled("Cancelled while preparing section.".into()),
                PatchReceipt {
                    applied: 0,
                    section: Some(pos.section),
                    line: Some(line_no),
                    source_updated: false,
                },
            ));
        }
        if let Err(err) = encode_strict_into(
            line,
            ctx.encoding,
            &mut bytes,
            ctx.work_lease,
            &mut retained,
            memory_limit,
        ) {
            drop(bytes);
            ctx.work_lease.shrink_to(baseline);
            return Err(map_add_encode_error(err, pos.section, line_no, &hint));
        }
        if let Err(err) = extend_leased(
            &mut bytes,
            b"\n",
            ctx.work_lease,
            &mut retained,
            memory_limit,
        ) {
            drop(bytes);
            ctx.work_lease.shrink_to(baseline);
            return Err(map_add_encode_error(err, pos.section, line_no, &hint));
        }
    }

    let cap = bytes.capacity();
    let payload_lease = ctx.work_lease.split_off(cap);
    ctx.work_lease.shrink_to(baseline);
    let owned_bytes = Owned::new(bytes, Owner::new(payload_lease));

    let step_idx = ctx.vfs.steps.len();
    ctx.vfs
        .dir_trie
        .insert_chain(
            target.anchor.canonical_ancestor.as_os_str(),
            &target.anchor.missing_tail,
            target.anchor.policy,
            ctx.work_lease,
            &mut ctx.meta_retained,
            memory_limit,
        )
        .map_err(map_err)?;
    if target.anchor.policy.has_unknown_case() {
        ctx.vfs
            .unknown_dir_trie
            .insert_chain(
                target.anchor.canonical_ancestor.as_os_str(),
                &target.anchor.missing_tail,
                target.anchor.policy.conservative_insensitive(),
                ctx.work_lease,
                &mut ctx.meta_retained,
                memory_limit,
            )
            .map_err(map_err)?;
    }
    ctx.record_unknown_case(target.ambiguous_key, &target.key)
        .map_err(map_err)?;
    let canonical_len = target.canonical_path.as_os_str().as_encoded_bytes().len();
    ctx.record_entry(
        target.key.clone(),
        VirtualEntry::Live(LiveState {
            canonical_path: target.canonical_path,
            disk_file_id: None,
            bytes_source: BytesSource::Step(step_idx),
        }),
    )
    .map_err(map_err)?;
    ctx.push_step(PlannedStep::Add {
        pos,
        key: target.key,
        resolved: resolved.to_path_buf(),
        anchor: target.anchor,
        canonical_len,
        dir_default_scratch,
        bytes: owned_bytes,
    })
    .map_err(map_err)?;
    Ok(())
}

fn plan_update(
    ctx: &mut PlanCtx<'_>,
    pos: SectionPos,
    resolved: &Path,
    blocks: &[super::parse::UpdateBlock<'_>],
) -> Result<(), PatchError> {
    let hint = path_hint(resolved);
    let map_src = |err: std::io::Error| map_source_io_error(err, 0, pos, &hint);

    let mut target = resolve_virtual_path(
        resolved,
        &ctx.vfs,
        ctx.pool,
        #[cfg(test)]
        ctx.policy_override,
    )
    .map_err(map_src)?;
    let key = load_source(pos, resolved, &mut target, ctx).map_err(map_src)?;

    let baseline = ctx.meta_retained;
    debug_assert_eq!(ctx.work_lease.bytes(), baseline);
    let updated = {
        let current_raw = ctx.vfs.current_bytes(&key);
        let mut budget = ApplyBudget {
            work_used: &mut ctx.work_used,
            work_limit: ctx.work_limit,
            lease: ctx.work_lease,
            memory_limit: ctx.pool.limit(),
        };
        apply_update_blocks(
            current_raw,
            ctx.encoding,
            blocks,
            false,
            pos.line,
            &hint,
            &mut budget,
        )
        .map_err(|err| map_apply_error(err, 0, pos))?
    };

    let cap = updated.capacity();
    let payload_lease = ctx.work_lease.split_off(cap);
    ctx.work_lease.shrink_to(baseline);
    let owned_bytes = Owned::new(updated, Owner::new(payload_lease));

    let step_idx = ctx.vfs.steps.len();
    let (prev_canonical, prev_disk_id) = match &ctx.vfs.entries[&key] {
        VirtualEntry::Live(state) => (state.canonical_path.clone(), state.disk_file_id),
        VirtualEntry::Deleted { .. } => unreachable!("loaded update entry must be live"),
    };
    ctx.record_entry(
        key.clone(),
        VirtualEntry::Live(LiveState {
            canonical_path: prev_canonical,
            disk_file_id: prev_disk_id,
            bytes_source: BytesSource::Step(step_idx),
        }),
    )
    .map_err(map_src)?;
    ctx.push_step(PlannedStep::Update {
        pos,
        key,
        resolved: resolved.to_path_buf(),
        bytes: owned_bytes,
    })
    .map_err(map_src)?;
    Ok(())
}

fn plan_delete(ctx: &mut PlanCtx<'_>, pos: SectionPos, resolved: &Path) -> Result<(), PatchError> {
    let hint = path_hint(resolved);
    let map_src = |err: std::io::Error| map_source_io_error(err, 0, pos, &hint);

    let mut target = resolve_virtual_path(
        resolved,
        &ctx.vfs,
        ctx.pool,
        #[cfg(test)]
        ctx.policy_override,
    )
    .map_err(map_src)?;
    let key = load_source(pos, resolved, &mut target, ctx).map_err(map_src)?;

    let (prev_canonical, prev_disk_id) = match &ctx.vfs.entries[&key] {
        VirtualEntry::Live(state) => (state.canonical_path.clone(), state.disk_file_id),
        VirtualEntry::Deleted { .. } => unreachable!("loaded delete entry must be live"),
    };
    ctx.record_entry(
        key.clone(),
        VirtualEntry::Deleted {
            canonical_path: prev_canonical,
            disk_file_id: prev_disk_id,
        },
    )
    .map_err(map_src)?;
    ctx.push_step(PlannedStep::Delete {
        pos,
        key,
        resolved: resolved.to_path_buf(),
    })
    .map_err(map_src)?;
    Ok(())
}

fn plan_move(
    ctx: &mut PlanCtx<'_>,
    pos: SectionPos,
    src_resolved: &Path,
    dest_resolved: &Path,
    blocks: &[super::parse::UpdateBlock<'_>],
) -> Result<(), PatchError> {
    let hint_src = path_hint(src_resolved);
    let map_src = |err: std::io::Error| map_source_io_error(err, 0, pos, &hint_src);

    let mut src_target = resolve_virtual_path(
        src_resolved,
        &ctx.vfs,
        ctx.pool,
        #[cfg(test)]
        ctx.policy_override,
    )
    .map_err(map_src)?;
    let src_key = load_source(pos, src_resolved, &mut src_target, ctx).map_err(map_src)?;

    let dest_pos = SectionPos {
        line: pos.line + 1,
        ..pos
    };
    let hint_dest = path_hint(dest_resolved);
    let map_dest = |err: std::io::Error| map_source_io_error(err, 0, dest_pos, &hint_dest);

    let dest_target = resolve_virtual_path(
        dest_resolved,
        &ctx.vfs,
        ctx.pool,
        #[cfg(test)]
        ctx.policy_override,
    )
    .map_err(map_dest)?;
    if dest_target.key == src_key {
        return Err(map_dest(std::io::Error::new(
            std::io::ErrorKind::AlreadyExists,
            "move destination resolves to the source file",
        )));
    }
    assert_absent(&dest_target, &ctx.vfs, "move destination").map_err(map_dest)?;

    let updated_bytes = if blocks.is_empty() {
        None
    } else {
        let before_apply_baseline = ctx.meta_retained;
        debug_assert_eq!(ctx.work_lease.bytes(), before_apply_baseline);
        let (result, changed) = {
            let current_raw = ctx.vfs.current_bytes(&src_key);
            let mut budget = ApplyBudget {
                work_used: &mut ctx.work_used,
                work_limit: ctx.work_limit,
                lease: ctx.work_lease,
                memory_limit: ctx.pool.limit(),
            };
            let result = apply_update_blocks(
                current_raw,
                ctx.encoding,
                blocks,
                true,
                pos.line,
                &hint_src,
                &mut budget,
            )
            .map_err(|err| map_apply_error(err, 0, pos))?;
            let changed = result.as_slice() != current_raw;
            (result, changed)
        };
        if changed {
            let cap = result.capacity();
            let payload_lease = ctx.work_lease.split_off(cap);
            ctx.work_lease.shrink_to(before_apply_baseline);
            Some(Owned::new(result, Owner::new(payload_lease)))
        } else {
            drop(result);
            ctx.work_lease.shrink_to(before_apply_baseline);
            None
        }
    };

    let step_idx = ctx.vfs.steps.len();
    let (src_prev_canonical, src_prev_disk_id, src_bytes_source) = match &ctx.vfs.entries[&src_key]
    {
        VirtualEntry::Live(state) => (
            state.canonical_path.clone(),
            state.disk_file_id,
            state.bytes_source.clone(),
        ),
        VirtualEntry::Deleted { .. } => unreachable!("loaded move source must be live"),
    };
    let moved_bytes_source = if updated_bytes.is_some() {
        BytesSource::Step(step_idx)
    } else {
        src_bytes_source
    };
    let dest_canonical_len = dest_target
        .canonical_path
        .as_os_str()
        .as_encoded_bytes()
        .len();

    ctx.vfs
        .dir_trie
        .insert_chain(
            dest_target.anchor.canonical_ancestor.as_os_str(),
            &dest_target.anchor.missing_tail,
            dest_target.anchor.policy,
            ctx.work_lease,
            &mut ctx.meta_retained,
            ctx.pool.limit(),
        )
        .map_err(map_dest)?;
    if dest_target.anchor.policy.has_unknown_case() {
        ctx.vfs
            .unknown_dir_trie
            .insert_chain(
                dest_target.anchor.canonical_ancestor.as_os_str(),
                &dest_target.anchor.missing_tail,
                dest_target.anchor.policy.conservative_insensitive(),
                ctx.work_lease,
                &mut ctx.meta_retained,
                ctx.pool.limit(),
            )
            .map_err(map_dest)?;
    }
    ctx.record_unknown_case(dest_target.ambiguous_key, &dest_target.key)
        .map_err(map_dest)?;
    ctx.record_entry(
        src_key.clone(),
        VirtualEntry::Deleted {
            canonical_path: src_prev_canonical,
            disk_file_id: src_prev_disk_id,
        },
    )
    .map_err(map_dest)?;
    ctx.record_entry(
        dest_target.key.clone(),
        VirtualEntry::Live(LiveState {
            canonical_path: dest_target.canonical_path,
            disk_file_id: None,
            bytes_source: moved_bytes_source,
        }),
    )
    .map_err(map_dest)?;
    ctx.push_step(PlannedStep::Move {
        pos,
        src_key,
        src_resolved: src_resolved.to_path_buf(),
        dest_key: dest_target.key,
        dest_resolved: dest_resolved.to_path_buf(),
        dest_anchor: dest_target.anchor,
        dest_canonical_len,
        updated_bytes,
    })
    .map_err(map_dest)?;
    Ok(())
}
