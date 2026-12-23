//! Verify immediate parentage in a pinned Windows process snapshot.

use std::collections::{HashMap, HashSet};
use std::io;

// The first scan selects possible descendants. Verify edges in a new snapshot with their
// PIDs pinned: a recycled intermediate PID can be younger than its alleged child.
pub(super) fn verified<T>(
    roots: &[(u32, u64)],
    edges: Vec<(u32, u32)>,
    mut pins: HashMap<u32, io::Result<T>>,
    birth: impl Fn(&T) -> u64,
) -> Vec<(u32, u32, io::Result<T>)> {
    let mut ancestry: HashMap<_, _> = roots.iter().map(|&(pid, born)| (pid, Some(born))).collect();
    let mut result = Vec::new();
    for (parent, pid) in edges {
        let Some(&parent_born) = ancestry.get(&parent) else {
            continue;
        };
        let unverified = || {
            io::Error::new(
                io::ErrorKind::WouldBlock,
                "process ancestry changed during enumeration",
            )
        };
        let pin = pins.remove(&pid).unwrap_or_else(|| Err(unverified()));
        let (start, pin) = match (parent_born, pin) {
            (_, Err(error)) => (None, Err(error)),
            (None, _) => (None, Err(unverified())),
            (Some(parent), Ok(pin)) => {
                let start = birth(&pin);
                if start < parent {
                    continue;
                }
                (Some(start), Ok(pin))
            }
        };
        ancestry.insert(pid, start);
        result.push((parent, pid, pin));
    }
    result
}

// Keep an exited parent as a search root only while its own child needs another
// verification attempt. An exited parent is never a member or a kill target.
pub(super) fn track<T>(
    known: &mut HashMap<u32, T>,
    exited: HashSet<u32>,
    rows: Vec<(u32, u32, io::Result<T>)>,
    gone: impl Fn(u32) -> bool,
) -> Vec<(u32, io::Result<&T>)> {
    let mut pending = HashSet::new();
    let mut candidates = Vec::new();
    for (parent, pid, pin) in rows {
        match pin {
            Ok(pin) => {
                known.insert(pid, pin);
            }
            Err(error) if !gone(pid) => {
                pending.insert(parent);
                candidates.push((pid, Err(error)));
            }
            Err(_) => {}
        }
    }
    for pid in exited.difference(&pending) {
        known.remove(pid);
    }
    for (&pid, pin) in known.iter() {
        if !exited.contains(&pid) {
            candidates.push((pid, Ok(pin)));
        }
    }
    candidates
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn ancestry_checks_each_pinned_edge_and_keeps_unknown_branches_unconfirmed() {
        // 4 was born before its apparent parent, 6 cannot be queried, 8 appeared after pinning.
        let edges = vec![(1, 2), (1, 6), (1, 8), (2, 3), (2, 4), (4, 5), (6, 7)];
        let pins = HashMap::from([
            (2, Ok(30)),
            (3, Ok(45)),
            (4, Ok(20)),
            (5, Ok(50)),
            (6, Err(io::Error::from(io::ErrorKind::PermissionDenied))),
            (7, Ok(60)),
        ]);
        let rows: Vec<_> = verified(&[(1, 10)], edges, pins, |n| *n)
            .into_iter()
            .map(|(_, pid, p)| (pid, p.ok()))
            .collect();
        assert_eq!(
            rows,
            [
                (2, Some(30)),
                (6, None),
                (8, None),
                (3, Some(45)),
                (7, None)
            ]
        );
    }

    #[test]
    fn a_pinned_grandchild_can_have_new_children_after_its_parent_exits() {
        let roots = [(1, 10), (3, 30)];
        let pins = HashMap::from([(4, Ok(40)), (5, Ok(20))]);
        let rows = verified(&roots, vec![(3, 4), (3, 5)], pins, |n| *n);
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].0, 3);
        assert_eq!(rows[0].1, 4);
        assert_eq!(rows[0].2.as_ref().unwrap(), &40);
    }

    #[test]
    fn only_the_exited_parent_of_an_unconfirmed_child_survives_until_verification() {
        let mut known = HashMap::from([(2, 20), (9, 90)]);
        for attempt in 0..3 {
            let roots: Vec<_> = known.iter().map(|(&pid, &born)| (pid, born)).collect();
            let exited = known.keys().copied().collect();
            let pin = if attempt < 2 {
                Err(io::Error::from(io::ErrorKind::PermissionDenied))
            } else {
                Ok(30)
            };
            let rows = verified(&roots, vec![(2, 3)], HashMap::from([(3, pin)]), |n| *n);
            let candidates = track(&mut known, exited, rows, |_| false);
            assert_eq!(candidates.len(), 1);
            let (pid, candidate) = candidates.into_iter().next().unwrap();
            assert_eq!(pid, 3);
            if attempt < 2 {
                assert_eq!(
                    candidate.unwrap_err().kind(),
                    io::ErrorKind::PermissionDenied
                );
                assert_eq!(known, HashMap::from([(2, 20)]));
            } else {
                assert_eq!(candidate.unwrap(), &30);
                assert_eq!(known, HashMap::from([(3, 30)]));
            }
        }
    }
}
