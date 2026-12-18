//! Verify immediate parentage in a pinned Windows process snapshot.

use std::collections::HashMap;
use std::io;

// The first scan selects possible descendants. Verify edges in a new snapshot with their
// PIDs pinned: a recycled intermediate PID can be younger than its alleged child.
pub(super) fn verified<T>(
    root: (u32, u64),
    edges: Vec<(u32, u32)>,
    mut pins: HashMap<u32, io::Result<T>>,
    birth: impl Fn(&T) -> u64,
) -> Vec<(u32, io::Result<T>)> {
    let mut ancestry = HashMap::from([(root.0, Some(root.1))]);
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
        result.push((pid, pin));
    }
    result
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
        let rows: Vec<_> = verified((1, 10), edges, pins, |n| *n)
            .into_iter()
            .map(|(pid, p)| (pid, p.ok()))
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
}
