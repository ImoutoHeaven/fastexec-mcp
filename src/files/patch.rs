//! Multi-file Codex patch execution core and domain types.

pub(crate) mod apply;
pub(crate) mod diag;
pub(crate) mod fs;
pub(crate) mod parse;
pub(crate) mod plan;

#[cfg(test)]
mod tests;

use self::plan::empty_receipt;
use super::{FileError, PatchRequest};
use crate::env::LaunchContext;
use crate::lease::{Lease, Owned, Owner};
use std::sync::Arc;
use tokio::sync::OwnedSemaphorePermit;
use tokio_util::sync::CancellationToken;

#[cfg(test)]
pub const MAX_SECTIONS: usize = parse::MAX_SECTIONS;
pub const DEFAULT_WORK_LIMIT: usize = crate::lease::DEFAULT_LIMIT;

#[cfg(test)]
pub use self::plan::PatchReceipt;
pub use self::plan::{PatchData, PatchError, PatchOutcome};

pub async fn patch_core(
    request: PatchRequest,
    launch: Arc<LaunchContext>,
    permit: Option<OwnedSemaphorePermit>,
    cancel: Option<CancellationToken>,
    input_owner: Owner,
) -> Owned<PatchOutcome> {
    if cancel.as_ref().is_some_and(CancellationToken::is_cancelled) {
        drop(permit);
        return Owned::new(
            PatchOutcome {
                result: Err(PatchError::new(
                    FileError::Cancelled("Cancelled before applying patch.".into()),
                    empty_receipt(),
                )),
                reserve: Lease::empty(launch.memory()),
            },
            input_owner,
        );
    }

    let input = Owned::new((request, permit), input_owner);
    let pool = Arc::clone(launch.memory());
    match tokio::task::spawn_blocking(move || {
        input.flat_map(|(request, _permit)| patch_blocking(&request, &launch, cancel.as_ref()))
    })
    .await
    {
        Ok(outcome) => outcome,
        Err(error) => Owned::new(
            PatchOutcome {
                result: Err(PatchError::new(
                    FileError::Io(format!("the file operation did not finish: {error}")),
                    empty_receipt(),
                )),
                reserve: Lease::empty(&pool),
            },
            Default::default(),
        ),
    }
}

#[cfg(test)]
pub(crate) fn patch_for_test(
    patch: &str,
    launch: &LaunchContext,
    hooks: Option<&fs::TestHooks>,
) -> Owned<PatchOutcome> {
    fs::execute_patch_for_test(patch, None, launch, None, DEFAULT_WORK_LIMIT, hooks)
}

fn patch_blocking(
    request: &PatchRequest,
    launch: &LaunchContext,
    cancel: Option<&CancellationToken>,
) -> Owned<PatchOutcome> {
    fs::execute_patch(
        &request.patch,
        request.encoding.as_deref(),
        launch,
        cancel,
        DEFAULT_WORK_LIMIT,
    )
}
