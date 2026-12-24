//! Multi-file Codex patch execution core and domain types.

#[cfg_attr(not(test), expect(dead_code, reason = "wired by CP2"))]
pub(crate) mod apply;
pub(crate) mod parse;

#[cfg(test)]
mod tests;

use self::parse::{ParseError, ParseErrorKind, parse_patch};
use super::{FileError, PatchRequest};
use crate::env::LaunchContext;
use crate::lease::{Lease, Owned, Owner};
use serde::Serialize;
use std::fmt;
use std::sync::Arc;
use tokio::sync::OwnedSemaphorePermit;
use tokio_util::sync::CancellationToken;

#[cfg_attr(not(test), expect(dead_code, reason = "wired by CP2"))]
pub const MAX_SECTIONS: usize = parse::MAX_SECTIONS;
#[cfg_attr(not(test), expect(dead_code, reason = "wired by CP2"))]
pub const DEFAULT_WORK_LIMIT: usize = crate::lease::DEFAULT_LIMIT;

#[cfg_attr(not(test), expect(dead_code, reason = "wired by CP2"))]
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PatchData {
    pub applied: usize,
    pub added: usize,
    pub updated: usize,
    pub deleted: usize,
    pub moved: usize,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct PatchReceipt {
    pub applied: usize,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub section: Option<usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub line: Option<usize>,
    pub source_updated: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PatchError {
    pub error: FileError,
    pub receipt: PatchReceipt,
    pub edit_failed: bool,
}

impl PatchError {
    pub fn new(error: FileError, receipt: PatchReceipt) -> Self {
        Self {
            error,
            receipt,
            edit_failed: false,
        }
    }

    #[cfg_attr(not(test), expect(dead_code, reason = "wired by CP2"))]
    pub fn edit_failed(message: impl Into<String>, receipt: PatchReceipt) -> Self {
        Self {
            error: FileError::Validation(message.into()),
            receipt,
            edit_failed: true,
        }
    }

    #[cfg_attr(not(test), expect(dead_code, reason = "wired by CP2"))]
    pub fn code(&self) -> &'static str {
        if self.edit_failed {
            return "EDIT_FAILED";
        }
        match self.error {
            FileError::Validation(_) => "VALIDATION",
            FileError::NotFound(_) => "NOT_FOUND",
            FileError::Limit(_) => "LIMIT",
            FileError::Overload(_) => "OVERLOAD",
            FileError::Cancelled(_) => "CANCELLED",
            FileError::Io(_) => "IO",
        }
    }

    pub fn message(&self) -> &str {
        self.error.message()
    }
}

impl fmt::Display for PatchError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.message())
    }
}

impl From<ParseError> for PatchError {
    fn from(err: ParseError) -> Self {
        let error = match err.kind {
            ParseErrorKind::Validation => FileError::Validation(err.message),
            ParseErrorKind::Limit => FileError::Limit(err.message),
            ParseErrorKind::Overload => FileError::Overload(err.message),
        };
        Self::new(
            error,
            PatchReceipt {
                applied: 0,
                section: err.section,
                line: err.line,
                source_updated: false,
            },
        )
    }
}

fn empty_receipt() -> PatchReceipt {
    PatchReceipt {
        applied: 0,
        section: None,
        line: None,
        source_updated: false,
    }
}

#[cfg_attr(not(test), expect(dead_code, reason = "wired by CP2"))]
pub async fn patch_core(
    request: PatchRequest,
    launch: Arc<LaunchContext>,
    permit: Option<OwnedSemaphorePermit>,
    cancel: Option<CancellationToken>,
    input_owner: Owner,
) -> Owned<Result<PatchData, PatchError>> {
    if cancel.as_ref().is_some_and(CancellationToken::is_cancelled) {
        drop(permit);
        return Owned::new(
            Err(PatchError::new(
                FileError::Cancelled("Cancelled before applying patch.".into()),
                empty_receipt(),
            )),
            input_owner,
        );
    }

    let input = Owned::new((request, permit), input_owner);
    match tokio::task::spawn_blocking(move || {
        input.flat_map(|(request, _permit)| patch_blocking(&request, &launch, cancel.as_ref()))
    })
    .await
    {
        Ok(outcome) => outcome,
        Err(error) => Owned::new(
            Err(PatchError::new(
                FileError::Io(format!("the file operation did not finish: {error}")),
                empty_receipt(),
            )),
            Default::default(),
        ),
    }
}

fn patch_blocking(
    request: &PatchRequest,
    launch: &LaunchContext,
    cancel: Option<&CancellationToken>,
) -> Owned<Result<PatchData, PatchError>> {
    if cancel.is_some_and(CancellationToken::is_cancelled) {
        return Owned::new(
            Err(PatchError::new(
                FileError::Cancelled("Cancelled before applying patch.".into()),
                empty_receipt(),
            )),
            Default::default(),
        );
    }

    if !launch.patch_enabled() {
        return Owned::new(
            Err(PatchError::new(
                FileError::Validation("Patch mode is disabled; set FASTEXEC_PATCH=on.".into()),
                empty_receipt(),
            )),
            Default::default(),
        );
    }

    let mut lease = Lease::empty(launch.memory());
    if let Err(err) = parse_patch(&request.patch, &mut lease, launch.memory().limit()) {
        return Owned::new(Err(err.into()), Owner::new(lease));
    }
    drop(lease);

    Owned::new(
        Err(PatchError::new(
            FileError::Io("Patch execution engine is not wired yet.".into()),
            empty_receipt(),
        )),
        Default::default(),
    )
}
