//! Multi-file Codex patch execution core and domain types.

pub(crate) mod apply;
pub(crate) mod fs;
pub(crate) mod parse;

#[cfg(test)]
mod tests;

use self::fs::{ExecCounts, ExecError, ExecErrorKind, FsPatchOutcome};
use self::parse::{ParseError, ParseErrorKind};
use super::{FileError, PatchRequest};
use crate::env::LaunchContext;
use crate::lease::{Lease, Owned, Owner};
use serde::Serialize;
use std::fmt;
use std::sync::Arc;
use tokio::sync::OwnedSemaphorePermit;
use tokio_util::sync::CancellationToken;

#[cfg(test)]
pub const MAX_SECTIONS: usize = parse::MAX_SECTIONS;
pub const DEFAULT_WORK_LIMIT: usize = crate::lease::DEFAULT_LIMIT;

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

    pub fn edit_failed(message: impl Into<String>, receipt: PatchReceipt) -> Self {
        Self {
            error: FileError::Validation(message.into()),
            receipt,
            edit_failed: true,
        }
    }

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

impl From<ExecCounts> for PatchData {
    fn from((applied, added, updated, deleted, moved): ExecCounts) -> Self {
        Self {
            applied,
            added,
            updated,
            deleted,
            moved,
        }
    }
}

impl From<ExecError> for PatchError {
    fn from(err: ExecError) -> Self {
        let receipt = PatchReceipt {
            applied: err.applied,
            section: err.section,
            line: err.line,
            source_updated: err.source_updated,
        };
        match err.kind {
            ExecErrorKind::EditFailed => Self::edit_failed(err.message, receipt),
            ExecErrorKind::Validation => Self::new(FileError::Validation(err.message), receipt),
            ExecErrorKind::NotFound => Self::new(FileError::NotFound(err.message), receipt),
            ExecErrorKind::Limit => Self::new(FileError::Limit(err.message), receipt),
            ExecErrorKind::Overload => Self::new(FileError::Overload(err.message), receipt),
            ExecErrorKind::Cancelled => Self::new(FileError::Cancelled(err.message), receipt),
            ExecErrorKind::Io => Self::new(FileError::Io(err.message), receipt),
        }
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

pub struct PatchOutcome {
    pub result: Result<PatchData, PatchError>,
    pub(crate) reserve: Lease,
}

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
    fs::execute_patch_for_test(patch, launch, None, DEFAULT_WORK_LIMIT, hooks).map(
        |FsPatchOutcome { result, reserve }| PatchOutcome {
            result: result.map(PatchData::from).map_err(PatchError::from),
            reserve,
        },
    )
}

fn patch_blocking(
    request: &PatchRequest,
    launch: &LaunchContext,
    cancel: Option<&CancellationToken>,
) -> Owned<PatchOutcome> {
    fs::execute_patch(&request.patch, launch, cancel, DEFAULT_WORK_LIMIT).map(
        |FsPatchOutcome { result, reserve }| PatchOutcome {
            result: result.map(PatchData::from).map_err(PatchError::from),
            reserve,
        },
    )
}
