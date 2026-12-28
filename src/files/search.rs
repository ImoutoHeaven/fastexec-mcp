//! Parallel `.gitignore`-aware file listing (`glob`) and SIMD roll-buffer content search (`grep`).

mod glob;
mod grep;
mod grep_io;
mod types;
mod walk;

#[cfg(test)]
mod tests;

pub(crate) use glob::glob;
pub(crate) use grep::grep;
pub(crate) use types::{
    DEFAULT_GLOB_MAX_RESULTS, DEFAULT_GREP_MAX_FILE_BYTES, DEFAULT_GREP_MAX_MATCHES, GlobKind,
    GlobRequest, GrepMode, GrepRequest, WalkOptions,
};
