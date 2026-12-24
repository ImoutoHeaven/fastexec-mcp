//! Contract tests through the real MCP stdio boundary: each test drives the built binary.

#[path = "support/portable_schema.rs"]
mod portable_schema;
mod support;
#[path = "support/transfer_http.rs"]
mod transfer_http;
#[cfg(all(windows, target_env = "msvc", feature = "legacy-windows"))]
#[path = "../src/platform/win7_ole32_thunk.rs"]
mod win7_ole32_thunk;
#[path = "support/word_budget.rs"]
mod word_budget;

#[path = "mcp/codemode.rs"]
mod codemode;
#[path = "mcp/common.rs"]
mod common;
#[path = "mcp/exec.rs"]
mod exec;
#[path = "mcp/files.rs"]
mod files;
#[path = "mcp/protocol.rs"]
mod protocol;
#[path = "mcp/pty.rs"]
mod pty;
#[path = "mcp/skills.rs"]
mod skills;
#[path = "mcp/unprivileged.rs"]
mod unprivileged;
