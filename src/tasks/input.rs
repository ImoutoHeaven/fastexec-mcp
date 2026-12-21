//! PTY input risk classification and per-reader warning compaction.

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PtyInputRisk {
    Canonical,
    #[cfg_attr(not(windows), expect(dead_code, reason = "constructed on Windows"))]
    WindowsUnverified,
    #[cfg_attr(windows, expect(dead_code, reason = "constructed on non-Windows"))]
    Unverified,
}

impl PtyInputRisk {
    pub fn from_canonical(canonical: Option<bool>) -> Option<Self> {
        match canonical {
            Some(false) => None,
            Some(true) => Some(Self::Canonical),
            #[cfg(windows)]
            None => Some(Self::WindowsUnverified),
            #[cfg(not(windows))]
            None => Some(Self::Unverified),
        }
    }

    pub fn full_message(&self) -> &'static str {
        match self {
            Self::Canonical => {
                "Canonical PTY input may silently discard long lines (Linux: over 4095 bytes), even across multiple polls. A terminal write does not confirm delivery to the program. Use pipe stdin or a file for long text."
            }
            Self::WindowsUnverified => {
                "The Windows PTY input mode could not be verified. MSYS console readers may discard a leading input byte after a resize, even for short keys; terminal input can also transform or discard long lines across polls. A terminal write does not confirm delivery to the program. Use pipe stdin or a file when exact text delivery is required."
            }
            Self::Unverified => {
                "The PTY input mode could not be verified; terminal input may be transformed or discarded, including long lines split across polls. A terminal write does not confirm delivery to the program. Use pipe stdin or a file for long text."
            }
        }
    }

    pub fn compact_message(&self) -> &'static str {
        match self {
            #[cfg(any(target_os = "linux", target_os = "android"))]
            Self::Canonical => "Canonical PTY input (4095 B line limit; delivery unconfirmed).",
            #[cfg(not(any(target_os = "linux", target_os = "android")))]
            Self::Canonical => {
                "Canonical PTY input (long lines may be lost, delivery unconfirmed)."
            }
            Self::WindowsUnverified => {
                "Windows PTY input unverified (resize/line risk; delivery unconfirmed)."
            }
            Self::Unverified => {
                "PTY input mode unverified (line/transform risk; delivery unconfirmed)."
            }
        }
    }
}

pub fn copy_pty_warning(
    risk: Option<(PtyInputRisk, u64)>,
    reserve: &mut impl FnMut(usize) -> Result<(), String>,
) -> Result<Option<String>, String> {
    let Some((risk, _)) = risk else {
        return Ok(None);
    };
    let message = risk.full_message();
    reserve(message.len().saturating_add(128))?;
    Ok(Some(message.to_owned()))
}

pub fn resolve_pty_warning(
    current: Option<(PtyInputRisk, u64)>,
    seen: Option<(PtyInputRisk, u64)>,
    sent_pty_input: bool,
) -> (Option<&'static str>, Option<(PtyInputRisk, u64)>) {
    match current {
        None => (None, None),
        Some(active) if seen != Some(active) => (Some(active.0.full_message()), Some(active)),
        Some(active) if sent_pty_input => (Some(active.0.compact_message()), Some(active)),
        Some(active) => (None, Some(active)),
    }
}
