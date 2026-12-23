//! Coordinate native resize with the capture worker and the emulator.

#[cfg(any(test, all(windows, feature = "legacy-windows")))]
use super::{Arc, DRAIN_CAP, Output};
use super::{Instant, LogEvictor, LogQuota, Mutex, Ordering, Pty, Task, lock, process};

// The control pipe can overtake the console data. Capture accounts for each byte
// after Live processes it, even when the task has exhausted its log quota.
#[cfg(any(test, all(windows, feature = "legacy-windows")))]
pub fn wait_for_capture(output: &Mutex<Output>, through: u64) -> std::io::Result<()> {
    let out = lock(output);
    let progress = Arc::clone(&out.captured);
    let (out, _) = progress
        .wait_timeout_while(out, DRAIN_CAP, |out| {
            !out.closed && out.written + out.dropped < through
        })
        .unwrap_or_else(|e| e.into_inner());
    if out.closed || out.written + out.dropped != through {
        return Err(std::io::Error::other(
            "winpty capture did not reach the resize boundary",
        ));
    }
    Ok(())
}

const ADVICE: &str = "Poll with just taskId to check the task's status.";

impl Task {
    pub(crate) fn known_pty_size(&self) -> Option<(u16, u16)> {
        if !self.pty {
            return None;
        }
        let size = self.size();
        lock(&self.size_error).is_none().then_some(size)
    }

    fn invalidate_size(&self, cols: u16, rows: u16, error: &std::io::Error) {
        *lock(&self.size_error) = Some(format!(
            "The terminal's size is unknown: a resize to {cols}x{rows} failed ({error}), so the screen may not match the program. {ADVICE}"
        ));
        self.activity.send_replace(());
    }

    /// Before releasing the agent, publish the new size or invalidate the screen.
    #[cfg(any(test, all(windows, feature = "legacy-windows")))]
    pub(crate) fn settle_resize(
        &self,
        cols: u16,
        rows: u16,
        through: std::io::Result<u64>,
        apply: impl FnOnce() -> std::io::Result<()>,
    ) -> std::io::Result<()> {
        through
            .and_then(|n| wait_for_capture(&self.out, n))
            .and_then(|()| apply())
            .inspect_err(|error| self.invalidate_size(cols, rows, error))
    }

    pub(super) fn resize_terminal(
        &self,
        control: &process::PtyControl,
        terminal: &Mutex<Pty>,
        quota: &LogQuota,
        evictor: &dyn LogEvictor,
        cols: u16,
        rows: u16,
    ) -> Result<(), String> {
        // A failed native resize can change input handling before Live reflows.
        self.risk_epoch.fetch_add(1, Ordering::SeqCst);
        let apply = || -> std::io::Result<()> {
            let replies = {
                let mut pty = lock(terminal);
                // A synchronized update the resize ends shows its frame now, so quiet counts from
                // now, exactly as capture's own end of one does. An ordinary resize shows nothing.
                let ended_frame = pty.live.sync_deadline().is_some();
                if pty.live.stopped() {
                    return Err(std::io::Error::other(
                        "the terminal emulator stopped before resizing",
                    ));
                }
                let replies = pty.live.resize(cols, rows);
                let written = pty.live.take_written();
                pty.spool.append(&written, self, quota, evictor);
                if ended_frame {
                    lock(&self.out).last_output = Some(Instant::now());
                }
                if pty.live.stopped() {
                    return Err(std::io::Error::other(
                        "the terminal emulator stopped during resize",
                    ));
                }
                #[cfg(all(windows, feature = "legacy-windows"))]
                {
                    *lock(&self.size) = (cols, rows);
                }
                replies
            };
            self.answer(replies);
            self.activity.send_replace(());
            Ok(())
        };
        #[cfg(all(windows, feature = "legacy-windows"))]
        let result = control.resize_ordered(cols, rows, |through| {
            self.settle_resize(cols, rows, through, apply)
        });
        #[cfg(not(all(windows, feature = "legacy-windows")))]
        let result = apply().and_then(|()| control.resize(cols, rows));
        if let Err(error) = result {
            if lock(&self.size_error).is_none() {
                self.invalidate_size(cols, rows, &error);
            }
            return Err(format!(
                "Cannot resize the terminal to {cols}x{rows}: {error}. The terminal's size is unknown. {ADVICE}"
            ));
        }
        #[cfg(not(all(windows, feature = "legacy-windows")))]
        {
            *lock(&self.size) = (cols, rows);
        }
        Ok(())
    }
}
