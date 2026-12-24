use super::{INPUT_QUEUE_LIMIT, Input, Task, TaskError, lock};
use crate::tasks::input::PtyInputRisk;
use std::sync::{atomic::Ordering, mpsc};
use std::time::Duration;
use tokio::sync::oneshot;
use tokio_util::sync::CancellationToken;

const INPUT_WRITE_LIMIT: Duration = Duration::from_secs(5);

type InputDone = oneshot::Receiver<Result<(), String>>;

/// Sends the terminal emulator's replies to the program. Replies share the input limit; past
/// it they are dropped, never queued unbounded.
pub(crate) fn answer_program(task: &Task, answer: &mpsc::Sender<Input>, reply: Vec<u8>) {
    if !reply.is_empty()
        && task.admit(reply.len())
        && let Err(error) = answer.send(Input {
            bytes: reply,
            eof: false,
            initial: false,
            done: None,
            _input_owner: Default::default(),
        })
    {
        task.queued.fetch_sub(error.0.bytes.len(), Ordering::SeqCst);
    }
}

impl Task {
    /// Reserves room in the input queue for `size` bytes.
    fn admit(&self, size: usize) -> bool {
        if self.queued.fetch_add(size, Ordering::SeqCst) + size > INPUT_QUEUE_LIMIT {
            self.queued.fetch_sub(size, Ordering::SeqCst);
            return false;
        }
        true
    }

    /// Sends the terminal's replies to the program, as capture sends the replies of the output
    /// it reads. The input slot says when that is possible: it is cleared at EOF, at a write
    /// failure, and when the tree ends, and it is the only sender the writer thread's receiver
    /// outlives.
    pub fn answer(&self, replies: Vec<u8>) {
        let sender = lock(&self.input).clone();
        if let Some(sender) = sender {
            answer_program(self, &sender, replies);
        }
    }

    /// Queues one write and confirms its result; returns `true` iff `eof` closed an open pipe.
    pub async fn send(
        &self,
        input: Option<&[u8]>,
        eof: bool,
        cancel: &CancellationToken,
        input_owner: crate::lease::Owner,
    ) -> Result<bool, TaskError> {
        let Some((done, eof_sent)) = self.queue_input(input, eof, cancel, input_owner)? else {
            return Ok(false);
        };
        let uncertain = tokio::select! {
            biased;
            result = done => {
                let result = result.unwrap_or_else(|_| Err(
                    "INPUT_DELIVERY_UNCONFIRMED: the input writer stopped before confirming delivery; input may have been partially delivered. Do not blindly retry.".into()
                ));
                if let Err(error) = &result {
                    *lock(&self.input_error) = Some(error.clone());
                }
                return result.map(|()| eof_sent).map_err(TaskError::Io);
            },
            _ = cancel.cancelled() => "the call was cancelled",
            _ = tokio::time::sleep(INPUT_WRITE_LIMIT) => "the input writer did not finish within 5 s",
        };
        let error = format!(
            "INPUT_DELIVERY_UNCONFIRMED: {uncertain}; input may be partially delivered or still queued, and may take effect later. Do not blindly retry."
        );
        *lock(&self.input_error) = Some(error.clone());
        Err(TaskError::Io(error))
    }

    fn queue_input(
        &self,
        input: Option<&[u8]>,
        eof: bool,
        cancel: &CancellationToken,
        input_owner: crate::lease::Owner,
    ) -> Result<Option<(InputDone, bool)>, TaskError> {
        // A pipe write, including an explicit empty string, requires writable stdin.
        let data = input.filter(|bytes| !self.pty || !bytes.is_empty());
        if eof && self.pty {
            return Err("EOF_UNSUPPORTED_IN_PTY: a PTY has no stdin half-close. Press Ctrl-D with keys: [\"C-d\"], or kill the task.".into());
        }
        if data.is_none() && !eof {
            return Ok(None);
        }
        let bytes = data.unwrap_or_default();
        // Sample before enqueueing so the child cannot consume the write and toggle `stty` first.
        let canonical = if self.pty && !bytes.is_empty() {
            lock(&self.pty_control)
                .as_ref()
                .and_then(|control| control.canonical_input().ok().flatten())
        } else {
            None
        };
        let mut sender = lock(&self.input);
        let Some(tx) = sender.as_ref() else {
            return match data {
                None => Ok(None), // closing a closed stdin is a no-op
                Some(_) if self.is_running() => Err(
                    "stdin is closed (pipe tasks default to /dev/null and close stdin after start input; start with eof: false to keep stdin open for poll input); the input was not delivered.".into(),
                ),
                Some(_) => Err(
                    "The task has exited and stdin is closed (start pipe tasks with eof: false to keep stdin open while running); the input was not delivered.".into(),
                ),
            };
        };
        if bytes.is_empty() && !eof {
            return Ok(None);
        }
        if cancel.is_cancelled() {
            return Err(TaskError::Cancelled(
                "Cancelled before this write was queued. The task keeps running.".into(),
            ));
        }
        if !self.admit(bytes.len()) {
            return Err(TaskError::Overload("INPUT_BACKPRESSURE: 1 MiB of earlier input is still waiting for the program to read it. Poll for output, then retry.".into()));
        }
        let (done, result) = oneshot::channel();
        if tx
            .send(Input {
                bytes: bytes.to_vec(),
                eof,
                initial: false,
                done: Some(done),
                _input_owner: input_owner,
            })
            .is_err()
        {
            self.queued.fetch_sub(bytes.len(), Ordering::SeqCst);
            *sender = None;
            return Err("stdin is closed (start pipe tasks with eof: false to keep stdin open for poll input); the input was not delivered.".into());
        }
        if eof {
            *sender = None;
        }
        drop(sender);
        if self.pty && !bytes.is_empty() {
            let mut slot = lock(&self.pty_input_risk);
            *slot = PtyInputRisk::from_canonical(canonical).map(|risk| {
                if slot.is_none() {
                    self.risk_epoch.fetch_add(1, Ordering::SeqCst);
                }
                (risk, self.risk_epoch.load(Ordering::SeqCst))
            });
        }
        Ok(Some((result, eof)))
    }
}
