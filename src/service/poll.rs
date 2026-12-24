use super::core::{self, PollInputReceipt, ReadTarget, ServiceError, read_gate, task_error};
use super::schema::{DEFAULT_KEY_DELAY_MS, ExecPolicy, MAX_INPUT_BYTES, Request, View, flag};
use crate::lease::{BytePool, Owned, Owner};
use crate::tasks::{
    self, Tasks,
    session::Session,
    state::{ReadState, Task},
};
use crate::term::keys;
use crate::wait;
use std::sync::Arc;
use std::time::Duration;
use tokio_util::sync::CancellationToken;

const WINPTY: bool = cfg!(all(windows, feature = "legacy-windows"));

pub(super) struct Inputs<'a> {
    pub tasks: &'a Arc<Tasks>,
    pub session: &'a Session,
    pub memory: &'a Arc<BytePool>,
    pub input_owner: &'a Owner,
    pub cancel: &'a CancellationToken,
    pub agent: bool,
}

pub(super) struct Accepted {
    pub target: ReadTarget,
    pub mark: wait::Mark,
    pub wait: Option<Duration>,
    pub input_receipt: Option<PollInputReceipt>,
}

pub(super) async fn accept(
    task: Arc<Task>,
    key: Option<&str>,
    request: &Request,
    view: &View,
    policy: ExecPolicy,
    inputs: Inputs<'_>,
) -> Result<Accepted, ServiceError> {
    let Inputs {
        tasks,
        session,
        memory,
        input_owner,
        cancel,
        agent,
    } = inputs;
    let when = request.return_when.as_ref();
    let watches_screen = when.and_then(|when| when.screen_condition());
    let needs_pty = [
        ("screen", view.screen),
        ("keys", request.keys.is_some()),
        ("cols", request.cols.is_some()),
        ("rows", request.rows.is_some()),
    ]
    .into_iter()
    .find_map(|(name, set)| set.then_some(name))
    .or(watches_screen);
    if let Some(name) = needs_pty.filter(|_| !task.pty) {
        return Err(ServiceError::Validation(format!(
            "{name} applies to PTY tasks only; in pipe mode, write text with input and end lines with a newline."
        )));
    }
    if let Some(name) = view.screen.then_some("screen").or(watches_screen)
        && task.encoding.is_some_and(|e| e != encoding_rs::UTF_8)
    {
        return Err(ServiceError::Validation(format!(
            "{name} needs UTF-8 output; this task was started with an encoding."
        )));
    }
    if flag(request.eof) && task.pty {
        return Err(ServiceError::Validation(
            "EOF_UNSUPPORTED_IN_PTY: a PTY has no stdin half-close. Press Ctrl-D with keys: [\"C-d\"], or kill the task."
                .into(),
        ));
    }
    let axes = match (request.cols, request.rows) {
        (None, None) => None,
        (cols_axis, rows_axis) => Some((cols_axis, rows_axis)),
    };
    let input = request.input.as_deref().map(str::as_bytes);
    let input_bytes = input.unwrap_or_default();
    let names = request.keys.as_deref().unwrap_or_default();
    // Validate the whole batch before waiting, then encode one key at a time.
    for name in names {
        keys::parse(name).map_err(ServiceError::Validation)?;
    }
    let sends =
        request.input.is_some() || request.keys.is_some() || flag(request.eof) || axes.is_some();
    let console = WINPTY && task.pty;
    let (entry, task_reader, mut state, mut gate, mut burst, text_end, mark) = loop {
        let reader = session
            .existing(&task)
            .unwrap_or_default()
            .poll_reader(key)
            .map_err(|error| task_error(error, &task))?;
        let state = read_gate(&reader, cancel).await?;
        let gate = if sends {
            Some(tokio::select! {
                biased;
                _ = cancel.cancelled() => {
                    return Err(ServiceError::Cancelled(
                        "Cancelled before the input was sent; the task keeps running.".into()
                    ));
                }
                gate = Arc::clone(&task.input_gate).lock_owned() => gate,
            })
        } else {
            None
        };
        let mut burst = poll_buffer(input_bytes, names.len(), console, memory, input_owner)
            .map_err(|error| task_error(error, &task))?;
        let text_end = burst.value.len();
        if !names.is_empty() {
            encode_keys(
                &mut burst.value,
                names,
                task.modes().map_err(ServiceError::Io)?,
                console,
            )?;
        }
        let mark = wait::mark(&task, &reader, &state, when, view.screen, memory)
            .map_err(|error| task_error(error, &task))?;
        if cancel.is_cancelled() {
            return Err(ServiceError::Cancelled(
                "Poll cancelled. No input, keys or resize were sent.".into(),
            ));
        }
        let entry = session.entry(&task);
        if entry
            .try_attach(&reader)
            .map_err(|error| task_error(error, &task))?
        {
            break (entry, reader, state, gate, burst, text_end, mark);
        }
        // Release input before waiting for the reader that won the race.
    };
    if let Some((cols_axis, rows_axis)) = axes {
        let (current_cols, current_rows) = task.size();
        let cols = cols_axis.unwrap_or(current_cols);
        let rows = rows_axis.unwrap_or(current_rows);
        if cfg!(all(windows, feature = "legacy-windows")) {
            let task = Arc::clone(&task);
            let tasks = Arc::clone(tasks);
            gate = core::blocking_resize(gate, cancel, move || task.resize(&tasks, cols, rows))
                .await?;
        } else {
            task.resize(tasks, cols, rows)?;
        }
    }
    let delay = Duration::from_millis(request.key_delay_ms.unwrap_or(DEFAULT_KEY_DELAY_MS));
    if !delay.is_zero() {
        burst.value.truncate(text_end);
    } else if axes.is_some() && !names.is_empty() {
        burst.value.truncate(text_end);
        encode_keys(
            &mut burst.value,
            names,
            task.modes().map_err(ServiceError::Io)?,
            console,
        )?;
    }
    let bytes = (input.is_some() || !burst.value.is_empty()).then_some(burst.value.as_slice());
    let eof_sent = task
        .send(bytes, flag(request.eof), cancel, burst.owner.clone())
        .await
        .map_err(|error| task_error(error, &task))?;
    // Record each accepted write before another await can cancel this poll.
    let mut writer = (task.pty && agent).then_some(&mut *state);
    if bytes.is_some_and(|b| !b.is_empty())
        && let Some(reader) = writer.as_deref_mut()
    {
        reader.pending_pty_risk = task.pty_input_risk();
    }
    if !delay.is_zero() && !names.is_empty() {
        press(
            &task,
            input_bytes,
            names,
            delay,
            cancel,
            &burst.owner,
            writer,
        )
        .await?;
    }
    let sent_bytes = if task.pty {
        request
            .input
            .as_deref()
            .filter(|s| !s.is_empty())
            .map(str::len)
    } else {
        request.input.as_deref().map(str::len)
    };
    let keys_sent = names.len();
    let input_receipt =
        (sent_bytes.is_some() || keys_sent > 0 || eof_sent).then_some(PollInputReceipt {
            input_bytes: sent_bytes,
            keys_sent,
            eof_sent,
            pty: task.pty,
        });
    drop(burst);
    drop(gate);
    let interacts = request.input.is_some() || request.keys.is_some() || axes.is_some();
    let wait = policy
        .resolve_wait_ms(request.wait_ms, when.is_some(), interacts)
        .map(Duration::from_millis);
    Ok(Accepted {
        target: ReadTarget {
            task,
            entry,
            reader: task_reader,
            state,
        },
        mark,
        wait,
        input_receipt,
    })
}

fn poll_buffer(
    input: &[u8],
    key_count: usize,
    console: bool,
    pool: &Arc<BytePool>,
    owner: &Owner,
) -> Result<Owned<Vec<u8>>, tasks::TaskError> {
    // The request owns the text copies. Reserve both the burst and queued
    // copy of any additional framing and keys through writer completion.
    let frame = console && !input.is_empty();
    let room = MAX_INPUT_BYTES - input.len();
    let extra = if console {
        usize::from(frame) * keys::CONSOLE_HEADER_LEN + key_count.min(room) * keys::CONSOLE_KEY_LEN
    } else {
        key_count.saturating_mul(keys::MAX_ENCODED_BYTES).min(room)
    };
    if extra == 0 {
        return Ok(Owned::new(input.to_vec(), owner.clone()));
    }
    let held = pool.try_acquire(2 * extra).ok_or_else(|| {
        tasks::TaskError::Overload(
            "Server active memory budget is full. No input, keys or resize were sent.".into(),
        )
    })?;
    let mut data = Vec::with_capacity(input.len() + extra);
    if frame {
        data.extend_from_slice(&keys::console_header(input.len(), false));
    }
    data.extend_from_slice(input);
    Ok(Owned::new(data, Owner::new((owner.clone(), held))))
}

fn encode_keys(
    data: &mut Vec<u8>,
    names: &[String],
    modes: keys::Modes,
    console: bool,
) -> Result<(), ServiceError> {
    let mut size = data.len();
    if console && size != 0 {
        size -= keys::CONSOLE_HEADER_LEN;
    }
    for name in names {
        // Mode errors take priority even after the buffer fills.
        let (bytes, logical) =
            keys::encode(name, modes, console).map_err(ServiceError::Validation)?;
        size = size.saturating_add(logical);
        if size <= MAX_INPUT_BYTES {
            data.extend_from_slice(&bytes);
        }
    }
    if size > MAX_INPUT_BYTES {
        return Err(ServiceError::Validation(
            "input and keys together exceed 16 KiB; send them in smaller pieces.".into(),
        ));
    }
    Ok(())
}

/// Writes each key on its own after `input`, pausing `delay` after the program's stdin has
/// accepted what came before, and encodes it in the modes the program has set by then.
async fn press(
    task: &Task,
    input: &[u8],
    names: &[String],
    delay: Duration,
    cancel: &CancellationToken,
    input_owner: &Owner,
    mut writer: Option<&mut ReadState>,
) -> Result<(), ServiceError> {
    let mut size = input.len();
    for (index, name) in names.iter().enumerate() {
        let sent = |error: String| {
            let mut message = format!(
                "Key {} was not confirmed. {error} The first {index} keys were sent.",
                index + 1
            );
            if !input.is_empty() {
                message.push_str(&format!(
                    " The PTY accepted {} input bytes before the keys. This does not confirm the program read them. Do not resend the text.",
                    input.len()
                ));
            }
            message
        };
        if index > 0 || !input.is_empty() {
            tokio::select! {
                biased;
                _ = cancel.cancelled() => {
                    return Err(ServiceError::Cancelled(sent(
                        "Cancelled; the task keeps running.".into(),
                    )));
                }
                _ = tokio::time::sleep(delay) => {}
            }
        }
        let modes = task
            .modes()
            .map_err(|error| ServiceError::Io(sent(error)))?;
        let (bytes, logical) = keys::encode(name, modes, WINPTY)
            .map_err(|error| ServiceError::Validation(sent(error)))?;
        size += logical;
        if size > MAX_INPUT_BYTES {
            return Err(ServiceError::Validation(sent(format!(
                "Key {name:?} in the program's current keyboard mode takes input and keys past 16 KiB; send fewer keys per poll."
            ))));
        }
        let _ = task
            .send(Some(&bytes), false, cancel, input_owner.clone())
            .await
            .map_err(|mut error| {
                use tasks::TaskError::*;
                let (Validation(message) | Overload(message) | Cancelled(message) | Io(message)) =
                    &mut error;
                *message = sent(std::mem::take(message));
                task_error(error, task)
            })?;
        if let Some(reader) = writer.as_deref_mut() {
            // The first write replaces any prior poll's risk. Later raw keys preserve it.
            let risk = task.pty_input_risk();
            if risk.is_some() || (index == 0 && input.is_empty()) {
                reader.pending_pty_risk = risk;
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn poll_key_buffer_covers_reencoding_and_the_queued_copy() {
        let names = vec!["a".to_owned(); 128];
        let needed = 2 * names.len() * keys::MAX_ENCODED_BYTES;
        let short = BytePool::new(needed - 1);
        assert!(matches!(
            poll_buffer(b"prefix", names.len(), false, &short, &Owner::default()),
            Err(tasks::TaskError::Overload(_))
        ));
        assert_eq!(short.used(), 0);

        let pool = BytePool::new(needed + 1);
        let input = Owner::new(pool.try_acquire(1).unwrap());
        let mut burst = poll_buffer(b"prefix", names.len(), false, &pool, &input).unwrap();
        drop(input);
        let allocation = burst.value.as_ptr();
        encode_keys(&mut burst.value, &names, keys::Modes::default(), false).unwrap();
        assert_eq!(burst.value.len(), 6 + names.len());
        burst.value.truncate(6);
        let modes = keys::Modes {
            kitty: 2 | 8, // EVENT_TYPES | ALL_KEYS
            ..Default::default()
        };
        encode_keys(&mut burst.value, &names, modes, false).unwrap();
        assert_eq!(burst.value.len(), 6 + 14 * names.len());
        assert!(burst.value.starts_with(b"prefix"));
        assert_eq!(burst.value.as_ptr(), allocation);

        let queued = burst.owner.clone();
        drop(burst);
        assert_eq!(pool.used(), needed + 1);
        drop(queued);
        assert_eq!(pool.used(), 0);
    }

    #[test]
    fn console_wire_keeps_text_keys_and_replies_distinct() {
        let text = b"\x1b[1;5R\0";
        let names = ["C-F3".into(), "Escape".into(), "x".into(), "M-x".into()];
        let charge = 2 * (5 + 7 * names.len());
        let pool = BytePool::new(charge);
        let mut burst = poll_buffer(text, names.len(), true, &pool, &Owner::default()).unwrap();
        let allocation = burst.value.as_ptr();
        encode_keys(&mut burst.value, &names, keys::Modes::default(), true).unwrap();
        assert_eq!(allocation, burst.value.as_ptr());
        assert_eq!(burst.value[..5], [1, 7, 0, 0, 0]);
        assert_eq!(&burst.value[5..12], text);
        assert_eq!(
            &burst.value[12..],
            &[
                2, 0x72, 4, 0, 0, 0, 0, 2, 27, 0, 27, 0, 0, 0, 2, b'X', 0, b'x', 0, 0, 0, 2, b'X',
                2, b'x', 0, 0, 0,
            ]
        );
        assert_eq!(keys::console_header(text.len(), true), [3, 7, 0, 0, 0]);
        let queued = burst.owner.clone();
        drop(burst);
        assert_eq!(pool.used(), charge);
        drop(queued);
        assert_eq!(pool.used(), 0);
    }

    #[test]
    fn console_limit_counts_logical_bytes_and_charges_wire_bytes() {
        let names = vec!["x".to_owned(); MAX_INPUT_BYTES + 1];
        let charge = 2 * 7 * MAX_INPUT_BYTES;
        let short = BytePool::new(charge - 1);
        assert!(poll_buffer(&[], names.len(), true, &short, &Owner::default()).is_err());
        let pool = BytePool::new(charge);
        let mut burst = poll_buffer(&[], names.len(), true, &pool, &Owner::default()).unwrap();
        let allocation = burst.value.as_ptr();
        encode_keys(
            &mut burst.value,
            &names[..MAX_INPUT_BYTES],
            keys::Modes::default(),
            true,
        )
        .unwrap();
        assert_eq!(burst.value.len(), 7 * MAX_INPUT_BYTES);
        burst.value.clear();
        let err = encode_keys(&mut burst.value, &names, keys::Modes::default(), true).unwrap_err();
        assert!(err.message().contains("16 KiB"));
        assert_eq!(allocation, burst.value.as_ptr());
        drop(burst);
        let input = vec![b'x'; MAX_INPUT_BYTES - 1];
        let mut burst = poll_buffer(&input, 1, true, &pool, &Owner::default()).unwrap();
        let err = encode_keys(
            &mut burst.value,
            &["Up".into()],
            keys::Modes::default(),
            true,
        )
        .unwrap_err();
        assert!(err.message().contains("16 KiB"));
        assert_eq!(burst.value.len(), 5 + input.len());
    }

    #[test]
    fn poll_key_limit_stops_growth_and_preserves_mode_errors() {
        let input = vec![b'x'; MAX_INPUT_BYTES - 1];
        let pool = BytePool::new(2);
        let mut burst = poll_buffer(&input, 3, false, &pool, &Owner::default()).unwrap();
        let names = ["a".to_owned(), "b".to_owned(), "C-Enter".to_owned()];
        let error =
            encode_keys(&mut burst.value, &names, keys::Modes::default(), false).unwrap_err();
        assert!(error.message().contains("C-Enter"));
        assert_eq!(burst.value.capacity(), MAX_INPUT_BYTES);
        burst.value.truncate(input.len());
        let error =
            encode_keys(&mut burst.value, &names[..2], keys::Modes::default(), false).unwrap_err();
        assert!(error.message().contains("16 KiB"));
        assert_eq!(burst.value.capacity(), MAX_INPUT_BYTES);
        let plain = poll_buffer(&input, 0, false, &pool, &Owner::default()).unwrap();
        assert_eq!(plain.value, input);
    }
}
