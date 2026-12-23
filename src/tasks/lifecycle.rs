//! Task admission, process/script spawning, deadline arming, and server shutdown.

use super::quota::{lock, private_file};
use super::script::{QueuedStartGuard, ScriptControl};
use super::session::{Reader, Session, TaskEntry};
use super::state::{Final, Input, Pty, Root, Spool, Task, TaskError, WriterDone};
use super::store::{Registry, Tasks};
use super::workers::{CaptureWork, InputWork, OutputWorkers, ReadWork, WaitWork, Workers, drain};
use crate::env::{LaunchContext, ProbeWarning};
use crate::platform::process::{self, Launch};
use crate::term::terminal::Live;
use encoding_rs::Encoding;
use std::io::{PipeWriter, Write};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock, mpsc};
use std::time::{Duration, Instant};
use tokio::sync::watch;

/// Runs before a Windows PTY root's command, on its first line, so the script's exit status is
/// on disk as the script ends. The root can deadlock inside its own exit; this file is what lets
/// its task end anyway. A user's own EXIT cleanup is never overwritten, and a command that
/// replaces the trap or execs keeps the plain wait.
const EXIT_TRAP: &str = r#"[ -n "${FASTEXEC_EXIT_STATUS-}" ] && [ "${BASH_SUBSHELL-0}" -eq 0 ] && builtin export -n FASTEXEC_EXIT_STATUS && [ -z "$(builtin trap -p EXIT)" ] && builtin trap 'builtin printf "%s\n" "$?" 2>/dev/null > "$FASTEXEC_EXIT_STATUS" || :' EXIT || :; "#;

/// A start in flight: it holds a place against [`super::quota::Limits::max_running`] until it is
/// inserted or fails.
pub(super) struct Pending<'a> {
    registry: &'a Mutex<Registry>,
    counted: bool,
    script: bool,
}

impl Pending<'_> {
    /// Gives the place back inside the caller's critical section: its own drop must never
    /// re-lock a registry mutex the caller still holds.
    fn release(&mut self, registry: &mut Registry) {
        if self.counted {
            registry.pending -= 1;
            if self.script {
                registry.pending_scripts -= 1;
            }
            self.counted = false;
        }
    }
}

impl Drop for Pending<'_> {
    fn drop(&mut self) {
        if self.counted {
            let mut registry = lock(self.registry);
            self.release(&mut registry);
        }
    }
}

pub type Started = (Arc<Task>, Arc<TaskEntry>, Arc<Reader>);

pub struct StartArgs {
    pub command: String,
    pub cwd: PathBuf,
    pub pty: bool,
    /// The terminal's size: columns, then screen rows. A pipe task ignores them.
    pub cols: u16,
    pub rows: u16,
    pub login: bool,
    pub keep: bool,
    pub input: Option<String>,
    pub eof: Option<bool>,
    pub encoding: Option<&'static Encoding>,
    /// `killAfterMs`: end the task's tree this many ms after launch; 0 or None means no limit.
    pub kill_after_ms: Option<u64>,
    /// The session that starts the task, shown as its owner.
    pub owner: String,
    /// The session ID and daemon call that started the task, shown by `list`; `None` for a
    /// stdio call, which has neither.
    pub started_by: Option<(String, u64)>,
    /// Parent codemode task ID when started via nested `exec start`.
    pub parent_task_id: Option<String>,
    /// Releases the parent script's `queued_starts` counter once the task enters `registry.tasks`.
    pub queued_guard: Option<QueuedStartGuard>,
    /// What the task inherits: its environment, and the bash found in it.
    pub launch: Arc<LaunchContext>,
    pub input_owner: crate::lease::Owner,
}

/// Holds an admitted task and script slot until [`Tasks::publish_script`] inserts the task.
pub(crate) struct ReservedScript {
    tasks: Arc<Tasks>,
    id: String,
    committed: bool,
}

impl ReservedScript {
    fn commit(&mut self, registry: &mut Registry) {
        if !self.committed {
            registry.pending -= 1;
            registry.pending_scripts -= 1;
            self.committed = true;
        }
    }
}

impl Drop for ReservedScript {
    fn drop(&mut self) {
        if !self.committed {
            self.committed = true;
            let mut registry = lock(&self.tasks.registry);
            registry.pending -= 1;
            registry.pending_scripts -= 1;
        }
    }
}

pub(crate) struct ScriptPublishArgs {
    pub command: String,
    pub kill_after_ms: Option<u64>,
    pub call_id: Option<u64>,
    pub script: Arc<ScriptControl>,
    pub key: String,
}

pub(crate) struct ScriptIo {
    pub task: Arc<Task>,
    pub tasks: Arc<Tasks>,
    pub writer: PipeWriter,
    pub captured: mpsc::Receiver<()>,
}

fn stop_tree(task: &Task) {
    let _ = task.root.kill();
    // Windows 7 keeps a deleted transcript in the directory until
    // the last handle closes, even for a finished task in the registry.
    #[cfg(windows)]
    drop(lock(&task.transcript_file).take());
}

impl Tasks {
    /// Takes a place against [`super::quota::Limits::max_running`] and the next task ID. The guard
    /// gives the place back on drop, so every failed start releases it.
    pub(super) fn admit(&self, script: bool) -> Result<(String, Pending<'_>), TaskError> {
        let mut registry = lock(&self.registry);
        if registry.stopping {
            return Err("The server is shutting down; the task was not started.".into());
        }
        let running = registry
            .tasks
            .iter()
            .filter(|task| !task.is_finished())
            .count();
        let limit = self.limits.max_running;
        if running + registry.pending >= limit {
            return Err(TaskError::Overload(format!(
                "TOO_MANY_TASKS: {limit} tasks are running or keep processes. Wait for one to finish or kill one, then retry."
            )));
        }
        if script {
            let running = registry
                .tasks
                .iter()
                .filter(|task| task.is_script() && task.is_running())
                .count();
            let limit = self.limits.max_scripts;
            if running + registry.pending_scripts >= limit {
                return Err(TaskError::Overload(format!(
                    "TOO_MANY_SCRIPTS: {limit} codemode tasks are running. Wait for one to finish or kill one, then retry."
                )));
            }
            registry.pending_scripts += 1;
        }
        registry.pending += 1;
        Ok((
            self.next_id(),
            Pending {
                registry: &self.registry,
                counted: true,
                script,
            },
        ))
    }

    /// Ends the task when `killAfterMs` elapses. The deadline belongs to the task, not to the
    /// request that started it: it survives that request's cancellation and every later wait,
    /// and bounds kept processes.
    pub(super) fn arm_deadline(&self, task: &Arc<Task>, kill_after_ms: Option<u64>) {
        let Some(limit) = kill_after_ms.filter(|&limit| limit > 0) else {
            return;
        };
        // Only the script worker waits for publication before it can run.
        let launched = if task.is_script() {
            tokio::time::Instant::now()
        } else {
            tokio::time::Instant::from_std(task.started)
        };
        let Some(deadline) = launched.checked_add(Duration::from_millis(limit)) else {
            return;
        };
        let (expiring, mut done) = (Arc::clone(task), task.tree_done());
        self.handle.spawn(async move {
            tokio::select! {
                _ = tokio::time::sleep_until(deadline) => {
                    drop(expiring.start_kill(true));
                }
                _ = done.wait_for(|done| *done) => {}
            }
        });
    }

    pub fn start(
        self: &Arc<Self>,
        args: StartArgs,
        session: &Session,
        key: String,
    ) -> Result<(Started, Option<ProbeWarning>), TaskError> {
        let mut queued_guard = args.queued_guard;
        let check_cancelled = || match &queued_guard {
            Some(guard) if guard.is_cancelled() => Err(TaskError::Cancelled(
                "Cancelled before the command was started.".into(),
            )),
            _ => Ok(()),
        };
        check_cancelled()?;
        // Admission holds a place against the running limit, so the bash lookup, the file
        // creation, and the spawn below all run without the registry lock.
        let (pipe_stdin, initial_input, keep_stdin_open) = if args.pty {
            (true, None, true)
        } else {
            let close_after = args.eof != Some(false);
            match args.input {
                None if close_after => (false, None, false),
                None => (true, None, true),
                Some(text) if text.is_empty() && close_after => (true, None, false),
                Some(text) if text.is_empty() => (true, None, true),
                Some(text) => (true, Some((text.into_bytes(), close_after)), !close_after),
            }
        };
        let need_input_worker = args.pty || keep_stdin_open || initial_input.is_some();
        let (id, mut pending) = self.admit(false)?;
        let exit_status = (args.pty && cfg!(windows)).then(|| self.dir.join(format!("{id}.exit")));
        if let Some(path) = &exit_status {
            match path.symlink_metadata() {
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                Err(error) => {
                    return Err(format!("Cannot check the PTY exit status file: {error}.").into());
                }
                Ok(_) => return Err("The PTY exit status file already exists.".into()),
            }
        }
        check_cancelled()?;
        let bash = crate::platform::bash::resolve(&args.launch);
        check_cancelled()?;
        let bash = bash?;
        let (base_env, _used_snapshot, probe_warning) =
            process::task_env(&args.launch, &bash, args.login);
        check_cancelled()?;
        let workers = Workers::new(need_input_worker)
            .map_err(|error| format!("Cannot prepare the task workers: {error}."))?;
        let log_path = self.dir.join(format!("{id}.log"));
        let log = private_file(&log_path)
            .map_err(|error| format!("Cannot create the task log: {error}."))?;
        let cleanup = |log, script: Option<PathBuf>| {
            drop(log);
            let _ = std::fs::remove_file(&log_path);
            if let Some(path) = script {
                let _ = std::fs::remove_file(path);
            }
        };
        // A Windows PTY root can deadlock inside its own exit and never terminate. Its script
        // records its status as it ends, so the task can end anyway; a command that replaces the
        // trap or execs keeps the plain wait.
        let command = match exit_status {
            Some(_) => format!("{EXIT_TRAP}{}", args.command),
            None => args.command.clone(),
        };
        let mut script = None;
        if command.len() > process::SCRIPT_THRESHOLD_BYTES {
            let path = self.dir.join(format!("{id}.sh"));
            if let Err(error) = private_file(&path).and_then(|mut file| {
                script = Some(path);
                file.write_all(command.as_bytes())
            }) {
                cleanup(log, script);
                return Err(TaskError::Io(format!(
                    "Cannot write the command script: {error}."
                )));
            }
        }
        let (input_tx, input_rx) = mpsc::channel();
        let mut initial_queued = 0usize;
        if let Some((bytes, eof)) = initial_input {
            initial_queued = bytes.len();
            input_tx
                .send(Input {
                    bytes,
                    eof,
                    initial: true,
                    done: None,
                    _input_owner: args.input_owner.clone(),
                })
                .expect("input_rx is held in this frame");
        }
        let writer_done = WriterDone::new(!need_input_worker);
        let mut initial_transcript_file = None;
        let terminal = args.pty.then(|| {
            let mut spool = Spool {
                bytes: 0,
                lines: 0,
                pending: 0,
                stopped: None,
            };
            if args.encoding.is_none_or(|e| e == encoding_rs::UTF_8) {
                let path = self.dir.join(format!("{id}.transcript.txt"));
                match private_file(&path) {
                    Ok(file) => initial_transcript_file = Some((path, file)),
                    Err(error) => spool.stopped = Some(format!("it cannot be created: {error}")),
                }
            }
            Mutex::new(Pty {
                live: Live::at(args.cols, args.rows),
                spool,
            })
        });
        let launch = Launch {
            bash: &bash,
            command: &command,
            script: script.as_deref(),
            cwd: &args.cwd,
            base_env,
            #[cfg(windows)]
            used_snapshot: _used_snapshot,
            login: args.login,
            pty: args.pty,
            pipe_stdin,
            cols: args.cols,
            rows: args.rows,
            exit_status: exit_status.as_deref(),
        };
        // Once spawn succeeds the child must be registered even if its script has stopped.
        let mut spawned = match check_cancelled().and_then(|()| {
            process::spawn(&launch)
                .map_err(|error| TaskError::Io(format!("Cannot start the command: {error}.")))
        }) {
            Ok(spawned) => spawned,
            Err(error) => {
                cleanup(log, script);
                if let Some((path, file)) = initial_transcript_file {
                    drop(file);
                    let _ = std::fs::remove_file(path);
                }
                return Err(error);
            }
        };
        let started = Instant::now();
        if !need_input_worker {
            // Explicit empty pipe (`input: ""`) closes its write end immediately here.
            drop(spawned.input.take());
        }
        let task = Arc::new(Task {
            id,
            command: args.command,
            pty: args.pty,
            log_path,
            encoding: args.encoding,
            keep: args.keep,
            owner: args.owner,
            session_id: Some(session.id.clone()),
            started_by: args.started_by,
            parent_task_id: args.parent_task_id,
            started,
            root: Root::Process(spawned.tree),
            tree_done: watch::Sender::new(false),
            tree_ended_at: OnceLock::new(),
            kill_error: Mutex::new(None),
            kill_requested: AtomicBool::new(false),
            expired: AtomicBool::new(false),
            out: Mutex::default(),
            end: Mutex::new(None),
            done: watch::Sender::new(false),
            activity: watch::Sender::new(()),
            input: Mutex::new(keep_stdin_open.then(|| input_tx.clone())),
            writer_done: Arc::clone(&writer_done),
            input_warning: Mutex::new(None),
            pty_input_risk: Mutex::new(None),
            risk_epoch: AtomicU64::new(0),
            input_error: Mutex::new(None),
            queued: AtomicUsize::new(initial_queued),
            input_gate: Arc::default(),
            terminal,
            transcript_file: Mutex::new(initial_transcript_file.map(|(_, file)| file)),
            size: Mutex::new((args.cols, args.rows)),
            pty_control: Mutex::new(spawned.pty),
            size_error: Mutex::new(None),
        });
        self.arm_deadline(&task, args.kill_after_ms);
        let (publish, registered) = mpsc::channel();
        let (eof_tx, eof_rx) = mpsc::channel();
        // A prepared worker waits for exactly one job and cannot fail before receiving it.
        workers
            .waiter
            .send(WaitWork {
                shared: Arc::clone(self),
                task: Arc::clone(&task),
                child: spawned.child,
                script,
                exit_status,
                registered,
                eof: eof_rx,
                ender: workers.ender,
            })
            .unwrap_or_else(|_| unreachable!("prepared waiter worker stopped"));
        let mut registry = lock(&self.registry);
        let entry = session.entry(&task);
        let reader = entry.start_reader(key);
        registry.tasks.push(Arc::clone(&task));
        if let Some(guard) = queued_guard.as_mut() {
            guard.disarm();
        }
        pending.release(&mut registry);
        let stopping = registry.stopping;
        drop(registry);
        if stopping {
            // The server began stopping while this tree was created: it ends now, and it joins
            // the registry anyway so the capture, input, and waiter threads clean up as usual.
            task.kill_requested.store(true, Ordering::SeqCst);
            stop_tree(&task);
        }

        let (chunks, received) = mpsc::sync_channel(1);
        workers
            .output
            .reader
            .send(ReadWork {
                output: spawned.output,
                chunks,
                pty: args.pty,
            })
            .unwrap_or_else(|_| unreachable!("prepared output worker stopped"));
        workers
            .output
            .capture
            .send(CaptureWork {
                shared: Arc::clone(self),
                task: Arc::clone(&task),
                received,
                log,
                answer: args.pty.then(|| input_tx.clone()),
                eof: eof_tx,
            })
            .unwrap_or_else(|_| unreachable!("prepared capture worker stopped"));
        drop(input_tx);
        if let Some(input_worker) = workers.input {
            input_worker
                .send(InputWork {
                    task: Arc::clone(&task),
                    input: spawned.input.expect("input worker requires piped stdin"),
                    received: input_rx,
                    done_signal: writer_done,
                })
                .unwrap_or_else(|_| unreachable!("prepared input worker stopped"));
        }
        let _ = publish.send(());
        Ok(((task, entry, reader), probe_warning))
    }

    pub(crate) fn reserve_script_slot(self: &Arc<Self>) -> Result<ReservedScript, TaskError> {
        let (id, mut pending) = self.admit(true)?;
        pending.counted = false;
        Ok(ReservedScript {
            tasks: Arc::clone(self),
            id,
            committed: false,
        })
    }

    pub(crate) fn publish_script<P>(
        self: &Arc<Self>,
        mut reserved: ReservedScript,
        args: ScriptPublishArgs,
        session: &Session,
        job_tx: mpsc::SyncSender<(ScriptIo, P)>,
        payload: P,
    ) -> Result<Started, TaskError> {
        debug_assert!(Arc::ptr_eq(self, &reserved.tasks));
        let output = OutputWorkers::new()
            .map_err(|error| format!("Cannot prepare the script workers: {error}."))?;
        let (pipe, writer) = {
            #[cfg(target_os = "macos")]
            let _spawn = crate::platform::macos_spawn_guard();
            std::io::pipe()
        }
        .map_err(|error| format!("Cannot create the script pipe: {error}."))?;
        let id = reserved.id.clone();
        let log_path = self.dir.join(format!("{id}.log"));
        let log = private_file(&log_path)
            .map_err(|error| format!("Cannot create the script log: {error}."))?;
        let task = Arc::new(Task {
            id,
            command: args.command,
            pty: false,
            log_path,
            encoding: Some(encoding_rs::UTF_8),
            keep: false,
            owner: session.label.clone(),
            session_id: Some(session.id.clone()),
            started_by: args.call_id.map(|id| (session.id.clone(), id)),
            parent_task_id: None,
            started: Instant::now(),
            root: Root::Script(args.script),
            tree_done: watch::Sender::new(false),
            tree_ended_at: OnceLock::new(),
            kill_error: Mutex::new(None),
            kill_requested: AtomicBool::new(false),
            expired: AtomicBool::new(false),
            out: Mutex::default(),
            end: Mutex::new(None),
            done: watch::Sender::new(false),
            activity: watch::Sender::new(()),
            input: Mutex::new(None),
            writer_done: WriterDone::new(true),
            input_warning: Mutex::new(None),
            pty_input_risk: Mutex::new(None),
            risk_epoch: AtomicU64::new(0),
            input_error: Mutex::new(None),
            queued: AtomicUsize::new(0),
            input_gate: Arc::default(),
            terminal: None,
            transcript_file: Mutex::new(None),
            size: Mutex::new((0, 0)),
            pty_control: Mutex::new(None),
            size_error: Mutex::new(None),
        });
        let mut registry = lock(&self.registry);
        let entry = session.entry(&task);
        let reader = entry.start_reader(args.key);
        registry.tasks.push(Arc::clone(&task));
        reserved.commit(&mut registry);
        let stopping = registry.stopping;
        drop(registry);
        if stopping {
            let _ = task.kill();
        }
        self.arm_deadline(&task, args.kill_after_ms);
        let (eof, captured) = mpsc::channel();
        let (chunks, received) = mpsc::sync_channel(1);
        output
            .reader
            .send(ReadWork {
                output: Box::new(pipe),
                chunks,
                pty: false,
            })
            .unwrap_or_else(|_| unreachable!("prepared output worker stopped"));
        output
            .capture
            .send(CaptureWork {
                shared: Arc::clone(self),
                task: Arc::clone(&task),
                received,
                log,
                answer: None,
                eof,
            })
            .unwrap_or_else(|_| unreachable!("prepared capture worker stopped"));
        let io = ScriptIo {
            task: Arc::clone(&task),
            tasks: Arc::clone(self),
            writer,
            captured,
        };
        if let Err(mpsc::SendError((io, payload))) = job_tx.send((io, payload)) {
            let ScriptIo {
                writer, captured, ..
            } = io;
            drop(payload);
            drop(writer);
            self.finish_script(&task, Some(1), captured);
        }
        Ok((task, entry, reader))
    }

    pub(crate) fn finish_script(
        &self,
        task: &Task,
        exit_code: Option<i32>,
        captured: mpsc::Receiver<()>,
    ) {
        let output_open = drain(task, &captured, false);
        let mut registry = lock(&self.registry);
        let _ = task.tree_ended_at.set(Instant::now());
        task.tree_done.send_replace(true);
        let mut end = lock(&task.end);
        let killed = task.is_kill_requested();
        *end = Some(Final {
            exit_code: if killed { None } else { exit_code },
            killed,
            expired: task.expired.load(Ordering::SeqCst),
            forced_end: false,
            elapsed: task.started.elapsed(),
            output_open,
            leftovers: Vec::new(),
            kept: false,
        });
        drop(end);
        let retired = self.retire_finished(&mut registry);
        self.emit_task_exited(task);
        drop(registry);
        for evicted in &retired {
            self.evict_log(evicted);
        }
        task.done.send_replace(true);
    }

    /// Kills every tree, kept processes included, and removes the log directory.
    pub fn shutdown(&self) {
        #[cfg(windows)]
        let deadline = Instant::now() + super::state::DRAIN_CAP;
        self.stopping.store(true, Ordering::Release);
        let tasks = {
            let mut registry = lock(&self.registry);
            // An already admitted start still publishes, then ends its tree.
            registry.stopping = true;
            for task in &registry.tasks {
                if task.is_running() {
                    task.kill_requested.store(true, Ordering::SeqCst);
                }
            }
            registry.tasks.clone()
        };
        for task in tasks {
            stop_tree(&task);
        }
        #[cfg(windows)]
        // A start can still be handing its log to capture. Let it finish
        // and give open logs the rest of the same drain budget on Win7.
        loop {
            let expired = Instant::now() >= deadline;
            if expired || self.pending() == 0 {
                match std::fs::remove_dir_all(&self.dir) {
                    Ok(()) => break,
                    Err(error) if expired || error.kind() == std::io::ErrorKind::NotFound => break,
                    Err(_) => {}
                }
            }
            std::thread::sleep(
                deadline
                    .saturating_duration_since(Instant::now())
                    .min(Duration::from_millis(20)),
            );
        }
        #[cfg(not(windows))]
        let _ = std::fs::remove_dir_all(&self.dir);
    }

    #[cfg(test)]
    pub(crate) fn test_auto_encoding_task(
        self: &Arc<Self>,
        session: &Session,
        bytes: &[u8],
    ) -> Started {
        let id = self.next_id();
        let log_path = self.dir.join(format!("{id}.log"));
        std::fs::write(&log_path, bytes).unwrap();
        let len = bytes.len() as u64;
        let script = Arc::new(ScriptControl::new(std::thread::current()));
        let task = Arc::new(Task {
            id,
            command: "test-auto-encoding".into(),
            pty: false,
            log_path,
            encoding: None,
            keep: false,
            owner: session.label.clone(),
            session_id: Some(session.id.clone()),
            started_by: None,
            parent_task_id: None,
            started: Instant::now(),
            root: Root::Script(script),
            tree_done: watch::Sender::new(true),
            tree_ended_at: OnceLock::new(),
            kill_error: Mutex::new(None),
            kill_requested: AtomicBool::new(false),
            expired: AtomicBool::new(false),
            out: Mutex::new(super::state::Output {
                written: len,
                readable: len,
                lines: bytes.iter().filter(|&&b| b == b'\n').count() as u64,
                closed: true,
                ..Default::default()
            }),
            end: Mutex::new(Some(Final {
                exit_code: Some(0),
                killed: false,
                expired: false,
                forced_end: false,
                elapsed: Duration::from_millis(10),
                output_open: false,
                leftovers: Vec::new(),
                kept: false,
            })),
            done: watch::Sender::new(true),
            activity: watch::Sender::new(()),
            input: Mutex::new(None),
            writer_done: WriterDone::new(true),
            input_warning: Mutex::new(None),
            pty_input_risk: Mutex::new(None),
            risk_epoch: AtomicU64::new(0),
            input_error: Mutex::new(None),
            queued: AtomicUsize::new(0),
            input_gate: Arc::default(),
            terminal: None,
            transcript_file: Mutex::new(None),
            size: Mutex::new((0, 0)),
            pty_control: Mutex::new(None),
            size_error: Mutex::new(None),
        });
        let mut registry = lock(&self.registry);
        let entry = session.entry(&task);
        let reader = entry.start_reader("t001".into());
        registry.tasks.push(Arc::clone(&task));
        drop(registry);
        (task, entry, reader)
    }
}

#[cfg(all(test, windows))]
#[tokio::test]
async fn shutdown_waits_for_an_admitted_start_and_its_last_log_handle() {
    use std::os::windows::fs::OpenOptionsExt;

    let tasks = Tasks::new(super::Limits::OFF).unwrap();
    let (id, pending) = tasks.admit(false).unwrap();
    let dir = &tasks.dir;
    // Emulate Win7, where the directory cannot go away with an open log.
    let log = std::fs::OpenOptions::new()
        .create_new(true)
        .write(true)
        .share_mode(0)
        .open(dir.join(format!("{id}.log")))
        .unwrap();
    std::thread::scope(|scope| {
        let closing = scope.spawn(|| tasks.shutdown());
        while !tasks.stopping.load(Ordering::Acquire) {
            std::thread::yield_now();
        }
        std::thread::sleep(Duration::from_millis(100));
        drop(pending);
        // The capture worker keeps the file until the last console output arrives.
        std::thread::sleep(Duration::from_millis(600));
        drop(log);
        closing.join().unwrap();
    });
    assert!(!dir.try_exists().unwrap());
}
