use super::core::*;
use super::schema::*;
use super::*;
use crate::env::LaunchContext;
use crate::tasks::script::ScriptControl;
use crate::tasks::session::Session;
use crate::tasks::session::TaskEntry;
use serde_json::json;
use tokio::sync::Semaphore;
use tokio_util::sync::CancellationToken;

use std::future::Future;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::task::{Context, Wake, Waker};

struct ReadWake {
    memory: Arc<crate::lease::BytePool>,
    slots: Arc<Semaphore>,
    used: AtomicUsize,
    permits: AtomicUsize,
    woken: AtomicBool,
}

impl Wake for ReadWake {
    fn wake(self: Arc<Self>) {
        self.used.store(self.memory.used(), Ordering::Relaxed);
        self.permits
            .store(self.slots.available_permits(), Ordering::Relaxed);
        self.woken.store(true, Ordering::Release);
    }
}

fn script_fixture() -> (Arc<Service>, Arc<Tasks>, Arc<Session>) {
    let tasks = Tasks::new(tasks::Limits::OFF).unwrap();
    let service = Arc::new(Service::new(Arc::clone(&tasks), false));
    let launch = Arc::new(crate::env::LaunchContext::new(
        std::env::temp_dir(),
        Vec::new(),
    ));
    let session = Session::new("script-test".into(), "script-test".into(), launch);
    (service, tasks, session)
}

fn script_ctx(session: &Arc<Session>) -> ExecContext<'_> {
    ExecContext {
        session,
        launch: None,
        cancel: CancellationToken::new(),
        progress: None,
        call_id: None,
        parent_task_id: None,
        queued_guard: None,
        on_started: None,
        input_owner: Default::default(),
    }
}

async fn list_fixture() -> (Arc<Service>, Arc<Tasks>, Arc<Session>, Arc<TaskEntry>) {
    let (service, tasks, session) = script_fixture();
    let ((task, entry, _), _) = crate::codemode::spawn_script(
        &tasks,
        crate::codemode::ScriptSpawnArgs {
            code: "return undefined;".into(),
            language: crate::codemode::control::Language::Js,
            session_id: None,
            launch: Arc::clone(&session.launch),
            kill_after_ms: None,
            transfer: false,
            call_id: None,
            service: Arc::clone(&service),
            input_owner: Default::default(),
        },
        &session,
        "abcd".into(),
    )
    .unwrap();
    tokio::time::timeout(Duration::from_secs(5), task.done().wait_for(|done| *done))
        .await
        .unwrap()
        .unwrap();
    assert!(!entry.is_reported());
    (service, tasks, session, entry)
}

#[tokio::test]
async fn consumer_cancellation_is_independent_of_output_policy() {
    for (consumer, policy) in [
        (Consumer::Program, ExecPolicy::AGENT),
        (Consumer::Agent, ExecPolicy::PROGRAM),
    ] {
        let (service, tasks, session) = script_fixture();
        let missing_bash =
            std::env::temp_dir().join(format!("fastexec-missing-bash-{}", tasks.epoch()));
        assert!(!missing_bash.exists());
        let launch = Arc::new(LaunchContext::new(
            std::env::temp_dir(),
            vec![("FASTEXEC_BASH".into(), missing_bash.into_os_string())],
        ));
        let mut ctx = script_ctx(&session);
        ctx.launch = Some(&launch);
        ctx.cancel.cancel();
        let request = serde_json::from_value(json!({
            "action": "start", "command": "printf started", "waitMs": 0, "maxBytes": 100
        }))
        .unwrap();
        let error = service
            .exec_core(request, policy, consumer, &mut ctx, None)
            .await
            .err()
            .expect("a cancelled or invalid start must fail");
        if consumer == Consumer::Program {
            assert!(matches!(error, ServiceError::Cancelled(_)), "{error:?}");
        } else {
            assert!(
                error.message().starts_with("Invalid FASTEXEC_BASH"),
                "Agent start must reach launch validation: {error:?}"
            );
        }
        assert!(tasks.all().is_empty());
        tasks.shutdown();
    }
}

#[tokio::test]
async fn consumer_reporting_is_independent_of_output_policy() {
    for (consumer, policy) in [
        (Consumer::Program, ExecPolicy::AGENT),
        (Consumer::Agent, ExecPolicy::PROGRAM),
    ] {
        for owned in [false, true] {
            let (service, tasks, session, entry) = list_fixture().await;
            let task = tasks.all().pop().unwrap();
            let reader = entry.reader(Some("abcd")).unwrap();
            let script = crate::tasks::script::ScriptControl::new(std::thread::current());
            if owned {
                script.record_started(reader.handle(&task.id));
            }
            let mut ctx = script_ctx(&session);
            ctx.on_started = Some(&script);
            let request = serde_json::from_value(json!({
                "action": "poll",
                "taskId": reader.handle(&task.id),
                "waitMs": 0,
                "maxBytes": 100
            }))
            .unwrap();
            let PreparedExec::Window(prepared) = service
                .exec_core(request, policy, consumer, &mut ctx, None)
                .await
                .unwrap()
            else {
                panic!("expected a window");
            };
            assert_eq!(
                prepared.report.entry.is_some(),
                consumer == Consumer::Agent || owned,
                "{consumer:?}, owned: {owned}"
            );
            drop(prepared);
            assert!(!entry.is_reported(), "preparation cannot commit a report");
            tasks.shutdown();
        }
    }
}

#[tokio::test]
async fn response_snapshot_owns_its_workspace_and_uses_control_only_for_kill() {
    let (_service, tasks, session, _entry) = list_fixture().await;
    let task = tasks.all().pop().unwrap();
    let probe = PreparedSnapshot::new(&task, &session.launch, Action::Poll)
        .await
        .unwrap();
    let required = probe.workspace.bytes();
    assert!(required > 0);
    drop(probe);
    for limit in [required - 1, required, required + 1] {
        let memory = crate::lease::BytePool::new(limit);
        let control = crate::lease::BytePool::new(required);
        let launch = Arc::new(
            session
                .launch
                .for_session()
                .with_memory(Arc::clone(&memory))
                .with_control_memory(Arc::clone(&control)),
        );
        let snapshot = PreparedSnapshot::new(&task, &launch, Action::Poll).await;
        assert_eq!(snapshot.is_ok(), limit >= required);
        assert_eq!(control.used(), 0);
        if limit >= required {
            assert_eq!(memory.used(), required);
        }
        drop(snapshot);
        assert_eq!(memory.used(), 0);
    }
    let memory = crate::lease::BytePool::new(0);
    let control = crate::lease::BytePool::new(required);
    let launch = Arc::new(
        session
            .launch
            .for_session()
            .with_memory(Arc::clone(&memory))
            .with_control_memory(Arc::clone(&control)),
    );
    for action in [Action::Start, Action::Poll, Action::Transcript] {
        let error = PreparedSnapshot::new(&task, &launch, action)
            .await
            .err()
            .unwrap();
        assert!(
            matches!(&error, ServiceError::Overload(_, Some(meta)) if meta.bare_task_id == task.id)
        );
        assert!(
            error
                .message()
                .contains("Do not retry start or resend input")
        );
        assert_eq!((memory.used(), control.used()), (0, 0));
    }
    let snapshot = PreparedSnapshot::new(&task, &launch, Action::Kill)
        .await
        .unwrap();
    assert_eq!(snapshot.value.state, "exited");
    assert_eq!(control.used(), required);
    drop(snapshot);
    assert_eq!((memory.used(), control.used()), (0, 0));
    tasks.shutdown();
}

#[tokio::test]
async fn preparation_errors_release_workspace_before_waking_the_next_reader() {
    for failure in ["permit", "cancel", "log", "transcript", "report"] {
        let (service, tasks, session) = script_fixture();
        let ((task, entry, _), _) = crate::codemode::spawn_script(
            &tasks,
            crate::codemode::ScriptSpawnArgs {
                code: "text('retained output');".into(),
                language: crate::codemode::control::Language::Js,
                session_id: None,
                launch: Arc::clone(&session.launch),
                kill_after_ms: None,
                transfer: false,
                call_id: None,
                service: Arc::clone(&service),
                input_owner: Default::default(),
            },
            &session,
            "read".into(),
        )
        .unwrap();
        tokio::time::timeout(Duration::from_secs(5), task.done().wait_for(|done| *done))
            .await
            .unwrap()
            .unwrap();
        let reader = entry.reader(Some("next")).unwrap();
        let metadata = PreparedSnapshot::new(&task, &session.launch, Action::Poll)
            .await
            .unwrap();
        let required = text_workspace_bytes(100) + metadata.workspace.bytes();
        drop(metadata);
        if failure == "report" {
            task.script()
                .unwrap()
                .record_started(reader.handle(&task.id));
        } else if failure == "log" {
            std::fs::remove_file(&task.log_path).unwrap();
        }
        let matched = "retained".to_owned();
        let memory = crate::lease::BytePool::new(if failure == "transcript" {
            required
        } else {
            required + matched.capacity()
        });
        let launch = Arc::new(
            session
                .launch
                .for_session()
                .with_memory(Arc::clone(&memory)),
        );
        let slots = Arc::new(Semaphore::new(1));
        let observed = Arc::new(ReadWake {
            memory: Arc::clone(&memory),
            slots,
            used: AtomicUsize::new(usize::MAX),
            permits: AtomicUsize::new(usize::MAX),
            woken: AtomicBool::new(false),
        });
        let gate = reader.read_gate().lock_owned().await;
        let waker = Waker::from(Arc::clone(&observed));
        let mut next_read = Box::pin(reader.read_gate().lock_owned());
        assert!(
            next_read
                .as_mut()
                .poll(&mut Context::from_waker(&waker))
                .is_pending()
        );
        let mut ctx = script_ctx(&session);
        ctx.launch = Some(&launch);
        let request: Request = serde_json::from_value(json!({
            "action": "poll", "taskId": reader.handle(&task.id), "maxBytes": 100
        }))
        .unwrap();
        let view = validate(&request, ExecPolicy::PROGRAM).unwrap();
        let target = ReadTarget {
            task: Arc::clone(&task),
            entry: Arc::clone(&entry),
            reader: Arc::clone(&reader),
            state: gate,
        };
        let result = if failure == "transcript" {
            read::prepare_transcript(service.tasks(), &ctx, None, target, view, Consumer::Program)
                .await
        } else {
            let lease = memory.try_acquire(matched.capacity()).unwrap();
            let busy = Arc::new(Semaphore::new(0));
            let slot = RenderSlot::new(&busy);
            let kill = (failure == "permit").then(|| reader.register_kill());
            let prepare = read::prepare_window_or_screen(
                service.tasks(),
                &ctx,
                kill.as_ref().map(|_| &slot),
                OutputRead {
                    target,
                    action: Action::Poll,
                    view,
                    ended: Some(wait::WaitEnd::OutputContains(matched, lease)),
                    startup_warning: None,
                    input_receipt: None,
                },
                Consumer::Program,
            );
            if failure == "cancel" {
                ctx.cancel.cancel();
                read_result(&ctx.cancel, prepare).await
            } else {
                prepare.await
            }
        };
        assert!(result.is_err(), "{failure} must fail");
        assert!(observed.woken.load(Ordering::Acquire));
        assert_eq!(
            observed.used.load(Ordering::Relaxed),
            0,
            "{failure} unlocked before cleanup"
        );
        assert_eq!(observed.permits.load(Ordering::Relaxed), 1);
        let state = next_read.await;
        assert_eq!((state.cursor, state.attachments_seen), (0, 0));
        assert!(reader.is_fresh());
        assert!(!entry.is_reported());
        drop(state);
        tasks.shutdown();
    }
}

#[tokio::test]
async fn a_cancelled_token_wins_over_a_ready_result() {
    let reader = TaskEntry::default().reader(None).unwrap();
    let cancel = CancellationToken::new();
    cancel.cancel();
    let result = read_result(&cancel, async {
        reader.mark_delivered();
        Ok(())
    })
    .await;
    assert!(result.is_err());
    assert!(reader.is_fresh());
}

#[tokio::test]
async fn prepare_list_charges_main_pool_first_and_falls_back_to_control_when_full() {
    let (service, tasks, session, _entry) = list_fixture().await;
    let request: Request = serde_json::from_value(json!({"action": "list"})).unwrap();
    let view = || validate(&request, ExecPolicy::AGENT).unwrap();
    let filter = || ListFilter {
        scope: None,
        state: None,
        parent_task_id: None,
        limit: DEFAULT_LIST_LIMIT as usize,
    };

    // Free main pool: list workspace stays on main and leaves control untouched.
    let main = crate::lease::BytePool::new(1 << 20);
    let control = crate::lease::BytePool::new(1 << 20);
    let launch = Arc::new(
        session
            .launch
            .for_session()
            .with_memory(Arc::clone(&main))
            .with_control_memory(Arc::clone(&control)),
    );
    let mut ctx = script_ctx(&session);
    ctx.launch = Some(&launch);
    let PreparedExec::List(prepared) = service.prepare_list(&ctx, view(), filter(), None).unwrap()
    else {
        panic!("expected a list");
    };
    let required = prepared.workspace.bytes();
    assert!(required > 8192);
    assert_eq!(main.used(), required);
    assert_eq!(control.used(), 0);
    drop(prepared);
    assert_eq!((main.used(), control.used()), (0, 0));

    // Exhausted main pool: list workspace falls back to control cleanly.
    let held_main = main.try_acquire(main.limit()).unwrap();
    assert_eq!(main.used(), main.limit());
    let PreparedExec::List(fallback) = service.prepare_list(&ctx, view(), filter(), None).unwrap()
    else {
        panic!("expected a list");
    };
    assert_eq!(fallback.workspace.bytes(), required);
    assert_eq!(main.used(), main.limit());
    assert_eq!(control.used(), required);
    drop(fallback);
    drop(held_main);
    assert_eq!((main.used(), control.used()), (0, 0));

    // Partial main room (fits initial 8192 B, short for task metadata): migrates cleanly to control.
    let tight_main = crate::lease::BytePool::new(8192);
    let tight_launch = Arc::new(
        session
            .launch
            .for_session()
            .with_memory(Arc::clone(&tight_main))
            .with_control_memory(Arc::clone(&control)),
    );
    ctx.launch = Some(&tight_launch);
    let PreparedExec::List(migrated) = service.prepare_list(&ctx, view(), filter(), None).unwrap()
    else {
        panic!("expected a list");
    };
    assert_eq!(tight_main.used(), 0);
    assert_eq!(control.used(), required);
    drop(migrated);
    assert_eq!((tight_main.used(), control.used()), (0, 0));
    tasks.shutdown();
}

#[tokio::test]
async fn window_line_refusal_is_overload_and_kill_retries_the_control_pool() {
    let (service, tasks, session) = script_fixture();
    let ((task, entry, _), _) = crate::codemode::spawn_script(
        &tasks,
        crate::codemode::ScriptSpawnArgs {
            code: "text('\\n'.repeat(140000));".into(),
            language: crate::codemode::control::Language::Js,
            session_id: None,
            launch: Arc::clone(&session.launch),
            kill_after_ms: None,
            transfer: false,
            call_id: None,
            service: Arc::clone(&service),
            input_owner: Default::default(),
        },
        &session,
        "abcd".into(),
    )
    .unwrap();
    tokio::time::timeout(Duration::from_secs(5), task.done().wait_for(|done| *done))
        .await
        .unwrap()
        .unwrap();
    let reader = entry.reader(Some("abcd")).unwrap();
    let max_bytes = 4 << 20;
    let base = text_workspace_bytes(max_bytes);
    let memory = crate::lease::BytePool::new(base + (2 << 20));
    let control = crate::lease::BytePool::new(crate::lease::CONTROL_LIMIT);
    let launch = Arc::new(
        session
            .launch
            .for_session()
            .with_memory(Arc::clone(&memory))
            .with_control_memory(Arc::clone(&control)),
    );
    let mut ctx = script_ctx(&session);
    ctx.launch = Some(&launch);
    let request = serde_json::from_value(json!({
        "action": "poll", "taskId": reader.handle(&task.id),
        "waitMs": 0, "maxBytes": max_bytes
    }))
    .unwrap();
    let error = service
        .exec_core(request, ExecPolicy::AGENT, Consumer::Agent, &mut ctx, None)
        .await
        .err()
        .expect("line arrays exceed the remaining main pool");
    assert!(
        matches!(error, ServiceError::Overload(_, Some(_))),
        "{error:?}"
    );
    assert_eq!(reader.read_gate().lock_owned().await.cursor, 0);
    assert_eq!((memory.used(), control.used()), (0, 0));

    let request = serde_json::from_value(json!({
        "action": "kill", "taskId": reader.handle(&task.id), "maxBytes": max_bytes
    }))
    .unwrap();
    let PreparedExec::Window(prepared) = service
        .exec_core(request, ExecPolicy::AGENT, Consumer::Agent, &mut ctx, None)
        .await
        .unwrap()
    else {
        panic!("expected a killed task window");
    };
    assert_eq!(prepared.requested_max_bytes, max_bytes);
    assert_eq!(prepared.view.max_bytes, 64 << 10);
    assert_eq!(prepared.window.newlines, 140_001);
    assert!(prepared.window.text.len() <= 64 << 10);
    assert_eq!(control.used(), text_workspace_bytes(64 << 10));
    drop(prepared);
    assert_eq!((memory.used(), control.used()), (0, 0));
    assert_eq!(reader.read_gate().lock_owned().await.cursor, 0);
    tasks.shutdown();
}

// Keep the script's output and completion under test control after it receives kill.
fn pending_script(tasks: &Arc<Tasks>, session: &Session) -> (tasks::Started, tasks::ScriptIo) {
    let (sender, receiver) = std::sync::mpsc::sync_channel(1);
    let started = tasks
        .publish_script(
            tasks.reserve_script_slot().unwrap(),
            tasks::ScriptPublishArgs {
                command: "[codemode] pending".into(),
                kill_after_ms: None,
                call_id: None,
                script: Arc::new(ScriptControl::new(std::thread::current())),
                key: "abcd".into(),
            },
            session,
            sender,
            (),
        )
        .unwrap();
    (started, receiver.recv().unwrap().0)
}

#[tokio::test(start_paused = true)]
async fn kill_requests_cleanup_even_when_all_readers_are_busy() {
    let (service, tasks, session) = script_fixture();
    let ((task, entry, first), io) = pending_script(&tasks, &session);
    let busy: Vec<_> = (0..15)
        .map(|index| entry.reader(Some(&format!("{index:04}"))).unwrap())
        .collect();
    let request = serde_json::from_value(json!({"action":"kill", "taskId":task.id})).unwrap();
    let error = service
        .exec_core(
            request,
            ExecPolicy::AGENT,
            Consumer::Agent,
            &mut script_ctx(&session),
            None,
        )
        .await
        .err()
        .expect("a bare task ID needs a free reader");
    assert!(task.is_kill_requested() && task.script().unwrap().is_stopped());
    assert!(matches!(&error, ServiceError::Overload(_, Some(meta))
        if meta.bare_task_id == task.id && meta.log_path == crate::files::path::display_path(&task.log_path)));
    for part in [
        "Cleanup was requested",
        "output was not read",
        "poll",
        &task.id,
    ] {
        assert!(error.message().contains(part), "{error:?}");
    }
    assert!(entry.reader(None).is_err());
    assert!(Arc::ptr_eq(&first, &entry.reader(Some("abcd")).unwrap()));
    assert!(busy.iter().all(|reader| reader.is_fresh()));
    assert!(!entry.is_reported());
    drop(io.writer);
    tasks.finish_script(&task, None, io.captured);
    tasks.shutdown();
}

#[tokio::test(start_paused = true)]
async fn kill_shares_its_deadline_with_an_unbounded_poll_on_the_same_reader() {
    use std::io::Write;
    let (service, tasks, session) = script_fixture();
    let ((task, entry, reader), mut io) = pending_script(&tasks, &session);
    let handle = reader.handle(&task.id);
    let request =
        |action| serde_json::from_value(json!({"action":action, "taskId":handle})).unwrap();
    let mut ctx = script_ctx(&session);
    let mut poll = Box::pin(service.exec_core(
        request("poll"),
        ExecPolicy::PROGRAM,
        Consumer::Program,
        &mut ctx,
        None,
    ));
    assert!(
        poll.as_mut()
            .poll(&mut Context::from_waker(Waker::noop()))
            .is_pending()
    );
    assert!(reader.read.try_lock().is_err());

    let start = tokio::time::Instant::now();
    let error = tokio::time::timeout(
        Duration::from_secs(6),
        service.exec_core(
            request("kill"),
            ExecPolicy::AGENT,
            Consumer::Agent,
            &mut script_ctx(&session),
            None,
        ),
    )
    .await
    .expect("kill waited past the cleanup deadline for the reader")
    .err()
    .unwrap();
    assert!((Duration::from_secs(5)..=Duration::from_millis(5001)).contains(&start.elapsed()));
    assert!(
        matches!(&error, ServiceError::Overload(_, Some(meta)) if meta.bare_task_id == task.id)
    );
    assert!(error.message().contains(&handle), "{error:?}");
    assert_eq!(*reader.pending_kills().borrow(), 0);
    assert!(!reader.is_reported() && !entry.is_reported());

    writeln!(io.writer, "last output").unwrap();
    drop(io.writer);
    tasks.finish_script(&task, None, io.captured);
    let PreparedExec::Window(result) = poll.await.unwrap() else {
        panic!("expected a window")
    };
    assert_eq!(result.window.text, "last output");
    assert_eq!(result.window.newlines, 1);
    result
        .read
        .commit(result.report, ReadDelivery::Program, None, || {});
    assert_eq!(
        reader.read.try_lock().unwrap().cursor,
        b"last output\n".len() as u64
    );
    tasks.shutdown();
}

#[tokio::test]
async fn render_wait_is_reader_local_and_counts_each_pending_kill() {
    let (_service, tasks, _session, entry) = list_fixture().await;
    let task = tasks.all().pop().unwrap();
    let reader = entry.reader(Some("abcd")).unwrap();
    let other = entry.reader(None).unwrap();
    let pool = Arc::new(Semaphore::new(0));
    let slot = RenderSlot::new(&pool);
    let cancel = CancellationToken::new();
    tokio::time::pause();

    let first = reader.register_kill();
    let second = reader.register_kill();
    drop(first);
    let start = tokio::time::Instant::now();
    for _ in 0..3 {
        assert!(matches!(
            task_render_permit(Some(&slot), &cancel, Action::Poll, &task, &reader).await,
            Err(ServiceError::Overload(_, Some(_)))
        ));
    }
    assert_eq!(start.elapsed(), Duration::ZERO);
    drop(second);

    let _unrelated = other.register_kill();
    let err = task_render_permit(Some(&slot), &cancel, Action::Transcript, &task, &reader)
        .await
        .unwrap_err();
    assert!(err.message().contains("Repeat transcript"));
    assert!((RENDER_WAIT..=RENDER_WAIT + Duration::from_millis(1)).contains(&start.elapsed()));
    tasks.shutdown();
}

#[tokio::test]
async fn cancelling_queued_render_releases_reader_and_permit_without_commit() {
    let (_service, tasks, _session, entry) = list_fixture().await;
    let task = tasks.all().pop().unwrap();
    let reader = entry.reader(None).unwrap();
    let pool = Arc::new(Semaphore::new(0));
    let slot = RenderSlot::new(&pool);
    let cancel = CancellationToken::new();
    tokio::time::pause();
    let mut waiting = Box::pin(async {
        let _gate = read_gate(&reader, &cancel).await?;
        task_render_permit(Some(&slot), &cancel, Action::Start, &task, &reader).await
    });
    assert!(
        waiting
            .as_mut()
            .poll(&mut Context::from_waker(Waker::noop()))
            .is_pending()
    );
    assert!(reader.read.try_lock().is_err());
    pool.add_permits(1);
    cancel.cancel();
    assert!(matches!(waiting.await, Err(ServiceError::Cancelled(_))));
    assert_eq!(pool.available_permits(), 1);
    assert_eq!(reader.read.try_lock().unwrap().cursor, 0);
    assert!(reader.is_fresh());
    assert!(!entry.is_reported());
    tasks.shutdown();
}

#[tokio::test]
async fn cancelling_a_running_resize_keeps_the_input_gate_until_the_agent_replies() {
    let gate = Arc::new(tokio::sync::Mutex::new(()));
    let held = Arc::clone(&gate).lock_owned().await;
    let cancel = CancellationToken::new();
    let (started, ready) = tokio::sync::oneshot::channel();
    let (release, wait) = std::sync::mpsc::channel();
    let resize = blocking_resize(Some(held), &cancel, move || {
        started.send(()).unwrap();
        wait.recv_timeout(Duration::from_secs(5)).unwrap();
        Ok(())
    });
    tokio::pin!(resize);
    tokio::select! {
        result = &mut resize => panic!("resize ended early: {result:?}"),
        result = ready => result.unwrap(),
    }
    cancel.cancel();
    assert!(matches!(resize.await, Err(ServiceError::Cancelled(_))));
    assert!(gate.try_lock().is_err());
    release.send(()).unwrap();
    drop(
        tokio::time::timeout(Duration::from_secs(5), gate.lock())
            .await
            .unwrap(),
    );
}
