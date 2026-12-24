use super::*;
use crate::tasks::state::Snapshot;
use std::time::Duration;

impl StagedRead {
    pub(crate) fn test_transcript(
        guard: tokio::sync::OwnedMutexGuard<ReadState>,
        shown: (u64, u64),
        metadata: PreparedSnapshot,
        reader: Arc<Reader>,
    ) -> (Self, ReadReport) {
        let mut read = Self::new(guard, None, None);
        read.state.shown = shown;
        (
            read,
            ReadReport {
                metadata,
                reader,
                startup_warning: None,
                entry: None,
            },
        )
    }
}

fn report(reader: Arc<Reader>, entry: Arc<TaskEntry>) -> ReadReport {
    let snapshot = Snapshot {
        state: "exited",
        exit_code: Some(0),
        forced_end: false,
        elapsed: Duration::ZERO,
        lines: 0,
        dropped: 0,
        evicted: false,
        output_open: false,
        stdin_open: false,
        expired: false,
        log_error: None,
        capture_error: None,
        input_warning: None,
        pty_input_risk: None,
        input_error: None,
        leftovers: Vec::new(),
        kept: false,
        tree_ended: true,
        held: Vec::new(),
        held_known: true,
        kill_error: None,
    };
    ReadReport {
        metadata: PreparedSnapshot {
            value: snapshot,
            workspace: Lease::empty(crate::lease::process_pool()),
        },
        reader,
        entry: Some(entry),
        startup_warning: None,
    }
}

#[tokio::test]
async fn cancellation_during_blocking_render_keeps_reader_fresh_and_gate_pinned() {
    let entry = Arc::new(TaskEntry::default());
    let reader = entry.reader(None).unwrap();
    fn read_payload(state: &mut ReadState) -> Window {
        let bytes = b"prefix\n\x1b[";
        let mut builder = WindowBuilder::new(
            WindowSpec {
                truncate: Truncate::Head,
                budget: 1024,
                raw: false,
                clean: true,
                keep_nul: false,
                include_markers: true,
                encoding: encoding_rs::UTF_8,
                source: "log",
            },
            &mut state.cleaner,
            state.lines_before + 1,
            u64::MAX,
        );
        builder.push(&bytes[state.cursor as usize..]);
        let window = builder.finish();
        state.cursor = bytes.len() as u64;
        state.lines_before += window.newlines;
        window
    }

    let rendering = Arc::clone(&reader);
    let reporting = Arc::clone(&entry);
    let mut state = reader.read_gate().lock_owned().await;
    state.shown = (7, 2);
    let initial_cleaner = format!("{:?}", state.cleaner);
    let cancel = CancellationToken::new();
    let cancelled = cancel.clone();
    let (entered, started) = tokio::sync::oneshot::channel();
    let (release, blocked) = std::sync::mpsc::channel();
    let call = tokio::spawn(async move {
        read_result(&cancelled, async move {
            let read = tokio::task::spawn_blocking(move || {
                let mut read = StagedRead::new(state, None, None);
                let window = read_payload(&mut read.state);
                assert_eq!(window.text, "prefix");
                read.state.shown = (77, 7);
                read.state.attachments_seen = 9;
                entered.send(()).unwrap();
                blocked.recv().unwrap();
                read
            })
            .await
            .unwrap();
            read.commit(
                report(rendering, reporting),
                ReadDelivery::Program,
                None,
                || {},
            );
            Ok(())
        })
        .await
    });
    started.await.unwrap();
    cancel.cancel();
    let result = tokio::time::timeout(Duration::from_secs(5), call)
        .await
        .unwrap()
        .unwrap();
    assert!(result.unwrap_err().contains("Cancelled"));
    assert!(reader.is_fresh());
    assert!(!reader.is_reported() && !entry.is_reported() && !entry.tree_end_reported());
    assert!(reader.read.try_lock().is_err());
    release.send(()).unwrap();
    let state = tokio::time::timeout(Duration::from_secs(5), reader.read_gate().lock_owned())
        .await
        .unwrap();
    assert_eq!(state.cursor, 0);
    assert_eq!(state.lines_before, 0);
    assert_eq!(state.shown, (7, 2));
    assert_eq!(state.attachments_seen, 0);
    assert_eq!(format!("{:?}", state.cleaner), initial_cleaner);
    assert!(reader.is_fresh());
    assert!(!reader.is_reported() && !entry.is_reported());
    let mut read = StagedRead::new(state, None, None);
    let output = read_payload(&mut read.state).text;
    assert_eq!(
        output, "prefix",
        "the retry must read and clean the whole original payload"
    );
    read_result(&CancellationToken::new(), async {
        read.commit(
            report(Arc::clone(&reader), entry),
            ReadDelivery::Program,
            None,
            || {},
        );
        Ok(output)
    })
    .await
    .unwrap();
    let state = reader.read_gate().lock_owned().await;
    assert_eq!(state.cursor, b"prefix\n\x1b[".len() as u64);
    assert_eq!(state.lines_before, 1);
    assert_eq!(state.shown, (7, 2));
    assert!(!reader.is_fresh());
}
