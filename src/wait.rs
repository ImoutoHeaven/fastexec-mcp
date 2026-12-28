//! The wait of `start` and `poll`: it ends when the task ends, `waitMs` elapses, or a
//! `returnWhen` condition holds. For a task that holds processes past its root's exit, the
//! task ends when they do, once a result has shown the root's exit.

use crate::lease::{BytePool, Lease};
use crate::tasks::TaskError;
use crate::tasks::session::Reader;
use crate::tasks::state::{ReadState, Task};
use crate::term::detect::ScanCursor;
use crate::term::output::{
    Cleaner, MatchHit, MatchMode, Matcher, REGEX_DFA_SIZE_LIMIT, REGEX_SIZE_LIMIT, compile_regex,
};
use encoding_rs::Encoding;
use regex_automata::meta::Regex;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::watch;
use tokio_util::sync::CancellationToken;

const PROGRESS_EVERY: Duration = Duration::from_secs(20);
const CANCELLED: &str = "Cancelled; the task keeps running.";
/// The watch retains the latest message until replacement or shutdown.
pub type Progress = (f64, String, Lease);
pub(crate) type ProgressSink<'a> = (&'a watch::Sender<Option<Progress>>, &'a Arc<BytePool>);
const MAX_TEXT_BYTES: usize = 4096;
const MAX_TEXTS: usize = 16;
const QUIET_MS: std::ops::RangeInclusive<u64> = 10..=60_000;

#[derive(Debug, Deserialize, Serialize, JsonSchema)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct ReturnWhen {
    /// Match a substring within one unseen line, including text before carriage-return rewrites. Bash lines are cleaned. Codemode lines are unchanged.
    output_contains: Option<Vec<String>>,
    /// Match a Rust regex within one unseen line (anchors ^/$ match line start/end; no lookaround or backreferences). Bash lines are cleaned. Codemode lines are unchanged. Lines exceeding 64 KiB of decoded UTF-8 are skipped. Use outputContains for longer lines.
    output_matches: Option<Vec<String>>,
    /// PTY only: a row of the screen contains one of the texts now.
    screen_contains: Option<Vec<String>>,
    /// PTY only: a screen row matches a Rust regex now.
    screen_contains_matches: Option<Vec<String>>,
    /// PTY only. A new row contains one of the texts. Start counts the first screen. Poll compares row counts before input, ignoring rows that only scrolled.
    screen_appears: Option<Vec<String>>,
    /// PTY only. A new row matches a Rust regex. Start counts the first screen. Poll compares row counts before input.
    screen_appears_matches: Option<Vec<String>>,
    /// PTY only: one of the texts, on the screen before this call's input or during the wait, no longer is, such as a TUI's busy indicator.
    screen_gone: Option<Vec<String>>,
    /// 10-60000 ms of silence, counted from wait start (after input and keys) or the latest output, whichever is later.
    #[schemars(range(min = 10, max = 60000))]
    quiet_ms: Option<u64>,
}

impl ReturnWhen {
    fn literal_texts(&self) -> [(&'static str, Option<&Vec<String>>); 4] {
        [
            ("outputContains", self.output_contains.as_ref()),
            ("screenContains", self.screen_contains.as_ref()),
            ("screenAppears", self.screen_appears.as_ref()),
            ("screenGone", self.screen_gone.as_ref()),
        ]
    }

    fn regex_patterns(&self) -> [(&'static str, Option<&Vec<String>>); 3] {
        [
            ("outputMatches", self.output_matches.as_ref()),
            (
                "screenContainsMatches",
                self.screen_contains_matches.as_ref(),
            ),
            ("screenAppearsMatches", self.screen_appears_matches.as_ref()),
        ]
    }

    pub fn validate(&self) -> Result<(), String> {
        if self
            .literal_texts()
            .iter()
            .all(|(_, texts)| texts.is_none())
            && self
                .regex_patterns()
                .iter()
                .all(|(_, patterns)| patterns.is_none())
            && self.quiet_ms.is_none()
        {
            return Err("returnWhen needs outputContains, outputMatches, screenContains, screenContainsMatches, screenAppears, screenAppearsMatches, screenGone, or quietMs.".into());
        }
        for (name, texts) in self.literal_texts() {
            let Some(texts) = texts else { continue };
            if texts.is_empty() || texts.len() > MAX_TEXTS {
                return Err(format!("{name} takes 1-{MAX_TEXTS} texts."));
            }
            if texts.iter().any(|text| {
                text.is_empty() || text.len() > MAX_TEXT_BYTES || text.contains(['\n', '\r'])
            }) {
                let why = if name == "outputContains" {
                    " (outputContains matches within one output line; to avoid matching an echoed command, print a marker the command line does not contain, such as one built with printf '%s_%s\\n' DONE 42, instead of adding a line break)"
                } else {
                    ""
                };
                return Err(format!(
                    "Each {name} text must be 1-{MAX_TEXT_BYTES} bytes without line breaks{why}."
                ));
            }
        }
        for (name, patterns) in self.regex_patterns() {
            let Some(patterns) = patterns else { continue };
            if patterns.is_empty() || patterns.len() > MAX_TEXTS {
                return Err(format!("{name} takes 1-{MAX_TEXTS} patterns."));
            }
            for pattern in patterns {
                if pattern.is_empty()
                    || pattern.len() > MAX_TEXT_BYTES
                    || pattern.contains(['\n', '\r'])
                {
                    return Err(format!(
                        "Each {name} pattern must be 1-{MAX_TEXT_BYTES} bytes without line breaks."
                    ));
                }
                if let Err(error) = compile_regex(pattern) {
                    return Err(format!("Invalid {name} regex {pattern:?}: {error}"));
                }
            }
        }
        if let Some(quiet) = self.quiet_ms.filter(|quiet| !QUIET_MS.contains(quiet)) {
            return Err(format!("quietMs {quiet} is out of range 10-60000."));
        }
        Ok(())
    }

    /// The first condition set that reads the screen.
    pub fn screen_condition(&self) -> Option<&'static str> {
        [
            ("screenContains", self.screen_contains.is_some()),
            (
                "screenContainsMatches",
                self.screen_contains_matches.is_some(),
            ),
            ("screenAppears", self.screen_appears.is_some()),
            (
                "screenAppearsMatches",
                self.screen_appears_matches.is_some(),
            ),
            ("screenGone", self.screen_gone.is_some()),
        ]
        .into_iter()
        .find_map(|(name, set)| set.then_some(name))
    }
}

/// Why a wait ended, in the precedence order of conditions that hold together, with the text
/// that matched.
#[derive(Debug)]
pub enum WaitEnd {
    TaskEnded,
    /// The processes a task held past its root's exit ended.
    TreeEnded,
    OutputContains(String, Lease),
    OutputMatches(String, Lease),
    ScreenContains(String),
    ScreenContainsMatches(String),
    ScreenAppears(String),
    ScreenAppearsMatches(String),
    ScreenGone(String),
    Quiet,
    MaxWait,
}

impl WaitEnd {
    pub(crate) fn parts(&self) -> (&'static str, Option<&str>) {
        match self {
            WaitEnd::TaskEnded => ("task_ended", None),
            WaitEnd::TreeEnded => ("tree_ended", None),
            WaitEnd::OutputContains(text, lease) => {
                debug_assert_eq!(lease.bytes(), text.capacity());
                ("output_contains", Some(text))
            }
            WaitEnd::OutputMatches(pattern, lease) => {
                debug_assert_eq!(lease.bytes(), pattern.capacity());
                ("output_matches", Some(pattern))
            }
            WaitEnd::ScreenContains(text) => ("screen_contains", Some(text)),
            WaitEnd::ScreenContainsMatches(pattern) => ("screen_contains_matches", Some(pattern)),
            WaitEnd::ScreenAppears(text) => ("screen_appears", Some(text)),
            WaitEnd::ScreenAppearsMatches(pattern) => ("screen_appears_matches", Some(pattern)),
            WaitEnd::ScreenGone(text) => ("screen_gone", Some(text)),
            WaitEnd::Quiet => ("quiet", None),
            WaitEnd::MaxWait => ("max_wait", None),
        }
    }
}

fn screen_regex_bytes(patterns: &[String]) -> Option<usize> {
    let slots = patterns
        .len()
        .checked_mul(std::mem::size_of::<(String, Regex)>())?;
    let per_engine = REGEX_SIZE_LIMIT.checked_add(REGEX_DFA_SIZE_LIMIT)?;
    patterns.iter().try_fold(slots, |sum, pat| {
        sum.checked_add(pat.len())?.checked_add(per_engine)
    })
}

fn compile_patterns(patterns: &[String]) -> Result<Vec<(String, Regex)>, TaskError> {
    patterns
        .iter()
        .map(|pat| {
            compile_regex(pat)
                .map(|re| (pat.clone(), re))
                .map_err(|error| TaskError::Io(format!("Invalid regex {pat:?}: {error}")))
        })
        .collect()
}

enum ScreenBaseline {
    Start,
    Poll,
}

/// The unread output cursor and the screen observed before waiting or sending input.
pub struct Mark {
    cursor: u64,
    cleaner: Cleaner,
    sticky_encoding: Option<&'static Encoding>,
    rows: Vec<String>,
    baseline: ScreenBaseline,
    return_screen: bool,
    /// A result had shown the root's exit before this call, so the exit is not news to it.
    root_reported: bool,
    memory: Arc<BytePool>,
    _lease: Option<Lease>,
    matcher_lease: Option<Lease>,
    output_regexes: Vec<(String, Regex)>,
    screen_contains_regexes: Vec<(String, Regex)>,
    screen_appears_regexes: Vec<(String, Regex)>,
    _screen_regex_lease: Option<Lease>,
}

impl Mark {
    pub fn for_start(mut self) -> Self {
        self.baseline = ScreenBaseline::Start;
        self
    }
}

pub fn mark(
    task: &Task,
    reader: &Reader,
    state: &ReadState,
    when: Option<&ReturnWhen>,
    return_screen: bool,
    memory: &Arc<BytePool>,
) -> Result<Mark, TaskError> {
    let overload = |what: &str| {
        TaskError::Overload(format!(
            "Server active memory budget ({}) cannot fit {what}; this wait was not started. The task may have run (taskId: {}, logPath: {}). Do not retry start or resend input; poll taskId without input once in-flight transfers complete.",
            memory.limit(),
            reader.handle(&task.id),
            crate::files::path::display_path(&task.log_path)
        ))
    };
    let output_needles = when
        .and_then(|when| when.output_contains.as_deref())
        .unwrap_or_default();
    let output_patterns = when
        .and_then(|when| when.output_matches.as_deref())
        .unwrap_or_default();
    let (matcher_lease, output_regexes) =
        if !output_needles.is_empty() || !output_patterns.is_empty() {
            let lease = Matcher::reserve(output_needles, output_patterns, memory)
                .ok_or_else(|| overload("output matching"))?;
            let regexes = compile_patterns(output_patterns)?;
            (Some(lease), regexes)
        } else {
            (None, Vec::new())
        };
    let contains_patterns = when
        .and_then(|when| when.screen_contains_matches.as_deref())
        .unwrap_or_default();
    let appears_patterns = when
        .and_then(|when| when.screen_appears_matches.as_deref())
        .unwrap_or_default();
    let (screen_regex_lease, screen_contains_regexes, screen_appears_regexes) =
        if !contains_patterns.is_empty() || !appears_patterns.is_empty() {
            let lease = screen_regex_bytes(contains_patterns)
                .and_then(|c| screen_regex_bytes(appears_patterns)?.checked_add(c))
                .and_then(|bytes| memory.try_acquire(bytes))
                .ok_or_else(|| overload("screen regex matching"))?;
            let contains_regexes = compile_patterns(contains_patterns)?;
            let appears_regexes = compile_patterns(appears_patterns)?;
            (Some(lease), contains_regexes, appears_regexes)
        } else {
            (None, Vec::new(), Vec::new())
        };
    let (cursor, cleaner) = (state.cursor, state.cleaner.clone());
    let compares = when.is_some_and(|when| {
        when.screen_appears.is_some()
            || when.screen_appears_matches.is_some()
            || when.screen_gone.is_some()
    });
    let (rows, lease) = if compares {
        let screen = task.screen(memory)?;
        (screen.rows, Some(screen._lease))
    } else {
        // Validate before attaching a reader, resizing or sending input.
        // A screen result or a contains check needs no baseline copy.
        if return_screen
            || when
                .is_some_and(|w| w.screen_contains.is_some() || w.screen_contains_matches.is_some())
        {
            task.check_screen()?;
        }
        (Vec::new(), None)
    };
    Ok(Mark {
        cursor,
        cleaner,
        sticky_encoding: state.detected_encoding,
        rows,
        baseline: ScreenBaseline::Poll,
        return_screen,
        root_reported: reader.is_reported(),
        memory: Arc::clone(memory),
        _lease: lease,
        matcher_lease,
        output_regexes,
        screen_contains_regexes,
        screen_appears_regexes,
        _screen_regex_lease: screen_regex_lease,
    })
}

/// Whether the end of the task's root or tree ends this wait, and how. The root's exit ends a
/// wait that has not seen it, unless the call waits for conditions, the root exited 0, and the
/// task held processes past the exit that can still meet them. Past that, a task that holds
/// processes counts as running until they end.
fn ended(task: &Task, root_reported: bool, conditions: bool) -> Option<WaitEnd> {
    let (code, held_past_exit) = task.root_end()?;
    let waits_past_exit = conditions && code == Some(0) && held_past_exit;
    if !root_reported && !waits_past_exit {
        return Some(WaitEnd::TaskEnded);
    }
    let holds = task.keeps_processes();
    match (holds, held_past_exit) {
        (true, _) => None,
        (false, true) => Some(WaitEnd::TreeEnded),
        (false, false) => Some(WaitEnd::TaskEnded),
    }
}

/// Ends a wait the end of the task or its tree ended. After the tree, the output those
/// processes held open reaches EOF shortly: the wait gives it up to the drain cap, within its
/// deadline when it has one, so the result holds their last output.
async fn finish(
    task: &Task,
    end: WaitEnd,
    deadline: Option<tokio::time::Instant>,
    cancel: &CancellationToken,
) -> Result<WaitEnd, TaskError> {
    if matches!(end, WaitEnd::TreeEnded) {
        let drain_until = tokio::time::Instant::now() + crate::tasks::DRAIN_CAP;
        let until = deadline.map_or(drain_until, |d| d.min(drain_until));
        let mut activity = task.activity();
        while !task.output_closed() {
            tokio::select! {
                biased;
                _ = cancel.cancelled() => return Err(TaskError::Cancelled(CANCELLED.into())),
                _ = tokio::time::sleep_until(until) => break,
                _ = activity.changed() => {}
            }
        }
    }
    Ok(end)
}

/// The screen conditions of a wait, with what they compare against.
struct ScreenWatch<'a> {
    contains: &'a [String],
    contains_matches: Vec<(String, Regex)>,
    appears: &'a [String],
    appears_matches: Vec<(String, Regex)>,
    gone: &'a [String],
    /// A new task can repaint between the first snapshot and the wait loop.
    first: Option<WaitEnd>,
    /// Row counts before poll input. A new task starts with an empty screen.
    before: HashMap<String, usize>,
    /// Per `gone` text: the screen has shown it.
    seen: Vec<bool>,
    _lease: Option<Lease>,
    _regex_lease: Option<Lease>,
}

impl<'a> ScreenWatch<'a> {
    fn new(
        when: &'a ReturnWhen,
        before: Vec<String>,
        baseline: ScreenBaseline,
        contains_matches: Vec<(String, Regex)>,
        appears_matches: Vec<(String, Regex)>,
        lease: Option<Lease>,
        regex_lease: Option<Lease>,
    ) -> Option<Self> {
        if when.screen_condition().is_none() {
            drop(before);
            drop(contains_matches);
            drop(appears_matches);
            drop(lease);
            drop(regex_lease);
            return None;
        }
        let texts = |texts: &'a Option<Vec<String>>| texts.as_deref().unwrap_or_default();
        let gone = texts(&when.screen_gone);
        let mut watch = Self {
            contains: texts(&when.screen_contains),
            contains_matches,
            appears: texts(&when.screen_appears),
            appears_matches,
            gone,
            first: None,
            before: HashMap::new(),
            seen: vec![false; gone.len()],
            _lease: None,
            _regex_lease: regex_lease,
        };
        match baseline {
            ScreenBaseline::Start => {
                watch.first = watch.check(&before);
                drop(before);
            }
            ScreenBaseline::Poll => {
                for row in before {
                    for (text, seen) in gone.iter().zip(&mut watch.seen) {
                        *seen |= row.contains(text.as_str());
                    }
                    *watch.before.entry(row).or_insert(0) += 1;
                }
                watch._lease = lease;
            }
        }
        Some(watch)
    }

    /// The first screen condition `rows` satisfy, in precedence order.
    fn check(&mut self, rows: &[String]) -> Option<WaitEnd> {
        let shows = |text: &str| rows.iter().any(|row| row.contains(text));
        // Every check updates `seen`, so a text that shows only while another condition holds
        // still counts as shown.
        let mut gone = None;
        for (text, seen) in self.gone.iter().zip(&mut self.seen) {
            let shown = shows(text);
            *seen |= shown;
            if *seen && !shown && gone.is_none() {
                gone = Some(text);
            }
        }
        if let Some(text) = self.contains.iter().find(|text| shows(text)) {
            return Some(WaitEnd::ScreenContains(text.clone()));
        }
        if let Some((pat, _)) = self
            .contains_matches
            .iter()
            .find(|(_, re)| rows.iter().any(|row| re.is_match(row.as_str())))
        {
            return Some(WaitEnd::ScreenContainsMatches(pat.clone()));
        }
        // A row is new when the screen shows it more often than before the input, so rows
        // that only moved by scrolling do not count.
        for text in self.appears {
            let mut counts: HashMap<&str, usize> = HashMap::new();
            for row in rows.iter().filter(|row| row.contains(text.as_str())) {
                let count = counts.entry(row).or_insert(0);
                *count += 1;
                if *count > self.before.get(row.as_str()).copied().unwrap_or(0) {
                    return Some(WaitEnd::ScreenAppears(text.clone()));
                }
            }
        }
        for (pat, re) in &self.appears_matches {
            let mut counts: HashMap<&str, usize> = HashMap::new();
            for row in rows.iter().filter(|row| re.is_match(row.as_str())) {
                let count = counts.entry(row).or_insert(0);
                *count += 1;
                if *count > self.before.get(row.as_str()).copied().unwrap_or(0) {
                    return Some(WaitEnd::ScreenAppearsMatches(pat.clone()));
                }
            }
        }
        gone.map(|text| WaitEnd::ScreenGone(text.clone()))
    }
}

async fn scan_output(
    task: &Arc<Task>,
    state: &mut Option<(Matcher, ScanCursor)>,
    deadline: Option<tokio::time::Instant>,
    cancel: &CancellationToken,
) -> Result<Option<WaitEnd>, TaskError> {
    if past_deadline(deadline) {
        return Ok(None);
    }
    let Some((mut matcher, mut cursor)) = state.take() else {
        return Ok(None);
    };
    let reader = Arc::clone(task);
    let worker_cancel = cancel.child_token();
    let _stop_scan = worker_cancel.clone().drop_guard();
    let mut scan = tokio::task::spawn_blocking(move || {
        let found = reader.scan(&mut matcher, &mut cursor, &worker_cancel);
        (matcher, cursor, found, past_deadline(deadline))
    });
    let (matcher, cursor, found, late) = tokio::select! {
        biased;
        _ = cancel.cancelled() => {
            scan.abort();
            return Err(TaskError::Cancelled(CANCELLED.into()));
        }
        result = &mut scan => result,
        _ = async { tokio::time::sleep_until(deadline.unwrap()).await }, if deadline.is_some() => {
            scan.abort();
            return Ok(None);
        }
    }
    .map_err(|error| format!("Internal failure while reading output: {error}."))?;
    if late {
        return Ok(None);
    }
    let found = found.map_err(|error| format!("Cannot read the task log: {error}."))?;
    let Some(hit) = found else {
        *state = Some((matcher, cursor));
        return Ok(None);
    };
    let (text, lease) = matcher.into_match(hit);
    Ok(Some(match hit {
        MatchHit::Literal(_) => WaitEnd::OutputContains(text, lease),
        MatchHit::Regex(_) => WaitEnd::OutputMatches(text, lease),
    }))
}

fn past_deadline(deadline: Option<tokio::time::Instant>) -> bool {
    deadline.is_some_and(|at| tokio::time::Instant::now() >= at)
}

fn quiet_status(
    task: &Task,
    quiet: Option<Duration>,
    started: Instant,
    deadline: Option<Instant>,
) -> (Option<WaitEnd>, Option<tokio::time::Instant>) {
    let Some(quiet) = quiet else {
        return (None, None);
    };
    let now = Instant::now();
    let (last, sync_pending) = task.last_output();
    if sync_pending {
        return (None, None);
    }
    let at = last.map_or(started, |last| last.max(started)) + quiet;
    let bound = deadline.map_or(now, |d| now.min(d));
    (
        (at <= bound).then_some(WaitEnd::Quiet),
        Some(tokio::time::Instant::from_std(at)),
    )
}

fn progress_message(
    id: &str,
    elapsed: Duration,
    duration: Option<Duration>,
    pool: &Arc<BytePool>,
    control: &Arc<BytePool>,
) -> Option<Progress> {
    use std::fmt::Write;
    // Both second counts fit in 20 decimal digits each.
    let capacity = id.len().checked_add(64)?;
    let lease = pool
        .try_acquire(capacity)
        .or_else(|| control.try_acquire(capacity))?;
    let seconds = elapsed.as_secs_f64();
    let mut message = String::with_capacity(capacity);
    write!(message, "{id} running, waited {seconds:.0}s").ok()?;
    if let Some(duration) = duration {
        write!(message, " of {}s", duration.as_secs()).ok()?;
    }
    Some((seconds, message, lease))
}

pub(crate) struct Output {
    pub explicit_encoding: Option<&'static Encoding>,
    pub keep_nul: bool,
}

/// Waits until the task ends, `wait_duration` elapses (when `Some`), a `when` condition holds,
/// or the call is cancelled, sending progress. Output matching uses the caller's cleaning
/// policy and falls back to the reader's sticky encoding when no encoding is specified.
pub async fn wait(
    task: &Arc<Task>,
    wait_duration: Option<Duration>,
    when: Option<&ReturnWhen>,
    mark: Mark,
    output: Output,
    cancel: &CancellationToken,
    progress: Option<ProgressSink<'_>>,
) -> Result<WaitEnd, TaskError> {
    let started = Instant::now();
    let deadline = wait_duration.and_then(|d| tokio::time::Instant::now().checked_add(d));
    let immediate = wait_duration == Some(Duration::ZERO);
    // Zero still checks the current conditions once.
    let condition_deadline = deadline.filter(|_| !immediate);
    let last_quiet = wait_duration.and_then(|d| started.checked_add(d));
    // The caller's forwarder sends the latest message; the loop only replaces it.
    let mut ticks =
        tokio::time::interval_at(tokio::time::Instant::now() + PROGRESS_EVERY, PROGRESS_EVERY);
    ticks.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let mut done = task.done();
    let mut tree_done = task.tree_done();
    let mut activity = task.activity();
    let (root_reported, conditions) = (mark.root_reported, when.is_some());
    let output_texts = when
        .and_then(|when| when.output_contains.as_deref())
        .unwrap_or_default();
    let mut scan_state = mark.matcher_lease.map(|lease| {
        let cursor = ScanCursor::new(
            mark.cursor,
            mark.cleaner.clone(),
            output.explicit_encoding,
            mark.sticky_encoding,
        );
        let matcher = Matcher::new(
            output_texts,
            mark.output_regexes,
            cursor.active(),
            mark.cleaner,
            if task.is_script() {
                MatchMode::Verbatim
            } else {
                MatchMode::Clean {
                    keep_nul: output.keep_nul,
                }
            },
            lease,
        );
        (matcher, cursor)
    });
    let mut screen = when.and_then(|when| {
        ScreenWatch::new(
            when,
            mark.rows,
            mark.baseline,
            mark.screen_contains_regexes,
            mark.screen_appears_regexes,
            mark._lease,
            mark._screen_regex_lease,
        )
    });
    let quiet = when
        .and_then(|when| when.quiet_ms)
        .map(Duration::from_millis);
    loop {
        done.borrow_and_update();
        tree_done.borrow_and_update();
        if let Some(end) = ended(task, root_reported, conditions) {
            return finish(task, end, deadline, cancel).await;
        }
        // A program can wait indefinitely for a screen without a screen
        // condition. A concurrent resize failure wakes us via activity.
        if mark.return_screen && screen.is_none() {
            task.check_screen()?;
        }
        // Check in reverse precedence so the log scan includes what the screen showed.
        let (quiet_met, quiet_until) = quiet_status(task, quiet, started, last_quiet);
        let screen_met = match screen.as_mut() {
            Some(screen) if !past_deadline(condition_deadline) => {
                if let Some(first) = screen.first.take() {
                    Some(first)
                } else {
                    let rows = task.screen(&mark.memory);
                    if past_deadline(condition_deadline) {
                        None
                    } else {
                        screen.check(&rows?.rows)
                    }
                }
            }
            _ => None,
        };
        let output_met = scan_output(task, &mut scan_state, condition_deadline, cancel).await?;
        let expired = past_deadline(condition_deadline);
        let met = output_met.or(screen_met).or(quiet_met);
        let met = if met.is_none() && expired {
            // Quiet can mature while the scan runs. Its timestamp still has to fit the wait.
            quiet_status(task, quiet, started, last_quiet).0
        } else {
            met
        };
        // A task that ended while the conditions were checked takes precedence.
        if let Some(met) = met.or((expired || immediate).then_some(WaitEnd::MaxWait)) {
            return match ended(task, root_reported, conditions) {
                Some(end) => finish(task, end, deadline, cancel).await,
                None => Ok(met),
            };
        }
        tokio::select! {
            biased;
            _ = cancel.cancelled() => return Err(TaskError::Cancelled(CANCELLED.into())),
            _ = done.changed() => {}
            _ = tree_done.changed() => {}
            _ = async { tokio::time::sleep_until(deadline.unwrap()).await }, if deadline.is_some() => {}
            _ = ticks.tick(), if progress.is_some() => {
                if let Some((sender, control)) = progress
                    && let Some(update) = progress_message(
                        &task.id, started.elapsed(), wait_duration, &mark.memory, control,
                    )
                {
                    sender.send_replace(Some(update));
                }
            }
            _ = activity.changed() => {}
            _ = async { tokio::time::sleep_until(quiet_until.unwrap()).await }, if quiet_until.is_some() => {}
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::codemode::{ScriptSpawnArgs, spawn_script};
    use crate::env::LaunchContext;
    use crate::service::Service;
    use crate::tasks::session::Session;
    use crate::tasks::state::ReadState;
    use crate::tasks::{Limits, Tasks};

    const SCRIPT_OUTPUT: Output = Output {
        explicit_encoding: Some(encoding_rs::UTF_8),
        keep_nul: false,
    };

    #[tokio::test]
    async fn mark_admits_the_matcher_peak_without_advancing_the_reader() {
        let tasks = Tasks::new(Limits::OFF).unwrap();
        let launch = Arc::new(LaunchContext::current().unwrap());
        let session = Session::new(
            "match-budget".into(),
            "match-budget".into(),
            Arc::clone(&launch),
        );
        let ((task, _, reader), _) = spawn_script(
            &tasks,
            ScriptSpawnArgs {
                code: "await sleep(60000);".into(),
                language: crate::codemode::control::Language::Js,
                session_id: None,
                launch: Arc::clone(&launch),
                kill_after_ms: None,
                transfer: false,
                call_id: None,
                service: Arc::new(Service::new(Arc::clone(&tasks), false)),
                input_owner: Default::default(),
            },
            &session,
            "r001".into(),
        )
        .unwrap();
        let state = ReadState::default();
        let when: ReturnWhen = serde_json::from_value(serde_json::json!({
            "outputContains": ["accepted"]
        }))
        .unwrap();
        let admitted = mark(&task, &reader, &state, Some(&when), false, launch.memory()).unwrap();
        let needed = admitted.matcher_lease.as_ref().unwrap().bytes();
        drop(admitted);
        for limit in [needed - 1, needed, needed + 1] {
            let memory = BytePool::new(limit);
            let result = mark(&task, &reader, &state, Some(&when), false, &memory);
            assert_eq!(result.is_ok(), limit >= needed);
            assert_eq!(state.cursor, 0);
            if let Err(error) = &result {
                let TaskError::Overload(message) = error else {
                    panic!("matcher capacity must be Overload: {error}");
                };
                assert!(message.starts_with("Server active memory budget ("));
                assert!(message.contains(&reader.handle(&task.id)));
                assert!(message.contains(&crate::files::path::display_path(&task.log_path)));
                assert!(message.contains("Do not retry start or resend input"));
            } else {
                assert_eq!(memory.used(), needed);
            }
            drop(result);
            assert_eq!(
                memory.used(),
                0,
                "a mark dropped before wait releases admission"
            );
        }
        task.kill().unwrap();
        tasks.shutdown();
    }

    #[test]
    fn matched_text_keeps_its_owner_and_wire_shape() {
        let needles = ["ready 世界".to_owned()];
        let memory = BytePool::new(2 << 20);
        let mut matcher = Matcher::new(
            &needles,
            Vec::new(),
            encoding_rs::UTF_8,
            Cleaner::default(),
            MatchMode::Verbatim,
            Matcher::reserve(&needles, &[], &memory).unwrap(),
        );
        assert_eq!(
            matcher.push("ready 世界".as_bytes()),
            Some(MatchHit::Literal(0))
        );
        let (text, lease) = matcher.into_match(MatchHit::Literal(0));
        let retained = text.capacity();
        let ended = WaitEnd::OutputContains(text, lease);
        assert_eq!(memory.used(), retained);
        assert_eq!(ended.parts(), ("output_contains", Some("ready 世界")));
        drop(ended);
        assert_eq!(memory.used(), 0);
    }

    fn check_first_screen(when: ReturnWhen, expected: (&str, Option<&str>)) {
        let rows = vec!["READY".to_owned(), "Busy".to_owned()];
        let contains_patterns = when.screen_contains_matches.as_deref().unwrap_or_default();
        let patterns = when.screen_appears_matches.as_deref().unwrap_or_default();
        let watch = |baseline| {
            ScreenWatch::new(
                &when,
                rows.clone(),
                baseline,
                compile_patterns(contains_patterns).unwrap(),
                compile_patterns(patterns).unwrap(),
                None,
                None,
            )
            .unwrap()
        };
        // Capture has already replaced READY when the wait checks the live screen.
        let mut changed = watch(ScreenBaseline::Start);
        let busy = ["Busy".to_owned()];
        assert_eq!(changed.first.take().unwrap().parts(), expected);
        assert!(changed.first.is_none());
        assert!(changed.check(&busy).is_none());
        let mut unchanged = watch(ScreenBaseline::Poll);
        assert!(unchanged.first.is_none());
        assert!(unchanged.check(&busy).is_none());
        let mut start = watch(ScreenBaseline::Start);
        assert_eq!(start.check(&rows).unwrap().parts(), expected);
        assert_eq!(
            watch(ScreenBaseline::Start).check(&[]).unwrap().parts(),
            ("screen_gone", Some("Busy"))
        );
        let mut poll = watch(ScreenBaseline::Poll);
        assert!(poll.check(&rows).is_none());
        assert_eq!(
            poll.check(&["READY".into(), "READY".into()])
                .unwrap()
                .parts(),
            expected
        );
    }

    #[test]
    fn start_counts_a_literal_row_captured_before_the_wait() {
        check_first_screen(
            serde_json::from_value(serde_json::json!({
                "screenAppears": ["READY"], "screenGone": ["Busy"]
            }))
            .unwrap(),
            ("screen_appears", Some("READY")),
        );
    }

    #[test]
    fn start_counts_a_regex_row_captured_before_the_wait() {
        check_first_screen(
            serde_json::from_value(serde_json::json!({
                "screenAppearsMatches": ["^READY$"], "screenGone": ["Busy"]
            }))
            .unwrap(),
            ("screen_appears_matches", Some("^READY$")),
        );
    }

    #[test]
    fn start_releases_the_first_screen_before_the_next_snapshot() {
        let memory = BytePool::new(64);
        let when = serde_json::from_value(serde_json::json!({
            "screenGone": ["Busy"]
        }))
        .unwrap();
        let mut watch = ScreenWatch::new(
            &when,
            vec!["Busy".into()],
            ScreenBaseline::Start,
            Vec::new(),
            Vec::new(),
            Some(memory.try_acquire(64).unwrap()),
            None,
        )
        .unwrap();
        let _next = memory.try_acquire(64).expect("one snapshot at a time");
        assert_eq!(
            watch.check(&[]).unwrap().parts(),
            ("screen_gone", Some("Busy"))
        );
    }

    #[test]
    fn screen_watch_keeps_the_snapshot_lease_with_its_rows() {
        let memory = BytePool::new(64);
        let lease = memory.try_acquire(64).unwrap();
        let when = serde_json::from_value(serde_json::json!({
            "screenAppears": ["ready"]
        }))
        .unwrap();
        let mut watch = ScreenWatch::new(
            &when,
            vec!["ready".into(), "ready".into()],
            ScreenBaseline::Poll,
            Vec::new(),
            Vec::new(),
            Some(lease),
            None,
        )
        .unwrap();
        assert_eq!(memory.used(), 64);
        assert!(watch.check(&["ready".into()]).is_none());
        assert!(matches!(
            watch.check(&["ready".into(), "ready".into(), "ready".into()]),
            Some(WaitEnd::ScreenAppears(text)) if text == "ready"
        ));
        assert_eq!(memory.used(), 64);
        drop(watch);
        assert_eq!(memory.used(), 0);
    }

    #[test]
    fn return_when_validates_regex_limits_and_screen_classification() {
        // Unicode \w prompt pattern fits well within REGEX_SIZE_LIMIT (512 KiB).
        let ok: ReturnWhen = serde_json::from_value(serde_json::json!({
            "outputMatches": [r"^\w+@\w+[:~].*[$#] "]
        }))
        .unwrap();
        assert!(ok.validate().is_ok());
        assert_eq!(ok.screen_condition(), None);

        let screen_contains_ok: ReturnWhen = serde_json::from_value(serde_json::json!({
            "screenContainsMatches": [r"Worked for \d+s"]
        }))
        .unwrap();
        assert!(screen_contains_ok.validate().is_ok());
        assert_eq!(
            screen_contains_ok.screen_condition(),
            Some("screenContainsMatches")
        );

        let screen_ok: ReturnWhen = serde_json::from_value(serde_json::json!({
            "screenAppearsMatches": [r"Worked for \d+s"]
        }))
        .unwrap();
        assert!(screen_ok.validate().is_ok());
        assert_eq!(screen_ok.screen_condition(), Some("screenAppearsMatches"));

        // Invalid syntax, lookaround, backreference, oversized NFA, line break, empty.
        for bad in [
            serde_json::json!({}),
            serde_json::json!({"outputMatches": []}),
            serde_json::json!({"outputMatches": [""]}),
            serde_json::json!({"outputMatches": ["a\nb"]}),
            serde_json::json!({"outputMatches": ["["]}),
            serde_json::json!({"outputMatches": ["(?!foo)"]}),
            serde_json::json!({"outputMatches": [r"(a)\1"]}),
            serde_json::json!({"outputMatches": [r"\w{100}"]}),
            serde_json::json!({"screenContainsMatches": []}),
            serde_json::json!({"screenContainsMatches": [""]}),
            serde_json::json!({"screenContainsMatches": ["a\nb"]}),
            serde_json::json!({"screenContainsMatches": ["a\rb"]}),
            serde_json::json!({"screenContainsMatches": ["["]}),
            serde_json::json!({"screenContainsMatches": ["(?!bar)"]}),
            serde_json::json!({"screenContainsMatches": [r"(a)\1"]}),
            serde_json::json!({"screenContainsMatches": [r"\w{100}"]}),
            serde_json::json!({"screenContainsMatches": vec!["x"; 17]}),
            serde_json::json!({"screenAppearsMatches": ["(?!bar)"]}),
        ] {
            let rw: ReturnWhen = serde_json::from_value(bad.clone()).unwrap();
            assert!(
                rw.validate().is_err(),
                "expected validation failure for {bad}"
            );
        }
        let over_bytes: ReturnWhen = serde_json::from_value(serde_json::json!({
            "screenContainsMatches": ["x".repeat(MAX_TEXT_BYTES + 1)]
        }))
        .unwrap();
        assert!(over_bytes.validate().is_err());
        let empty_err = serde_json::from_value::<ReturnWhen>(serde_json::json!({}))
            .unwrap()
            .validate()
            .unwrap_err();
        assert_eq!(
            empty_err,
            "returnWhen needs outputContains, outputMatches, screenContains, screenContainsMatches, screenAppears, screenAppearsMatches, screenGone, or quietMs."
        );
    }

    #[test]
    fn screen_watch_appears_matches_ignores_scrolled_rows_and_honors_precedence() {
        let memory = BytePool::new(2 << 20);
        let pat = r"Worked for \d+s".to_owned();
        let regex_lease = memory
            .try_acquire(screen_regex_bytes(std::slice::from_ref(&pat)).unwrap())
            .unwrap();
        let when: ReturnWhen = serde_json::from_value(serde_json::json!({
            "screenAppears": ["DONE_LIT"],
            "screenAppearsMatches": [pat],
            "screenGone": ["Busy"]
        }))
        .unwrap();
        let compiled = compile_patterns(&[r"Worked for \d+s".to_owned()]).unwrap();
        let mut watch = ScreenWatch::new(
            &when,
            vec!["Worked for 3s".into(), "Busy".into()],
            ScreenBaseline::Poll,
            Vec::new(),
            compiled,
            None,
            Some(regex_lease),
        )
        .unwrap();
        // Scrolled pre-input row at same count does not trigger.
        assert!(
            watch
                .check(&["header".into(), "Worked for 3s".into(), "Busy".into()])
                .is_none()
        );
        // New dynamic row triggers ScreenAppearsMatches (beating ScreenGone when both hold).
        let hit = watch.check(&["Worked for 3s".into(), "Worked for 12s".into()]);
        assert!(matches!(
            hit,
            Some(WaitEnd::ScreenAppearsMatches(ref p)) if p == r"Worked for \d+s"
        ));
        assert_eq!(
            hit.unwrap().parts(),
            ("screen_appears_matches", Some(r"Worked for \d+s"))
        );
        // ScreenAppears beats ScreenAppearsMatches when both hold.
        let hit2 = watch.check(&[
            "Worked for 3s".into(),
            "Worked for 12s".into(),
            "DONE_LIT".into(),
        ]);
        assert!(matches!(hit2, Some(WaitEnd::ScreenAppears(ref t)) if t == "DONE_LIT"));
        drop(watch);
        assert_eq!(memory.used(), 0);
    }

    #[test]
    fn screen_watch_contains_matches_precedence_and_gone_seen_tracking() {
        let when: ReturnWhen = serde_json::from_value(serde_json::json!({
            "screenContains": ["CONTAINS_LIT"],
            "screenContainsMatches": [r"Worked for \d+s"],
            "screenAppears": ["APPEARS_LIT"],
            "screenAppearsMatches": [r"Step \d+"],
            "screenGone": ["Busy"]
        }))
        .unwrap();
        let mut watch = ScreenWatch::new(
            &when,
            vec!["Worked for 3s".into()],
            ScreenBaseline::Poll,
            compile_patterns(&[r"Worked for \d+s".to_owned()]).unwrap(),
            compile_patterns(&[r"Step \d+".to_owned()]).unwrap(),
            None,
            None,
        )
        .unwrap();
        // screenContainsMatches beats screenAppears, screenAppearsMatches, and screenGone,
        // while still updating screenGone's `seen` flag for Busy.
        let hit = watch.check(&[
            "Busy".into(),
            "Worked for 3s".into(),
            "APPEARS_LIT".into(),
            "Step 1".into(),
        ]);
        assert_eq!(
            hit.unwrap().parts(),
            ("screen_contains_matches", Some(r"Worked for \d+s"))
        );
        // screenContains beats screenContainsMatches when both match.
        let hit_lit = watch.check(&["CONTAINS_LIT".into(), "Worked for 3s".into()]);
        assert_eq!(
            hit_lit.unwrap().parts(),
            ("screen_contains", Some("CONTAINS_LIT"))
        );
        // Once matching rows disappear, Busy was recorded as seen so screenGone fires.
        let hit_gone = watch.check(&["Idle".into()]);
        assert_eq!(hit_gone.unwrap().parts(), ("screen_gone", Some("Busy")));
    }

    #[tokio::test]
    async fn mark_admits_regex_output_and_screen_budgets_at_exact_boundaries() {
        let tasks = Tasks::new(Limits::OFF).unwrap();
        let launch = Arc::new(LaunchContext::current().unwrap());
        let session = Session::new(
            "regex-budget".into(),
            "regex-budget".into(),
            Arc::clone(&launch),
        );
        let ((task, _, reader), _) = spawn_script(
            &tasks,
            ScriptSpawnArgs {
                code: "await sleep(60000);".into(),
                language: crate::codemode::control::Language::Js,
                session_id: None,
                launch: Arc::clone(&launch),
                kill_after_ms: None,
                transfer: false,
                call_id: None,
                service: Arc::new(Service::new(Arc::clone(&tasks), false)),
                input_owner: Default::default(),
            },
            &session,
            "r001".into(),
        )
        .unwrap();
        let state = ReadState::default();

        // 1. outputMatches BytePool boundary (needed - 1, needed, needed + 1)
        let when_out: ReturnWhen = serde_json::from_value(serde_json::json!({
            "outputMatches": [r"^__DONE__$"]
        }))
        .unwrap();
        let admitted = mark(
            &task,
            &reader,
            &state,
            Some(&when_out),
            false,
            launch.memory(),
        )
        .unwrap();
        let needed_out = admitted.matcher_lease.as_ref().unwrap().bytes();
        drop(admitted);
        for limit in [needed_out - 1, needed_out, needed_out + 1] {
            let memory = BytePool::new(limit);
            let result = mark(&task, &reader, &state, Some(&when_out), false, &memory);
            assert_eq!(result.is_ok(), limit >= needed_out);
            if let Err(error) = &result {
                let TaskError::Overload(message) = error else {
                    panic!("expected Overload, got: {error}");
                };
                assert!(message.contains(&reader.handle(&task.id)));
                assert!(message.contains(&crate::files::path::display_path(&task.log_path)));
            } else {
                assert_eq!(memory.used(), needed_out);
            }
            drop(result);
            assert_eq!(memory.used(), 0);
        }

        // 2. screenAppearsMatches BytePool boundary (needed - 1, needed, needed + 1)
        let pat = r"Worked for \d+s".to_owned();
        let needed_screen_re = screen_regex_bytes(std::slice::from_ref(&pat)).unwrap();
        let when_screen: ReturnWhen = serde_json::from_value(serde_json::json!({
            "screenAppearsMatches": [pat]
        }))
        .unwrap();
        for limit in [needed_screen_re - 1, needed_screen_re, needed_screen_re + 1] {
            let memory = BytePool::new(limit);
            let err = mark(&task, &reader, &state, Some(&when_screen), false, &memory)
                .err()
                .expect("non-PTY script task cannot snapshot a screen");
            if limit < needed_screen_re {
                let TaskError::Overload(message) = err else {
                    panic!("expected Overload below screen regex budget, got: {err}");
                };
                assert!(message.contains(&reader.handle(&task.id)));
                assert!(message.contains(&crate::files::path::display_path(&task.log_path)));
            } else {
                assert!(
                    !matches!(err, TaskError::Overload(_)),
                    "screen regex budget {limit} >= {needed_screen_re} must be admitted: {err}"
                );
            }
            assert_eq!(
                memory.used(),
                0,
                "failed mark must release screen regex lease"
            );
        }

        // 3. Combined screenContainsMatches + screenAppearsMatches BytePool boundary
        let pat_contains = r"Ready \d+".to_owned();
        let pat_appears = r"Worked for \d+s".to_owned();
        let needed_combined = screen_regex_bytes(std::slice::from_ref(&pat_contains))
            .unwrap()
            .checked_add(screen_regex_bytes(std::slice::from_ref(&pat_appears)).unwrap())
            .unwrap();
        let when_combined: ReturnWhen = serde_json::from_value(serde_json::json!({
            "screenContainsMatches": [pat_contains],
            "screenAppearsMatches": [pat_appears]
        }))
        .unwrap();
        for limit in [needed_combined - 1, needed_combined, needed_combined + 1] {
            let memory = BytePool::new(limit);
            let err = mark(&task, &reader, &state, Some(&when_combined), false, &memory)
                .err()
                .expect("non-PTY script task cannot snapshot a screen");
            if limit < needed_combined {
                let TaskError::Overload(message) = err else {
                    panic!("expected Overload below combined screen regex budget, got: {err}");
                };
                assert!(message.contains(&reader.handle(&task.id)));
                assert!(message.contains(&crate::files::path::display_path(&task.log_path)));
            } else {
                assert!(
                    !matches!(err, TaskError::Overload(_)),
                    "combined screen regex budget {limit} >= {needed_combined} must be admitted: {err}"
                );
            }
            assert_eq!(
                memory.used(),
                0,
                "failed mark must release combined screen regex lease"
            );
        }

        task.kill().unwrap();
        tasks.shutdown();
    }

    #[tokio::test]
    async fn screen_contains_matches_wait_zero_and_unknown_size_rejection() {
        let tasks = Tasks::new(Limits::OFF).unwrap();
        let launch = Arc::new(LaunchContext::current().unwrap());
        let session = Session::new(
            "screen-contains-re".into(),
            "screen-contains-re".into(),
            Arc::clone(&launch),
        );
        let (task, _entry, reader) = tasks.test_pty_task(&session, b"Worked for 42s\r\n");
        let when: ReturnWhen = serde_json::from_value(serde_json::json!({
            "screenContainsMatches": [r"Worked for \d+s"]
        }))
        .unwrap();
        let m_zero = mark(
            &task,
            &reader,
            &ReadState::default(),
            Some(&when),
            false,
            launch.memory(),
        )
        .unwrap();
        let end_zero = wait(
            &task,
            Some(Duration::ZERO),
            Some(&when),
            m_zero,
            SCRIPT_OUTPUT,
            &CancellationToken::new(),
            None,
        )
        .await
        .unwrap();
        assert_eq!(
            end_zero.parts(),
            ("screen_contains_matches", Some(r"Worked for \d+s"))
        );

        let clipped = std::io::Error::other("clipped");
        assert!(
            task.settle_resize(90, 25, Err(clipped), || unreachable!())
                .is_err()
        );
        let err = mark(
            &task,
            &reader,
            &ReadState::default(),
            Some(&when),
            false,
            launch.memory(),
        )
        .err()
        .expect("unknown PTY size must reject screenContainsMatches");
        assert!(err.to_string().contains("size is unknown"), "{err}");

        tasks.shutdown();
    }

    #[test]
    fn progress_reserves_the_message_before_formatting_or_skips_the_tick() {
        let main = BytePool::new(0);
        let control = BytePool::new(68);
        let (_, message, lease) =
            progress_message("task", Duration::MAX, Some(Duration::MAX), &main, &control).unwrap();
        assert_eq!(message.capacity(), lease.bytes());
        assert!(message.ends_with(" of 18446744073709551615s"));
        assert!(progress_message("task", Duration::ZERO, None, &main, &control).is_none());
        drop((message, lease));
        let update = progress_message("task", Duration::ZERO, None, &main, &control).unwrap();
        assert_eq!(update.1, "task running, waited 0s");
        drop(update);
        assert_eq!(control.used(), 0);
    }

    #[test]
    fn due_progress_precedes_the_next_output_scan() {
        use crate::tasks::ScriptPublishArgs;
        use crate::tasks::script::ScriptControl;
        use std::io::Write;

        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .max_blocking_threads(1)
            .build()
            .unwrap();
        runtime.block_on(async {
            let tasks = Tasks::new(Limits::OFF).unwrap();
            let launch = Arc::new(LaunchContext::current().unwrap());
            let session = Session::new("s".into(), "s".into(), Arc::clone(&launch));
            let (tx, rx) = std::sync::mpsc::sync_channel(1);
            let (task, _, reader) = tasks
                .publish_script(
                    tasks.reserve_script_slot().unwrap(),
                    ScriptPublishArgs {
                        command: "[codemode] progress".into(),
                        kill_after_ms: None,
                        call_id: None,
                        script: Arc::new(ScriptControl::new(std::thread::current())),
                        key: "r001".into(),
                    },
                    &session,
                    tx,
                    (),
                )
                .unwrap();
            let (mut io, ()) = rx.recv().unwrap();
            let when = serde_json::from_value(serde_json::json!({
                "outputContains": ["ready"]
            }))
            .unwrap();
            let mark = mark(
                &task,
                &reader,
                &ReadState::default(),
                Some(&when),
                false,
                launch.memory(),
            )
            .unwrap();
            let (progress, latest) = watch::channel(None);
            let cancel = CancellationToken::new();
            let mut pending = std::pin::pin!(wait(
                &task,
                Some(PROGRESS_EVERY * 4),
                Some(&when),
                mark,
                SCRIPT_OUTPUT,
                &cancel,
                Some((&progress, launch.control_memory())),
            ));
            let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
            assert!(pending.as_mut().poll(&mut cx).is_pending());
            // The only worker finishes the empty scan before we queue the next output.
            tokio::task::spawn_blocking(|| ()).await.unwrap();
            let mut activity = task.activity();
            writeln!(io.writer, "ready").unwrap();
            tokio::time::timeout(Duration::from_secs(5), activity.changed())
                .await
                .unwrap()
                .unwrap();
            tokio::time::pause();
            tokio::time::advance(PROGRESS_EVERY * 3).await;
            tokio::time::resume();
            assert_eq!(
                pending.await.unwrap().parts(),
                ("output_contains", Some("ready"))
            );
            assert!(latest.has_changed().unwrap());
            drop(io.writer);
            tasks.finish_script(&task, Some(0), io.captured);
            tasks.shutdown();
        });
    }

    #[test]
    fn queued_log_scan_stops_at_deadline_or_cancellation() {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .max_blocking_threads(1)
            .build()
            .unwrap();
        runtime.block_on(async {
            let tasks = Tasks::new(Limits::OFF).unwrap();
            let launch = Arc::new(LaunchContext::current().unwrap());
            let session = Session::new("s".into(), "s".into(), Arc::clone(&launch));
            let ((task, _, reader), _) = spawn_script(
                &tasks,
                ScriptSpawnArgs {
                        code: "text('ready'); await sleep(60000);".into(),
                        language: crate::codemode::control::Language::Js,
                        session_id: None,
                        launch,
                        kill_after_ms: None,
                        transfer: false,
                        call_id: None,
                        service: Arc::new(Service::new(Arc::clone(&tasks), false)),
                        input_owner: Default::default(),
                    },
                    &session,
                    "r001".into(),
                )
                .unwrap();

            let mut activity = task.activity();
            while task.last_output().0.is_none() {
                activity.changed().await.unwrap();
            }

            // Keep the only blocking worker occupied until the wait has returned.
            let (release, held) = std::sync::mpsc::channel::<()>();
            let (started, busy) = tokio::sync::oneshot::channel();
            let worker = tokio::task::spawn_blocking(move || {
                started.send(()).unwrap();
                let _ = held.recv();
            });
            busy.await.unwrap();
            tokio::time::pause();
            let when = serde_json::from_value(serde_json::json!({
                "outputContains": ["ready"]
            }))
            .unwrap();
            let mark = || {
                mark(
                    &task,
                    &reader,
                    &ReadState::default(),
                    Some(&when),
                    false,
                    crate::lease::process_pool(),
                )
                .unwrap()
            };
            let cancel = CancellationToken::new();
            let waker = std::task::Waker::noop();
            let mut expired = std::pin::pin!(wait(
                &task,
                Some(Duration::from_millis(10)),
                Some(&when),
                mark(),
                SCRIPT_OUTPUT,
                &cancel,
                None
            ));
            assert!(expired.as_mut().poll(&mut std::task::Context::from_waker(waker)).is_pending());
            tokio::time::advance(Duration::from_millis(20)).await;
            tokio::time::resume();
            let end = tokio::time::timeout(Duration::from_secs(1), expired.as_mut())
                .await
                .unwrap()
                .unwrap();
            assert!(matches!(end, WaitEnd::MaxWait));
            assert!(!cancel.is_cancelled());
            assert!(task.root_end().is_none());

            let mut scan = std::pin::pin!(wait(
                &task,
                None,
                Some(&when),
                mark(),
                SCRIPT_OUTPUT,
                &cancel,
                None
            ));
            let mut drain = std::pin::pin!(finish(&task, WaitEnd::TreeEnded, None, &cancel));
            let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
            assert!(scan.as_mut().poll(&mut cx).is_pending());
            assert!(drain.as_mut().poll(&mut cx).is_pending());
            cancel.cancel();
            for result in [scan.as_mut().poll(&mut cx), drain.as_mut().poll(&mut cx)] {
                assert!(
                    matches!(result, std::task::Poll::Ready(Err(TaskError::Cancelled(message))) if message == CANCELLED)
                );
            }
            drop(release);
            worker.await.unwrap();
            let end = wait(
                &task,
                Some(Duration::ZERO),
                Some(&when),
                mark(),
                SCRIPT_OUTPUT,
                &CancellationToken::new(),
                None,
            )
            .await
            .unwrap();
            assert_eq!(end.parts(), ("output_contains", Some("ready")));
            task.kill().unwrap();
            tasks.shutdown();
        });
    }

    #[tokio::test]
    async fn unbounded_and_overflow_waits_resolve_on_task_exit_or_cancellation() {
        let tasks = Tasks::new(Limits::OFF).unwrap();
        let service = Arc::new(Service::new(Arc::clone(&tasks), false));
        let launch = Arc::new(LaunchContext::current().unwrap());
        let session = Session::new("s".into(), "s".into(), Arc::clone(&launch));

        let ((task, _entry, reader), _) = spawn_script(
            &tasks,
            ScriptSpawnArgs {
                code: "text('done');".into(),
                language: crate::codemode::control::Language::Js,
                session_id: None,
                launch: Arc::clone(&launch),
                kill_after_ms: None,
                transfer: false,
                call_id: None,
                service: Arc::clone(&service),
                input_owner: Default::default(),
            },
            &session,
            "r001".into(),
        )
        .unwrap();
        let m = mark(
            &task,
            &reader,
            &ReadState::default(),
            None,
            false,
            crate::lease::process_pool(),
        )
        .unwrap();
        let cancel = CancellationToken::new();
        let end = wait(&task, None, None, m, SCRIPT_OUTPUT, &cancel, None)
            .await
            .unwrap();
        assert!(matches!(end, WaitEnd::TaskEnded));

        let ((task2, _entry2, reader2), _) = spawn_script(
            &tasks,
            ScriptSpawnArgs {
                code: "while (true) {}".into(),
                language: crate::codemode::control::Language::Js,
                session_id: None,
                launch,
                kill_after_ms: None,
                transfer: false,
                call_id: None,
                service,
                input_owner: Default::default(),
            },
            &session,
            "r002".into(),
        )
        .unwrap();
        let m2 = mark(
            &task2,
            &reader2,
            &ReadState::default(),
            None,
            false,
            crate::lease::process_pool(),
        )
        .unwrap();
        let cancel2 = CancellationToken::new();
        let trigger = cancel2.clone();
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(80)).await;
            trigger.cancel();
        });
        let err = wait(
            &task2,
            Some(Duration::MAX),
            None,
            m2,
            SCRIPT_OUTPUT,
            &cancel2,
            None,
        )
        .await
        .unwrap_err();
        assert!(
            matches!(&err, TaskError::Cancelled(message) if message == CANCELLED),
            "{err}"
        );
        let _ = task2.kill();
        tasks.shutdown();
    }
}
