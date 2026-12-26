//! Line-ending normalization and NFKC fuzzy-match span mapping for `edit`.

use unicode_normalization::UnicodeNormalization;
use unicode_normalization::char::canonical_combining_class;

/// A normalized view and the positions where a CRLF lost its CR. A boundary before the LF
/// maps before the original CR; a boundary after it maps after the complete CRLF.
pub(super) struct LfText {
    pub(super) text: String,
    crlf: Vec<usize>,
}

impl LfText {
    pub(super) fn new(content: &str) -> Self {
        let crlf: Vec<usize> = content
            .match_indices("\r\n")
            .enumerate()
            .map(|(removed, (at, _))| at - removed)
            .collect();
        Self {
            text: normalize_to_lf(content),
            crlf,
        }
    }

    pub(super) fn original(&self, offset: usize) -> usize {
        offset + self.crlf.partition_point(|&at| at < offset)
    }
}

/// The first line ending is the convention used only for inserted text.
pub(in crate::files) fn detect_line_ending(content: &str) -> &'static str {
    match content.find(['\r', '\n']) {
        Some(at) if content[at..].starts_with("\r\n") => "\r\n",
        Some(at) if content.as_bytes()[at] == b'\r' => "\r",
        _ => "\n",
    }
}

pub(crate) fn normalize_to_lf(text: &str) -> String {
    text.replace("\r\n", "\n").replace('\r', "\n")
}

pub(in crate::files) fn restore_line_endings(text: &str, ending: &str) -> String {
    if ending != "\n" {
        text.replace('\n', ending)
    } else {
        text.to_owned()
    }
}

/// The form matching falls back to: NFKC, no trailing whitespace, and ASCII quotes, dashes and
/// spaces, so text pasted from a document still finds its source.
pub(in crate::files) fn normalize_for_fuzzy_match(text: &str) -> String {
    let normalized = nfkc(text);
    mapped(
        &normalized
            .split('\n')
            .map(|line| line.trim_end_matches(is_js_whitespace))
            .collect::<Vec<_>>()
            .join("\n"),
    )
}

pub(in crate::files) fn nfkc(text: &str) -> String {
    text.nfkc().collect()
}

/// The characters the fuzzy form rewrites, one for one.
pub(in crate::files) fn mapped(text: &str) -> String {
    text.chars().map(mapped_character).collect()
}

pub(in crate::files) fn mapped_character(character: char) -> char {
    match character {
        '\u{2018}' | '\u{2019}' | '\u{201a}' | '\u{201b}' => '\'',
        '\u{201c}' | '\u{201d}' | '\u{201e}' | '\u{201f}' => '"',
        '\u{2010}'..='\u{2015}' | '\u{2212}' => '-',
        '\u{00a0}' | '\u{2002}'..='\u{200a}' | '\u{202f}' | '\u{205f}' | '\u{3000}' => ' ',
        other => other,
    }
}

/// Where the fuzzy form of a text came from: a match found in that form names a span of the text
/// itself, so only the matched bytes are ever replaced.
pub(super) struct FuzzyMap {
    /// For every byte of the trimmed fuzzy form, the byte of the untrimmed form it comes from.
    origin: Vec<usize>,
    /// The untrimmed byte the trimmed fuzzy form ends at.
    end: usize,
    /// Every unit of the text: its start and end in the untrimmed fuzzy form, then in the text.
    units: Vec<(usize, usize, usize, usize)>,
}

impl FuzzyMap {
    /// Builds the map of `text`, or nothing when its units do not reproduce the fuzzy form.
    pub(super) fn new(text: &str) -> Option<Self> {
        let mut form = String::with_capacity(text.len());
        let mut units = Vec::new();
        for (at, end) in units_of(text) {
            let unit = mapped(&nfkc(&text[at..end]));
            if unit.is_empty() {
                return None;
            }
            units.push((form.len(), form.len() + unit.len(), at, end));
            form.push_str(&unit);
        }
        let (trimmed, origin, end) = trimmed_form(&form);
        if trimmed != normalize_for_fuzzy_match(text) {
            return None;
        }
        Some(Self { origin, end, units })
    }

    /// The span of the text the fuzzy form's bytes `[from, to)` stand for, when both ends fall on a
    /// unit boundary.
    pub(super) fn span(&self, from: usize, to: usize) -> Option<(usize, usize)> {
        let start = self.start_of(from)?;
        let end = self.end_of(to)?;
        (end > start).then_some((start, end - start))
    }

    /// The byte of the text the unit starting at the byte of the fuzzy form at `from` starts at.
    fn start_of(&self, from: usize) -> Option<usize> {
        let at = match self.origin.get(from) {
            Some(at) => *at,
            None if from == self.origin.len() => self.end,
            None => return None,
        };
        self.units
            .binary_search_by_key(&at, |unit| unit.0)
            .ok()
            .map(|found| self.units[found].2)
    }

    /// The byte of the text just after the unit ending at the byte of the fuzzy form after `to`, so
    /// trailing whitespace the trim removed stays outside the span.
    fn end_of(&self, to: usize) -> Option<usize> {
        let at = match to.checked_sub(1).and_then(|last| self.origin.get(last)) {
            Some(last) => last + 1,
            None if to == 0 => 0,
            None => return None,
        };
        self.units
            .binary_search_by_key(&at, |unit| unit.1)
            .ok()
            .map(|found| self.units[found].3)
    }
}

/// The most characters one unit may hold. UAX #15's stream-safe format bounds a run of
/// non-starters at 30, so a longer run is split; if that splits a real composition the form check
/// refuses the map instead of guessing a span.
const MAX_UNIT: usize = 32;

/// Splits `text` into the units normalization works on: one character each, extended while the
/// next character can reorder with the marks already in the unit, or composes with them, up to
/// `MAX_UNIT` characters.
pub(in crate::files) fn units_of(text: &str) -> Vec<(usize, usize)> {
    let mut units = Vec::new();
    let mut characters = text.char_indices();
    while let Some((at, first)) = characters.next() {
        let mut end = at + first.len_utf8();
        let mut length = 1;
        while length < MAX_UNIT {
            let Some(next) = characters.as_str().chars().next() else {
                break;
            };
            // A mark that starts a unit can reorder with every later mark, so it stays in the unit
            // whether or not the two compose now. Whitespace keeps its own unit, because the trim
            // removes it on its own.
            let extends = (!is_js_whitespace(first) && starts_with_a_mark(next))
                || composes(&text[at..end], next);
            if !extends {
                break;
            }
            end += next.len_utf8();
            length += 1;
            characters.next();
        }
        units.push((at, end));
    }
    units
}

/// Whether `character` decomposes to a leading non-starter, which reorders with the marks before
/// it under NFKC.
fn starts_with_a_mark(character: char) -> bool {
    character
        .nfkd()
        .next()
        .is_some_and(|first| canonical_combining_class(first) != 0)
}

/// Whether `next` composes with `unit` under NFKC, which keeps the two one unit.
fn composes(unit: &str, next: char) -> bool {
    let mut joined = String::with_capacity(unit.len() + next.len_utf8());
    joined.push_str(unit);
    joined.push(next);
    let mut single = String::with_capacity(next.len_utf8());
    single.push(next);
    nfkc(&joined) != nfkc(unit) + &nfkc(&single)
}

/// The fuzzy form without the trailing whitespace of each line, where every byte comes from in the
/// form it trims, and where the kept bytes end.
pub(in crate::files) fn trimmed_form(form: &str) -> (String, Vec<usize>, usize) {
    let mut trimmed = String::with_capacity(form.len());
    let mut origin = Vec::with_capacity(form.len());
    let mut end = 0;
    let mut line_start = 0;
    for line in form.split_inclusive('\n') {
        let (body, newline) = match line.strip_suffix('\n') {
            Some(body) => (body, true),
            None => (line, false),
        };
        let kept = body.trim_end_matches(is_js_whitespace);
        for (offset, character) in kept.char_indices() {
            for byte in 0..character.len_utf8() {
                origin.push(line_start + offset + byte);
            }
            trimmed.push(character);
        }
        end = line_start + kept.len();
        if newline {
            // The kept newline is the physical one, past every byte the trim removed.
            origin.push(line_start + body.len());
            trimmed.push('\n');
            end = line_start + line.len();
        }
        line_start += line.len();
    }
    (trimmed, origin, end)
}

/// The whitespace the reference implementation strips, which includes U+FEFF and not U+0085.
pub(super) fn is_js_whitespace(character: char) -> bool {
    matches!(
        character,
        '\t' | '\n' | '\u{000b}' | '\u{000c}' | '\r' | ' ' | '\u{00a0}' | '\u{1680}' | '\u{2000}'
            ..='\u{200a}'
                | '\u{2028}'
                | '\u{2029}'
                | '\u{202f}'
                | '\u{205f}'
                | '\u{3000}'
                | '\u{feff}'
    )
}

pub(super) fn fuzzy_boundary_context(text: &str, at: usize, len: usize) -> Option<(usize, &str)> {
    let after = at + len;
    let bytes = text.as_bytes();
    // A following ASCII character cannot combine backwards across a boundary.
    if (at == 0 || bytes[at].is_ascii() || bytes[at - 1] == b'\n')
        && (after == bytes.len() || bytes[after].is_ascii())
    {
        return None;
    }
    // ASCII starts a new normalization unit. Keep a graphic character or newline on the
    // right so the enclosing line's trailing-whitespace rule is also preserved.
    let start = bytes[..=at].iter().rposition(u8::is_ascii).unwrap_or(0);
    let end = bytes[after..]
        .iter()
        .position(|&b| b.is_ascii_graphic() || b == b'\n')
        .map_or(text.len(), |pos| after + pos + 1);
    Some((start, &text[start..end]))
}

/// Normalization can absorb the sole exact match into an adjacent character (e + acute → é).
/// Count it separately when its source units contribute none of the fuzzy copies.
pub(super) fn exact_survives_fuzzy(text: &str, at: usize, len: usize, needle: &str) -> bool {
    let Some((start, context)) = fuzzy_boundary_context(text, at, len) else {
        return true;
    };
    let after = at + len;
    let mut normalized: Vec<_> = context.nfkc().map(|ch| (ch, true)).collect();
    // Both strings have the same canonically ordered compatibility decomposition. Pairing
    // those characters identifies every source byte range contributing to each NFKC character,
    // including a mark that reorders past another before it composes with the starter.
    let sources = tagged_nfkd(
        context
            .char_indices()
            .map(|(pos, ch)| (ch, (at - start..after - start).contains(&pos))),
    );
    let outputs = tagged_nfkd(
        normalized
            .iter()
            .enumerate()
            .map(|(index, &(ch, _))| (ch, index)),
    );
    debug_assert_eq!(sources.len(), outputs.len());
    for ((source, inside), (output, index)) in sources.into_iter().zip(outputs) {
        debug_assert_eq!(source, output);
        normalized[index].1 &= inside;
    }
    let mut owned = String::new();
    for line in normalized.split_inclusive(|&(ch, _)| ch == '\n') {
        let newline = line.last().filter(|&&(ch, _)| ch == '\n');
        let body = &line[..line.len() - usize::from(newline.is_some())];
        let kept = body
            .iter()
            .rposition(|&(ch, _)| !is_js_whitespace(ch))
            .map_or(0, |pos| pos + 1);
        for &(ch, inside) in body[..kept].iter().chain(newline) {
            if inside {
                owned.push(mapped_character(ch));
            } else {
                if owned.contains(needle) {
                    return true;
                }
                owned.clear();
            }
        }
    }
    owned.contains(needle)
}

/// NFKD with a source label carried through decomposition and stable canonical ordering.
fn tagged_nfkd<T: Copy>(chars: impl Iterator<Item = (char, T)>) -> Vec<(char, T)> {
    let mut parts = Vec::new();
    for (ch, tag) in chars {
        unicode_normalization::char::decompose_compatible(ch, |part| parts.push((part, tag)));
    }
    for marks in parts.split_mut(|&(ch, _)| canonical_combining_class(ch) == 0) {
        marks.sort_by_key(|&(ch, _)| canonical_combining_class(ch));
    }
    parts
}
