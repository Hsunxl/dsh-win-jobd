//! Online log-template novelty (P1-A), std-only.
//!
//! One log line is reduced to a template by replacing volatile content with placeholders, in
//! this order: GUID, `0x`-prefixed hex, ASCII digit runs, path-like tokens and quoted strings.
//! The tracker keeps a sliding window of the most recent templates, bounded both in lines and in
//! raw line bytes, and [`NoveltyTracker::novelty`] reports the share of window lines whose
//! template occurs exactly once inside that window: a stream that repeats itself scores `0.0`, a
//! stream of never-seen templates scores `1.0`.
//!
//! Bookkeeping is constant time per pushed line (one `VecDeque` entry plus a `HashMap` counter),
//! so updating and scoring a 200-line window is O(1) and bounded in memory. No regex engine and
//! no crates: the template pass is a single forward scan over the line bytes.

use std::collections::{HashMap, VecDeque};

/// Default window size, in lines.
pub const DEFAULT_WINDOW_LINES: usize = 200;
/// Default window size, in raw line bytes.
pub const DEFAULT_WINDOW_BYTES: usize = 8 * 1024;

const PLACEHOLDER_STRING: &str = "<str>";
const PLACEHOLDER_GUID: &str = "<guid>";
const PLACEHOLDER_HEX: &str = "<hex>";
const PLACEHOLDER_NUMBER: &str = "<num>";
const PLACEHOLDER_PATH: &str = "<path>";

/// Create a tracker with the default window ([`DEFAULT_WINDOW_LINES`] / [`DEFAULT_WINDOW_BYTES`]).
pub fn novelty_tracker() -> NoveltyTracker {
    NoveltyTracker::default()
}

/// Sliding-window template novelty over a stream of log lines.
///
/// Invariants held at all times: `counts` holds exactly the templates present in `window`, with
/// their occurrence counts; `singles` equals the number of window entries whose template count is
/// exactly 1; `bytes` equals the sum of the per-entry byte weights in `window`.
#[derive(Clone, Debug)]
pub struct NoveltyTracker {
    window: VecDeque<WindowEntry>,
    counts: HashMap<u64, u32>,
    singles: usize,
    bytes: usize,
    max_lines: usize,
    max_bytes: usize,
}

#[derive(Clone, Copy, Debug)]
struct WindowEntry {
    template_hash: u64,
    bytes: usize,
}

impl Default for NoveltyTracker {
    fn default() -> Self {
        Self::with_limits(DEFAULT_WINDOW_LINES, DEFAULT_WINDOW_BYTES)
    }
}

impl NoveltyTracker {
    /// Tracker with an explicit window; both bounds are clamped to at least 1.
    pub fn with_limits(max_lines: usize, max_bytes: usize) -> Self {
        let max_lines = max_lines.max(1);
        let max_bytes = max_bytes.max(1);
        Self {
            window: VecDeque::with_capacity(max_lines.min(1024)),
            counts: HashMap::new(),
            singles: 0,
            bytes: 0,
            max_lines,
            max_bytes,
        }
    }

    /// Add one line and slide the window.
    ///
    /// The window charges `line.len().max(1)` bytes, so a single line longer than the byte budget
    /// still enters the window (and pushes everything else out) instead of being dropped.
    pub fn push_line(&mut self, line: &str) {
        let hash = hash_template(&template_line(line));
        let weight = line.len().max(1);
        while !self.window.is_empty()
            && (self.window.len() >= self.max_lines || self.bytes + weight > self.max_bytes)
        {
            self.evict_front();
        }
        self.window.push_back(WindowEntry {
            template_hash: hash,
            bytes: weight,
        });
        self.bytes += weight;
        match self.counts.get_mut(&hash) {
            Some(count) => {
                if *count == 1 {
                    self.singles -= 1;
                }
                *count += 1;
            }
            None => {
                self.counts.insert(hash, 1);
                self.singles += 1;
            }
        }
    }

    /// Push every line of a log chunk; `\n`, `\r\n` and `\r` all split, blank lines are skipped.
    pub fn push_text(&mut self, text: &str) {
        for line in text.lines() {
            if line.trim().is_empty() {
                continue;
            }
            self.push_line(line);
        }
    }

    /// Share of window lines whose template is unique in the window, in `[0,1]`.
    ///
    /// Returns `0.0` for an empty window.
    pub fn novelty(&self) -> f64 {
        if self.window.is_empty() {
            return 0.0;
        }
        self.singles as f64 / self.window.len() as f64
    }

    /// Lines currently in the window.
    pub fn window_lines(&self) -> usize {
        self.window.len()
    }

    /// Distinct templates currently in the window.
    pub fn distinct_templates(&self) -> usize {
        self.counts.len()
    }

    /// Raw line bytes currently charged to the window.
    pub fn window_bytes(&self) -> usize {
        self.bytes
    }

    /// Line cap of the window.
    pub fn max_lines(&self) -> usize {
        self.max_lines
    }

    /// Byte cap of the window.
    pub fn max_bytes(&self) -> usize {
        self.max_bytes
    }

    /// Drop the window and every counter.
    pub fn clear(&mut self) {
        self.window.clear();
        self.counts.clear();
        self.singles = 0;
        self.bytes = 0;
    }

    fn evict_front(&mut self) {
        let entry = match self.window.pop_front() {
            Some(entry) => entry,
            None => return,
        };
        self.bytes -= entry.bytes;
        if let Some(count) = self.counts.get_mut(&entry.template_hash) {
            *count -= 1;
            if *count == 0 {
                self.counts.remove(&entry.template_hash);
                self.singles -= 1;
            } else if *count == 1 {
                self.singles += 1;
            }
        }
    }
}

/// Reduce one log line to its template (see the module docs for the placeholder order).
pub fn template_line(line: &str) -> String {
    let bytes = line.as_bytes();
    let mut out = String::with_capacity(line.len());
    let mut index = 0usize;
    while index < bytes.len() {
        let byte = bytes[index];
        if byte == b'"' || (byte == b'\'' && at_token_boundary(bytes, index)) {
            index = skip_quoted(bytes, index);
            out.push_str(PLACEHOLDER_STRING);
            continue;
        }
        if byte == b' ' || byte == b'\t' {
            out.push(' ');
            index += 1;
            while index < bytes.len() && (bytes[index] == b' ' || bytes[index] == b'\t') {
                index += 1;
            }
            continue;
        }
        let end = token_end(bytes, index);
        push_token(&mut out, &line[index..end]);
        index = end;
    }
    out.trim().to_string()
}

fn at_token_boundary(bytes: &[u8], index: usize) -> bool {
    match index.checked_sub(1).and_then(|previous| bytes.get(previous)) {
        None => true,
        Some(byte) => matches!(*byte, b' ' | b'\t' | b'=' | b':' | b',' | b';' | b'(' | b'[' | b'{'),
    }
}

fn skip_quoted(bytes: &[u8], start: usize) -> usize {
    let quote = bytes[start];
    let mut index = start + 1;
    while index < bytes.len() {
        if bytes[index] == quote {
            return index + 1;
        }
        index += 1;
    }
    bytes.len()
}

fn token_end(bytes: &[u8], start: usize) -> usize {
    let mut index = start;
    while index < bytes.len() {
        let byte = bytes[index];
        if byte == b' ' || byte == b'\t' || byte == b'"' {
            break;
        }
        index += 1;
    }
    index
}

fn push_token(out: &mut String, token: &str) {
    if looks_like_path(token) {
        out.push_str(PLACEHOLDER_PATH);
        return;
    }
    let bytes = token.as_bytes();
    let mut index = 0usize;
    while index < bytes.len() {
        if let Some(length) = guid_length(bytes, index) {
            out.push_str(PLACEHOLDER_GUID);
            index += length;
            continue;
        }
        if is_hex_prefix(bytes, index) {
            let mut end = index + 2;
            while end < bytes.len() && bytes[end].is_ascii_hexdigit() {
                end += 1;
            }
            if end > index + 2 {
                out.push_str(PLACEHOLDER_HEX);
                index = end;
                continue;
            }
        }
        if bytes[index].is_ascii_digit() {
            let mut end = index;
            while end < bytes.len() && bytes[end].is_ascii_digit() {
                end += 1;
            }
            out.push_str(PLACEHOLDER_NUMBER);
            index = end;
            continue;
        }
        let ch = token[index..].chars().next().unwrap_or('\u{fffd}');
        out.push(ch);
        index += ch.len_utf8();
    }
}

fn is_hex_prefix(bytes: &[u8], index: usize) -> bool {
    bytes[index] == b'0'
        && index + 1 < bytes.len()
        && (bytes[index + 1] == b'x' || bytes[index + 1] == b'X')
}

/// Length of a `8-4-4-4-12` GUID starting at `start`, when one is there.
fn guid_length(bytes: &[u8], start: usize) -> Option<usize> {
    const GROUPS: [usize; 5] = [8, 4, 4, 4, 12];
    const TOTAL: usize = 8 + 4 + 4 + 4 + 12 + 4;
    if start + TOTAL > bytes.len() {
        return None;
    }
    let mut index = start;
    for (position, width) in GROUPS.iter().enumerate() {
        if position > 0 {
            if bytes[index] != b'-' {
                return None;
            }
            index += 1;
        }
        let group = &bytes[index..index + width];
        if !group.iter().all(|byte| byte.is_ascii_hexdigit()) {
            return None;
        }
        index += width;
    }
    Some(TOTAL)
}

/// Heuristic path recognition: a drive prefix, a rooted separator, a `./`/`../` prefix, or at
/// least two separators inside the token. Windows paths that contain spaces are not recognized,
/// which is safe: they simply keep their literal text as part of the template.
fn looks_like_path(token: &str) -> bool {
    let bytes = token.as_bytes();
    if bytes.len() < 3 {
        return false;
    }
    let separators = token.matches('/').count() + token.matches('\\').count();
    if separators == 0 {
        return false;
    }
    let drive = bytes[0].is_ascii_alphabetic()
        && bytes[1] == b':'
        && (bytes[2] == b'\\' || bytes[2] == b'/');
    let rooted = bytes[0] == b'\\' || bytes[0] == b'/';
    let relative = token.starts_with("./")
        || token.starts_with(".\\")
        || token.starts_with("../")
        || token.starts_with("..\\");
    drive || rooted || relative || separators >= 2
}

/// FNV-1a over the template bytes: stable across processes, no dependency.
fn hash_template(template: &str) -> u64 {
    let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
    for byte in template.as_bytes() {
        hash ^= u64::from(*byte);
        hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
    }
    hash
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn templating_collapses_volatile_content() {
        assert_eq!(template_line("took 12 ms"), "took <num> ms");
        assert_eq!(template_line("took 345 ms"), template_line("took 12 ms"));
        assert_eq!(template_line("id=0x1a2b"), "id=<hex>");
        assert_eq!(template_line("id=0xffff"), template_line("id=0x1a2b"));
        let guid_a = "3f2504e0-4f89-11d3-9a0c-0305e82c3301";
        let guid_b = "00000000-0000-0000-0000-000000000000";
        assert_eq!(template_line(guid_a), "<guid>");
        assert_eq!(template_line(guid_a), template_line(guid_b));
        assert_eq!(template_line("open C:\\logs\\run1.txt"), "open <path>");
        assert_eq!(
            template_line("open C:\\logs\\run1.txt"),
            template_line("open C:\\logs\\run2.txt")
        );
        assert_eq!(template_line("say \"hello world\""), "say <str>");
        assert_eq!(template_line("say \"bye\""), template_line("say \"hello world\""));
        assert_eq!(template_line("\\server\\share\\a.txt"), "<path>");
        assert_ne!(template_line("alpha"), template_line("beta"));
    }

    #[test]
    fn repeated_lines_score_low_and_fresh_lines_score_high() {
        let mut repeated = novelty_tracker();
        for _ in 0..DEFAULT_WINDOW_LINES {
            repeated.push_line("connecting to 127.0.0.1:8080");
        }
        assert_eq!(repeated.window_lines(), DEFAULT_WINDOW_LINES);
        assert_eq!(repeated.distinct_templates(), 1);
        assert_eq!(repeated.novelty(), 0.0);

        // Templates differ in their words, not in their numbers: numeric variation alone is
        // templated away, so these 200 lines stay 200 distinct templates.
        let mut fresh = novelty_tracker();
        for index in 0..DEFAULT_WINDOW_LINES {
            fresh.push_line(&format!("report {} ready", alphabetic_label(index)));
        }
        assert_eq!(fresh.distinct_templates(), DEFAULT_WINDOW_LINES);
        assert_eq!(fresh.novelty(), 1.0);
    }

    fn alphabetic_label(mut index: usize) -> String {
        let mut label = String::new();
        loop {
            label.push((b'a' + (index % 26) as u8) as char);
            index /= 26;
            if index == 0 {
                return label;
            }
        }
    }

    #[test]
    fn window_slides_and_forgets_aged_occurrences() {
        let mut tracker = NoveltyTracker::with_limits(4, 4096);
        tracker.push_line("a");
        tracker.push_line("a");
        tracker.push_line("b");
        tracker.push_line("c");
        assert_eq!(tracker.window_lines(), 4);
        assert_eq!(tracker.distinct_templates(), 3);
        assert!((tracker.novelty() - 0.5).abs() < f64::EPSILON);

        tracker.push_line("d");
        assert_eq!(tracker.window_lines(), 4);
        assert_eq!(tracker.distinct_templates(), 4);
        assert_eq!(tracker.novelty(), 1.0);
        assert_eq!(tracker.window_bytes(), 4);
    }

    #[test]
    fn byte_budget_evicts_and_oversized_line_still_enters() {
        let mut tracker = NoveltyTracker::with_limits(200, 10);
        tracker.push_line("aaa111");
        tracker.push_line("bbb222");
        assert_eq!(tracker.window_lines(), 1, "6 + 6 bytes must not both fit in 10");
        assert_eq!(tracker.window_bytes(), 6);

        let oversized = "x".repeat(4096);
        tracker.push_line(&oversized);
        assert_eq!(tracker.window_lines(), 1);
        assert_eq!(tracker.window_bytes(), 4096);
    }

    #[test]
    fn empty_tracker_scores_zero_and_blank_lines_are_skipped() {
        let mut tracker = novelty_tracker();
        assert_eq!(tracker.novelty(), 0.0);
        assert_eq!(tracker.window_lines(), 0);
        tracker.push_text("one\r\n\r\n   \ntwo\t\n");
        assert_eq!(tracker.window_lines(), 2);
        assert_eq!(tracker.novelty(), 1.0);
        tracker.clear();
        assert_eq!(tracker.window_lines(), 0);
        assert_eq!(tracker.window_bytes(), 0);
        assert_eq!(tracker.novelty(), 0.0);
    }
}
