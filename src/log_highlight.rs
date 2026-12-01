//! Highlighting selected values inside console log messages.
//!
//! tracing-subscriber >= 0.3.20 escapes ANSI sequences in the message field
//! (RUSTSEC-2025-0055), so colouring a value with `colored` before it reaches
//! the macro no longer works: the escape codes come out as literal `\x1b[95m`.
//! Turning that escaping off would let job arguments and exception text drive
//! the terminal again.
//!
//! Instead, [`hl`] wraps a value in two private-use characters, and the
//! console formatter ([`ConsoleFields`]) escapes the message first and only
//! then turns those markers into colour codes. Text from jobs is still escaped;
//! the worst a job can do by printing the markers itself is turn some of its
//! own text purple.
//!
//! Markers are only emitted when the console format is writing ANSI colours,
//! so JSON, logfmt and uncoloured console output keep the plain text.

use std::fmt::{self, Write as _};
use std::sync::atomic::{AtomicBool, Ordering};

use tracing::field::{Field, Visit};
use tracing_subscriber::field::{MakeVisitor, VisitFmt, VisitOutput};
use tracing_subscriber::fmt::format::{DefaultVisitor, Writer};

const START: char = '\u{E000}';
const END: char = '\u{E001}';
const COLOR_ON: &str = "\x1b[95m"; // bright purple, as `colored` used to emit
const COLOR_OFF: &str = "\x1b[0m";

static ENABLED: AtomicBool = AtomicBool::new(false);

/// Turns highlighting on; called once when the console format uses colours.
pub fn enable() {
    ENABLED.store(true, Ordering::Relaxed);
}

/// A value that is shown highlighted in coloured console logs.
pub struct Highlight<T>(T);

pub fn hl<T: fmt::Display>(value: T) -> Highlight<T> {
    Highlight(value)
}

impl<T: fmt::Display> fmt::Display for Highlight<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if ENABLED.load(Ordering::Relaxed) {
            write!(f, "{START}{}{END}", self.0)
        } else {
            self.0.fmt(f)
        }
    }
}

/// Field formatter for the console format: the message is escaped the same
/// way tracing-subscriber does it, then markers become colour codes; every
/// other field is written by tracing-subscriber's own `DefaultVisitor`.
#[derive(Debug, Default)]
pub struct ConsoleFields;

impl<'a> MakeVisitor<Writer<'a>> for ConsoleFields {
    type Visitor = ConsoleVisitor<'a>;

    fn make_visitor(&self, writer: Writer<'a>) -> Self::Visitor {
        ConsoleVisitor {
            writer,
            is_empty: true,
            result: Ok(()),
        }
    }
}

pub struct ConsoleVisitor<'a> {
    writer: Writer<'a>,
    is_empty: bool,
    result: fmt::Result,
}

impl ConsoleVisitor<'_> {
    fn write_message(&mut self, value: &dyn fmt::Debug) {
        if self.result.is_err() {
            return;
        }
        if !std::mem::take(&mut self.is_empty) {
            self.result = self.writer.write_char(' ');
        }
        let colour = self.writer.has_ansi_escapes();
        let mut out = Escaped {
            inner: &mut self.writer,
            colour,
        };
        self.result = self.result.and_then(|_| write!(out, "{value:?}"));
    }

    fn delegate(&mut self, field: &Field, record: impl FnOnce(&mut DefaultVisitor<'_>)) {
        if self.result.is_err() {
            return;
        }
        let mut visitor = DefaultVisitor::new(self.writer.by_ref(), self.is_empty);
        record(&mut visitor);
        self.result = visitor.finish();
        // DefaultVisitor skips `log.*` metadata without writing anything.
        self.is_empty &= field.name().starts_with("log.");
    }
}

impl Visit for ConsoleVisitor<'_> {
    fn record_str(&mut self, field: &Field, value: &str) {
        match field.name() {
            "message" => self.write_message(&format_args!("{value}")),
            _ => self.delegate(field, |v| v.record_str(field, value)),
        }
    }

    fn record_error(&mut self, field: &Field, value: &(dyn std::error::Error + 'static)) {
        self.delegate(field, |v| v.record_error(field, value))
    }

    fn record_debug(&mut self, field: &Field, value: &dyn fmt::Debug) {
        match field.name() {
            "message" => self.write_message(value),
            _ => self.delegate(field, |v| v.record_debug(field, value)),
        }
    }
}

impl VisitOutput<fmt::Result> for ConsoleVisitor<'_> {
    fn finish(self) -> fmt::Result {
        self.result
    }
}

impl VisitFmt for ConsoleVisitor<'_> {
    fn writer(&mut self) -> &mut dyn fmt::Write {
        &mut self.writer
    }
}

/// Escapes control characters exactly like tracing-subscriber's
/// `EscapingWriter`, and maps highlight markers to colour codes. Without
/// colours no markers are emitted, so any present came from job text and are
/// left as they are.
struct Escaped<'a, W> {
    inner: &'a mut W,
    colour: bool,
}

impl<W: fmt::Write> fmt::Write for Escaped<'_, W> {
    fn write_str(&mut self, s: &str) -> fmt::Result {
        s.chars().try_for_each(|ch| match ch {
            START if self.colour => self.inner.write_str(COLOR_ON),
            END if self.colour => self.inner.write_str(COLOR_OFF),
            '\x1b' => self.inner.write_str("\\x1b"),
            '\x07' => self.inner.write_str("\\x07"),
            '\x08' => self.inner.write_str("\\x08"),
            '\x0c' => self.inner.write_str("\\x0c"),
            '\x7f' => self.inner.write_str("\\x7f"),
            '\u{80}'..='\u{9f}' => write!(self.inner, "\\u{{{:x}}}", ch as u32),
            _ => self.inner.write_char(ch),
        })
    }
}
