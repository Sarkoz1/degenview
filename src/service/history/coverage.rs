//! The spans of time a stored series is known to be complete in: half-open `[start, end)` of
//! candle open times, sorted, never touching or overlapping. Inside a span every candle the
//! exchange has is stored (a minute it has no candle for is a minute with no candle); outside, the
//! store knows nothing and asks.

/// One complete span, `[start, end)` in epoch milliseconds of candle open times.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Span {
    pub start: i64,
    pub end: i64,
}

impl Span {
    pub fn new(start: i64, end: i64) -> Self {
        Self { start, end }
    }

    pub fn contains(self, t: i64) -> bool {
        self.start <= t && t < self.end
    }

    pub fn is_empty(self) -> bool {
        self.start >= self.end
    }
}

/// `spans` with `added` joined in: spans that overlap or touch it become one.
pub fn union(spans: &[Span], added: Span) -> Vec<Span> {
    if added.is_empty() {
        return spans.to_vec();
    }
    let mut merged = added;
    let mut out: Vec<Span> = Vec::with_capacity(spans.len() + 1);
    for span in spans {
        if span.end < merged.start || span.start > merged.end {
            out.push(*span);
        } else {
            merged = Span::new(merged.start.min(span.start), merged.end.max(span.end));
        }
    }
    out.push(merged);
    out.sort_by_key(|span| span.start);
    out
}

/// The parts of `wanted` that no span of `spans` covers, oldest first.
pub fn missing(spans: &[Span], wanted: Span) -> Vec<Span> {
    let mut out = Vec::new();
    let mut cursor = wanted.start;
    for span in spans {
        if span.end <= cursor || span.start >= wanted.end {
            continue;
        }
        if span.start > cursor {
            out.push(Span::new(cursor, span.start.min(wanted.end)));
        }
        cursor = cursor.max(span.end);
        if cursor >= wanted.end {
            break;
        }
    }
    if cursor < wanted.end {
        out.push(Span::new(cursor, wanted.end));
    }
    out
}

/// The span that holds `t`.
pub fn containing(spans: &[Span], t: i64) -> Option<Span> {
    spans.iter().copied().find(|span| span.contains(t))
}

/// The end of the newest span that ends at or before `t`: where the store's knowledge resumes
/// going back from `t`.
pub fn newest_end_before(spans: &[Span], t: i64) -> Option<i64> {
    spans
        .iter()
        .filter(|span| span.end <= t)
        .map(|span| span.end)
        .max()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn spans(pairs: &[(i64, i64)]) -> Vec<Span> {
        pairs
            .iter()
            .map(|(start, end)| Span::new(*start, *end))
            .collect()
    }

    #[test]
    fn spans_that_touch_or_overlap_become_one() {
        let held = spans(&[(0, 10), (20, 30), (40, 50)]);
        assert_eq!(union(&held, Span::new(10, 20)), spans(&[(0, 30), (40, 50)]));
        assert_eq!(union(&held, Span::new(25, 45)), spans(&[(0, 10), (20, 50)]));
        assert_eq!(
            union(&held, Span::new(60, 70)),
            spans(&[(0, 10), (20, 30), (40, 50), (60, 70)])
        );
        assert_eq!(union(&held, Span::new(-5, 100)), spans(&[(-5, 100)]));
        assert_eq!(
            union(&held, Span::new(5, 5)),
            held,
            "an empty span adds nothing"
        );
    }

    #[test]
    fn what_is_missing_is_the_gaps_inside_the_wanted_span() {
        let held = spans(&[(10, 20), (30, 40)]);
        assert_eq!(
            missing(&held, Span::new(0, 50)),
            spans(&[(0, 10), (20, 30), (40, 50)])
        );
        assert_eq!(missing(&held, Span::new(12, 18)), []);
        assert_eq!(missing(&held, Span::new(15, 35)), spans(&[(20, 30)]));
        assert_eq!(missing(&[], Span::new(0, 5)), spans(&[(0, 5)]));
    }

    #[test]
    fn a_time_is_in_the_span_that_holds_it_and_knowledge_resumes_at_the_newest_older_end() {
        let held = spans(&[(10, 20), (30, 40)]);
        assert_eq!(containing(&held, 19), Some(Span::new(10, 20)));
        assert_eq!(containing(&held, 20), None, "a span is half-open");
        assert_eq!(newest_end_before(&held, 29), Some(20));
        assert_eq!(newest_end_before(&held, 40), Some(40));
        assert_eq!(newest_end_before(&held, 15), None);
    }
}
