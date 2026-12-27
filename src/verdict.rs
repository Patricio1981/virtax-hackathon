//! Compares what the client was promised with what a copy holds.

use std::collections::BTreeSet;

use serde::{Deserialize, Serialize};

use crate::ledger::History;

/// What is wrong in one copy. When every list is empty and there was a promise to look for, the copy kept its word.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Verdict {
    /// Acknowledged and not there.
    pub lost: Vec<u64>,
    /// There, with another value than the one sent.
    pub changed: Vec<u64>,
    /// There more than once.
    pub repeated: Vec<u64>,
    /// There, and never sent.
    pub invented: Vec<u64>,
    /// The machines whose own rows are not the ones the group answers with, and did not become so.
    #[serde(default)]
    pub apart: Vec<String>,
    /// Sent, never acknowledged, and there. Allowed: the client was promised nothing.
    pub unacknowledged_but_kept: usize,
    /// How many acknowledged writes were looked for. A verdict over none proves nothing.
    pub promises: usize,
}

impl Verdict {
    /// Whether every promise was kept, and there was at least one to keep.
    pub fn kept(&self) -> bool {
        self.promises > 0
            && self.lost.is_empty()
            && self.changed.is_empty()
            && self.repeated.is_empty()
            && self.invented.is_empty()
            && self.apart.is_empty()
    }
}

/// Judges the rows read from a copy against the client's history.
pub fn judge(history: &History, rows: &[(u64, String)]) -> Verdict {
    let mut verdict = Verdict::default();
    let mut seen = BTreeSet::new();
    let (mut changed, mut repeated, mut invented) =
        (BTreeSet::new(), BTreeSet::new(), BTreeSet::new());
    for (id, value) in rows {
        if !seen.insert(*id) {
            repeated.insert(*id);
        }
        match history.attempts.get(id) {
            None => {
                invented.insert(*id);
            }
            Some(attempt) if attempt.value != *value => {
                changed.insert(*id);
            }
            Some(_) => {}
        }
    }
    for (id, attempt) in &history.attempts {
        match (attempt.acknowledged, seen.contains(id)) {
            (true, false) => verdict.lost.push(*id),
            (false, true) => verdict.unacknowledged_but_kept += 1,
            _ => {}
        }
        verdict.promises += usize::from(attempt.acknowledged);
    }
    verdict.changed = changed.into_iter().collect();
    verdict.repeated = repeated.into_iter().collect();
    verdict.invented = invented.into_iter().collect();
    verdict
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ledger::Attempt;

    fn history(writes: &[(u64, &str, bool)]) -> History {
        let attempts = writes
            .iter()
            .map(|&(id, value, acknowledged)| {
                (
                    id,
                    Attempt {
                        value: value.into(),
                        acknowledged,
                    },
                )
            })
            .collect();
        History { attempts }
    }

    fn rows(rows: &[(u64, &str)]) -> Vec<(u64, String)> {
        rows.iter().map(|&(id, value)| (id, value.into())).collect()
    }

    #[test]
    fn an_unacknowledged_write_may_be_there_or_not() {
        let history = history(&[(1, "a", true), (2, "b", false), (3, "c", false)]);
        let verdict = judge(&history, &rows(&[(1, "a"), (3, "c")]));
        assert!(verdict.kept());
        assert_eq!(verdict.unacknowledged_but_kept, 1);
    }

    #[test]
    fn each_broken_promise_is_named() {
        let history = history(&[(1, "a", true), (2, "b", true), (3, "c", true)]);
        let verdict = judge(&history, &rows(&[(2, "x"), (3, "c"), (3, "c"), (9, "z")]));
        assert_eq!(verdict.lost, [1]);
        assert_eq!(verdict.changed, [2]);
        assert_eq!(verdict.repeated, [3]);
        assert_eq!(verdict.invented, [9]);
        assert!(!verdict.kept());
    }

    #[test]
    fn nothing_promised_is_not_a_pass() {
        assert!(!judge(&history(&[(1, "a", false)]), &[]).kept());
        assert!(!judge(&History::default(), &[]).kept());
    }
}
