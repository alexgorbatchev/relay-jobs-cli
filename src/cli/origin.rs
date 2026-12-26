//! Which coding-agent session submits a job.
//!
//! Jobs start without the client's environment, so nothing on a worker could tell whose
//! work they are. This one label travels with them instead.

use crate::job::model::ORIGIN;
use std::env;

/// The label for this client: its own session, or the one its job was given.
pub(super) fn origin() -> Option<String> {
    describe(|name| match name {
        "CODEX_SESSION_ID" => env::var("CODEX_SESSION_ID").ok(),
        "CODEX_THREAD_ID" => env::var("CODEX_THREAD_ID").ok(),
        "CLAUDECODE" => env::var("CLAUDECODE").ok(),
        "CLAUDE_CODE_SESSION_ID" => env::var("CLAUDE_CODE_SESSION_ID").ok(),
        "ANTIGRAVITY_CONVERSATION_ID" => env::var("ANTIGRAVITY_CONVERSATION_ID").ok(),
        "AI_AGENT" => env::var("AI_AGENT").ok(),
        "T3CODE_THREAD_ID" => env::var("T3CODE_THREAD_ID").ok(),
        _ => env::var(ORIGIN).ok(),
    })
}

fn describe(variable: impl Fn(&str) -> Option<String>) -> Option<String> {
    let value = |name: &str| variable(name).filter(|value| plain(value));
    let (agent, session) =
        if let Some(session) = value("CODEX_SESSION_ID").or_else(|| value("CODEX_THREAD_ID")) {
            (Some("codex".to_owned()), Some(session))
        } else if value("CLAUDECODE").is_some() {
            (Some("claude".to_owned()), value("CLAUDE_CODE_SESSION_ID"))
        } else if let Some(session) = value("ANTIGRAVITY_CONVERSATION_ID") {
            (Some("antigravity".to_owned()), Some(session))
        } else {
            (value("AI_AGENT"), None)
        };
    let fields = [
        ("agent", agent),
        ("session", session),
        ("thread", value("T3CODE_THREAD_ID")),
    ];
    let label = fields
        .into_iter()
        .filter_map(|(name, value)| Some(format!("{name}={}", value?)))
        .collect::<Vec<_>>()
        .join(";");
    if label.is_empty() {
        variable(ORIGIN).filter(|label| !label.is_empty())
    } else {
        Some(label)
    }
}

/// Names and IDs only, so the label cannot carry anything else.
fn plain(value: &str) -> bool {
    (1..=128).contains(&value.len())
        && value
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || "-_.:".contains(c))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn label(variables: &[(&str, &str)]) -> Option<String> {
        describe(|name| {
            variables
                .iter()
                .find(|(known, _)| *known == name)
                .map(|(_, value)| (*value).to_owned())
        })
    }

    #[test]
    fn names_the_session_that_submits() {
        for (variables, expected) in [
            (
                &[
                    ("CLAUDECODE", "1"),
                    ("CLAUDE_CODE_SESSION_ID", "s-1"),
                    ("T3CODE_THREAD_ID", "t-1"),
                ][..],
                Some("agent=claude;session=s-1;thread=t-1"),
            ),
            (&[("CLAUDECODE", "1")], Some("agent=claude")),
            (
                &[("CODEX_THREAD_ID", "c-1"), ("CLAUDECODE", "1")],
                Some("agent=codex;session=c-1"),
            ),
            (
                &[("ANTIGRAVITY_CONVERSATION_ID", "a-1")],
                Some("agent=antigravity;session=a-1"),
            ),
            (&[("AI_AGENT", "amp")], Some("agent=amp")),
            (&[("T3CODE_THREAD_ID", "t-1")], Some("thread=t-1")),
            (&[("AI_AGENT", "two words; x=1")], None),
            // A job that submits another one passes its own label on.
            (&[(ORIGIN, "agent=codex")], Some("agent=codex")),
            (&[(ORIGIN, "")], None),
            (&[], None),
        ] {
            assert_eq!(label(variables).as_deref(), expected, "{variables:?}");
        }
    }
}
