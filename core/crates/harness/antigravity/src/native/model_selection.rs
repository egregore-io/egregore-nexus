//! Model choices from the installed CLI and confirmation from its live status.

use serde_json::{json, Value};
use std::time::Duration;

pub const CONFIRMATION_SOURCE: &str = "antigravity.native.model_footer";

const EFFORTS: &[&str] = &["xhigh", "high", "medium", "low", "max", "minimal"];

#[derive(Clone, Debug)]
pub struct Selection {
    pub model_id: String,
    pub effort: String,
    slug: String,
    label: String,
}

impl Selection {
    pub fn command(&self) -> String {
        format!("/model {}", self.slug)
    }

    pub fn shows_command(&self, pane: &str) -> bool {
        let mut lines = pane
            .lines()
            .map(str::trim)
            .filter(|line| !line.is_empty())
            .rev();
        let Some(footer) = lines.next() else {
            return false;
        };
        let Some((mode, _)) = footer
            .rsplit_once(" · ")
            .and_then(|(left, _)| left.rsplit_once(" · "))
        else {
            return false;
        };
        if !known_mode(mode) || lines.next() != Some("↑/↓ Navigate · enter Select · tab Complete")
        {
            return false;
        }
        let Some(suggestion) = lines.next().and_then(|line| line.strip_prefix("> ")) else {
            return false;
        };
        let Some(rest) = suggestion.strip_prefix(&self.display_name()) else {
            return false;
        };
        let command = self.command();
        rest.trim() == self.slug
            && lines.next().is_some_and(border)
            && lines.next().and_then(|line| line.strip_prefix("> ")) == Some(command.as_str())
            && lines.next().is_some_and(border)
    }

    pub fn command_focused(&self, rows: &[String], row: u16, col: u16) -> bool {
        let row = usize::from(row);
        let expected = format!("> {}", self.command());
        // The command is ASCII, so its byte length is the cursor's terminal column.
        usize::from(col) == expected.len()
            && rows
                .get(row)
                .is_some_and(|line| line.trim_end() == expected)
            && row
                .checked_sub(1)
                .and_then(|index| rows.get(index))
                .is_some_and(|line| border(line.trim_end()))
            && rows
                .get(row + 1)
                .is_some_and(|line| border(line.trim_end()))
    }

    pub fn shows_confirmation(&self, pane: &str) -> bool {
        let expected = format!("Model set to {}", self.display_name());
        self.matches_footer(pane)
            && pane.lines().any(|line| {
                line.trim()
                    .strip_prefix('⎿')
                    .is_some_and(|line| line.trim() == expected)
            })
    }

    fn display_name(&self) -> String {
        let mut effort = self.effort.clone();
        effort[0..1].make_ascii_uppercase();
        if effort == "Xhigh" {
            effort = "XHigh".into();
        }
        format!("{} ({effort})", self.label)
    }

    pub fn matches_footer(&self, pane: &str) -> bool {
        let Some(footer) = pane.lines().rev().find(|line| !line.trim().is_empty()) else {
            return false;
        };
        let mut segments = footer.trim().rsplitn(3, " · ");
        segments.next() == Some(self.effort.as_str())
            && segments.next() == Some(self.label.as_str())
            && segments.next().is_some_and(known_mode)
    }
}

/// Recognize only the native model picker with its Search field focused.
pub fn picker_search_focused(pane: &str, rows: &[String], cursor_row: u16) -> bool {
    rows.get(usize::from(cursor_row))
        .is_some_and(|line| line.trim() == "Search:")
        && shows_picker(pane)
}

pub fn shows_picker(pane: &str) -> bool {
    let mut picker = false;
    let mut saw_search = false;
    for line in pane.lines().map(str::trim) {
        match line {
            "Switch Model" => {
                picker = true;
                saw_search = false;
            }
            "Search:" if picker => saw_search = true,
            _ if saw_search && line.starts_with("Keyboard:") => {
                return line.contains("enter Select") && line.contains("esc Go Back");
            }
            _ => {}
        }
    }
    false
}

fn known_mode(prefix: &str) -> bool {
    matches!(
        prefix.split_whitespace().last(),
        Some("auto" | "default" | "plan" | "accept-edits")
    )
}

fn border(line: &str) -> bool {
    line.starts_with("────────") && line.chars().all(|ch| ch == '─')
}

pub struct ModelCatalog(Vec<Selection>);

impl ModelCatalog {
    pub fn parse(stdout: &str) -> Option<Self> {
        if stdout.len() > 64 * 1024 {
            return None;
        }
        let mut entries = Vec::<Selection>::new();
        for line in stdout.lines() {
            let Some((slug, label)) = line.split_once('\t') else {
                continue;
            };
            let Some((base, effort)) = slug.rsplit_once('-') else {
                continue;
            };
            let Some((name, suffix)) = label.rsplit_once(" (") else {
                continue;
            };
            if base.is_empty()
                || slug.len() > 100
                || !slug.chars().all(|ch| {
                    ch.is_ascii_lowercase() || ch.is_ascii_digit() || matches!(ch, '-' | '.')
                })
                || !EFFORTS.contains(&effort)
                || !suffix
                    .strip_suffix(')')
                    .is_some_and(|level| level.eq_ignore_ascii_case(effort))
                || name.is_empty()
                || name.len() > 100
                || name.chars().any(char::is_control)
            {
                continue;
            }
            if entries
                .iter()
                .any(|entry| entry.model_id == base && entry.effort == effort)
            {
                return None;
            }
            entries.push(Selection {
                model_id: base.to_owned(),
                effort: effort.to_owned(),
                slug: slug.to_owned(),
                label: name.to_owned(),
            });
        }
        (!entries.is_empty() && entries.len() <= 256).then_some(Self(entries))
    }

    pub fn select(&self, model: &str, effort: Option<&str>) -> Option<Selection> {
        self.0
            .iter()
            .find(|entry| {
                entry.model_id == model && effort.is_none_or(|effort| entry.effort == effort)
            })
            .cloned()
    }

    /// Match the live `agy` terminal footer line (e.g. `auto · Gemini 4 Neon · medium`) against
    /// the discovered model catalog. Returns `Some` only on a unique match.
    pub fn match_footer(&self, pane: &str) -> Option<&Selection> {
        let mut matched: Option<&Selection> = None;
        for entry in &self.0 {
            if entry.matches_footer(pane) {
                if matched.is_some() {
                    return None;
                }
                matched = Some(entry);
            }
        }
        matched
    }

    pub fn json(&self) -> Value {
        let mut options = Vec::new();
        let mut seen = std::collections::HashSet::new();
        for entry in &self.0 {
            if !seen.insert(&entry.model_id) {
                continue;
            }
            let efforts: Vec<_> = self
                .0
                .iter()
                .filter(|other| other.model_id == entry.model_id)
                .map(|other| &other.effort)
                .collect();
            let effort_availability = if !efforts.is_empty() {
                "available"
            } else {
                "unsupported"
            };
            options.push(json!({
                "modelId": entry.model_id,
                "name": entry.label,
                "efforts": efforts,
                "effortAvailability": effort_availability,
            }));
        }
        json!({
            "source": "antigravity.cli.models",
            "options": options,
            "effortAvailability": "available",
            "globalDefaultRisk": true
        })
    }
}

/// Read the model catalog exposed by the installed native CLI.
pub async fn discover() -> Option<ModelCatalog> {
    let executable =
        nexus_harness_core::resolve_harness_executable_in_context(crate::HARNESS_ID, None, &[])
            .ok()?;
    let model_args = vec!["models".to_string()];
    let launch_spec = nexus_harness_core::resolve_windows_cmd_launch_spec(
        &executable.to_string_lossy(),
        &model_args,
        None,
        &[],
        cfg!(windows),
    )
    .ok()?;
    let mut command =
        tokio::process::Command::from(nexus_harness_core::build_std_command(&launch_spec));
    command
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::null())
        .kill_on_drop(true);
    #[cfg(windows)]
    command.creation_flags(0x0800_0000);
    let output = tokio::time::timeout(Duration::from_secs(12), command.output())
        .await
        .ok()?
        .ok()?;
    if !output.status.success() {
        return None;
    }
    ModelCatalog::parse(std::str::from_utf8(&output.stdout).ok()?)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn match_footer_reads_live_selected_model_and_effort() {
        let catalog = ModelCatalog::parse(
            "gemini-4-neon-medium\tGemini 4 Neon (Medium)\n\
             gemini-4-neon-high\tGemini 4 Neon (High)\n\
             gemini-4-hydrogen-low\tGemini 4 Hydrogen (Low)\n",
        )
        .expect("catalog should parse");
        let pane = "some output\n  auto · Gemini 4 Neon · medium\n";
        let matched = catalog
            .match_footer(pane)
            .expect("footer should match selected model");
        assert_eq!(matched.model_id, "gemini-4-neon");
        assert_eq!(matched.effort, "medium");
        assert!(catalog.match_footer("unrelated terminal text").is_none());
    }
}
