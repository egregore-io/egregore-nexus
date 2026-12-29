//! Pure argv parser for `codex exec` worker child processes.

use std::path::Path;

/// Stable prefix used when constructing `RuntimeSubagentSummary::id` for scanned `codex exec`
/// processes (`<prefix>-<pid>-<starttime>`).
pub const WORKER_ID_PREFIX: &str = "codex-exec";

/// Maximum display length for a `codex exec` task prompt summary.
const MAX_TASK_CHARS: usize = 160;

/// Parsed metadata from a live `codex exec` process command line.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CodexExecWorkerSpec {
    pub who: String,
    pub model: Option<String>,
    pub task: Option<String>,
}

/// Parse NUL-split `argv` for a `codex exec` worker process, ignoring `codex app-server` and
/// interactive TUI invocations.
pub fn parse_codex_exec_cmdline(argv: &[String]) -> Option<CodexExecWorkerSpec> {
    let mut idx = codex_arg_start(argv)?;
    let mut seen_exec = false;
    let mut model: Option<String> = None;
    let mut cd_dir: Option<String> = None;
    let mut task: Option<String> = None;
    let mut after_double_dash = false;

    while idx < argv.len() {
        let arg = argv[idx].as_str();
        idx += 1;

        if after_double_dash {
            if seen_exec && task.is_none() {
                task = clean_task(arg);
            }
            continue;
        }

        if arg == "--" {
            after_double_dash = true;
            continue;
        }

        if let Some(val) = parse_flag_value(arg, &["-m", "--model"], argv, &mut idx) {
            if !val.is_empty() {
                model = Some(val);
            }
            continue;
        }

        if let Some(val) = parse_flag_value(arg, &["-C", "--cd"], argv, &mut idx) {
            if !val.is_empty() {
                cd_dir = Some(val);
            }
            continue;
        }

        if is_other_value_flag(arg) {
            // Consume the flag's value if it was passed as a separate argv element.
            if !arg.contains('=') && idx < argv.len() {
                idx += 1;
            }
            continue;
        }

        if arg.starts_with('-') {
            continue;
        }

        if !seen_exec {
            if arg == "exec" {
                seen_exec = true;
                continue;
            }
            // Any other subcommand (e.g. `app-server`, `resume`, `login`) is not a `codex exec` worker.
            return None;
        }

        if task.is_none() {
            task = clean_task(arg);
        }
    }

    if !seen_exec {
        return None;
    }

    let dir_label = cd_dir.as_deref().and_then(|dir| {
        let trimmed = dir.trim();
        if trimmed.is_empty() || trimmed == "." {
            return None;
        }
        Path::new(trimmed)
            .file_name()
            .and_then(|name| name.to_str())
            .map(str::trim)
            .filter(|name| !name.is_empty() && *name != "." && *name != "..")
            .map(str::to_owned)
    });

    let who = match dir_label {
        Some(dir) => format!("codex exec ({dir})"),
        None => "codex exec".to_string(),
    };

    Some(CodexExecWorkerSpec { who, model, task })
}

fn codex_arg_start(argv: &[String]) -> Option<usize> {
    let first = argv.first()?.as_str();
    let bin = basename(first)?;
    if bin == "codex" {
        return Some(1);
    }
    if matches!(bin, "node" | "nodejs" | "bun") {
        let mut idx = 1;
        while idx < argv.len() && argv[idx].starts_with('-') {
            idx += 1;
        }
        let script = argv.get(idx)?.as_str();
        let script_name = basename(script)?;
        if matches!(
            script_name,
            "codex" | "codex.js" | "codex.mjs" | "codex.cjs"
        ) {
            return Some(idx + 1);
        }
    }
    None
}

fn basename(token: &str) -> Option<&str> {
    let trimmed = token.trim();
    if trimmed.is_empty() {
        return None;
    }
    Path::new(trimmed)
        .file_name()
        .and_then(|name| name.to_str())
}

fn parse_flag_value(arg: &str, names: &[&str], argv: &[String], idx: &mut usize) -> Option<String> {
    for &name in names {
        if arg == name {
            if *idx < argv.len() {
                let val = argv[*idx].trim().to_string();
                *idx += 1;
                return Some(val);
            }
            return Some(String::new());
        }
        if name.starts_with("--") {
            if let Some(rest) = arg.strip_prefix(name).and_then(|r| r.strip_prefix('=')) {
                return Some(rest.trim().to_string());
            }
        } else if name.len() == 2 && arg.starts_with(name) && arg.len() > 2 {
            return Some(arg[2..].trim().to_string());
        }
    }
    None
}

fn is_other_value_flag(arg: &str) -> bool {
    const VALUE_FLAGS: &[&str] = &[
        "-c",
        "--config",
        "-s",
        "--sandbox",
        "-a",
        "--ask-for-approval",
        "-p",
        "--profile",
        "-i",
        "--image",
        "-o",
        "--output-last-message",
        "--output-schema",
        "--add-dir",
        "--color",
        "--local-provider",
        "--enable",
        "--disable",
    ];
    VALUE_FLAGS.iter().any(|&flag| {
        arg == flag
            || (flag.starts_with("--")
                && arg
                    .strip_prefix(flag)
                    .is_some_and(|rest| rest.starts_with('=')))
    })
}

fn clean_task(raw: &str) -> Option<String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() || trimmed == "-" {
        return None;
    }
    let collapsed = trimmed.split_whitespace().collect::<Vec<_>>().join(" ");
    if collapsed.is_empty() || collapsed == "-" {
        return None;
    }
    if collapsed.chars().count() <= MAX_TASK_CHARS {
        return Some(collapsed);
    }
    let mut truncated: String = collapsed.chars().take(MAX_TASK_CHARS - 1).collect();
    truncated.push('…');
    Some(truncated)
}
