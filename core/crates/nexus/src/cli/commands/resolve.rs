//! `nexus resolve <name>`: the ID behind a name, or the choices. Never a guess.

use std::process::ExitCode;

use clap::{Args, ValueEnum};
use nexus_contracts::{
    NameKind, NameNotCheckedReason, NameResolution, NameResolutionStatus, NameRoute,
};

use crate::cli::read_client::ReadClient;
use crate::cli::render::{finish, print_human, print_json};

#[derive(Debug, Clone, Copy, ValueEnum)]
pub enum KindArg {
    Person,
    Agent,
    Thread,
    Group,
    Topic,
}

impl From<KindArg> for NameKind {
    fn from(kind: KindArg) -> Self {
        match kind {
            KindArg::Person => NameKind::Person,
            KindArg::Agent => NameKind::Agent,
            KindArg::Thread => NameKind::Thread,
            KindArg::Group => NameKind::Group,
            KindArg::Topic => NameKind::Topic,
        }
    }
}

#[derive(Args, Debug)]
pub struct ResolveArgs {
    /// A name, an exact ID, or `name@computer` for a linked computer.
    pub name: String,
    /// Accept only this kind.
    #[arg(long, value_enum)]
    pub kind: Option<KindArg>,
}

/// Exit code 0 only when the name stands for exactly one identity.
pub async fn resolve(client: &ReadClient, args: ResolveArgs, json: bool) -> ExitCode {
    let resolution = match client
        .resolve_name(&args.name, args.kind.map(Into::into))
        .await
    {
        Ok(resolution) => resolution,
        Err(error) => return finish::<NameResolution>(Err(error), json),
    };
    let found = resolution.status == NameResolutionStatus::Found;
    if json {
        print_json(&resolution);
    } else if found {
        print_human(&render(&args.name, &resolution));
    } else {
        eprintln!("{}", render(&args.name, &resolution));
    }
    if found {
        ExitCode::SUCCESS
    } else {
        ExitCode::from(1)
    }
}

fn render(name: &str, resolution: &NameResolution) -> String {
    let mut lines = match resolution.status {
        NameResolutionStatus::Found => resolution.route.iter().map(line).collect(),
        NameResolutionStatus::Ambiguous => vec![format!("{name} fits more than one:")],
        NameResolutionStatus::NotFound => vec![format!("{name} not found")],
    };
    lines.extend(
        resolution
            .choices
            .iter()
            .flatten()
            .map(|choice| format!("  {}", line(choice))),
    );
    lines.extend(resolution.not_checked.iter().map(|entry| {
        let reason = match entry.reason {
            NameNotCheckedReason::Unreachable => "cannot be reached",
            NameNotCheckedReason::PersonIdNotShared => "does not share the ID of its owner",
        };
        format!("not checked: {} ({reason})", entry.name)
    }));
    lines.join("\n")
}

fn line(found: &NameRoute) -> String {
    let place = if found.node.local {
        "this computer".to_string()
    } else {
        found.node.name.clone()
    };
    format!(
        "{}  {}  {}  {place}",
        found.id,
        found.kind.token(),
        found.name
    )
}
