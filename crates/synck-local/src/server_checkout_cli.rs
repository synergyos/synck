//! Commands in a server checkout (`synck checkout URL`).

use std::path::{Path, PathBuf};
use std::process::ExitCode;

use serde_json::json;
use synck_local::server_checkout::{
    Committed, Fetched, ServerCheckout, ServerCommit, needs_history,
};
use synck_local::{LocalError, PullOutcome};

use super::{
    Command, cli_json, open_waiting, plain_path, print_changes, print_history_commit,
    print_outcome, print_status, print_text_diff, status_json, visible,
};

type Outcome = Result<ExitCode, (LocalError, bool)>;

/// `synck checkout URL [DIR]`.
pub(super) fn checkout(
    json: bool,
    url: &str,
    directory: &Path,
    include: &[String],
    author: &str,
) -> Outcome {
    let token = std::env::var("SYNCK_TOKEN").map_err(|_| {
        (
            LocalError::Invalid("give the server token in SYNCK_TOKEN".into()),
            false,
        )
    })?;
    let checkout = synck_local::server_checkout::checkout(url, &token, directory, author, include)
        .map_err(|error| (error, false))?;
    // Later commands read the token from the checkout.
    checkout.remember_token().map_err(|error| (error, false))?;
    let paths = checkout.checkout_paths().map_err(|error| (error, false))?;
    print_outcome(
        json,
        json!({
            "kind": synck_local::server_checkout::KIND,
            "repo_id": checkout.repository_id(),
            "path": checkout.root_path(),
            "checkout_paths": paths,
        }),
        format_args!(
            "checked out {url} into {} (no history: synck clone keeps a complete copy)",
            plain_path(checkout.root_path())
        ),
    );
    Ok(ExitCode::SUCCESS)
}

/// Run `command` in the server checkout at `root`.
pub(super) fn run(
    command: Command,
    json: bool,
    root: &Path,
    current: PathBuf,
    align_change_markers: bool,
) -> Outcome {
    let checkout = open_waiting(|| ServerCheckout::open(root)).map_err(|error| (error, false))?;
    let failed = |error| (error, false);
    let history_only = |name: &str| Err((needs_history(name, checkout.url()), false));
    match command {
        Command::Status => {
            let status = checkout.status().map_err(failed)?;
            if json {
                let mut value = status_json(&status.changes);
                value["kind"] = json!(synck_local::server_checkout::KIND);
                value["url"] = json!(checkout.url());
                value["through"] = json!(status.through);
                if let Some(own) = status.own_commits_through {
                    value["own_commits_through"] = json!(own);
                }
                if !status.conflicts.is_empty() {
                    value["conflicts"] = json!(status.conflicts);
                }
                if let Some(commit) = &status.pending_commit {
                    value["pending_commit"] = json!(commit);
                }
                if !status.fetched.is_empty() {
                    value["server_ahead"] = json!(status.fetched);
                }
                println!("{value}");
            } else {
                println!(
                    "server checkout of {} at sequence {}; no history here (synck clone keeps a complete copy)",
                    checkout.url(),
                    status.through
                );
                if let Some(own) = status.own_commits_through {
                    println!("your own commits since then reach sequence {own}");
                }
                if let Some(commit) = &status.pending_commit {
                    println!("commit {commit} is not confirmed yet; synck push sends it again");
                }
                for fetched in &status.fetched {
                    println!(
                        "server ahead under {}: {}, last fetched {}; synck pull takes them in",
                        fetched_path(&fetched.path),
                        changes(fetched.changes()),
                        fetched.fetched_at
                    );
                }
                print_status(&status.changes, align_change_markers);
                for conflict in &status.conflicts {
                    match &conflict.theirs {
                        Some(theirs) => println!(
                            "conflict: {} (the repository's version is {}); synck resolve when done",
                            visible(&conflict.path),
                            visible(theirs)
                        ),
                        None => println!(
                            "conflict: {}; remove the markers, then synck resolve",
                            visible(&conflict.path)
                        ),
                    }
                }
            }
        }
        Command::Info => {
            let status = checkout.status().map_err(failed)?;
            print_outcome(
                json,
                json!({
                    "kind": synck_local::server_checkout::KIND,
                    "url": checkout.url(),
                    "repo_id": checkout.repository_id(),
                    "author": checkout.author(),
                    "through": status.through,
                    "checkout_paths": checkout.checkout_paths().map_err(failed)?,
                }),
                format_args!(
                    "server checkout of {}\nrepo_id {}\nauthor {}\nthrough {}",
                    checkout.url(),
                    checkout.repository_id(),
                    checkout.author(),
                    status.through
                ),
            );
        }
        Command::Diff { revisions } if revisions.is_empty() => {
            let entries = checkout.diff(&current, &[]).map_err(failed)?;
            if json {
                println!(
                    "{}",
                    json!({
                        "schema_version": cli_json::SCHEMA_VERSION,
                        "entries": entries.iter().map(cli_json::text_diff_entry).collect::<Vec<_>>(),
                    })
                );
            } else {
                for entry in &entries {
                    print_text_diff(entry);
                }
            }
        }
        Command::Diff { .. } => return history_only("diff REVISION REVISION"),
        Command::Pull { include } => {
            let outcome = checkout.pull(&include).map_err(failed)?;
            print_pull(json, &outcome, &checkout.checkout_paths().map_err(failed)?);
        }
        Command::Checkout { targets, .. } => {
            let paths = super::repository_paths(&targets).map_err(failed)?;
            let outcome = checkout.add(&paths).map_err(failed)?;
            print_pull(json, &outcome, &checkout.checkout_paths().map_err(failed)?);
        }
        Command::Fetch { path } => {
            let path = path.unwrap_or_else(|| PathBuf::from("."));
            let fetched = match checkout.fetch(&current, &path) {
                Err(LocalError::Server { status }) if status == "STATE_RESET" => {
                    if !json {
                        eprintln!(
                            "synck: what this checkout may read changed on the server; synck pull reads it again"
                        );
                        if let Ok(missing) = checkout.missing_paths()
                            && !missing.is_empty()
                        {
                            eprintln!(
                                "synck: no longer served there: {}",
                                visible(&missing.join(", "))
                            );
                        }
                    }
                    return Err((LocalError::Server { status }, false));
                }
                result => result.map_err(failed)?,
            };
            print_fetched(json, &fetched);
        }
        Command::Commit {
            message,
            paths,
            dry_run,
            ..
        } => match checkout
            .commit(&current, &paths, message.as_deref(), dry_run)
            .map_err(failed)?
        {
            ServerCommit::Clean => print_outcome(
                json,
                json!({"commit_id": null}),
                format_args!("nothing to commit"),
            ),
            ServerCommit::DryRun { changes, events } => {
                if json {
                    let mut value = status_json(&changes);
                    value["events"] = json!(events);
                    println!("{value}");
                } else {
                    print_changes(&changes, align_change_markers);
                    println!(
                        "would send one commit of {events} events (one per thing set on an item)"
                    );
                }
            }
            ServerCommit::Committed(Committed {
                commit_id,
                repo_seq,
            }) => print_outcome(
                json,
                json!({"commit_id": commit_id, "repo_seq": repo_seq}),
                format_args!(
                    "committed {commit_id}{}",
                    repo_seq.map_or(String::new(), |seq| format!(" at sequence {seq}"))
                ),
            ),
        },
        Command::Push { dry_run: true } => {
            let pending = checkout.status().map_err(failed)?.pending_commit;
            print_outcome(
                json,
                json!({"pending_commit": pending}),
                format_args!(
                    "{}",
                    pending.map_or(
                        "nothing to send: a server checkout sends each commit at once".into(),
                        |commit| format!("would send {commit}")
                    )
                ),
            );
        }
        Command::Push { dry_run: false } => {
            let sent = checkout.push().map_err(failed)?;
            print_outcome(
                json,
                json!({"pushed": sent.iter().collect::<Vec<_>>()}),
                format_args!("pushed {} commits", usize::from(sent.is_some())),
            );
        }
        Command::Resolve { paths } => {
            let resolved = checkout.resolve(&current, &paths).map_err(failed)?;
            print_outcome(
                json,
                json!({"resolved": resolved}),
                format_args!("resolved {}", visible(&resolved.join(", "))),
            );
        }
        Command::Restore { path, item_seq } => {
            checkout
                .restore(&current, &path, item_seq)
                .map_err(failed)?;
            print_outcome(
                json,
                json!({"restored": path, "item_seq": item_seq}),
                format_args!("restored {}", path.display()),
            );
        }
        Command::Versions { path } => {
            let versions = checkout.versions(&current, &path).map_err(failed)?;
            if json {
                println!(
                    "{}",
                    json!({
                        "schema_version": cli_json::SCHEMA_VERSION,
                        "versions": versions.iter().map(cli_json::version_entry).collect::<Vec<_>>(),
                    })
                );
            } else {
                for version in versions {
                    println!(
                        "{} {} {} {} {}",
                        version.item_seq,
                        version.commit_id,
                        version.created_at.to_rfc3339(),
                        version.blob_id,
                        version.size
                    );
                }
            }
        }
        Command::History { path } => {
            let commits = checkout.history(&current, &path).map_err(failed)?;
            if json {
                println!(
                    "{}",
                    json!({
                        "schema_version": cli_json::SCHEMA_VERSION,
                        "commits": commits.iter().map(cli_json::history_commit).collect::<Vec<_>>(),
                    })
                );
            } else {
                for commit in commits {
                    print_history_commit(&commit, align_change_markers);
                }
            }
        }
        Command::Log { .. } => return history_only("log"),
        Command::Show { .. } => return history_only("show"),
        Command::CatEvent { .. } => return history_only("cat-event"),
        Command::Compare { .. } => return history_only("compare"),
        Command::RestoreTree { .. } => return history_only("restore-tree"),
        Command::Revert { .. } => return history_only("revert"),
        Command::Recover { .. } => return history_only("recover"),
        Command::Deleted => return history_only("deleted"),
        Command::Withdrawn { .. } => return history_only("withdrawn"),
        Command::Export { .. } => return history_only("export"),
        Command::ExportTree { .. } => return history_only("export-tree"),
        Command::Fsck { .. } => return history_only("fsck"),
        Command::Storage { .. } => return history_only("storage"),
        Command::Gc => return history_only("gc"),
        Command::Archive { .. } => return history_only("archive"),
        Command::Duplicate { .. } => return history_only("duplicate"),
        Command::Adopt { .. } => return history_only("adopt"),
        Command::Version { .. } => return history_only("version"),
        _ => {
            return Err((
                LocalError::Invalid(
                    "a server checkout does not run this command; use synck clone URL for a complete copy"
                        .into(),
                ),
                false,
            ));
        }
    }
    Ok(ExitCode::SUCCESS)
}

fn fetched_path(path: &str) -> String {
    if path.is_empty() {
        "the checkout".into()
    } else {
        visible(path)
    }
}

fn print_fetched(json: bool, fetched: &Fetched) {
    if json {
        let mut value = json!(fetched);
        value["schema_version"] = json!(cli_json::SCHEMA_VERSION);
        println!("{value}");
        return;
    }
    let path = fetched_path(&fetched.path);
    let own = fetched
        .own_commits_through
        .map_or(String::new(), |own| format!("; yours through {own}"));
    if fetched.changes() == 0 {
        println!(
            "{path}: no changes on the server since sequence {}{}",
            fetched.base,
            fetched
                .own_commits_through
                .map_or(String::new(), |own| format!(
                    " but your own commits (through {own})"
                ))
        );
        return;
    }
    println!(
        "{path}: {} on the server since sequence {} (now {}{own})",
        changes(fetched.changes()),
        fetched.base,
        fetched.through
    );
    for (heading, paths) in [
        ("changed on the server:", &fetched.server),
        ("changed here and on the server:", &fetched.both),
    ] {
        if !paths.is_empty() {
            println!("{heading}");
            for path in paths {
                println!("  {}", visible(path));
            }
        }
    }
    if !fetched.added.is_empty() || !fetched.removed.is_empty() {
        println!("added or removed on the server:");
        for path in &fetched.added {
            println!("  added {}", visible(path));
        }
        for path in &fetched.removed {
            println!("  removed {}", visible(path));
        }
    }
}

fn print_pull(json: bool, outcome: &PullOutcome, paths: &[String]) {
    print_outcome(
        json,
        json!({
            "from_repo_seq": outcome.from_repo_seq,
            "to_repo_seq": outcome.to_repo_seq,
            "updated": outcome.updated,
            "removed": outcome.removed,
            "conflicts": outcome.conflicts,
            "kept": outcome.kept,
            "lost_paths": outcome.lost,
            "checkout_paths": paths,
        }),
        format_args!(
            "{}",
            if outcome.updated.is_empty() && outcome.removed.is_empty() {
                format!("up to date at sequence {}", outcome.to_repo_seq)
            } else {
                format!(
                    "updated {} and removed {} paths to sequence {}",
                    outcome.updated.len(),
                    outcome.removed.len(),
                    outcome.to_repo_seq
                )
            }
        ),
    );
    if !json && !outcome.lost.is_empty() {
        println!(
            "no longer checked out, as the server no longer serves them: {}",
            visible(&outcome.lost.join(", "))
        );
    }
    if !json && !outcome.kept.is_empty() {
        println!(
            "kept {} as new files: the server no longer serves them to you, and they hold your changes",
            visible(&outcome.kept.join(", "))
        );
    }
    if !json && !outcome.conflicts.is_empty() {
        println!(
            "conflicts in {}; edit them, then run synck resolve with their paths",
            visible(&outcome.conflicts.join(", "))
        );
    }
}

fn changes(count: usize) -> String {
    if count == 1 {
        "1 change".into()
    } else {
        format!("{count} changes")
    }
}
