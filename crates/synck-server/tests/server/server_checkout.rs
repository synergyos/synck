//! `synck checkout URL`: a server checkout without history, through the
//! `synck` binary against a real server on loopback.

use std::path::Path;

use serde_json::{Value, json as value};

use super::clients::{fixture, json, ok, synck};
use super::end_to_end::{Proxy, kill, spawn};

fn read(path: impl AsRef<Path>) -> String {
    std::fs::read_to_string(path).unwrap()
}

fn error(directory: &Path, token: &str, arguments: &[&str]) -> Value {
    let mut arguments = arguments.to_vec();
    arguments.insert(0, "--json");
    let output = synck(directory, token, &arguments);
    assert!(!output.status.success(), "{arguments:?} succeeded");
    serde_json::from_slice::<Value>(&output.stderr).unwrap()["error"].clone()
}

#[tokio::test]
async fn a_server_checkout_merges_commits_and_refuses_over_a_newer_change() {
    let fixture = fixture().await;
    let token = &fixture.writer;
    let laptop = fixture.clone("laptop", false);
    std::fs::create_dir_all(laptop.join("docs")).unwrap();
    std::fs::create_dir_all(laptop.join("other")).unwrap();
    std::fs::write(laptop.join("docs/plan.txt"), "one\ntwo\nthree\n").unwrap();
    std::fs::write(laptop.join("other/notes.txt"), "elsewhere\n").unwrap();
    ok(&laptop, token, &["commit", "-m", "Add the plan"]);

    let work = fixture.parent.path().join("work");
    let arguments = [
        "checkout",
        &fixture.url,
        work.to_str().unwrap(),
        "--include",
        "docs",
        "--author",
        "agent",
    ];
    ok(fixture.parent.path(), token, &arguments);
    assert_eq!(read(work.join("docs/plan.txt")), "one\ntwo\nthree\n");
    assert!(!work.join("brief.txt").exists() && !work.join("other").exists());
    assert_eq!(json(&work, token, &["status"])["kind"], "server_checkout");
    let refused = error(&work, token, &["log"]);
    assert_eq!(refused["kind"], "INVALID");
    assert!(refused["message"].as_str().unwrap().contains("synck clone"));

    // Each side changes its own line; the pull merges them.
    std::fs::write(work.join("docs/plan.txt"), "ONE\ntwo\nthree\n").unwrap();
    std::fs::write(laptop.join("docs/plan.txt"), "one\ntwo\nTHREE\n").unwrap();
    ok(&laptop, token, &["commit", "-m", "Shout three"]);
    ok(&work, token, &["pull"]);
    assert_eq!(read(work.join("docs/plan.txt")), "ONE\ntwo\nTHREE\n");

    let commit_id = json(&work, token, &["commit", "-m", "Shout one"])["commit_id"].clone();
    assert!(commit_id.is_string());
    assert!(
        json(&work, token, &["status"])["changes"]
            .as_array()
            .unwrap()
            .is_empty()
    );
    ok(&laptop, token, &["pull"]);
    assert_eq!(read(laptop.join("docs/plan.txt")), "ONE\ntwo\nTHREE\n");
    assert_eq!(
        json(&laptop, token, &["log", "-n", "1"])["commits"][0]["commit_id"],
        commit_id
    );

    // A change the checkout has not read refuses the commit and keeps the edit.
    std::fs::write(laptop.join("docs/plan.txt"), "ONE\ntwo\nTres\n").unwrap();
    ok(&laptop, token, &["commit", "-m", "Spanish three"]);
    std::fs::write(work.join("docs/plan.txt"), "Uno\ntwo\nTHREE\n").unwrap();
    assert_eq!(
        error(&work, token, &["commit", "-m", "Spanish one"])["kind"],
        "CONFLICT"
    );
    assert_eq!(read(work.join("docs/plan.txt")), "Uno\ntwo\nTHREE\n");

    // Widening keeps the edit and merges it with the newer change.
    ok(&work, token, &["checkout", "other"]);
    assert_eq!(read(work.join("other/notes.txt")), "elsewhere\n");
    assert_eq!(read(work.join("docs/plan.txt")), "Uno\ntwo\nTres\n");
    ok(&work, token, &["commit", "-m", "Spanish one"]);
    ok(&laptop, token, &["pull"]);
    assert_eq!(read(laptop.join("docs/plan.txt")), "Uno\ntwo\nTres\n");
}

#[tokio::test]
async fn checkout_adds_a_path_and_fetch_lists_server_changes_without_writing() {
    let fixture = fixture().await;
    let token = &fixture.writer;
    let laptop = fixture.clone("laptop", false);
    std::fs::create_dir_all(laptop.join("docs")).unwrap();
    std::fs::create_dir_all(laptop.join("other")).unwrap();
    std::fs::write(laptop.join("docs/theirs.txt"), "one\n").unwrap();
    std::fs::write(laptop.join("docs/both.txt"), "one\ntwo\nthree\n").unwrap();
    std::fs::write(laptop.join("other/notes.txt"), "elsewhere\n").unwrap();
    ok(&laptop, token, &["commit", "-m", "Add the files"]);
    let work = fixture.parent.path().join("work");
    let arguments = [
        "checkout",
        &fixture.url,
        work.to_str().unwrap(),
        "--include",
        "other",
        "--author",
        "agent",
    ];
    ok(fixture.parent.path(), token, &arguments);
    ok(&work, token, &["checkout", "docs"]);
    assert_eq!(read(work.join("docs/theirs.txt")), "one\n");

    std::fs::write(laptop.join("docs/theirs.txt"), "ONE\n").unwrap();
    std::fs::write(laptop.join("docs/both.txt"), "one\ntwo\nTHREE\n").unwrap();
    std::fs::write(laptop.join("docs/new.txt"), "new\n").unwrap();
    std::fs::write(laptop.join("other/notes.txt"), "not fetched\n").unwrap();
    ok(&laptop, token, &["commit", "-m", "Change docs"]);
    std::fs::write(work.join("docs/both.txt"), "ONE\ntwo\nthree\n").unwrap();

    let fetched = json(&work.join("docs"), token, &["fetch"]);
    assert_eq!(
        (
            &fetched["path"],
            &fetched["server"],
            &fetched["both"],
            &fetched["added"],
            &fetched["removed"]
        ),
        (
            &value!("docs"),
            &value!(["docs/theirs.txt"]),
            &value!(["docs/both.txt"]),
            &value!(["docs/new.txt"]),
            &value!([])
        )
    );
    assert_eq!(read(work.join("docs/theirs.txt")), "one\n");
    assert!(!work.join("docs/new.txt").exists());
    assert_eq!(
        json(&work, token, &["status"])["server_ahead"][0]["path"],
        "docs"
    );

    ok(&work, token, &["pull"]);
    assert_eq!(read(work.join("docs/both.txt")), "ONE\ntwo\nTHREE\n");
    assert!(json(&work, token, &["status"])["server_ahead"].is_null());
}

#[tokio::test]
async fn a_commit_killed_before_its_answer_is_finished_by_the_next_command() {
    let mut fixture = fixture().await;
    let proxy = Proxy::start(fixture.address());
    fixture.url = fixture
        .url
        .replace(&fixture.address().to_string(), &proxy.address.to_string());
    let token = fixture.writer.clone();
    let work = fixture.parent.path().join("work");
    let arguments = [
        "checkout",
        &fixture.url,
        work.to_str().unwrap(),
        "--author",
        "agent",
    ];
    ok(fixture.parent.path(), &token, &arguments);
    std::fs::write(work.join("brief.txt"), "second draft\n").unwrap();

    // The first submission answers OBJECTS_MISSING; the second is accepted.
    proxy.arm(b"/sync/proposals HTTP/1.1", 1);
    let commit = spawn(&work, &token, &["commit", "-m", "Revise the brief"]);
    proxy.wait_swallowed();
    kill(commit);
    assert!(json(&work, &token, &["status"])["pending_commit"].is_string());

    ok(&work, &token, &["pull"]);
    let status = json(&work, &token, &["status"]);
    assert!(status["pending_commit"].is_null());
    assert!(status["changes"].as_array().unwrap().is_empty());
    ok(&fixture.origin, "", &["pull"]);
    assert_eq!(read(fixture.origin.join("brief.txt")), "second draft\n");
    let log = ok(&fixture.origin, "", &["log"]);
    assert_eq!(log.matches("Revise the brief").count(), 1);
}

/// A `STATE_RESET` refusal: 409 with code 14.
const STATE_RESET: &[u8] = b"HTTP/1.1 409 Conflict\r\ncontent-type: application/octet-stream\r\n\
content-length: 1\r\nconnection: close\r\n\r\n\x0e";

#[tokio::test]
async fn a_state_reset_drops_what_is_no_longer_served_and_keeps_local_changes() {
    let mut fixture = fixture().await;
    let proxy = Proxy::start(fixture.address());
    fixture.url = fixture
        .url
        .replace(&fixture.address().to_string(), &proxy.address.to_string());
    let token = &fixture.writer.clone();
    let laptop = fixture.clone("laptop", false);
    std::fs::create_dir_all(laptop.join("docs")).unwrap();
    std::fs::create_dir_all(laptop.join("other")).unwrap();
    std::fs::write(laptop.join("docs/gone.txt"), "gone\n").unwrap();
    std::fs::write(laptop.join("docs/edited.txt"), "edited\n").unwrap();
    std::fs::write(laptop.join("other/new.txt"), "new\n").unwrap();
    ok(&laptop, token, &["commit", "-m", "Add the files"]);
    let work = fixture.parent.path().join("work");
    let arguments = [
        "checkout",
        &fixture.url,
        work.to_str().unwrap(),
        "--include",
        "docs",
        "--author",
        "agent",
    ];
    ok(fixture.parent.path(), token, &arguments);
    std::fs::write(work.join("docs/edited.txt"), "edited here\n").unwrap();

    // Moves stand in for rights that change: after the reset, docs no longer
    // holds two files and holds a new one.
    for (from, to) in [
        ("docs/gone.txt", "other/gone.txt"),
        ("docs/edited.txt", "other/edited.txt"),
        ("other/new.txt", "docs/new.txt"),
    ] {
        ok(&laptop, token, &["mv", from, to, "-m", "Reshuffle"]);
    }
    proxy.arm_reply(b"/sync/state HTTP/1.1", 0, STATE_RESET);
    let pulled = json(&work, token, &["pull"]);
    assert_eq!(pulled["kept"], value!(["docs/edited.txt"]));
    assert!(!work.join("docs/gone.txt").exists());
    assert_eq!(read(work.join("docs/edited.txt")), "edited here\n");
    assert_eq!(read(work.join("docs/new.txt")), "new\n");
    let changes = &json(&work, token, &["status"])["changes"];
    assert_eq!(changes.as_array().unwrap().len(), 1);
    assert_eq!(
        (&changes[0]["kind"], &changes[0]["path"]),
        (&value!("ADD"), &value!("docs/edited.txt"))
    );
}
