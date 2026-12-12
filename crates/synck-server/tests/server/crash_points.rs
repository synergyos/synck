//! A client killed at each filesystem mutation of a clone from the server,
//! as `synck-local`'s crash matrix kills one in a local operation.
#![cfg(any(target_os = "macos", target_os = "linux"))]

use std::fs;
use std::os::unix::process::ExitStatusExt;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::{Arc, OnceLock};

use synck_server::{Server, router, tokens};

use super::common::synck_binary;

const SIGKILL: i32 = 9;

/// `synck-local`'s interposer: it kills the process at the
/// `SYNCK_CRASH_AT`th filesystem mutation.
fn interposer() -> &'static Path {
    static LIBRARY: OnceLock<PathBuf> = OnceLock::new();
    LIBRARY.get_or_init(|| {
        let output = PathBuf::from(env!("CARGO_TARGET_TMPDIR")).join("libcrash_points");
        let status = Command::new(std::env::var("RUSTC").unwrap_or_else(|_| "rustc".to_string()))
            .args([
                "--edition=2024",
                "--crate-type=cdylib",
                "-Cpanic=abort",
                "-o",
            ])
            .arg(&output)
            .arg(concat!(
                env!("CARGO_MANIFEST_DIR"),
                "/../synck-local/tests/crash_points/interposer.rs"
            ))
            .status()
            .unwrap();
        assert!(status.success());
        output
    })
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn remote_clone_retries_after_death_during_metadata_bootstrap() {
    let directory = tempfile::tempdir().unwrap();
    let root = directory.path();
    let origin = root.join("origin");
    let repo_id = synck_local::init(&origin, "owner").await.unwrap();
    let state = root.join("state");
    synck_server::init(&state).unwrap();
    let token = tokens::add(&state, "laptop", tokens::Access::Read, &[repo_id.clone()]).unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!(
        "http://{}/v2/repositories/{repo_id}",
        listener.local_addr().unwrap()
    );
    let server = Server::open(&state, &[origin]).unwrap();
    let running = tokio::spawn(async move {
        axum::serve(listener, router(Arc::new(server)))
            .await
            .unwrap()
    });
    let variable = if cfg!(target_os = "macos") {
        "DYLD_INSERT_LIBRARIES"
    } else {
        "LD_PRELOAD"
    };
    let destination = root.join("clone");
    let clone = |crash_at: Option<usize>| {
        let mut command = Command::new(synck_binary());
        command
            .current_dir(root)
            .env("SYNCK_TOKEN", &token)
            .args(["clone", &url, "clone", "--author", "laptop"]);
        if let Some(crash_at) = crash_at {
            command
                .env(variable, interposer())
                .env("SYNCK_CRASH_AT", crash_at.to_string());
        }
        command.output().unwrap()
    };
    for point in 1..=16 {
        let killed = clone(Some(point));
        assert_eq!(
            killed.status.signal(),
            Some(SIGKILL),
            "point {point}: {}",
            String::from_utf8_lossy(&killed.stderr)
        );
        let retried = clone(None);
        assert!(
            retried.status.success(),
            "retry after point {point}: {}",
            String::from_utf8_lossy(&retried.stderr)
        );
        // A retried clone leaves nothing of the killed one behind.
        let mut names: Vec<_> = fs::read_dir(root)
            .unwrap()
            .map(|entry| entry.unwrap().file_name())
            .collect();
        names.sort();
        assert_eq!(names, ["clone", "origin", "state"], "point {point}");
        assert!(!destination.join(".synck-clone").exists(), "point {point}");
        fs::remove_dir_all(&destination).unwrap();
    }
    running.abort();
}
