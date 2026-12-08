//! Bad command-line arguments should fail fast with a clear message,
//! not start a server with a silently wrong setting.

use std::process::Command;

fn run(args: &[&str]) -> (bool, String) {
    let out = Command::new(env!("CARGO_BIN_EXE_kvlite"))
        .args(args)
        .output()
        .expect("run kvlite");
    (
        out.status.success(),
        String::from_utf8_lossy(&out.stderr).into_owned(),
    )
}

#[test]
fn non_numeric_id_is_rejected() {
    let (ok, err) = run(&["--cluster", "--id", "abc"]);
    assert!(!ok);
    assert!(
        err.starts_with("--id must be a whole number, got 'abc'"),
        "{err}"
    );
}

#[test]
fn flag_without_a_value_is_rejected() {
    for flag in [
        "--addr",
        "--wal",
        "--sync",
        "--id",
        "--peers",
        "--clients",
        "--data",
    ] {
        let (ok, err) = run(&[flag]);
        assert!(!ok, "{flag} with no value should fail");
        assert!(err.starts_with(&format!("{flag} needs a value")), "{err}");
    }
}

#[test]
fn flag_is_not_swallowed_as_the_previous_flags_value() {
    let (ok, err) = run(&["--wal", "--sync", "each"]);
    assert!(!ok);
    assert!(err.starts_with("--wal needs a value"), "{err}");
}

#[test]
fn bad_sync_mode_is_rejected() {
    let (ok, err) = run(&["--sync", "sometimes"]);
    assert!(!ok);
    assert!(err.starts_with("--sync takes group, each or none"), "{err}");
}
