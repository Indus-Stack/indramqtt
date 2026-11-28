use std::path::PathBuf;
use std::process::Command;

fn indra_bin() -> PathBuf {
    if let Some(built) = option_env!("CARGO_BIN_EXE_indra") {
        return PathBuf::from(built);
    }
    let exe = if cfg!(windows) { "indra.exe" } else { "indra" };
    let manifest = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    for candidate in [
        manifest.join(format!("../../target/debug/{exe}")),
        manifest.join(format!("../../target/ci-check/debug/{exe}")),
        manifest.join(format!("target/debug/{exe}")),
    ] {
        if candidate.is_file() {
            return candidate;
        }
    }
    PathBuf::from(env!("CARGO_BIN_EXE_indra"))
}

#[cfg(unix)]
fn close_stdout(cmd: &mut Command) {
    use std::os::unix::process::CommandExt;
    extern "C" {
        fn close(fd: std::os::raw::c_int) -> std::os::raw::c_int;
    }
    unsafe {
        cmd.pre_exec(|| {
            close(1);
            Ok(())
        });
    }
}

#[cfg(not(unix))]
fn close_stdout(cmd: &mut Command) {
    cmd.stdout(std::process::Stdio::null());
}

#[test]
fn test_help_with_closed_stdout_exits_zero() {
    let bin = indra_bin();
    let mut cmd = Command::new(&bin);
    cmd.arg("--help");
    cmd.stderr(std::process::Stdio::null());
    close_stdout(&mut cmd);
    let status = cmd.status().expect("run indra --help");
    assert_eq!(
        status.code(),
        Some(0),
        "running indra --help with closed stdout must exit with code 0"
    );
}

#[test]
fn test_invalid_args_with_closed_stdout_exits_four() {
    let bin = indra_bin();
    let mut cmd = Command::new(&bin);
    cmd.arg("--invalid-flag-that-does-not-exist");
    cmd.stderr(std::process::Stdio::null());
    close_stdout(&mut cmd);
    let status = cmd.status().expect("run indra with invalid flag");
    assert_eq!(
        status.code(),
        Some(4),
        "running indra with invalid arguments and closed stdout must exit with code 4"
    );
}
