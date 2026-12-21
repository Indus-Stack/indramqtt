use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;

fn workspace_root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../..")
}

fn collect_matches(root: &Path, dir: &Path, needle: &str, matches: &mut Vec<String>) {
    let entries = fs::read_dir(dir).unwrap_or_else(|err| {
        panic!("failed to read directory {}: {err}", dir.display());
    });

    for entry in entries {
        let entry = entry.unwrap_or_else(|err| {
            panic!("failed to read entry in {}: {err}", dir.display());
        });
        let path = entry.path();
        let file_type = entry.file_type().unwrap_or_else(|err| {
            panic!("failed to inspect {}: {err}", path.display());
        });

        if file_type.is_dir() {
            if let Some(name) = path.file_name().and_then(|n| n.to_str()) {
                if matches!(name, ".git" | "target" | "__pycache__") {
                    continue;
                }
            }
            collect_matches(root, &path, needle, matches);
        } else if file_type.is_file() {
            if path.extension().and_then(|ext| ext.to_str()) == Some("pyc") {
                continue;
            }
            let rel = path.strip_prefix(root).unwrap_or(&path);
            if rel == Path::new("tools/check_no_v5.sh") {
                continue;
            }

            let bytes = fs::read(&path).unwrap_or_else(|err| {
                panic!("failed to read file {}: {err}", path.display());
            });
            let text = String::from_utf8_lossy(&bytes);
            for (idx, line) in text.lines().enumerate() {
                if line.contains(needle) {
                    matches.push(format!("{}:{}", rel.display(), idx + 1));
                }
            }
        }
    }
}

#[test]
fn check_no_v5_script_passes_on_crates_and_tests() {
    let root = workspace_root();
    let output = Command::new("bash")
        .arg("tools/check_no_v5.sh")
        .current_dir(&root)
        .output()
        .expect("failed to execute tools/check_no_v5.sh");

    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert_eq!(
        output.status.code(),
        Some(0),
        "tools/check_no_v5.sh failed:\nstdout:\n{stdout}\nstderr:\n{stderr}"
    );
    assert!(
        stdout.contains("OK: zero"),
        "expected stdout to contain 'OK: zero', got:\n{stdout}"
    );
}

#[test]
fn zero_legacy_api_prefix_in_docs_and_tools() {
    let root = workspace_root();
    let needle = concat!("/api/", "v5");
    let mut matches = Vec::new();

    for subdir in ["docs", "tools"] {
        let dir = root.join(subdir);
        assert!(
            dir.is_dir(),
            "expected directory {} to exist",
            dir.display()
        );
        collect_matches(&root, &dir, needle, &mut matches);
    }

    assert!(
        matches.is_empty(),
        "found forbidden legacy API prefix {needle} in docs/ or tools/:\n{}",
        matches.join("\n")
    );
}
