//! Structural regression test for `.github/workflows/release.yml` (Behaviour 1–2, DF-37).
//!
//! Reads `.github/workflows/release.yml` and `crates/broker-node/Cargo.toml` as
//! plain text (no YAML dependency). Verifies that `build-binaries` packages the
//! real `indramqtt` binary with `--locked --bin indramqtt` and `tar -czf` across
//! all four matrix targets, restricts the tag trigger, and enforces scoped
//! safeguards in `verify`, `publish-image`, `smoke-published-image`, and
//! `github-release`.

use std::env;
use std::fs;

fn release_yml() -> String {
    let manifest = env::var("CARGO_MANIFEST_DIR").expect("CARGO_MANIFEST_DIR set");
    let path = format!("{manifest}/../../.github/workflows/release.yml");
    fs::read_to_string(&path).expect("release.yml readable")
}

fn broker_node_cargo_toml() -> String {
    let manifest = env::var("CARGO_MANIFEST_DIR").expect("CARGO_MANIFEST_DIR set");
    let path = format!("{manifest}/Cargo.toml");
    fs::read_to_string(&path).expect("broker-node Cargo.toml readable")
}

fn job_block<'a>(yml: &'a str, job_name: &str) -> &'a str {
    let header = format!("\n  {job_name}:\n");
    let start = yml
        .find(&header)
        .unwrap_or_else(|| panic!("job `{job_name}` must exist in release.yml"))
        + header.len();
    let rest = &yml[start..];
    let mut offset = 0;
    for line in rest.split_inclusive('\n') {
        let trimmed = line.trim_end_matches(['\r', '\n']);
        let is_sibling_job = trimmed.starts_with("  ")
            && !trimmed.starts_with("   ")
            && trimmed.ends_with(':')
            && trimmed
                .as_bytes()
                .get(2)
                .is_some_and(|b| b.is_ascii_alphabetic());
        if is_sibling_job {
            return &rest[..offset];
        }
        offset += line.len();
    }
    rest
}

fn count_occurrences(haystack: &str, needle: &str) -> usize {
    haystack.match_indices(needle).count()
}

#[test]
fn release_yml_packages_indramqtt_not_broker_node() {
    let cargo_toml = broker_node_cargo_toml();
    let bin_section = cargo_toml
        .split("[[bin]]")
        .skip(1)
        .map(|part| part.split("\n[").next().unwrap_or(part))
        .collect::<Vec<_>>()
        .join("\n");
    assert!(
        bin_section.contains("name = \"indramqtt\""),
        "crates/broker-node/Cargo.toml must declare [[bin]] name = \"indramqtt\""
    );
    assert!(
        !bin_section.contains("name = \"broker-node\""),
        "crates/broker-node/Cargo.toml must not declare [[bin]] name = \"broker-node\""
    );

    let yml = release_yml();
    let build = job_block(&yml, "build-binaries");
    for target in [
        "x86_64-unknown-linux-gnu",
        "aarch64-unknown-linux-gnu",
        "x86_64-apple-darwin",
        "aarch64-apple-darwin",
    ] {
        let expected = format!("target/{target}/release/indramqtt");
        assert!(
            build.contains(&expected),
            "binary_path for {target} must be {expected}"
        );
        assert!(
            !build.contains(&format!("target/{target}/release/broker-node")),
            "binary_path for {target} must not name broker-node"
        );
    }
}

#[test]
fn release_yml_build_step_uses_locked_bin_indramqtt() {
    let yml = release_yml();
    let build = job_block(&yml, "build-binaries");
    let expected = "cargo build --release --locked --target ${{ matrix.target }} -p broker-node --features full --bin indramqtt";
    assert!(
        build.contains(expected),
        "build step must use --locked --bin indramqtt: {expected}"
    );
    assert!(
        !build.contains(
            "cargo build --release --target ${{ matrix.target }} -p broker-node --features full\n"
        ),
        "build step must not omit --bin indramqtt"
    );
    assert!(
        build.contains("tar -czf \"dist/indramqtt-${VERSION}-${TARGET}.tar.gz\" -C dist indramqtt"),
        "package step must archive indramqtt with tar -czf"
    );
}

#[test]
fn release_yml_tag_trigger_restricted() {
    let yml = release_yml();
    assert!(
        yml.contains("'v[0-9]*.[0-9]*.[0-9]*'"),
        "on.push.tags must be restricted to 'v[0-9]*.[0-9]*.[0-9]*'"
    );
    assert!(
        !yml.contains("      - 'v*'"),
        "bare 'v*' wildcard must not appear as a tag trigger"
    );
}

#[test]
fn release_yml_upload_artifact_not_gh_release_in_build_binaries() {
    let yml = release_yml();
    let build = job_block(&yml, "build-binaries");
    assert!(
        build.contains("uses: actions/upload-artifact@v4"),
        "build-binaries must upload via actions/upload-artifact@v4"
    );
    assert!(
        build.contains("name: indramqtt-${{ matrix.target }}"),
        "artifact name must be per-target indramqtt-${{ matrix.target }}"
    );
    assert!(
        build.contains("path: dist/indramqtt-*.tar.gz"),
        "upload path must be dist/indramqtt-*.tar.gz"
    );
    assert!(
        build.contains("if-no-files-found: error"),
        "upload must use if-no-files-found: error"
    );
    assert!(
        !build.contains("softprops/action-gh-release@v3"),
        "build-binaries must not call softprops/action-gh-release@v3 directly"
    );
}

#[test]
fn release_yml_has_verify_job() {
    let yml = release_yml();
    let verify = job_block(&yml, "verify");
    assert!(
        verify.contains("GH_TOKEN: ${{ github.token }}"),
        "verify must set GH_TOKEN env"
    );
    assert!(
        verify.contains("DOCKERHUBKEY: ${{ secrets.DOCKERHUBKEY }}"),
        "verify must set DOCKERHUBKEY env"
    );
    assert!(
        verify.contains("test -n \"$DOCKERHUBKEY\""),
        "verify must fail closed on empty DOCKERHUBKEY"
    );
    assert!(
        verify.contains("commit=\"$(git rev-parse HEAD)\""),
        "verify must capture HEAD commit"
    );
    assert!(
        verify.contains("docker-compose.yml"),
        "verify must assert docker-compose.yml version lockstep"
    );
}

#[test]
fn release_yml_has_publish_image_job() {
    let yml = release_yml();
    let publish = job_block(&yml, "publish-image");
    assert!(
        publish.contains("indusstack/indramqtt:"),
        "publish-image must push indusstack/indramqtt image"
    );
    assert!(
        publish.contains("docker/login"),
        "publish-image must log in to Docker Hub"
    );
}

#[test]
fn release_yml_has_smoke_published_image_job() {
    let yml = release_yml();
    let smoke = job_block(&yml, "smoke-published-image");
    assert!(
        smoke.contains("actions/checkout"),
        "smoke-published-image must run actions/checkout"
    );
}

#[test]
fn release_yml_has_github_release_job() {
    let yml = release_yml();
    let release = job_block(&yml, "github-release");
    assert!(
        release.contains("actions/download-artifact@v4"),
        "github-release must download via actions/download-artifact@v4"
    );
    assert!(
        release.contains("pattern: indramqtt-*"),
        "download pattern must be indramqtt-*"
    );
    assert!(release.contains("path: dist"), "download path must be dist");
    assert!(
        release.contains("merge-multiple: true"),
        "download must merge multiple artifacts"
    );
    assert!(
        release.contains("SHA256SUMS"),
        "github-release must write SHA256SUMS"
    );
    assert!(
        release.contains("name: IndraMQTT ${{ needs.verify.outputs.version }}"),
        "release name must be IndraMQTT <version>"
    );
    assert!(
        release.contains("prerelease:"),
        "github-release must set prerelease from verify output"
    );
    assert!(
        release.contains("make_latest:"),
        "github-release must set make_latest from verify output"
    );
    assert!(
        release.contains("softprops/action-gh-release@v3"),
        "github-release must publish via softprops/action-gh-release@v3"
    );
}

#[test]
fn release_yml_binary_path_count_matches_matrix_targets() {
    let yml = release_yml();
    let build = job_block(&yml, "build-binaries");
    let indramqtt_count = count_occurrences(build, "release/indramqtt");
    assert_eq!(
        indramqtt_count, 4,
        "exactly 4 release/indramqtt binary_path entries (one per matrix target)"
    );
}

#[test]
fn release_yml_stages_image_and_promotes_channel_after_gates() {
    let yml = release_yml();
    let stage = job_block(&yml, "stage-image");
    assert!(
        stage.contains("needs: verify"),
        "stage-image must depend on verify"
    );
    assert!(
        stage.contains("indusstack/indramqtt:staging-${{ needs.verify.outputs.version }}"),
        "stage-image must push only a staging tag"
    );
    assert!(
        !stage.contains("docker_channel"),
        "stage-image must not push mutable channel tags before gates finish"
    );

    let smoke = job_block(&yml, "smoke-published-image");
    assert!(
        smoke.contains("stage-image"),
        "smoke-published-image must depend on stage-image"
    );
    assert!(
        smoke.contains("INDRA_ADMIN_INITIAL_PASSWORD"),
        "smoke-published-image must supply INDRA_ADMIN_INITIAL_PASSWORD"
    );

    let publish = job_block(&yml, "publish-image");
    for dep in [
        "verify",
        "build-binaries",
        "stage-image",
        "smoke-published-image",
    ] {
        assert!(publish.contains(dep), "publish-image must depend on {dep}");
    }
    assert!(
        publish.contains("docker buildx imagetools create"),
        "publish-image must promote the verified digest with imagetools create"
    );
}
