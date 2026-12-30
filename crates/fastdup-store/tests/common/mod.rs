use std::path::Path;

/// Keep large fixtures on the workspace volume and remove them when the test ends.
pub fn test_root(name: &str) -> tempfile::TempDir {
    let base = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../.artifacts/tests");
    std::fs::create_dir_all(&base).expect("create workspace test directory");
    tempfile::Builder::new()
        .prefix(name)
        .tempdir_in(base)
        .expect("create private test repository")
}
