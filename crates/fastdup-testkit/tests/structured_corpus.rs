use std::path::Path;

use fastdup_testkit::generate_structured_corpus;

const EXPECTED_FILES: [&str; 6] = [
    "inventory-v1.json",
    "inventory-v1.xml",
    "inventory-v2.json",
    "inventory-v2.xml",
    "inventory-v3.json",
    "inventory-v3.xml",
];

#[test]
fn structured_corpus_is_deterministic_validly_framed_and_bounded() {
    let first = tempfile::tempdir().expect("create first corpus directory");
    let second = tempfile::tempdir().expect("create second corpus directory");
    for root in [&first, &second] {
        generate_structured_corpus(root).expect("generate deterministic structured fixtures");
    }

    let mut names = std::fs::read_dir(&first)
        .expect("list first corpus")
        .map(|entry| {
            entry
                .expect("read fixture entry")
                .file_name()
                .into_string()
                .expect("fixture name is UTF-8")
        })
        .collect::<Vec<_>>();
    names.sort_unstable();
    assert_eq!(names, EXPECTED_FILES);

    for name in EXPECTED_FILES {
        let first_bytes = std::fs::read(first.path().join(name)).expect("read first fixture");
        let second_bytes = std::fs::read(second.path().join(name)).expect("read second fixture");
        assert_eq!(
            first_bytes, second_bytes,
            "fixture {name} is not deterministic"
        );
        assert_ne!(first_bytes, [] as [u8; 0]);
        assert!(
            first_bytes.len() <= 800 * 1_024,
            "fixture {name} is too large"
        );
        if Path::new(name)
            .extension()
            .is_some_and(|extension| extension.eq_ignore_ascii_case("json"))
        {
            assert!(first_bytes.starts_with(b"[\n"));
            assert!(first_bytes.ends_with(b"\n]\n"));
        } else {
            assert!(first_bytes.starts_with(b"<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n"));
            assert!(first_bytes.ends_with(b"</inventory>\n"));
        }
    }
}
