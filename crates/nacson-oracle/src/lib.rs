pub mod fingerprint;
pub mod manifest;
pub mod replay;

pub use fingerprint::{DiffFingerprint, fingerprint_structural_diff};
pub use manifest::{
    ManifestError, blake3_file_hex, load_manifest, seal_oracle_manifest, self_test_tamper_gate,
    verify_oracle_manifest,
};
pub use replay::DeterministicReplayEnv;

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;
    use tempfile::tempdir;

    #[test]
    fn deterministic_replay_env_returns_fixed_clock_and_monotonic_ids() {
        let mut env = DeterministicReplayEnv::new(1_700_000_000_000, 1);
        assert_eq!(env.now_ms(), 1_700_000_000_000);
        assert_eq!(env.next_deterministic_id("th"), "th-0000000000000001");
        assert_eq!(env.next_deterministic_id("th"), "th-0000000000000002");
    }

    #[test]
    fn structural_diff_fingerprint_pinpoints_offset_and_never_leaks_secret_values() {
        let oracle = serde_json::json!({"user": {"token": "sk-live-SUPER-SECRET-1234", "ok": true}});
        let cand = serde_json::json!({"user": {"token": "sk-live-SUPER-WRONG-9999", "ok": true}});
        let diffs = fingerprint_structural_diff("auth_parse", &oracle, &cand);
        assert_eq!(diffs.len(), 1);
        assert_eq!(diffs[0].json_pointer, "/user/token");
        assert_eq!(diffs[0].expected_type, "string");
        assert_eq!(diffs[0].actual_type, "string");
        assert_eq!(diffs[0].first_diff_byte_offset, 14);
        assert_eq!(diffs[0].cluster_hash.len(), 64);
        let serialized = serde_json::to_string(&diffs).unwrap();
        assert!(!serialized.contains("SUPER-SECRET"));
        assert!(!serialized.contains("SUPER-WRONG"));
    }

    #[test]
    fn structural_diff_fingerprint_handles_nested_missing_type_mismatch_and_escaping() {
        let oracle = serde_json::json!({
            "a/b~c": [1, {"k": "hello"}],
            "only_oracle": "secret-val",
            "kind": "text",
        });
        let cand = serde_json::json!({
            "a/b~c": [1, {"k": "hello"}, "extra"],
            "only_cand": 42,
            "kind": 123,
        });
        let diffs = fingerprint_structural_diff("stage_x", &oracle, &cand);
        let pointers: Vec<&str> = diffs.iter().map(|d| d.json_pointer.as_str()).collect();
        assert_eq!(pointers, vec!["/a~1b~0c/2", "/kind", "/only_cand", "/only_oracle"]);
        assert_eq!(diffs[0].expected_type, "missing");
        assert_eq!(diffs[0].actual_type, "string");
        assert_eq!(diffs[1].expected_type, "string");
        assert_eq!(diffs[1].actual_type, "number");
        assert_eq!(diffs[2].expected_type, "missing");
        assert_eq!(diffs[2].actual_type, "number");
        assert_eq!(diffs[3].expected_type, "string");
        assert_eq!(diffs[3].actual_type, "missing");
        let serialized = serde_json::to_string(&diffs).unwrap();
        assert!(!serialized.contains("secret-val"));
        assert!(!serialized.contains("extra"));
    }

    #[test]
    fn manifest_seal_is_append_only_and_rejects_tamper_or_deletion() {
        let dir = tempdir().unwrap();
        let manifest = dir.path().join("docs/superpowers/verification/oracle-manifest.blake3");
        let rules = dir.path().join("docs/superpowers/verification/regression-rules.md");
        let corpus_dir = dir.path().join("tests/oracle_corpus");
        fs::create_dir_all(rules.parent().unwrap()).unwrap();
        fs::create_dir_all(&corpus_dir).unwrap();
        fs::write(&rules, "# rules v1\n").unwrap();
        let vec1 = corpus_dir.join("case1.json");
        fs::write(&vec1, "{\"ok\":true}\n").unwrap();

        let targets = ["docs/superpowers/verification/regression-rules.md", "tests/oracle_corpus"];
        let added = seal_oracle_manifest(&manifest, dir.path(), &targets).unwrap();
        assert_eq!(added, 2);
        verify_oracle_manifest(&manifest, dir.path()).unwrap();

        let vec2 = corpus_dir.join("case2.json");
        fs::write(&vec2, "{\"ok\":false}\n").unwrap();
        let added2 = seal_oracle_manifest(&manifest, dir.path(), &targets).unwrap();
        assert_eq!(added2, 1);
        verify_oracle_manifest(&manifest, dir.path()).unwrap();

        fs::write(&vec1, "{\"ok\":truE}\n").unwrap();
        assert!(matches!(
            verify_oracle_manifest(&manifest, dir.path()),
            Err(ManifestError::HashMismatch { .. })
        ));
        assert!(matches!(
            seal_oracle_manifest(&manifest, dir.path(), &targets),
            Err(ManifestError::HashMismatch { .. })
        ));

        fs::remove_file(&vec1).unwrap();
        assert!(matches!(
            verify_oracle_manifest(&manifest, dir.path()),
            Err(ManifestError::MissingFile { .. })
        ));
        assert!(matches!(
            seal_oracle_manifest(&manifest, dir.path(), &targets),
            Err(ManifestError::MissingFile { .. })
        ));
    }

    #[test]
    fn manifest_rejects_unsafe_paths_and_malformed_lines() {
        let dir = tempdir().unwrap();
        let manifest = dir.path().join("oracle-manifest.blake3");
        let fake_hash = "0".repeat(64);
        fs::write(&manifest, format!("{fake_hash}  ../escape.json\n")).unwrap();
        assert!(matches!(
            verify_oracle_manifest(&manifest, dir.path()),
            Err(ManifestError::UnsafePath { .. })
        ));

        fs::write(&manifest, "not-a-hash  file.json\n").unwrap();
        assert!(matches!(
            verify_oracle_manifest(&manifest, dir.path()),
            Err(ManifestError::InvalidLine { .. })
        ));
    }

    #[cfg(unix)]
    #[test]
    fn manifest_rejects_ancestor_directory_symlink() {
        let root = tempdir().unwrap();
        let outside = tempdir().unwrap();
        let outside_vec = outside.path().join("vec.json");
        fs::write(&outside_vec, "{\"outside\":true}\n").unwrap();
        let digest = blake3_file_hex(&outside_vec).unwrap();

        let corpus_dir = root.path().join("tests/oracle_corpus");
        fs::create_dir_all(&corpus_dir).unwrap();
        std::os::unix::fs::symlink(outside.path(), corpus_dir.join("sub")).unwrap();

        let manifest = root
            .path()
            .join("docs/superpowers/verification/oracle-manifest.blake3");
        let target = "tests/oracle_corpus/sub/vec.json";
        assert!(matches!(
            seal_oracle_manifest(&manifest, root.path(), &[target]),
            Err(ManifestError::UnsafePath { .. })
        ));

        fs::create_dir_all(manifest.parent().unwrap()).unwrap();
        fs::write(&manifest, format!("{digest}  {target}\n")).unwrap();
        assert!(matches!(
            verify_oracle_manifest(&manifest, root.path()),
            Err(ManifestError::UnsafePath { .. })
        ));
        assert!(matches!(
            seal_oracle_manifest(&manifest, root.path(), &[target]),
            Err(ManifestError::UnsafePath { .. })
        ));
    }

    #[test]
    fn cluster_hash_separates_nul_containing_stage_and_pointer() {
        let oracle_a = serde_json::json!({"c": "alpha"});
        let cand_a = serde_json::json!({"c": "omega"});
        let oracle_b = serde_json::json!({"b\0": {"c": "alpha"}});
        let cand_b = serde_json::json!({"b\0": {"c": "omega"}});

        let diff_a = fingerprint_structural_diff("a\0/b", &oracle_a, &cand_a);
        let diff_b = fingerprint_structural_diff("a", &oracle_b, &cand_b);
        assert_eq!(diff_a.len(), 1);
        assert_eq!(diff_b.len(), 1);
        assert_ne!(diff_a[0].cluster_hash, diff_b[0].cluster_hash);
    }

    #[test]
    fn self_test_tamper_gate_passes() {
        self_test_tamper_gate().unwrap();
    }
}
