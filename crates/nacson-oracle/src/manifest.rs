use std::collections::{BTreeMap, BTreeSet};
use std::fs::{self, File};
use std::io::{self, Write};
use std::path::{Component, Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

use thiserror::Error;

#[derive(Debug, Error)]
pub enum ManifestError {
    #[error("io error at {path}: {source}")]
    Io {
        path: PathBuf,
        #[source]
        source: io::Error,
    },
    #[error("invalid manifest line {line}: {reason}")]
    InvalidLine { line: usize, reason: String },
    #[error("duplicate manifest entry for {path}")]
    DuplicateEntry { path: String },
    #[error("unsafe manifest path rejected: {path}")]
    UnsafePath { path: String },
    #[error("sealed oracle file missing: {path}")]
    MissingFile { path: String },
    #[error("sealed oracle hash mismatch for {path}: expected {expected}, actual {actual}")]
    HashMismatch {
        path: String,
        expected: String,
        actual: String,
    },
}

pub fn blake3_file_hex(path: &Path) -> Result<String, ManifestError> {
    let mut file = File::open(path).map_err(|source| ManifestError::Io {
        path: path.to_path_buf(),
        source,
    })?;
    let mut hasher = blake3::Hasher::new();
    io::copy(&mut file, &mut hasher).map_err(|source| ManifestError::Io {
        path: path.to_path_buf(),
        source,
    })?;
    Ok(hasher.finalize().to_hex().to_string())
}

pub fn load_manifest(manifest_path: &Path) -> Result<BTreeMap<String, String>, ManifestError> {
    let content = fs::read_to_string(manifest_path).map_err(|source| ManifestError::Io {
        path: manifest_path.to_path_buf(),
        source,
    })?;
    parse_manifest(&content)
}

pub fn verify_oracle_manifest(manifest_path: &Path, root: &Path) -> Result<(), ManifestError> {
    let entries = load_manifest(manifest_path)?;
    verify_entries(&entries, root)
}

pub fn seal_oracle_manifest(
    manifest_path: &Path,
    root: &Path,
    targets: &[&str],
) -> Result<usize, ManifestError> {
    let (existing_content, existing_entries) = match fs::read_to_string(manifest_path) {
        Ok(content) => {
            let entries = parse_manifest(&content)?;
            // Existing sealed entries must stay intact before any new path is appended.
            verify_entries(&entries, root)?;
            (content, entries)
        }
        Err(err) if err.kind() == io::ErrorKind::NotFound => (String::new(), BTreeMap::new()),
        Err(source) => {
            return Err(ManifestError::Io {
                path: manifest_path.to_path_buf(),
                source,
            });
        }
    };

    let mut discovered = BTreeSet::new();
    for target in targets {
        let Some((full, meta)) = symlink_metadata_no_follow_ancestors(root, target)? else {
            continue;
        };
        if meta.is_file() {
            discovered.insert((*target).to_owned());
        } else if meta.is_dir() {
            collect_files_sorted(root, &full, &mut discovered)?;
        }
    }

    let mut new_lines = String::new();
    let mut added = 0usize;
    for rel_path in discovered {
        if existing_entries.contains_key(&rel_path) {
            continue;
        }
        let digest = blake3_file_hex(&root.join(&rel_path))?;
        new_lines.push_str(&format!("{digest}  {rel_path}\n"));
        added += 1;
    }

    if added == 0 && manifest_path.exists() {
        return Ok(0);
    }

    let mut updated = existing_content;
    if !updated.is_empty() && !updated.ends_with('\n') {
        updated.push('\n');
    }
    updated.push_str(&new_lines);
    write_atomic(manifest_path, updated.as_bytes())?;
    Ok(added)
}

pub fn self_test_tamper_gate() -> Result<(), ManifestError> {
    let dir = ScratchDir::create()?;
    let manifest = dir
        .path()
        .join("docs/superpowers/verification/oracle-manifest.blake3");
    let rules = dir
        .path()
        .join("docs/superpowers/verification/regression-rules.md");
    let corpus = dir.path().join("tests/oracle_corpus/sample.json");

    fs::create_dir_all(rules.parent().expect("rules parent")).map_err(|source| {
        ManifestError::Io {
            path: rules.clone(),
            source,
        }
    })?;
    fs::create_dir_all(corpus.parent().expect("corpus parent")).map_err(|source| {
        ManifestError::Io {
            path: corpus.clone(),
            source,
        }
    })?;
    fs::write(&rules, "# self-test rules\n").map_err(|source| ManifestError::Io {
        path: rules.clone(),
        source,
    })?;
    fs::write(&corpus, "{\"vector\":1,\"ok\":true}\n").map_err(|source| ManifestError::Io {
        path: corpus.clone(),
        source,
    })?;

    let targets = [
        "docs/superpowers/verification/regression-rules.md",
        "tests/oracle_corpus",
    ];
    let added = seal_oracle_manifest(&manifest, dir.path(), &targets)?;
    if added != 2 {
        return Err(ManifestError::InvalidLine {
            line: 0,
            reason: format!("expected 2 sealed files in self-test, got {added}"),
        });
    }
    verify_oracle_manifest(&manifest, dir.path())?;

    // Flip 1 byte in the sealed corpus file and confirm both check and seal fail.
    fs::write(&corpus, "{\"vector\":2,\"ok\":true}\n").map_err(|source| ManifestError::Io {
        path: corpus.clone(),
        source,
    })?;
    if !matches!(
        verify_oracle_manifest(&manifest, dir.path()),
        Err(ManifestError::HashMismatch { .. })
    ) {
        return Err(ManifestError::InvalidLine {
            line: 0,
            reason: "verify_oracle_manifest failed to detect 1-byte mutation".to_owned(),
        });
    }
    if !matches!(
        seal_oracle_manifest(&manifest, dir.path(), &targets),
        Err(ManifestError::HashMismatch { .. })
    ) {
        return Err(ManifestError::InvalidLine {
            line: 0,
            reason: "seal_oracle_manifest allowed mutation of sealed file".to_owned(),
        });
    }

    fs::remove_file(&corpus).map_err(|source| ManifestError::Io {
        path: corpus,
        source,
    })?;
    if !matches!(
        verify_oracle_manifest(&manifest, dir.path()),
        Err(ManifestError::MissingFile { .. })
    ) {
        return Err(ManifestError::InvalidLine {
            line: 0,
            reason: "verify_oracle_manifest failed to detect deleted sealed file".to_owned(),
        });
    }
    if !matches!(
        seal_oracle_manifest(&manifest, dir.path(), &targets),
        Err(ManifestError::MissingFile { .. })
    ) {
        return Err(ManifestError::InvalidLine {
            line: 0,
            reason: "seal_oracle_manifest allowed deletion of sealed file".to_owned(),
        });
    }

    Ok(())
}

fn parse_manifest(content: &str) -> Result<BTreeMap<String, String>, ManifestError> {
    let mut entries = BTreeMap::new();
    for (idx, raw_line) in content.lines().enumerate() {
        let line_no = idx + 1;
        let line = raw_line.trim_end_matches('\r');
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        let Some((digest, rel_path)) = line.split_once("  ") else {
            return Err(ManifestError::InvalidLine {
                line: line_no,
                reason: "expected '<blake3-hex>  <relative-path>'".to_owned(),
            });
        };
        if digest.len() != 64 || !digest.bytes().all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b)) {
            return Err(ManifestError::InvalidLine {
                line: line_no,
                reason: "digest must be 64 lowercase hex characters".to_owned(),
            });
        }
        validate_relative_path(rel_path)?;
        if entries.insert(rel_path.to_owned(), digest.to_owned()).is_some() {
            return Err(ManifestError::DuplicateEntry {
                path: rel_path.to_owned(),
            });
        }
    }
    Ok(entries)
}

fn verify_entries(entries: &BTreeMap<String, String>, root: &Path) -> Result<(), ManifestError> {
    for (rel_path, expected) in entries {
        let Some((full, meta)) = symlink_metadata_no_follow_ancestors(root, rel_path)? else {
            return Err(ManifestError::MissingFile {
                path: rel_path.clone(),
            });
        };
        if !meta.is_file() {
            return Err(ManifestError::UnsafePath {
                path: rel_path.clone(),
            });
        }
        let actual = blake3_file_hex(&full)?;
        if &actual != expected {
            return Err(ManifestError::HashMismatch {
                path: rel_path.clone(),
                expected: expected.clone(),
                actual,
            });
        }
    }
    Ok(())
}

fn symlink_metadata_no_follow_ancestors(
    root: &Path,
    rel_path: &str,
) -> Result<Option<(PathBuf, fs::Metadata)>, ManifestError> {
    validate_relative_path(rel_path)?;
    let mut current = root.to_path_buf();
    let mut last_meta = None;
    for component in Path::new(rel_path).components() {
        match component {
            Component::Normal(part) => {
                current.push(part);
                let meta = match fs::symlink_metadata(&current) {
                    Ok(meta) => meta,
                    Err(err) if err.kind() == io::ErrorKind::NotFound => return Ok(None),
                    Err(source) => {
                        return Err(ManifestError::Io {
                            path: current,
                            source,
                        });
                    }
                };
                if meta.file_type().is_symlink() {
                    return Err(ManifestError::UnsafePath {
                        path: rel_path.to_owned(),
                    });
                }
                last_meta = Some(meta);
            }
            _ => {
                return Err(ManifestError::UnsafePath {
                    path: rel_path.to_owned(),
                });
            }
        }
    }
    Ok(last_meta.map(|meta| (current, meta)))
}

fn validate_relative_path(rel_path: &str) -> Result<(), ManifestError> {
    if rel_path.is_empty()
        || rel_path.starts_with('/')
        || rel_path.contains('\0')
        || rel_path.contains('\\')
    {
        return Err(ManifestError::UnsafePath {
            path: rel_path.to_owned(),
        });
    }
    for component in Path::new(rel_path).components() {
        match component {
            Component::Normal(_) => {}
            _ => {
                return Err(ManifestError::UnsafePath {
                    path: rel_path.to_owned(),
                });
            }
        }
    }
    Ok(())
}

fn collect_files_sorted(
    root: &Path,
    dir: &Path,
    out: &mut BTreeSet<String>,
) -> Result<(), ManifestError> {
    let mut entries = Vec::new();
    for entry in fs::read_dir(dir).map_err(|source| ManifestError::Io {
        path: dir.to_path_buf(),
        source,
    })? {
        let entry = entry.map_err(|source| ManifestError::Io {
            path: dir.to_path_buf(),
            source,
        })?;
        entries.push(entry);
    }
    entries.sort_by_key(|entry| entry.file_name());

    for entry in entries {
        let path = entry.path();
        let file_type = entry.file_type().map_err(|source| ManifestError::Io {
            path: path.clone(),
            source,
        })?;
        if file_type.is_symlink() {
            let rel = path.strip_prefix(root).unwrap_or(&path).to_string_lossy().into_owned();
            return Err(ManifestError::UnsafePath { path: rel });
        }
        if file_type.is_dir() {
            collect_files_sorted(root, &path, out)?;
        } else if file_type.is_file() {
            let rel = path.strip_prefix(root).map_err(|_| ManifestError::UnsafePath {
                path: path.to_string_lossy().into_owned(),
            })?;
            let rel_posix = rel
                .components()
                .map(|c| c.as_os_str().to_string_lossy().into_owned())
                .collect::<Vec<_>>()
                .join("/");
            validate_relative_path(&rel_posix)?;
            out.insert(rel_posix);
        }
    }
    Ok(())
}

fn write_atomic(path: &Path, bytes: &[u8]) -> Result<(), ManifestError> {
    let parent = path.parent().filter(|p| !p.as_os_str().is_empty()).unwrap_or_else(|| Path::new("."));
    fs::create_dir_all(parent).map_err(|source| ManifestError::Io {
        path: parent.to_path_buf(),
        source,
    })?;
    static COUNTER: AtomicU64 = AtomicU64::new(0);
    let seq = COUNTER.fetch_add(1, Ordering::Relaxed);
    let tmp_path = parent.join(format!(".oracle-manifest-{}-{seq}.tmp", std::process::id()));
    let mut file = File::create(&tmp_path).map_err(|source| ManifestError::Io {
        path: tmp_path.clone(),
        source,
    })?;
    if let Err(source) = file.write_all(bytes).and_then(|()| file.sync_all()) {
        let _ = fs::remove_file(&tmp_path);
        return Err(ManifestError::Io {
            path: tmp_path,
            source,
        });
    }
    fs::rename(&tmp_path, path).map_err(|source| {
        let _ = fs::remove_file(&tmp_path);
        ManifestError::Io {
            path: path.to_path_buf(),
            source,
        }
    })
}

struct ScratchDir(PathBuf);

impl ScratchDir {
    fn create() -> Result<Self, ManifestError> {
        static COUNTER: AtomicU64 = AtomicU64::new(0);
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or(0);
        let seq = COUNTER.fetch_add(1, Ordering::Relaxed);
        let path = std::env::temp_dir().join(format!(
            "nacson-oracle-selftest-{}-{nanos}-{seq}",
            std::process::id()
        ));
        fs::create_dir_all(&path).map_err(|source| ManifestError::Io {
            path: path.clone(),
            source,
        })?;
        Ok(Self(path))
    }

    fn path(&self) -> &Path {
        &self.0
    }
}

impl Drop for ScratchDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}
