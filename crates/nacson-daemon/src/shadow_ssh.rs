use std::collections::BTreeMap;
use std::path::Path;
use std::process::{Command, Stdio};

use nacson_oracle::{DiffFingerprint, fingerprint_structural_diff};
use nacson_ssh::{
    DiscoveredSshHost, ResolvedSshHost, SshHostSource, discover_ssh_hosts,
    resolve_ssh_host_with_config, validate_ssh_alias,
};
use serde_json::{Map, Value, json};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ShadowAuditReport {
    pub hosts_checked: usize,
    pub diff_clusters: Vec<DiffFingerprint>,
}

pub fn run_shadow_ssh_config_check(ssh_dir: &Path) -> Result<ShadowAuditReport, String> {
    if !ssh_dir.exists() {
        return Ok(ShadowAuditReport {
            hosts_checked: 0,
            diff_clusters: Vec::new(),
        });
    }

    let config_path = ssh_dir.join("config");
    let opt_cfg = config_path.is_file().then_some(config_path.as_path());
    let discovered =
        discover_ssh_hosts(ssh_dir).map_err(|_| "failed to inspect ssh configuration".to_owned())?;

    let home = std::env::var("HOME").ok();
    let mut hosts_checked = 0usize;
    let mut clusters: BTreeMap<String, DiffFingerprint> = BTreeMap::new();

    for host in discovered
        .into_iter()
        .filter(|h| h.source == SshHostSource::Config && validate_ssh_alias(&h.alias).is_ok())
    {
        hosts_checked += 1;
        let Some(oracle_json) = run_reference_ssh_g(&host.alias, opt_cfg) else {
            insert_diffs(
                &mut clusters,
                fingerprint_structural_diff(
                    "shadow_ssh_config",
                    &json!({ "ssh_g_exit": "ok" }),
                    &json!({ "ssh_g_exit": "error" }),
                ),
            );
            continue;
        };
        let Some(baseline_json) = run_reference_ssh_g(&host.alias, Some(Path::new("/dev/null")))
        else {
            insert_diffs(
                &mut clusters,
                fingerprint_structural_diff(
                    "shadow_ssh_config",
                    &json!({ "ssh_g_exit": "ok" }),
                    &json!({ "ssh_g_exit": "error" }),
                ),
            );
            continue;
        };

        let resolved = match resolve_ssh_host_with_config(&host.alias, opt_cfg) {
            Ok(resolved) => resolved,
            Err(_) => {
                insert_diffs(
                    &mut clusters,
                    fingerprint_structural_diff(
                        "shadow_ssh_config",
                        &json!({ "resolve_exit": "ok" }),
                        &json!({ "resolve_exit": "error" }),
                    ),
                );
                continue;
            }
        };

        insert_diffs(
            &mut clusters,
            fingerprint_structural_diff(
                "shadow_ssh_config",
                &oracle_json,
                &resolved_to_json(&resolved),
            ),
        );

        let (expected_explicit, actual_explicit) =
            explicit_discovery_pair(&host, &oracle_json, &baseline_json, home.as_deref());
        insert_diffs(
            &mut clusters,
            fingerprint_structural_diff(
                "shadow_ssh_config_discover",
                &expected_explicit,
                &actual_explicit,
            ),
        );
    }

    Ok(ShadowAuditReport {
        hosts_checked,
        diff_clusters: clusters.into_values().collect(),
    })
}

pub fn format_report(report: &ShadowAuditReport) -> String {
    let mut out = format!(
        "SHADOW_SSH_HOSTS_CHECKED={}\nSHADOW_SSH_DIFF_CLUSTERS={}\n",
        report.hosts_checked,
        report.diff_clusters.len(),
    );
    for fp in &report.diff_clusters {
        out.push_str(&format!(
            "SHADOW_SSH_CLUSTER hash={} stage={} pointer={} expected={} actual={}\n",
            fp.cluster_hash, fp.stage, fp.json_pointer, fp.expected_type, fp.actual_type
        ));
    }
    out
}

fn insert_diffs(clusters: &mut BTreeMap<String, DiffFingerprint>, diffs: Vec<DiffFingerprint>) {
    for fp in diffs {
        clusters.entry(fp.cluster_hash.clone()).or_insert(fp);
    }
}

fn normalize_identity_path(path: &str, home: Option<&str>) -> String {
    match (home, path.strip_prefix("~/")) {
        (Some(home), Some(rest)) if !home.is_empty() => {
            format!("{}/{}", home.trim_end_matches('/'), rest)
        }
        _ => path.to_owned(),
    }
}

fn normalized_identity_files(value: &Value, home: Option<&str>) -> Vec<String> {
    value
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(Value::as_str)
        .map(|p| normalize_identity_path(p, home))
        .collect()
}

fn explicit_discovery_pair(
    host: &DiscoveredSshHost,
    oracle: &Value,
    baseline: &Value,
    home: Option<&str>,
) -> (Value, Value) {
    let mut expected = Map::new();
    let mut actual = Map::new();
    if oracle["hostname"] != baseline["hostname"] || host.hostname.is_some() {
        expected.insert("hostname".into(), oracle["hostname"].clone());
        actual.insert(
            "hostname".into(),
            host.hostname
                .as_deref()
                .map(|h| json!(h.to_ascii_lowercase()))
                .unwrap_or(Value::Null),
        );
    }
    if oracle["user"] != baseline["user"] || host.user.is_some() {
        expected.insert("user".into(), oracle["user"].clone());
        actual.insert(
            "user".into(),
            host.user.as_deref().map(|u| json!(u)).unwrap_or(Value::Null),
        );
    }
    if oracle["port"] != baseline["port"] || host.port.is_some() {
        expected.insert("port".into(), oracle["port"].clone());
        actual.insert("port".into(), host.port.map(|p| json!(p)).unwrap_or(Value::Null));
    }
    let oracle_ids = normalized_identity_files(&oracle["identity_files"], home);
    let baseline_ids = normalized_identity_files(&baseline["identity_files"], home);
    if oracle_ids != baseline_ids || !host.identity_files.is_empty() {
        let actual_ids: Vec<String> = host
            .identity_files
            .iter()
            .map(|p| normalize_identity_path(p, home))
            .collect();
        expected.insert("identity_files".into(), json!(oracle_ids));
        actual.insert("identity_files".into(), json!(actual_ids));
    }
    (Value::Object(expected), Value::Object(actual))
}

fn resolved_to_json(r: &ResolvedSshHost) -> Value {
    json!({
        "hostname": r.hostname,
        "user": r.user,
        "port": r.port,
        "identity_files": r.identity_files,
        "proxy_jump": r.proxy_jump,
        "control_path": r.control_path,
    })
}

fn run_reference_ssh_g(alias: &str, config_path: Option<&Path>) -> Option<Value> {
    let mut cmd = Command::new("ssh");
    if let Some(path) = config_path {
        cmd.arg("-F").arg(path);
    }
    let output = cmd
        .arg("-G")
        .arg("--")
        .arg(alias)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .output()
        .ok()?;
    if !output.status.success() {
        return None;
    }

    let stdout = String::from_utf8_lossy(&output.stdout);
    let mut raw: BTreeMap<String, Vec<String>> = BTreeMap::new();
    for line in stdout.lines() {
        let trimmed = line.trim();
        let Some(idx) = trimmed.find(|c: char| c.is_ascii_whitespace()) else {
            continue;
        };
        let key = trimmed[..idx].to_ascii_lowercase();
        let val = trimmed[idx..].trim();
        if !val.is_empty() {
            raw.entry(key).or_default().push(val.to_owned());
        }
    }
    let first = |k: &str| raw.get(k).and_then(|v| v.first()).cloned();
    let first_non_none = |k: &str| first(k).filter(|v| !v.eq_ignore_ascii_case("none"));
    let port: u16 = first("port").and_then(|p| p.parse().ok()).unwrap_or(22);
    let hostname = first("hostname").unwrap_or_else(|| alias.to_owned());
    let identity_files = raw.get("identityfile").cloned().unwrap_or_default();

    Some(json!({
        "hostname": hostname,
        "user": first("user"),
        "port": port,
        "identity_files": identity_files,
        "proxy_jump": first_non_none("proxyjump"),
        "control_path": first_non_none("controlpath"),
    }))
}

#[cfg(test)]
mod tests {
    use std::fs;

    use super::*;

    #[test]
    fn shadow_audit_missing_ssh_dir_reports_zero_hosts_and_zero_diffs() {
        let tmp = tempfile::tempdir().unwrap();
        let missing = tmp.path().join("does-not-exist");
        let report = run_shadow_ssh_config_check(&missing).unwrap();
        assert_eq!(report.hosts_checked, 0);
        assert!(report.diff_clusters.is_empty());
        assert_eq!(
            format_report(&report),
            "SHADOW_SSH_HOSTS_CHECKED=0\nSHADOW_SSH_DIFF_CLUSTERS=0\n"
        );
    }

    #[test]
    fn shadow_audit_clean_config_reports_zero_diffs_and_leaks_no_secrets() {
        let tmp = tempfile::tempdir().unwrap();
        let ssh_dir = tmp.path();
        fs::write(
            ssh_dir.join("config"),
            "\
Host secret-alias-alpha
  HostName corp-secret-bastion.internal
  User secops_admin
  Port 2249
  IdentityFile \"/home/secops/.ssh/top_secret_ed25519\"
",
        )
        .unwrap();

        let report = run_shadow_ssh_config_check(ssh_dir).unwrap();
        let formatted = format_report(&report);
        assert_eq!(report.hosts_checked, 1);
        assert!(report.diff_clusters.is_empty(), "unexpected output: {formatted}");
        assert!(formatted.contains("SHADOW_SSH_HOSTS_CHECKED=1\n"));
        assert!(formatted.contains("SHADOW_SSH_DIFF_CLUSTERS=0\n"));
        for secret in [
            "secret-alias-alpha",
            "corp-secret-bastion.internal",
            "secops_admin",
            "2249",
            "/home/secops/.ssh/top_secret_ed25519",
            "top_secret_ed25519",
        ] {
            assert!(
                !formatted.contains(secret),
                "leaked secret {secret:?} in {formatted:?}"
            );
        }
    }

    #[test]
    fn shadow_audit_diff_cluster_format_redacts_secret_values() {
        let oracle = json!({
            "hostname": "corp-secret-bastion.internal",
            "user": "secops_admin",
            "port": 2249,
            "identity_files": ["/home/secops/.ssh/top_secret_ed25519"],
        });
        let candidate = json!({
            "hostname": "wrong-secret-bastion.internal",
            "user": "other_secops_admin",
            "port": 2222,
            "identity_files": ["/home/secops/.ssh/other_secret_ed25519"],
        });
        let report = ShadowAuditReport {
            hosts_checked: 1,
            diff_clusters: fingerprint_structural_diff("shadow_ssh_config", &oracle, &candidate),
        };
        let formatted = format_report(&report);
        assert!(formatted.contains("SHADOW_SSH_HOSTS_CHECKED=1\n"));
        assert!(formatted.contains("SHADOW_SSH_DIFF_CLUSTERS=4\n"));
        assert!(formatted.contains("SHADOW_SSH_CLUSTER hash="));
        for secret in [
            "corp-secret-bastion.internal",
            "wrong-secret-bastion.internal",
            "secops_admin",
            "other_secops_admin",
            "2249",
            "2222",
            "/home/secops/.ssh/top_secret_ed25519",
            "top_secret_ed25519",
            "other_secret_ed25519",
        ] {
            assert!(
                !formatted.contains(secret),
                "leaked secret {secret:?} in {formatted:?}"
            );
        }
    }

    #[test]
    fn shadow_audit_dropped_explicit_directive_emits_redacted_cluster() {
        let dropped = DiscoveredSshHost {
            alias: "secret-alias-alpha".into(),
            hostname: None,
            user: None,
            port: None,
            identity_files: Vec::new(),
            source: SshHostSource::Config,
        };
        let baseline = json!({
            "hostname": "secret-alias-alpha",
            "user": "default_user",
            "port": 22,
            "identity_files": ["/home/secops/.ssh/id_rsa"],
        });
        let oracle = json!({
            "hostname": "corp-secret-bastion.internal",
            "user": "secops_admin",
            "port": 2249,
            "identity_files": ["/home/secops/.ssh/top_secret_ed25519"],
        });
        let (expected, actual) =
            explicit_discovery_pair(&dropped, &oracle, &baseline, Some("/home/secops"));
        let diffs = fingerprint_structural_diff("shadow_ssh_config_discover", &expected, &actual);
        let by_ptr: BTreeMap<&str, (&str, &str)> = diffs
            .iter()
            .map(|fp| {
                (
                    fp.json_pointer.as_str(),
                    (fp.expected_type.as_str(), fp.actual_type.as_str()),
                )
            })
            .collect();
        assert_eq!(
            by_ptr,
            BTreeMap::from([
                ("/hostname", ("string", "null")),
                ("/user", ("string", "null")),
                ("/port", ("number", "null")),
                ("/identity_files/0", ("string", "missing")),
            ])
        );
        let report = ShadowAuditReport {
            hosts_checked: 1,
            diff_clusters: diffs,
        };
        let formatted = format_report(&report);
        assert_eq!(
            report.diff_clusters.len(),
            4,
            "expected dropped directives to emit 4 clusters, got: {formatted}"
        );
        for secret in [
            "secret-alias-alpha",
            "corp-secret-bastion.internal",
            "secops_admin",
            "2249",
            "/home/secops/.ssh/top_secret_ed25519",
            "top_secret_ed25519",
        ] {
            assert!(
                !formatted.contains(secret),
                "leaked secret {secret:?} in {formatted:?}"
            );
        }
    }

    #[test]
    fn shadow_audit_normalizes_tilde_identity_paths_against_home() {
        let host = DiscoveredSshHost {
            alias: "alpha".into(),
            hostname: None,
            user: None,
            port: None,
            identity_files: vec!["~/.ssh/top_secret_ed25519".into()],
            source: SshHostSource::Config,
        };
        let baseline = json!({
            "hostname": "alpha",
            "user": "default_user",
            "port": 22,
            "identity_files": ["/home/secops/.ssh/id_rsa"],
        });
        let oracle = json!({
            "hostname": "alpha",
            "user": "default_user",
            "port": 22,
            "identity_files": ["/home/secops/.ssh/top_secret_ed25519"],
        });
        let (expected, actual) =
            explicit_discovery_pair(&host, &oracle, &baseline, Some("/home/secops/"));
        assert!(
            fingerprint_structural_diff("shadow_ssh_config_discover", &expected, &actual)
                .is_empty()
        );
    }
}
