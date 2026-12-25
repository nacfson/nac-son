use std::collections::BTreeMap;
use std::fs;
#[cfg(unix)]
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};

use nacson_oracle::{
    ManifestError, fingerprint_structural_diff, seal_oracle_manifest, verify_oracle_manifest,
};
use nacson_proto::{
    EnvironmentId, Etag, GlobalThreadRef, NodeId, ProjectId, SeqCursor, ShelfBucket, ThreadId,
    ThreadKindTag, ThreadSummary,
};
use nacson_ssh::{
    LaunchLockRecord, LockAcquireOutcome, PeerLinkRegistry, ServerRuntimeRecord, SshError,
    SshHostSource, acquire_launch_lock_with_probe, discover_ssh_hosts,
    find_reusable_runtime_for_node, parse_known_hosts_line, preserve_stderr_tail,
    resolve_ssh_host_with_config, validate_ssh_alias,
};
use proptest::prelude::*;
use serde_json::{Value, json};
use tempfile::tempdir;

#[cfg(unix)]
struct ModeRestoreGuard(PathBuf);

#[cfg(unix)]
impl Drop for ModeRestoreGuard {
    fn drop(&mut self) {
        let _ = fs::set_permissions(&self.0, fs::Permissions::from_mode(0o700));
    }
}

fn evaluate_nacson_ssh_case(case: &Value) -> Value {
    match case["kind"].as_str().expect("case.kind must be string") {
        "discover_ssh_hosts" => evaluate_discover_ssh_hosts(case),
        "known_hosts" => evaluate_known_hosts(case),
        "stderr_tail" => evaluate_stderr_tail(case),
        "tunnel_runtime_reuse" => evaluate_tunnel_runtime_reuse(case),
        "peer_links" => evaluate_peer_links(case),
        "linked_snapshot_hash" => evaluate_linked_snapshot_hash(case),
        other => panic!("unsupported vector kind: {other}"),
    }
}

fn evaluate_discover_ssh_hosts(case: &Value) -> Value {
    let tmp = tempdir().unwrap();
    let ssh_dir = tmp.path();

    if let Some(files) = case["files"].as_object() {
        for (rel, content) in files {
            let dest = ssh_dir.join(rel);
            fs::create_dir_all(dest.parent().unwrap()).unwrap();
            fs::write(dest, content.as_str().unwrap()).unwrap();
        }
    }

    let mut _mode_guards = Vec::new();
    if let Some(blocked_dirs) = case["blocked_dirs"].as_array() {
        for rel in blocked_dirs {
            let dir = ssh_dir.join(rel.as_str().unwrap());
            fs::create_dir_all(&dir).unwrap();
            #[cfg(unix)]
            {
                fs::set_permissions(&dir, fs::Permissions::from_mode(0o000)).unwrap();
                _mode_guards.push(ModeRestoreGuard(dir));
            }
        }
    }

    if let Some(config) = case["config"].as_str() {
        fs::write(ssh_dir.join("config"), config).unwrap();
    }
    if let Some(known_hosts) = case["known_hosts"].as_str() {
        fs::write(ssh_dir.join("known_hosts"), known_hosts).unwrap();
    }

    let discovered = discover_ssh_hosts(ssh_dir).unwrap();
    let hosts: Vec<Value> = discovered
        .into_iter()
        .map(|h| {
            let source = match h.source {
                SshHostSource::Config => "Config",
                SshHostSource::KnownHosts => "KnownHosts",
            };
            json!({
                "alias": h.alias,
                "hostname": h.hostname,
                "user": h.user,
                "port": h.port,
                "identity_files": h.identity_files,
                "source": source,
            })
        })
        .collect();

    json!({ "hosts": hosts })
}

fn evaluate_known_hosts(case: &Value) -> Value {
    let mut hosts = Vec::new();
    for line in case["lines"].as_array().unwrap() {
        for host in parse_known_hosts_line(line.as_str().unwrap()) {
            let source = match host.source {
                SshHostSource::Config => "Config",
                SshHostSource::KnownHosts => "KnownHosts",
            };
            hosts.push(json!({
                "alias": host.alias,
                "port": host.port,
                "source": source,
            }));
        }
    }
    json!({ "hosts": hosts })
}

fn evaluate_stderr_tail(case: &Value) -> Value {
    let prefix_ascii = case["prefix_ascii"].as_str().unwrap();
    let prefix_count = case["prefix_count"].as_u64().unwrap() as usize;
    let tail_char = case["tail_utf8_char"].as_str().unwrap();
    let tail_count = case["tail_count"].as_u64().unwrap() as usize;
    let max_chars = case["max_chars"].as_u64().unwrap() as usize;
    let short_input = case["short_input"].as_str().unwrap();

    let mut input = prefix_ascii.repeat(prefix_count);
    let expected_tail = tail_char.repeat(tail_count);
    input.push_str(&expected_tail);

    let tail = preserve_stderr_tail(&input, max_chars);
    let expected_char = tail_char.chars().next().unwrap();
    json!({
        "char_count": tail.chars().count(),
        "byte_len": tail.len(),
        "starts_with_tail_char": tail.starts_with(tail_char),
        "all_tail_char": tail.chars().all(|c| c == expected_char),
        "short_preserved": preserve_stderr_tail(short_input, max_chars),
        "matches_expected_tail": tail == expected_tail,
    })
}

fn evaluate_tunnel_runtime_reuse(case: &Value) -> Value {
    let runtimes: Vec<ServerRuntimeRecord> = case["runtimes"]
        .as_array()
        .unwrap()
        .iter()
        .map(|item| ServerRuntimeRecord {
            node_id: NodeId::from(item["node_id"].as_str().unwrap()),
            port: item["port"].as_u64().unwrap() as u16,
            boot_id: item["boot_id"].as_str().unwrap().to_owned(),
            pid: item["pid"].as_u64().unwrap() as u32,
            proc_start_ticks: item["proc_start_ticks"].as_u64().unwrap(),
        })
        .collect();

    let mut live_probes: BTreeMap<u32, (String, u64)> = BTreeMap::new();
    for (pid_str, val) in case["live_probes"].as_object().unwrap() {
        let pid: u32 = pid_str.parse().unwrap();
        live_probes.insert(
            pid,
            (
                val["boot_id"].as_str().unwrap().to_owned(),
                val["proc_start_ticks"].as_u64().unwrap(),
            ),
        );
    }

    let mut resolved = serde_json::Map::new();
    for lookup in case["alias_lookups"].as_array().unwrap() {
        let alias = lookup["alias"].as_str().unwrap();
        let node_id = NodeId::from(lookup["node_id"].as_str().unwrap());
        let reused = find_reusable_runtime_for_node(&runtimes, &node_id, |pid| {
            live_probes.get(&pid).cloned()
        });
        resolved.insert(
            alias.to_owned(),
            match reused {
                Some(rt) => json!({
                    "node_id": rt.node_id.as_str(),
                    "port": rt.port,
                    "pid": rt.pid,
                }),
                None => Value::Null,
            },
        );
    }

    json!({ "resolved": resolved })
}

fn evaluate_peer_links(case: &Value) -> Value {
    let mut probe_timeouts_ms = serde_json::Map::new();
    for host in case["hosts"].as_array().unwrap() {
        let h = host.as_str().unwrap();
        let ms = PeerLinkRegistry::probe_timeout_for_host(h).as_millis() as u64;
        probe_timeouts_ms.insert(h.to_owned(), json!(ms));
    }

    let registry = PeerLinkRegistry::new();
    let token = registry.issue_pairing_token();
    let peer = NodeId::from(case["peer_node_id"].as_str().unwrap());
    let first_redeem_ok = registry.redeem_pairing_token(&token, peer.clone()).is_ok();
    let is_paired_after_redeem = registry.is_paired(&peer);
    let replay_redeem_error = match registry.redeem_pairing_token(&token, peer) {
        Ok(()) => "accepted",
        Err(nacson_ssh::SshError::InvalidPairingToken) => "invalid_pairing_token",
        Err(nacson_ssh::SshError::PairingTokenExpired) => "pairing_token_expired",
        Err(_) => "other_error",
    };

    json!({
        "probe_timeouts_ms": probe_timeouts_ms,
        "token_hex_len": token.len(),
        "first_redeem_ok": first_redeem_ok,
        "is_paired_after_redeem": is_paired_after_redeem,
        "replay_redeem_error": replay_redeem_error,
    })
}

fn build_summary(env_id: &str, thread_id: &str, title: &str, seq: u64) -> ThreadSummary {
    ThreadSummary::new_bounded(
        GlobalThreadRef::new(EnvironmentId::from(env_id), ThreadId::from(thread_id)),
        title.to_owned(),
        ThreadKindTag::WorktreeAgent,
        Some(ProjectId::from("nac-son")),
        ShelfBucket::Working,
        false,
        false,
        None,
        None,
        Etag::from_hash_hex(&"a".repeat(64)),
        SeqCursor(seq),
    )
}

fn evaluate_linked_snapshot_hash(case: &Value) -> Value {
    let seq = case["seq"].as_u64().unwrap();
    let env_id = case["env_id"].as_str().unwrap();
    let thread_id = case["thread_id"].as_str().unwrap();
    let title_a = case["title_a"].as_str().unwrap();
    let title_b = case["title_b"].as_str().unwrap();

    let window_a = [build_summary(env_id, thread_id, title_a, seq)];
    let window_b = [build_summary(env_id, thread_id, title_b, seq)];

    let hash_a1 = PeerLinkRegistry::linked_snapshot_hash(&window_a);
    let hash_a2 = PeerLinkRegistry::linked_snapshot_hash(&window_a);
    let hash_b = PeerLinkRegistry::linked_snapshot_hash(&window_b);

    let etag_format_valid = hash_a1.as_str().starts_with("\"blake3:")
        && hash_a1.as_str().ends_with('"')
        && hash_a1.as_str().len() == "\"blake3:".len() + 64 + 1;

    json!({
        "same_last_seq": seq,
        "etag_format_valid": etag_format_valid,
        "same_input_deterministic": hash_a1 == hash_a2,
        "linked_snapshot_hash_equal": hash_a1 == hash_b,
    })
}

fn reference_ssh_g(alias: &str, config_path: &Path) -> Value {
    let output = Command::new("ssh")
        .arg("-F")
        .arg(config_path)
        .arg("-G")
        .arg("--")
        .arg(alias)
        .stdin(Stdio::null())
        .output()
        .expect("system ssh binary must be executable");
    assert!(
        output.status.success(),
        "ssh -G failed for synthetic config alias {alias:?}: {}",
        String::from_utf8_lossy(&output.stderr)
    );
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
    let port: u16 = first("port").map(|p| p.parse().unwrap()).unwrap_or(22);
    let hostname = first("hostname").unwrap_or_else(|| alias.to_owned());
    let identity_files = raw.get("identityfile").cloned().unwrap_or_default();

    json!({
        "alias": alias,
        "hostname": hostname,
        "user": first("user"),
        "port": port,
        "identity_files": identity_files,
        "proxy_jump": first_non_none("proxyjump"),
        "control_path": first_non_none("controlpath"),
    })
}

fn resolved_to_json(r: &nacson_ssh::ResolvedSshHost) -> Value {
    json!({
        "alias": r.alias,
        "hostname": r.hostname,
        "user": r.user,
        "port": r.port,
        "identity_files": r.identity_files,
        "proxy_jump": r.proxy_jump,
        "control_path": r.control_path,
    })
}

#[derive(Debug, Default, Clone, Copy)]
struct ConfiguredFields {
    hostname: bool,
    user: bool,
    port: bool,
    identity_files: bool,
}

fn synth_stanza_matches(st: &SynthStanza, alias: &str) -> bool {
    if st.include_negated
        && let Some(suffix) = alias.strip_prefix("never-match-")
        && suffix.chars().count() == 1
    {
        return false;
    }
    st.aliases.iter().any(|a| a == alias) || (st.include_wildcard && alias.starts_with("wild-"))
}

fn configured_fields_for_alias(
    alias: &str,
    include_stanzas: &[SynthStanza],
    main_stanzas: &[SynthStanza],
    has_case_sensitive_negation: bool,
) -> ConfiguredFields {
    let mut cfg = ConfiguredFields::default();
    for st in include_stanzas.iter().chain(main_stanzas.iter()) {
        if !synth_stanza_matches(st, alias) {
            continue;
        }
        cfg.hostname |= st.hostname.is_some();
        cfg.user |= st.user.is_some();
        cfg.port |= st.port.is_some();
        cfg.identity_files |= !st.identity_files.is_empty();
    }
    if has_case_sensitive_negation {
        cfg.user = true;
        if alias == "skipcase" {
            cfg.port = true;
        }
    }
    cfg
}

fn explicit_discovery_pair(
    host: &nacson_ssh::DiscoveredSshHost,
    oracle: &Value,
    baseline: &Value,
    configured: ConfiguredFields,
) -> (Value, Value) {
    let mut expected = serde_json::Map::new();
    let mut actual = serde_json::Map::new();
    if configured.hostname || oracle["hostname"] != baseline["hostname"] || host.hostname.is_some()
    {
        expected.insert("hostname".into(), oracle["hostname"].clone());
        actual.insert(
            "hostname".into(),
            host.hostname
                .as_deref()
                .map(|h| json!(h.to_ascii_lowercase()))
                .unwrap_or(Value::Null),
        );
    }
    if configured.user || oracle["user"] != baseline["user"] || host.user.is_some() {
        expected.insert("user".into(), oracle["user"].clone());
        actual.insert(
            "user".into(),
            host.user.as_deref().map(|u| json!(u)).unwrap_or(Value::Null),
        );
    }
    if configured.port || oracle["port"] != baseline["port"] || host.port.is_some() {
        expected.insert("port".into(), oracle["port"].clone());
        actual.insert(
            "port".into(),
            host.port.map(|p| json!(p)).unwrap_or(Value::Null),
        );
    }
    if configured.identity_files
        || oracle["identity_files"] != baseline["identity_files"]
        || !host.identity_files.is_empty()
    {
        expected.insert("identity_files".into(), oracle["identity_files"].clone());
        actual.insert("identity_files".into(), json!(host.identity_files));
    }
    (Value::Object(expected), Value::Object(actual))
}

#[derive(Debug, Clone)]
struct SynthStanza {
    use_equals: bool,
    equals_spaces: bool,
    use_tab_indent: bool,
    aliases: Vec<String>,
    include_negated: bool,
    include_wildcard: bool,
    hostname: Option<String>,
    user: Option<String>,
    port: Option<u16>,
    identity_files: Vec<(IdentityQuote, String)>,
    trailing_comment: bool,
}

#[derive(Debug, Clone, Copy)]
enum IdentityQuote {
    DoubleQuoted,
    SingleQuoted,
    BackslashEscaped,
}

fn format_identity_path(style: IdentityQuote, raw: &str) -> String {
    match style {
        IdentityQuote::DoubleQuoted => {
            let escaped = raw.replace('\\', "\\\\").replace('"', "\\\"");
            format!("\"{escaped}\"")
        }
        IdentityQuote::SingleQuoted => {
            let escaped = raw.replace('\\', "\\\\").replace('\'', "\\'");
            format!("'{escaped}'")
        }
        IdentityQuote::BackslashEscaped => raw.replace('\\', "\\\\").replace(' ', "\\ "),
    }
}

fn format_stanza(s: &SynthStanza) -> String {
    let mut out = String::new();
    let mut patterns = s.aliases.clone();
    if s.include_wildcard {
        patterns.push("wild-*".to_owned());
    }
    if s.include_negated {
        patterns.push("!never-match-?".to_owned());
    }
    let sep = if s.use_equals {
        if s.equals_spaces { " = " } else { "=" }
    } else {
        " "
    };
    out.push_str(&format!("Host{sep}{}", patterns.join(" ")));
    if s.trailing_comment {
        out.push_str(" # stanza comment");
    }
    out.push('\n');
    let indent = if s.use_tab_indent { "\t" } else { "  " };
    if let Some(h) = &s.hostname {
        out.push_str(&format!("{indent}HostName{sep}{h}"));
        if s.trailing_comment {
            out.push_str(" # host comment");
        }
        out.push('\n');
    }
    if let Some(u) = &s.user {
        out.push_str(&format!("{indent}User{sep}{u}\n"));
    }
    if let Some(p) = s.port {
        out.push_str(&format!("{indent}Port{sep}{p}\n"));
    }
    for (style, path) in &s.identity_files {
        out.push_str(&format!(
            "{indent}IdentityFile {}{}\n",
            format_identity_path(*style, path),
            if s.trailing_comment { " # key comment" } else { "" }
        ));
    }
    out
}

fn alias_strategy() -> impl Strategy<Value = String> {
    "[a-zA-Z][a-zA-Z0-9._-]{1,10}".prop_filter("valid non-wildcard alias", |a| {
        validate_ssh_alias(a).is_ok()
    })
}

fn hostname_strategy() -> impl Strategy<Value = String> {
    "[a-zA-Z][a-zA-Z0-9-]{0,8}\\.(example|test)"
}

fn user_strategy() -> impl Strategy<Value = String> {
    "[a-z][a-z0-9_]{0,8}"
}

fn identity_strategy() -> impl Strategy<Value = (IdentityQuote, String)> {
    (
        prop_oneof![
            Just(IdentityQuote::DoubleQuoted),
            Just(IdentityQuote::SingleQuoted),
            Just(IdentityQuote::BackslashEscaped),
        ],
        "[a-z0-9]{1,5}",
        "[a-z0-9]{1,5}",
        prop::bool::ANY,
        prop::bool::ANY,
    )
        .prop_map(|(style, d1, d2, add_backslash, add_quote)| {
            let mut path = format!("/tmp/{d1} dir/{d2}_key");
            if add_backslash && !matches!(style, IdentityQuote::BackslashEscaped) {
                path = format!("/tmp/{d1}\\sub dir/{d2}_key");
            }
            if add_quote && matches!(style, IdentityQuote::DoubleQuoted) {
                path = format!("/tmp/{d1} \"q\" dir/{d2}_key");
            }
            (style, path)
        })
}

fn stanza_strategy() -> impl Strategy<Value = SynthStanza> {
    (
        prop::bool::ANY,
        prop::bool::ANY,
        prop::bool::ANY,
        prop::collection::vec(alias_strategy(), 1..=2),
        prop::bool::ANY,
        prop::bool::ANY,
        prop::option::of(hostname_strategy()),
        prop::option::of(user_strategy()),
        prop::option::of(1u16..=65535u16),
        prop::collection::vec(identity_strategy(), 0..=2),
        prop::bool::ANY,
    )
        .prop_map(
            |(
                use_equals,
                equals_spaces,
                use_tab_indent,
                aliases,
                include_negated,
                include_wildcard,
                hostname,
                user,
                port,
                identity_files,
                trailing_comment,
            )| SynthStanza {
                use_equals,
                equals_spaces,
                use_tab_indent,
                aliases,
                include_negated,
                include_wildcard,
                hostname,
                user,
                port,
                identity_files,
                trailing_comment,
            },
        )
}

#[test]
fn t3code_ssh_and_peer_link_oracle_vectors_produce_zero_structural_diff_fingerprints() {
    let vectors: serde_json::Value =
        serde_json::from_str(include_str!("../../../tests/oracle_corpus/t3code_ssh_vectors.json"))
            .unwrap();
    for case in vectors["cases"].as_array().unwrap() {
        let actual = evaluate_nacson_ssh_case(case);
        let diffs = fingerprint_structural_diff("t3code_ssh", &case["expected"], &actual);
        assert!(diffs.is_empty(), "divergent cluster hashes: {:?}", diffs);
    }
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(250))]
    #[test]
    fn proptest_openssh_readconf_matches_live_ssh_g_oracle_250_cases(
        include_stanzas in prop::collection::vec(stanza_strategy(), 0..=1),
        main_stanzas in prop::collection::vec(stanza_strategy(), 1..=3),
        has_case_sensitive_negation in prop::bool::ANY,
    ) {
        let tmp = tempdir().unwrap();
        let ssh_dir = tmp.path();
        let config_d = ssh_dir.join("config.d");
        fs::create_dir_all(&config_d).unwrap();

        let mut cfg = String::from("# synthetic fuzz config\n");
        let mut expected_order = Vec::new();
        if !include_stanzas.is_empty() {
            let mut inc_body = String::new();
            for st in &include_stanzas {
                inc_body.push_str(&format_stanza(st));
                for a in &st.aliases {
                    if !expected_order.contains(a) {
                        expected_order.push(a.clone());
                    }
                }
            }
            fs::write(config_d.join("01-synth.conf"), inc_body).unwrap();
            cfg.push_str(&format!("Include {}/*.conf\n", config_d.display()));
        }

        for st in &main_stanzas {
            cfg.push_str(&format_stanza(st));
            for a in &st.aliases {
                if !expected_order.contains(a) {
                    expected_order.push(a.clone());
                }
            }
        }

        if has_case_sensitive_negation {
            cfg.push_str(
                "Host SKIPCASE\n  User wrongcaseuser\nHost * !SKIPCASE\n  User fallbackuser\nHost skipcase\n  Port 2245\n",
            );
            for case_alias in ["SKIPCASE", "skipcase"] {
                if !expected_order.iter().any(|a| a == case_alias) {
                    expected_order.push(case_alias.to_owned());
                }
            }
        }

        let cfg_path = ssh_dir.join("config");
        fs::write(&cfg_path, &cfg).unwrap();

        let discovered = discover_ssh_hosts(ssh_dir).unwrap();
        let actual_aliases: Vec<String> = discovered
            .iter()
            .filter(|h| h.source == SshHostSource::Config)
            .map(|h| h.alias.clone())
            .collect();
        let alias_diffs = fingerprint_structural_diff(
            "readconf_aliases",
            &json!(expected_order),
            &json!(actual_aliases),
        );
        prop_assert!(
            alias_diffs.is_empty(),
            "alias discovery diffs: {:?}\nconfig:\n{}",
            alias_diffs,
            cfg
        );

        for host in discovered.iter().filter(|h| h.source == SshHostSource::Config) {
            let oracle = reference_ssh_g(&host.alias, &cfg_path);
            let resolved = resolve_ssh_host_with_config(&host.alias, Some(&cfg_path)).unwrap();
            let resolved_diffs = fingerprint_structural_diff(
                "readconf_resolve",
                &oracle,
                &resolved_to_json(&resolved),
            );
            prop_assert!(
                resolved_diffs.is_empty(),
                "resolve diffs: {:?}\nconfig:\n{}",
                resolved_diffs,
                cfg
            );

            let baseline = reference_ssh_g(&host.alias, Path::new("/dev/null"));
            let configured = configured_fields_for_alias(
                &host.alias,
                &include_stanzas,
                &main_stanzas,
                has_case_sensitive_negation,
            );
            let (expected_explicit, actual_explicit) =
                explicit_discovery_pair(host, &oracle, &baseline, configured);
            let explicit_diffs = fingerprint_structural_diff(
                "readconf_discover_fields",
                &expected_explicit,
                &actual_explicit,
            );
            prop_assert!(
                explicit_diffs.is_empty(),
                "discover field diffs for alias {:?}: {:?}\nconfig:\n{}",
                host.alias,
                explicit_diffs,
                cfg
            );
        }
    }
}

#[test]
fn dropped_explicit_directive_in_discovery_produces_diff_fingerprint() {
    let dropped = nacson_ssh::DiscoveredSshHost {
        alias: "dropbox".into(),
        hostname: None,
        user: None,
        port: None,
        identity_files: Vec::new(),
        source: SshHostSource::Config,
    };
    let baseline = json!({
        "hostname": "dropbox",
        "user": "defaultuser",
        "port": 22,
        "identity_files": ["/home/u/.ssh/id_rsa"],
    });
    let oracle_non_default = json!({
        "hostname": "real.example",
        "user": "ops",
        "port": 2222,
        "identity_files": ["/tmp/custom_key"],
    });
    let (expected, actual) = explicit_discovery_pair(
        &dropped,
        &oracle_non_default,
        &baseline,
        ConfiguredFields::default(),
    );
    let diffs = fingerprint_structural_diff("readconf_discover_fields", &expected, &actual);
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

    let (expected_same, actual_same) = explicit_discovery_pair(
        &dropped,
        &baseline,
        &baseline,
        ConfiguredFields {
            hostname: true,
            user: true,
            port: true,
            identity_files: true,
        },
    );
    let same_diffs =
        fingerprint_structural_diff("readconf_discover_fields", &expected_same, &actual_same);
    assert_eq!(same_diffs.len(), 4);
}

#[test]
fn seeded_negative_controls() {
    let tmp = tempdir().unwrap();
    assert_seeded_bug_1_corpus_mutation(tmp.path());
    assert_seeded_bug_2_divergent_window_etag();
    assert_seeded_bug_3_recycled_launch_lock_pid(tmp.path());
    assert_seeded_bug_4_unquoted_identity_space(tmp.path());
}

fn assert_seeded_bug_1_corpus_mutation(root: &Path) {
    let corpus_dir = root.join("tests/oracle_corpus");
    fs::create_dir_all(&corpus_dir).unwrap();
    let vector_path = corpus_dir.join("t3code_ssh_vectors.json");
    let manifest_path = root.join("docs/superpowers/verification/oracle-manifest.blake3");
    let original_bytes = fs::read(
        Path::new(env!("CARGO_MANIFEST_DIR")).join("../../tests/oracle_corpus/t3code_ssh_vectors.json"),
    )
    .unwrap();
    fs::write(&vector_path, &original_bytes).unwrap();
    seal_oracle_manifest(&manifest_path, root, &["tests/oracle_corpus"]).unwrap();

    let mut mutated_json: Value = serde_json::from_slice(&original_bytes).unwrap();
    mutated_json["cases"][0]["expected"]["hosts"][0]["port"] = json!(65535);
    let mutated_bytes = serde_json::to_vec(&mutated_json).unwrap();
    fs::write(&vector_path, &mutated_bytes).unwrap();
    assert!(
        matches!(
            verify_oracle_manifest(&manifest_path, root),
            Err(ManifestError::HashMismatch { .. })
        ),
        "seeded bug 1 missed: manifest failed to catch mutated corpus vector"
    );
    let orig_case: Value = serde_json::from_slice(&original_bytes).unwrap();
    let diffs = fingerprint_structural_diff(
        "t3code_ssh",
        &orig_case["cases"][0]["expected"],
        &mutated_json["cases"][0]["expected"],
    );
    assert!(
        !diffs.is_empty(),
        "seeded bug 1 missed: fingerprint_structural_diff returned empty on mutated vector"
    );
}

fn assert_seeded_bug_2_divergent_window_etag() {
    let window_a = [build_summary("local", "th-42", "window-alpha", 42)];
    let window_b = [build_summary("local", "th-42", "window-beta", 42)];
    assert_eq!(window_a[0].last_seq, window_b[0].last_seq);
    assert_ne!(
        PeerLinkRegistry::linked_snapshot_hash(&window_a),
        PeerLinkRegistry::linked_snapshot_hash(&window_b),
        "seeded bug 2 missed: divergent summary windows at equal SeqCursor collided"
    );
}

fn assert_seeded_bug_3_recycled_launch_lock_pid(root: &Path) {
    let lock_path = root.join("state/.launch.lock");
    let stale = LaunchLockRecord {
        pid: 4242,
        boot_id: "boot-a".into(),
        proc_start_ticks: 9001,
        port: 3773,
    };
    let fresh = LaunchLockRecord {
        pid: 5151,
        boot_id: "boot-b".into(),
        proc_start_ticks: 100,
        port: 3774,
    };
    assert!(!stale.matches_live_process(4242, "boot-b", 9001));
    assert!(!stale.matches_live_process(4242, "boot-a", 9999));
    assert_eq!(
        acquire_launch_lock_with_probe(&lock_path, &stale, |_| None).unwrap(),
        LockAcquireOutcome::Acquired
    );
    assert_eq!(
        acquire_launch_lock_with_probe(&lock_path, &fresh, |pid| {
            (pid == 4242).then(|| ("boot-a".to_owned(), 9999))
        })
        .unwrap(),
        LockAcquireOutcome::Acquired,
        "seeded bug 3 missed: recycled launch lock PID was not reclaimed"
    );
}

fn assert_seeded_bug_4_unquoted_identity_space(root: &Path) {
    let bad_ssh_dir = root.join("bad_ssh");
    fs::create_dir_all(&bad_ssh_dir).unwrap();
    let bad_cfg = bad_ssh_dir.join("config");
    fs::write(
        &bad_cfg,
        "Host spacebox\n  IdentityFile /tmp/dir with space/id_ed25519\n",
    )
    .unwrap();
    assert!(
        matches!(discover_ssh_hosts(&bad_ssh_dir), Err(SshError::InvalidConfig(_))),
        "seeded bug 4 missed: discover_ssh_hosts silently accepted unquoted space in IdentityFile path"
    );
    assert!(
        matches!(
            resolve_ssh_host_with_config("spacebox", Some(&bad_cfg)),
            Err(SshError::CommandFailed { .. })
        ),
        "seeded bug 4 missed: resolve_ssh_host_with_config silently accepted unquoted space in IdentityFile path"
    );
}
