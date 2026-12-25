use std::env;
use std::path::PathBuf;
use std::process::ExitCode;

use nacson_oracle::{seal_oracle_manifest, self_test_tamper_gate, verify_oracle_manifest};

fn main() -> ExitCode {
    match run() {
        Ok(()) => ExitCode::SUCCESS,
        Err(msg) => {
            eprintln!("error: {msg}");
            ExitCode::FAILURE
        }
    }
}

fn run() -> Result<(), String> {
    let mut args = env::args().skip(1);
    let command = args.next().ok_or_else(usage)?;

    match command.as_str() {
        "check" => {
            let (manifest, root, _) = parse_manifest_args(args)?;
            verify_oracle_manifest(&manifest, &root).map_err(|e| e.to_string())?;
            println!("ORACLE_MANIFEST_OK");
            Ok(())
        }
        "seal" => {
            let (manifest, root, targets) = parse_manifest_args(args)?;
            if targets.is_empty() {
                return Err(usage());
            }
            let target_refs: Vec<&str> = targets.iter().map(String::as_str).collect();
            let added = seal_oracle_manifest(&manifest, &root, &target_refs)
                .map_err(|e| e.to_string())?;
            println!("ORACLE_MANIFEST_SEALED added={added}");
            Ok(())
        }
        "self-test" => {
            if args.next().is_some() {
                return Err(usage());
            }
            self_test_tamper_gate().map_err(|e| e.to_string())?;
            println!("ORACLE_TAMPER_SELF_TEST_OK");
            Ok(())
        }
        _ => Err(usage()),
    }
}

fn parse_manifest_args(
    mut args: impl Iterator<Item = String>,
) -> Result<(PathBuf, PathBuf, Vec<String>), String> {
    let mut manifest = None;
    let mut root = None;
    let mut targets = Vec::new();

    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--manifest" => {
                manifest = Some(PathBuf::from(args.next().ok_or_else(usage)?));
            }
            "--root" => {
                root = Some(PathBuf::from(args.next().ok_or_else(usage)?));
            }
            other if other.starts_with('-') => return Err(usage()),
            other => targets.push(other.to_owned()),
        }
    }

    let manifest = manifest.ok_or_else(usage)?;
    let root = root.ok_or_else(usage)?;
    Ok((manifest, root, targets))
}

fn usage() -> String {
    "usage: nacson-oracle-manifest <check|seal> --manifest <path> --root <dir> [targets...] | self-test".to_owned()
}
