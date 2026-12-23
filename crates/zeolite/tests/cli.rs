//! Runs the real `zeolite` binary for the local, offline subcommands.

use std::path::PathBuf;
use std::process::{Command as Process, Output};
use zeolite::state::{Command, State};
use zeolite_raft::{Entry, HardState, Ready, Storage};

fn zeolite(args: &[&str]) -> Output {
    Process::new(env!("CARGO_BIN_EXE_zeolite"))
        .args(args)
        .output()
        .expect("the binary runs")
}

fn json(output: &Output) -> serde_json::Value {
    serde_json::from_slice(&output.stdout).unwrap_or_else(|e| {
        panic!(
            "stdout is not JSON ({e}): {}\nstderr: {}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        )
    })
}

fn temp_path(name: &str) -> PathBuf {
    let path = std::env::temp_dir().join(format!("zeolite-cli-{name}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&path);
    let _ = std::fs::remove_file(&path);
    path
}

fn program(name: &str) -> PathBuf {
    let path = temp_path(name);
    std::fs::write(
        &path,
        "fn add(a, b) { store(0, a + b); return a + b; }\nfn div(a, b) { return a / b; }\n",
    )
    .unwrap();
    path
}

#[test]
fn zel_reports_results_and_traps_as_json() {
    let file = program("json.zel");
    let file = file.to_str().unwrap();

    let out = zeolite(&["zel", file, "--call", "add", "--args", "2,-5", "--json"]);
    assert!(out.status.success());
    let value = json(&out);
    assert_eq!(value["result"], -3);
    assert_eq!(value["backend"], "jit");
    assert_eq!(value["function"], "add");
    assert!(value["gas_used"].as_u64().unwrap() > 0);
    assert_eq!(value["memory_sha256"].as_str().unwrap().len(), 64);

    // A trap is a completed run, reported in the JSON rather than as a failure.
    let out = zeolite(&[
        "zel",
        file,
        "--call",
        "div",
        "--args",
        "1,0",
        "--json",
        "--interpret",
    ]);
    assert!(out.status.success());
    let value = json(&out);
    assert_eq!(value["trap"], "division by zero");
    assert_eq!(value["backend"], "interpreter");
    assert!(value.get("result").is_none());

    // Without --json a trap is still an error exit.
    let out = zeolite(&["zel", file, "--call", "div", "--args", "1,0"]);
    assert!(!out.status.success());
    std::fs::remove_file(file).unwrap();
}

#[test]
fn zel_compare_runs_both_backends() {
    let file = program("compare.zel");
    let file = file.to_str().unwrap();
    let out = zeolite(&[
        "zel",
        file,
        "--call",
        "add",
        "--args",
        "40,2",
        "--compare",
        "--json",
    ]);
    assert!(out.status.success());
    let value = json(&out);
    assert_eq!(value["agree"], true);
    assert_eq!(value["interpreter"]["result"], 42);
    assert_eq!(value["jit"]["result"], 42);
    assert_eq!(value["interpreter"]["gas_used"], value["jit"]["gas_used"]);
    assert_eq!(
        value["interpreter"]["memory_sha256"],
        value["jit"]["memory_sha256"]
    );

    // Out of gas partway through, on both.
    let out = zeolite(&[
        "zel",
        file,
        "--call",
        "add",
        "--args",
        "1,1",
        "--gas",
        "1",
        "--compare",
    ]);
    assert!(out.status.success());
    let text = String::from_utf8_lossy(&out.stdout);
    assert_eq!(text.matches("trap: out of gas").count(), 2, "{text}");

    let out = zeolite(&["zel", file, "--compare", "--interpret"]);
    assert!(!out.status.success(), "--compare and --interpret conflict");
    std::fs::remove_file(file).unwrap();
}

#[test]
fn inspect_reports_a_data_directory_without_changing_it() {
    let dir = temp_path("inspect");
    let (mut storage, _) = Storage::open(&dir).unwrap();
    let deploy = Command::DeployZel {
        tenant: "acme".into(),
        name: "counter".into(),
        source: "fn add(n) { let v = load(0) + n; store(0, v); return v; }".into(),
        memory_bytes: 64,
    };
    let add = Command::Execute {
        tenant: "acme".into(),
        name: "counter".into(),
        function: "add".into(),
        args: vec![7],
        gas: 10_000,
    };
    let entries: Vec<Entry> = [Vec::new(), postcard_bytes(&deploy), postcard_bytes(&add)]
        .into_iter()
        .enumerate()
        .map(|(i, data)| Entry {
            term: 1,
            index: i as u64 + 1,
            data,
        })
        .collect();
    storage
        .persist(&Ready {
            entries,
            hard_state: Some(HardState {
                term: 1,
                voted_for: Some(1),
                commit: 3,
            }),
            ..Ready::default()
        })
        .unwrap();
    drop(storage);
    let wal_before = std::fs::read(dir.join("wal")).unwrap();

    let mut expected = State::default();
    expected.apply(deploy);
    expected.apply(add);

    let out = zeolite(&["inspect", dir.to_str().unwrap(), "--json"]);
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let value = json(&out);
    assert_eq!(value["log"]["last_index"], 3);
    assert_eq!(value["log"]["commit_index"], 3);
    assert_eq!(value["commands"]["deploy_zel"], 1);
    assert_eq!(value["commands"]["execute"], 1);
    assert_eq!(value["commands"]["noop"], 1);
    assert_eq!(value["state"]["digest"], expected.digest());
    assert_eq!(value["wal"]["torn_bytes"], 0);
    assert!(value["snapshot"].is_null());

    let out = zeolite(&["inspect", dir.to_str().unwrap()]);
    assert!(out.status.success());
    assert!(String::from_utf8_lossy(&out.stdout).contains(&expected.digest()));
    assert_eq!(std::fs::read(dir.join("wal")).unwrap(), wal_before);
    assert!(!dir.join("snapshot").exists());

    let missing = temp_path("inspect-missing");
    let out = zeolite(&["inspect", missing.to_str().unwrap()]);
    assert!(!out.status.success());
    assert!(!missing.exists(), "inspect must not create the directory");
    std::fs::remove_dir_all(&dir).unwrap();
}

#[test]
fn wasm_reports_json_output() {
    use std::io::Write;
    use std::process::Stdio;
    let wasm = wat::parse_str(
        r#"(module
            (memory (export "memory") 1)
            (func (export "alloc") (param i32) (result i32) (i32.const 1024))
            (func (export "handle") (param $ptr i32) (param $len i32) (result i64)
                (i64.or
                    (i64.shl (i64.extend_i32_u (local.get $ptr)) (i64.const 32))
                    (i64.extend_i32_u (local.get $len))))
        )"#,
    )
    .unwrap();
    let file = temp_path("echo.wasm");
    std::fs::write(&file, &wasm).unwrap();
    let mut child = Process::new(env!("CARGO_BIN_EXE_zeolite"))
        .args(["wasm", file.to_str().unwrap(), "--json"])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    child
        .stdin
        .as_mut()
        .unwrap()
        .write_all(b"hello-zeolite")
        .unwrap();
    let out = child.wait_with_output().unwrap();
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let value = json(&out);
    assert_eq!(value["ok"], true);
    assert_eq!(value["output_utf8"], "hello-zeolite");
    assert_eq!(value["output_bytes"], 13);
    assert_eq!(value["output_sha256"].as_str().unwrap().len(), 64);
    assert!(value["fuel_used"].as_u64().unwrap() > 0);
    std::fs::remove_file(&file).unwrap();
}

fn postcard_bytes(command: &Command) -> Vec<u8> {
    postcard::to_allocvec(command).unwrap()
}

#[test]
fn serve_rejects_bad_keys_tokens_and_peers() {
    let dir = temp_path("serve-config");
    std::fs::create_dir_all(&dir).unwrap();
    let file = |name: &str, text: &str| {
        let path = dir.join(name);
        std::fs::write(&path, text).unwrap();
        path.to_str().unwrap().to_string()
    };
    let good = file("good.key", &"ab".repeat(32));
    // 64 bytes, but slicing it in pairs lands inside a character.
    let accented = file("bad.key", &format!("a{}b", "\u{e9}".repeat(31)));
    let token = file("token", "secret");
    let empty = file("empty", "\n");
    let data = dir.join("data").to_str().unwrap().to_string();
    let peer2 = "2=127.0.0.1:1=127.0.0.1:1";
    let peer1 = "1=127.0.0.1:1=127.0.0.1:1";
    for (key, token, peers, expected) in [
        (&accented, &token, vec![], "64 hex characters"),
        (&good, &empty, vec![], "is empty"),
        (&good, &token, vec![peer1], "own --id"),
        (&good, &token, vec![peer2, peer2], "given twice"),
    ] {
        let mut args = vec!["serve", "--id", "1", "--raft", "127.0.0.1:0"];
        args.extend(["--http", "127.0.0.1:0", "--data", &data]);
        args.extend(["--key-file", key, "--token-file", token]);
        for peer in peers {
            args.extend(["--peer", peer]);
        }
        let out = zeolite(&args);
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert_eq!(out.status.code(), Some(1), "{stderr}");
        assert!(stderr.contains(expected), "{stderr}");
    }
    let _ = std::fs::remove_dir_all(&dir);
}
