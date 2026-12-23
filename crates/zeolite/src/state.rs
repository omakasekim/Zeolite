//! The replicated state machine: `State + Command -> New State + Result`.
//!
//! Every node applies the same commands in the same order, so `apply` must be a pure
//! function of the current state and the command. Compilation results and other local
//! caches stay outside the digest, and metering is deterministic, so all replicas agree.

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use std::sync::Arc;
use zeolite_jit::{Backend, Limits as JitLimits, Module};

pub const MAX_ZEL_SOURCE_BYTES: usize = 256 << 10;
pub const MAX_ZEL_MEMORY_BYTES: u64 = 16 << 20;
pub const MAX_EXEC_GAS: u64 = 1_000_000_000;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Command {
    /// Deploys a Zel program with persistent linear memory.
    DeployZel {
        tenant: String,
        name: String,
        source: String,
        memory_bytes: u64,
    },
    /// Stores a Wasm function for request-scoped invocation on any node.
    DeployWasm {
        tenant: String,
        name: String,
        wasm: Vec<u8>,
        webhook_secret: Option<Vec<u8>>,
    },
    /// Stores a micro-VM payload. Each node boots it when asked to.
    DeployVm {
        tenant: String,
        name: String,
        image: VmImage,
    },
    /// Runs a Zel function on every replica, mutating its replicated memory.
    Execute {
        tenant: String,
        name: String,
        function: String,
        args: Vec<i64>,
        gas: u64,
    },
    Remove {
        tenant: String,
        name: String,
    },
}

impl Command {
    /// A stable, lowercase name for the command's kind, used in reports.
    pub fn kind(&self) -> &'static str {
        match self {
            Command::DeployZel { .. } => "deploy_zel",
            Command::DeployWasm { .. } => "deploy_wasm",
            Command::DeployVm { .. } => "deploy_vm",
            Command::Execute { .. } => "execute",
            Command::Remove { .. } => "remove",
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum VmImage {
    RawX86LongMode(Vec<u8>),
    RawX86RealMode(Vec<u8>),
    RawAarch64(Vec<u8>),
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Output {
    Deployed,
    Removed,
    Executed {
        result: Result<i64, String>,
        gas_used: u64,
    },
    /// The command was committed but had no effect. Replicas all reject it identically.
    Rejected(String),
}

/// Serialized form of a workload, which is exactly what the digest covers.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
enum StoredWorkload {
    Zel {
        source: String,
        memory: Vec<u8>,
    },
    Wasm {
        wasm: Vec<u8>,
        webhook_secret: Option<Vec<u8>>,
    },
    Vm {
        image: VmImage,
    },
}

/// Read-only metadata snapshot for a deployed workload (never exposes secrets).
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct WorkloadSummary {
    pub tenant: String,
    pub name: String,
    pub kind: &'static str,
    pub code_bytes: usize,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub memory_bytes: Option<usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub memory_sha256: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub has_webhook_secret: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub arch: Option<&'static str>,
}

/// A deployed workload, with its compiled code held alongside the stored form.
pub enum Workload {
    Zel {
        source: String,
        memory: Vec<u8>,
        module: Arc<Module>,
    },
    Wasm {
        wasm: Arc<Vec<u8>>,
        webhook_secret: Option<Vec<u8>>,
    },
    Vm {
        image: VmImage,
    },
}

/// A private copy of a Zel workload's memory with its code, for a read-only call.
pub struct ZelQuery {
    memory: Vec<u8>,
    module: Arc<Module>,
}

impl ZelQuery {
    pub fn run(mut self, function: &str, args: &[i64], gas: u64) -> Output {
        call(&self.module, function, args, &mut self.memory, gas)
    }
}

/// Runs a function on the backend this node has for the module.
fn call(module: &Module, function: &str, args: &[i64], memory: &mut [u8], gas: u64) -> Output {
    let backend = if module.has_jit() {
        Backend::Jit
    } else {
        Backend::Interpreter
    };
    let limits = JitLimits::with_gas(gas.min(MAX_EXEC_GAS));
    match module.call(backend, function, args, memory, limits) {
        Ok(outcome) => Output::Executed {
            result: outcome.result.map_err(|t| t.to_string()),
            gas_used: outcome.gas_used,
        },
        Err(error) => Output::Rejected(error.to_string()),
    }
}

#[derive(Default)]
pub struct State {
    workloads: BTreeMap<(String, String), Workload>,
}

pub fn valid_name(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= 64
        && name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
}

fn compile(source: &str) -> Result<Arc<Module>, String> {
    // Native compilation can fail on hosts that forbid executable memory. Interpreted
    // modules behave identically, so falling back cannot fork replica state. A compile
    // error in the source itself is reported by both paths with the same message.
    let module = match Module::compile(source) {
        Ok(module) => module,
        Err(error) if error.message.starts_with("code generation failed") => {
            Module::compile_interpreted(source).map_err(|e| e.to_string())?
        }
        Err(error) => return Err(error.to_string()),
    };
    Ok(Arc::new(module))
}

impl State {
    pub fn get(&self, tenant: &str, name: &str) -> Option<&Workload> {
        self.workloads.get(&(tenant.to_string(), name.to_string()))
    }

    pub fn len(&self) -> usize {
        self.workloads.len()
    }

    pub fn is_empty(&self) -> bool {
        self.workloads.is_empty()
    }

    /// Returns counts of deployed workloads by execution tier: `(zel, wasm, vm)`.
    pub fn counts(&self) -> (usize, usize, usize) {
        let (mut zel, mut wasm, mut vm) = (0, 0, 0);
        for workload in self.workloads.values() {
            match workload {
                Workload::Zel { .. } => zel += 1,
                Workload::Wasm { .. } => wasm += 1,
                Workload::Vm { .. } => vm += 1,
            }
        }
        (zel, wasm, vm)
    }

    /// Returns a read-only summary for one deployed workload without exposing secrets.
    pub fn summary(&self, tenant: &str, name: &str) -> Option<WorkloadSummary> {
        let workload = self.get(tenant, name)?;
        Some(summarize_workload(tenant, name, workload))
    }

    /// Lists deployed workloads in deterministic `(tenant, name)` order, optionally filtered by tenant.
    pub fn list(&self, tenant: Option<&str>) -> Vec<WorkloadSummary> {
        self.workloads
            .iter()
            .filter(|((t, _), _)| tenant.is_none_or(|wanted| wanted == t))
            .map(|((t, n), w)| summarize_workload(t, n, w))
            .collect()
    }

    /// Evaluates a Zel function locally against a cloned copy of its linear memory.
    ///
    /// Never mutates replicated state and requires no Raft round-trip. Returns `None` if the
    /// workload does not exist or is not a Zel workload.
    pub fn query(
        &self,
        tenant: &str,
        name: &str,
        function: &str,
        args: &[i64],
        gas: u64,
    ) -> Option<Output> {
        Some(self.prepare_query(tenant, name)?.run(function, args, gas))
    }

    /// Copies what a query needs out of the state. A query can run for as long as its gas
    /// lasts, so callers that share the state behind a lock must release it before
    /// [`ZelQuery::run`]: the consensus thread waits for the same lock to apply commands.
    pub fn prepare_query(&self, tenant: &str, name: &str) -> Option<ZelQuery> {
        let Workload::Zel { memory, module, .. } = self.get(tenant, name)? else {
            return None;
        };
        Some(ZelQuery {
            memory: memory.clone(),
            module: module.clone(),
        })
    }

    pub fn apply(&mut self, command: Command) -> Output {
        match command {
            Command::DeployZel {
                tenant,
                name,
                source,
                memory_bytes,
            } => {
                if let Err(e) = check_identity(&tenant, &name) {
                    return Output::Rejected(e);
                }
                if source.len() > MAX_ZEL_SOURCE_BYTES {
                    return Output::Rejected("source is too large".into());
                }
                if !(8..=MAX_ZEL_MEMORY_BYTES).contains(&memory_bytes) {
                    return Output::Rejected(format!(
                        "memory size must be between 8 and {MAX_ZEL_MEMORY_BYTES} bytes"
                    ));
                }
                let module = match compile(&source) {
                    Ok(module) => module,
                    Err(e) => return Output::Rejected(e),
                };
                self.workloads.insert(
                    (tenant, name),
                    Workload::Zel {
                        source,
                        memory: vec![0; memory_bytes as usize],
                        module,
                    },
                );
                Output::Deployed
            }
            Command::DeployWasm {
                tenant,
                name,
                wasm,
                webhook_secret,
            } => {
                if let Err(e) = check_identity(&tenant, &name) {
                    return Output::Rejected(e);
                }
                self.workloads.insert(
                    (tenant, name),
                    Workload::Wasm {
                        wasm: Arc::new(wasm),
                        webhook_secret,
                    },
                );
                Output::Deployed
            }
            Command::DeployVm {
                tenant,
                name,
                image,
            } => {
                if let Err(e) = check_identity(&tenant, &name) {
                    return Output::Rejected(e);
                }
                self.workloads
                    .insert((tenant, name), Workload::Vm { image });
                Output::Deployed
            }
            Command::Execute {
                tenant,
                name,
                function,
                args,
                gas,
            } => self.execute(tenant, name, &function, &args, gas),
            Command::Remove { tenant, name } => match self.workloads.remove(&(tenant, name)) {
                Some(_) => Output::Removed,
                None => Output::Rejected("no such workload".into()),
            },
        }
    }

    fn execute(
        &mut self,
        tenant: String,
        name: String,
        function: &str,
        args: &[i64],
        gas: u64,
    ) -> Output {
        let Some(Workload::Zel { memory, module, .. }) = self.workloads.get_mut(&(tenant, name))
        else {
            return Output::Rejected("no such Zel workload".into());
        };
        call(module, function, args, memory, gas)
    }

    /// Canonical encoding of the replicated state, used for snapshots and digests.
    pub fn encode(&self) -> Vec<u8> {
        let stored: Vec<(&(String, String), StoredWorkload)> = self
            .workloads
            .iter()
            .map(|(key, workload)| {
                let stored = match workload {
                    Workload::Zel { source, memory, .. } => StoredWorkload::Zel {
                        source: source.clone(),
                        memory: memory.clone(),
                    },
                    Workload::Wasm {
                        wasm,
                        webhook_secret,
                    } => StoredWorkload::Wasm {
                        wasm: wasm.as_ref().clone(),
                        webhook_secret: webhook_secret.clone(),
                    },
                    Workload::Vm { image } => StoredWorkload::Vm {
                        image: image.clone(),
                    },
                };
                (key, stored)
            })
            .collect();
        // Encoding plain data into a Vec has no failure path for these types.
        postcard::to_allocvec(&stored).unwrap_or_default()
    }

    pub fn decode(bytes: &[u8]) -> Result<State, String> {
        let stored: Vec<((String, String), StoredWorkload)> =
            postcard::from_bytes(bytes).map_err(|e| e.to_string())?;
        let mut workloads = BTreeMap::new();
        for (key, workload) in stored {
            let workload = match workload {
                StoredWorkload::Zel { source, memory } => Workload::Zel {
                    module: compile(&source)?,
                    source,
                    memory,
                },
                StoredWorkload::Wasm {
                    wasm,
                    webhook_secret,
                } => Workload::Wasm {
                    wasm: Arc::new(wasm),
                    webhook_secret,
                },
                StoredWorkload::Vm { image } => Workload::Vm { image },
            };
            workloads.insert(key, workload);
        }
        Ok(State { workloads })
    }

    /// SHA-256 over the canonical encoding. Replicas at one applied index must agree.
    pub fn digest(&self) -> String {
        digest_of(&self.encode())
    }
}

/// The digest of a state given its [`State::encode`] bytes.
pub fn digest_of(encoded: &[u8]) -> String {
    Sha256::digest(encoded)
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect()
}

fn summarize_workload(tenant: &str, name: &str, workload: &Workload) -> WorkloadSummary {
    match workload {
        Workload::Zel { source, memory, .. } => WorkloadSummary {
            tenant: tenant.to_string(),
            name: name.to_string(),
            kind: "zel",
            code_bytes: source.len(),
            memory_bytes: Some(memory.len()),
            memory_sha256: Some(
                Sha256::digest(memory)
                    .iter()
                    .map(|b| format!("{b:02x}"))
                    .collect(),
            ),
            has_webhook_secret: None,
            arch: None,
        },
        Workload::Wasm {
            wasm,
            webhook_secret,
        } => WorkloadSummary {
            tenant: tenant.to_string(),
            name: name.to_string(),
            kind: "wasm",
            code_bytes: wasm.len(),
            memory_bytes: None,
            memory_sha256: None,
            has_webhook_secret: Some(webhook_secret.is_some()),
            arch: None,
        },
        Workload::Vm { image } => {
            let (arch, bytes) = match image {
                VmImage::RawX86LongMode(b) => ("x86-long", b.len()),
                VmImage::RawX86RealMode(b) => ("x86-real", b.len()),
                VmImage::RawAarch64(b) => ("aarch64", b.len()),
            };
            WorkloadSummary {
                tenant: tenant.to_string(),
                name: name.to_string(),
                kind: "vm",
                code_bytes: bytes,
                memory_bytes: None,
                memory_sha256: None,
                has_webhook_secret: None,
                arch: Some(arch),
            }
        }
    }
}

fn check_identity(tenant: &str, name: &str) -> Result<(), String> {
    if valid_name(tenant) && valid_name(name) {
        Ok(())
    } else {
        Err("tenant and workload names must be 1-64 characters of [A-Za-z0-9_-]".into())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const COUNTER: &str = "
        fn add(n) { let v = load(0) + n; store(0, v); return v; }
        fn get() { return load(0); }
        fn crash() { store(0, 999); return 1 / 0; }
    ";

    fn deploy(state: &mut State) {
        let out = state.apply(Command::DeployZel {
            tenant: "acme".into(),
            name: "counter".into(),
            source: COUNTER.into(),
            memory_bytes: 64,
        });
        assert_eq!(out, Output::Deployed);
    }

    fn exec(state: &mut State, function: &str, args: &[i64]) -> Output {
        state.apply(Command::Execute {
            tenant: "acme".into(),
            name: "counter".into(),
            function: function.into(),
            args: args.to_vec(),
            gas: 10_000,
        })
    }

    #[test]
    fn execution_mutates_replicated_memory() {
        let mut state = State::default();
        deploy(&mut state);
        for expected in [5, 10] {
            match exec(&mut state, "add", &[5]) {
                Output::Executed { result, .. } => assert_eq!(result, Ok(expected)),
                other => panic!("{other:?}"),
            }
        }
    }

    #[test]
    fn identical_command_sequences_produce_identical_digests() {
        let run = || {
            let mut state = State::default();
            deploy(&mut state);
            exec(&mut state, "add", &[7]);
            exec(&mut state, "crash", &[]);
            state.digest()
        };
        assert_eq!(run(), run());
    }

    #[test]
    fn digest_covers_memory_and_code() {
        let mut state = State::default();
        deploy(&mut state);
        let before = state.digest();
        exec(&mut state, "add", &[1]);
        assert_ne!(state.digest(), before);
    }

    #[test]
    fn a_trap_keeps_the_partial_writes_of_the_trapping_call() {
        // Replicas agree either way, but the semantics have to be pinned: effects before a
        // trap are retained, and the trap itself is the committed result.
        let mut state = State::default();
        deploy(&mut state);
        match exec(&mut state, "crash", &[]) {
            Output::Executed { result, .. } => assert!(result.unwrap_err().contains("division")),
            other => panic!("{other:?}"),
        }
        match exec(&mut state, "get", &[]) {
            Output::Executed { result, .. } => assert_eq!(result, Ok(999)),
            other => panic!("{other:?}"),
        }
    }

    #[test]
    fn snapshot_round_trip_preserves_state_and_digest() {
        let mut state = State::default();
        deploy(&mut state);
        exec(&mut state, "add", &[42]);
        state.apply(Command::DeployWasm {
            tenant: "acme".into(),
            name: "fn".into(),
            wasm: vec![1, 2, 3],
            webhook_secret: Some(vec![9]),
        });
        state.apply(Command::DeployVm {
            tenant: "acme".into(),
            name: "vm".into(),
            image: VmImage::RawX86LongMode(vec![0xF4]),
        });

        let mut restored = State::decode(&state.encode()).unwrap();
        assert_eq!(restored.digest(), state.digest());
        assert_eq!(restored.len(), 3);
        match exec(&mut restored, "get", &[]) {
            Output::Executed { result, .. } => assert_eq!(result, Ok(42)),
            other => panic!("{other:?}"),
        }
    }

    #[test]
    fn invalid_commands_are_rejected_without_changing_state() {
        let mut state = State::default();
        deploy(&mut state);
        let before = state.digest();
        let rejected = [
            Command::DeployZel {
                tenant: "../etc".into(),
                name: "x".into(),
                source: COUNTER.into(),
                memory_bytes: 64,
            },
            Command::DeployZel {
                tenant: "a".into(),
                name: "x".into(),
                source: "fn f( {".into(),
                memory_bytes: 64,
            },
            Command::DeployZel {
                tenant: "a".into(),
                name: "x".into(),
                source: COUNTER.into(),
                memory_bytes: 2,
            },
            Command::DeployZel {
                tenant: "a".into(),
                name: "x".into(),
                source: COUNTER.into(),
                memory_bytes: MAX_ZEL_MEMORY_BYTES + 1,
            },
            Command::DeployZel {
                tenant: "a".into(),
                name: "x".into(),
                source: "x".repeat(MAX_ZEL_SOURCE_BYTES + 1),
                memory_bytes: 64,
            },
            Command::DeployWasm {
                tenant: "".into(),
                name: "x".into(),
                wasm: vec![],
                webhook_secret: None,
            },
            Command::DeployVm {
                tenant: "a".into(),
                name: "x/y".into(),
                image: VmImage::RawX86LongMode(vec![]),
            },
            Command::Execute {
                tenant: "acme".into(),
                name: "missing".into(),
                function: "f".into(),
                args: vec![],
                gas: 1,
            },
            Command::Execute {
                tenant: "acme".into(),
                name: "counter".into(),
                function: "missing".into(),
                args: vec![],
                gas: 1,
            },
            Command::Execute {
                tenant: "acme".into(),
                name: "counter".into(),
                function: "add".into(),
                args: vec![],
                gas: 1,
            },
            Command::Remove {
                tenant: "acme".into(),
                name: "missing".into(),
            },
        ];
        for command in rejected {
            let shown = format!("{command:?}");
            assert!(
                matches!(state.apply(command), Output::Rejected(_)),
                "should be rejected: {}",
                &shown[..shown.len().min(100)]
            );
        }
        assert_eq!(state.digest(), before);
    }

    #[test]
    fn gas_requests_are_clamped() {
        let mut state = State::default();
        state.apply(Command::DeployZel {
            tenant: "acme".into(),
            name: "spin".into(),
            source: "fn f() { while 1 { } return 0; }".into(),
            memory_bytes: 64,
        });
        let out = state.apply(Command::Execute {
            tenant: "acme".into(),
            name: "spin".into(),
            function: "f".into(),
            args: vec![],
            gas: u64::MAX,
        });
        match out {
            Output::Executed { result, gas_used } => {
                assert!(result.unwrap_err().contains("gas"));
                assert!(gas_used <= MAX_EXEC_GAS);
            }
            other => panic!("{other:?}"),
        }
    }

    #[test]
    fn corrupt_snapshots_are_refused() {
        assert!(State::decode(&[0xFF; 16]).is_err());
    }

    #[test]
    fn query_does_not_mutate_state_and_inventory_redacts_secrets() {
        let mut state = State::default();
        deploy(&mut state);
        exec(&mut state, "add", &[12]);
        state.apply(Command::DeployWasm {
            tenant: "acme".into(),
            name: "hook".into(),
            wasm: vec![0, 97, 115, 109],
            webhook_secret: Some(b"top-secret".to_vec()),
        });
        state.apply(Command::DeployVm {
            tenant: "ops".into(),
            name: "guest".into(),
            image: VmImage::RawX86LongMode(vec![0xF4]),
        });
        let digest_before = state.digest();
        match state.query("acme", "counter", "add", &[8], 10_000) {
            Some(Output::Executed { result, gas_used }) => {
                assert_eq!(result, Ok(20));
                assert!(gas_used > 0);
            }
            other => panic!("unexpected query output: {other:?}"),
        }
        assert_eq!(state.digest(), digest_before);
        assert_eq!(state.counts(), (1, 1, 1));
        assert_eq!(state.list(None).len(), 3);
        assert_eq!(state.list(Some("acme")).len(), 2);
        let wasm_summary = state.summary("acme", "hook").unwrap();
        assert_eq!(wasm_summary.has_webhook_secret, Some(true));
        assert!(
            !serde_json::to_string(&wasm_summary)
                .unwrap()
                .contains("top-secret")
        );
    }
}
