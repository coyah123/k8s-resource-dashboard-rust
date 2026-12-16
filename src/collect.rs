//! Parallel-but-bounded cluster collection.
//!
//! The Python app fires a separate `kubectl` per resource, sequentially on the
//! refresh path. Here each core pull is an independent job dispatched to a
//! Rayon pool whose width is the user-set **concurrency knob** (`Throttle`), so
//! the refreshes genuinely overlap yet never spawn more than N kubectl
//! processes at once — that's the "dial it back" control.
//!
//! Degrades gracefully exactly like Python's `collect()`: each resource that's
//! denied/unreachable becomes an empty result plus an entry in `errors`, and we
//! only hard-fail when EVERY core resource failed (an unusable context).

use crate::kubectl::{self, KubectlError};
use serde_json::Value;
use std::collections::BTreeMap;

/// How hard a refresh is allowed to hit the machine. `max_parallel` caps how
/// many kubectl subprocesses run at once; the UI exposes it as a slider.
#[derive(Clone, Copy, Debug)]
pub struct Throttle {
    pub max_parallel: usize,
}

impl Default for Throttle {
    fn default() -> Self {
        // Modest by default so a refresh on a laptop stays civil. The perf win
        // over Python isn't "spawn everything at once" — it's native parse +
        // low memory + *bounded* overlap.
        Self { max_parallel: 4 }
    }
}

/// One raw cluster snapshot: parsed JSON for each core resource, plus a map of
/// {human label -> error} for anything the user couldn't read.
#[derive(Default)]
pub struct Snapshot {
    pub deployments: Vec<Value>,
    pub replicasets: Vec<Value>,
    pub pods: Vec<Value>,
    pub nodes: Vec<Value>,
    pub events: Vec<Value>,
    pub pod_metrics: Value,
    pub node_metrics: Value,
    pub errors: BTreeMap<String, String>,
}

/// A single kubectl pull described declaratively so the whole set can be run
/// through the bounded pool uniformly.
struct Pull {
    label: &'static str,
    args: Vec<&'static str>,
    core: bool, // core resources decide total-failure; metrics are optional
}

/// Write a snapshot to `dir` as the same JSON files the Python collector uses
/// (deployments.json / pods.json / nodes.json / replicasets.json /
/// pod-metrics.json / node-metrics.json), so a cached snapshot can be reopened
/// offline and the three tools interoperate.
pub fn save_snapshot(dir: &std::path::Path, snap: &Snapshot) -> std::io::Result<()> {
    std::fs::create_dir_all(dir)?;
    let wrap = |items: &[Value]| serde_json::json!({ "items": items });
    let write = |name: &str, v: &Value| -> std::io::Result<()> {
        std::fs::write(dir.join(name), serde_json::to_vec_pretty(v).unwrap_or_default())
    };
    write("deployments.json", &wrap(&snap.deployments))?;
    write("replicasets.json", &wrap(&snap.replicasets))?;
    write("pods.json", &wrap(&snap.pods))?;
    write("nodes.json", &wrap(&snap.nodes))?;
    write("events.json", &wrap(&snap.events))?;
    write("pod-metrics.json", &snap.pod_metrics)?;
    write("node-metrics.json", &snap.node_metrics)?;
    Ok(())
}

/// Reopen a cached snapshot from `dir` (offline — no kubectl). Missing files just
/// yield empty sections.
pub fn load_snapshot(dir: &std::path::Path) -> std::io::Result<Snapshot> {
    let read_items = |name: &str| -> Vec<Value> {
        std::fs::read(dir.join(name))
            .ok()
            .and_then(|b| serde_json::from_slice::<Value>(&b).ok())
            .map(items)
            .unwrap_or_default()
    };
    let read_raw = |name: &str| -> Value {
        std::fs::read(dir.join(name))
            .ok()
            .and_then(|b| serde_json::from_slice::<Value>(&b).ok())
            .unwrap_or(Value::Null)
    };
    Ok(Snapshot {
        deployments: read_items("deployments.json"),
        replicasets: read_items("replicasets.json"),
        pods: read_items("pods.json"),
        nodes: read_items("nodes.json"),
        events: read_items("events.json"),
        pod_metrics: read_raw("pod-metrics.json"),
        node_metrics: read_raw("node-metrics.json"),
        errors: Default::default(),
    })
}

fn items(v: Value) -> Vec<Value> {
    match v {
        Value::Object(mut m) => match m.remove("items") {
            Some(Value::Array(a)) => a,
            _ => Vec::new(),
        },
        _ => Vec::new(),
    }
}

/// Pull everything the perf-core tabs need, in parallel (bounded by `throttle`).
///
/// Returns the snapshot on any partial success; returns Err only when every
/// core resource failed — a context that's unusable (wrong VPN, expired creds,
/// or no read access), where there's nothing to show.
pub fn collect(context: &str, throttle: Throttle) -> Result<Snapshot, KubectlError> {
    let pulls = vec![
        Pull { label: "deployments", args: vec!["get", "deploy", "-A", "-o", "json"], core: true },
        Pull { label: "replicasets", args: vec!["get", "rs", "-A", "-o", "json"], core: true },
        Pull { label: "pods", args: vec!["get", "pods", "-A", "-o", "json"], core: true },
        Pull { label: "nodes", args: vec!["get", "nodes", "-o", "json"], core: true },
        // Events are optional but let us surface Multi-Attach volume errors that
        // only appear as pod Events (not container waiting reasons).
        Pull { label: "events", args: vec!["get", "events", "-A", "-o", "json"], core: false },
        Pull {
            label: "pod metrics (metrics-server)",
            args: vec!["get", "--raw", "/apis/metrics.k8s.io/v1beta1/pods"],
            core: false,
        },
        Pull {
            label: "node metrics (metrics-server)",
            args: vec!["get", "--raw", "/apis/metrics.k8s.io/v1beta1/nodes"],
            core: false,
        },
    ];

    let max = throttle.max_parallel.max(1);
    let pool = rayon::ThreadPoolBuilder::new()
        .num_threads(max)
        .build()
        .map_err(|e| KubectlError(format!("thread pool: {e}")))?;

    // Run every pull in the bounded pool; collect (label, core, Result).
    let results: Vec<(&'static str, bool, kubectl::Result<Value>)> = pool.install(|| {
        use rayon::prelude::*;
        pulls
            .par_iter()
            .map(|p| {
                let r = kubectl::run_json::<Value>(&p.args, context);
                (p.label, p.core, r)
            })
            .collect()
    });

    let mut snap = Snapshot::default();
    let mut core_total = 0usize;
    let mut core_failed = 0usize;

    for (label, core, res) in results {
        if core {
            core_total += 1;
        }
        match res {
            Ok(v) => match label {
                "deployments" => snap.deployments = items(v),
                "replicasets" => snap.replicasets = items(v),
                "pods" => snap.pods = items(v),
                "nodes" => snap.nodes = items(v),
                "events" => snap.events = items(v),
                "pod metrics (metrics-server)" => snap.pod_metrics = v,
                "node metrics (metrics-server)" => snap.node_metrics = v,
                _ => {}
            },
            Err(e) => {
                if core {
                    core_failed += 1;
                }
                snap.errors.insert(label.to_string(), e.to_string());
            }
        }
    }

    if core_total > 0 && core_failed == core_total {
        let reasons: String = snap
            .errors
            .iter()
            .map(|(k, v)| format!("• {k}: {}", v.lines().last().unwrap_or(v)))
            .collect::<Vec<_>>()
            .join("\n");
        return Err(KubectlError(format!(
            "Couldn't read anything from this context — every core resource was \
             denied or unreachable. Check your network/VPN, credentials, and read \
             (list) access.\n\n{reasons}"
        )));
    }

    Ok(snap)
}
