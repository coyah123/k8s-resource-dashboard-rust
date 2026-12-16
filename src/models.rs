//! Turn a raw `Snapshot` (parsed kubectl JSON) into the typed rows the tabs
//! render. This is where the "over-requests vs. actual usage" story is computed:
//! requests come from pod/deploy specs, usage from the metrics-server snapshot,
//! and the gap is what the dashboard highlights.

use crate::collect::Snapshot;
use serde_json::Value;
use std::collections::HashMap;

/// Parse a Kubernetes CPU quantity into **millicores**. `"500m"` -> 500,
/// `"2"` -> 2000, `"100000n"` (nanocores, as metrics-server reports) -> 0.1m.
pub fn parse_cpu_milli(q: &str) -> f64 {
    let q = q.trim();
    if q.is_empty() {
        return 0.0;
    }
    if let Some(n) = q.strip_suffix('m') {
        return n.parse().unwrap_or(0.0);
    }
    if let Some(n) = q.strip_suffix('n') {
        return n.parse::<f64>().unwrap_or(0.0) / 1_000_000.0;
    }
    if let Some(n) = q.strip_suffix('u') {
        return n.parse::<f64>().unwrap_or(0.0) / 1_000.0;
    }
    q.parse::<f64>().unwrap_or(0.0) * 1000.0
}

/// Parse a Kubernetes memory quantity into **bytes**. Handles binary (Ki/Mi/Gi)
/// and decimal (K/M/G) suffixes.
pub fn parse_mem_bytes(q: &str) -> f64 {
    let q = q.trim();
    if q.is_empty() {
        return 0.0;
    }
    let suffixes: &[(&str, f64)] = &[
        ("Ki", 1024.0),
        ("Mi", 1024f64 * 1024.0),
        ("Gi", 1024f64 * 1024.0 * 1024.0),
        ("Ti", 1024f64 * 1024.0 * 1024.0 * 1024.0),
        ("Pi", 1024f64.powi(5)),
        ("k", 1e3),
        ("K", 1e3),
        ("M", 1e6),
        ("G", 1e9),
        ("T", 1e12),
        ("P", 1e15),
    ];
    for (suf, mult) in suffixes {
        if let Some(n) = q.strip_suffix(suf) {
            return n.parse::<f64>().unwrap_or(0.0) * mult;
        }
    }
    q.parse::<f64>().unwrap_or(0.0)
}

pub fn fmt_mem(bytes: f64) -> String {
    const GI: f64 = 1024.0 * 1024.0 * 1024.0;
    const MI: f64 = 1024.0 * 1024.0;
    if bytes >= GI {
        format!("{:.1}Gi", bytes / GI)
    } else if bytes >= MI {
        format!("{:.0}Mi", bytes / MI)
    } else if bytes > 0.0 {
        format!("{:.0}Ki", bytes / 1024.0)
    } else {
        "-".into()
    }
}

pub fn fmt_cpu(milli: f64) -> String {
    if milli <= 0.0 {
        "-".into()
    } else if milli >= 1000.0 {
        format!("{:.2}", milli / 1000.0)
    } else {
        format!("{milli:.0}m")
    }
}

/// Sum of per-container requests/limits for a pod spec's container list.
fn sum_container_resources(containers: &Value, field: &str) -> (f64, f64) {
    let mut cpu = 0.0;
    let mut mem = 0.0;
    if let Some(arr) = containers.as_array() {
        for c in arr {
            let res = &c["resources"][field];
            if let Some(v) = res["cpu"].as_str() {
                cpu += parse_cpu_milli(v);
            }
            if let Some(v) = res["memory"].as_str() {
                mem += parse_mem_bytes(v);
            }
        }
    }
    (cpu, mem)
}

#[derive(Clone, Default)]
pub struct PodRow {
    pub namespace: String,
    pub name: String,
    pub node: String,
    pub phase: String,
    pub host_network: bool,
    pub cpu_req_milli: f64,
    pub mem_req_bytes: f64,
    pub cpu_use_milli: f64, // from metrics-server, 0 if unavailable
    pub mem_use_bytes: f64,
    pub restarts: i64,
    pub warning: String, // non-empty => render red
}

#[derive(Clone, Default)]
pub struct NodeRow {
    pub name: String,
    pub ready: bool,
    pub schedulable: bool,
    pub cpu_alloc_milli: f64,
    pub mem_alloc_bytes: f64,
    pub cpu_req_milli: f64, // summed from pods on this node
    pub mem_req_bytes: f64,
    pub cpu_use_milli: f64,
    pub mem_use_bytes: f64,
    pub pods_alloc: i64, // allocatable.pods (max-pods) => "ip alloc"
    pub ip_used: i64,    // pods on node excluding hostNetwork
    pub pods_total: i64, // all pods on node (incl hostNetwork)
    pub warning: String,

    // Health
    pub taints: Vec<String>,     // "key=value:Effect"
    pub pressures: Vec<String>,  // Memory/Disk/PID pressure that are True
    // Info (from status.nodeInfo + labels)
    pub kubelet_version: String,
    pub os_image: String,
    pub container_runtime: String,
    pub architecture: String,
    pub instance_type: String,
    pub zone: String,
    pub age: String, // date portion of creationTimestamp
}

impl NodeRow {
    pub fn cpu_req_pct(&self) -> f64 {
        pct(self.cpu_req_milli, self.cpu_alloc_milli)
    }
    pub fn mem_req_pct(&self) -> f64 {
        pct(self.mem_req_bytes, self.mem_alloc_bytes)
    }
    pub fn ip_left(&self) -> i64 {
        (self.pods_alloc - self.ip_used).max(0)
    }
    pub fn ip_used_pct(&self) -> f64 {
        pct(self.ip_used as f64, self.pods_alloc as f64)
    }
    pub fn cpu_use_pct(&self) -> f64 {
        pct(self.cpu_use_milli, self.cpu_alloc_milli)
    }
    pub fn mem_use_pct(&self) -> f64 {
        pct(self.mem_use_bytes, self.mem_alloc_bytes)
    }
}

#[derive(Clone, Default)]
pub struct DeployRow {
    pub namespace: String,
    pub name: String,
    pub replicas: i64,
    pub cpu_req_milli: f64, // per replica
    pub mem_req_bytes: f64,
    pub missing: Vec<String>, // e.g. "web:cpu-lim"
}

fn pct(part: f64, whole: f64) -> f64 {
    if whole > 0.0 {
        part / whole * 100.0
    } else {
        0.0
    }
}

/// Derived view of the whole cluster — built once per refresh, then filtered
/// cheaply in the UI.
#[derive(Clone, Default)]
pub struct ImageRow {
    pub image: String,     // the declared image ref
    pub digest: String,    // resolved sha256 from *Statuses[].imageID, if known
    pub container: String,
    pub kind: String,      // init | app | ephemeral
    pub namespace: String,
    pub pod: String,
}

#[derive(Default)]
pub struct Model {
    pub pods: Vec<PodRow>,
    pub nodes: Vec<NodeRow>,
    pub deployments: Vec<DeployRow>,
    pub images: Vec<ImageRow>,
}

impl Model {
    pub fn from_snapshot(snap: &Snapshot) -> Self {
        let pod_use = index_pod_metrics(&snap.pod_metrics);
        let node_use = index_node_metrics(&snap.node_metrics);
        let multi_attach = index_multi_attach(&snap.events);

        let pods = snap
            .pods
            .iter()
            .map(|p| build_pod(p, &pod_use, &multi_attach))
            .collect::<Vec<_>>();
        let nodes = snap
            .nodes
            .iter()
            .map(|n| build_node(n, &pods, &node_use))
            .collect();
        let deployments = snap.deployments.iter().map(build_deploy).collect();
        let images = snap.pods.iter().flat_map(build_images).collect();

        Model { pods, nodes, deployments, images }
    }

    /// Overview counts, capacity, pod health, and the biggest offenders.
    pub fn overview(&self) -> Overview {
        use std::collections::{BTreeMap, HashSet};

        let waste = |req: f64, used: f64| (req - used).max(0.0);
        let top = |mut v: Vec<(String, f64)>| {
            v.retain(|(_, w)| *w > 0.0);
            v.sort_by(|a, b| b.1.partial_cmp(&a.1).unwrap_or(std::cmp::Ordering::Equal));
            v.truncate(8);
            v
        };
        let label = |p: &PodRow| format!("{}/{}", p.namespace, p.name);

        let top_mem_offenders = top(self.pods.iter().map(|p| (label(p), waste(p.mem_req_bytes, p.mem_use_bytes))).collect());
        let top_cpu_offenders = top(self.pods.iter().map(|p| (label(p), waste(p.cpu_req_milli, p.cpu_use_milli))).collect());

        // Pod phase breakdown + health.
        let mut phase_counts: BTreeMap<String, usize> = BTreeMap::new();
        let mut pods_running = 0;
        let mut pods_unhealthy = 0;
        let mut warnings: Vec<(String, String)> = Vec::new();
        for p in &self.pods {
            *phase_counts.entry(if p.phase.is_empty() { "Unknown".into() } else { p.phase.clone() }).or_default() += 1;
            if p.phase == "Running" {
                pods_running += 1;
            }
            if !p.warning.is_empty() {
                pods_unhealthy += 1;
                warnings.push((label(p), p.warning.clone()));
            }
        }
        for n in &self.nodes {
            if !n.warning.is_empty() {
                warnings.push((format!("node/{}", n.name), n.warning.clone()));
            }
        }

        let namespaces: HashSet<&str> = self.pods.iter().map(|p| p.namespace.as_str()).collect();
        let distinct_images: HashSet<&str> = self.images.iter().map(|i| i.image.as_str()).collect();

        Overview {
            nodes: self.nodes.len(),
            nodes_ready: self.nodes.iter().filter(|n| n.ready).count(),
            nodes_flagged: self.nodes.iter().filter(|n| !n.warning.is_empty()).count(),
            pods: self.pods.len(),
            pods_running,
            pods_unhealthy,
            deployments: self.deployments.len(),
            namespaces: namespaces.len(),
            images: distinct_images.len(),
            containers: self.images.len(),
            cpu_alloc: self.nodes.iter().map(|n| n.cpu_alloc_milli).sum(),
            cpu_req: self.nodes.iter().map(|n| n.cpu_req_milli).sum(),
            cpu_use: self.nodes.iter().map(|n| n.cpu_use_milli).sum(),
            mem_alloc: self.nodes.iter().map(|n| n.mem_alloc_bytes).sum(),
            mem_req: self.nodes.iter().map(|n| n.mem_req_bytes).sum(),
            mem_use: self.nodes.iter().map(|n| n.mem_use_bytes).sum(),
            phases: phase_counts.into_iter().collect(),
            top_mem_offenders,
            top_cpu_offenders,
            warnings,
        }
    }
}

#[derive(Default)]
pub struct Overview {
    pub nodes: usize,
    pub nodes_ready: usize,
    pub nodes_flagged: usize,
    pub pods: usize,
    pub pods_running: usize,
    pub pods_unhealthy: usize,
    pub deployments: usize,
    pub namespaces: usize,
    pub images: usize,     // distinct image refs
    pub containers: usize, // total containers across all pods
    pub cpu_alloc: f64,
    pub cpu_req: f64,
    pub cpu_use: f64,
    pub mem_alloc: f64,
    pub mem_req: f64,
    pub mem_use: f64,
    pub phases: Vec<(String, usize)>,
    pub top_mem_offenders: Vec<(String, f64)>,
    pub top_cpu_offenders: Vec<(String, f64)>,
    pub warnings: Vec<(String, String)>, // (resource, why)
}

fn index_pod_metrics(v: &Value) -> HashMap<(String, String), (f64, f64)> {
    let mut m = HashMap::new();
    if let Some(items) = v["items"].as_array() {
        for it in items {
            let ns = it["metadata"]["namespace"].as_str().unwrap_or("").to_string();
            let name = it["metadata"]["name"].as_str().unwrap_or("").to_string();
            let mut cpu = 0.0;
            let mut mem = 0.0;
            if let Some(cs) = it["containers"].as_array() {
                for c in cs {
                    if let Some(x) = c["usage"]["cpu"].as_str() {
                        cpu += parse_cpu_milli(x);
                    }
                    if let Some(x) = c["usage"]["memory"].as_str() {
                        mem += parse_mem_bytes(x);
                    }
                }
            }
            m.insert((ns, name), (cpu, mem));
        }
    }
    m
}

fn index_node_metrics(v: &Value) -> HashMap<String, (f64, f64)> {
    let mut m = HashMap::new();
    if let Some(items) = v["items"].as_array() {
        for it in items {
            let name = it["metadata"]["name"].as_str().unwrap_or("").to_string();
            let cpu = it["usage"]["cpu"].as_str().map(parse_cpu_milli).unwrap_or(0.0);
            let mem = it["usage"]["memory"].as_str().map(parse_mem_bytes).unwrap_or(0.0);
            m.insert(name, (cpu, mem));
        }
    }
    m
}

/// Map (namespace, pod) -> Multi-Attach reason, scanned from Events. A
/// Multi-Attach volume error surfaces only as a pod Event (FailedAttachVolume /
/// FailedMount with a "Multi-Attach" message), never as a container waiting
/// reason — so a plain `get pods` hides it. This makes it visible.
fn index_multi_attach(events: &[Value]) -> HashMap<(String, String), String> {
    let mut m = HashMap::new();
    for e in events {
        let reason = e["reason"].as_str().unwrap_or("");
        let msg = e["message"].as_str().unwrap_or("");
        let is_attach = matches!(reason, "FailedAttachVolume" | "FailedMount");
        if is_attach && msg.contains("Multi-Attach") {
            let io = &e["involvedObject"];
            if io["kind"].as_str() == Some("Pod") {
                let ns = io["namespace"].as_str().unwrap_or("").to_string();
                let name = io["name"].as_str().unwrap_or("").to_string();
                m.insert((ns, name), "Multi-Attach (PVC held elsewhere)".to_string());
            }
        }
    }
    m
}

fn build_pod(
    p: &Value,
    use_idx: &HashMap<(String, String), (f64, f64)>,
    multi_attach: &HashMap<(String, String), String>,
) -> PodRow {
    let ns = p["metadata"]["namespace"].as_str().unwrap_or("").to_string();
    let name = p["metadata"]["name"].as_str().unwrap_or("").to_string();
    let (cpu_req, mem_req) = sum_container_resources(&p["spec"]["containers"], "requests");
    let phase = p["status"]["phase"].as_str().unwrap_or("").to_string();
    let restarts = p["status"]["containerStatuses"]
        .as_array()
        .map(|a| a.iter().map(|c| c["restartCount"].as_i64().unwrap_or(0)).sum())
        .unwrap_or(0);

    // Red-flag reason, mirroring the Python app's "⚠ why".
    let mut warning = String::new();
    let healthy = matches!(phase.as_str(), "Running" | "Succeeded");
    if !healthy {
        warning = format!("phase={phase}");
    }
    if let Some(cs) = p["status"]["containerStatuses"].as_array() {
        for c in cs {
            if let Some(reason) = c["state"]["waiting"]["reason"].as_str() {
                if reason != "ContainerCreating" {
                    warning = reason.to_string();
                }
            }
        }
    }

    // A Multi-Attach event forces the row red with that reason, even if the
    // pod's phase is only Pending/ContainerCreating.
    if let Some(reason) = multi_attach.get(&(ns.clone(), name.clone())) {
        warning = reason.clone();
    }

    let (cpu_use, mem_use) = use_idx.get(&(ns.clone(), name.clone())).copied().unwrap_or((0.0, 0.0));

    PodRow {
        namespace: ns,
        name,
        node: p["spec"]["nodeName"].as_str().unwrap_or("").to_string(),
        phase,
        host_network: p["spec"]["hostNetwork"].as_bool().unwrap_or(false),
        cpu_req_milli: cpu_req,
        mem_req_bytes: mem_req,
        cpu_use_milli: cpu_use,
        mem_use_bytes: mem_use,
        restarts,
        warning,
    }
}

fn build_node(n: &Value, pods: &[PodRow], use_idx: &HashMap<String, (f64, f64)>) -> NodeRow {
    let name = n["metadata"]["name"].as_str().unwrap_or("").to_string();
    let alloc = &n["status"]["allocatable"];
    let cpu_alloc = alloc["cpu"].as_str().map(parse_cpu_milli).unwrap_or(0.0);
    let mem_alloc = alloc["memory"].as_str().map(parse_mem_bytes).unwrap_or(0.0);
    let pods_alloc = alloc["pods"].as_str().and_then(|s| s.parse().ok()).unwrap_or(0);

    let mut ready = false;
    let mut pressures = Vec::new();
    if let Some(conds) = n["status"]["conditions"].as_array() {
        for c in conds {
            let t = c["type"].as_str().unwrap_or("");
            let is_true = c["status"].as_str() == Some("True");
            if t == "Ready" {
                ready = is_true;
            } else if is_true && matches!(t, "MemoryPressure" | "DiskPressure" | "PIDPressure") {
                pressures.push(t.to_string());
            }
        }
    }
    let schedulable = !n["spec"]["unschedulable"].as_bool().unwrap_or(false);

    // Taints ("key=value:Effect").
    let taints = n["spec"]["taints"]
        .as_array()
        .map(|arr| {
            arr.iter()
                .map(|t| {
                    let k = t["key"].as_str().unwrap_or("");
                    let v = t["value"].as_str().unwrap_or("");
                    let e = t["effect"].as_str().unwrap_or("");
                    if v.is_empty() { format!("{k}:{e}") } else { format!("{k}={v}:{e}") }
                })
                .collect()
        })
        .unwrap_or_default();

    // nodeInfo + labels for the Info view.
    let info = &n["status"]["nodeInfo"];
    let labels = &n["metadata"]["labels"];
    let label = |keys: &[&str]| -> String {
        for k in keys {
            if let Some(v) = labels[*k].as_str() {
                return v.to_string();
            }
        }
        String::new()
    };

    // Sum requests + count pods/IPs from pods landed on this node (join in memory
    // on pod.node == node.name — there's no single query that returns both).
    let mut cpu_req = 0.0;
    let mut mem_req = 0.0;
    let mut ip_used = 0i64;
    let mut pods_total = 0i64;
    for p in pods.iter().filter(|p| p.node == name) {
        cpu_req += p.cpu_req_milli;
        mem_req += p.mem_req_bytes;
        pods_total += 1;
        if !p.host_network {
            ip_used += 1;
        }
    }

    let (cpu_use, mem_use) = use_idx.get(&name).copied().unwrap_or((0.0, 0.0));

    let mut row = NodeRow {
        name,
        ready,
        schedulable,
        cpu_alloc_milli: cpu_alloc,
        mem_alloc_bytes: mem_alloc,
        cpu_req_milli: cpu_req,
        mem_req_bytes: mem_req,
        cpu_use_milli: cpu_use,
        mem_use_bytes: mem_use,
        pods_alloc,
        ip_used,
        pods_total,
        warning: String::new(),
        taints,
        pressures,
        kubelet_version: info["kubeletVersion"].as_str().unwrap_or("").to_string(),
        os_image: info["osImage"].as_str().unwrap_or("").to_string(),
        container_runtime: info["containerRuntimeVersion"].as_str().unwrap_or("").to_string(),
        architecture: info["architecture"].as_str().unwrap_or("").to_string(),
        instance_type: label(&["node.kubernetes.io/instance-type", "beta.kubernetes.io/instance-type"]),
        zone: label(&["topology.kubernetes.io/zone", "failure-domain.beta.kubernetes.io/zone"]),
        age: n["metadata"]["creationTimestamp"].as_str().unwrap_or("").chars().take(10).collect(),
    };

    // Same red-flag thresholds the Python app uses: NotReady, kubelet pressure,
    // or >85% requested on CPU/mem, or >85% of pod-IP capacity.
    let mut why = Vec::new();
    if !row.ready {
        why.push("NotReady".to_string());
    }
    for p in &row.pressures {
        why.push(p.clone());
    }
    if row.cpu_req_pct() > 85.0 {
        why.push(format!("cpu {:.0}% req", row.cpu_req_pct()));
    }
    if row.mem_req_pct() > 85.0 {
        why.push(format!("mem {:.0}% req", row.mem_req_pct()));
    }
    if row.ip_used_pct() > 85.0 {
        why.push(format!("ip {:.0}% used", row.ip_used_pct()));
    }
    row.warning = why.join(", ");
    row
}

/// One ImageRow per container (init/app/ephemeral) in a pod, pairing the
/// declared image with its resolved digest from the matching status list —
/// the ground truth of what actually got pulled (mirrors the Images tab).
fn build_images(p: &Value) -> Vec<ImageRow> {
    let ns = p["metadata"]["namespace"].as_str().unwrap_or("").to_string();
    let pod = p["metadata"]["name"].as_str().unwrap_or("").to_string();

    // Build name -> imageID lookups from each status list so we can resolve the
    // digest for a declared container image.
    let digest_of = |statuses: &str, cname: &str| -> String {
        p["status"][statuses]
            .as_array()
            .and_then(|arr| {
                arr.iter()
                    .find(|s| s["name"].as_str() == Some(cname))
                    .and_then(|s| s["imageID"].as_str())
            })
            .map(|id| id.rsplit('@').next().unwrap_or(id).to_string())
            .unwrap_or_default()
    };

    let mut out = Vec::new();
    for (spec_key, status_key, kind) in [
        ("initContainers", "initContainerStatuses", "init"),
        ("containers", "containerStatuses", "app"),
        ("ephemeralContainers", "ephemeralContainerStatuses", "ephemeral"),
    ] {
        if let Some(arr) = p["spec"][spec_key].as_array() {
            for c in arr {
                let cname = c["name"].as_str().unwrap_or("").to_string();
                out.push(ImageRow {
                    image: c["image"].as_str().unwrap_or("").to_string(),
                    digest: digest_of(status_key, &cname),
                    container: cname,
                    kind: kind.to_string(),
                    namespace: ns.clone(),
                    pod: pod.clone(),
                });
            }
        }
    }
    out
}

fn build_deploy(d: &Value) -> DeployRow {
    let ns = d["metadata"]["namespace"].as_str().unwrap_or("").to_string();
    let name = d["metadata"]["name"].as_str().unwrap_or("").to_string();
    let replicas = d["spec"]["replicas"].as_i64().unwrap_or(0);
    let containers = &d["spec"]["template"]["spec"]["containers"];
    let (cpu_req, mem_req) = sum_container_resources(containers, "requests");

    // Note any missing request/limit, named <container>:<what> like the Python app.
    let mut missing = Vec::new();
    if let Some(arr) = containers.as_array() {
        for c in arr {
            let cname = c["name"].as_str().unwrap_or("?");
            let res = &c["resources"];
            for (field, tag) in [("requests", "req"), ("limits", "lim")] {
                if res[field]["cpu"].as_str().is_none() {
                    missing.push(format!("{cname}:cpu-{tag}"));
                }
                if res[field]["memory"].as_str().is_none() {
                    missing.push(format!("{cname}:mem-{tag}"));
                }
            }
        }
    }

    DeployRow {
        namespace: ns,
        name,
        replicas,
        cpu_req_milli: cpu_req,
        mem_req_bytes: mem_req,
        missing,
    }
}
