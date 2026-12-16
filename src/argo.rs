//! Argo CD view — each `Application` and the tree of resources it deploys, from
//! a SNAPSHOT (plain read-only kubectl), not a live Argo API/CLI. The top level
//! is exact (`Application.status.resources`); the deeper children (ReplicaSets →
//! Pods under a Deployment, Pods under a StatefulSet/DaemonSet/Job) are
//! reconstructed by walking `ownerReferences` across `kubectl get rs,pods -A`,
//! the same way Argo's own UI derives them.

use serde_json::Value;

use crate::kubectl;

#[derive(Clone)]
pub struct ArgoApp {
    pub name: String,
    pub namespace: String,
    pub sync: String,
    pub health: String,
    /// Top-level managed resources straight off `status.resources`.
    pub resources: Vec<Value>,
}

/// One node in a rendered Argo resource tree.
#[derive(Clone)]
pub struct ArgoRes {
    pub kind: String,
    pub name: String,
    pub namespace: String,
    pub ktype: String, // what to pass kubectl to open its detail
    pub sync: String,
    pub health: String,
    pub children: Vec<ArgoRes>,
}

/// Fetch every Argo `Application` across all namespaces (name/ns/sync/health +
/// its top-level managed resources). Err carries the kubectl message so the UI
/// can distinguish "Argo not installed / no access" from a real tree.
pub fn fetch_apps(context: &str) -> Result<Vec<ArgoApp>, String> {
    let v: Value = kubectl::list_raw("applications.argoproj.io", "", true, context).map_err(|e| e.to_string())?;
    let items = v["items"].as_array().cloned().unwrap_or_default();
    let mut apps: Vec<ArgoApp> = items
        .iter()
        .map(|a| ArgoApp {
            name: a["metadata"]["name"].as_str().unwrap_or("").to_string(),
            namespace: a["metadata"]["namespace"].as_str().unwrap_or("").to_string(),
            sync: a["status"]["sync"]["status"].as_str().unwrap_or("Unknown").to_string(),
            health: a["status"]["health"]["status"].as_str().unwrap_or("Unknown").to_string(),
            resources: a["status"]["resources"].as_array().cloned().unwrap_or_default(),
        })
        .collect();
    apps.sort_by(|a, b| (a.namespace.clone(), a.name.clone()).cmp(&(b.namespace.clone(), b.name.clone())));
    Ok(apps)
}

/// Build the resource tree for one app: its `status.resources` as roots, with
/// ReplicaSet→Pod (for Deployments) and direct Pod children (for
/// StatefulSet/DaemonSet/Job) reconstructed from the rs/pods snapshots.
pub fn build_tree(context: &str, app: &ArgoApp) -> Vec<ArgoRes> {
    let rs_items = kubectl::list_raw("rs", "", true, context).ok().map(json_items).unwrap_or_default();
    let pod_items = kubectl::list_raw("pods", "", true, context).ok().map(json_items).unwrap_or_default();

    app.resources
        .iter()
        .map(|r| {
            let kind = r["kind"].as_str().unwrap_or("").to_string();
            let name = r["name"].as_str().unwrap_or("").to_string();
            let namespace = r["namespace"].as_str().unwrap_or("").to_string();
            let group = r["group"].as_str().unwrap_or("");
            let mut node = ArgoRes {
                ktype: ktype_for(&kind, group),
                kind: kind.clone(),
                name: name.clone(),
                namespace: namespace.clone(),
                sync: r["status"].as_str().unwrap_or("").to_string(),
                health: r["health"]["status"].as_str().unwrap_or("").to_string(),
                children: Vec::new(),
            };
            match kind.as_str() {
                "Deployment" => {
                    for rs in owned_by(&rs_items, "Deployment", &name, &namespace) {
                        let rs_name = rs["metadata"]["name"].as_str().unwrap_or("").to_string();
                        let mut rs_node = res_from_obj(&rs, "ReplicaSet", "replicasets");
                        for pod in owned_by(&pod_items, "ReplicaSet", &rs_name, &namespace) {
                            rs_node.children.push(pod_node(&pod));
                        }
                        // Skip scaled-to-zero ReplicaSets with no pods for clarity.
                        if !rs_node.children.is_empty() {
                            node.children.push(rs_node);
                        }
                    }
                }
                "StatefulSet" | "DaemonSet" | "Job" | "ReplicaSet" => {
                    for pod in owned_by(&pod_items, &kind, &name, &namespace) {
                        node.children.push(pod_node(&pod));
                    }
                }
                _ => {}
            }
            node
        })
        .collect()
}

fn json_items(v: Value) -> Vec<Value> {
    v["items"].as_array().cloned().unwrap_or_default()
}

/// Objects whose ownerReferences name `<owner_kind>/<owner_name>` in `ns`.
fn owned_by(items: &[Value], owner_kind: &str, owner_name: &str, ns: &str) -> Vec<Value> {
    items
        .iter()
        .filter(|it| {
            it["metadata"]["namespace"].as_str().unwrap_or("") == ns
                && it["metadata"]["ownerReferences"]
                    .as_array()
                    .map(|owners| {
                        owners.iter().any(|o| {
                            o["kind"].as_str() == Some(owner_kind) && o["name"].as_str() == Some(owner_name)
                        })
                    })
                    .unwrap_or(false)
        })
        .cloned()
        .collect()
}

fn res_from_obj(obj: &Value, kind: &str, ktype: &str) -> ArgoRes {
    ArgoRes {
        kind: kind.to_string(),
        name: obj["metadata"]["name"].as_str().unwrap_or("").to_string(),
        namespace: obj["metadata"]["namespace"].as_str().unwrap_or("").to_string(),
        ktype: ktype.to_string(),
        sync: String::new(),
        health: String::new(),
        children: Vec::new(),
    }
}

fn pod_node(pod: &Value) -> ArgoRes {
    let phase = pod["status"]["phase"].as_str().unwrap_or("");
    // Derive a health-ish status from phase + container waiting reasons.
    let mut health = phase.to_string();
    if let Some(cs) = pod["status"]["containerStatuses"].as_array() {
        for c in cs {
            if let Some(reason) = c["state"]["waiting"]["reason"].as_str() {
                if reason != "ContainerCreating" {
                    health = reason.to_string();
                }
            }
        }
    }
    let mut n = res_from_obj(pod, "Pod", "pods");
    n.health = health;
    n
}

/// The kubectl kind string to open a resource's detail (fully-qualified for CRDs).
fn ktype_for(kind: &str, group: &str) -> String {
    let plural = match kind {
        "Deployment" => "deployments",
        "StatefulSet" => "statefulsets",
        "DaemonSet" => "daemonsets",
        "ReplicaSet" => "replicasets",
        "Service" => "services",
        "Ingress" => "ingresses",
        "ConfigMap" => "configmaps",
        "Secret" => "secrets",
        "Pod" => "pods",
        "ServiceAccount" => "serviceaccounts",
        "Job" => "jobs",
        "CronJob" => "cronjobs",
        "PersistentVolumeClaim" => "persistentvolumeclaims",
        "Rollout" => "rollouts",
        "Application" => "applications",
        _ => return format!("{}.{group}", kind.to_lowercase()), // best-effort for CRDs
    };
    if group.is_empty() || group == "apps" || group == "" {
        plural.to_string()
    } else if matches!(kind, "Pod" | "Service" | "ConfigMap" | "Secret" | "ServiceAccount" | "PersistentVolumeClaim") {
        plural.to_string()
    } else {
        format!("{plural}.{group}")
    }
}

/// Color key for a sync/health string → (r,g,b). Red = bad, amber = in-flight,
/// green = good.
pub fn status_color(s: &str) -> (u8, u8, u8) {
    match s {
        "Synced" | "Healthy" | "Running" | "Succeeded" => (90, 180, 120),
        "OutOfSync" | "Degraded" | "Missing" | "Failed" | "CrashLoopBackOff" | "ImagePullBackOff" | "Error" => (220, 80, 80),
        "Progressing" | "Suspended" | "Pending" | "Unknown" | "" => (200, 140, 0),
        _ => (150, 150, 150),
    }
}
