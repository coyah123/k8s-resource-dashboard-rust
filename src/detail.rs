//! Resource detail view: Describe / YAML / Events sub-tabs, a Find bar that
//! highlights matches in whatever sub-tab is showing, and an in-app YAML editor
//! that applies via `kubectl apply -f -`. Mirrors the Python app's detail pane.
//!
//! Each sub-tab loads on its own background thread (kubectl is slow-ish) and
//! reports back through a channel the App drains — the panel shows "loading…"
//! until each arrives, so opening a resource never blocks the UI.

use std::sync::atomic::{AtomicU64, Ordering};

use crossbeam_channel::{Receiver, Sender};
use eframe::egui;

use crate::stream::OutputStream;

static NEXT_UID: AtomicU64 = AtomicU64::new(1);

#[derive(Clone)]
pub enum Load {
    Loading,
    Ok(String),
    Err(String),
}

#[derive(PartialEq, Clone, Copy)]
pub enum Sub {
    Describe,
    Yaml,
    Events,
    Logs,
    ShellSh,
    ShellBash,
    GetSecret,
}

/// Which field of which open detail a background load is filling.
pub enum DetailMsg {
    Describe(Load),
    Yaml(Load),
    Events(Load),
    Secret(Load), // raw `kubectl get secret -o json`, parsed in the UI
}

pub struct Detail {
    pub uid: u64,
    rx: Receiver<DetailMsg>,

    pub ktype: String,
    pub name: String,
    pub namespace: String,
    pub title: String,

    pub sub: Sub,
    pub describe: Load,
    pub yaml: Load,
    pub events: Load,

    pub find: String,
    pub editing: bool,
    pub edit_buf: String,
    pub apply_status: String,

    /// Pods get live Logs + two exec shells; these spin up lazily when their
    /// sub-tab is first opened (see `App::detail_panel`).
    pub is_pod: bool,
    pub logs: Option<OutputStream>,
    pub shell_sh: Option<OutputStream>,
    pub shell_bash: Option<OutputStream>,
    pub shell_input: String,

    /// Secrets get a "Get secret" pane: the raw JSON loads lazily and keys are
    /// decoded in the UI behind a reveal toggle.
    pub is_secret: bool,
    pub secret: Load,
    pub reveal: bool,
    pub decoder: Decoder,
    /// openssl cert inspector state, open for one secret key at a time.
    pub cert: Option<CertInspect>,
}

/// How a secret value is rendered.
#[derive(Clone, Copy, PartialEq)]
pub enum Decoder {
    Base64, // decode the stored base64 to text (the k8s default)
    Raw,    // show the raw stored base64 string
    Hex,    // decoded bytes as hex
}

/// openssl cert-inspector window state for a PEM value.
pub struct CertInspect {
    pub key: String,
    pub pem: String,
    pub view: &'static str,
    pub result: Load,
}

impl Detail {
    pub fn is_pod(&self) -> bool {
        self.is_pod
    }

    /// Drain any finished background loads into this detail's fields. Call once
    /// per frame before rendering.
    pub fn poll(&mut self) {
        while let Ok(msg) = self.rx.try_recv() {
            match msg {
                DetailMsg::Describe(l) => self.describe = l,
                DetailMsg::Yaml(l) => self.yaml = l,
                DetailMsg::Events(l) => self.events = l,
                DetailMsg::Secret(l) => self.secret = l,
            }
        }
    }
}

impl Detail {
    /// Open a detail for `<ktype>/<name>` and kick off the three loads. The
    /// Detail owns its own channel, so several can be alive at once (side
    /// quick-view, full central view, popped-out windows).
    pub fn open(ktype: &str, name: &str, namespace: &str, context: &str, ctx: egui::Context) -> Self {
        let (tx, rx) = crossbeam_channel::unbounded();
        let d = Detail {
            uid: NEXT_UID.fetch_add(1, Ordering::Relaxed),
            rx,
            ktype: ktype.into(),
            name: name.into(),
            namespace: namespace.into(),
            title: format!("{ktype}/{name}"),
            sub: Sub::Describe,
            describe: Load::Loading,
            yaml: Load::Loading,
            events: Load::Loading,
            find: String::new(),
            editing: false,
            edit_buf: String::new(),
            apply_status: String::new(),
            is_pod: matches!(ktype, "pod" | "pods"),
            logs: None,
            shell_sh: None,
            shell_bash: None,
            shell_input: String::new(),
            is_secret: matches!(ktype, "secret" | "secrets"),
            secret: Load::Loading,
            reveal: false,
            decoder: Decoder::Base64,
            cert: None,
        };
        spawn_loads(ktype, name, namespace, context, tx, ctx);
        d
    }

    pub fn apply(&mut self, context: &str) {
        match crate::kubectl::apply_yaml(&self.edit_buf, context) {
            Ok(out) => {
                self.apply_status = format!("✔ applied: {}", out.trim());
                self.editing = false;
                self.yaml = Load::Ok(self.edit_buf.clone());
            }
            Err(e) => self.apply_status = format!("✘ {e}"),
        }
    }
}

fn spawn_loads(
    ktype: &str,
    name: &str,
    namespace: &str,
    context: &str,
    tx: Sender<DetailMsg>,
    ctx: egui::Context,
) {
    let (k, n, ns, c) = (ktype.to_string(), name.to_string(), namespace.to_string(), context.to_string());

    let (tx1, ctx1, k1, n1, ns1, c1) = (tx.clone(), ctx.clone(), k.clone(), n.clone(), ns.clone(), c.clone());
    std::thread::spawn(move || {
        let r = load(crate::kubectl::describe(&k1, &n1, &ns1, &c1));
        let _ = tx1.send(DetailMsg::Describe(r));
        ctx1.request_repaint();
    });

    let (tx2, ctx2, k2, n2, ns2, c2) = (tx.clone(), ctx.clone(), k.clone(), n.clone(), ns.clone(), c.clone());
    std::thread::spawn(move || {
        let r = load(crate::kubectl::get_yaml(&k2, &n2, &ns2, &c2));
        let _ = tx2.send(DetailMsg::Yaml(r));
        ctx2.request_repaint();
    });

    let (tx3, ctx3, n3, ns3, c3) = (tx.clone(), ctx.clone(), n.clone(), ns.clone(), c.clone());
    std::thread::spawn(move || {
        let r = load(crate::kubectl::events_for(&n3, &ns3, &c3).map(pretty_events));
        let _ = tx3.send(DetailMsg::Events(r));
        ctx3.request_repaint();
    });

    // Secrets also pull their raw JSON for the Get-secret decoder.
    if matches!(k.as_str(), "secret" | "secrets") {
        std::thread::spawn(move || {
            let r = load(crate::kubectl::get_yaml_json(&n, &ns, &c));
            let _ = tx.send(DetailMsg::Secret(r));
            ctx.request_repaint();
        });
    }
}

fn load(r: crate::kubectl::Result<String>) -> Load {
    match r {
        Ok(s) if s.trim().is_empty() => Load::Ok("(empty)".into()),
        Ok(s) => Load::Ok(s),
        Err(e) => Load::Err(e.to_string()),
    }
}

/// Flatten events JSON into `LAST_SEEN  TYPE  REASON  MESSAGE` lines.
fn pretty_events(json: String) -> String {
    let v: serde_json::Value = match serde_json::from_str(&json) {
        Ok(v) => v,
        Err(_) => return json,
    };
    let items = match v["items"].as_array() {
        Some(a) if !a.is_empty() => a,
        _ => return "(no events)".into(),
    };
    let mut out = String::new();
    for e in items {
        out.push_str(&format!(
            "{:<8} {:<10} {:<24} {}\n",
            e["lastTimestamp"].as_str().unwrap_or("-"),
            e["type"].as_str().unwrap_or("-"),
            e["reason"].as_str().unwrap_or("-"),
            e["message"].as_str().unwrap_or("-"),
        ));
    }
    out
}
