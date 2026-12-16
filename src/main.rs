//! K8s Resource Dashboard — native desktop (egui) edition.
//!
//! Spots workloads that over-REQUEST CPU/memory (reserving node capacity the
//! scheduler honors) while their ACTUAL usage is low — the gap that makes nodes
//! look full while `kubectl top` shows them idle. Talks to the cluster purely by
//! shelling out to the user's own `kubectl`; nothing is installed cluster-side.

#![cfg_attr(windows, windows_subsystem = "windows")] // no console window on Win

mod argo;
mod collect;
mod detail;
mod export;
mod kubectl;
mod models;
mod stream;

use collect::{collect, Snapshot, Throttle};
use crossbeam_channel::{Receiver, Sender};
use detail::{Decoder, Detail, Load, Sub};
use eframe::egui;
use egui_extras::{Column, TableBuilder, TableRow};
use models::{fmt_cpu, fmt_mem, Model};

fn main() -> eframe::Result<()> {
    let opts = eframe::NativeOptions {
        viewport: egui::ViewportBuilder::default()
            .with_inner_size([1280.0, 820.0])
            .with_title("K8s Resource Dashboard"),
        ..Default::default()
    };
    eframe::run_native(
        "k8s-resource-dashboard",
        opts,
        Box::new(|_cc| Ok(Box::new(App::new()))),
    )
}

/// Tooltip for the Concurrency knob — the "dial it back" control.
const CONCURRENCY_HELP: &str = "\
Max kubectl commands run at once during a refresh.\n\n\
Each resource (pods, nodes, deployments, metrics…) is a separate kubectl \
process. This caps how many run in parallel:\n\
 • Higher = faster refreshes, but more CPU/RAM and more load on the API server.\n\
 • Lower = gentler on this machine and the cluster, but refreshes take longer.\n\n\
Lower it when the box is busy or the cluster is large/sensitive; raise it on a \
fast machine against a healthy cluster. Default 4.";

/// The Nodes tab's column-set switcher (mirrors the Python app's View menu).
#[derive(PartialEq, Clone, Copy)]
enum NodeView {
    Health,
    Compute,
    Networking,
    Info,
}

#[derive(PartialEq, Clone, Copy)]
enum Tab {
    Overview,
    Nodes,
    Pods,
    PodsByNs,
    Deployments,
    Images,
    Browse, // generic resource browser (kind in App.browse)
    Argo,
}

/// One sidebar entry: either a purpose-built typed tab, or a generic
/// browse-by-kind entry (fetched on demand).
enum Nav {
    Tab(Tab, &'static str),
    Kind(&'static str, &'static str), // (label, kubectl kind)
}

/// The single, unified sidebar — collapsible dropdown sections like the Python
/// app, each mixing the rich typed tabs with generic browse kinds. Fully-
/// qualified "<plural>.<group>" kinds avoid ambiguity, as in the Python app.
const NAV: &[(&str, &[Nav])] = &[
    (
        "CLUSTER",
        &[
            Nav::Tab(Tab::Overview, "🏠 Overview"),
            Nav::Tab(Tab::Nodes, "Nodes"),
            Nav::Kind("Namespaces", "namespaces"),
            Nav::Kind("Events", "events"),
        ],
    ),
    (
        "WORKLOADS",
        &[
            Nav::Tab(Tab::Deployments, "Deployments"),
            Nav::Tab(Tab::Pods, "Pods"),
            Nav::Tab(Tab::PodsByNs, "Pods by namespace"),
            Nav::Tab(Tab::Images, "Images"),
            Nav::Kind("StatefulSets", "statefulsets.apps"),
            Nav::Kind("DaemonSets", "daemonsets.apps"),
            Nav::Kind("ReplicaSets", "replicasets.apps"),
            Nav::Kind("Jobs", "jobs.batch"),
            Nav::Kind("CronJobs", "cronjobs.batch"),
        ],
    ),
    (
        "NETWORKING",
        &[
            Nav::Kind("Services", "services"),
            Nav::Kind("Endpoints", "endpoints"),
            Nav::Kind("Ingresses", "ingresses.networking.k8s.io"),
            Nav::Kind("NetworkPolicies", "networkpolicies.networking.k8s.io"),
            Nav::Kind("VirtualServers", "virtualservers.k8s.nginx.org"),
            Nav::Kind("TransportServers", "transportservers.k8s.nginx.org"),
        ],
    ),
    (
        "CONFIG",
        &[
            Nav::Kind("ConfigMaps", "configmaps"),
            Nav::Kind("Secrets", "secrets"),
            Nav::Kind("HPAs", "horizontalpodautoscalers.autoscaling"),
            Nav::Kind("ResourceQuotas", "resourcequotas"),
            Nav::Kind("LimitRanges", "limitranges"),
        ],
    ),
    (
        "STORAGE",
        &[
            Nav::Kind("PVCs", "persistentvolumeclaims"),
            Nav::Kind("PersistentVolumes", "persistentvolumes"),
            Nav::Kind("StorageClasses", "storageclasses.storage.k8s.io"),
            Nav::Kind("VolumeAttachments", "volumeattachments.storage.k8s.io"),
        ],
    ),
    (
        "SECURITY / RBAC",
        &[
            Nav::Kind("ServiceAccounts", "serviceaccounts"),
            Nav::Kind("Roles", "roles.rbac.authorization.k8s.io"),
            Nav::Kind("RoleBindings", "rolebindings.rbac.authorization.k8s.io"),
            Nav::Kind("ClusterRoles", "clusterroles.rbac.authorization.k8s.io"),
            Nav::Kind("ClusterRoleBindings", "clusterrolebindings.rbac.authorization.k8s.io"),
        ],
    ),
    ("ARGO CD", &[Nav::Tab(Tab::Argo, "Applications")]),
];

/// One generic row in the resource browser.
#[derive(Clone)]
struct GenericRow {
    namespace: String,
    name: String,
    created: String, // date portion of creationTimestamp
    extra: String,   // kind-specific hint (secret type, service type, key count…)
}

enum BrowseData {
    Loading,
    Err(String),
    Ok(Vec<GenericRow>),
}

/// The currently-browsed kind and its rows.
struct BrowseState {
    ktype: String,
    title: String,
    extra_header: &'static str,
    data: BrowseData,
}

/// A row the action buttons can act on (kind + identifiers).
#[derive(Clone)]
struct Selected {
    ktype: String,
    name: String,
    namespace: String,
}

/// A guarded, about-to-run mutation. Stored when the user clicks an action so a
/// confirm modal can show exactly what will happen before it runs.
#[derive(Clone)]
enum Action {
    Cordon(String),
    Uncordon(String),
    RolloutRestart { ktype: String, name: String, ns: String },
    Delete { ktype: String, name: String, ns: String, force: bool },
}

impl Action {
    fn describe(&self) -> String {
        match self {
            Action::Cordon(n) => format!("Cordon node {n}? (marks unschedulable; running pods stay)"),
            Action::Uncordon(n) => format!("Uncordon node {n}? (marks schedulable again)"),
            Action::RolloutRestart { ktype, name, .. } => format!("Rollout restart {ktype}/{name}?"),
            Action::Delete { ktype, name, force, .. } => {
                if *force {
                    format!("FORCE delete {ktype}/{name}? (--grace-period=0 — only if the node is truly gone)")
                } else {
                    format!("Delete {ktype}/{name}? (managed resources get recreated by their controller)")
                }
            }
        }
    }

    fn run(&self, context: &str) -> kubectl::Result<String> {
        match self {
            Action::Cordon(n) => kubectl::cordon(n, context),
            Action::Uncordon(n) => kubectl::uncordon(n, context),
            Action::RolloutRestart { ktype, name, ns } => kubectl::rollout_restart(ktype, name, ns, context),
            Action::Delete { ktype, name, ns, force } => kubectl::delete(ktype, name, ns, *force, context),
        }
    }
}

enum RefreshMsg {
    Done(Box<Model>, Snapshot),
    Failed(String),
}

/// A pending bulk mutation over the checked rows (awaiting confirmation).
struct BulkOp {
    verb: &'static str, // "Delete" | "Rollout restart"
    items: Vec<(String, String, String)>, // (ktype, name, ns)
}

struct App {
    contexts: Vec<String>,
    context: String,
    throttle: Throttle,

    tab: Tab,
    filter: String,
    ns_filter: String, // "" = All namespaces
    namespaces: Vec<String>,
    ns_selected: String,

    dark: bool,
    sidebar_open: bool,
    node_view: NodeView,
    data_dir: String,
    cache_json: bool,

    model: Model,
    errors: std::collections::BTreeMap<String, String>,
    status: String,
    refreshing: bool,

    /// Multi-select checkmarks, keyed by (ktype, name, namespace), for bulk
    /// delete / rollout-restart / open-in-windows.
    checked: std::collections::HashSet<(String, String, String)>,
    bulk: Option<BulkOp>,

    selected: Option<Selected>,
    detail: Option<Detail>,        // full central takeover
    quick: Option<Detail>,         // right-hand quick-view (same, full detail)
    popups: Vec<Detail>,           // detached into separate OS windows
    pending: Option<Action>,
    action_status: String,

    /// Right-hand quick-view toggle, and the row it currently shows.
    quickview: bool,
    quick_key: Option<(String, String, String)>, // (ktype, name, ns) shown now

    browse: Option<BrowseState>,
    crds: Vec<(String, String)>, // (kind label, fully-qualified plural.group)
    crds_requested: bool,

    argo_apps: ArgoLoad,
    argo_selected: Option<String>, // "ns/name"
    argo_tree: Option<Vec<argo::ArgoRes>>,
    argo_tree_loading: bool,
    argo_map: bool,          // true = graphical map, false = indented list
    argo_pan: egui::Vec2,    // map pan offset
    argo_zoom: f32,          // map zoom
    argo_sel: Option<ArgoNodeSel>, // selected tree node (for the action bar)

    show_access: bool,
    access_ns: String,
    access: Option<Load>,

    show_env: bool,
    env_text: String,
    env_status: String,

    term_open: bool,
    terminal: Option<stream::OutputStream>,
    term_input: String,

    show_b64: bool,
    b64_input: String,
    b64_output: String,

    rx: Receiver<RefreshMsg>,
    tx: Sender<RefreshMsg>,
    action_rx: Receiver<String>,
    action_tx: Sender<String>,
    access_rx: Receiver<Load>,
    access_tx: Sender<Load>,
    browse_rx: Receiver<(String, BrowseData)>, // (ktype, rows)
    browse_tx: Sender<(String, BrowseData)>,
    crd_rx: Receiver<Vec<(String, String)>>,
    crd_tx: Sender<Vec<(String, String)>>,
    argo_apps_rx: Receiver<ArgoLoad>,
    argo_apps_tx: Sender<ArgoLoad>,
    argo_tree_rx: Receiver<(String, Vec<argo::ArgoRes>)>, // (app key, tree)
    argo_tree_tx: Sender<(String, Vec<argo::ArgoRes>)>,
}

enum ArgoLoad {
    Idle,
    Loading,
    Err(String),
    Ok(Vec<argo::ArgoApp>),
}

/// A node picked in the Argo tree (map or list), driving the action bar.
#[derive(Clone)]
struct ArgoNodeSel {
    kind: String,
    ktype: String,
    name: String,
    namespace: String,
    status: String,
}

impl ArgoNodeSel {
    fn from(node: &argo::ArgoRes) -> Self {
        let status = if !node.health.is_empty() { node.health.clone() } else { node.sync.clone() };
        ArgoNodeSel {
            kind: node.kind.clone(),
            ktype: node.ktype.clone(),
            name: node.name.clone(),
            namespace: node.namespace.clone(),
            status,
        }
    }
}

impl App {
    fn new() -> Self {
        let (all, current) = kubectl::list_contexts();
        let (tx, rx) = crossbeam_channel::unbounded();
        let (action_tx, action_rx) = crossbeam_channel::unbounded();
        let (access_tx, access_rx) = crossbeam_channel::unbounded();
        let (browse_tx, browse_rx) = crossbeam_channel::unbounded();
        let (crd_tx, crd_rx) = crossbeam_channel::unbounded();
        let (argo_apps_tx, argo_apps_rx) = crossbeam_channel::unbounded();
        let (argo_tree_tx, argo_tree_rx) = crossbeam_channel::unbounded();
        App {
            context: current,
            contexts: all,
            throttle: Throttle::default(),
            tab: Tab::Overview,
            filter: String::new(),
            ns_filter: String::new(),
            namespaces: Vec::new(),
            ns_selected: String::new(),
            dark: true,
            sidebar_open: true,
            node_view: NodeView::Compute,
            data_dir: "data".to_string(),
            cache_json: false,
            model: Model::default(),
            errors: Default::default(),
            status: "Pick a context and hit ⟳ Refresh.".into(),
            refreshing: false,
            checked: std::collections::HashSet::new(),
            bulk: None,
            selected: None,
            detail: None,
            quick: None,
            popups: Vec::new(),
            pending: None,
            action_status: String::new(),
            quickview: true,
            quick_key: None,
            browse: None,
            crds: Vec::new(),
            crds_requested: false,
            argo_apps: ArgoLoad::Idle,
            argo_selected: None,
            argo_tree: None,
            argo_tree_loading: false,
            argo_map: true,
            argo_pan: egui::Vec2::ZERO,
            argo_zoom: 1.0,
            argo_sel: None,
            show_access: false,
            access_ns: String::new(),
            access: None,
            show_env: false,
            env_text: String::new(),
            env_status: String::new(),
            term_open: false,
            terminal: None,
            term_input: String::new(),
            show_b64: false,
            b64_input: String::new(),
            b64_output: String::new(),
            rx,
            tx,
            action_rx,
            action_tx,
            access_rx,
            access_tx,
            browse_rx,
            browse_tx,
            crd_rx,
            crd_tx,
            argo_apps_rx,
            argo_apps_tx,
            argo_tree_rx,
            argo_tree_tx,
        }
    }

    /// Fetch every Argo Application (off-thread).
    fn load_argo_apps(&mut self, ctx: &egui::Context) {
        self.argo_apps = ArgoLoad::Loading;
        let context = self.context.clone();
        let tx = self.argo_apps_tx.clone();
        let ctx = ctx.clone();
        std::thread::spawn(move || {
            let r = match argo::fetch_apps(&context) {
                Ok(a) => ArgoLoad::Ok(a),
                Err(e) => ArgoLoad::Err(e),
            };
            let _ = tx.send(r);
            ctx.request_repaint();
        });
    }

    /// Build the resource tree for a selected Argo app (off-thread — it pulls the
    /// rs/pods snapshots and walks ownerReferences).
    fn load_argo_tree(&mut self, app: argo::ArgoApp, ctx: &egui::Context) {
        let key = format!("{}/{}", app.namespace, app.name);
        self.argo_selected = Some(key.clone());
        self.argo_tree = None;
        self.argo_tree_loading = true;
        let context = self.context.clone();
        let tx = self.argo_tree_tx.clone();
        let ctx = ctx.clone();
        std::thread::spawn(move || {
            let tree = argo::build_tree(&context, &app);
            let _ = tx.send((key, tree));
            ctx.request_repaint();
        });
    }

    /// Discover every CRD in the cluster so the Custom Resources section can list
    /// them (kind + fully-qualified plural.group to disambiguate). Runs off-thread.
    fn reload_crds(&mut self, ctx: &egui::Context) {
        let context = self.context.clone();
        let tx = self.crd_tx.clone();
        let ctx = ctx.clone();
        std::thread::spawn(move || {
            let mut out = Vec::new();
            if let Ok(v) = kubectl::list_raw("customresourcedefinitions", "", false, &context) {
                if let Some(items) = v["items"].as_array() {
                    for it in items {
                        let spec = &it["spec"];
                        let group = spec["group"].as_str().unwrap_or("");
                        let plural = spec["names"]["plural"].as_str().unwrap_or("");
                        let kind = spec["names"]["kind"].as_str().unwrap_or(plural);
                        if plural.is_empty() {
                            continue;
                        }
                        let fq = if group.is_empty() { plural.to_string() } else { format!("{plural}.{group}") };
                        out.push((kind.to_string(), fq));
                    }
                }
            }
            out.sort();
            out.dedup();
            let _ = tx.send(out);
            ctx.request_repaint();
        });
    }

    /// Open the generic browser on `ktype` and fetch its objects across all
    /// namespaces on a background thread, parsing into lightweight generic rows.
    fn start_browse(&mut self, ktype: &str, title: &str, ctx: &egui::Context) {
        self.tab = Tab::Browse;
        self.selected = None;
        self.quick = None;
        self.quick_key = None;
        self.filter.clear();
        self.browse = Some(BrowseState {
            ktype: ktype.to_string(),
            title: title.to_string(),
            extra_header: browse_extra_header(ktype),
            data: BrowseData::Loading,
        });
        let (kt, context) = (ktype.to_string(), self.context.clone());
        let tx = self.browse_tx.clone();
        let ctx = ctx.clone();
        std::thread::spawn(move || {
            let data = match kubectl::list_raw(&kt, "", true, &context) {
                Ok(v) => BrowseData::Ok(parse_generic_rows(&kt, &v)),
                Err(e) => BrowseData::Err(e.to_string()),
            };
            let _ = tx.send((kt, data));
            ctx.request_repaint();
        });
    }

    /// Select a row and, if the quick-view is on, open a FULL detail for it in
    /// the right-hand panel (same tabs as the central view). No-op if that row
    /// is already shown.
    fn select_row(&mut self, sel: Selected, ctx: &egui::Context) {
        let key = (sel.ktype.clone(), sel.name.clone(), sel.namespace.clone());
        self.selected = Some(sel.clone());
        if self.quick_key.as_ref() == Some(&key) && self.quick.is_some() {
            return;
        }
        self.quick_key = Some(key);
        if self.quickview {
            self.quick = Some(Detail::open(&sel.ktype, &sel.name, &sel.namespace, &self.context, ctx.clone()));
        }
    }

    fn start_refresh(&mut self, ctx: egui::Context) {
        if self.refreshing {
            return;
        }
        self.refreshing = true;
        self.status = "Refreshing from cluster…".into();
        let context = self.context.clone();
        let throttle = self.throttle;
        let tx = self.tx.clone();
        let ctx_c = ctx.clone();
        std::thread::spawn(move || {
            let msg = match collect(&context, throttle) {
                Ok(snap) => RefreshMsg::Done(Box::new(Model::from_snapshot(&snap)), snap),
                Err(e) => RefreshMsg::Failed(e.to_string()),
            };
            let _ = tx.send(msg);
            ctx_c.request_repaint();
        });
        // Namespaces for the "Pods by namespace" dropdown (cheap, fire-and-forget).
        let c2 = self.context.clone();
        let tx2 = self.action_tx.clone();
        std::thread::spawn(move || {
            let ns = kubectl::list_namespaces(&c2);
            // Encode as a sentinel the drain loop recognizes.
            let _ = tx2.send(format!("\u{1}ns\u{1}{}", ns.join(",")));
        });
        // Discover CRDs for the Custom Resources section on each full refresh.
        self.reload_crds(&ctx);
    }

    /// Reopen a cached snapshot from the data folder (offline — no kubectl),
    /// building the model straight from the saved JSON.
    fn load_files(&mut self) {
        match collect::load_snapshot(std::path::Path::new(&self.data_dir)) {
            Ok(snap) => {
                self.model = Model::from_snapshot(&snap);
                let mut ns: Vec<String> = self.model.pods.iter().map(|p| p.namespace.clone()).filter(|n| !n.is_empty()).collect();
                ns.sort();
                ns.dedup();
                if !ns.is_empty() {
                    self.namespaces = ns;
                }
                self.status = format!(
                    "loaded snapshot from {}/ — {} nodes · {} pods · {} deployments",
                    self.data_dir, self.model.nodes.len(), self.model.pods.len(), self.model.deployments.len()
                );
            }
            Err(e) => self.status = format!("load failed: {e}"),
        }
    }

    /// Pick a YAML/JSON manifest file and `kubectl apply -f -` its contents
    /// (piped, so it honors the selected context). Runs off-thread.
    fn apply_yaml_file(&mut self, ctx: &egui::Context) {
        let Some(path) = rfd::FileDialog::new()
            .add_filter("Kubernetes manifest", &["yaml", "yml", "json"])
            .pick_file()
        else {
            return;
        };
        let text = match std::fs::read_to_string(&path) {
            Ok(t) => t,
            Err(e) => {
                self.action_status = format!("read failed: {e}");
                return;
            }
        };
        let name = path.file_name().map(|n| n.to_string_lossy().into_owned()).unwrap_or_default();
        self.action_status = format!("applying {name}…");
        let context = self.context.clone();
        let tx = self.action_tx.clone();
        let ectx = ctx.clone();
        std::thread::spawn(move || {
            let msg = match kubectl::apply_yaml(&text, &context) {
                Ok(out) => format!("✔ applied {name}: {}", out.trim()),
                Err(e) => format!("✘ apply {name} failed: {e}"),
            };
            let _ = tx.send(msg);
            ectx.request_repaint();
        });
    }

    /// Run a table export (CSV/XLSX) via a save dialog and report the result.
    fn export_table(&mut self, headers: &[&str], rows: Vec<Vec<String>>, stem: &str, fmt: export::Format) {
        match export::save_table(headers, &rows, stem, fmt) {
            Ok(Some(path)) => self.action_status = format!("✔ exported {} rows → {}", rows.len(), path.display()),
            Ok(None) => {}
            Err(e) => self.action_status = format!("export failed: {e}"),
        }
    }

    fn open_detail(&mut self, ktype: &str, name: &str, ns: &str, ctx: &egui::Context) {
        self.detail = Some(Detail::open(ktype, name, ns, &self.context, ctx.clone()));
    }

    fn run_action(&mut self, action: Action, ctx: egui::Context) {
        let context = self.context.clone();
        let tx = self.action_tx.clone();
        std::thread::spawn(move || {
            let msg = match action.run(&context) {
                Ok(out) => format!("✔ {}", out.trim()),
                Err(e) => format!("✘ {e}"),
            };
            let _ = tx.send(msg);
            ctx.request_repaint();
        });
    }

    fn load_access(&mut self, ctx: egui::Context) {
        self.access = Some(Load::Loading);
        let ns = self.access_ns.clone();
        let context = self.context.clone();
        let tx = self.access_tx.clone();
        std::thread::spawn(move || {
            let r = match kubectl::auth_can_i_list(&ns, &context) {
                Ok(s) => Load::Ok(s),
                Err(e) => Load::Err(e.to_string()),
            };
            let _ = tx.send(r);
            ctx.request_repaint();
        });
    }

    fn drain(&mut self) {
        while let Ok(msg) = self.rx.try_recv() {
            self.refreshing = false;
            match msg {
                RefreshMsg::Done(model, snap) => {
                    // Optionally cache the raw snapshot to disk for offline reopen.
                    if self.cache_json {
                        match collect::save_snapshot(std::path::Path::new(&self.data_dir), &snap) {
                            Ok(()) => self.action_status = format!("cached snapshot → {}/", self.data_dir),
                            Err(e) => self.action_status = format!("cache failed: {e}"),
                        }
                    }
                    self.model = *model;
                    self.errors = snap.errors;
                    // Always derive the namespace list from what we actually
                    // loaded, so the Pods-by-namespace dropdown and the per-tab
                    // namespace filter work even if `kubectl get ns` is denied.
                    let mut ns: Vec<String> = self
                        .model
                        .pods
                        .iter()
                        .map(|p| p.namespace.clone())
                        .filter(|n| !n.is_empty())
                        .collect();
                    ns.sort();
                    ns.dedup();
                    if !ns.is_empty() {
                        self.namespaces = ns;
                    }
                    self.status = format!(
                        "{} nodes · {} pods · {} deployments{}",
                        self.model.nodes.len(),
                        self.model.pods.len(),
                        self.model.deployments.len(),
                        if self.errors.is_empty() {
                            String::new()
                        } else {
                            format!(" · {} section(s) denied", self.errors.len())
                        }
                    );
                }
                RefreshMsg::Failed(e) => self.status = format!("Refresh failed: {e}"),
            }
        }
        while let Ok(msg) = self.action_rx.try_recv() {
            if let Some(rest) = msg.strip_prefix('\u{1}') {
                // namespace list sentinel: "\x01ns\x01a,b,c"
                if let Some(csv) = rest.strip_prefix("ns\u{1}") {
                    self.namespaces = csv.split(',').filter(|s| !s.is_empty()).map(str::to_string).collect();
                }
                continue;
            }
            self.action_status = msg;
        }
        while let Ok(l) = self.access_rx.try_recv() {
            self.access = Some(l);
        }
        while let Ok((kt, data)) = self.browse_rx.try_recv() {
            if let Some(b) = self.browse.as_mut() {
                if b.ktype == kt {
                    b.data = data;
                }
            }
        }
        while let Ok(crds) = self.crd_rx.try_recv() {
            self.crds = crds;
        }
        while let Ok(a) = self.argo_apps_rx.try_recv() {
            self.argo_apps = a;
        }
        while let Ok((key, tree)) = self.argo_tree_rx.try_recv() {
            if self.argo_selected.as_deref() == Some(key.as_str()) {
                self.argo_tree = Some(tree);
                self.argo_tree_loading = false;
            }
        }
    }
}

impl eframe::App for App {
    fn update(&mut self, ctx: &egui::Context, _frame: &mut eframe::Frame) {
        self.apply_style(ctx);
        self.drain();
        self.top_bar(ctx);
        self.confirm_modal(ctx);
        self.bulk_confirm(ctx);
        self.access_window(ctx);
        self.env_window(ctx);
        self.base64_window(ctx);

        // kubectl command buffer + status, pinned at the bottom (like the
        // original's teaching bar).
        egui::TopBottomPanel::bottom("cmdbar").show(ctx, |ui| {
            ui.add_space(2.0);
            ui.horizontal(|ui| {
                ui.strong("kubectl:");
                let last = kubectl::last_command();
                let shown = if last.is_empty() { "—".to_string() } else { last.clone() };
                ui.add(egui::Label::new(egui::RichText::new(shown).monospace()).truncate());
                ui.with_layout(egui::Layout::right_to_left(egui::Align::Center), |ui| {
                    if ui.small_button("Copy").clicked() {
                        ctx.copy_text(last);
                    }
                });
            });
            ui.horizontal(|ui| {
                ui.label(&self.status);
                if !self.action_status.is_empty() {
                    ui.separator();
                    ui.label(&self.action_status);
                }
            });
            ui.add_space(2.0);
        });

        // Integrated terminal, docked above the command bar when open.
        self.terminal_panel(ctx);

        // Left sidebar navigation (collapsible via the ☰ hamburger), mirroring
        // the original's sectioned sidebar rather than horizontal tabs.
        if self.sidebar_open {
            egui::SidePanel::left("nav")
                .resizable(true)
                .default_width(200.0)
                .width_range(170.0..=320.0)
                .show(ctx, |ui| {
                    ui.add_space(6.0);
                    ui.horizontal(|ui| {
                        ui.heading("Sections");
                    });
                    ui.separator();
                    egui::ScrollArea::vertical().auto_shrink([false, false]).show(ui, |ui| {
                        self.nav_sidebar(ui, ctx);
                    });
                });
        }

        // Detail view takes over the central panel when open.
        // Pop-out detail windows (separate OS viewports) render regardless of
        // what's in the main window.
        self.popup_windows(ctx);

        if self.detail.is_some() {
            self.detail_panel(ctx);
            return;
        }

        // Right-hand quick-view: the SAME full detail as the central view, in
        // what used to be dead space. Resizable and toggleable.
        if self.quickview && self.quick.is_some() {
            self.quickview_panel(ctx);
        }

        egui::CentralPanel::default().show(ctx, |ui| {
            ui.add_space(4.0);
            match self.tab {
                Tab::Overview => self.ui_overview(ui),
                Tab::Nodes => self.ui_nodes(ui, ctx),
                Tab::Pods => self.ui_pods(ui, ctx, false),
                Tab::PodsByNs => self.ui_pods(ui, ctx, true),
                Tab::Deployments => self.ui_deployments(ui, ctx),
                Tab::Images => self.ui_images(ui, ctx),
                Tab::Browse => self.ui_browse(ui, ctx),
                Tab::Argo => self.ui_argo(ui, ctx),
            }
        });

        if self.refreshing {
            ctx.request_repaint_after(std::time::Duration::from_millis(120));
        }
    }
}

impl App {
    /// Apply the chosen light/dark theme plus a bit more breathing room than
    /// egui's defaults (the original is fairly dense but not cramped).
    fn apply_style(&self, ctx: &egui::Context) {
        ctx.set_visuals(if self.dark {
            egui::Visuals::dark()
        } else {
            egui::Visuals::light()
        });
        let mut style = (*ctx.style()).clone();
        style.spacing.item_spacing = egui::vec2(8.0, 6.0);
        style.spacing.button_padding = egui::vec2(8.0, 4.0);
        style.spacing.interact_size.y = 24.0;
        ctx.set_style(style);
    }

    /// The whole sidebar as collapsible dropdown sections (like the Python app),
    /// each mixing typed tabs and generic browse kinds. The active entry — a
    /// typed tab or the currently-browsed kind — is highlighted.
    fn nav_sidebar(&mut self, ui: &mut egui::Ui, ctx: &egui::Context) {
        let active_kind = if self.tab == Tab::Browse {
            self.browse.as_ref().map(|b| b.ktype.to_string())
        } else {
            None
        };
        for (heading, items) in NAV {
            egui::CollapsingHeader::new(egui::RichText::new(*heading).strong())
                .default_open(true)
                .show_unindented(ui, |ui| {
                    for item in *items {
                        match item {
                            Nav::Tab(tab, label) => {
                                let selected = self.tab == *tab;
                                let resp = ui.add_sized(
                                    [ui.available_width(), 24.0],
                                    egui::SelectableLabel::new(selected, *label),
                                );
                                if resp.clicked() {
                                    self.tab = *tab;
                                }
                            }
                            Nav::Kind(label, ktype) => {
                                let selected = active_kind.as_deref() == Some(*ktype);
                                let resp = ui.add_sized(
                                    [ui.available_width(), 24.0],
                                    egui::SelectableLabel::new(selected, *label),
                                );
                                if resp.clicked() {
                                    self.start_browse(ktype, label, ctx);
                                }
                            }
                        }
                    }
                });
        }

        // Auto-discover CRDs the first time we have a context, so they appear
        // without needing a full cluster Refresh.
        if !self.crds_requested && self.crds.is_empty() && !self.context.is_empty() {
            self.crds_requested = true;
            self.reload_crds(ctx);
        }

        // Dynamic Custom Resources section — every CRD discovered in the cluster.
        egui::CollapsingHeader::new(egui::RichText::new("CUSTOM RESOURCES").strong())
            .default_open(false)
            .show_unindented(ui, |ui| {
                ui.horizontal(|ui| {
                    if ui.small_button("⟳ Reload CRDs").clicked() {
                        self.crds_requested = true;
                        self.reload_crds(ctx);
                    }
                    ui.weak(format!("{}", self.crds.len()));
                });
                if self.crds.is_empty() {
                    ui.weak("none discovered yet…");
                }
                for (label, fq) in &self.crds.clone() {
                    let selected = active_kind.as_deref() == Some(fq.as_str());
                    let resp = ui.add_sized(
                        [ui.available_width(), 24.0],
                        egui::SelectableLabel::new(selected, label),
                    );
                    if resp.clicked() {
                        self.start_browse(fq, label, ctx);
                    }
                }
            });
    }

    fn top_bar(&mut self, ctx: &egui::Context) {
        egui::TopBottomPanel::top("top").show(ctx, |ui| {
            ui.add_space(3.0);
            ui.horizontal(|ui| {
                if ui.button("☰").on_hover_text("Toggle sidebar").clicked() {
                    self.sidebar_open = !self.sidebar_open;
                }
                ui.heading("K8s Resource Dashboard");
                ui.separator();
                ui.label("Cluster context:");
                egui::ComboBox::from_id_source("ctx")
                    .selected_text(if self.context.is_empty() {
                        "(no context)".to_string()
                    } else {
                        self.context.clone()
                    })
                    .show_ui(ui, |ui| {
                        for c in &self.contexts.clone() {
                            ui.selectable_value(&mut self.context, c.clone(), c);
                        }
                    });
                if ui.add_enabled(!self.refreshing, egui::Button::new("⟳ Refresh")).clicked() {
                    self.start_refresh(ctx.clone());
                }
                if ui.button("🔒 My access…").clicked() {
                    self.show_access = true;
                    self.load_access(ctx.clone());
                }
                if ui.button("🔑 Env / Creds…").clicked() {
                    self.show_env = true;
                }
                if ui.button("📄 Apply YAML…").on_hover_text("Pick a .yaml/.json file and kubectl apply it").clicked() {
                    self.apply_yaml_file(ctx);
                }
                if ui.selectable_label(self.term_open, "⌨ Terminal").on_hover_text("Integrated shell (uses this app's environment)").clicked() {
                    self.term_open = !self.term_open;
                }
                if ui.button("🧮 Base64…").on_hover_text("Base64 encode / decode").clicked() {
                    self.show_b64 = true;
                }
                ui.separator();
                ui.label("Concurrency").on_hover_text(CONCURRENCY_HELP);
                ui.add(egui::Slider::new(&mut self.throttle.max_parallel, 1..=16))
                    .on_hover_text(CONCURRENCY_HELP);
                ui.small_button("ⓘ").on_hover_text(CONCURRENCY_HELP);

                // Right-aligned: in-flight indicator + theme toggle.
                ui.with_layout(egui::Layout::right_to_left(egui::Align::Center), |ui| {
                    let (icon, hint) = if self.dark { ("☀", "Switch to light mode") } else { ("🌙", "Switch to dark mode") };
                    if ui.button(icon).on_hover_text(hint).clicked() {
                        self.dark = !self.dark;
                    }
                    if ui
                        .selectable_label(self.quickview, "⧉ Quick view")
                        .on_hover_text("Show the selected row's full detail on the right")
                        .clicked()
                    {
                        self.quickview = !self.quickview;
                        if !self.quickview {
                            self.quick = None;
                            self.quick_key = None;
                        } else if let Some(s) = self.selected.clone() {
                            // Re-open the quick detail for the current selection.
                            self.quick_key = None;
                            self.select_row(s, ctx);
                        }
                    }
                    let n = kubectl::inflight_count();
                    if n > 0 {
                        ui.separator();
                        ui.label(format!("⏳ {n} kubectl"));
                        ui.spinner();
                    }
                });
            });
            // Second row: offline snapshot (cache + reopen), like the Python app.
            ui.horizontal(|ui| {
                ui.label("Data folder:");
                ui.add(egui::TextEdit::singleline(&mut self.data_dir).desired_width(180.0));
                ui.checkbox(&mut self.cache_json, "cache JSON on refresh")
                    .on_hover_text("Also write the snapshot to the data folder so it can be reopened offline");
                if ui.button("📂 Load files").on_hover_text("Reopen a cached snapshot from the data folder (no kubectl)").clicked() {
                    self.load_files();
                }
            });
            ui.add_space(3.0);
        });
    }

    /// Paste credential/env lines and apply them to THIS running process's
    /// environment, so the next kubectl call uses the refreshed token / KUBECONFIG
    /// / KUBECTL / cloud creds — no restart. Mirrors the Python app's Update
    /// credentials dialog. Env-var creds only (interactive logins happen in your
    /// own shell; paste the resulting exports here).
    fn env_window(&mut self, ctx: &egui::Context) {
        if !self.show_env {
            return;
        }
        let mut open = true;
        let mut apply = false;
        let mut verify = false;
        egui::Window::new("🔑 Environment / Credentials")
            .open(&mut open)
            .default_size([620.0, 420.0])
            .show(ctx, |ui| {
                ui.label("Paste credential lines — one per line. Accepted forms:");
                ui.monospace("export KEY=VALUE   •   set KEY=VALUE   •   $env:KEY=\"VALUE\"   •   KEY=VALUE");
                ui.add_space(4.0);
                ui.label(egui::RichText::new(
                    "Applied to THIS app's environment so the next kubectl call picks them up \
                     (KUBECONFIG, KUBECTL, cloud tokens, …). Nothing is written to disk.",
                ).small().weak());
                ui.separator();
                egui::ScrollArea::vertical().max_height(220.0).show(ui, |ui| {
                    ui.add(
                        egui::TextEdit::multiline(&mut self.env_text)
                            .code_editor()
                            .desired_rows(10)
                            .desired_width(f32::INFINITY)
                            .hint_text("export KUBECONFIG=/path/to/config\n$env:AWS_PROFILE=\"prod\""),
                    );
                });
                ui.horizontal(|ui| {
                    if ui.button("✔ Apply").clicked() {
                        apply = true;
                    }
                    if ui.button("✔ Apply & verify (kubectl get ns)").clicked() {
                        apply = true;
                        verify = true;
                    }
                });
                if !self.env_status.is_empty() {
                    ui.separator();
                    ui.label(&self.env_status);
                }
            });
        if apply {
            let vars = parse_env_lines(&self.env_text);
            let n = vars.len();
            for (k, v) in &vars {
                std::env::set_var(k, v);
            }
            let names: Vec<&str> = vars.iter().map(|(k, _)| k.as_str()).collect();
            self.env_status = format!("Applied {n} variable(s): {}", names.join(", "));
            if verify {
                self.env_status.push_str("  · verifying…");
                let context = self.context.clone();
                let tx = self.action_tx.clone();
                let ectx = ctx.clone();
                std::thread::spawn(move || {
                    let msg = match kubectl::run(&["get", "ns"], &context) {
                        Ok(_) => "✔ credentials verified — kubectl get ns succeeded".to_string(),
                        Err(e) => format!("✘ verify failed: {e}"),
                    };
                    let _ = tx.send(msg);
                    ectx.request_repaint();
                });
            }
        }
        self.show_env = open;
    }

    /// The right-hand quick-view: the SAME full detail (Describe / YAML / Events,
    /// plus Logs/Shell for pods and Get-secret for secrets) as the central view,
    /// with a close button, "⛶ Full" to promote it, and "⧉ Pop out" to detach it
    /// into its own OS window.
    /// Integrated terminal docked at the bottom: a long-lived OS shell that runs
    /// in THIS app's environment, so creds/env set via the dialog apply, and you
    /// can run kubectl or anything else without leaving the app. Line-oriented
    /// (no TTY), like the pod exec shells.
    fn terminal_panel(&mut self, ctx: &egui::Context) {
        if !self.term_open {
            return;
        }
        // Start the shell lazily the first time the panel opens.
        if self.terminal.is_none() {
            match kubectl::popen_local_shell() {
                Ok(mut child) => {
                    let stdin = child.stdin.take();
                    self.terminal = Some(stream::OutputStream::new(child, ctx.clone(), stdin));
                }
                Err(e) => {
                    self.action_status = format!("terminal: {e}");
                    self.term_open = false;
                    return;
                }
            }
        }
        // Snapshot what we need, then let the panel closure borrow `self` freely
        // and report back via flags (so we never hold a &mut self.terminal across
        // the closure that also edits self.term_input / self.term_open).
        let (alive, text) = {
            let s = self.terminal.as_ref().unwrap();
            (s.is_alive(), s.text())
        };
        let mut restart = false;
        let mut clear_now = false;
        let mut send_now = false;
        let mut close = false;

        egui::TopBottomPanel::bottom("terminal")
            .resizable(true)
            .default_height(220.0)
            .min_height(120.0)
            .show(ctx, |ui| {
                ui.horizontal(|ui| {
                    ui.strong("⌨ Terminal");
                    ui.label(egui::RichText::new(if cfg!(windows) { "cmd.exe" } else { "sh" }).weak());
                    if !alive {
                        ui.colored_label(egui::Color32::from_rgb(220, 80, 80), "(exited)");
                    }
                    ui.with_layout(egui::Layout::right_to_left(egui::Align::Center), |ui| {
                        if ui.small_button("✖").on_hover_text("Close terminal").clicked() {
                            close = true;
                        }
                        if ui.small_button("⟳ Restart").clicked() {
                            restart = true;
                        }
                        if ui.small_button("🗑 Clear").clicked() {
                            clear_now = true;
                        }
                    });
                });
                ui.separator();
                let h = (ui.available_height() - 30.0).max(40.0);
                egui::ScrollArea::both()
                    .auto_shrink([false, false])
                    .stick_to_bottom(true)
                    .max_height(h)
                    .show(ui, |ui| {
                        ui.add(egui::Label::new(egui::RichText::new(&text).monospace()));
                    });
                ui.horizontal(|ui| {
                    ui.label("$");
                    let resp = ui.add(
                        egui::TextEdit::singleline(&mut self.term_input)
                            .desired_width(f32::INFINITY)
                            .hint_text("command… (kubectl get pods -A, dir, ls -la, …)"),
                    );
                    if resp.lost_focus() && ui.input(|i| i.key_pressed(egui::Key::Enter)) {
                        send_now = true;
                        resp.request_focus();
                    }
                });
            });

        if let Some(s) = self.terminal.as_mut() {
            if clear_now {
                s.clear();
            }
            if send_now && !self.term_input.is_empty() {
                s.send(&self.term_input);
                self.term_input.clear();
            }
        }
        if close {
            self.term_open = false;
        }
        if restart {
            self.terminal = None; // re-spawned next frame
        }
        if alive {
            ctx.request_repaint_after(std::time::Duration::from_millis(250));
        }
    }

    /// A standalone Base64 encode/decode utility (handy beyond the Secrets pane).
    fn base64_window(&mut self, ctx: &egui::Context) {
        if !self.show_b64 {
            return;
        }
        use base64::Engine;
        let eng = base64::engine::general_purpose::STANDARD;
        let mut open = true;
        egui::Window::new("🧮 Base64 encode / decode")
            .open(&mut open)
            .default_size([560.0, 440.0])
            .show(ctx, |ui| {
                ui.label("Input:");
                ui.add(
                    egui::TextEdit::multiline(&mut self.b64_input)
                        .code_editor()
                        .desired_rows(6)
                        .desired_width(f32::INFINITY),
                );
                ui.horizontal(|ui| {
                    if ui.button("▼ Decode").clicked() {
                        self.b64_output = match eng.decode(self.b64_input.trim()) {
                            Ok(bytes) => match String::from_utf8(bytes.clone()) {
                                Ok(s) => s,
                                Err(_) => format!("<binary: {} bytes>\n{}", bytes.len(), to_hex(&bytes)),
                            },
                            Err(e) => format!("✘ not valid base64: {e}"),
                        };
                    }
                    if ui.button("▲ Encode").clicked() {
                        self.b64_output = eng.encode(self.b64_input.as_bytes());
                    }
                    if ui.button("⇅ Swap").clicked() {
                        std::mem::swap(&mut self.b64_input, &mut self.b64_output);
                    }
                    if ui.button("Clear").clicked() {
                        self.b64_input.clear();
                        self.b64_output.clear();
                    }
                });
                ui.separator();
                ui.horizontal(|ui| {
                    ui.label("Output:");
                    if ui.small_button("Copy").clicked() {
                        ctx.copy_text(self.b64_output.clone());
                    }
                });
                egui::ScrollArea::vertical().max_height(200.0).auto_shrink([false, false]).show(ui, |ui| {
                    ui.add(
                        egui::TextEdit::multiline(&mut self.b64_output)
                            .code_editor()
                            .desired_rows(6)
                            .desired_width(f32::INFINITY),
                    );
                });
            });
        self.show_b64 = open;
    }

    fn quickview_panel(&mut self, ctx: &egui::Context) {
        let mut d = match self.quick.take() {
            Some(d) => d,
            None => return,
        };
        let context = self.context.clone();
        let mut outcome = DetailAction::None;
        let mut streaming = false;
        egui::SidePanel::right("quickview")
            .resizable(true)
            .default_width(480.0)
            .min_width(300.0)
            .show(ctx, |ui| {
                let r = show_detail(
                    ui,
                    &mut d,
                    &context,
                    ctx,
                    DetailOpts { show_back: false, show_open_full: true, show_popout: true, title_prefix: "Quick view — " },
                );
                outcome = r.action;
                streaming = r.streaming;
            });
        if streaming {
            ctx.request_repaint_after(std::time::Duration::from_millis(250));
        }
        match outcome {
            DetailAction::Close => {
                self.selected = None;
                self.quick_key = None;
            }
            DetailAction::OpenFull => {
                // Promote the quick detail into the central full view (moves it,
                // keeping any live streams rather than re-loading).
                self.detail = Some(d);
            }
            DetailAction::PopOut => {
                self.popups.push(d);
                self.selected = None;
                self.quick_key = None;
            }
            DetailAction::None => self.quick = Some(d),
        }
    }

    fn detail_panel(&mut self, ctx: &egui::Context) {
        let mut d = self.detail.take().unwrap();
        let context = self.context.clone();
        let mut outcome = DetailAction::None;
        let mut streaming = false;
        egui::CentralPanel::default().show(ctx, |ui| {
            let r = show_detail(
                ui,
                &mut d,
                &context,
                ctx,
                DetailOpts { show_back: true, show_open_full: false, show_popout: true, title_prefix: "" },
            );
            outcome = r.action;
            streaming = r.streaming;
        });
        if streaming {
            ctx.request_repaint_after(std::time::Duration::from_millis(250));
        }
        match outcome {
            DetailAction::Close => {}
            DetailAction::PopOut => self.popups.push(d),
            _ => self.detail = Some(d),
        }
    }

    /// Render all pop-out detail windows (separate OS viewports). Each shows the
    /// same full detail; closing the window drops it.
    fn popup_windows(&mut self, ctx: &egui::Context) {
        if self.popups.is_empty() {
            return;
        }
        let context = self.context.clone();
        let mut kept = Vec::with_capacity(self.popups.len());
        for mut d in std::mem::take(&mut self.popups) {
            let vid = egui::ViewportId::from_hash_of(("detail-popup", d.uid));
            let mut closed = false;
            let mut streaming = false;
            ctx.show_viewport_immediate(
                vid,
                egui::ViewportBuilder::default()
                    .with_title(&d.title)
                    .with_inner_size([900.0, 680.0]),
                |vctx, _class| {
                    if vctx.input(|i| i.viewport().close_requested()) {
                        closed = true;
                    }
                    egui::CentralPanel::default().show(vctx, |ui| {
                        let r = show_detail(
                            ui,
                            &mut d,
                            &context,
                            vctx,
                            DetailOpts { show_back: false, show_open_full: false, show_popout: false, title_prefix: "" },
                        );
                        streaming = r.streaming;
                        if matches!(r.action, DetailAction::Close) {
                            closed = true;
                        }
                    });
                    if streaming {
                        vctx.request_repaint_after(std::time::Duration::from_millis(250));
                    }
                },
            );
            if !closed {
                kept.push(d);
            }
        }
        self.popups = kept;
    }

    /// A bulk-action bar shown above a table when any rows of `ktype` are
    /// checked: Delete / (Rollout restart) / Open-in-windows / Clear. Delete and
    /// restart go through a confirm; open and clear act immediately.
    fn bulk_bar(&mut self, ui: &mut egui::Ui, ctx: &egui::Context, ktype: &str, allow_restart: bool) {
        let items: Vec<(String, String, String)> =
            self.checked.iter().filter(|(k, _, _)| k == ktype).cloned().collect();
        if items.is_empty() {
            return;
        }
        egui::Frame::group(ui.style()).inner_margin(egui::Margin::symmetric(8.0, 4.0)).show(ui, |ui| {
            ui.horizontal_wrapped(|ui| {
                ui.strong(format!("☑ {} selected", items.len()));
                if ui.button(egui::RichText::new("🗑 Delete checked").color(egui::Color32::from_rgb(220, 80, 80))).clicked() {
                    self.bulk = Some(BulkOp { verb: "Delete", items: items.clone() });
                }
                if allow_restart && ui.button("🔁 Rollout restart checked").clicked() {
                    self.bulk = Some(BulkOp { verb: "Rollout restart", items: items.clone() });
                }
                if ui.button("⧉ Open each in a window").clicked() {
                    for (k, n, ns) in &items {
                        self.popups.push(Detail::open(k, n, ns, &self.context, ctx.clone()));
                    }
                }
                if ui.button("Clear").clicked() {
                    self.checked.retain(|(k, _, _)| k != ktype);
                }
            });
        });
        ui.add_space(4.0);
    }

    /// Confirm + run a queued bulk operation over many resources.
    fn bulk_confirm(&mut self, ctx: &egui::Context) {
        let Some(op) = self.bulk.as_ref() else { return };
        let verb = op.verb;
        let n = op.items.len();
        let mut open = true;
        let mut decided: Option<bool> = None;
        egui::Window::new("Confirm bulk action")
            .collapsible(false)
            .resizable(false)
            .anchor(egui::Align2::CENTER_CENTER, [0.0, 0.0])
            .open(&mut open)
            .show(ctx, |ui| {
                ui.label(format!("{verb} {n} resource(s)?"));
                egui::ScrollArea::vertical().max_height(180.0).show(ui, |ui| {
                    for (k, name, ns) in &self.bulk.as_ref().unwrap().items {
                        ui.monospace(format!("{k}/{name}  (ns:{ns})"));
                    }
                });
                ui.add_space(8.0);
                ui.horizontal(|ui| {
                    if ui.button("Confirm").clicked() {
                        decided = Some(true);
                    }
                    if ui.button("Cancel").clicked() {
                        decided = Some(false);
                    }
                });
            });
        let run = matches!(decided, Some(true));
        let cancel = matches!(decided, Some(false)) || !open;
        if run {
            let op = self.bulk.take().unwrap();
            for (ktype, name, ns) in op.items {
                let action = if op.verb == "Rollout restart" {
                    Action::RolloutRestart { ktype, name, ns }
                } else {
                    Action::Delete { ktype, name, ns, force: false }
                };
                self.run_action(action, ctx.clone());
            }
            self.checked.clear();
        } else if cancel {
            self.bulk = None;
        }
    }

    fn confirm_modal(&mut self, ctx: &egui::Context) {
        let Some(action) = self.pending.clone() else { return };
        let mut open = true;
        let mut decided: Option<bool> = None;
        egui::Window::new("Confirm action")
            .collapsible(false)
            .resizable(false)
            .anchor(egui::Align2::CENTER_CENTER, [0.0, 0.0])
            .open(&mut open)
            .show(ctx, |ui| {
                ui.label(action.describe());
                ui.add_space(8.0);
                ui.horizontal(|ui| {
                    if ui.button("Confirm").clicked() {
                        decided = Some(true);
                    }
                    if ui.button("Cancel").clicked() {
                        decided = Some(false);
                    }
                });
            });
        match decided {
            Some(true) => {
                self.pending = None;
                self.run_action(action, ctx.clone());
            }
            Some(false) => self.pending = None,
            None if !open => self.pending = None,
            None => {}
        }
    }

    fn access_window(&mut self, ctx: &egui::Context) {
        if !self.show_access {
            return;
        }
        let mut open = true;
        let mut reload = false;
        egui::Window::new("🔒 My access (kubectl auth can-i --list)")
            .open(&mut open)
            .default_size([640.0, 480.0])
            .show(ctx, |ui| {
                ui.horizontal(|ui| {
                    ui.label("namespace (blank = default + cluster-scoped):");
                    ui.text_edit_singleline(&mut self.access_ns);
                    if ui.button("⟳").clicked() {
                        reload = true;
                    }
                });
                ui.separator();
                egui::ScrollArea::both().show(ui, |ui| match &self.access {
                    Some(Load::Loading) | None => {
                        ui.label("loading…");
                    }
                    Some(Load::Ok(s)) => {
                        ui.add(egui::Label::new(egui::RichText::new(s).monospace()));
                    }
                    Some(Load::Err(e)) => {
                        ui.colored_label(egui::Color32::from_rgb(220, 80, 80), e);
                    }
                });
            });
        if reload {
            self.load_access(ctx.clone());
        }
        self.show_access = open;
    }
}

// ---- tab rendering ---------------------------------------------------------

impl App {
    fn ui_overview(&mut self, ui: &mut egui::Ui) {
        let ov = self.model.overview();
        let amber = egui::Color32::from_rgb(200, 140, 0);
        let red = egui::Color32::from_rgb(220, 80, 80);
        let green = egui::Color32::from_rgb(90, 180, 120);

        egui::ScrollArea::vertical().auto_shrink([false, false]).show(ui, |ui| {
            // Stat strip across the top.
            ui.horizontal_wrapped(|ui| {
                let node_sub = format!("{}/{} ready", ov.nodes_ready, ov.nodes);
                stat_card(ui, "Nodes", ov.nodes, &node_sub, if ov.nodes_flagged > 0 { Some((format!("{} flagged", ov.nodes_flagged), amber)) } else { None });
                let pod_sub = format!("{} running", ov.pods_running);
                stat_card(ui, "Pods", ov.pods, &pod_sub, if ov.pods_unhealthy > 0 { Some((format!("{} unhealthy", ov.pods_unhealthy), red)) } else { None });
                stat_card(ui, "Deployments", ov.deployments, "", None);
                stat_card(ui, "Namespaces", ov.namespaces, "", None);
                stat_card(ui, "Images", ov.images, "distinct", None);
                stat_card(ui, "Containers", ov.containers, "running", None);
            });
            ui.add_space(10.0);

            // Capacity cards side by side.
            ui.horizontal_wrapped(|ui| {
                capacity_card(ui, "CPU", ov.cpu_alloc, ov.cpu_req, ov.cpu_use, &fmt_cpu(ov.cpu_alloc), &fmt_cpu(ov.cpu_req), &fmt_cpu(ov.cpu_use));
                capacity_card(ui, "Memory", ov.mem_alloc, ov.mem_req, ov.mem_use, &fmt_mem(ov.mem_alloc), &fmt_mem(ov.mem_req), &fmt_mem(ov.mem_use));
            });
            ui.add_space(10.0);

            // Two-column body to use the horizontal space.
            ui.columns(2, |cols| {
                // Left column: pod health + node health.
                cols[0].push_id("ov-left", |ui| {
                    card(ui, |ui| {
                        ui.strong("Pod health");
                        ui.add_space(4.0);
                        for (phase, n) in &ov.phases {
                            let color = match phase.as_str() {
                                "Running" | "Succeeded" => green,
                                "Pending" => amber,
                                "Failed" | "Unknown" => red,
                                _ => ui.visuals().text_color(),
                            };
                            ui.horizontal(|ui| {
                                ui.colored_label(color, format!("{n:>4}"));
                                ui.label(phase);
                            });
                        }
                    });
                    ui.add_space(8.0);
                    card(ui, |ui| {
                        ui.strong("Node load (requested %)");
                        ui.add_space(4.0);
                        if self.model.nodes.is_empty() {
                            ui.weak("No nodes (or not permitted).");
                        }
                        for n in &self.model.nodes {
                            let worst = n.cpu_req_pct().max(n.mem_req_pct());
                            let frac = (worst / 100.0).clamp(0.0, 1.0) as f32;
                            let bar_color = if worst > 85.0 { red } else if worst > 70.0 { amber } else { green };
                            ui.horizontal(|ui| {
                                let nm = if n.warning.is_empty() { egui::RichText::new(&n.name) } else { egui::RichText::new(&n.name).color(red) };
                                ui.add_sized([150.0, 16.0], egui::Label::new(nm).truncate());
                                ui.add(egui::ProgressBar::new(frac).fill(bar_color).desired_width(160.0)
                                    .text(format!("cpu {:.0}%  mem {:.0}%", n.cpu_req_pct(), n.mem_req_pct())));
                            });
                        }
                    });
                });

                // Right column: offenders + warnings.
                cols[1].push_id("ov-right", |ui| {
                    offender_card(ui, "Top memory offenders (reserved − used)", &ov.top_mem_offenders, true);
                    ui.add_space(8.0);
                    offender_card(ui, "Top CPU offenders (reserved − used)", &ov.top_cpu_offenders, false);
                    ui.add_space(8.0);
                    card(ui, |ui| {
                        ui.strong(format!("⚠ Warnings ({})", ov.warnings.len()));
                        ui.add_space(4.0);
                        if ov.warnings.is_empty() {
                            ui.colored_label(green, "✔ No flagged nodes or pods.");
                        }
                        egui::ScrollArea::vertical().max_height(220.0).auto_shrink([false, false]).id_source("warn").show(ui, |ui| {
                            for (res, why) in &ov.warnings {
                                ui.horizontal_wrapped(|ui| {
                                    ui.colored_label(red, "•");
                                    ui.monospace(res);
                                    ui.weak("—");
                                    ui.label(why);
                                });
                            }
                        });
                    });
                });
            });

            if !self.errors.is_empty() {
                ui.add_space(10.0);
                card(ui, |ui| {
                    ui.colored_label(amber, "⚠ Some sections were denied (RBAC/permissions):");
                    for k in self.errors.keys() {
                        ui.label(format!("• {k}"));
                    }
                });
            }
        });
    }

    fn ui_nodes(&mut self, ui: &mut egui::Ui, ctx: &egui::Context) {
        let mut refresh = false;
        let mut want_export: Option<export::Format> = None;
        ui.horizontal_wrapped(|ui| {
            refresh = refresh_button(ui, self.refreshing);
            ui.label("filter");
            ui.text_edit_singleline(&mut self.filter);
            ui.separator();
            // View switcher (Health / Compute / Networking / Info).
            ui.label("View:");
            ui.selectable_value(&mut self.node_view, NodeView::Health, "Health");
            ui.selectable_value(&mut self.node_view, NodeView::Compute, "Compute");
            ui.selectable_value(&mut self.node_view, NodeView::Networking, "Networking");
            ui.selectable_value(&mut self.node_view, NodeView::Info, "Info");
            ui.separator();
            let has = self.sel_is("nodes");
            if ui.add_enabled(has, egui::Button::new("Cordon")).clicked() {
                if let Some(s) = &self.selected {
                    self.pending = Some(Action::Cordon(s.name.clone()));
                }
            }
            if ui.add_enabled(has, egui::Button::new("Uncordon")).clicked() {
                if let Some(s) = &self.selected {
                    self.pending = Some(Action::Uncordon(s.name.clone()));
                }
            }
            want_export = export_buttons(ui);
        });
        if refresh {
            self.start_refresh(ctx.clone());
        }
        let f = self.filter.to_lowercase();
        let rows: Vec<_> = self
            .model
            .nodes
            .iter()
            .filter(|n| f.is_empty() || n.name.to_lowercase().contains(&f))
            .cloned()
            .collect();
        let mut open: Option<(String, String, String)> = None;
        let mut sel: Option<Selected> = None;

        // Per-view column headers.
        let headers: &[&str] = match self.node_view {
            NodeView::Health => &["", "node", "ready", "schedulable", "pods", "taints", "⚠ why"],
            NodeView::Compute => &["", "node", "cpu req%", "cpu use%", "mem req%", "mem use%", "cpu alloc", "mem alloc", "⚠ why"],
            NodeView::Networking => &["", "node", "ip used", "ip alloc", "ip left", "ip used%", "⚠ why"],
            NodeView::Info => &["", "node", "k8s version", "os", "runtime", "arch", "instance", "zone", "age"],
        };
        let view = self.node_view;
        table(ui, headers, rows.len(), |mut body| {
            for n in &rows {
                let red = !n.warning.is_empty();
                let is_sel = self.sel_name("nodes") == Some(&n.name);
                body.row(20.0, |mut row| {
                    row.set_selected(is_sel);
                    if open_cell(&mut row) {
                        open = Some(("node".into(), n.name.clone(), String::new()));
                    }
                    cell(&mut row, &n.name, red);
                    match view {
                        NodeView::Health => {
                            cell(&mut row, if n.ready { "✔ Ready" } else { "✘ NotReady" }, red);
                            cell(&mut row, if n.schedulable { "yes" } else { "cordoned" }, !n.schedulable);
                            cell(&mut row, &n.pods_total.to_string(), red);
                            cell(&mut row, &n.taints.join(", "), red);
                            cell(&mut row, &n.warning, red);
                        }
                        NodeView::Compute => {
                            cell(&mut row, &format!("{:.0}%", n.cpu_req_pct()), red);
                            cell(&mut row, &format!("{:.0}%", n.cpu_use_pct()), red);
                            cell(&mut row, &format!("{:.0}%", n.mem_req_pct()), red);
                            cell(&mut row, &format!("{:.0}%", n.mem_use_pct()), red);
                            cell(&mut row, &fmt_cpu(n.cpu_alloc_milli), red);
                            cell(&mut row, &fmt_mem(n.mem_alloc_bytes), red);
                            cell(&mut row, &n.warning, red);
                        }
                        NodeView::Networking => {
                            cell(&mut row, &n.ip_used.to_string(), red);
                            cell(&mut row, &n.pods_alloc.to_string(), red);
                            cell(&mut row, &n.ip_left().to_string(), red);
                            cell(&mut row, &format!("{:.0}%", n.ip_used_pct()), red);
                            cell(&mut row, &n.warning, red);
                        }
                        NodeView::Info => {
                            cell(&mut row, &n.kubelet_version, false);
                            cell(&mut row, &n.os_image, false);
                            cell(&mut row, &n.container_runtime, false);
                            cell(&mut row, &n.architecture, false);
                            cell(&mut row, &n.instance_type, false);
                            cell(&mut row, &n.zone, false);
                            cell(&mut row, &n.age, false);
                        }
                    }
                    if row.response().clicked() {
                        sel = Some(Selected { ktype: "nodes".into(), name: n.name.clone(), namespace: String::new() });
                    }
                });
            }
        });
        if let Some(fmt) = want_export {
            // Export carries ALL node fields regardless of the active view.
            let hdrs = ["node", "ready", "schedulable", "pods", "cpu req%", "cpu use%", "mem req%", "mem use%",
                "ip used", "ip alloc", "ip left", "k8s version", "os", "runtime", "arch", "instance", "zone", "age", "taints", "why"];
            let export_rows: Vec<Vec<String>> = rows.iter().map(|n| vec![
                n.name.clone(), n.ready.to_string(), n.schedulable.to_string(), n.pods_total.to_string(),
                format!("{:.0}", n.cpu_req_pct()), format!("{:.0}", n.cpu_use_pct()),
                format!("{:.0}", n.mem_req_pct()), format!("{:.0}", n.mem_use_pct()),
                n.ip_used.to_string(), n.pods_alloc.to_string(), n.ip_left().to_string(),
                n.kubelet_version.clone(), n.os_image.clone(), n.container_runtime.clone(), n.architecture.clone(),
                n.instance_type.clone(), n.zone.clone(), n.age.clone(), n.taints.join("; "), n.warning.clone(),
            ]).collect();
            self.export_table(&hdrs, export_rows, "nodes", fmt);
        }
        if let Some(s) = sel {
            self.select_row(s, ctx);
        }
        if let Some((k, n, ns)) = open {
            self.open_detail(&k, &n, &ns, ctx);
        }
    }

    fn ui_pods(&mut self, ui: &mut egui::Ui, ctx: &egui::Context, by_ns: bool) {
        let mut fns = (String::new(), String::new());
        let mut refresh = false;
        let mut want_export: Option<export::Format> = None;
        ui.horizontal(|ui| {
            refresh = refresh_button(ui, self.refreshing);
            if by_ns {
                ui.label("namespace");
                egui::ComboBox::from_id_source("ns")
                    .selected_text(if self.ns_selected.is_empty() { "(pick)".into() } else { self.ns_selected.clone() })
                    .show_ui(ui, |ui| {
                        for ns in &self.namespaces.clone() {
                            ui.selectable_value(&mut self.ns_selected, ns.clone(), ns);
                        }
                    });
            } else {
                fns = self.filter_controls(ui);
            }
            ui.separator();
            let has = self.sel_is("pods");
            if ui.add_enabled(has, egui::Button::new("Delete")).clicked() {
                if let Some(s) = &self.selected {
                    self.pending = Some(Action::Delete { ktype: "pod".into(), name: s.name.clone(), ns: s.namespace.clone(), force: false });
                }
            }
            if ui.add_enabled(has, egui::Button::new("Force delete")).clicked() {
                if let Some(s) = &self.selected {
                    self.pending = Some(Action::Delete { ktype: "pod".into(), name: s.name.clone(), ns: s.namespace.clone(), force: true });
                }
            }
            want_export = export_buttons(ui);
        });
        let (f, nsf_main) = fns;
        let nsf_byns = self.ns_selected.clone();
        let rows: Vec<_> = self
            .model
            .pods
            .iter()
            .filter(|p| {
                if by_ns {
                    !nsf_byns.is_empty() && p.namespace == nsf_byns
                } else {
                    (nsf_main.is_empty() || p.namespace == nsf_main)
                        && (f.is_empty() || p.name.to_lowercase().contains(&f) || p.namespace.to_lowercase().contains(&f))
                }
            })
            .cloned()
            .collect();
        if by_ns && nsf_byns.is_empty() {
            ui.add_space(6.0);
            ui.weak("Pick a namespace above to list its pods. (Refresh the cluster first if the dropdown is empty.)");
        }
        self.bulk_bar(ui, ctx, "pod", false);
        let mut open: Option<(String, String, String)> = None;
        let mut sel: Option<Selected> = None;
        table(ui, &["☑", "", "namespace", "pod", "node", "phase", "cpu use/req", "mem use/req", "⚠ why"], rows.len(), |mut body| {
            for p in &rows {
                let red = !p.warning.is_empty();
                let is_sel = self.sel_name("pods") == Some(&p.name);
                let key = ("pod".to_string(), p.name.clone(), p.namespace.clone());
                body.row(20.0, |mut row| {
                    row.set_selected(is_sel);
                    check_cell(&mut row, &mut self.checked, &key);
                    if open_cell(&mut row) {
                        open = Some(("pod".into(), p.name.clone(), p.namespace.clone()));
                    }
                    cell(&mut row, &p.namespace, red);
                    cell(&mut row, &p.name, red);
                    cell(&mut row, &p.node, red);
                    cell(&mut row, &p.phase, red);
                    cell(&mut row, &format!("{} / {}", fmt_cpu(p.cpu_use_milli), fmt_cpu(p.cpu_req_milli)), red);
                    cell(&mut row, &format!("{} / {}", fmt_mem(p.mem_use_bytes), fmt_mem(p.mem_req_bytes)), red);
                    cell(&mut row, &p.warning, red);
                    if row.response().clicked() {
                        sel = Some(Selected { ktype: "pods".into(), name: p.name.clone(), namespace: p.namespace.clone() });
                    }
                });
            }
        });
        if let Some(fmt) = want_export {
            let hdrs = ["namespace", "pod", "node", "phase", "cpu use", "cpu req", "mem use", "mem req", "why"];
            let export_rows: Vec<Vec<String>> = rows.iter().map(|p| vec![
                p.namespace.clone(), p.name.clone(), p.node.clone(), p.phase.clone(),
                fmt_cpu(p.cpu_use_milli), fmt_cpu(p.cpu_req_milli),
                fmt_mem(p.mem_use_bytes), fmt_mem(p.mem_req_bytes), p.warning.clone(),
            ]).collect();
            self.export_table(&hdrs, export_rows, "pods", fmt);
        }
        if let Some(s) = sel {
            self.select_row(s, ctx);
        }
        if let Some((k, n, ns)) = open {
            self.open_detail(&k, &n, &ns, ctx);
        }
        if refresh {
            self.start_refresh(ctx.clone());
        }
    }

    fn ui_deployments(&mut self, ui: &mut egui::Ui, ctx: &egui::Context) {
        let mut fns = (String::new(), String::new());
        let mut refresh = false;
        let mut want_export: Option<export::Format> = None;
        ui.horizontal(|ui| {
            refresh = refresh_button(ui, self.refreshing);
            fns = self.filter_controls(ui);
            ui.separator();
            let has = self.sel_is("deployments");
            if ui.add_enabled(has, egui::Button::new("Rollout restart")).clicked() {
                if let Some(s) = &self.selected {
                    self.pending = Some(Action::RolloutRestart { ktype: "deployment".into(), name: s.name.clone(), ns: s.namespace.clone() });
                }
            }
            if ui.add_enabled(has, egui::Button::new("Delete")).clicked() {
                if let Some(s) = &self.selected {
                    self.pending = Some(Action::Delete { ktype: "deployment".into(), name: s.name.clone(), ns: s.namespace.clone(), force: false });
                }
            }
            want_export = export_buttons(ui);
        });
        let (f, nsf) = fns;
        let rows: Vec<_> = self
            .model
            .deployments
            .iter()
            .filter(|d| (nsf.is_empty() || d.namespace == nsf)
                && (f.is_empty() || d.name.to_lowercase().contains(&f) || d.namespace.to_lowercase().contains(&f)))
            .cloned()
            .collect();
        self.bulk_bar(ui, ctx, "deployment", true);
        let mut open: Option<(String, String, String)> = None;
        let mut sel: Option<Selected> = None;
        table(ui, &["☑", "", "namespace", "deployment", "replicas", "cpu req (×N)", "mem req (×N)", "missing"], rows.len(), |mut body| {
            for d in &rows {
                let n = d.replicas.max(0) as f64;
                let is_sel = self.sel_name("deployments") == Some(&d.name);
                let (summary, detail) = missing_summary(&d.missing);
                let key = ("deployment".to_string(), d.name.clone(), d.namespace.clone());
                body.row(20.0, |mut row| {
                    row.set_selected(is_sel);
                    check_cell(&mut row, &mut self.checked, &key);
                    if open_cell(&mut row) {
                        open = Some(("deployment".into(), d.name.clone(), d.namespace.clone()));
                    }
                    cell(&mut row, &d.namespace, false);
                    cell(&mut row, &d.name, false);
                    cell(&mut row, &d.replicas.to_string(), false);
                    cell(&mut row, &fmt_cpu(d.cpu_req_milli * n), false);
                    cell(&mut row, &fmt_mem(d.mem_req_bytes * n), false);
                    // Compact summary (e.g. "no limits") with the full per-container
                    // list on hover, instead of a wall of container:field tokens.
                    row.col(|ui| {
                        let amber = egui::Color32::from_rgb(200, 140, 0);
                        let resp = if summary.is_empty() {
                            ui.weak("—")
                        } else {
                            ui.colored_label(amber, &summary)
                        };
                        if !detail.is_empty() {
                            resp.on_hover_text(&detail);
                        }
                    });
                    if row.response().clicked() {
                        sel = Some(Selected { ktype: "deployments".into(), name: d.name.clone(), namespace: d.namespace.clone() });
                    }
                });
            }
        });
        if let Some(fmt) = want_export {
            let hdrs = ["namespace", "deployment", "replicas", "cpu req/pod", "mem req/pod", "cpu req total", "mem req total", "missing"];
            let export_rows: Vec<Vec<String>> = rows.iter().map(|d| {
                let n = d.replicas.max(0) as f64;
                vec![
                    d.namespace.clone(), d.name.clone(), d.replicas.to_string(),
                    fmt_cpu(d.cpu_req_milli), fmt_mem(d.mem_req_bytes),
                    fmt_cpu(d.cpu_req_milli * n), fmt_mem(d.mem_req_bytes * n),
                    d.missing.join(" "),
                ]
            }).collect();
            self.export_table(&hdrs, export_rows, "deployments", fmt);
        }
        if let Some(s) = sel {
            self.select_row(s, ctx);
        }
        if let Some((k, n, ns)) = open {
            self.open_detail(&k, &n, &ns, ctx);
        }
        if refresh {
            self.start_refresh(ctx.clone());
        }
    }

    fn ui_images(&mut self, ui: &mut egui::Ui, ctx: &egui::Context) {
        let mut fns = (String::new(), String::new());
        let mut refresh = false;
        let mut want_export: Option<export::Format> = None;
        ui.horizontal(|ui| {
            refresh = refresh_button(ui, self.refreshing);
            fns = self.filter_controls(ui);
            want_export = export_buttons(ui);
        });
        if refresh {
            self.start_refresh(ctx.clone());
        }
        let (f, nsf) = fns;
        let rows: Vec<_> = self
            .model
            .images
            .iter()
            .filter(|i| {
                (nsf.is_empty() || i.namespace == nsf)
                    && (f.is_empty()
                        || i.image.to_lowercase().contains(&f)
                        || i.container.to_lowercase().contains(&f)
                        || i.pod.to_lowercase().contains(&f)
                        || i.namespace.to_lowercase().contains(&f))
            })
            .cloned()
            .collect();
        table(ui, &["image", "digest", "type", "container", "namespace", "pod"], rows.len(), |mut body| {
            for i in &rows {
                body.row(18.0, |mut row| {
                    cell(&mut row, &i.image, false);
                    let short = i.digest.strip_prefix("sha256:").map(|h| &h[..h.len().min(12)]).unwrap_or(&i.digest);
                    cell(&mut row, short, false);
                    cell(&mut row, &i.kind, false);
                    cell(&mut row, &i.container, false);
                    cell(&mut row, &i.namespace, false);
                    cell(&mut row, &i.pod, false);
                });
            }
        });
        if let Some(fmt) = want_export {
            let hdrs = ["image", "digest", "type", "container", "namespace", "pod"];
            let export_rows: Vec<Vec<String>> = rows.iter().map(|i| vec![
                i.image.clone(), i.digest.clone(), i.kind.clone(), i.container.clone(), i.namespace.clone(), i.pod.clone(),
            ]).collect();
            self.export_table(&hdrs, export_rows, "images", fmt);
        }
    }

    fn ui_browse(&mut self, ui: &mut egui::Ui, ctx: &egui::Context) {
        let Some(b) = self.browse.as_ref() else {
            ui.label("Pick a resource kind from the sidebar.");
            return;
        };
        let ktype = b.ktype.clone();
        let title = b.title.clone();
        let extra_header = b.extra_header;

        let mut refresh = false;
        let mut fns = (String::new(), String::new());
        ui.horizontal(|ui| {
            ui.heading(&title);
            ui.label(egui::RichText::new(&ktype).monospace().weak());
            if ui.button("⟳ Refresh").clicked() {
                refresh = true;
            }
            ui.separator();
            fns = self.filter_controls(ui);
        });
        ui.separator();

        let (f, nsf) = fns;
        let mut open: Option<(String, String, String)> = None;
        let mut sel: Option<Selected> = None;

        match &self.browse.as_ref().unwrap().data {
            BrowseData::Loading => {
                ui.horizontal(|ui| {
                    ui.spinner();
                    ui.label("loading…");
                });
            }
            BrowseData::Err(e) => {
                let msg = if kubectl::is_access_error(e) {
                    format!("🔒 You don't have access to list {ktype}.\n\n{e}")
                } else {
                    e.clone()
                };
                ui.colored_label(egui::Color32::from_rgb(220, 80, 80), msg);
            }
            BrowseData::Ok(rows) => {
                let rows: Vec<GenericRow> = rows
                    .iter()
                    .filter(|r| {
                        (nsf.is_empty() || r.namespace == nsf)
                            && (f.is_empty()
                                || r.name.to_lowercase().contains(&f)
                                || r.namespace.to_lowercase().contains(&f)
                                || r.extra.to_lowercase().contains(&f))
                    })
                    .cloned()
                    .collect();
                ui.label(egui::RichText::new(format!("{} item(s)", rows.len())).weak());
                table(ui, &["", "namespace", "name", "created", extra_header], rows.len(), |mut body| {
                    for r in &rows {
                        let is_sel = self.sel_name(&ktype) == Some(&r.name);
                        body.row(20.0, |mut row| {
                            row.set_selected(is_sel);
                            if open_cell(&mut row) {
                                open = Some((ktype.clone(), r.name.clone(), r.namespace.clone()));
                            }
                            cell(&mut row, &r.namespace, false);
                            cell(&mut row, &r.name, false);
                            cell(&mut row, &r.created, false);
                            cell(&mut row, &r.extra, false);
                            if row.response().clicked() {
                                sel = Some(Selected {
                                    ktype: ktype.clone(),
                                    name: r.name.clone(),
                                    namespace: r.namespace.clone(),
                                });
                            }
                        });
                    }
                });
            }
        }

        if refresh {
            self.start_browse(&ktype, &title, ctx);
        }
        if let Some(s) = sel {
            self.select_row(s, ctx);
        }
        if let Some((k, n, ns)) = open {
            self.open_detail(&k, &n, &ns, ctx);
        }
    }

    /// Shared filter bar: a free-text box plus a namespace dropdown (All + every
    /// namespace), mirroring the Python app's per-tab filters. Returns the
    /// current (lowercased text, namespace) to filter rows by.
    fn filter_controls(&mut self, ui: &mut egui::Ui) -> (String, String) {
        ui.label("filter");
        ui.text_edit_singleline(&mut self.filter);
        ui.separator();
        ui.label("namespace");
        egui::ComboBox::from_id_source("nsfilter")
            .selected_text(if self.ns_filter.is_empty() { "All".to_string() } else { self.ns_filter.clone() })
            .show_ui(ui, |ui| {
                ui.selectable_value(&mut self.ns_filter, String::new(), "All");
                for ns in &self.namespaces.clone() {
                    ui.selectable_value(&mut self.ns_filter, ns.clone(), ns);
                }
            });
        if !self.filter.is_empty() || !self.ns_filter.is_empty() {
            if ui.small_button("✖ clear").clicked() {
                self.filter.clear();
                self.ns_filter.clear();
            }
        }
        (self.filter.to_lowercase(), self.ns_filter.clone())
    }

    fn ui_argo(&mut self, ui: &mut egui::Ui, ctx: &egui::Context) {
        // Lazy-load the application list the first time the tab is shown.
        if matches!(self.argo_apps, ArgoLoad::Idle) {
            self.load_argo_apps(ctx);
        }

        let mut refresh_apps = false;
        let mut refresh_tree = false;
        let mut pick: Option<argo::ArgoApp> = None;
        let mut open: Option<(String, String, String)> = None;
        let mut node_sel: Option<ArgoNodeSel> = None;
        let selected_key = self.argo_sel.as_ref().map(|s| (s.ktype.clone(), s.name.clone(), s.namespace.clone()));

        // Header: title + an Application picker (dropdown) + refreshers. The
        // dropdown is the clear "show me this app's tree" control.
        ui.horizontal_wrapped(|ui| {
            ui.heading("Argo CD");
            ui.label(egui::RichText::new("snapshot — read-only kubectl, no Argo API").small().weak());
            if ui.button("⟳ Refresh apps").clicked() {
                refresh_apps = true;
            }
            ui.separator();
            ui.label("Application:");
            match &self.argo_apps {
                ArgoLoad::Idle | ArgoLoad::Loading => {
                    ui.spinner();
                    ui.label("loading…");
                }
                ArgoLoad::Err(e) => {
                    let msg = if kubectl::is_access_error(e) {
                        "🔒 no access to list Argo Applications".to_string()
                    } else {
                        "Argo CD not found / unreachable".to_string()
                    };
                    ui.colored_label(egui::Color32::from_rgb(200, 140, 0), msg).on_hover_text(e);
                }
                ArgoLoad::Ok(apps) => {
                    let current = self.argo_selected.clone().unwrap_or_else(|| "(pick an application)".into());
                    egui::ComboBox::from_id_source("argo-app")
                        .selected_text(current)
                        .width(320.0)
                        .show_ui(ui, |ui| {
                            for app in apps {
                                let key = format!("{}/{}", app.namespace, app.name);
                                let selected = self.argo_selected.as_deref() == Some(key.as_str());
                                let (sr, sg, sb) = argo::status_color(&app.sync);
                                let label = egui::RichText::new(format!("{key}   [{}/{}]", app.sync, app.health))
                                    .color(egui::Color32::from_rgb(sr, sg, sb));
                                if ui.selectable_label(selected, label).clicked() {
                                    pick = Some(app.clone());
                                }
                            }
                        });
                    ui.label(egui::RichText::new(format!("{} app(s)", apps.len())).weak());
                    if self.argo_selected.is_some() && ui.button("⟳ Refresh tree").clicked() {
                        refresh_tree = true;
                    }
                }
            }
            // View toggle: the Argo-style graphical Map, or an indented List.
            ui.separator();
            ui.label("View:");
            ui.selectable_value(&mut self.argo_map, true, "🕸 Map");
            ui.selectable_value(&mut self.argo_map, false, "☰ List");
            if self.argo_map && ui.button("⟲ Reset view").clicked() {
                self.argo_pan = egui::Vec2::ZERO;
                self.argo_zoom = 1.0;
            }
        });
        ui.separator();

        // Action bar for the selected tree node (map or list). Single-click a
        // node to select it; these act on that node, each behind a confirm.
        if let Some(s) = self.argo_sel.clone() {
            let (cr, cg, cb) = argo::status_color(&s.status);
            egui::Frame::group(ui.style()).inner_margin(egui::Margin::symmetric(8.0, 5.0)).show(ui, |ui| {
                ui.horizontal_wrapped(|ui| {
                    ui.strong(&s.kind);
                    ui.monospace(&s.name);
                    if !s.namespace.is_empty() {
                        ui.weak(format!("ns:{}", s.namespace));
                    }
                    if !s.status.is_empty() {
                        ui.colored_label(egui::Color32::from_rgb(cr, cg, cb), &s.status);
                    }
                    ui.separator();
                    if ui.button("⧉ Open detail").clicked() {
                        open = Some((s.ktype.clone(), s.name.clone(), s.namespace.clone()));
                    }
                    if matches!(s.kind.as_str(), "Deployment" | "StatefulSet" | "DaemonSet") {
                        if ui.button("🔁 Rollout restart").clicked() {
                            self.pending = Some(Action::RolloutRestart { ktype: s.ktype.clone(), name: s.name.clone(), ns: s.namespace.clone() });
                        }
                    }
                    if ui.button(egui::RichText::new("🗑 Delete").color(egui::Color32::from_rgb(220, 80, 80))).clicked() {
                        self.pending = Some(Action::Delete { ktype: s.ktype.clone(), name: s.name.clone(), ns: s.namespace.clone(), force: false });
                    }
                    ui.with_layout(egui::Layout::right_to_left(egui::Align::Center), |ui| {
                        if ui.small_button("✖").on_hover_text("Clear selection").clicked() {
                            self.argo_sel = None;
                        }
                    });
                });
            });
            ui.add_space(4.0);
        }

        // Body: the selected app's resource tree, full width.
        if self.argo_selected.is_none() {
            ui.add_space(8.0);
            ui.weak("Pick an application from the dropdown above to see the tree of resources it deploys.");
        } else if self.argo_tree_loading {
            ui.horizontal(|ui| {
                ui.spinner();
                ui.label("building resource tree…");
            });
        } else if let Some(tree) = self.argo_tree.clone() {
            if tree.is_empty() {
                ui.weak("This application manages no resources (or they couldn't be read).");
            } else if self.argo_map {
                let mut pan = self.argo_pan;
                let mut zoom = self.argo_zoom;
                render_argo_map(ui, &tree, &mut pan, &mut zoom, selected_key.as_ref(), &mut node_sel);
                self.argo_pan = pan;
                self.argo_zoom = zoom;
            } else {
                egui::ScrollArea::both().auto_shrink([false, false]).show(ui, |ui| {
                    for node in &tree {
                        argo_tree_node(ui, node, 0, selected_key.as_ref(), &mut node_sel);
                    }
                });
            }
        }

        if let Some(s) = node_sel {
            self.argo_sel = Some(s);
        }
        if refresh_apps {
            self.load_argo_apps(ctx);
        }
        if let Some(app) = pick {
            self.argo_sel = None;
            self.load_argo_tree(app, ctx);
        }
        if refresh_tree {
            if let (Some(key), ArgoLoad::Ok(apps)) = (self.argo_selected.clone(), &self.argo_apps) {
                if let Some(app) = apps.iter().find(|a| format!("{}/{}", a.namespace, a.name) == key).cloned() {
                    self.load_argo_tree(app, ctx);
                }
            }
        }
        if let Some((k, n, ns)) = open {
            self.open_detail(&k, &n, &ns, ctx);
        }
    }

    // Selection helpers.
    fn sel_is(&self, ktype: &str) -> bool {
        self.selected.as_ref().map(|s| s.ktype == ktype).unwrap_or(false)
    }
    fn sel_name(&self, ktype: &str) -> Option<&String> {
        self.selected.as_ref().filter(|s| s.ktype == ktype).map(|s| &s.name)
    }
}

/// Hex dump of bytes (space-separated), for showing non-text base64 output.
fn to_hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect::<Vec<_>>().join(" ")
}

/// Parse pasted credential lines into (KEY, VALUE) pairs, accepting the shells'
/// common assignment forms: `export K=V`, `set K=V`, `$env:K="V"`, bare `K=V`.
/// Surrounding single/double quotes on the value are stripped; blank/`#` lines
/// skipped.
fn parse_env_lines(text: &str) -> Vec<(String, String)> {
    let mut out = Vec::new();
    for raw in text.lines() {
        let mut line = raw.trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        for pfx in ["export ", "set ", "$env:"] {
            if let Some(rest) = line.strip_prefix(pfx) {
                line = rest.trim_start();
                break;
            }
        }
        let Some((k, v)) = line.split_once('=') else { continue };
        let key = k.trim().to_string();
        if key.is_empty() {
            continue;
        }
        let mut val = v.trim().to_string();
        if val.len() >= 2
            && ((val.starts_with('"') && val.ends_with('"')) || (val.starts_with('\'') && val.ends_with('\'')))
        {
            val = val[1..val.len() - 1].to_string();
        }
        out.push((key, val));
    }
    out
}

// ---- generic browser parsing -----------------------------------------------

/// Column header for the kind-specific "extra" column in the browser.
fn browse_extra_header(ktype: &str) -> &'static str {
    match ktype {
        "secrets" => "type / keys",
        "configmaps" => "keys",
        "services" => "type / clusterIP",
        "persistentvolumeclaims" => "status / capacity",
        "persistentvolumes" => "status / claim",
        k if k.starts_with("volumeattachments") => "node / attached",
        k if k.starts_with("ingresses") => "hosts",
        k if k.starts_with("jobs") => "completions",
        k if k.starts_with("cronjobs") => "schedule",
        k if k.starts_with("statefulsets") || k.starts_with("daemonsets") => "ready",
        _ => "info",
    }
}

/// Parse `kubectl get <kind> -A -o json` items into generic rows, with a small
/// kind-specific hint in `extra` (matching what the official dashboard shows).
fn parse_generic_rows(ktype: &str, v: &serde_json::Value) -> Vec<GenericRow> {
    let items = v["items"].as_array().cloned().unwrap_or_default();
    let mut out = Vec::with_capacity(items.len());
    for it in &items {
        let meta = &it["metadata"];
        let namespace = meta["namespace"].as_str().unwrap_or("").to_string();
        let name = meta["name"].as_str().unwrap_or("").to_string();
        let created = meta["creationTimestamp"].as_str().unwrap_or("").chars().take(10).collect();
        out.push(GenericRow { namespace, name, created, extra: browse_extra(ktype, it) });
    }
    out.sort_by(|a, b| (a.namespace.clone(), a.name.clone()).cmp(&(b.namespace.clone(), b.name.clone())));
    out
}

fn browse_extra(ktype: &str, it: &serde_json::Value) -> String {
    let count_keys = |field: &str| it[field].as_object().map(|m| m.len()).unwrap_or(0);
    match ktype {
        "secrets" => {
            let t = it["type"].as_str().unwrap_or("");
            format!("{t}  ({} keys)", count_keys("data"))
        }
        "configmaps" => format!("{} keys", count_keys("data")),
        "services" => {
            let t = it["spec"]["type"].as_str().unwrap_or("");
            let ip = it["spec"]["clusterIP"].as_str().unwrap_or("");
            format!("{t}  {ip}")
        }
        "persistentvolumeclaims" => {
            let s = it["status"]["phase"].as_str().unwrap_or("");
            let cap = it["status"]["capacity"]["storage"].as_str().unwrap_or("");
            format!("{s}  {cap}")
        }
        "persistentvolumes" => {
            let s = it["status"]["phase"].as_str().unwrap_or("");
            let claim = it["spec"]["claimRef"]["name"].as_str().unwrap_or("");
            format!("{s}  {claim}")
        }
        k if k.starts_with("volumeattachments") => {
            let node = it["spec"]["nodeName"].as_str().unwrap_or("");
            let attached = it["status"]["attached"].as_bool().unwrap_or(false);
            let err = it["status"]["attachError"]["message"].as_str().unwrap_or("");
            if err.is_empty() {
                format!("{node}  attached={attached}")
            } else {
                format!("{node}  attachError: {err}")
            }
        }
        k if k.starts_with("ingresses") => it["spec"]["rules"]
            .as_array()
            .map(|r| {
                r.iter()
                    .filter_map(|x| x["host"].as_str())
                    .collect::<Vec<_>>()
                    .join(", ")
            })
            .unwrap_or_default(),
        k if k.starts_with("jobs") => {
            let s = it["status"]["succeeded"].as_i64().unwrap_or(0);
            let want = it["spec"]["completions"].as_i64().unwrap_or(1);
            format!("{s}/{want}")
        }
        k if k.starts_with("cronjobs") => it["spec"]["schedule"].as_str().unwrap_or("").to_string(),
        k if k.starts_with("statefulsets") || k.starts_with("daemonsets") => {
            let ready = it["status"]["readyReplicas"]
                .as_i64()
                .or_else(|| it["status"]["numberReady"].as_i64())
                .unwrap_or(0);
            format!("{ready} ready")
        }
        _ => String::new(),
    }
}

// ---- overview cards --------------------------------------------------------

/// A bordered, padded container (the "card" look the original's LabelFrames give).
fn card(ui: &mut egui::Ui, add: impl FnOnce(&mut egui::Ui)) {
    egui::Frame::group(ui.style())
        .inner_margin(egui::Margin::same(10.0))
        .rounding(egui::Rounding::same(6.0))
        .show(ui, add);
}

/// A headline-number stat card with an optional sub-line and a colored badge
/// (e.g. "3 unhealthy" in red).
fn stat_card(ui: &mut egui::Ui, label: &str, value: usize, sub: &str, badge: Option<(String, egui::Color32)>) {
    egui::Frame::group(ui.style())
        .inner_margin(egui::Margin::symmetric(16.0, 10.0))
        .rounding(egui::Rounding::same(6.0))
        .show(ui, |ui| {
            ui.vertical(|ui| {
                ui.set_min_width(96.0);
                ui.label(egui::RichText::new(value.to_string()).heading().strong());
                ui.label(egui::RichText::new(label).weak());
                if !sub.is_empty() {
                    ui.label(egui::RichText::new(sub).small().weak());
                }
                if let Some((text, color)) = badge {
                    ui.colored_label(color, egui::RichText::new(text).small());
                }
            });
        });
}

/// A card listing the top waste offenders (reserved − used) with a label.
fn offender_card(ui: &mut egui::Ui, title: &str, rows: &[(String, f64)], mem: bool) {
    card(ui, |ui| {
        ui.strong(title);
        ui.add_space(4.0);
        if rows.is_empty() {
            ui.weak("No offenders (or no metrics-server). Refresh to populate.");
        }
        for (name, waste) in rows {
            ui.horizontal(|ui| {
                let w = if mem { fmt_mem(*waste) } else { fmt_cpu(*waste) };
                ui.monospace(format!("{w:>9}"));
                ui.add(egui::Label::new(name).truncate());
            });
        }
    });
}

/// A capacity card: two utilization bars (requested & used, each as a fraction
/// of allocatable) with the raw numbers — the core "reserved ≫ used" story.
#[allow(clippy::too_many_arguments)]
fn capacity_card(
    ui: &mut egui::Ui,
    title: &str,
    alloc: f64,
    req: f64,
    used: f64,
    alloc_s: &str,
    req_s: &str,
    used_s: &str,
) {
    let frac = |v: f64| if alloc > 0.0 { (v / alloc).clamp(0.0, 1.0) as f32 } else { 0.0 };
    egui::Frame::group(ui.style())
        .inner_margin(egui::Margin::same(10.0))
        .rounding(egui::Rounding::same(6.0))
        .show(ui, |ui| {
            ui.set_width(360.0);
            ui.strong(title);
            ui.add_space(4.0);
            ui.label(format!("requested  {req_s} / {alloc_s}"));
            ui.add(
                egui::ProgressBar::new(frac(req))
                    .fill(egui::Color32::from_rgb(90, 130, 200))
                    .text(format!("{:.0}%", frac(req) * 100.0)),
            );
            ui.add_space(4.0);
            ui.label(format!("used  {used_s} / {alloc_s}"));
            ui.add(
                egui::ProgressBar::new(frac(used))
                    .fill(egui::Color32::from_rgb(90, 180, 120))
                    .text(format!("{:.0}%", frac(used) * 100.0)),
            );
        });
}

// ---- small table helpers ---------------------------------------------------

fn table(ui: &mut egui::Ui, headers: &[&str], _rows: usize, body_fn: impl FnOnce(egui_extras::TableBody)) {
    let last = headers.len().saturating_sub(1);
    let mut builder = TableBuilder::new(ui)
        .striped(true)
        .cell_layout(egui::Layout::left_to_right(egui::Align::Center))
        .sense(egui::Sense::click()) // whole-row click selects
        .auto_shrink([false, false]); // fill available width AND height
    for (i, h) in headers.iter().enumerate() {
        builder = if h.is_empty() || *h == "☑" {
            // Leading checkbox / ⧉ open-button: fixed narrow columns.
            builder.column(Column::exact(if *h == "☑" { 34.0 } else { 30.0 }))
        } else if i == last {
            // Last column takes the remaining width so the table reaches the edge.
            builder.column(Column::remainder().at_least(140.0).resizable(true).clip(true))
        } else {
            // Give data columns a comfortable minimum so they aren't squished;
            // still resizable and content-sized.
            builder.column(Column::auto().at_least(84.0).resizable(true).clip(true))
        };
    }
    builder
        .header(22.0, |mut h| {
            for t in headers {
                h.col(|ui| {
                    if let Some(help) = header_help(t) {
                        ui.horizontal(|ui| {
                            ui.strong(*t);
                            ui.add(egui::Label::new(egui::RichText::new("ⓘ").small().weak()));
                        })
                        .response
                        .on_hover_text(help);
                    } else {
                        ui.strong(*t);
                    }
                });
            }
        })
        .body(body_fn);
}

/// Collapse a deployment's raw `missing` tokens ("web:cpu-lim", "web:mem-lim",
/// "db:cpu-req", …) into a short, legible summary for the table cell plus a full
/// per-container breakdown for the hover tooltip. A 10-container deployment that
/// just has no limits now reads "no limits" instead of 20 tokens.
fn missing_summary(missing: &[String]) -> (String, String) {
    if missing.is_empty() {
        return (String::new(), String::new());
    }
    use std::collections::{BTreeMap, BTreeSet};
    let mut suffixes: BTreeSet<&str> = BTreeSet::new();
    let mut by_container: BTreeMap<&str, Vec<&str>> = BTreeMap::new();
    for m in missing {
        if let Some((container, suf)) = m.split_once(':') {
            suffixes.insert(suf);
            by_container.entry(container).or_default().push(suf);
        }
    }
    let has = |s: &str| suffixes.contains(s);
    let all_lims = has("cpu-lim") && has("mem-lim");
    let all_reqs = has("cpu-req") && has("mem-req");
    let any_lims = has("cpu-lim") || has("mem-lim");
    let any_reqs = has("cpu-req") || has("mem-req");

    let summary = if all_reqs && all_lims {
        "no requests/limits".to_string()
    } else if all_lims && !any_reqs {
        "no limits".to_string()
    } else if all_reqs && !any_lims {
        "no requests".to_string()
    } else {
        // Mixed/partial: list the distinct gap kinds compactly.
        suffixes.iter().copied().collect::<Vec<_>>().join(", ")
    };

    let detail = by_container
        .iter()
        .map(|(c, sufs)| format!("{c}: {}", sufs.join(", ")))
        .collect::<Vec<_>>()
        .join("\n");
    (summary, detail)
}

/// Plain-language explanation for a column header, shown on hover. Keeps the
/// cramped table labels honest without widening them.
fn header_help(header: &str) -> Option<&'static str> {
    Some(match header {
        "cpu req (×N)" => {
            "Total CPU this deployment RESERVES across all its replicas: the \
             per-pod CPU request × the replica count (N). This is what the \
             scheduler sets aside on nodes — not actual usage — so it's the \
             number that can make nodes look 'full' while they sit idle."
        }
        "mem req (×N)" => {
            "Total memory this deployment RESERVES across all its replicas: the \
             per-pod memory request × the replica count (N). Reserved capacity \
             the scheduler honors, not live usage."
        }
        "cpu use/req" => {
            "Actual CPU (from metrics-server) / CPU requested. A big gap means \
             the pod reserves far more than it uses. Blank usage = no metrics-server."
        }
        "mem use/req" => {
            "Actual memory (from metrics-server) / memory requested. A big gap \
             means over-reservation. Blank usage = no metrics-server."
        }
        "cpu req%" => "Sum of pod CPU requests on this node as a % of the node's allocatable CPU. Over 85% and the scheduler treats it as nearly full.",
        "mem req%" => "Sum of pod memory requests on this node as a % of the node's allocatable memory. Over 85% and the scheduler treats it as nearly full.",
        "ip used" => "Pods scheduled on this node that consume a pod IP (hostNetwork pods excluded).",
        "ip left" => "allocatable.pods (max-pods) − ip used. How many more pods the node can accept before hitting its pod/IP cap.",
        "missing" => "Resource gaps, summarized: 'no limits' / 'no requests' / 'no requests/limits', or the specific kinds if partial. Hover a row's value for the full per-container breakdown. Missing requests let a pod schedule anywhere; missing limits let it consume without a ceiling. (Common and rarely urgent — not reddened.)",
        "⚠ why" => "Why this row is flagged red (NotReady, over-85% requested, over-85% pod-IP used, unhealthy phase, CrashLoopBackOff, Multi-Attach, …).",
        "digest" => "The resolved sha256 digest actually pulled for this image (first 12 chars), from the container's status imageID.",
        _ => return None,
    })
}

fn cell(row: &mut TableRow, text: &str, red: bool) {
    row.col(|ui| {
        if red {
            ui.colored_label(egui::Color32::from_rgb(220, 80, 80), text);
        } else {
            ui.label(text);
        }
    });
}

/// A positioned box in the Argo map.
struct Placed<'a> {
    rect: egui::Rect,
    node: &'a argo::ArgoRes,
}

/// Lay out a subtree left-to-right (x by depth, y centered over children), the
/// classic tree layout Argo's UI uses. Children are placed before their parent,
/// so a child's index is always < its parent's. Returns (center_y, placed idx).
fn argo_layout<'a>(
    node: &'a argo::ArgoRes,
    depth: usize,
    next_y: &mut f32,
    placed: &mut Vec<Placed<'a>>,
    edges: &mut Vec<(usize, usize)>,
) -> (f32, usize) {
    const BOX_W: f32 = 184.0;
    const BOX_H: f32 = 50.0;
    const H_GAP: f32 = 60.0;
    const V_GAP: f32 = 14.0;

    let children: Vec<(f32, usize)> =
        node.children.iter().map(|c| argo_layout(c, depth + 1, next_y, placed, edges)).collect();

    let center_y = if children.is_empty() {
        let y = *next_y + BOX_H / 2.0;
        *next_y += BOX_H + V_GAP;
        y
    } else {
        children.iter().map(|(cy, _)| *cy).sum::<f32>() / children.len() as f32
    };

    let x = depth as f32 * (BOX_W + H_GAP) + 12.0;
    let rect = egui::Rect::from_min_size(egui::pos2(x, center_y - BOX_H / 2.0), egui::vec2(BOX_W, BOX_H));
    let idx = placed.len();
    placed.push(Placed { rect, node });
    for (_, cidx) in &children {
        edges.push((idx, *cidx));
    }
    (center_y, idx)
}

/// Render the Argo-style graphical map: resource boxes joined by curved
/// connectors, laid out Application → Deployment → ReplicaSet → Pods. Drag to
/// pan, scroll to zoom, click a box to open its detail.
fn render_argo_map(
    ui: &mut egui::Ui,
    tree: &[argo::ArgoRes],
    pan: &mut egui::Vec2,
    zoom: &mut f32,
    selected_key: Option<&(String, String, String)>,
    sel: &mut Option<ArgoNodeSel>,
) {
    let mut placed: Vec<Placed> = Vec::new();
    let mut edges: Vec<(usize, usize)> = Vec::new();
    let mut next_y = 0.0_f32;
    for root in tree {
        argo_layout(root, 0, &mut next_y, &mut placed, &mut edges);
    }

    let (resp, painter) = ui.allocate_painter(ui.available_size(), egui::Sense::click_and_drag());
    if resp.dragged() {
        *pan += resp.drag_delta();
    }
    if resp.hovered() {
        let scroll = ui.input(|i| i.raw_scroll_delta.y);
        if scroll != 0.0 {
            *zoom = (*zoom * (1.0 + scroll * 0.0015)).clamp(0.4, 2.2);
        }
    }
    let origin = resp.rect.min + *pan;
    let z = *zoom;
    let tf = |p: egui::Pos2| origin + (p.to_vec2() * z);

    painter.rect_filled(resp.rect, 0.0, ui.visuals().extreme_bg_color);

    // Connectors first (under the boxes).
    let edge_stroke = egui::Stroke::new(1.5, egui::Color32::from_gray(130));
    for (pi, ci) in &edges {
        let a = tf(placed[*pi].rect.right_center());
        let b = tf(placed[*ci].rect.left_center());
        let dx = ((b.x - a.x).abs() * 0.5).max(24.0);
        let bez = egui::epaint::CubicBezierShape::from_points_stroke(
            [a, a + egui::vec2(dx, 0.0), b - egui::vec2(dx, 0.0), b],
            false,
            egui::Color32::TRANSPARENT,
            edge_stroke,
        );
        painter.add(bez);
    }

    // Boxes.
    let click_pos = if resp.clicked() { resp.interact_pointer_pos() } else { None };
    let mut clicked: Option<usize> = None;
    for (i, pl) in placed.iter().enumerate() {
        let r = egui::Rect::from_min_size(tf(pl.rect.min), pl.rect.size() * z);
        let status = if !pl.node.health.is_empty() { &pl.node.health } else { &pl.node.sync };
        let (cr, cg, cb) = argo::status_color(status);
        let color = egui::Color32::from_rgb(cr, cg, cb);
        let key = (pl.node.ktype.clone(), pl.node.name.clone(), pl.node.namespace.clone());
        let is_sel = selected_key == Some(&key);
        let hovered = click_pos.is_none() && resp.hover_pos().map(|p| r.contains(p)).unwrap_or(false);
        let bg = if hovered { ui.visuals().widgets.hovered.bg_fill } else { ui.visuals().widgets.noninteractive.bg_fill };
        let border = if is_sel { egui::Stroke::new(3.5, egui::Color32::from_rgb(120, 170, 255)) } else { egui::Stroke::new(2.0, color) };
        painter.rect(r, egui::Rounding::same(5.0), bg, border);

        let pad = egui::vec2(8.0, 6.0) * z;
        painter.text(r.min + pad, egui::Align2::LEFT_TOP, &pl.node.kind, egui::FontId::proportional(13.0 * z), color);
        painter.text(
            r.min + egui::vec2(pad.x, pad.y + 16.0 * z),
            egui::Align2::LEFT_TOP,
            ellipsize(&pl.node.name, 22),
            egui::FontId::proportional(11.0 * z),
            ui.visuals().text_color(),
        );
        if !status.is_empty() {
            painter.text(r.right_bottom() - pad, egui::Align2::RIGHT_BOTTOM, status, egui::FontId::proportional(9.0 * z), color);
        }
        if let Some(cp) = click_pos {
            if r.contains(cp) {
                clicked = Some(i);
            }
        }
    }

    if let Some(i) = clicked {
        *sel = Some(ArgoNodeSel::from(placed[i].node));
    }
    if resp.hovered() {
        ui.ctx().set_cursor_icon(if resp.dragged() { egui::CursorIcon::Grabbing } else { egui::CursorIcon::Grab });
    }
}

fn ellipsize(s: &str, max: usize) -> String {
    if s.chars().count() > max {
        format!("{}…", s.chars().take(max - 1).collect::<String>())
    } else {
        s.to_string()
    }
}

/// Render one Argo resource-tree node (indented), colored by sync/health, then
/// its children. Clicking a node requests opening its detail via `open`.
fn argo_tree_node(
    ui: &mut egui::Ui,
    node: &argo::ArgoRes,
    depth: usize,
    selected_key: Option<&(String, String, String)>,
    sel: &mut Option<ArgoNodeSel>,
) {
    let status = if !node.health.is_empty() { &node.health } else { &node.sync };
    let (r, g, b) = argo::status_color(status);
    let key = (node.ktype.clone(), node.name.clone(), node.namespace.clone());
    let is_sel = selected_key == Some(&key);
    ui.horizontal(|ui| {
        ui.add_space(depth as f32 * 20.0);
        ui.colored_label(egui::Color32::from_rgb(r, g, b), "●");
        ui.strong(&node.kind);
        // The whole name is a selectable; clicking selects the node (the action
        // bar above then offers Open / Rollout restart / Delete).
        let resp = ui.selectable_label(is_sel, &node.name);
        if resp.clicked() {
            *sel = Some(ArgoNodeSel::from(node));
        }
        resp.on_hover_text("Select (then use the action bar above)");
        if !status.is_empty() {
            ui.label(egui::RichText::new(status).small().color(egui::Color32::from_rgb(r, g, b)));
        }
    });
    for child in &node.children {
        argo_tree_node(ui, child, depth + 1, selected_key, sel);
    }
}

/// A per-view "⟳ Refresh" button (disabled while a refresh is already running).
/// Returns true when clicked.
fn refresh_button(ui: &mut egui::Ui, refreshing: bool) -> bool {
    let r = ui
        .add_enabled(!refreshing, egui::Button::new("⟳ Refresh"))
        .on_hover_text("Re-pull this data from the cluster");
    ui.separator();
    r.clicked()
}

/// CSV / XLSX export buttons for a toolbar; returns the chosen format if clicked.
fn export_buttons(ui: &mut egui::Ui) -> Option<export::Format> {
    let mut out = None;
    ui.separator();
    if ui.button("⬇ CSV").on_hover_text("Export the (filtered) table to CSV").clicked() {
        out = Some(export::Format::Csv);
    }
    if ui.button("⬇ XLSX").on_hover_text("Export the (filtered) table to Excel").clicked() {
        out = Some(export::Format::Xlsx);
    }
    out
}

/// A leading checkbox cell for multi-select; toggles membership in `checked`.
fn check_cell(
    row: &mut TableRow,
    checked: &mut std::collections::HashSet<(String, String, String)>,
    key: &(String, String, String),
) {
    row.col(|ui| {
        let mut on = checked.contains(key);
        if ui.checkbox(&mut on, "").changed() {
            if on {
                checked.insert(key.clone());
            } else {
                checked.remove(key);
            }
        }
    });
}

/// A leading ⧉ button that opens the detail; returns true when clicked.
fn open_cell(row: &mut TableRow) -> bool {
    let mut clicked = false;
    row.col(|ui| {
        if ui.small_button("⧉").clicked() {
            clicked = true;
        }
    });
    clicked
}

/// The Logs (live) pane for a pod — starts `kubectl logs -f` lazily on first
/// view, then streams it. Returns true while the stream is alive (so the caller
/// keeps repainting). Pause tears the follow down; ▶ Resume restarts it.
fn logs_pane(ui: &mut egui::Ui, d: &mut Detail, context: &str, ectx: &egui::Context) -> bool {
    if d.logs.is_none() {
        match kubectl::popen_logs(&d.namespace, &d.name, context, 200, true) {
            Ok(child) => d.logs = Some(stream::OutputStream::new(child, ectx.clone(), None)),
            Err(e) => {
                ui.colored_label(egui::Color32::from_rgb(220, 80, 80), e.to_string());
                return false;
            }
        }
    }
    let s = d.logs.as_mut().unwrap();
    let mut restart = false;
    ui.horizontal(|ui| {
        if s.is_alive() {
            if ui.button("⏸ Pause").clicked() {
                s.stop();
            }
        } else if ui.button("▶ Resume").clicked() {
            restart = true;
        }
        if ui.button("🗑 Clear").clicked() {
            s.clear();
        }
        ui.checkbox(&mut s.autoscroll, "auto-scroll");
        if !s.is_alive() {
            ui.label("(stream ended)");
        }
    });
    ui.separator();
    let alive = s.is_alive();
    let auto = s.autoscroll;
    let text = s.text();
    egui::ScrollArea::both().auto_shrink([false, false]).stick_to_bottom(auto).show(ui, |ui| {
        find_highlighted(ui, &text, &d.find);
    });
    if restart {
        d.logs = None; // re-created next frame with a fresh -f follow
    }
    alive
}

/// An embedded line-oriented `kubectl exec -i … -- <shell>` terminal. Output
/// accumulates above; the command box is pinned at the bottom. Full-screen TUIs
/// (vim/top) won't render — it's a pipe, not a TTY.
fn shell_pane(ui: &mut egui::Ui, d: &mut Detail, shell: &str, context: &str, ectx: &egui::Context) -> bool {
    let slot = if shell == "bash" { &mut d.shell_bash } else { &mut d.shell_sh };
    if slot.is_none() {
        match kubectl::popen_exec(&d.namespace, &d.name, shell, context) {
            Ok(mut child) => {
                let stdin = child.stdin.take();
                *slot = Some(stream::OutputStream::new(child, ectx.clone(), stdin));
            }
            Err(e) => {
                ui.colored_label(egui::Color32::from_rgb(220, 80, 80), e.to_string());
                return false;
            }
        }
    }
    let s = slot.as_mut().unwrap();
    let alive = s.is_alive();
    let text = s.text();
    let avail = ui.available_height();
    egui::ScrollArea::both()
        .auto_shrink([false, false])
        .stick_to_bottom(true)
        .max_height(avail - 34.0)
        .show(ui, |ui| {
            ui.add(egui::Label::new(egui::RichText::new(&text).monospace()));
        });
    ui.separator();
    ui.horizontal(|ui| {
        if !alive {
            ui.colored_label(egui::Color32::from_rgb(220, 80, 80), "shell exited");
            return;
        }
        let resp = ui.add(
            egui::TextEdit::singleline(&mut d.shell_input)
                .desired_width(ui.available_width() - 60.0)
                .hint_text("command… (sh/ls/cat/env; no full-screen TUIs)"),
        );
        let send = ui.button("Send").clicked()
            || (resp.lost_focus() && ui.input(|i| i.key_pressed(egui::Key::Enter)));
        if send && !d.shell_input.is_empty() {
            s.send(&d.shell_input);
            d.shell_input.clear();
            resp.request_focus();
        }
    });
    alive
}

/// How a detail is framed (which chrome buttons to show).
struct DetailOpts {
    show_back: bool,
    show_open_full: bool,
    show_popout: bool,
    title_prefix: &'static str,
}

/// What the user asked the detail chrome to do this frame.
enum DetailAction {
    None,
    Close,
    OpenFull,
    PopOut,
}

struct DetailRender {
    action: DetailAction,
    streaming: bool,
}

/// Render a full resource detail — Describe / YAML / Events, plus Logs & the two
/// Shells for pods and Get-secret for secrets — into any `Ui`. Shared by the
/// central view, the right-hand quick-view, and the pop-out windows, so all
/// three are identical. `ectx` is the egui context of whatever surface hosts it.
fn show_detail(
    ui: &mut egui::Ui,
    d: &mut Detail,
    context: &str,
    ectx: &egui::Context,
    opts: DetailOpts,
) -> DetailRender {
    d.poll();
    let mut action = DetailAction::None;
    let mut streaming = false;
    let mut apply = false;

    // Row 1: back/title + window-chrome buttons (kept on their own line so a
    // narrow quick-view panel doesn't squash everything together).
    ui.horizontal(|ui| {
        if opts.show_back && ui.button("← Back").clicked() {
            action = DetailAction::Close;
        }
        ui.add(egui::Label::new(egui::RichText::new(format!("{}{}", opts.title_prefix, d.title)).heading()).truncate());
        ui.with_layout(egui::Layout::right_to_left(egui::Align::Center), |ui| {
            if !opts.show_back && ui.small_button("✖").on_hover_text("Close").clicked() {
                action = DetailAction::Close;
            }
            if opts.show_popout && ui.small_button("⧉").on_hover_text("Pop out into a separate window").clicked() {
                action = DetailAction::PopOut;
            }
            if opts.show_open_full && ui.small_button("⛶").on_hover_text("Open in the main view").clicked() {
                action = DetailAction::OpenFull;
            }
        });
    });
    if !d.namespace.is_empty() {
        ui.label(egui::RichText::new(format!("namespace: {}", d.namespace)).weak());
    }

    // Row 2: sub-tabs (wrap when narrow).
    ui.separator();
    ui.horizontal_wrapped(|ui| {
        ui.selectable_value(&mut d.sub, Sub::Describe, "Describe");
        ui.selectable_value(&mut d.sub, Sub::Yaml, "YAML");
        ui.selectable_value(&mut d.sub, Sub::Events, "Events");
        if d.is_pod() {
            ui.selectable_value(&mut d.sub, Sub::Logs, "Logs");
            ui.selectable_value(&mut d.sub, Sub::ShellSh, "sh");
            ui.selectable_value(&mut d.sub, Sub::ShellBash, "bash");
        }
        if d.is_secret {
            ui.selectable_value(&mut d.sub, Sub::GetSecret, "Get secret");
        }
    });

    // Row 3: Edit/Apply (YAML only) + a full-width Find box.
    ui.horizontal(|ui| {
        if d.sub == Sub::Yaml {
            if !d.editing {
                if ui.button("✎ Edit").clicked() {
                    if let Load::Ok(y) = &d.yaml {
                        d.edit_buf = y.clone();
                        d.editing = true;
                    }
                }
            } else {
                if ui.button("✔ Apply").clicked() {
                    apply = true;
                }
                if ui.button("Cancel").clicked() {
                    d.editing = false;
                }
            }
            ui.separator();
        }
        ui.label("🔎");
        ui.add(egui::TextEdit::singleline(&mut d.find).desired_width(f32::INFINITY).hint_text("Find in view"));
    });
    if !d.apply_status.is_empty() {
        ui.label(&d.apply_status);
    }
    ui.separator();

    match d.sub {
        Sub::Logs => {
            streaming |= logs_pane(ui, d, context, ectx);
        }
        Sub::ShellSh => {
            streaming |= shell_pane(ui, d, "sh", context, ectx);
        }
        Sub::ShellBash => {
            streaming |= shell_pane(ui, d, "bash", context, ectx);
        }
        Sub::GetSecret => {
            secret_pane(ui, d, ectx);
        }
        _ => {
            egui::ScrollArea::both().auto_shrink([false, false]).show(ui, |ui| {
                if d.sub == Sub::Yaml && d.editing {
                    ui.add(
                        egui::TextEdit::multiline(&mut d.edit_buf)
                            .code_editor()
                            .desired_width(f32::INFINITY),
                    );
                    return;
                }
                let content = match d.sub {
                    Sub::Yaml => &d.yaml,
                    Sub::Events => &d.events,
                    _ => &d.describe,
                };
                match content {
                    Load::Loading => {
                        ui.label("loading…");
                    }
                    Load::Err(e) => {
                        ui.colored_label(egui::Color32::from_rgb(220, 80, 80), e);
                    }
                    Load::Ok(text) => find_highlighted(ui, text, &d.find),
                }
            });
        }
    }

    if apply {
        d.apply(context);
    }
    DetailRender { action, streaming }
}

/// The "Get secret" pane: each `data` key listed with its value hidden behind a
/// Reveal toggle, base64-decoded, with a per-key Copy. Binary values show as
/// `<binary: N bytes>`. Mirrors the Python app's Secrets decoder.
fn secret_pane(ui: &mut egui::Ui, d: &mut Detail, ctx: &egui::Context) {
    use base64::Engine;

    let json = match &d.secret {
        Load::Loading => {
            ui.label("loading…");
            return;
        }
        Load::Err(e) => {
            ui.colored_label(egui::Color32::from_rgb(220, 80, 80), e);
            return;
        }
        Load::Ok(s) => s.clone(),
    };
    let parsed: serde_json::Value = match serde_json::from_str(&json) {
        Ok(v) => v,
        Err(e) => {
            ui.colored_label(egui::Color32::from_rgb(220, 80, 80), format!("bad secret JSON: {e}"));
            return;
        }
    };

    // Prominent secret type (Opaque / kubernetes.io/tls / dockerconfigjson / …).
    let stype = parsed["type"].as_str().unwrap_or("Opaque").to_string();
    ui.horizontal(|ui| {
        ui.strong("Type:");
        let tls = stype == "kubernetes.io/tls";
        let c = if tls { egui::Color32::from_rgb(90, 180, 120) } else { ui.visuals().text_color() };
        ui.colored_label(c, &stype);
        if tls {
            ui.weak("— TLS: use 🔎 Inspect cert on tls.crt");
        }
    });
    ui.horizontal(|ui| {
        ui.checkbox(&mut d.reveal, "Reveal values");
        ui.separator();
        ui.label("Decoder:");
        egui::ComboBox::from_id_source("secret-decoder")
            .selected_text(match d.decoder {
                Decoder::Base64 => "Base64 → text",
                Decoder::Raw => "Raw (base64)",
                Decoder::Hex => "Hex",
            })
            .show_ui(ui, |ui| {
                ui.selectable_value(&mut d.decoder, Decoder::Base64, "Base64 → text");
                ui.selectable_value(&mut d.decoder, Decoder::Raw, "Raw (base64)");
                ui.selectable_value(&mut d.decoder, Decoder::Hex, "Hex");
            });
    });
    ui.separator();

    let Some(data) = parsed["data"].as_object() else {
        ui.weak("(no data keys)");
        return;
    };
    if data.is_empty() {
        ui.weak("(no data keys)");
        return;
    }

    enum CertAct {
        Open(String, String),       // (key, pem)
        SetView(&'static str),      // change the cert view
        Close,
    }
    let mut cert_act: Option<CertAct> = None;
    let decoder = d.decoder;
    let reveal = d.reveal;

    egui::ScrollArea::vertical().auto_shrink([false, false]).show(ui, |ui| {
        for (key, b64) in data {
            let b64s = b64.as_str().unwrap_or("");
            let raw = base64::engine::general_purpose::STANDARD.decode(b64s).unwrap_or_default();
            let as_text = String::from_utf8(raw.clone());
            let is_cert = as_text.as_deref().map(|t| t.contains("-----BEGIN CERTIFICATE-----")).unwrap_or(false);
            card(ui, |ui| {
                ui.horizontal(|ui| {
                    ui.strong(key);
                    ui.with_layout(egui::Layout::right_to_left(egui::Align::Center), |ui| {
                        if ui.small_button("Copy").clicked() {
                            let to_copy = as_text.clone().unwrap_or_else(|_| b64s.to_string());
                            ctx.copy_text(to_copy);
                        }
                        ui.weak(format!("{} bytes", raw.len()));
                        if is_cert && ui.small_button("🔎 Inspect cert").clicked() {
                            cert_act = Some(CertAct::Open(key.clone(), as_text.clone().unwrap_or_default()));
                        }
                    });
                });
                if reveal {
                    let shown = match decoder {
                        Decoder::Raw => b64s.to_string(),
                        Decoder::Hex => to_hex(&raw),
                        Decoder::Base64 => match &as_text {
                            Ok(t) => t.clone(),
                            Err(_) => format!("<binary: {} bytes> (switch Decoder to Hex)", raw.len()),
                        },
                    };
                    ui.add(egui::Label::new(egui::RichText::new(shown).monospace()).wrap());
                } else {
                    ui.weak("•••••••••  (Reveal values to show)");
                }
            });
        }

        // openssl cert inspector with a View dropdown (like the Python app).
        if let Some(ci) = &d.cert {
            ui.add_space(8.0);
            card(ui, |ui| {
                ui.horizontal(|ui| {
                    ui.strong(format!("🔎 Certificate — {}", ci.key));
                    ui.separator();
                    ui.label("View:");
                    egui::ComboBox::from_id_source("cert-view").selected_text(ci.view).show_ui(ui, |ui| {
                        for v in CERT_VIEWS {
                            if ui.selectable_label(ci.view == v.0, v.0).clicked() {
                                cert_act = Some(CertAct::SetView(v.0));
                            }
                        }
                    });
                    ui.with_layout(egui::Layout::right_to_left(egui::Align::Center), |ui| {
                        if ui.small_button("✖").clicked() {
                            cert_act = Some(CertAct::Close);
                        }
                    });
                });
                ui.separator();
                egui::ScrollArea::both().max_height(320.0).auto_shrink([false, false]).show(ui, |ui| {
                    match &ci.result {
                        Load::Loading => { ui.label("running openssl…"); }
                        Load::Ok(t) => { ui.add(egui::Label::new(egui::RichText::new(t).monospace())); }
                        Load::Err(e) => { ui.colored_label(egui::Color32::from_rgb(220, 80, 80), e); }
                    }
                });
            });
        }
    });

    // Apply cert actions after the borrow ends; openssl on a small cert is fast.
    match cert_act {
        Some(CertAct::Open(key, pem)) => {
            let view = "Chain summary";
            let result = run_cert_view(view, &pem);
            d.cert = Some(detail::CertInspect { key, pem, view, result });
        }
        Some(CertAct::SetView(view)) => {
            if let Some(ci) = d.cert.as_mut() {
                ci.view = view;
                ci.result = run_cert_view(view, &ci.pem);
            }
        }
        Some(CertAct::Close) => d.cert = None,
        None => {}
    }
}

/// Cert-inspector views → openssl args (fed the PEM on stdin), mirroring the
/// Python app's dropdown.
const CERT_VIEWS: &[(&str, &[&str])] = &[
    ("Chain summary", &["x509", "-noout", "-subject", "-issuer", "-dates", "-nameopt", "RFC2253"]),
    ("Full text", &["x509", "-noout", "-text"]),
    ("Dates (expiry)", &["x509", "-noout", "-dates"]),
    ("Subject / Issuer", &["x509", "-noout", "-subject", "-issuer", "-nameopt", "RFC2253"]),
    ("Subject Alt Names", &["x509", "-noout", "-ext", "subjectAltName"]),
    ("Fingerprint (SHA-256)", &["x509", "-noout", "-fingerprint", "-sha256"]),
    ("Serial", &["x509", "-noout", "-serial"]),
];

fn run_cert_view(view: &str, pem: &str) -> Load {
    let args = CERT_VIEWS.iter().find(|(v, _)| *v == view).map(|(_, a)| *a).unwrap_or(&["x509", "-noout", "-text"]);
    match kubectl::openssl_run(args, pem) {
        Ok(s) if s.trim().is_empty() => Load::Ok("(no output)".into()),
        Ok(s) => Load::Ok(s),
        Err(e) => Load::Err(e.to_string()),
    }
}

/// Render text with every case-insensitive match of `needle` highlighted amber.
fn find_highlighted(ui: &mut egui::Ui, text: &str, needle: &str) {
    if needle.is_empty() {
        ui.add(egui::Label::new(egui::RichText::new(text).monospace()));
        return;
    }
    let lower = text.to_lowercase();
    let nlow = needle.to_lowercase();
    let mut job = egui::text::LayoutJob::default();
    let mono = egui::TextFormat {
        font_id: egui::FontId::monospace(12.0),
        ..Default::default()
    };
    let mut hit = mono.clone();
    hit.background = egui::Color32::from_rgb(120, 90, 0);
    let mut i = 0;
    while let Some(pos) = lower[i..].find(&nlow) {
        let start = i + pos;
        let end = start + nlow.len();
        job.append(&text[i..start], 0.0, mono.clone());
        job.append(&text[start..end], 0.0, hit.clone());
        i = end;
    }
    job.append(&text[i..], 0.0, mono.clone());
    ui.add(egui::Label::new(job));
}
