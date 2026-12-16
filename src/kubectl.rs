//! Cross-platform kubectl wrapper — the Rust counterpart of the Python app's
//! `kubectl_collect.py`.
//!
//! Design constraints (identical to the Python tool, deliberately):
//!   * We ONLY ever shell out to the user's own `kubectl`. We never talk to the
//!     API server with a native client library. That's what lets us inherit the
//!     machine's kubeconfig, cloud auth exec plugins (EKS/GKE/AKS), and any
//!     `KUBECTL` wrapper like `sudo k3s kubectl` — plus the env/credentials
//!     already loaded in this process. Zero cluster-side footprint.
//!
//! Where the speed comes from vs. Python: native JSON parsing, real parallelism
//! (no GIL) through a *bounded* pool so a refresh never pegs the machine, and a
//! single configurable concurrency knob the UI exposes to "dial it back".

use std::process::Command;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Mutex, OnceLock};

#[cfg(windows)]
use std::os::windows::process::CommandExt;
#[cfg(windows)]
const CREATE_NO_WINDOW: u32 = 0x0800_0000; // hide the flashing console kubectl pops

/// kubectl subprocesses executing right now across every worker thread, so the
/// UI can show a live "N commands running" indicator (mirrors Python's _inflight).
static INFLIGHT: AtomicUsize = AtomicUsize::new(0);

pub fn inflight_count() -> usize {
    INFLIGHT.load(Ordering::Relaxed)
}

/// The last kubectl command the app actually ran, as a copy-pasteable string —
/// drives the bottom "command buffer" bar (mirrors the Python app's teaching bar).
static LAST_COMMAND: Mutex<String> = Mutex::new(String::new());

pub fn last_command() -> String {
    LAST_COMMAND.lock().map(|g| g.clone()).unwrap_or_default()
}

/// Render a kubectl argv as a copy-pasteable one-liner (quoting args w/ spaces).
pub fn format_command(argv: &[String]) -> String {
    argv.iter()
        .map(|a| if a.contains(' ') || a.is_empty() { format!("\"{a}\"") } else { a.clone() })
        .collect::<Vec<_>>()
        .join(" ")
}

fn record(cmd: &[String]) {
    if let Ok(mut g) = LAST_COMMAND.lock() {
        *g = format_command(cmd);
    }
}

/// The argv the app WOULD run to fetch one resource (for the "selected" command
/// preview), without running it. `describe=true` gives `kubectl describe`.
pub fn get_argv(
    ktype: &str,
    name: &str,
    namespace: &str,
    context: &str,
    output: &str,
    describe: bool,
) -> Vec<String> {
    let mut cmd = base_cmd();
    if !context.is_empty() {
        cmd.push("--context".into());
        cmd.push(context.into());
    }
    cmd.push(if describe { "describe".into() } else { "get".into() });
    cmd.push(ktype.into());
    if !name.is_empty() {
        cmd.push(name.into());
    }
    if !namespace.is_empty() {
        cmd.push("-n".into());
        cmd.push(namespace.into());
    }
    if !describe && !output.is_empty() {
        cmd.push("-o".into());
        cmd.push(output.into());
    }
    cmd
}

#[derive(Debug, Clone)]
pub struct KubectlError(pub String);

impl std::fmt::Display for KubectlError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.0)
    }
}
impl std::error::Error for KubectlError {}

pub type Result<T> = std::result::Result<T, KubectlError>;

/// True if an error looks like an RBAC/permission denial rather than a real
/// outage — callers degrade gracefully (show what you CAN see) instead of
/// aborting. Mirrors Python's `is_access_error`.
pub fn is_access_error(msg: &str) -> bool {
    let m = msg.to_lowercase();
    [
        "forbidden",
        "cannot list",
        "cannot get",
        "cannot watch",
        "cannot create",
        "cannot delete",
        "cannot patch",
        "cannot update",
        "unauthorized",
        "doesn't have permission",
        "does not have permission",
    ]
    .iter()
    .any(|s| m.contains(s))
}

/// The base kubectl invocation, honoring a `KUBECTL` override like
/// `sudo k3s kubectl`. Split on whitespace respecting simple quoting.
pub fn base_cmd() -> Vec<String> {
    static BASE: OnceLock<Vec<String>> = OnceLock::new();
    BASE.get_or_init(|| {
        match std::env::var("KUBECTL") {
            Ok(v) if !v.trim().is_empty() => split_args(v.trim()),
            _ => vec!["kubectl".to_string()],
        }
    })
    .clone()
}

/// Minimal shell-ish arg splitter: whitespace-separated, honoring single and
/// double quotes (enough for `KUBECTL="sudo k3s kubectl"` or quoted paths).
fn split_args(s: &str) -> Vec<String> {
    let mut out = Vec::new();
    let mut cur = String::new();
    let mut quote: Option<char> = None;
    let mut any = false;
    for c in s.chars() {
        match quote {
            Some(q) if c == q => quote = None,
            Some(_) => cur.push(c),
            None if c == '\'' || c == '"' => {
                quote = Some(c);
                any = true;
            }
            None if c.is_whitespace() => {
                if any {
                    out.push(std::mem::take(&mut cur));
                    any = false;
                }
            }
            None => {
                cur.push(c);
                any = true;
            }
        }
    }
    if any {
        out.push(cur);
    }
    out
}

fn build(args: &[&str], context: &str) -> Vec<String> {
    let mut cmd = base_cmd();
    if !context.is_empty() {
        cmd.push("--context".into());
        cmd.push(context.into());
    }
    cmd.extend(args.iter().map(|a| a.to_string()));
    cmd
}

/// Run `kubectl <args>` and return stdout, or a KubectlError with kubectl's
/// stderr. Tracks the inflight counter for the whole duration.
pub fn run(args: &[&str], context: &str) -> Result<String> {
    let cmd = build(args, context);
    record(&cmd);
    let mut c = Command::new(&cmd[0]);
    c.args(&cmd[1..]);
    #[cfg(windows)]
    c.creation_flags(CREATE_NO_WINDOW);

    INFLIGHT.fetch_add(1, Ordering::Relaxed);
    let result = c.output();
    INFLIGHT.fetch_sub(1, Ordering::Relaxed);

    let out = result.map_err(|e| {
        KubectlError(format!(
            "could not execute '{}': {e}. Install kubectl on PATH, or set the \
             KUBECTL env var (e.g. 'sudo k3s kubectl').",
            cmd[0]
        ))
    })?;

    if !out.status.success() {
        let stderr = String::from_utf8_lossy(&out.stderr);
        let stderr = stderr.trim();
        return Err(KubectlError(format!(
            "kubectl {} failed: {}",
            args.join(" "),
            if stderr.is_empty() { "(no error output)" } else { stderr }
        )));
    }
    Ok(String::from_utf8_lossy(&out.stdout).into_owned())
}

/// Run and parse `-o json` output into a typed value.
pub fn run_json<T: serde::de::DeserializeOwned>(args: &[&str], context: &str) -> Result<T> {
    let text = run(args, context)?;
    serde_json::from_str(&text).map_err(|e| KubectlError(format!("bad JSON from kubectl: {e}")))
}

/// (all context names, current context). Empty on failure — mirrors Python's
/// `list_contexts`, used to populate the context dropdown.
pub fn list_contexts() -> (Vec<String>, String) {
    let all = run(&["config", "get-contexts", "-o", "name"], "")
        .map(|s| s.lines().map(|l| l.trim().to_string()).filter(|l| !l.is_empty()).collect())
        .unwrap_or_default();
    let current = run(&["config", "current-context"], "")
        .map(|s| s.trim().to_string())
        .unwrap_or_default();
    (all, current)
}

// ---- detail reads ----------------------------------------------------------

fn ns_args<'a>(ktype: &'a str, name: &'a str, namespace: &'a str) -> Vec<&'a str> {
    let mut a = vec![ktype, name];
    if !namespace.is_empty() {
        a.push("-n");
        a.push(namespace);
    }
    a
}

/// `kubectl get <ktype> <name> -o yaml` — the resource's live YAML.
pub fn get_yaml(ktype: &str, name: &str, namespace: &str, context: &str) -> Result<String> {
    let mut a = vec!["get"];
    a.extend(ns_args(ktype, name, namespace));
    a.extend(["-o", "yaml"]);
    run(&a, context)
}

/// `kubectl get secret <name> -o json` — raw JSON for the Get-secret decoder.
pub fn get_yaml_json(name: &str, namespace: &str, context: &str) -> Result<String> {
    let mut a = vec!["get", "secret", name];
    if !namespace.is_empty() {
        a.push("-n");
        a.push(namespace);
    }
    a.extend(["-o", "json"]);
    run(&a, context)
}

/// `kubectl describe <ktype> <name>` — the human-readable describe output.
pub fn describe(ktype: &str, name: &str, namespace: &str, context: &str) -> Result<String> {
    let mut a = vec!["describe"];
    a.extend(ns_args(ktype, name, namespace));
    run(&a, context)
}

/// Events scoped to one object via a field selector (what `describe` shows at
/// the bottom), as raw JSON for flexible rendering.
pub fn events_for(name: &str, namespace: &str, context: &str) -> Result<String> {
    let sel = format!("involvedObject.name={name}");
    let mut a = vec!["get", "events", "--field-selector", sel.as_str()];
    if !namespace.is_empty() {
        a.push("-n");
        a.push(namespace);
    }
    a.push("-o");
    a.push("json");
    run(&a, context)
}

/// `kubectl get <ktype> [-A|-n ns] -o json` -> the parsed object (caller reads
/// `.items`). Used by per-tab scoped refresh and the grouped browser tabs.
pub fn list_raw(ktype: &str, namespace: &str, all_ns: bool, context: &str) -> Result<serde_json::Value> {
    let mut a = vec!["get", ktype];
    if all_ns {
        a.push("-A");
    } else if !namespace.is_empty() {
        a.push("-n");
        a.push(namespace);
    }
    a.extend(["-o", "json"]);
    run_json(&a, context)
}

/// Every namespace name (sorted). [] on failure.
pub fn list_namespaces(context: &str) -> Vec<String> {
    let out = match run(&["get", "ns", "-o", "name"], context) {
        Ok(s) => s,
        Err(_) => return Vec::new(),
    };
    let mut v: Vec<String> = out
        .lines()
        .filter_map(|l| l.trim().rsplit('/').next().map(str::to_string))
        .filter(|s| !s.is_empty())
        .collect();
    v.sort();
    v
}

/// `kubectl auth can-i --list` — what the current user may actually do (behind
/// the "🔒 My access…" button). Optionally namespace-scoped.
pub fn auth_can_i_list(namespace: &str, context: &str) -> Result<String> {
    let mut a = vec!["auth", "can-i", "--list"];
    if !namespace.is_empty() {
        a.push("-n");
        a.push(namespace);
    }
    run(&a, context)
}

// ---- guarded mutations (each callsite confirms first) ----------------------

pub fn scale(ktype: &str, name: &str, namespace: &str, replicas: i64, context: &str) -> Result<String> {
    let rep = format!("--replicas={replicas}");
    let mut a = vec!["scale", ktype, name, rep.as_str()];
    if !namespace.is_empty() {
        a.push("-n");
        a.push(namespace);
    }
    run(&a, context)
}

pub fn rollout_restart(ktype: &str, name: &str, namespace: &str, context: &str) -> Result<String> {
    let tgt = format!("{ktype}/{name}");
    let mut a = vec!["rollout", "restart", tgt.as_str()];
    if !namespace.is_empty() {
        a.push("-n");
        a.push(namespace);
    }
    run(&a, context)
}

pub fn cordon(name: &str, context: &str) -> Result<String> {
    run(&["cordon", name], context)
}

pub fn uncordon(name: &str, context: &str) -> Result<String> {
    run(&["uncordon", name], context)
}

/// `kubectl delete <ktype> <name>`. `force` adds `--force --grace-period=0`
/// (to evict a pod stuck Terminating on a dead node — used for Multi-Attach).
pub fn delete(ktype: &str, name: &str, namespace: &str, force: bool, context: &str) -> Result<String> {
    let mut a = vec!["delete", ktype, name];
    if !namespace.is_empty() {
        a.push("-n");
        a.push(namespace);
    }
    if force {
        a.extend(["--force", "--grace-period=0"]);
    }
    run(&a, context)
}

/// Pipe YAML to `kubectl apply -f -` (the headless counterpart of `kubectl
/// edit`): the in-app YAML editor's ✔ Apply, with server-side validation.
pub fn apply_yaml(yaml_text: &str, context: &str) -> Result<String> {
    use std::io::Write;
    use std::process::Stdio;

    let mut cmd = base_cmd();
    if !context.is_empty() {
        cmd.push("--context".into());
        cmd.push(context.into());
    }
    cmd.extend(["apply".into(), "-f".into(), "-".into()]);
    record(&cmd);

    let mut c = Command::new(&cmd[0]);
    c.args(&cmd[1..]).stdin(Stdio::piped()).stdout(Stdio::piped()).stderr(Stdio::piped());
    #[cfg(windows)]
    c.creation_flags(CREATE_NO_WINDOW);

    INFLIGHT.fetch_add(1, Ordering::Relaxed);
    let res = (|| {
        let mut child = c.spawn()?;
        child.stdin.take().unwrap().write_all(yaml_text.as_bytes())?;
        child.wait_with_output()
    })();
    INFLIGHT.fetch_sub(1, Ordering::Relaxed);

    let out = res.map_err(|e| KubectlError(format!("could not run kubectl apply: {e}")))?;
    if !out.status.success() {
        let stderr = String::from_utf8_lossy(&out.stderr);
        return Err(KubectlError(format!("kubectl apply failed: {}", stderr.trim())));
    }
    Ok(String::from_utf8_lossy(&out.stdout).into_owned())
}

// ---- long-lived streaming subprocesses (logs / exec) -----------------------

use std::process::{Child, Stdio};

/// Start `kubectl logs [-f]` for a pod and return the running child with its
/// stdout+stderr merged on a pipe for a reader thread to stream. The caller
/// owns the child and must kill() it when done.
pub fn popen_logs(namespace: &str, pod: &str, context: &str, tail: i64, follow: bool) -> Result<Child> {
    let mut cmd = base_cmd();
    if !context.is_empty() {
        cmd.push("--context".into());
        cmd.push(context.into());
    }
    cmd.extend([
        "logs".into(),
        pod.into(),
        "-n".into(),
        namespace.into(),
        "--all-containers=true".into(),
        "--prefix=true".into(),
        format!("--tail={tail}"),
    ]);
    if follow {
        cmd.push("-f".into());
    }
    record(&cmd);
    spawn_streaming(&cmd, false)
}

/// Start `kubectl exec -i <pod> -- <shell>` for an embedded (line-oriented)
/// terminal. -i (no -t): great for ls/cat/env, but full-screen TUIs won't
/// render. stdin is a pipe the caller writes commands to; stdout+stderr merged.
pub fn popen_exec(namespace: &str, pod: &str, shell: &str, context: &str) -> Result<Child> {
    let mut cmd = base_cmd();
    if !context.is_empty() {
        cmd.push("--context".into());
        cmd.push(context.into());
    }
    cmd.extend([
        "exec".into(),
        "-i".into(),
        pod.into(),
        "-n".into(),
        namespace.into(),
        "--".into(),
        shell.into(),
    ]);
    record(&cmd);
    spawn_streaming(&cmd, true)
}

/// Run `openssl <args>` feeding `pem` on stdin — the generic cert-inspector
/// primitive (full text / dates / subject / SAN / fingerprint / serial). Shells
/// out to the openssl binary on PATH, like the Python app; guidance if absent.
pub fn openssl_run(args: &[&str], pem: &str) -> Result<String> {
    if which("openssl").is_none() {
        return Err(KubectlError(
            "openssl was not found on your PATH. Install it (Windows: `winget install \
             ShiningLight.OpenSSL` or Git-for-Windows ships one; macOS: `brew install \
             openssl`; Linux: your package manager) to inspect certificates."
                .to_string(),
        ));
    }
    pipe_program("openssl", args, pem)
}

fn which(program: &str) -> Option<std::path::PathBuf> {
    let paths = std::env::var_os("PATH")?;
    let exts: Vec<String> = if cfg!(windows) {
        std::env::var("PATHEXT").unwrap_or_else(|_| ".EXE;.BAT;.CMD".into())
            .split(';').map(|s| s.to_lowercase()).collect()
    } else {
        vec![String::new()]
    };
    for dir in std::env::split_paths(&paths) {
        for ext in &exts {
            let cand = dir.join(format!("{program}{ext}"));
            if cand.is_file() {
                return Some(cand);
            }
        }
    }
    None
}

/// Pipe `input` to `program args…` and return stdout (stderr on failure).
fn pipe_program(program: &str, args: &[&str], input: &str) -> Result<String> {
    use std::io::Write;
    use std::process::Stdio;

    let mut c = Command::new(program);
    c.args(args).stdin(Stdio::piped()).stdout(Stdio::piped()).stderr(Stdio::piped());
    #[cfg(windows)]
    c.creation_flags(CREATE_NO_WINDOW);

    let res = (|| {
        let mut child = c.spawn()?;
        child.stdin.take().unwrap().write_all(input.as_bytes())?;
        child.wait_with_output()
    })();
    let out = res.map_err(|e| {
        KubectlError(format!(
            "could not run '{program}': {e}. Install it on PATH to use this feature."
        ))
    })?;
    if !out.status.success() {
        let stderr = String::from_utf8_lossy(&out.stderr);
        return Err(KubectlError(format!("{program} failed: {}", stderr.trim())));
    }
    Ok(String::from_utf8_lossy(&out.stdout).into_owned())
}

/// Start the OS shell (cmd.exe / sh) as a long-lived line-oriented terminal,
/// inheriting THIS process's environment — so anything set via the Env/Creds
/// dialog (KUBECONFIG, KUBECTL, cloud tokens…) is live here too. Returns the
/// child with stdin + merged stdout/stderr piped for the integrated terminal.
pub fn popen_local_shell() -> Result<Child> {
    let shell = if cfg!(windows) { "cmd.exe" } else { "sh" };
    spawn_streaming(&[shell.to_string()], true)
}

fn spawn_streaming(cmd: &[String], want_stdin: bool) -> Result<Child> {
    let mut c = Command::new(&cmd[0]);
    c.args(&cmd[1..]).stdout(Stdio::piped()).stderr(Stdio::piped());
    if want_stdin {
        c.stdin(Stdio::piped());
    }
    #[cfg(windows)]
    c.creation_flags(CREATE_NO_WINDOW);
    c.spawn()
        .map_err(|e| KubectlError(format!("could not start '{}': {e}", cmd[0])))
}

#[cfg(test)]
mod tests {
    use super::split_args;

    #[test]
    fn splits_plain_and_quoted() {
        assert_eq!(split_args("kubectl"), vec!["kubectl"]);
        assert_eq!(split_args("sudo k3s kubectl"), vec!["sudo", "k3s", "kubectl"]);
        assert_eq!(
            split_args(r#""C:\tools\kubectl.exe" --v=2"#),
            vec![r"C:\tools\kubectl.exe", "--v=2"]
        );
    }
}
