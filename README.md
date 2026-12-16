# K8s Resource Dashboard — Rust / native desktop edition

A fast, native-desktop rewrite of the Python tkinter dashboard. Same mission:
find workloads that **over-request** CPU/memory — reserving node capacity the
scheduler honors — while their **actual** usage is low, the gap that makes nodes
look full while `kubectl top` shows them idle.

## Why a rewrite

The Python app is slow and memory-heavy on large clusters because it spawns a
`kubectl` subprocess per resource and parses the JSON in Python. This version
keeps the **exact same transport** — it shells out to *your* `kubectl` so it
inherits your kubeconfig, cloud auth exec plugins (EKS/GKE/AKS), any `KUBECTL`
wrapper (`sudo k3s kubectl`), and the env/credentials already in your shell.
**Nothing is installed in the cluster.** The speed comes from everything around
the subprocess:

- **Native JSON parsing** (serde) — a fraction of Python's CPU and RAM.
- **Bounded parallelism** — core pulls run concurrently through a Rayon pool
  whose width is a **Concurrency slider** in the toolbar, so you can *dial it
  back* when the machine is busy (that's the "resource intensive at times" fix).
- **Graceful RBAC degradation** — each resource that's denied becomes an empty
  section plus a banner, identical to the Python app; only a fully-unusable
  context hard-fails.

## Status

Perf-core first: **Overview, Nodes, Pods, Deployments** + live metrics. Argo
map, CRDs, Debugging, Multi-Attach, Secrets/cert inspector come next.

## Build & run

Needs the Rust toolchain (`winget install Rustlang.Rustup`, then
`rustup default stable`) and `kubectl` on PATH.

```powershell
cargo run --release
```

Override the kubectl binary the same way as the Python tool:

```powershell
$env:KUBECTL = "sudo k3s kubectl"; cargo run --release
```
