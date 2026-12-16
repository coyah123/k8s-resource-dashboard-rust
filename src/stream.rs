//! Live streaming subprocesses for a pod's detail view: a `kubectl logs -f`
//! tailer and a `kubectl exec -i` line-oriented shell. Both drain the child's
//! output on background threads into a shared buffer the UI renders each frame;
//! the shell additionally keeps stdin open to send typed commands.

use std::io::{BufRead, BufReader, Write};
use std::process::{Child, ChildStdin};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use eframe::egui;

/// A running log/exec child whose merged stdout+stderr is accumulated into
/// `buf`. Dropping it (or calling `stop`) kills the kubectl process.
pub struct OutputStream {
    pub buf: Arc<Mutex<String>>,
    child: Child,
    alive: Arc<AtomicBool>,
    stdin: Option<ChildStdin>,
    pub autoscroll: bool,
}

impl OutputStream {
    /// Wrap a spawned child, starting reader threads for stdout and stderr that
    /// append into a shared buffer and wake the UI (`ctx.request_repaint`).
    pub fn new(mut child: Child, ctx: egui::Context, stdin: Option<ChildStdin>) -> Self {
        let buf = Arc::new(Mutex::new(String::new()));
        let alive = Arc::new(AtomicBool::new(true));

        for pipe in [child.stdout.take().map(Pipe::Out), child.stderr.take().map(Pipe::Err)]
            .into_iter()
            .flatten()
        {
            let buf = buf.clone();
            let alive = alive.clone();
            let ctx = ctx.clone();
            std::thread::spawn(move || {
                let mut reader: Box<dyn BufRead> = match pipe {
                    Pipe::Out(s) => Box::new(BufReader::new(s)),
                    Pipe::Err(s) => Box::new(BufReader::new(s)),
                };
                let mut line = String::new();
                loop {
                    line.clear();
                    match reader.read_line(&mut line) {
                        Ok(0) | Err(_) => break,
                        Ok(_) => {
                            if let Ok(mut b) = buf.lock() {
                                b.push_str(&line);
                                // Cap the buffer so a chatty pod can't grow it
                                // unbounded (keep the last ~200k chars).
                                if b.len() > 200_000 {
                                    let cut = b.len() - 200_000;
                                    *b = b[cut..].to_string();
                                }
                            }
                            ctx.request_repaint();
                        }
                    }
                }
                alive.store(false, Ordering::Relaxed);
                ctx.request_repaint();
            });
        }

        OutputStream { buf, child, alive, stdin, autoscroll: true }
    }

    /// Send a line to the shell's stdin (exec only). Appends a newline.
    pub fn send(&mut self, cmd: &str) {
        if let Some(stdin) = self.stdin.as_mut() {
            let _ = stdin.write_all(cmd.as_bytes());
            let _ = stdin.write_all(b"\n");
            let _ = stdin.flush();
        }
    }

    pub fn is_alive(&self) -> bool {
        self.alive.load(Ordering::Relaxed)
    }

    pub fn clear(&self) {
        if let Ok(mut b) = self.buf.lock() {
            b.clear();
        }
    }

    pub fn text(&self) -> String {
        self.buf.lock().map(|b| b.clone()).unwrap_or_default()
    }

    pub fn stop(&mut self) {
        let _ = self.child.kill();
        self.alive.store(false, Ordering::Relaxed);
    }
}

impl Drop for OutputStream {
    fn drop(&mut self) {
        let _ = self.child.kill();
    }
}

enum Pipe {
    Out(std::process::ChildStdout),
    Err(std::process::ChildStderr),
}
