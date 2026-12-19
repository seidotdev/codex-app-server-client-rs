//! `LaunchSpec`, `EnvPolicy`, the minimal safe default spawner, and the `ChildParts` adapter.

use std::ffi::{OsStr, OsString};
use std::future::Future;
use std::io;
use std::path::PathBuf;
use std::pin::Pin;
use std::process::{ExitStatus, Stdio};
use std::time::Duration;

use tokio::process::{Child, ChildStderr, ChildStdin, ChildStdout, Command};

/// Host-agent markers and git repo locators a parent may leak into the child: the markers make
/// Codex think it runs inside another agent, and the `GIT_*` paths point its git tools at the
/// wrong repository.
// Ported from Paseo paseo-env.ts (agent and Electron markers) and Infinitary hostEnv.ts (git vars).
const SCRUBBED: &[&str] = &[
    "CLAUDECODE",
    "CLAUDE_AGENT_SDK_VERSION",
    "ELECTRON_RUN_AS_NODE",
    "ELECTRON_NO_ATTACH_CONSOLE",
    "GIT_DIR",
    "GIT_WORK_TREE",
    "GIT_INDEX_FILE",
    "GIT_COMMON_DIR",
    "GIT_OBJECT_DIRECTORY",
    "GIT_ALTERNATE_OBJECT_DIRECTORIES",
    "GIT_CONFIG",
    "GIT_PREFIX",
    "GIT_IMPLICIT_WORK_TREE",
    "GIT_GRAFT_FILE",
    "GIT_NO_REPLACE_OBJECTS",
    "GIT_REPLACE_REF_BASE",
    "GIT_SHALLOW_FILE",
    "GIT_INTERNAL_SUPER_PREFIX",
];
const SCRUBBED_PREFIX: &str = "CLAUDE_CODE_";
/// How long Codex gets to exit on its stdin EOF once the connection is gone, before its process
/// group is killed.
const EXIT_GRACE: Duration = Duration::from_secs(2);

/// How [`ConnectionBuilder::spawn`](crate::ConnectionBuilder::spawn) starts `codex app-server`.
/// No shell is involved: `program` and `args` are passed as they are.
#[derive(Debug, Clone)]
pub struct LaunchSpec {
    /// The `codex` binary; a bare name is looked up on the child's `PATH`, and a relative path
    /// is relative to `current_dir`. Default `codex`.
    pub program: PathBuf,
    /// Default `app-server --listen stdio://`. Global `-c key=value` overrides go before
    /// `app-server`.
    pub args: Vec<OsString>,
    pub env: EnvPolicy,
    /// Working directory of the child; this process's when `None`.
    pub current_dir: Option<PathBuf>,
}

impl Default for LaunchSpec {
    fn default() -> Self {
        Self {
            program: "codex".into(),
            args: ["app-server", "--listen", "stdio://"]
                .map(OsString::from)
                .into(),
            env: EnvPolicy::default(),
            current_dir: None,
        }
    }
}

/// The environment of the child.
#[derive(Debug, Clone)]
pub enum EnvPolicy {
    /// This process's environment without host-agent markers (`CLAUDECODE`, `CLAUDE_CODE_*`,
    /// Electron) and git repo locators (`GIT_DIR`, `GIT_WORK_TREE`, ...), plus these variables.
    InheritScrubbed(Vec<(OsString, OsString)>),
    /// Exactly these variables; nothing is inherited.
    Exact(Vec<(OsString, OsString)>),
}

impl Default for EnvPolicy {
    fn default() -> Self {
        Self::InheritScrubbed(Vec::new())
    }
}

/// The stdio and exit of a `codex app-server` process, for
/// [`ConnectionBuilder::from_child_parts`](crate::ConnectionBuilder::from_child_parts).
pub struct ChildParts<I = ChildStdin, O = ChildStdout, E = ChildStderr> {
    pub stdin: I,
    pub stdout: O,
    pub stderr: E,
    /// Resolves when the process exits. The connection drops it once the connection is gone.
    pub wait_exit: Pin<Box<dyn Future<Output = io::Result<ExitStatus>> + Send>>,
}

impl ChildParts {
    /// Takes the piped stdio of `child`; `None` when one of them is not piped. `wait_exit` owns
    /// the child, so a `kill_on_drop` child is killed when the connection is gone.
    pub fn from_child(mut child: Child) -> Option<Self> {
        Some(Self {
            stdin: child.stdin.take()?,
            stdout: child.stdout.take()?,
            stderr: child.stderr.take()?,
            wait_exit: Box::pin(async move { child.wait().await }),
        })
    }
}

impl LaunchSpec {
    /// The `CODEX_HOME` the child will use: `$CODEX_HOME`, else `~/.codex`, as Codex resolves
    /// it. A relative path is relative to the child's working directory.
    pub(crate) fn codex_home(&self) -> io::Result<PathBuf> {
        let home = match self.child_var("CODEX_HOME") {
            Some(home) => PathBuf::from(home),
            None => self
                .child_var("HOME")
                .map(PathBuf::from)
                .or_else(std::env::home_dir)
                .ok_or(io::ErrorKind::NotFound)?
                .join(".codex"),
        };
        Ok(match &self.current_dir {
            Some(dir) => dir.join(home),
            None => home,
        })
    }

    /// A variable as the child will see it; empty counts as unset, as in Codex.
    fn child_var(&self, key: &str) -> Option<OsString> {
        let (vars, inherit) = match &self.env {
            EnvPolicy::InheritScrubbed(vars) => (vars, true),
            EnvPolicy::Exact(vars) => (vars, false),
        };
        let set = vars.iter().rev().find(|(name, _)| name == key);
        let value = match set {
            Some((_, value)) => Some(value.clone()),
            None if inherit => std::env::var_os(key),
            None => None,
        };
        value.filter(|value| !value.is_empty())
    }
}

/// Starts the child: no shell, piped stdio, in its own process group on Unix, and killed with
/// that group once the connection is gone (see [`Spawned`]).
// Ported from codex-codes cli.rs (`resolve_command`, `build_command_sync`).
pub(crate) fn spawn(spec: &LaunchSpec) -> io::Result<ChildParts> {
    // Resolve as the child would: on its PATH, relative to its working directory.
    let cwd = match &spec.current_dir {
        Some(dir) => dir.clone(),
        None => std::env::current_dir()?,
    };
    let program = which::which_in(&spec.program, spec.child_var("PATH"), cwd)
        .map_err(|_| io::ErrorKind::NotFound)?;
    let mut command = Command::new(program);
    command
        .args(&spec.args)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true);
    match &spec.env {
        EnvPolicy::InheritScrubbed(vars) => {
            for (name, _) in std::env::vars_os().filter(|(name, _)| scrubbed(name)) {
                command.env_remove(name);
            }
            command.envs(vars.iter().map(|(name, value)| (name, value)));
        }
        EnvPolicy::Exact(vars) => {
            command
                .env_clear()
                .envs(vars.iter().map(|(name, value)| (name, value)));
        }
    }
    if let Some(dir) = &spec.current_dir {
        command.current_dir(dir);
    }
    #[cfg(unix)]
    command.process_group(0);
    let mut child = command.spawn()?;
    let (Some(stdin), Some(stdout), Some(stderr)) =
        (child.stdin.take(), child.stdout.take(), child.stderr.take())
    else {
        unreachable!("stdio is piped");
    };
    let mut spawned = Spawned(Some(child));
    Ok(ChildParts {
        stdin,
        stdout,
        stderr,
        wait_exit: Box::pin(async move { spawned.wait().await }),
    })
}

/// The spawned child, owned by `wait_exit`. Dropped with the connection while the child still
/// runs, it gives Codex [`EXIT_GRACE`] to exit on its stdin EOF, then SIGKILLs the whole
/// process group, so MCP servers and sandboxed commands Codex started die with it (spec §9.1).
struct Spawned(Option<Child>);

impl Spawned {
    async fn wait(&mut self) -> io::Result<ExitStatus> {
        match &mut self.0 {
            Some(child) => child.wait().await,
            None => unreachable!("only Drop takes the child"),
        }
    }
}

impl Drop for Spawned {
    fn drop(&mut self) {
        let Some(mut child) = self.0.take() else {
            return;
        };
        // Reaped: its process group id may already belong to another group.
        if child.id().is_none() {
            return;
        }
        let Ok(runtime) = tokio::runtime::Handle::try_current() else {
            kill_group(&mut child);
            return;
        };
        runtime.spawn(async move {
            // Codex stays unreaped meanwhile, so its group id cannot be reused.
            tokio::time::sleep(EXIT_GRACE).await;
            kill_group(&mut child);
            let _ = child.wait().await;
        });
    }
}

/// SIGKILLs the process group the unreaped `child` leads; elsewhere kills the child alone.
fn kill_group(child: &mut Child) {
    #[cfg(unix)]
    if let Some(pid) = child.id().and_then(|pid| libc::pid_t::try_from(pid).ok()) {
        // SAFETY: `killpg` only sends a signal; the unreaped leader keeps the group id ours.
        unsafe { libc::killpg(pid, libc::SIGKILL) };
        return;
    }
    let _ = child.start_kill();
}

fn scrubbed(name: &OsStr) -> bool {
    name.to_str()
        .is_some_and(|name| name.starts_with(SCRUBBED_PREFIX) || SCRUBBED.contains(&name))
}
