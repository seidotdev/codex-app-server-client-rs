//! `LaunchSpec`, `EnvPolicy`, the minimal safe default spawner, and the `ChildParts` adapter.

use std::ffi::{OsStr, OsString};
use std::future::Future;
use std::io;
use std::path::PathBuf;
use std::pin::Pin;
use std::process::{ExitStatus, Stdio};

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

/// How [`ConnectionBuilder::spawn`](crate::ConnectionBuilder::spawn) starts `codex app-server`.
/// No shell is involved: `program` and `args` are passed as they are.
#[derive(Debug, Clone)]
pub struct LaunchSpec {
    /// The `codex` binary; a bare name is looked up on `PATH`. Default `codex`.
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

/// Starts the child: no shell, piped stdio, killed on drop, in its own process group on Unix.
// Ported from codex-codes cli.rs (`resolve_command`, `build_command_sync`).
pub(crate) fn spawn(spec: &LaunchSpec) -> io::Result<ChildParts> {
    let program = which::which(&spec.program).map_err(|_| io::ErrorKind::NotFound)?;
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
    let child = command.spawn()?;
    Ok(ChildParts::from_child(child).expect("stdio is piped"))
}

fn scrubbed(name: &OsStr) -> bool {
    name.to_str()
        .is_some_and(|name| name.starts_with(SCRUBBED_PREFIX) || SCRUBBED.contains(&name))
}
