//! Thin async multiplexed Rust client for the Codex app-server v2 protocol.
//!
//! Wire types come from [`codex_codes`]; this crate adds framing, routing of many
//! threads over one connection, server-request handling, and a classified error model.
//!
//! # Versioning
//!
//! This crate's own API ([`Connection`], [`ThreadHandle`], [`ClientError`], ...) follows strict
//! SemVer. The [`protocol::codex_codes`] re-exports and the payloads inside
//! [`protocol::InboundNotification::Typed`] / [`protocol::InboundServerRequest::Typed`] follow the
//! exact `codex-codes` release pinned in [`PINNED_CODEX_CODES_VERSION`]; moving that pin is a
//! **minor** release of this crate, even when `codex-codes` changes those types.

// `ClientError` keeps the unboxed fields of spec §10 (144 bytes); errors are off the hot path.
#![allow(clippy::result_large_err)]

mod connection;
mod error;
pub mod protocol;
mod thread;

mod framing {
    pub(crate) mod lf_decoder;
}

mod process {
    pub(crate) mod spawn;
    pub(crate) mod startup_lock;
    pub(crate) mod stderr_ring;
}

#[cfg(feature = "test-support")]
pub mod replay;

pub use connection::{
    Connection, ConnectionBuilder, ConnectionNotice, ServerRequestConfig, ServerRequestContext,
    ServerRequestHandler,
};
pub use error::{ClientError, QuotaClass, TransportFailure, TransportFailureKind};
pub use process::spawn::{ChildParts, EnvPolicy, LaunchSpec};
pub use thread::{ThreadEnvelope, ThreadHandle, ThreadOpen};

/// The exact `codex-codes` release this crate pins in `Cargo.toml`.
pub const PINNED_CODEX_CODES_VERSION: &str = "0.169.41";

/// The `codex` CLI release whose stable schema `codex-codes` was generated from and tested against.
pub const TESTED_CODEX_CLI_VERSION: &str = "0.179.0";
