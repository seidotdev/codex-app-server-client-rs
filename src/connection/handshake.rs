//! `initialize` + `initialized` sequence and the server capability/version cache.

use std::time::Duration;

use codex_codes::protocol::methods;
use codex_codes::{InitializeParams, InitializeResponse};

use super::actor::{pre_send, Actor, OnSettled};
use crate::error::ClientError;

/// Deadline of the `initialize` reply (spec §6.1).
const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(15);

/// What the server said about itself in its `initialize` reply.
pub(crate) struct ServerInfo {
    pub(crate) response: InitializeResponse,
    pub(crate) version: Option<String>,
}

pub(crate) async fn handshake(
    actor: &Actor,
    params: InitializeParams,
) -> Result<ServerInfo, ClientError> {
    let params = serde_json::to_value(params)
        .map_err(|_| pre_send(methods::INITIALIZE, "params do not serialize to JSON"))?;
    let on_settled: OnSettled = Box::new(|router, result| {
        if let Ok(result) = result {
            let user_agent = result.get("userAgent").and_then(|agent| agent.as_str());
            router.finish_handshake(user_agent.and_then(server_version).map(str::to_owned));
        }
    });
    let response = actor
        .request(
            methods::INITIALIZE,
            Some(params),
            HANDSHAKE_TIMEOUT,
            Some(on_settled),
        )
        .await?;
    let response: InitializeResponse = super::decode(methods::INITIALIZE, response)?;
    actor
        .notify(methods::INITIALIZED, None, HANDSHAKE_TIMEOUT)
        .await?;
    Ok(ServerInfo {
        version: server_version(&response.user_agent).map(str::to_owned),
        response,
    })
}

/// The version in a `userAgent` such as `codex_cli_rs/0.179.0 (Mac OS 15.1.0; arm64)`.
// Ported from Oar runtimes/codex/refusal.ts (codexVersion: /^[^/\s]+\/(\d+\.\d+\.\d+\S*)/).
fn server_version(user_agent: &str) -> Option<&str> {
    let (client, rest) = user_agent.split_once('/')?;
    let version = rest.split(char::is_whitespace).next()?;
    let digits = |part: &str| part.bytes().take_while(u8::is_ascii_digit).count();
    let number = |part: Option<&str>| {
        part.is_some_and(|part| !part.is_empty() && digits(part) == part.len())
    };
    let mut parts = version.splitn(3, '.');
    let valid = !client.is_empty()
        && !client.contains(char::is_whitespace)
        && number(parts.next())
        && number(parts.next())
        && parts.next().is_some_and(|patch| digits(patch) > 0);
    valid.then_some(version)
}

#[cfg(test)]
mod tests {
    use super::server_version;

    #[test]
    fn server_version_reads_a_semver_after_the_client_name_only() {
        let cases = [
            (
                "codex_cli_rs/0.179.0 (Mac OS 15.1.0; arm64) vscode/1.2",
                Some("0.179.0"),
            ),
            (
                "codex_cli_rs/0.179.0-alpha.5.1 (Linux)",
                Some("0.179.0-alpha.5.1"),
            ),
            ("mock-codex-app-server", None),
            ("codex_cli_rs/0.179 (Linux)", None),
            ("codex_cli_rs/.1.2 (Linux)", None),
            ("codex cli/0.179.0", None),
        ];
        for (user_agent, expected) in cases {
            assert_eq!(server_version(user_agent), expected, "{user_agent}");
        }
    }
}
