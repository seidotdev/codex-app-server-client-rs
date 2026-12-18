#!/usr/bin/env bash
# Report drift of the codex-codes pin against crates.io and, when a local `codex` binary
# exists, of the codex-codes schema snapshot against `codex app-server generate-json-schema`.
# Adapted from rust-code-agent-sdks/scripts/check_codex_schema_drift.py (Apache-2.0).
#
# Exit codes: 0 no drift, 1 drift found, 2 a check could not run (network, missing tool).
set -euo pipefail
cd "$(dirname "$0")/.."

pinned=$(sed -n 's/^codex-codes = { version = "=\([^"]*\)".*/\1/p' Cargo.toml)
const_pinned=$(sed -n 's/^pub const PINNED_CODEX_CODES_VERSION: &str = "\(.*\)";/\1/p' src/lib.rs)
tested_cli=$(sed -n 's/^pub const TESTED_CODEX_CLI_VERSION: &str = "\(.*\)";/\1/p' src/lib.rs)
drift=0

if [[ $pinned != "$const_pinned" ]]; then
  echo "DRIFT: Cargo.toml pins codex-codes =$pinned but PINNED_CODEX_CODES_VERSION is $const_pinned"
  drift=1
fi

latest=$(cargo search codex-codes --limit 1 2>/dev/null | sed -n 's/^codex-codes = "\([^"]*\)".*/\1/p' || true)
if [[ -z $latest ]]; then
  echo "error: could not query crates.io for codex-codes" >&2
  exit 2
elif [[ $latest != "$pinned" ]]; then
  echo "DRIFT: codex-codes $latest is on crates.io (pinned $pinned)"
  drift=1
else
  echo "ok: codex-codes $pinned is the latest release"
fi

if ! command -v codex >/dev/null; then
  echo "skip: no local codex binary, schema not compared"
  exit "$drift"
fi
command -v jq >/dev/null || { echo "error: jq is required for the schema comparison" >&2; exit 2; }

cli_version=$(codex --version | awk '{print $NF}')
[[ $cli_version == "$tested_cli" ]] || echo "note: local codex is $cli_version, TESTED_CODEX_CLI_VERSION is $tested_cli"

manifest=$(cargo metadata --format-version 1 --locked |
  jq -r --arg v "$pinned" '.packages[] | select(.name == "codex-codes" and .version == $v) | .manifest_path')
snapshot="$(dirname "$manifest")/tests/schemas"
out=$(mktemp -d)
trap 'rm -rf "$out"' EXIT
codex app-server generate-json-schema --out "$out" >/dev/null

summary='
def methods(d; e): [d[e].oneOf[]?.properties.method.enum[0]?] | map(select(. != null));
($l[0].definitions) as $a | ($u[0].definitions) as $b |
"  definitions only in codex: \(($b | keys) - ($a | keys) | join(", "))",
"  definitions only in snapshot: \(($a | keys) - ($b | keys) | join(", "))",
"  definitions changed: \([$a | keys[] as $k | select($b[$k] != null and $b[$k] != $a[$k]) | $k] | join(", "))",
(("ServerNotification", "ClientRequest", "ServerRequest") as $e |
  "  \($e) methods only in codex: \(methods($b; $e) - methods($a; $e) | join(", ")); only in snapshot: \(methods($a; $e) - methods($b; $e) | join(", "))")
'
for f in codex_app_server_protocol.schemas.json codex_app_server_protocol.v2.schemas.json; do
  if cmp -s <(jq -S . "$snapshot/$f") <(jq -S . "$out/$f"); then
    echo "ok: $f matches the codex-codes $pinned snapshot"
  else
    echo "DRIFT: $f from codex $cli_version differs from the codex-codes $pinned snapshot"
    jq -nr --slurpfile l "$snapshot/$f" --slurpfile u "$out/$f" "$summary"
    drift=1
  fi
done
exit "$drift"
