#!/bin/sh
# Mock `codex app-server` for tests/process.rs. MOCK_CODEX picks the behavior. Each start
# appends "start" to $CODEX_HOME/starts, and "ready" before it answers `initialize`.
echo start >>"$CODEX_HOME/starts"
attempt=$(grep -c start "$CODEX_HOME/starts")

# Codex fails this way when several processes first open one fresh CODEX_HOME.
if [ "$MOCK_CODEX" = sqlite ] && [ "$attempt" -le "$MOCK_FAILURES" ]; then
    echo "Error: Failed to initialize SQLite state runtime: database is locked" >&2
    exit 1
fi

# Stands in for an MCP server Codex starts: it outlives Codex unless its process group dies.
if [ "$MOCK_CODEX" = group ]; then
    sleep 30 </dev/null >/dev/null 2>&1 &
    echo $! >"$CODEX_HOME/grandchild"
fi

while IFS= read -r line; do
    id=$(printf '%s\n' "$line" | sed -n 's/^{"id":\([0-9]*\),.*/\1/p')
    case "$line" in
    *'"method":"initialize"'*)
        if [ "$MOCK_CODEX" = slow ]; then
            sleep 0.2
        fi
        echo ready >>"$CODEX_HOME/starts"
        printf '{"id":%s,"result":{"userAgent":"codex_cli_rs/0.179.0 (mock)"}}\n' "$id"
        ;;
    *'"method":"initialized"'*)
        if [ "$MOCK_CODEX" = sqlite-after-handshake ]; then
            echo "Error: failed to initialize sqlite state runtime" >&2
            exit 1
        fi
        ;;
    *'"method":"mock/replyThenPanic"'*)
        printf '{"id":%s,"result":{}}\n' "$id"
        head -c 204800 /dev/zero | tr '\0' x >&2
        printf "thread 'main' panicked at codex-rs/core/src/codex.rs:120:5:\nboom\n" >&2
        exit 101
        ;;
    esac
done
echo eof >>"$CODEX_HOME/starts"
