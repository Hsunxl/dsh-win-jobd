# Sidecar CLI contract (frozen for wave 1)

The binary is `dsh-win-sidecar`. Everything below is stable; tests and the gate harness depend on it.

## Modes

- `dsh-win-sidecar --serve --state-dir <dir> [--pipe <name>] [--token-file <path>] [--log-level <lvl>]`
  Starts the pipe server, writes the lock file (`<state-dir>/sidecar.lock.json` by default), then prints
  exactly one JSON line to stdout and keeps running:
  `{"pipe":"\\\\.\\pipe\\dsh-win-sidecar-v1-...","token":"<64 hex chars>","lock":"<path>","pid":<n>,"proto_version":1}`
  `--pipe` overrides the derived name; `--token-file` pre-seeds the token (tests).
- `dsh-win-sidecar --broker-worker --control <pipe-or-handle-arg>` : internal Helper Broker child;
  not part of the public surface, spawned only by the server.
- `dsh-win-sidecar --version` : prints `name version proto=<n>` and exits 0.

## Exit codes

| code | meaning |
| --- | --- |
| 0 | clean shutdown |
| 2 | bad arguments |
| 3 | pipe already owned (another sidecar is live for this profile) |
| 4 | registry open/migrate failed |

## Client obligations

- First frame is `hello` with the token read from the lock file; nothing else is served before it.
- On `--serve` failure the process prints a JSON error line `{"error":"<code>","message":"<text>"}` to stderr
  and exits non-zero, so a harness can distinguish startup failure from a hang.
