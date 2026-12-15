# Sidecar CLI contract (frozen for wave 1)

The binary is `dsh-win-jobd`. Everything below is stable; tests and the gate harness depend on it.
Fields marked **additive** were added without changing the frozen surface: existing keys keep their
names, types and meaning, and parsers must ignore keys they do not read.

## Modes

- `dsh-win-jobd --serve --state-dir <dir> [--pipe <name>] [--token-file <path>] [--log-level <lvl>]
  [--probe-interval-ms <ms>] [--lease-ms <ms>] [--startup-grace-ms <ms>] [--probe-memory]
  [--event-retention-max <n>]`
  Starts the pipe server, writes the lock file (`<state-dir>/jobd.lock.json` by default), then prints
  exactly one JSON line to stdout and keeps running:
  `{"pipe":"\\\\.\\pipe\\dsh-win-jobd-v1-...","token":"<64 hex chars>","lock":"<path>","pid":<n>,"proto_version":1,"job_nesting":{"in_job":<bool|null>,"policy":"warn_continue"},"startup_grace_ms":<n>,"sample_memory":<bool>,"event_retention_max":<n>}`
  `--pipe` overrides the derived name; `--token-file` pre-seeds the token (tests).
  `job_nesting` is **additive** (wave 3, `docs/JOB_NESTING.md`): `in_job` is `true` when the daemon
  runs inside an existing Job (then the helper broker and every managed child inherit that Job too),
  `false` when it is job-free, and `null` when `IsProcessInJob` failed (then `detect_error` carries
  the raw Win32 code). `policy` is always `"warn_continue"`: the daemon warns and keeps serving.
  The field is always present; readers that predate it ignore it.
  `startup_grace_ms` and `sample_memory` are **additive** (wave 4, `docs/WAVE4_SUPERVISION.md` §4/§7):
  they echo the resolved `--startup-grace-ms` (default 300000, `0` disables the grace) and
  `--probe-memory` (`false` unless the flag is passed). Readers that predate them ignore them.
  `event_retention_max` is **additive** (wave 5, `docs/WAVE5_HARDENING.md` §1): it echoes the
  resolved `--event-retention-max` (default 50000, `0` disables pruning / keeps the log
  unlimited); non-numeric or negative values exit with code 2. Readers that predate the field
  ignore it.
- `dsh-win-jobd --broker-worker --control <pipe-or-handle-arg>` : internal Helper Broker child;
  not part of the public surface, spawned only by the server.
- `dsh-win-jobd --version` : prints `name version proto=<n>` and exits 0.

## Startup diagnostics (stderr)

After the banner, `--serve` writes the boot fingerprint
`dsh-win-jobd: sqlite=<ver> (<module>) probe_ms=<n> lease_ms=<n> startup_grace_ms=<n> probe_memory=<bool> event_retention_max=<n> state_dir=<...> pipe=<...>`
(`startup_grace_ms`/`probe_memory` are additive wave-4 fields and `event_retention_max` is the
additive wave-5 field; consumers matching on the older prefix should parse by key rather than by
position). `event_retention_max` echoes the resolved flag, so `0` appears as `event_retention_max=0`.
When `job_nesting.in_job` is not `false` (the daemon is nested, or the membership probe failed), one
structured JSON warning line is written **before** the boot fingerprint:
`{"event":"job_nesting","in_job":true,"level":"warn","message":"...","policy":"warn_continue"}`
(`in_job:null` plus `"detect_error":<win32 code>` when the probe failed). A job-free daemon prints
no `job_nesting` line. Stderr is diagnostic-only on a successful start: the warning is emitted only
after the banner, so startup-failure paths still print their single JSON error line first.

## Exit codes

| code | meaning |
| --- | --- |
| 0 | clean shutdown |
| 2 | bad arguments |
| 3 | pipe already owned (another sidecar is live for this profile) |
| 4 | registry open/migrate failed |

Running inside a Job does not change this table: the daemon warns on stderr, adds the
`job_nesting` banner field and still serves (`docs/JOB_NESTING.md`). It never refuses to start for
that reason.

## Client obligations

- First frame is `hello` with the token read from the lock file; nothing else is served before it.
- On `--serve` failure the process prints a JSON error line `{"error":"<code>","message":"<text>"}` to stderr
  and exits non-zero, so a harness can distinguish startup failure from a hang.
- Ignore unknown keys in the banner and do not require stderr to be empty on success; stderr carries
  diagnostics (boot fingerprint, `job_nesting` warning).
