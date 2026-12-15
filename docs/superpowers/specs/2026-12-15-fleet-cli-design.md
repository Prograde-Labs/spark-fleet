# spark-fleet CLI — design

Date: 2026-12-15
Status: approved for implementation

## Problem

spark-fleet exposes a complete controller HTTP API and a Vue mission-control UI,
but no operator-facing command-line interface. Automation and coding agents that
need to inspect or change fleet state must reimplement the UI's client behavior:
session login, CSRF headers, job polling, log streaming, and path encoding. The
agent bearer token is not accepted on controller management routes, so unattended
agents cannot authenticate without the UI password.

## Goals

- One `spark-fleet` command covering the full controller API surface.
- First-class support for non-interactive agents: stable JSON output, documented
  exit codes, no prompts without `--yes`, and bearer-token authentication.
- Human-readable plain-text output by default.
- Job lifecycle helpers: start, watch, cancel, and bounded waits.
- Arbitrary one-shot commands on nodes, proxied through the controller.

## Non-goals

- A public Python SDK. The HTTP client stays internal to the CLI.
- Offline operation, caching of fleet state, or a local database.
- Replacing the UI or the controller/agent entry points.
- Changing the gateway's unauthenticated `/v1/*` surface.

## Approach

A thin CLI over the existing HTTP API (chosen over a public SDK or a declarative
command registry). A small internal `ControllerClient` centralizes base URL,
authentication, JSON decoding, streaming, and error mapping. Commands map close
to controller routes; `--json` passes responses through unchanged, except for
the CLI-defined `status` aggregate and streaming commands, which emit NDJSON.

## Package layout

```
src/spark_fleet/cli/
  __init__.py
  main.py          # entry point, global flags, dispatch
  client.py        # ControllerClient: base URL, auth, request, streaming
  config.py        # env + TOML loading, XDG session cache
  output.py        # JSON pass-through, text tables, exit codes
  commands/
    __init__.py    # registers all groups
    status.py
    auth.py        # login, logout, doctor
    nodes.py
    recipes.py
    deployments.py
    models.py
    jobs.py
    metrics.py
    settings.py
    gateway.py
    events.py
    import_.py
```

`pyproject.toml` adds `spark-fleet = "spark_fleet.cli.main:main"` next to the
existing controller and agent entry points. No new runtime dependencies:
`argparse`, `httpx`, `tomllib`, `json`.

## Command surface

```
spark-fleet [--url URL] [--token TOKEN] [--password PW] [--json] [--yes]
            [--timeout S] [--wait-timeout S] [--config PATH] [--verbose]
            <group> <command> ...

status
login | logout | doctor

run <node> --image IMG [--name N] [--volume V ...] [--env K=V ...]
    [--label K=V ...] [--wait] -- <argv ...>

nodes        list | show <id> | add --id ID --display-name NAME --lan-ip IP
             --fabric-ip IP --agent-url URL [--disabled] |
             update <id> [--display-name N] [--lan-ip IP] [--fabric-ip IP]
             [--agent-url URL] [--enable|--disable] |
             remove <id> | check <id>
             containers <id> [--deployment D] [--role R]
             logs <id> <container> [--tail N] [--follow]
             jobs list <id> | jobs show <id> <job> | jobs cancel <id> <job>
recipes      list | show <name> | validate <file|-> | put <name> <file|-> |
             delete <name> | swap-model <name> --repo R [--served-name N]
             [--revision REV] [--apply]
deployments  list | show <id> | create --recipe R [--name N] |
             load <id> [--primary] [--wait] | unload <id> [--wait] |
             redeploy <id> [--primary] [--wait] | primary <id> |
             delete <id> | logs <id> <role> [--tail N] [--follow]
deploy       <recipe> [--name N] [--primary] [--wait]
models       list | download <repo> --node N [--node N ...] [--revision REV]
             [--root PATH] [--wait] | remove <repo> --node N [--root PATH]
             jobs list [--node N] | jobs show <node> <job> |
             jobs cancel <node> <job>
jobs         list [--limit N] | show <id> | wait <id> | cancel <id>
metrics      node <id> [--since TS] [--until TS] [--limit N] |
             inference <deployment> [--since TS] [--until TS]
settings     list | set <key> <value>
gateway      models
events       [--type PREFIX] [--limit N] [--duration S]
import       plan --source NODE_ID=URL [--source NODE_ID=URL ...] |
             apply --source NODE_ID=URL ... --yes
```

Notes:

- `status` is the only command with a CLI-defined JSON shape. Everything else
  returns the controller response unchanged.
- `deploy` creates a deployment from a recipe and loads it. If a deployment with
  the target name already exists, it exits 1 and points at `deployments load` /
  `deployments redeploy`.
- `recipes validate` reads YAML from a file or stdin (`-`) and sends
  `{"yaml": <text>}`.
- `recipes swap-model` previews by default; `--apply` persists the change.
- `import apply` always requires `--yes` (in addition to the controller's
  `confirm: true`). Each `--source` is `NODE_ID=URL`, sent as
  `{nodeId, url}`.
- `nodes show <id>` filters `/api/nodes`; there is no single-node GET route.
- `events --duration S` stops the stream after S seconds; `--limit N` stops
  after N matching events.
- `events --json` emits one JSON object per line; text mode prints one line per
  event.

## HTTP client

- Synchronous `httpx.Client`; `iter_lines` covers SSE and log streaming.
- Base URL normalization: strip trailing slash; prepend `http://` when the value
  has no scheme.
- Path segments are percent-encoded individually so model repos keep `/`.
- `request(method, path, *, params, json, stream=False)` returns parsed JSON, a
  line iterator, or raises `CliError(exit_code, message, status)`.
- A `CliError` carries the controller's `detail` when present.

## Authentication

Precedence:

1. **Bearer** — `--token` or `SPARK_FLEET_AGENT_TOKEN`. Sends
   `Authorization: Bearer <token>` on every `/api/*` and `/events` request.
   Bearer bypasses cookie and CSRF checks server-side.
2. **Session** — cached cookie for the controller URL; `X-CSRF-Token` on
   mutations.
3. **Lazy login** — when no valid session exists and a password is available
   (`--password` / `SPARK_FLEET_UI_PASSWORD`), `POST /api/login`, cache the
   session, retry once.
4. **Open** — no credentials; works when UI login is disabled.

An invalid bearer is rejected (401); the CLI does not silently fall back to a
cookie. A 401/403 clears the cached session before exiting with code 4.

### Session cache

`$XDG_CONFIG_HOME/spark-fleet/session.json` (default `~/.config`), mode `0600`,
keyed by normalized controller URL:

```json
{
  "http://127.0.0.1:8091": {
    "cookie": "…",
    "csrf": "…",
    "expires_at": 1766000000.0
  }
}
```

Expiry comes from the login response's `Set-Cookie` `Max-Age`, falling back to
the controller's 12-hour default. Passwords are never stored. `logout` calls
`POST /api/logout` and removes the entry.

## Configuration

Precedence: `flags > environment > config.toml > defaults`.

| Setting | Flag | Environment | TOML key | Default |
| --- | --- | --- | --- | --- |
| Controller URL | `--url` | `SPARK_FLEET_CONTROLLER_URL` | `url` | `http://127.0.0.1:8091` |
| Bearer token | `--token` | `SPARK_FLEET_AGENT_TOKEN` | `token` | — |
| UI password | `--password` | `SPARK_FLEET_UI_PASSWORD` | — | — |
| HTTP timeout | `--timeout` | — | `timeout` | 30s |
| Job wait timeout | `--wait-timeout` | — | `wait_timeout` | 1800s |
| JSON output | `--json` | — | `json` | false |
| Auto-confirm | `--yes` | — | `yes` | false |
| Config path | `--config` | `SPARK_FLEET_CONFIG` | — | XDG path |

Unknown keys or wrong types fail with exit 2. `token` in the config file is
supported and documented as `0600` material. `--timeout` applies to HTTP
requests; `--wait-timeout` bounds job waits (`0` means no limit).

## Output and exit codes

- Default output: plain aligned text, no color. `recipes show` prints the YAML
  body; `recipes validate` prints the recipe name and rendered roles.
- `--json`: `json.dumps(response, indent=2, sort_keys=True)` on stdout.
- Streaming: NDJSON (`{"line": …}` for logs, `{"type","data","ts"}` for
  events).
- Errors: message to stderr; with `--json`, also
  `{"error": detail, "status": code}` on stdout.

| Code | Meaning |
| --- | --- |
| 0 | Success |
| 1 | Controller error (4xx/5xx) |
| 2 | Usage, bad config, or missing `--yes` |
| 3 | Controller unreachable / network failure |
| 4 | Authentication failure |
| 5 | Job failed, cancelled, or wait timed out |

### `status` shape

```json
{
  "url": "http://127.0.0.1:8091",
  "auth": "bearer | session | open",
  "config": { "...": "/api/config" },
  "nodes": [ "...": "/api/nodes rows" ],
  "deployments": [ "...": "/api/deployments rows" ],
  "jobs": [ "...": "/api/jobs?limit=20 rows" ],
  "gateway": { "...": "/v1/models" }
}
```

Text mode summarizes node counts and staleness (`last_seen_at`), loaded
deployments and the primary, and recent running/failed jobs.

### `doctor`

Prints controller `/health`, `/api/config` (`authEnabled`), the selected auth
mode, the config path, and session presence/expiry. No agent round-trips and no
password output.

## Job waiting

`load`, `unload`, `redeploy`, `models download`, `run`, and `jobs wait` accept
`--wait`.

- Polls the relevant status route every 2 seconds, printing only new events
  (controller jobs: `phase`, `level`, `message`; agent jobs: state changes) to
  stderr.
- Controller job terminal states: `succeeded` → 0; `failed` / `cancelled` → 5.
- Agent job terminal state: `exit_code == 0` → 0; non-zero / cancelled → 5.
- `--wait-timeout` bounds the wait (default 1800s; `0` = unbounded). Timeout
  exits 5 with the last known state.
- Without `--wait`, the command prints the job id and returns 0.

## Destructive commands

`nodes remove`, `deployments delete`, `recipes delete`, `models remove`, and
`import apply`:

- On a TTY without `--yes`: prompt `<action>? [y/N]`; anything but `y`/`yes`
  exits 0 without acting.
- Non-TTY or `--json` without `--yes`: exit 2 naming the flag.
- `models remove` sends `confirm=true`.

## Controller changes

### Bearer authentication

`ui_session_dependency` and `mutation_dependency` gain the fleet token and read
`Authorization`:

- Valid bearer → authenticated; bypasses cookie and CSRF.
- Invalid bearer → 401 (`WWW-Authenticate: Bearer`).
- No bearer → existing behavior (cookie session when enabled, pass-through when
  disabled).
- `/health`, `/api/config`, `/api/login`, and `/v1/*` stay open.
- `/api/session` additionally reports `authenticated: true` for a valid bearer
  (`csrf: null`).

This is additive; browser sessions and the login-disabled default are unchanged.
`docs/security.md` notes that the fleet token now also grants controller
management access, which is equivalent to its existing node-level trust.

### Agent job proxy

New routes, namespaced under nodes to avoid colliding with lifecycle `/api/jobs`:

```
POST /api/nodes/{node_id}/jobs                   # mutation_dep
GET  /api/nodes/{node_id}/jobs                   # session_dep
GET  /api/nodes/{node_id}/jobs/{job_id}          # session_dep
POST /api/nodes/{node_id}/jobs/{job_id}/cancel   # mutation_dep
```

- Start body: `{name, image, command: [...], labels?, volumes?, environment?}`.
- The controller injects required agent labels when absent
  (`spark.fleet.deployment=cli`, `spark.fleet.recipe=cli`,
  `spark.fleet.role=cli`); explicit labels override.
- Proxies through `AgentClient.start_job`, `list_jobs`, `job_status`, and
  `cancel_job`.
- Errors: invalid body → 400, unknown node → 404, agent failure → 502.
- Jobs are ephemeral: not written to the controller jobs table and not published
  on SSE. Status is polled through the proxy.

## `run` behavior

- `--name` defaults to `cli-<8 hex chars>`; the agent's name pattern is
  validated client-side.
- `--volume` and `--env` are repeatable; `--env` parses `K=V`.
- `--label` is repeatable; controller defaults fill the required fleet labels.
- On success prints the job id. With `--wait`, prints state transitions to
  stderr and the final `exit_code` plus captured logs on stdout (JSON: the final
  snapshot).

## Testing

Hermetic tests, no live network; `httpx.MockTransport`, temporary XDG
directories, and a fake clock.

- `tests/test_cli_config.py` — precedence, TOML errors, URL normalization,
  session cache permissions/keying/expiry.
- `tests/test_cli_client.py` — bearer, cookie + CSRF, lazy login retry,
  stale-session clearing, path encoding, error mapping, malformed JSON.
- `tests/test_cli_commands.py` — parser tree, renderers, `status` shape,
  confirmation behavior, `deploy` shortcut.
- `tests/test_cli_jobs.py` — wait polling, new-event filtering, terminal states,
  timeout, unbounded wait.
- `tests/test_controller_auth.py` — bearer valid/invalid, cookie path, login
  disabled, `/events`.
- `tests/test_controller_node_jobs.py` — proxy routes, label injection, error
  mapping.

Acceptance runs: `uv run pytest`, `uv run ruff check`.

## Documentation

- `README.md` — CLI install, configuration, examples, exit codes.
- `docs/cli.md` — full command reference and output/auth details.
- `docs/architecture.md` — CLI surface and agent-job proxy.
- `docs/security.md` — bearer scope on management routes.

## Compatibility

- The CLI ships in the same wheel as the controller and agent, so versions match.
  A missing route surfaces as the controller's 404; `doctor` shows `/api/config`
  fields so an older controller is visible.
- Controller changes are additive; no existing route or response shape changes.

## Risks

- The fleet token gains controller management access. It already grants Docker
  control on every node, so the privilege class is unchanged; documented in
  `docs/security.md`.
- Agent jobs are ephemeral and absent from controller history/SSE. Acceptable for
  v1; recording them as controller jobs is a later enhancement.
- Polling every 2 seconds adds light controller load while waits are active.

## Acceptance criteria

1. Every controller endpoint in the command surface has a CLI command; `--help`
   works at every level.
2. Login-disabled controller: read and mutation commands work without
   credentials; with a token, bearer is used.
3. Login-enabled controller: bearer works without cookies; the password path
   logs in lazily, caches the session, and sends CSRF on mutations.
4. `--json` emits only valid JSON (or NDJSON for streams) on stdout;
   diagnostics go to stderr; exit codes match the table.
5. `run` and `nodes jobs` round-trip against a live agent; `--wait` exits 0 on
   success and 5 on failure or timeout.
6. Destructive commands prompt on a TTY and require `--yes` otherwise.
7. `uv run pytest` and `uv run ruff check` pass; no new runtime dependencies.
