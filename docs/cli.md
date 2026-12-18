# spark-fleet CLI

`spark-fleet` is a command-line client for the controller HTTP API. It ships
in the same Python wheel as the controller and agent.

## Install

From the repository root, with Python 3.12 or later:

```bash
uv tool install .
# or
pipx install .
```

## Configuration

Precedence: flags > environment > `config.toml` > defaults. Put global flags
before the command, as in `spark-fleet --json nodes list`.

| Setting | Flag | Environment | TOML key | Default |
| --- | --- | --- | --- | --- |
| Controller URL | `--url` | `SPARK_FLEET_CONTROLLER_URL` | `url` | `http://127.0.0.1:8091` |
| Bearer token | `--token` | `SPARK_FLEET_AGENT_TOKEN` | `token` | — |
| UI password | `--password` | `SPARK_FLEET_UI_PASSWORD` | — | — |
| HTTP timeout | `--timeout` | — | `timeout` | 30 seconds |
| Job wait timeout | `--wait-timeout` | — | `wait_timeout` | 1800 seconds (`0` = unbounded) |
| JSON output | `--json` | — | `json` | false |
| Auto-confirm | `--yes` | — | `yes` | false |
| Config path | `--config` | `SPARK_FLEET_CONFIG` | — | `$XDG_CONFIG_HOME/spark-fleet/config.toml` |

`XDG_CONFIG_HOME` defaults to `~/.config` when unset. An explicitly selected
config file must exist. Unknown keys or invalid settings are rejected with exit
code 2. If the file contains a `token`, keep its permissions at `0600`.

## Authentication

1. **Bearer** — the configured token is sent as `Authorization: Bearer <token>`.
   The controller accepts it in place of cookie and CSRF checks on `/api/*`
   routes that require authentication and on `/events`. An invalid or
   malformed `Authorization` header on those routes is rejected with HTTP 401
   and `WWW-Authenticate: Bearer`, even when UI login is disabled. The gateway
   (`/v1/*`) does not use this authentication, and `/api/login` still requires
   the UI password. `/api/config` is public.
2. **Session** — without a bearer token, the CLI uses a cached UI session
   cookie and includes `X-CSRF-Token` on mutations.
3. **Lazy login** — if a request returns HTTP 401 and a password is available
   without a bearer token, the CLI logs in, caches the session, and retries once.
   Use `spark-fleet login` to log in explicitly with the configured UI password.
4. **Open** — without credentials, protected routes are available when UI login
   is disabled.

Sessions live in `$XDG_CONFIG_HOME/spark-fleet/session.json` (mode `0600`),
keyed by controller URL. The CLI does not cache passwords. A successful
`logout` removes the session entry.

## Output

- By default, the CLI prints plain text.
- `--json` usually prints the controller response as JSON. For example,
  `login` includes `csrf` and a bodyless `logout` prints `null`.
- `status` combines `url`, `auth`, `config`, `nodes`, `deployments`, `jobs`,
  and `gateway`. If the gateway returns a controller error such as HTTP 503,
  `status` puts `{"error": ...}` in `gateway` (or prints the error in text
  mode) and exits 0 if the rest of the snapshot succeeded. Gateway
  authentication and network failures still exit 4 and 3, respectively.
  `doctor` and `models download --wait` also emit CLI-defined JSON aggregates.
  `doctor` combines the controller health, configuration, and session
  responses with local configuration and session information.
- `nodes show --json` prints the full `/api/nodes` response; the requested
  node is filtered only in text mode.
- With `--json`, `nodes logs --follow` and `deployments logs --follow` emit
  NDJSON objects of the form `{"line": ...}`. `events` emits
  `{"type": ..., "data": ..., "ts": ...}`, where `ts` is the receive time
  in Unix seconds. Events with no `data` field are ignored, and the default
  event type is `message`. If the data is not valid JSON, it is wrapped as
  `{"raw": ...}`. The two log streams and `events` flush each line as it is
  printed in either output mode.
- Errors reported by the CLI go to stderr. With `--json`, handled errors
  also print a `{"error": ..., "status": ...}` object to stdout, where
  `status` is the CLI exit code. Parser usage errors are printed to stderr.

## Exit codes

| Code | Meaning |
| --- | --- |
| 0 | Success |
| 1 | Controller error |
| 2 | Usage, invalid configuration, or missing confirmation |
| 3 | Controller unreachable or network failure |
| 4 | Authentication failure |
| 5 | Job failed, was cancelled, or timed out; also a per-node submission error with `models download --wait` |

## Commands

```text
spark-fleet [global flags] <command> ...

status
login | logout | doctor

run <node> --image IMG [--name N] [--volume V ...] [--env K=V ...]
    [--label K=V ...] [--wait] -- <argv ...>

nodes        list | show <id> | remove <id> | check <id>
             add --id ID --display-name NAME --lan-ip IP --fabric-ip IP
                 --agent-url URL [--disabled]
             update <id> [--display-name NAME] [--lan-ip IP] [--fabric-ip IP]
                 [--agent-url URL] [--enable | --disable]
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
             [--root PATH] [--allow-pattern PATTERN ...] [--wait] |
             remove <repo> --node N [--root PATH]
             jobs list [--node N] | jobs show <node> <job> |
             jobs cancel <node> <job>
jobs         list [--limit N] | show <id> | wait <id> | cancel <id>
metrics      node <id> [--since TS] [--until TS] [--limit N] |
             inference <deployment> [--since TS] [--until TS]
settings     list | set <key> <value>
gateway      models
events       [--type PREFIX] [--limit N] [--duration S]
import       plan --source NODE_ID=URL [--source NODE_ID=URL ...] |
             apply --source NODE_ID=URL [--source NODE_ID=URL ...]
```

Notes:

- `deploy` creates a deployment from a recipe and loads it. If the controller
  reports a name conflict, the CLI exits 1 and points to `deployments load` or
  `deployments redeploy`.
- `recipes validate` sends `{"yaml": <text>}`. `recipes put` writes the YAML
  under the given name, which the controller checks against the recipe name.
  Use `-` to read the YAML from stdin.
- `recipes swap-model` previews by default; `--apply` persists. When
  `--served-name` is omitted, the CLI reads the current served name from the
  recipe.
- `models download` sends `allowPatterns` from repeated `--allow-pattern`
  options.
- `nodes remove`, `deployments delete`, `recipes delete`, `models remove`, and
  `import apply` prompt on an interactive terminal in text mode. In JSON mode
  or with non-interactive stdin, set the global `--yes` flag before the command
  (for example, `spark-fleet --yes import apply --source x=http://old`) or
  set `yes = true` in the config. After confirmation, `import apply` sends
  `confirm: true` to the controller. Job cancellation commands do not prompt.
  In particular, `import apply` prompts on a TTY in text mode and requires
  `--yes` (or the configured equivalent) otherwise.
- `events --type` matches an event type prefix. `--limit` must be positive
  and counts matching events. `--duration` sets a stream deadline in seconds
  and bounds idle reads.

## Job waiting

`deployments load`, `deployments unload`, `deployments redeploy`, `deploy`,
`models download`, and `run` accept `--wait`. `jobs wait <id>` always waits.
The CLI polls every two seconds, reports new events or state changes to stderr,
and exits 0 on success or 5 on job failure, cancellation, or timeout.
The global `--wait-timeout` sets the polling budget for each job (`0` = unbounded).

In JSON mode, `jobs wait`, the deployment actions with `--wait`, and
`deploy --wait` print the full final `/api/jobs/{id}` response (`job` and
`events`). `run --wait` prints the final agent job response.
`models download --wait` prints an aggregate with `jobs` (terminal jobs paired
with node IDs) and `errors` (per-node submission errors and wait
timeouts). It continues to later jobs after a timeout and exits 5 if any job
fails, is cancelled, or times out, or if a per-node submission error was
reported.

## Arbitrary commands

`run` starts a one-shot container on a node through the controller's
`/api/nodes/{node_id}/jobs` proxy. Supply at least one command argument after
`--`. The CLI passes the argument list after `--` verbatim to the job without
invoking a shell. The default job name is `cli-` followed by eight random hex
digits. The controller injects its default `spark.fleet.*` labels when absent;
`--label` can override them.

These are ephemeral agent jobs. Use `nodes jobs` to inspect them; they do not
appear in controller job history or the controller event stream.
