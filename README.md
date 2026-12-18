# spark-fleet

[![CI](https://github.com/Prograde-Labs/spark-fleet/actions/workflows/ci.yml/badge.svg)](https://github.com/Prograde-Labs/spark-fleet/actions/workflows/ci.yml)
[![License: Apache-2.0](https://img.shields.io/badge/license-Apache--2.0-blue.svg)](LICENSE)

Multi-node DGX Spark workload control plane.

A controller on the head Spark owns recipes, deployments, the fleet gateway, and
a dark mission-control UI. Each Spark node runs a small agent that executes
Docker Compose workloads, model-cache operations, log streaming, and telemetry
locally. Agents are the only components with a Docker socket.

## Screenshots

Captured from the mission-control SPA running against synthetic demo data — no
real hosts, addresses, models, or deployments appear in these images.

![Fleet Overview](docs/images/overview.png)

| Deployments | Node Registry |
| --- | --- |
| ![Deployments](docs/images/deployments.png) | ![Node Registry](docs/images/nodes.png) |

| Model Vault | Recipe Editor |
| --- | --- |
| ![Model Vault](docs/images/models.png) | ![Recipe Editor](docs/images/recipes.png) |

![Activity Log](docs/images/activity.png)

## Layout

```
src/spark_fleet/
  shared/      configuration, recipes, rendering, state store, jobs, security
  agent/       per-node API: compose lifecycle, containers, jobs, models, metrics
  controller/  node registry, deployments, gateway, importer, API, wiring
web/           Vue 3 + Vite mission-control SPA
recipes/       example fleet recipes
docs/          architecture, security, and recipe authoring
tests/         pytest suite
```

## Components and ports

| Surface | Host | Port |
| --- | --- | --- |
| Controller API/UI/gateway | head node | `8091` |
| Agent API | each node | `8092` |
| Inference (recipe-declared) | head role node | e.g. `8000`, `8888` |

The controller exposes:

- `/api/*` management endpoints and `/events` SSE telemetry
- `/v1/models` and `/v1/*` inference gateway routes
- the built SPA at `/` when `SPARK_FLEET_WEB_DIST` points at `web/dist`

## Quick start

1. Copy `.env.example` to `.env` and replace `SPARK_FLEET_AGENT_TOKEN=CHANGE_ME`
   with at least 16 URL-safe characters. The same token must be used by the
   controller and every agent; config validation rejects the placeholder. To
   require UI login, also set both `SPARK_FLEET_UI_PASSWORD` and
   `SPARK_FLEET_SESSION_SECRET` (32+ characters).
2. Build and start the controller on the head node:

   ```sh
   docker compose --env-file .env -f compose.controller.yaml up -d --build
   ```

3. Build and start an agent on each node. `SPARK_FLEET_AGENT_NODE_ID` must
   match the id you register in the controller; override it per node (for
   example `spark-02`). `SPARK_FLEET_MODEL_CACHE_HOST_DIR` is the single host
   cache root mounted at `/srv/spark-fleet/hub` inside the agent. Point it at the
   Hugging Face `hub` directory (the one containing `models--*` entries), not
   the cache's parent.

   ```sh
   SPARK_FLEET_AGENT_NODE_ID=spark-01 \
   docker compose --env-file .env -f compose.agent.yaml up -d --build
   ```

4. Register each node in the UI (Nodes → Register node) with its LAN IP, fabric
   IP, and agent URL `http://<lan-ip>:8092`. Then create/load a deployment from a
   recipe or import the old controllers.

The controller image serves the SPA from `/app/web`; the `SPARK_FLEET_WEB_DIST`
environment variable is already set in `compose.controller.yaml`. Host bind
paths are `SPARK_FLEET_DATA_HOST_DIR` (default `./data`) and
`SPARK_FLEET_RECIPES_HOST_DIR` (default `./recipes`, which includes the example
recipes). The controller entrypoint chowns only those top-level directories and
drops to uid 10001. For local development run the API with `uvicorn` and the SPA
with `npm run dev` (Vite proxies `/api`, `/v1`, and `/events` to
`127.0.0.1:8091`).

GPU telemetry requires the NVIDIA container toolkit on the node; the agent
Compose stack requests `gpus: all` so `nvidia-smi` is available for metrics, and
shares the host PID namespace so NVML can see compute-app processes for GB10
residency and compute-memory reporting.

## CLI

The same wheel installs a `spark-fleet` command for operators and agents:

```bash
uv tool install .
# or
pipx install .
```

The CLI reads settings from flags, environment, and `config.toml` (in that
order). The default configuration path is `~/.config/spark-fleet/config.toml`
unless `XDG_CONFIG_HOME` is set. A bearer token (`SPARK_FLEET_AGENT_TOKEN`)
authenticates requests to the controller API and event stream. With UI login
enabled, supply a password to use a cached session instead.

```bash
spark-fleet status
spark-fleet --json nodes list
spark-fleet deployments load dep-1 --wait
spark-fleet run spark-01 --image alpine --wait -- echo hello
spark-fleet events --type job --limit 10
```

Exit codes: 0 success, 1 controller error, 2 usage/configuration/confirmation,
3 network, 4 authentication, 5 job failure/timeout/cancellation. See the
[CLI reference](docs/cli.md) for the full command and configuration reference.

## Development

```sh
uv venv
uv pip install -e '.[dev]'
uv run pytest -v
uv run ruff check .
uv run ruff format --check .

cd web && npm ci && npm test && npm run build
```

Static Compose validation:

```sh
docker compose --env-file .env.example -f compose.controller.yaml config --quiet
docker compose --env-file .env.example -f compose.agent.yaml config --quiet
```

## Cutover from a legacy controller

A cutover replaces the old controllers. Old containers carry
`legacy.*` labels and are invisible to the fleet.

1. Register the fleet nodes (agent URLs on `8092`) and build/start an agent on
   each node.
2. Import or author recipes from the old controllers. The importer is
   conservative: it may skip workloads, conflate alternative configs that share
   a rendezvous port, or fall back to the workload name for served names.
   Review and correct the YAML before use.
3. Stop the old workload containers that the fleet will own. This is the only
   outage; plan it for a maintenance window.
4. Start the new controller on `8091` (or a temporary port for a dry run) and
   create/load the deployment with `primary: true`. Verify `/v1/models`, a
   non-streaming chat, and a streaming chat.
5. Restart the controller once and confirm startup reconciliation leaves the
   deployment loaded. Fleet-labeled containers make this automatic.

Leave the old worker controller running as the rollback path until the fleet has
been stable. To roll back, unload the fleet deployment and restart the old head
controller.

A zero-downtime alternative is to record the running heavy as a loaded
deployment without running Compose (**adoption**). Adopted deployments are not
backed by fleet-labeled containers, so startup reconciliation marks them failed
on the next controller restart. Never load or redeploy an adopted deployment: its
fleet project does not own the running containers, so a load would create
duplicates that collide on GPU memory and ports. See
[docs/architecture.md](docs/architecture.md) for details.

## Recipes

Recipes are YAML files under the controller's recipes directory. A deployment
declares per-node roles, start order, readiness, model, gateway aliases, and
optional prepare jobs. A service declares one light role managed independently.
Example recipes are under `recipes/`. See [docs/recipes.md](docs/recipes.md)
for authoring details.

## Security boundary

This release targets the trusted LAN only. The controller API, UI, gateway, and
agent API are unauthenticated or plain HTTP apart from the shared agent bearer
token and optional UI login. Never expose these ports to the public internet
without authentication and TLS. The controller has no Docker socket; agents
mount only the Docker socket plus narrow data and model-cache paths. See
[docs/security.md](docs/security.md).

## Documentation

- [Architecture](docs/architecture.md)
- [Security and LAN boundary](docs/security.md)
- [Recipe authoring](docs/recipes.md)

## Contributing

Contributions are welcome. See [CONTRIBUTING.md](CONTRIBUTING.md) for local
setup and the checks expected before a pull request, and
[CODE_OF_CONDUCT.md](CODE_OF_CONDUCT.md) for community expectations.

Do not open a public issue for a suspected vulnerability; see
[SECURITY.md](SECURITY.md) instead.

## License

Licensed under the [Apache License, Version 2.0](LICENSE). See [NOTICE](NOTICE)
for attribution.

## Status

The controller, agents, gateway, importer, mission-control UI, packaging,
docs, and example recipes are implemented and covered by the test suite.
GPU smoke tests and image builds run on ARM64 DGX Spark hardware.
