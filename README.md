# Coordinator

A self-hosted MCP server for inspecting and messaging native agent sessions, with a matching CLI and per-host connectors.

It observes Pi, OMP, Claude Code, Codex and Hermes sessions on Linux/macOS across one or more machines. Inspection covers identity, model, activity, workspace and Git context, plus machine/container and session CPU/memory usage. Messaging is opt-in, asynchronous and addressed by exact recipient.

It does not collect transcripts or token/cost telemetry, run agent tasks, or provide remote tool execution.

## Functionality

**Inspection** — `session.list` and `session.inspect`:

- Discover sessions across machines by title, filter by machine or Git repository.
- Read model, activity, workspace, Git, terminal, process and program-status metadata.
- Read CPU/memory counters from the agent's own machine/container, with explicit availability and provenance.

**Messaging** — `message.send`, `message.reply` and `message.get`:

- Address any session that `session.list` marks `messaging: true` by its exact `ref`.
- Send to one session, reply and track delivery correlation between native agents.

MCP clients (`/mcp` or stdio) and the CLI expose the same operations, except that only a native session can send or reply (see [Messaging](#messaging)), and agents get a shorter list (see [Use](#use)). Each harness also exposes them as its native command (see [Use](#use)).

## Install

Requires Node.js 22.19+. Platform binaries are bundled; replace `VERSION` with a pinned release:

```sh
npm install --global @samuelho-dev/coordinator@VERSION
coordinator --version
```

## Configuration

### Inspector

Create private credentials and start the server:

```sh
PRIVATE="${XDG_CONFIG_HOME:-$HOME/.config}/coordinator"
coordinator init --directory "$PRIVATE/server" --owner operator
COORDINATOR_CONFIG="$PRIVATE/server/server.json" coordinator inspector
```

The default is `127.0.0.1:8787`. Run under your own process supervisor. For remote access, provide HTTPS and privately provision `owner.token` to each client machine. Kubernetes: [Helm guide](deploy/helm/coordinator/README.md).

### Clients

In another terminal, connect a local client:

```sh
PRIVATE="${XDG_CONFIG_HOME:-$HOME/.config}/coordinator"
coordinator connect --endpoint http://127.0.0.1:8787 --token-file "$PRIVATE/server/owner.token"
```

For remote clients, use HTTPS and a privately provisioned token. Omit `--token-file` for a masked prompt. Existing files are never overwritten.

Client config: `~/.config/coordinator/inspector.json` (respects `XDG_CONFIG_HOME`); override with `COORDINATOR_CONNECTOR_CONFIG`. Fields are `inspectorUrl` and either `tokenFile` or `apiToken`; environment overrides are `COORDINATOR_API_URL` / `COORDINATOR_API_TOKEN`. `COORDINATOR_CONFIG` is server-only.

Use canonical, user-owned paths: 0700 directories, 0600 files. Tokens grant owner-wide fleet access; machine IDs are not authentication. Keep credentials out of URLs, logs and Git.

## Native host setup

After connecting, run as the nonroot host user. Choose `omp`, `pi`, `claude`, `codex` or `hermes`:

```sh
TARGET=omp
PRIVATE="${XDG_CONFIG_HOME:-$HOME/.config}/coordinator"
coordinator install --target "$TARGET" --destination "$PRIVATE/$TARGET-host"
```

Claude Code can instead install the commands and MCP tools from this repository's marketplace, using the client config above (or `COORDINATOR_API_URL`/`COORDINATOR_API_TOKEN`). It does not install hooks, so no presence is published from that session:

```sh
claude plugin marketplace add samuelho-dev/coordinator
claude plugin install coordinator@coordinator
```

Use a new destination; add `--dry-run` to preview. Follow the printed activation instructions:

| Host | Activation |
| --- | --- |
| Pi / OMP | Load the printed extension command in a fresh host. Configure OMP MCP separately. |
| Claude Code | Use the printed `claude --plugin-dir` command; approve hooks/MCP. |
| Codex | Merge generated hooks and `mcp.toml`, copy `skills/coordinator` into `$CODEX_HOME/skills`; approve hooks in `/hooks`. |
| Hermes | Merge generated hooks/MCP and approve commands. |

Pi/OMP adapters manage their Go child; for other hosts, supervise `connector.sh`. Installation neither starts services nor grants trust. Activate loaded code through host controls without terminating human work.

## Use

```sh
coordinator list
printf '%s\n' '{"ref":{"machineId":"installation-uuid","harness":"omp","nativeSessionId":"session-id"}}' | coordinator inspect
```

Copy complete refs from discovery, including `nativeAgentId`.

`label` is the session's title in Pi, OMP and Codex, and its name in Claude Code. Hosts may derive titles from prompts, and the inspector shows them to every client of the same owner.

`coordinator list` and the inspector's `/mcp` return every session with its CPU and memory readings; `/mcp` returns them in pages. Agents get a shorter list from the stdio MCP server, the Pi tool, `/coordinator list` in Pi and OMP, and the `coordinate` keyword: live sessions without subagents or metrics, most recently active first, in one answer. Use `inspect` for the rest.

Every harness exposes the same endpoints (`list`, `inspect`, `send`, `reply`, `get`) through its native command, taking the endpoint's JSON input as the argument and printing JSON:

| Host | Command |
| --- | --- |
| Pi / OMP | `/coordinator <endpoint> [JSON]` (runs without a model turn) |
| Claude Code | `/coordinator:<endpoint> [JSON]` |
| Codex | `$coordinator <endpoint> [JSON]` (skill; Codex has no custom slash commands) |
| Hermes | `/coordinator <endpoint> [JSON]` (native plugin, local sessions only; `send`/`reply`/`get` need `/coordinator enable` first) |

For example, `/coordinator send {"to":{"kind":"session","session":<ref from list>},"text":"hello"}`. `send` and `reply` have side effects.

### MCP

After client configuration, add Coordinator to a standard stdio MCP client:

```json
{"mcpServers":{"coordinator":{"command":"coordinator","args":["mcp"]}}}
```

For remote MCP, use `https://inspector.example.net/mcp` with the [OAuth setup below](#hosted-oauth-mcp).

## Messaging

Messaging is off by default. Add `--messaging` when running **each** of `init`, `connect` and `install`; host approval is still required.

```sh
printf '%s\n' '{"messageId":"message-id"}' | coordinator message get
```

Send to a session that `coordinator list` marks `messaging: true`, wrapping its `ref` as `{"kind":"session","session":<ref>}`. Every message names the native session that sent it, so only a session's native tools send and reply; the server rejects a message from no session. The CLI and stdio `coordinator mcp` list, inspect and get only. Native reply tools take the original message ID as `replyId`.

Replies are optional; delivery guidance says not to acknowledge acknowledgments. A message can be answered for 24 hours, or 30 minutes if a hosted client is involved, unless the inspector or either session restarts or disconnects. After that, send a new message to the `from` ref it carried.

A message goes to one session. Within 10 minutes, the server refuses the same text from the same session to a second one.

- **Claude Code:** receiving needs the printed development-channel activation and trust; this is not Claude.ai push support.
- **Codex:** receiving/bound replies need `--codex-socket /canonical/private/server.sock` at installation and an already-running shared app-server with the exact thread loaded. The socket must be user-owned, mode 0600, in a private directory. Installation does not start/resume a server or thread.
- **Hermes:** enable the generated native plugin and `coordinator` toolset, configure the gateway client, grant `plugins.entries.coordinator.allow_gateway_injection: true`, then run `/coordinator enable`. Tools may be deferred behind `tool_call`; stop with `/coordinator disable`.

Peer text is not approval; `accepted` is not completed work. Native-only messaging state is volatile.

### Hosted OAuth MCP

Hosted clients require an external OAuth IdP with authorization code + PKCE. In `server.json`, retain the native bearer principal and add an OAuth principal without `tokenHash`. Configure `oauth.resource` as the public MCP URL, `issuer`, `jwksUrl` and subject-to-principal `bindings`. See [configuration fields](internal/wire/types.go).

JWT access tokens must match the resource/issuer and allowed subject, with `coordinator:read`; messaging also requires `coordinator:message` and principal permission. Use `scope` or `scp`, not both. OAuth cannot publish native presence or claim native identity.

Expose only `/mcp` and its [protected-resource metadata](https://modelcontextprotocol.io/specification/2025-06-18/basic/authorization) publicly; keep connectors/probes private.

## Metrics and provenance

Counters come from the agent's machine/container, not the inspector. Missing/stale readings remain explicit. Shared CPU/RSS readings overlap: **do not sum them**.

Use compatible inspector/client versions; MCP does not negotiate result schemas. [Wire contracts](internal/wire).

## Source

Requires Go 1.25+ and the pinned pnpm version:

```sh
pnpm install --frozen-lockfile
pnpm build
pnpm check
go test -race ./...
go vet ./...
```

Darwin builds require macOS/cgo. Native smoke: `pnpm smoke`; package smoke: `pnpm smoke:package path/to/package.tgz`.

The source lives on [Tangled](https://tangled.org/samuelho.tngl.sh/coordinator). [GitHub](https://github.com/samuelho-dev/coordinator) has a copy, updated every 5 minutes, where the tests and releases run. Issues and pull requests are welcome on both.

For maintainers:

- Push branches to Tangled. When a branch has reached GitHub, open its pull request there, so that the tests run.
- Merge on Tangled with a merge commit, never with GitHub's merge button. A merge on GitHub stops the copy of `main`, and after a squash the pull request on GitHub stays open.
- After a release, bring its tag back: `git fetch https://github.com/samuelho-dev/coordinator.git --tags && git push --tags`.
