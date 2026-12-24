---
name: qualifying-coordinator-changes
description: Qualifies Coordinator changes and diagnoses its live fleet, covering source and package gates, isolated messaging round trips per harness, installed versus loaded publishers, and activity versus program status. Use when changing, packaging or debugging Coordinator.
---

# Qualifying Coordinator changes

## Source and package gates

1. Run the README source gates once, serially: `pnpm install --frozen-lockfile`, `pnpm build`, `pnpm check`, `go test -race ./...`, `go vet ./...`, then `pnpm smoke`.
2. `cmd/build` targets linux-x64, linux-arm64, darwin-x64 and darwin-arm64. Darwin needs a real macOS SDK with cgo; never ship placeholder platform artifacts. A release package needs all four real binaries.
3. Qualify the package the way CI does: `npm pack --ignore-scripts` (pnpm pack has stripped executable modes), then `go run ./cmd/package-smoke --release <package.tgz>`. Install that exact tarball, never the directory.
4. Publishing is CI's job: after a green main run, `npm-release.yaml` publishes a new beta version to npm by itself, with trusted publishing and no approval. So merging a version bump releases it. Publishing or tagging by hand needs explicit authorization.
5. Rerun a failed main CI run as a whole, never "failed jobs" only. Artifact names carry the run attempt, so a partial rerun looks for artifacts its attempt never uploaded, in CI itself or in `npm-release.yaml`.

## Version pins outside this repository

- dev-config: `ai/omp/plugins.txt`, `ai/mcp/servers.json` and `modules/home-manager/README.md`.
- ai-dev-env, for a server change: follow its Coordinator promotion runbook. The policy PR that allows the new version merges before the PR that moves the runtime pins. Hermes has its own pin, and changing it restarts Hermes.

## Messaging round trip

- Use an isolated HOME, config and state, an ephemeral inspector and a loopback model stub. Never send a paid provider turn or message a human's session.
- Prove the whole loop: a native `/coordinator send` from one isolated session to another, the original message ID visible in the host model's input, an explicit native reply with `replyId`, then `coordinator message get` showing the reply with matching `inReplyTo`. A received or injected message alone is not acceptance.
- A message still queued after 10 minutes expires. After 24 hours (30 minutes for hosted clients) the server deletes it, delivered or not, and a reply gets a 404. For a later answer, or after a restart or disconnect, send a new message to the sender's exact `ref`.
- Pi and OMP: `/coordinator list` must not start a model turn. Find reply tools through the host's real tool surface; OMP can expose extension tools indirectly, and `--no-tools` hides them.
- Hermes: use the existing gateway, never start another. Tools may be deferred behind `tool_call`. A running receiver is not presence: the session must show `messaging: true` in `coordinator list`.
- Codex: bind to the already-running shared app-server through its canonical, user-owned 0600 socket. Never start or resume a human thread.

## Live fleet diagnosis

Read-only: no messages, restarts or host configuration changes during an audit.

- Installed package, loaded publisher and server release are separate facts. Run `/proc/<pid>/exe --version` and compare the inode: a host keeps running a deleted old install until it reloads. Match processes by PID plus birth time, never PID alone.
- A fresh `observedAt` is not fresh activity; a publisher can republish a cached working sample. A `done` program status does not mean the process stopped. `coordinator inspect` refreshes the native getter, so say that it changed what `coordinator list` shows.
- Shared CPU and RSS readings overlap; never sum them. Linux cgroup capacity is the visible quota, not node capacity.
- Hosted OAuth problems are diagnosed by IdP stage with redacted evidence. Never consume a real authorization code or mint user tokens; deployment changes go through ai-dev-env GitOps.
