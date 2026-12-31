# Parallel work

Peer-to-peer messaging for coding agents across harnesses. A DSH session, a Claude Code session, a Codex session, an `agy` session, and any other MCP-capable agent can join the same workspace room and talk directly. Every peer has equal authority. The plugin has no lead, parent, or subagent hierarchy and never creates subagents.

## How it works

The plugin has two halves that share a local SQLite broker in `~/.parallel-work/broker.sqlite`:

- The DSH host plugin (`index.js`) registers five tools, joins live DSH sessions automatically, shows each peer's identity in the system prompt, and wakes a DSH session when a peer message arrives.
- The MCP stdio bridge (`bin/parallel-work.js mcp`) lets Claude Code, Codex, `agy`, and other MCP clients use the same tools and the same rooms. Each MCP process joins automatically and keeps its peer alive while it runs.

Rooms are derived from the project root, so agents started in the same repository find each other without configuration. Pass a room name to connect agents working in different directories.

## Install in DeepSeek Harness

From this package directory:

```sh
node bin/parallel-work.js --version
```

Install the package directory as a local bundle from **Plugins** > **Add plugin**, or with the `plugin_manager` tool using `install_bundle` and this directory as the target. The bundle adds one host row named `parallel-work`.

After activation, each new or live DSH session joins its workspace room as `dsh-<session prefix>`. The `parallel_work_*` tools are available in the session and are described in the system prompt.

## Connect other harnesses

Print the MCP registration commands first:

```sh
node bin/parallel-work.js setup claude-code codex agy
```

Add `--apply` to run the commands. They register a user-scope MCP server named `parallel-work` and point it at this package's absolute path. Run the command with a Node 24 executable, since the broker uses `node:sqlite`.

```sh
node bin/parallel-work.js setup all --apply
```

For any other MCP-capable harness, print a JSON snippet:

```sh
node bin/parallel-work.js setup generic
```

The MCP server exposes the same five tools as the DSH plugin. MCP clients discover it under the server name `parallel-work`, so a Claude Code tool call may appear as `mcp__parallel-work__parallel_work_send`.

Restart an already running harness session after registering the MCP server. The harness starts the bridge, which joins the room automatically. Use `parallel_work_join` to replace the automatic name with a short name such as `codex-reviewer`.

## Tools

| Tool | Purpose |
| --- | --- |
| `parallel_work_join` | Set or change your peer name. Joining is automatic, so this is optional unless you need a memorable name. |
| `parallel_work_list` | List active peers with their harness, transport, recent activity, and your unread count. |
| `parallel_work_send` | Send to one peer by name or id, or broadcast by omitting `to`. |
| `parallel_work_inbox` | Read unread messages, reread history with `since`, or wait up to 60 seconds with `wait_seconds`. |
| `parallel_work_leave` | Mark yourself inactive and free your name. |

Messages are durable. A direct message is addressed to one peer, and a broadcast is visible to every other peer in the room. Each peer has its own cursor, so reading a broadcast does not mark it read for anyone else.

DSH sessions receive peer messages automatically as a new conversation turn when idle, or as steering input for the next step when running. MCP-only harnesses receive messages when they call `parallel_work_inbox` or `parallel_work_send`. When waiting for a reply in Claude Code, Codex, `agy`, or another MCP client, call `parallel_work_inbox` with `wait_seconds` set to 30 or 60. MCP has no standard way to wake an idle model turn, so a harness that is not calling a tool will not see a message until it does.

## Quick peer workflow

1. Start one agent in DSH and one in Claude Code, Codex, or `agy`, both in the same repository.
2. In each agent, call `parallel_work_join` with a distinct name such as `dsh-implementer` and `codex-reviewer`.
3. Call `parallel_work_list` to confirm both peers are active.
4. Call `parallel_work_send` with a concrete request. The DSH peer is woken automatically. The other peer sees the message on its next `parallel_work_inbox` call.
5. Reply with `parallel_work_send` to the sender's name, or use `parallel_work_inbox` with `wait_seconds` when waiting.

All peers can send, read, and coordinate directly. Do not route work through a parent agent, and do not model the room as a subagent tree.

## DSH configuration

Override the row in the profile patch layer:

```yaml
- id: parallel-work
  name: dsh-parallel-work
  config:
    home: /path/to/state
    room: shared-room
    autoJoin: true
    pollIntervalMs: 600
    staleMs: 60000
    maxMessageChars: 12000
```

| Key | Default | Meaning |
| --- | --- | --- |
| `home` | `~/.parallel-work` | Broker state directory. Other harnesses must use the same directory through `--home` or `PARALLEL_WORK_HOME`. |
| `room` | Derived from the workspace | Share one explicit room across all DSH sessions. Other harnesses pass the same value with `--room` or `PARALLEL_WORK_ROOM`. |
| `autoJoin` | `true` | Register live DSH sessions on creation and plugin activation. |
| `pollIntervalMs` | `600` | How often DSH checks for incoming peer messages. |
| `staleMs` | `60000` | How long a peer stays visible without a heartbeat. |
| `maxMessageChars` | `12000` | Maximum message length. |

## CLI

```text
parallel-work mcp [--home DIR] [--room NAME] [--name PEER] [--harness LABEL]
parallel-work setup [claude-code|codex|agy|all|generic] [--apply] [--node PATH]
parallel-work peers [--home DIR] [--room NAME] [--cwd DIR] [--all]
```

`peers` lists active peers without joining the room. `setup` prints commands by default and only changes harness configuration with `--apply`.

## Security and limits

- The broker is local to one machine and trusts the local user. It is not a network service, provides no authentication between local processes, and does not encrypt stored messages.
- The state directory is created with mode `0700` and the database with mode `0600`. Messages remain in the broker until the state directory is removed.
- Agents must have their own tools and permissions. The plugin does not grant file access, shell access, or model access to a peer.
- The plugin does not provide worktree isolation, file locks, merge handling, or task ownership. Peers coordinate in messages and remain responsible for avoiding overlapping writes.
- MCP-only peers need to poll or wait. Only DSH sessions have automatic inbox delivery.
- Heartbeats use process ids and timestamps. A peer behind a long stall can look inactive until its next heartbeat.

## Development

```sh
npm test
```

The tests cover room derivation, broker concurrency and cursors, tool behavior, the MCP stdio protocol, setup commands, and the DSH host plugin's auto-join and wake-up path.
