# RoboTunnel Agent

Open-source robot-side runtime for managed connectivity, remote debugging and robot operations. [License](LICENSE) · [ReinLatch](https://reinlatch.link)

## Role in ReinLatch

RoboTunnel began as a connectivity and remote operations experiment. [ReinLatch](https://reinlatch.link) focuses on **delegation and revocation of robot control authority**. If an owner revokes a technician’s permission to pan a camera, what happens to a command already in the queue?

This agent is a candidate for a device-side adapter that would check the grant just before dispatch and return a receipt recording acceptance or rejection. Video output, queued work and physical movement require separate observations. These are proposed extensions. Connection authentication alone cannot provide those receipts.

RoboTunnel Agent is the open-source process that runs on your robot. It keeps the robot reachable for operations and debugging, owns the robot-side trust boundary, and hosts the local skill surface used by the CLI and Discord integrations.

For `v0.3.0`, the main job is narrow on purpose: provide a reliable foundation for robot operations in NAT-heavy, unstable field networks, starting from the ROS 2 debug path.

## Why RoboTunnel Agent

ROS 2 remote debugging usually fails in exactly the moments you need it most. The robot is behind NAT, onsite Wi-Fi is weak, SSH drops, forwarded ports drift out of sync, and the tools you actually want to use, like Foxglove, RViz, `ros2 topic`, and structured robot-side diagnostics, stop being dependable.

RoboTunnel takes a different path. The agent runs on the robot, keeps trust and LLM execution local, and lets you run managed sessions from the CLI and team workflows from Discord. Instead of treating operations as raw tunnel plumbing, RoboTunnel adds a robot-side Debug Projection layer and skill surface that stays usable on real-world links.

## Architecture

```text
Developer                               Team
           │                                  │
           │ CLI                              │ Discord
           │ init/list/debug                  │ status/logs/alerts
           │ connect/skill                    │ natural-language ops
           │                                  │
           └──────────┬───────────────────────┘
                      │
                      ▼
           ┌─────────────────────┐
           │  RoboTunnel Platform│
           │  auth · routing     │
           │  signaling · relay  │
           └──────────┬──────────┘
                      │
              Ed25519 + WebRTC/TCP
                      │
                      ▼
           ┌──────────────────────────────────┐
           │   Robot-side Agent               │
           │                                  │
           │  visual_debug    ros2_observe    │  ◄──     Debug Projection
           │  host_debug      monitor         │          (bandwidth-adaptive)
           │                                  │
           │  LLM keys local                  │
           └──────────────────────────────────┘
                      │
           (CLI debug session only)
                      │
           Foxglove · RViz · ROS CLI
```

## Quick Start

### Step 1. Prepare a trusted deployment

The former public download and API hosts have been retired. Older packages and examples can still refer to them. Inspect all endpoint settings before using a token, running an installer or starting the agent. The project website serves documentation only.

Obtain a compatible CLI from your deployment administrator. Configure it for your verified platform before authentication. For a local source build of the agent, run the following in the repository root.

```bash
cargo build --release --bin robotunnel-agent
```

### Step 2. Configure the robot

For a source build, set `api_url` under `[platform]` in your private copy of the [agent configuration](config/agent.toml). The `RT_API_URL` environment variable overrides that field. Replace the example origin with your verified gateway before starting the process.

```bash
export RT_API_URL=https://api.example.org
```

For a managed installation, review the [installer](scripts/install-agent.sh) and copy [its template](scripts/install-agent.config.example) outside the repository. Replace both placeholders in that copy.

```bash
PLATFORM_BASE_URL="https://api.example.org"
AGENT_DOWNLOAD_BASE_URL="https://downloads.example.org/agent"
```

Check the release manifest and its download targets. On reinstall, the installer can also try the saved `api_url` when checking an existing key. Review that value before running the script, even if you set a new platform URL. After reviewing the remaining settings and supplying the required registration details, run `bash scripts/install-agent.sh /path/to/your/install-agent.config` from the repository root.

### Step 3. Start a managed debug session

For `--mode foxglove`, `--launch` opens the Foxglove endpoint for you. If you prefer to attach manually, or you are using a machine without a browser session, run the same command without `--launch`.

```bash
# Verify the robot is online
robotunnel list

# Start a visual debug session
robotunnel debug start <robot> --mode foxglove

# Attach, forward locally, and open the client
robotunnel debug open <robot> --launch
```

At this point your local tools can work against the remote session. `robotunnel connect <robot>` still exists, but it is the expert low-level tunnel path, not the default onboarding flow.

Example output:

```text
$ robotunnel list
ROBOT ID       NAME                      STATUS      CONNECTION   LAST SEEN
21e56bda...    Robot-Lab-01              🟢 Online      tcp         Just now

$ robotunnel debug start Robot-Lab-01 --mode foxglove
Started debug session
  Session ID: dbg_7f3f1d6f
  Mode: foxglove
  Endpoint: available via `robotunnel debug open Robot-Lab-01 --launch`
```

## Debug Projection

Debug Projection is the capability that makes RoboTunnel different from a generic tunnel or VPN.

Instead of only forwarding a raw connection and hoping the network holds, RoboTunnel can create a managed projection session for remote debugging. The agent samples and adapts robot-side data, applies profile or per-topic policy, and exposes a debug endpoint that works with existing tools such as Foxglove and RViz.

### What it is

- A robot-side projection plane for visual and topic-driven debugging.
- A managed session model exposed through `robotunnel debug ...` and the `visual_debug` skill.
- A way to keep debugging usable on constrained links by projecting the data you need instead of naively forwarding everything.

### What it supports today

Current projection/runtime support is strongest for the common ROS 2 debug path:

- `sensor_msgs/msg/Image`
  - Resize / compression-oriented policy via built-in profiles and topic policy overrides.
- `sensor_msgs/msg/PointCloud2`
  - Downsampling-oriented policy such as stride / voxel-style reduction.
- `sensor_msgs/msg/LaserScan`
  - Stride / lower-rate projection for constrained links.
- `tf2_msgs/msg/TFMessage`
  - Forced passthrough guardrail to avoid breaking transform chains.
- Other topics
  - Fall back to relay or throttled handling when a transform is not explicitly supported.

### Built-in profiles and policy

RoboTunnel ships with session profiles for common remote-debug situations:

- `balanced`
- `lidar_low_bw`
- `vision_low_bw`
- `stats_only`
- `compressed_passthrough`
- `compressed_resize`

Use profiles for the fast path:

```bash
robotunnel debug start <robot> \
  --mode foxglove \
  --profile lidar_low_bw \
  --topic /lidar/points \
  --transport tcp_only
```

Override per-topic policy when you need finer control:

```bash
robotunnel debug start <robot> \
  --mode foxglove \
  --topic /camera/image_raw \
  --topic-policy-file ./topic_policy.json
```

Example policy:

```json
{
  "/camera/image_raw": {
    "image_scale": 0.5,
    "max_fps": 8
  },
  "/lidar/points": {
    "point_stride": 4,
    "voxel": 0.10
  },
  "*": {
    "max_fps": 10
  }
}
```

### Foxglove and RViz integration

Foxglove is the default visual path:

```bash
robotunnel debug start <robot> --mode foxglove --profile balanced
robotunnel debug open <robot> --launch
```

For RViz-over-VNC sessions:

```bash
robotunnel debug start <robot> --mode rviz_vnc
robotunnel debug open <robot> --endpoint rviz_vnc --launch
```

For inspection without opening a client yet:

```bash
robotunnel debug status <robot>
robotunnel debug profiles <robot>
robotunnel debug stream <robot> --session-id <sid> --topic /scan --follow
```

## Discord Integration

Discord is the operator/team surface, not the primary README path.

The platform bot can help with:

- robot status and logs
- alert delivery
- monitor / compare style workflows
- natural-language requests that route into structured robot skills

What stays CLI-first:

- interactive debug-session opening
- `robotunnel debug open`
- expert `connect` workflows

The intent is simple: Discord is for team interaction and light-weight operations, while the CLI remains the primary surface for hands-on developer debugging.

## Skills

These are the four robot-side skills most developers will touch first:

- `visual_debug`
  - Starts and manages Debug Projection sessions.
- `ros2_observe`
  - Discovers topics, samples data, and inspects ROS 2 state.
- `host_debug`
  - Checks host health, logs, and shell-level diagnostics.
- `monitor`
  - Captures health snapshots and background alert signals.

There are additional built-ins in the broader product surface, but these four explain most of the first developer journey.

## Security

Trust is a product feature, not a footer note.

- **Local LLM keys**: Provider keys are stored on the robot only, encrypted at rest, and used directly by the robot-side agent.
- **Ed25519 authentication**: Connections use cryptographic challenge-response, not shared passwords.
- **Explicit trust boundary**: The agent uses an allowlist model for client keys by default.
- **Open-source robot edge**: This repository is the robot-side code that runs on the machine.
- **Outbound-first connectivity**: The robot initiates the connection; you do not need to expose inbound ports on the robot.

## Supported Today

`v0.3.0` is intentionally narrow.

- Robot OS: Ubuntu 20.04+ / Debian 11+
- ROS 2: Humble / Iron / Jazzy
- Primary promise: robot operations foundation for ROS 2 robots behind NAT
- Managed sessions require an operator-provided platform and a compatible CLI. The former hosted onboarding service is retired.
- Expert path: `robotunnel connect`

Building the agent alone does not provision the gateway, signaling service or relay.

## Roadmap

| Version | Focus |
|---|---|
| `v0.3.0` | Robot operations foundation that actually works for ROS 2 robots behind NAT |
| `v0.4.x` | Harder Debug Projection sessions, stronger observability, better session quality on weak links |
| `v0.5.x` | Better team workflows through Discord, alerts, and shared operational context |
| `Later` | Fleet-level diagnostics and broader operational workflows after the robot-level debug path is dependable |

## License

Licensed under the [MIT License](./LICENSE).
