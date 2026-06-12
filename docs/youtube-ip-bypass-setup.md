# YouTube IP Bypass Setup

This document records the PoolBot setup for routing only YouTube-related
`yt-dlp` traffic through a trusted Tailscale-reachable server while PoolBot
itself keeps the Oracle VM default route.

This is not a Tailscale exit-node setup. PoolBot uses `YTDLP_PROXY` for the
YouTube metadata and stream `yt-dlp` process boundaries only. Discord,
PostgreSQL, TTS, and other PoolBot traffic remain on the host's normal network
path.

The canonical PoolBot-owned resources are:

| Resource | Canonical value |
| --- | --- |
| systemd service | `poolbot-ytdlp-proxy.service` |
| service file | `/etc/systemd/system/poolbot-ytdlp-proxy.service` |
| SSH host key file | `/home/<local-user>/.ssh/poolbot_tailscale_known_hosts` |
| local SOCKS listen address | `127.0.0.1:18081` |
| PoolBot environment key | `YTDLP_PROXY=socks5h://127.0.0.1:18081` |

Do not keep this tunnel under any legacy service name. If an older service
exists, migrate it to the PoolBot-owned service below and remove the old
service registration.

## Topology

```text
PoolBot on Oracle VM
  |
  | YTDLP_PROXY=socks5h://127.0.0.1:18081
  v
127.0.0.1:18081 on Oracle VM
  |
  | ssh -NT -D 127.0.0.1:18081 <ssh-user>@<tailscale-host>
  v
<tailscale-host> over Tailscale
  |
  v
YouTube / Internet
```

Keep concrete infrastructure values in a private runbook. The repository should
only contain placeholders:

| Item | Value |
| --- | --- |
| Oracle VM direct egress IP | `<oracle-direct-ip>` |
| Proxy egress IP | `<proxy-egress-ip>` |
| Home server Tailscale name | `<tailscale-host>` |
| Home server Tailscale IP | `<tailscale-ip>` |
| Oracle VM local SOCKS port | `127.0.0.1:18081` |
| SSH remote user | `<ssh-user>` |
| PoolBot systemd service | `poolbot-ytdlp-proxy.service` |

## Runtime Scope

`YTDLP_PROXY` is intentionally narrow. PoolBot applies it at the YouTube
runtime boundary:

| PoolBot path | Proxy behavior |
| --- | --- |
| YouTube URL metadata | `yt-dlp --proxy "$YTDLP_PROXY" --remote-components ejs:github --dump-json ...` |
| YouTube search query metadata | `yt-dlp --proxy "$YTDLP_PROXY" --remote-components ejs:github ytsearch1:<query>` |
| YouTube audio stream | `yt-dlp --proxy "$YTDLP_PROXY" --remote-components ejs:github --output - ...` |
| Discord gateway/API | not proxied by this setting |
| PostgreSQL | not proxied by this setting |
| TTS sidecar | not proxied by this setting |

PoolBot does not have a separate Innertube HTTP client in the current runtime
path. Search and metadata resolution are handled through `yt-dlp`, so the same
proxy command-line argument covers direct YouTube URLs and search-based play.

## Oracle VM Service

Create the service at:

```text
/etc/systemd/system/poolbot-ytdlp-proxy.service
```

Service content:

```ini
[Unit]
Description=PoolBot yt-dlp SOCKS proxy via <tailscale-host>
After=network-online.target tailscaled.service
Wants=network-online.target

[Service]
Type=simple
User=<local-user>
Environment=HOME=/home/<local-user>
ExecStart=/usr/bin/ssh -NT -D 127.0.0.1:18081 -o BatchMode=yes -o ExitOnForwardFailure=yes -o ServerAliveInterval=30 -o ServerAliveCountMax=3 -o StrictHostKeyChecking=yes -o UserKnownHostsFile=/home/<local-user>/.ssh/poolbot_tailscale_known_hosts <ssh-user>@<tailscale-host>
Restart=always
RestartSec=5

[Install]
WantedBy=multi-user.target
```

Install or update the service:

```bash
sudo install -m 600 -o <local-user> -g <local-user> \
  /path/to/current/tailscale_known_hosts \
  /home/<local-user>/.ssh/poolbot_tailscale_known_hosts

sudo install -m 644 /path/to/poolbot-ytdlp-proxy.service \
  /etc/systemd/system/poolbot-ytdlp-proxy.service

sudo systemctl daemon-reload
sudo systemctl enable --now poolbot-ytdlp-proxy.service
```

Verify it:

```bash
systemctl is-enabled poolbot-ytdlp-proxy.service
systemctl is-active poolbot-ytdlp-proxy.service
systemctl status --no-pager poolbot-ytdlp-proxy.service
ss -ltnp | rg ':18081|State'
```

PASS condition:

- service is `enabled`
- service is `active`
- `ss` shows `127.0.0.1:18081`
- `ss` does not show `0.0.0.0:18081`

The service should run as the local PoolBot runtime user. It should not require
interactive SSH prompts. `BatchMode=yes`, `StrictHostKeyChecking=yes`, and the
PoolBot-specific host key file are part of the safety contract.

## SSH Host Key File

Use a PoolBot-specific host key file to avoid changing the user's default
`known_hosts` behavior:

```text
/home/<local-user>/.ssh/poolbot_tailscale_known_hosts
```

Expected permission:

```text
-rw------- <local-user> <local-user>
```

The file should contain host keys for both:

| Target | Purpose |
| --- | --- |
| `<tailscale-host>` | Tailscale MagicDNS name |
| `<tailscale-ip>` | Tailscale IP fallback |

If host keys change, investigate before replacing this file. Blindly refreshing
host keys weakens the main protection provided by `StrictHostKeyChecking=yes`.

## PoolBot Environment

PoolBot reads this value directly from the environment:

```dotenv
YTDLP_PROXY=socks5h://127.0.0.1:18081
```

Use `socks5h`, not `socks5`, so hostname resolution also happens through the
proxy path. If `YTDLP_PROXY` is unset or blank, PoolBot will contact YouTube
from the Oracle VM direct egress IP.

PoolBot does not use the reference bot's `DEBUG_MODE` flag. Avoid enabling any
Discord debug setting that prints identify payloads or bot tokens.

For Docker, remember that `127.0.0.1` inside a bridge-network container is the
container itself. The Compose runtime defines `host.docker.internal` through the
Docker host gateway, so container runs may use:

```dotenv
YTDLP_PROXY=socks5h://host.docker.internal:18081
```

That only works when the SOCKS endpoint is bound to an interface reachable from
Docker containers. The documented SSH service intentionally binds only to the
Oracle VM loopback interface, so a bridge container cannot reach that exact
service. Use a host-network runtime canary, run PoolBot directly on the host for
this loopback tunnel, or provide a separate SOCKS endpoint that is reachable from
the container network and set `YTDLP_PROXY` to that endpoint. Do not expose the
SOCKS port on `0.0.0.0`.

If a container can resolve the proxy host but `yt-dlp` reports `No route to
host`, check the host firewall before changing PoolBot code. For UFW/iptables
setups with a default-drop INPUT policy, allow only the active Compose bridge
interface and SOCKS port, for example:

```bash
sudo iptables -I INPUT 1 \
  -i <compose-bridge-interface> \
  -p tcp -d <compose-bridge-gateway-ip> --dport 18081 \
  -j ACCEPT
```

## Migrating From Legacy Tunnel

Use this section only when the Oracle VM already has a working legacy-named
SOCKS tunnel and PoolBot should become the sole owner.

1. Copy the existing trusted host key file into the PoolBot-owned path:

```bash
sudo install -m 600 -o <local-user> -g <local-user> \
  /home/<local-user>/.ssh/<old-reference-bot-known-hosts> \
  /home/<local-user>/.ssh/poolbot_tailscale_known_hosts
```

2. Create `/etc/systemd/system/poolbot-ytdlp-proxy.service` with the PoolBot
   service content from this document.

3. Reload systemd and switch ownership of the live tunnel:

```bash
sudo systemctl daemon-reload
sudo systemctl disable --now <old-service-name>.service
sudo systemctl enable --now poolbot-ytdlp-proxy.service
```

4. Remove the old legacy registration after PoolBot is active:

```bash
sudo rm -f /etc/systemd/system/<old-service-name>.service
sudo rm -f /home/<local-user>/.ssh/<old-reference-bot-known-hosts>
sudo systemctl daemon-reload
```

5. Verify the old registration is gone and PoolBot owns the listener:

```bash
test ! -e /etc/systemd/system/<old-service-name>.service
test ! -e /home/<local-user>/.ssh/<old-reference-bot-known-hosts>
systemctl is-enabled poolbot-ytdlp-proxy.service
systemctl is-active poolbot-ytdlp-proxy.service
ss -ltnp | rg ':18081|State'
```

PASS condition:

- the legacy service file is absent
- the legacy-specific host key file is absent
- `poolbot-ytdlp-proxy.service` is `enabled`
- `poolbot-ytdlp-proxy.service` is `active`
- only `127.0.0.1:18081` is listening for the SOCKS proxy

Do not remove the remote SSH account, Tailscale connectivity, or remote SSH
server configuration unless PoolBot has another trusted proxy endpoint.

## Remote Server Checks

Run this from the Oracle VM:

```bash
ssh -o BatchMode=yes \
  -o StrictHostKeyChecking=yes \
  -o UserKnownHostsFile=/home/<local-user>/.ssh/poolbot_tailscale_known_hosts \
  <ssh-user>@<tailscale-host> \
  'hostname; whoami; tailscale ip -4; curl -4 -s --max-time 10 https://ifconfig.me'
```

Expected core values:

```text
<tailscale-host>
<ssh-user>
<tailscale-ip>
<proxy-egress-ip>
```

## Proxy IP Verification

Compare direct and proxied egress:

```bash
printf 'DIRECT_IP='
curl -4 -s --max-time 10 https://ifconfig.me
printf '\nPROXY_IP='
curl -4 -s --socks5-hostname 127.0.0.1:18081 --max-time 15 https://ifconfig.me
printf '\n'
```

Expected current values:

```text
DIRECT_IP=<oracle-direct-ip>
PROXY_IP=<proxy-egress-ip>
```

The two values must differ. If they are the same, YouTube bypass is not active.

When recording evidence in repository files, avoid storing the concrete IP
addresses. A private runbook may store them; the public repository should keep
only placeholders or hashes.

## yt-dlp Canary

When PoolBot includes the `yt-dlp` binary, verify that the canary uses the same
proxy value:

```bash
YTDLP_PROXY=socks5h://127.0.0.1:18081 \
  yt-dlp --proxy socks5h://127.0.0.1:18081 --remote-components ejs:github \
  --dump-json --no-playlist --skip-download \
  'https://www.youtube.com/watch?v=dQw4w9WgXcQ' >/tmp/poolbot-ytdlp-canary.json
```

PASS condition:

- command exits 0
- `/tmp/poolbot-ytdlp-canary.json` is non-empty JSON
- no direct YouTube request path is used by PoolBot code for metadata, search,
  or raw stream execution

The Docker runtime image also installs checksum-pinned Deno because current
`yt-dlp` builds can use a JavaScript runtime for YouTube player/signature
interpretation. PoolBot passes `--remote-components ejs:github` so yt-dlp may
download the Deno EJS challenge solver component it requested in production
logs. This satisfies the runtime/component dependency; it does not bypass
YouTube bot-verification or cookie challenges.

Docker runtime canary:

```bash
docker build -t poolbot:music-runtime-qa .
docker run --rm poolbot:music-runtime-qa yt-dlp --version
docker run --rm --network host \
  -e YTDLP_PROXY=socks5h://127.0.0.1:18081 \
  poolbot:music-runtime-qa sh -lc \
  'yt-dlp --proxy "$YTDLP_PROXY" --remote-components ejs:github --dump-json --no-playlist --skip-download \
  "https://www.youtube.com/watch?v=dQw4w9WgXcQ" >/tmp/poolbot-ytdlp-canary.json'
```

PoolBot also has an env-gated live canary for the full bot playback path. Run
it only on a host where the runtime image is built and the local SOCKS service
is active:

```bash
YTDLP_PROXY=socks5h://127.0.0.1:18081 \
POOLBOT_MUSIC_LIVE_YTDLP_CANARY=true \
PKG_CONFIG_PATH=/home/<local-user>/.local/lib/pkgconfig \
go test ./internal/bot -run TestPlayMusicTrackLiveYtDlpProxyCanary -count=1 -v
```

PASS condition:

- the test exits 0
- the log includes `LIVE_YTDLP_PROXY_CANARY_FRAMES=<n>`
- `<n>` is greater than 0

## Troubleshooting

| Symptom | Likely cause | Check |
| --- | --- | --- |
| `poolbot-ytdlp-proxy.service` is inactive | SSH tunnel failed to start | `systemctl status --no-pager poolbot-ytdlp-proxy.service` |
| service restart loop | host key mismatch or SSH auth failure | `journalctl -u poolbot-ytdlp-proxy.service -n 80 --no-pager` |
| `ss` shows `0.0.0.0:18081` | unsafe bind address | fix `-D 127.0.0.1:18081` and restart |
| direct and proxy IP match | traffic is not using the tunnel | verify `YTDLP_PROXY` and `--proxy` canary |
| Docker canary cannot reach proxy | bridge container sees its own loopback | use `--network host` or a container-reachable proxy endpoint |
| `yt-dlp` works but PoolBot fails | runtime image or env differs from shell | check bot service env and run the PoolBot live canary |

## Security Invariants

- Keep the SOCKS proxy bound to `127.0.0.1`; never expose it on all interfaces.
- Use `socks5h` so DNS resolution follows the proxy path.
- Keep credentials out of `YTDLP_PROXY`; PoolBot rejects proxy URLs with userinfo.
- Keep concrete IPs, hostnames, and private runbook values out of repository
  docs unless the repository is intentionally private for that operational data.
- Keep the PoolBot tunnel service independent from reference bot projects.
