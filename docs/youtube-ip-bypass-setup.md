# YouTube IP Bypass Setup

This document records the PoolBot setup for routing only YouTube-related HTTP
and `yt-dlp` traffic through a trusted Tailscale-reachable server while PoolBot
itself keeps the Oracle VM default route.

This is not a Tailscale exit-node setup. PoolBot uses `YTDLP_PROXY` for the
YouTube client and `yt-dlp` process boundaries only. Discord, PostgreSQL, TTS,
and other PoolBot traffic remain on the host's normal network path.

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

Enable and verify it:

```bash
sudo systemctl daemon-reload
sudo systemctl enable --now poolbot-ytdlp-proxy.service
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
container itself. The documented SSH service intentionally binds only to the
Oracle VM loopback interface, so a bridge container cannot reach it through
`host.docker.internal`. Use a host-network runtime canary, run PoolBot directly
on the host for this loopback tunnel, or provide a separate SOCKS endpoint that
is reachable from the container network and set `YTDLP_PROXY` to that endpoint.
Do not expose the SOCKS port on `0.0.0.0`.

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

## yt-dlp Canary

When PoolBot includes the `yt-dlp` binary, verify that the canary uses the same
proxy value:

```bash
YTDLP_PROXY=socks5h://127.0.0.1:18081 \
  yt-dlp --proxy socks5h://127.0.0.1:18081 \
  --dump-json --no-playlist --skip-download \
  'https://www.youtube.com/watch?v=dQw4w9WgXcQ' >/tmp/poolbot-ytdlp-canary.json
```

PASS condition:

- command exits 0
- `/tmp/poolbot-ytdlp-canary.json` is non-empty JSON
- no direct YouTube request path is used by PoolBot code for metadata, search,
  Innertube, or raw stream execution

Docker runtime canary:

```bash
docker build -t poolbot:music-runtime-qa .
docker run --rm poolbot:music-runtime-qa yt-dlp --version
docker run --rm --network host \
  -e YTDLP_PROXY=socks5h://127.0.0.1:18081 \
  poolbot:music-runtime-qa sh -lc \
  'yt-dlp --proxy "$YTDLP_PROXY" --dump-json --no-playlist --skip-download \
  "https://www.youtube.com/watch?v=dQw4w9WgXcQ" >/tmp/poolbot-ytdlp-canary.json'
```
