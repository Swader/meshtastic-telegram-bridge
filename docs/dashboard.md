# Channel dashboard: how busy is your mesh?

Meshtastic nodes share one slow radio channel. On LongFast it carries roughly one kilobit per second for everyone in range, and every relay repeats every broadcast. As the channel fills, packets collide and get lost, and above 25% busy, nodes start skipping their own automatic broadcasts. The phone app shows a single number for this. The dashboard records it every minute, keeps a year of it, and shows what fills the channel.

You need a node and an always-on computer next to it, such as a Raspberry Pi, a NAS or a home server. You don't need the Telegram bridge.

## Hand it to an AI agent

Paste this into Claude Code, Codex, Cursor or any agent that can run commands on the computer your node is connected to. Fill in the brackets.

```text
Set up the Meshtastic channel-use dashboard for my node on this machine.
Instructions: https://raw.githubusercontent.com/Swader/meshtastic-telegram-bridge/main/docs/dashboard.md
Read them fully and follow the "Rules for AI agents" section.
My node is connected [by USB to this machine | on Wi-Fi at <its IP address>].
Place label: [a town or district, e.g. Old Town].
Publish to: [only this machine | this web server folder: <path> | a Cloudflare R2 bucket; walk me through creating it].
Show other nodes' names on the page: [yes | no].
```

## What it tells you

- **How busy the channel is**: now, on average, in the busiest hour, and by weekday and hour.
- **What fills it**: node info, positions, telemetry, text messages, repeated copies, your own node's sending, and signals your node couldn't decode (other channels, other people's DMs, collisions).
- **Copies per packet**: how many times your node hears each packet, because every relay repeats it. A high number means many relays close together.
- **How far packets travel**: how many relays (hops) each packet took to reach you.
- **The loudest nodes**: by time on air.
- **Noise floor**: how much interference your node hears. Use it to compare placements.
- **Several places on one page**: compare your node with your friends' nodes, or a city with the coast.

### What to do with it

- **Busy under about 10%:** the mesh has room.
- **Busy between 10% and 25%:** collisions are increasing. Look at what fills the channel before adding more nodes.
- **Busy above 25%:** nodes start dropping their own telemetry, position and node info broadcasts. Over time this decides whether a community stays on LongFast or moves to a faster preset.
- **Your own node is a large share:** an indoor node next to a good rooftop node doesn't need to relay. Give it the `CLIENT_MUTE` role. It still sends and receives, it just stops repeating. One indoor gateway turned out to be over a fifth of the busy time it measured. After the change, its relays dropped to zero.
- **One node dominates the loudest list:** its position or telemetry interval is probably very short. Ask its owner.
- **Many packets arrive from 5–7 hops:** traffic from far away is flooding your area. That's a reason to keep hop limits at the default 3.
- **Moving your node:** the noise floor and the number of nodes heard show right away whether a new spot is better.

To read more:
- [Choosing the right device role](https://meshtastic.org/blog/choosing-the-right-device-role/)
- [How the mesh floods packets](https://meshtastic.org/docs/overview/mesh-algo/)
- [Radio presets](https://meshtastic.org/docs/overview/radio-settings/)

## What it collects

- **Every minute:** the node's own counters. These are channel use, the node's own airtime, noise floor, and packets received, garbled, duplicated and relayed. The request goes to your own node and is answered inside it, so nothing is transmitted. This was verified on firmware 2.7.
- **For every packet your node passes to the app:** the sender, type, number of hops, signal strength, size and time on air. It never stores message text or positions.
- **What gets published:** `stats.json` with totals and the 15 loudest nodes. It includes their IDs, and their names unless you set `STATS_HIDE_NAMES=1`. It also includes your node's ID, name, hardware, firmware and preset, plus the place label you choose. It does not include your location.

## Requirements

- **A Meshtastic node:** tested on firmware 2.7; older firmware may not answer the stats request. It can be on USB, or on Wi-Fi/Ethernet with port 4403 reachable from the computer.
- **The computer:** Linux, macOS or Windows with Python 3.9 or newer. The commands below are for Linux.
- **One connection at a time:** a node serves one network (TCP) client at a time. If you use the phone app over Wi-Fi with the same node, the two will keep pushing each other off. Connect the collector over USB instead, or use a node the phone doesn't use. Over USB, nothing else may use the serial port.
- **Optional:** somewhere to publish. That can be a folder a web server serves, or an S3-compatible bucket. Cloudflare R2's free tier is far more than enough, since the files are a few hundred kilobytes.

## Set it up

### 1. Install

```bash
git clone https://github.com/Swader/meshtastic-telegram-bridge ~/meshtastic-telegram-bridge
cd ~/meshtastic-telegram-bridge
python3 -m venv .venv
.venv/bin/pip install meshtastic requests
```

### 2. Find the node

- **USB:** run `ls /dev/serial/by-id/` and use `serial:/dev/serial/by-id/<the entry>`. Your user needs serial-port access: the `dialout` group on Debian, Ubuntu and Raspberry Pi OS, or `uucp` on Arch. Log out and back in after adding it.
- **Wi-Fi or Ethernet:** use the node's IP address, from the app's Network settings or your router's device list.
- **Check:** `.venv/bin/meshtastic --host <IP> --info` (or `--port /dev/serial/by-id/...`) should print the node's settings. Some boards restart when a serial session closes, which is harmless.

### 3. Try it for a few minutes

```bash
STATS_DB=/tmp/mesh-test.sqlite STATS_OUT_DIR=/tmp/mesh-dash STATS_PUBLISH_S=60 \
  .venv/bin/python mesh_stats.py --node Home=<IP or serial:/dev/...>
```

- The log should say `Home: connected to !xxxxxxxx`.
- After about 20 seconds, `/tmp/mesh-dash` has `stats.json` and `index.html`.
- To view it, run `python3 -m http.server -d /tmp/mesh-dash 8000` and open http://localhost:8000/index.html. Opening the file directly doesn't work, because browsers won't load `stats.json` next to a local file.
- Stop it with Ctrl+C.

### 4. Run it for good

```bash
mkdir -p ~/.config/meshtastic-stats ~/.config/systemd/user
cp stats.env.example ~/.config/meshtastic-stats/env
chmod 600 ~/.config/meshtastic-stats/env
nano ~/.config/meshtastic-stats/env     # STATS_NODES and where to publish
cp systemd/meshtastic-stats.service ~/.config/systemd/user/
systemctl --user daemon-reload
systemctl --user enable --now meshtastic-stats
sudo loginctl enable-linger "$USER"     # keep it running when you are logged out
journalctl --user -u meshtastic-stats -f
```

The unit expects the clone at `~/meshtastic-telegram-bridge`. Edit its two paths if yours is elsewhere. Several nodes go in one line, separated by commas: `STATS_NODES=Home=192.168.1.20,Cabin=serial:/dev/ttyACM0`.

### 5. Publish

Pick one:

- **Only this machine.** Keep `STATS_OUT_DIR` and serve it as in step 3. Nobody else can see or combine it.
- **A web server you already run.** Point `STATS_OUT_DIR` at a folder nginx or Caddy serves. Make sure your user can write to it. Let other pages read it by adding `add_header Access-Control-Allow-Origin *;` (nginx) or `header Access-Control-Allow-Origin *` (Caddy).
- **Cloudflare R2**, no server needed:
  1. In the Cloudflare dashboard, go to R2 and create a bucket, e.g. `mesh-dashboard`.
  2. In the bucket's Settings, turn on public access through the `r2.dev` address ([guide](https://developers.cloudflare.com/r2/buckets/public-buckets/)), or connect a domain you own.
  3. In the same Settings, add a CORS policy: `[{"AllowedOrigins": ["*"], "AllowedMethods": ["GET", "HEAD"], "MaxAgeSeconds": 86400}]`.
  4. In R2's "Manage API tokens", create a token with Object Read & Write on this bucket only ([guide](https://developers.cloudflare.com/r2/api/tokens/)).
  5. Put its values in the env file:
     - `STATS_S3_ENDPOINT=https://<account id>.r2.cloudflarestorage.com`
     - `STATS_S3_BUCKET=mesh-dashboard`
     - `STATS_S3_KEY=<access key id>`
     - `STATS_S3_SECRET=<secret access key>`
     - `STATS_S3_PREFIX=dash/`

  The page is then at `https://<your public address>/dash/index.html`.
- **Another S3-compatible bucket** (Backblaze B2, AWS S3, MinIO): same as R2, plus `STATS_S3_REGION` set to the bucket's region.

Restart after changing the env file: `systemctl --user restart meshtastic-stats`.

### 6. Compare

The page takes `?src=` with a comma-separated list of `stats.json` addresses. Addresses are relative to the page, so `stats.json` means your own:

```text
https://<your address>/dash/index.html?src=stats.json,https://<a friend's address>/dash/stats.json
```

Share your `stats.json` address with your community so others can add you. Each address must allow other sites to read it (the CORS rule in step 5).

## Rules for AI agents

You are setting this up for the person you're working with. Follow the steps above, and:

- **Never change the node's configuration.** No `meshtastic --set`, no `writeConfig`, no role, channel or region changes, no reboots. The collector only reads. If the person asks for a node change, tell them what it does first and let them decide.
- **Never send anything on the mesh.** No test messages, traceroutes or position requests.
- **One client per node.** Stop the service before running `meshtastic --info` against the same node.
- **Ask before:**
  - creating cloud accounts, buckets or API tokens
  - making anything public
  - running `sudo`
  - adding the user to a group
- **Bucket keys** go only into `~/.config/meshtastic-stats/env` (mode 600). Never print them, echo them, or put them on a command line.
- **The place label** should be coarse (a town or district). Never use a street address or coordinates.
- **Verify before reporting success:**
  - `systemctl --user is-active meshtastic-stats` is `active`.
  - The journal shows `connected to !...`.
  - After two minutes, `stats.json` has a gateway with a `latest` entry.
  - If published, `curl -sI <address>/stats.json` returns 200 and an `access-control-allow-origin` header.
- **Finish with:**
  - the page address
  - the `stats.json` address
  - whether other nodes' names are shown
  - how to stop it: `systemctl --user disable --now meshtastic-stats`

## Troubleshooting

- **`Permission denied` on the serial port:** the user isn't in `dialout`/`uucp` yet, or hasn't logged in again since being added.
- **Connected, but the busy figure stays at 0%:** the node hears nothing. Check the antenna (LoRa, not the Wi-Fi/Bluetooth one) and the placement, ideally high and by a window.
- **Connected, but no samples arrive, and `stats.json` has no `latest` entry:** the firmware doesn't answer the stats request. Update it to 2.7 or newer.
- **`Connection refused` or timeouts over Wi-Fi:** another app holds the node's network API, or port 4403 is blocked.
- **The page shows nothing from a friend's address:** their bucket or server lacks the CORS rule.
