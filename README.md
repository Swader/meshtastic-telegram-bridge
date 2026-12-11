# meshtastic-telegram-bridge

Chat with a [Meshtastic](https://meshtastic.org) mesh from Telegram while you are away from your radio.

The bridge connects to a Meshtastic node (USB or Wi-Fi) and to a Telegram bot. In a Telegram group with Topics turned on, it keeps one topic per conversation:

- **📢 LongFast**: the public channel, one topic for each enabled channel.
- **✉️ \<name\>**: one topic for each person who sends you a direct message, or whom you message.
- **🛰 Gateway**: notices when the radio has been unreachable for a while.

Anything you write in a topic goes out to that channel or person. Replies, reactions, mentions and media go both ways as far as the mesh allows.

It is one Python file plus small helpers, runs as a systemd user service, and is configured entirely through environment variables.

## Features

- **Topics:** one topic per channel and per DM partner. DM topics are created on the first message either way.
- **Replies:** reply to a message in Telegram and it goes out as a Meshtastic reply. Mesh replies show as Telegram replies. Reply with `/dm <text>` to answer the sender privately.
- **Delivery marks** on your messages: ✍ handed to the radio, 👌 relayed or delivered, 👎 nobody picked it up.
- **Reactions:** mesh emoji reactions become Telegram reactions. A bot may set only one reaction per message, from Telegram's fixed set, so close emoji stand in for missing ones. A line under the message lists who reacted with what.
- **Message headers:** each channel message shows its sender, how many relays (hops) it took, and the signal-to-noise ratio if it was heard directly.
- **Mentions:** a channel message naming your node, or replying to it, tags you in Telegram. Telegram notifies you of a tag even in a muted topic.
- **Media:** photos, videos, voice messages and files are stripped of location and other metadata, uploaded to an S3-compatible bucket, and sent to the mesh as short links. This is optional.
- **Several gateways:** nodes in different places can share one group. Each place gets its own topics, and a reply goes out from the gateway that heard the original.
- **Channel dashboard:** a public page showing how busy the radio channel is at each gateway, what fills it, how far packets travel and which nodes are loudest. It keeps months of history, and others can run their own and compare. It also runs without Telegram: [set it up for your node](docs/dashboard.md), or hand that page to an AI agent.
- **Remote nodes:** `node_relay.py` serves a node plugged into another machine (USB or the same LAN), so one bridge can serve nodes in several places.
- **Reconnects** to the node and to Telegram on its own. It finds a node whose IP changed by scanning the LAN for its node ID, and posts in 🛰 Gateway only about outages longer than a few minutes.

## Requirements

- A Meshtastic node the bridge can reach over its API: on USB serial, or on Wi-Fi (TCP port 4403). It is tested with firmware 2.7 on Seeed XIAO ESP32-S3 + Wio-SX1262 kits.
- A Linux machine that stays on, with systemd. Tested with Python 3.14 and the `meshtastic` Python package 2.7.
- Optional: `ffmpeg`, which media uploads need to strip metadata from audio and video.
- A Telegram bot from [@BotFather](https://t.me/BotFather).

## Install

```bash
git clone https://github.com/Swader/meshtastic-telegram-bridge.git ~/meshtastic-telegram-bridge
cd ~/meshtastic-telegram-bridge
python3 -m venv .venv
.venv/bin/pip install -r requirements.txt
mkdir -p ~/.config/systemd/user
cp systemd/meshtastic-telegram.service ~/.config/systemd/user/
systemctl --user daemon-reload
loginctl enable-linger "$USER"   # start at boot, without a login
```

Then link Telegram:

```bash
.venv/bin/python setup_telegram.py <your node ID, e.g. 1a2b3c4d>
```

The script asks for the bot token with hidden input. It then tells you how to set up the group:

1. Create a group and add the bot.
2. Turn on Topics.
3. Make the bot an admin with *Manage topics*.
4. Send `/link` in the group.

It checks those settings and saves the token and chat ID to `~/.config/meshtastic-telegram/env` (mode 600). Then it starts the service. A private chat with the bot works too: send `/link` to it directly. Everything then shares that one chat, and plain text goes to the primary channel.

Add any other settings below to the same file, then restart the service:

```bash
systemctl --user restart meshtastic-telegram
journalctl --user -u meshtastic-telegram -f
```

`env.example` lists every setting.

## Settings

All of these go in `~/.config/meshtastic-telegram/env`.

| Name | Meaning |
|---|---|
| `TG_TOKEN`, `TG_CHAT_ID` | The bot token and the linked chat. Written by `setup_telegram.py`. |
| `MESH_NODE_ID` | The gateway node, e.g. `1a2b3c4d`. The bridge only talks to this node, and checks the ID when it connects. |
| `MESH_HOST` | Optional. The node's IP address or hostname, or `serial:/dev/...`. If empty, the bridge tries a USB-attached node (`MESH_USB_GLOB`, default `/dev/serial/by-id/usb-Espressif*`), then the last address that worked, then scans `MESH_SCAN_CIDR` (default `192.168.1.0/24`) for port 4403. |
| `MESH_CHANNEL` | The channel index for plain chats and `/trace` (default 0). |
| `MESH_PLACE` | The first gateway's place name, used in topic names once there are several gateways (default `Home`). |
| `MESH_GATEWAYS` | More gateways as `place=node_id@host`, comma-separated, e.g. `Cabin=5e6f7a8b@127.0.0.2`. Topics and state are keyed by node ID, so renaming a place here only renames its topics. |
| `MESH_MY_NODES` | Your other nodes, e.g. `1a2b3c4d,5e6f7a8b`. A channel message naming one of them (or a gateway) tags you. |
| `MESH_MENTION_AT_ONLY` | Names that tag you only with an @, because they are everyday words. With `hill`, `@hill` tags you and `over the hill` does not. Comma-separated, any case. |
| `MESH_ALIASES` | Labels for nodes that never announce a name, e.g. `1a2b3c4d=Roof node`. |
| `MESH_WATCHDOG_S` | Reconnect if the node sends nothing for this long (default 1800). |
| `MESH_DOWN_NOTICE_S` | Post in 🛰 Gateway only when a node has been unreachable this long (default 300). The notice is edited to say when it came back. |
| `MEDIA_S3_ENDPOINT`, `MEDIA_BUCKET`, `MEDIA_S3_KEY`, `MEDIA_S3_SECRET` | Where media uploads go: an S3 endpoint, a bucket, and a key that can only read and write that bucket. Requests are signed with the region `auto`, as Cloudflare R2 expects. |
| `MEDIA_BASE_URL` | The bucket's public address, which the links start with. Uploads are off while it is empty. |
| `MEDIA_KEEP_DAYS` | Optional. How many days your bucket keeps files, if it has a lifecycle rule. `/help` then tells people when links stop working. |
| `STATE_DIR` | Where topics and message links are kept (default `~/.local/state/meshtastic-telegram`). |
| `MESH_STATS` | `0` turns off channel statistics (on by default; collecting sends nothing over the air). |
| `STATS_S3_PREFIX` | Publish the dashboard to the media bucket under this prefix, e.g. `dash/`. Uses `MEDIA_S3_*` unless `STATS_S3_ENDPOINT`, `STATS_S3_BUCKET`, `STATS_S3_KEY` and `STATS_S3_SECRET` are set. |
| `STATS_OUT_DIR` | Or write the dashboard to this folder, for any web server. |
| `STATS_S3_REGION` | The bucket's region for signing: `auto` (default) for R2, the real region for AWS S3 or Backblaze B2. |
| `STATS_TITLE`, `STATS_HIDE_NAMES` | The dashboard's title; `1` lists nodes by ID only. |
| `STATS_NODES` | Only for `mesh_stats.py` on its own: `Place=host` entries separated by commas, where host is an IP or `serial:/dev/...`. |
| `STATS_SAMPLE_S`, `STATS_PUBLISH_S`, `STATS_KEEP_DAYS`, `STATS_DB` | Sample every 60 s, publish every 300 s, keep per-packet rows 400 days (minute samples are kept), and the database path. |

## Using it

Commands work in any topic and answer in the same one:

| Command | Does |
|---|---|
| `/dm <name or !id> <text>` | Sends a direct message and opens that person's topic. |
| `/nodes` | Lists nodes heard in the last 3 hours. |
| `/trace <name or !id>` | Shows the radio path and signal to a node, both ways. |
| `/rename <long name> \| <short>` | Renames the gateway node on the mesh. |
| `/hops [1-7]` | Shows or sets how many relays the gateway's own messages may take. No restart needed. |
| `/status` | Shows the gateway's state, channel use and uptime. |
| `/help` | Lists these commands. |

Notes:

- **Opening a DM topic:** until someone has a ✉️ topic, their header in a channel topic has a tappable `/dm_<id>`. Tapping it opens (or creates) their topic. After that, their name links to it.
- **Lost messages:** the mesh is lossy, so you will often hear only one side of a conversation. A reply to a message the gateway never heard is marked *↩ reply to a message not in this chat*.
- **What's public:** text written in a channel topic is public. Every node in range can read it.
- **Media:**
  - Only text goes over the mesh, so media goes out as one message with the caption and the short links. An album becomes one message.
  - Photos and HEIC files are re-encoded with Pillow, and audio and video are copied by ffmpeg without metadata. If that fails, nothing is uploaded.
  - A bot can download at most 20 MB from Telegram, so bigger files are refused with a note.
  - Anyone with a link can open the file. A lifecycle rule on the bucket, such as deleting files after 30 days, keeps it small. Set `MEDIA_KEEP_DAYS` to match.
  - Stickers, locations, contacts and polls stay in Telegram.

## Channel dashboard

LoRa is a shared, slow channel: LongFast carries about one kilobit per second for everyone in range, and every relay repeats each broadcast. The dashboard shows how close a mesh is to full.

- **Every minute** the bridge asks each gateway node for its own statistics. The request is addressed to the node itself and never goes on air. The node reports its *channel utilization*: the share of the last minute its radio heard any LoRa signal on the frequency, decodable or not, its own sending included. Above 25%, Meshtastic nodes start skipping their automatic broadcasts. It also reports its noise floor and its packet counters: received, garbled, duplicates, relayed.
- **Every packet** the node passes on (channel broadcasts and messages to it) is logged with its sender, type, hops, signal and time on air, computed as the firmware does. Message text and positions are never stored.
- **Every 5 minutes** `stats.json` and `dashboard/index.html` are published.

The page shows, per gateway and for the last 24 hours, 7 days, 30 days or all time:

- how busy the channel is now, on average and in its busiest hour
- packets per hour, and how many times each packet arrives (flooding at work)
- channel busy over time, and by weekday and hour
- what fills the air: each packet type, repeated copies, the gateway's own sending, and what the radio heard but could not decode (other channels, other people's DMs, collisions)
- how many hops packets took, and the loudest nodes

Publish it by setting `STATS_S3_PREFIX=dash/` (the page is then at `MEDIA_BASE_URL/dash/index.html`) or `STATS_OUT_DIR`.

**Without the Telegram bridge**, `mesh_stats.py` collects and publishes on its own. It only needs `meshtastic` and, to upload, `requests`:

```bash
STATS_OUT_DIR=/var/www/mesh .venv/bin/python mesh_stats.py --node Home=192.168.1.20 --node Cabin=serial:/dev/ttyACM0
```

[docs/dashboard.md](docs/dashboard.md) covers the whole setup: finding the node, a systemd service (`systemd/meshtastic-stats.service` with `stats.env.example`), publishing to a folder or an R2 bucket, and what to do with what you see. It also has a prompt to hand to an AI agent, and rules for that agent.

A node serves one API client at a time, so run either `mesh_stats.py` or the bridge for a node, not both.

**Comparing meshes.** The page can show several deployments side by side: open it with `?src=` and a comma-separated list of `stats.json` addresses, for example `index.html?src=stats.json,https://other.example/dash/stats.json`. Each `stats.json` must be readable from other sites, which takes one CORS rule where it is hosted:

- Cloudflare R2: in the bucket's Settings, under CORS policy, add `[{"AllowedOrigins": ["*"], "AllowedMethods": ["GET", "HEAD"], "MaxAgeSeconds": 86400}]`.
- Amazon S3 and others: the same rule in the bucket's CORS configuration.
- nginx: `add_header Access-Control-Allow-Origin *;` in the location that serves the folder.

If you run one, open an issue with your address.

## Several gateways

Put the first gateway in `MESH_NODE_ID` / `MESH_HOST` / `MESH_PLACE` and the rest in `MESH_GATEWAYS`. Each place then gets its own topics:

- 📢 LongFast is renamed after its place (📢 Home), and each other place gets its own (📢 Cabin) in a different colour. ✉️ topics take their place's colour. A ✉️ topic's name says the place only if the same person also has a topic from another place.
- Anything written in a place's topics goes out from that place's gateway. A reply goes out from the gateway that heard the original, wherever you write it.
- `/dm <name>` outside a place's topics uses the gateway that heard that person most recently.
- `/nodes` and `/status` in 🛰 Gateway cover every gateway. In a place's topic they cover only that place. `/rename` and `/hops` must be sent in a place's topic.
- A message from one of your gateways heard by another is not forwarded twice.

## A node somewhere else: `node_relay.py`

The bridge reaches every node at a fixed TCP address. For a node far from the bridge, run `node_relay.py` on a machine next to it. The relay serves the node's API on a TCP port, exactly as a node on Wi-Fi would.

- **Node on Wi-Fi (`RELAY_NODE_MAC`):** the relay finds the node by its MAC address in the ARP table, pinging `RELAY_NODE_SCAN` when needed, so a new DHCP address does not matter. It contacts the node only when a client sends data, so a bare port check never reaches it.
- **Node on USB (`RELAY_SERIAL`):** the relay keeps the port open, because on ESP32-S3 boards opening and closing it can restart the node.
- **Both at once:** set both to drain the node's USB log. An ESP32-S3 plugged into a computer whose port nobody reads stalls on its own log and stops answering on Wi-Fi. A plain USB charger has no such problem.
- **Clients:** one at a time, and only from `RELAY_ALLOW`. A new connection replaces the old one.

To install it on the machine next to the node:

```bash
python3 -m venv ~/meshtastic-relay/.venv && ~/meshtastic-relay/.venv/bin/pip install pyserial
cp node_relay.py relay.env.example ~/meshtastic-relay/ && mv ~/meshtastic-relay/relay.env.example ~/meshtastic-relay/relay.env
sudo cp systemd/meshtastic-relay.service /etc/systemd/system/   # edit its user and paths first
sudo systemctl enable --now meshtastic-relay
```

Keep the relay on `127.0.0.1` and reach it through an SSH tunnel from the bridge host: `systemd/meshtastic-tunnel.service` maps it to `127.0.0.2:4403` there. Then add the node with `MESH_GATEWAYS=Cabin=5e6f7a8b@127.0.0.2`. This works over a VPN such as Tailscale that lets only SSH through.

## Notes on nodes

- **One app connection at a time.** A node serves one API client at a time, so connecting the phone app to the gateway over Wi-Fi knocks the bridge off. Use a different node for the app, or Bluetooth.
- **Port checks.** A bare TCP check right before a real connection makes some nodes drop the connection, so the bridge waits 3 s after any check.
- **Wi-Fi and Bluetooth.** On ESP32 boards, Wi-Fi turns Bluetooth off. `set_wifi.py <port> <node id> <ssid>` puts a node on Wi-Fi over USB, asking for the password with hidden input.
- **Config changes.** Change one config section at a time with the Python API. Each write reboots the node.
- **Antennas.** Kits with two antenna connectors are easy to mix up. The LoRa antenna goes on the LoRa module, and the small 2.4 GHz antenna on the ESP32 board. If they are swapped, Wi-Fi still works but LoRa hears almost nothing.

## Tests

`tests/` holds offline tests with a fake Telegram and fake radios. They take about a minute and a half and touch no network:

```bash
.venv/bin/python tests/test_single.py
.venv/bin/python tests/test_multi.py
.venv/bin/python tests/test_stats.py
```

## License

MIT, see [LICENSE](LICENSE). The `meshtastic` Python package this uses is GPL-3.0.
