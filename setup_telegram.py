"""Link the bridge to your Telegram bot and chat. Run it on the bridge host.

1. Asks for the bot token from @BotFather (typing is hidden, never printed).
2. Waits for /link in the chat the bridge should use: a group with Topics on
   (one topic per conversation), or a private chat with the bot (one plain chat).
   For a group it checks that Topics are on and the bot may manage them.
3. Saves token and chat ID to ~/.config/meshtastic-telegram/env (mode 600) and
   (re)starts the bridge service.

Usage: python setup_telegram.py <gateway node ID, e.g. 1a2b3c4d>
(optional when MESH_NODE_ID is already in the env file)
"""
import getpass
import os
import subprocess
import sys
import time

import requests

ENV = os.path.expanduser("~/.config/meshtastic-telegram/env")


def saved(key):
    if os.path.exists(ENV):
        for line in open(ENV).read().splitlines():
            if line.startswith(key + "="):
                return line.split("=", 1)[1].strip()
    return None


NODE_ID = (sys.argv[1] if len(sys.argv) > 1 else saved("MESH_NODE_ID") or "").lower().lstrip("!")
if len(NODE_ID) != 8 or any(c not in "0123456789abcdef" for c in NODE_ID):
    sys.exit("Usage: python setup_telegram.py <gateway node ID>, e.g. 1a2b3c4d or !1a2b3c4d "
             "(the node ID shown in the Meshtastic app).")


def save(updates):
    lines, seen = [], set()
    if os.path.exists(ENV):
        for line in open(ENV).read().splitlines():
            key = line.split("=", 1)[0]
            if key in updates:
                line = f"{key}={updates[key]}"
                seen.add(key)
            lines.append(line)
    lines += [f"{k}={v}" for k, v in updates.items() if k not in seen]
    os.makedirs(os.path.dirname(ENV), mode=0o700, exist_ok=True)
    fd = os.open(ENV, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    with os.fdopen(fd, "w") as f:
        f.write("\n".join(lines) + "\n")
    os.chmod(ENV, 0o600)


def tg(method, **params):
    return requests.post(API + method, json=params, timeout=45).json()


def problems_with_group(chat_id):
    chat = tg("getChat", chat_id=chat_id).get("result") or {}
    if not chat.get("is_forum"):
        return "Topics are off. Open the group's settings → Edit → turn on Topics, then send /link again."
    member = tg("getChatMember", chat_id=chat_id, user_id=BOT_ID).get("result") or {}
    if member.get("status") != "administrator":
        return (f"I'm not an admin here. Group settings → Administrators → Add admin → @{BOT}, "
                "keep 'Manage topics' on, then send /link again.")
    if not member.get("can_manage_topics"):
        return "I'm an admin but can't manage topics. Turn on 'Manage topics' for me, then send /link again."
    return None


token = getpass.getpass("Paste the bot token from @BotFather (hidden), then Enter: ").strip()
API = f"https://api.telegram.org/bot{token}/"
try:
    me = requests.get(API + "getMe", timeout=20).json()
except Exception:
    sys.exit("Could not reach Telegram. Check the internet connection and try again.")
if not me.get("ok"):
    sys.exit(f"Telegram rejected that token: {me.get('description')}")
BOT, BOT_ID = me["result"]["username"], me["result"]["id"]
tg("deleteWebhook")
subprocess.run(["systemctl", "--user", "stop", "meshtastic-telegram"], check=False)
print(f"""
Token works for @{BOT}.

For one topic per conversation (recommended):
  1. In Telegram, create a new group (any name, e.g. "Mesh") and add @{BOT}.
  2. Group settings → Edit → turn on Topics.
  3. Administrators → Add admin → @{BOT}, with 'Manage topics' on.
  4. Send /link in the group.
For a single plain chat instead: send /link to @{BOT} directly.

Waiting up to 15 minutes for /link ...""")

offset, deadline = None, time.time() + 900
while time.time() < deadline:
    params = {"timeout": 30}
    if offset is not None:
        params["offset"] = offset
    try:
        res = requests.post(API + "getUpdates", json=params, timeout=45).json()
    except Exception:
        time.sleep(5)
        continue
    for upd in res.get("result", []):
        offset = upd["update_id"] + 1
        msg = upd.get("message") or {}
        text = (msg.get("text") or "").strip().split()
        if not text or text[0].split("@")[0].lower() != "/link":
            continue
        chat = msg["chat"]
        if chat["type"] in ("group", "supergroup"):
            problem = problems_with_group(chat["id"])
            if problem:
                tg("sendMessage", chat_id=chat["id"], text=problem)
                print(f"Group '{chat.get('title')}': {problem}")
                continue
            kind = f"group '{chat.get('title')}' with topics"
        elif chat["type"] == "private":
            kind = "your private chat with the bot (no topics)"
        else:
            continue
        tg("getUpdates", offset=offset, timeout=0)
        save({"TG_TOKEN": token, "TG_CHAT_ID": str(chat["id"]), "MESH_NODE_ID": NODE_ID})
        tg("sendMessage", chat_id=chat["id"],
           text="Linked to your Meshtastic gateway. Starting the bridge; topics appear "
                "once it reaches the radio.")
        subprocess.run(["systemctl", "--user", "enable", "meshtastic-telegram"], check=False)
        r = subprocess.run(["systemctl", "--user", "restart", "meshtastic-telegram"], check=False)
        print(f"Linked to {kind}. Saved to {ENV}. Bridge service "
              f"{'started' if r.returncode == 0 else 'did not start; see: systemctl --user status meshtastic-telegram'}.")
        sys.exit(0)
sys.exit("No /link arrived within 15 minutes. Run this again.")
