#!/usr/bin/env python3
"""Meshtastic <-> Telegram bridge.

Text heard on the mesh (channel messages, and direct messages to the gateway
node) goes to Telegram. Text written in Telegram goes out on the mesh from the
gateway node. Several gateways in different places can share one group
(MESH_GATEWAYS): each place then gets its own 📢 topic, its ✉️ topics have their
own colour, and anything written there, replies included, goes out from the
gateway that heard it.

Telegram side. Best in a private group with Topics turned on and the bot as an
admin that can manage topics. The bot then keeps one topic per conversation:
  📢 LongFast       the public channel (one topic per enabled channel)
  ✉️ <node name>    one topic per DM partner
  🛰 Gateway        notices when the radio is offline for a while
Write in a topic and it goes to that channel or person. In a channel topic each
sender has a tappable /dm_<id> that opens their DM topic; once it exists, their
name links to it instead. A channel message naming your node (MESH_MY_NODES)
tags the group's owner. With MEDIA_* set, photos, videos and files are uploaded
(location data removed) and go out as short links with their caption. Reply to a message to answer it on the mesh; reply with
/dm <text> to answer its sender privately. Commands work in any topic and
answer in the same one. In a plain one-to-one chat with the bot,
everything shares the chat and plain text goes to LongFast.
  /dm <name or !id> <text>   direct message (opens that person's topic)
  /nodes                     nodes heard in the last 3 hours
  /trace <name or !id>       radio path and signal to a node, both ways
  /rename <long> [| <short>] change the gateway node's name on the mesh
  /hops [1-7]                show or set how many relays the gateway's messages may take
  /status                    gateway state
Reactions on your message: ✍ handed to the radio, 👌 relayed or delivered,
👎 nobody picked it up. Emoji reactions from the mesh become Telegram reactions.

Mesh side: the Meshtastic API of each gateway node, over USB serial or TCP
(port 4403: a node on Wi-Fi, or node_relay.py serving a USB node elsewhere). If the node's address changes, the bridge scans the LAN for
it and checks its node ID. Both sides reconnect on their own; systemd restarts
the process if it dies. Settings come from the environment (see README.md).
"""
import collections
import datetime
import hashlib
import hmac
import io
import glob
import ipaddress
import json
import mimetypes
import logging
import os
import queue
import re
import secrets
import socket
import subprocess
import sys
import tempfile
import threading
import time
import urllib.parse
from concurrent.futures import ThreadPoolExecutor

import requests
from pubsub import pub

import meshtastic.serial_interface
import meshtastic.tcp_interface
from meshtastic.protobuf import mesh_pb2, portnums_pb2

BROADCAST = 0xFFFFFFFF
TEXT_PORT = portnums_pb2.PortNum.TEXT_MESSAGE_APP
TRACE_PORT = portnums_pb2.PortNum.TRACEROUTE_APP
UNKNOWN_SNR = -128
CHUNK_BYTES = 200  # Meshtastic text payloads top out a little above this
MAX_CHUNKS = 4
PROBE_SETTLE_S = 3
ACK_TIMEOUT_S = 180  # the radio normally confirms or refuses well within this
# Telegram allows only these topic icon colours.
GREEN, VIOLET, YELLOW = 9367192, 13338331, 16766590
BLUE, ROSE, RED = 7322096, 16749490, 16478047
PLACE_COLORS = [(GREEN, VIOLET), (BLUE, ROSE), (RED, VIOLET)]  # (📢 topics, ✉️ topics) per place

log = logging.getLogger("bridge")


def env(name, default=None, required=False):
    value = os.environ.get(name, default)
    if required and not value:
        sys.exit(f"{name} is not set")
    return value


TG_TOKEN = env("TG_TOKEN", required=True)
TG_CHAT_ID = int(env("TG_CHAT_ID", required=True))
NODE_ID = "!" + env("MESH_NODE_ID", required=True).lower().lstrip("!")
NODE_NUM = int(NODE_ID[1:], 16)
MESH_HOST = env("MESH_HOST")  # IP/hostname, or serial:/dev/serial/by-id/usb-Espressif*
USB_GLOB = env("MESH_USB_GLOB", "/dev/serial/by-id/usb-Espressif*")
SCAN_CIDR = env("MESH_SCAN_CIDR", "192.168.1.0/24")
CHANNEL = int(env("MESH_CHANNEL", "0"))
WATCHDOG_S = int(env("MESH_WATCHDOG_S", "1800"))
# Say nothing about outages shorter than this (router reboots, Wi-Fi blips).
DOWN_NOTICE_S = int(env("MESH_DOWN_NOTICE_S", "300"))
QUIET_RESTART_S = 600  # a bridge restart within this of the last connection is not news
# Labels for nodes that never announce a name, e.g. "1a2b3c4d=Roof node,..."
ALIASES = {int(k.strip().lstrip("!"), 16): v.strip() for k, _, v in
           (x.partition("=") for x in env("MESH_ALIASES", "").split(",") if "=" in x)}
# Your other nodes, e.g. "1a2b3c4d,5e6f7a8b". A channel message that names one of them
# (or the gateway), or replies to one of them, tags you in Telegram.
MY_NODES = {int(x.strip().lstrip("!"), 16) for x in env("MESH_MY_NODES", "").split(",") if x.strip()}
# Names that tag you only with an @ in front, because they are also everyday words:
# with "hill", "@hill" tags you and "over the hill" does not.
MENTION_AT_ONLY = {x.strip().lower() for x in env("MESH_MENTION_AT_ONLY", "").split(",") if x.strip()}
# Photos, videos and files written in a mesh topic are uploaded to an S3-compatible
# bucket (Cloudflare R2) and go out as short links under MEDIA_BASE_URL.
MEDIA_S3_ENDPOINT = env("MEDIA_S3_ENDPOINT", "").rstrip("/")
MEDIA_BUCKET = env("MEDIA_BUCKET", "")
MEDIA_S3_KEY = env("MEDIA_S3_KEY", "")
MEDIA_S3_SECRET = env("MEDIA_S3_SECRET", "")
MEDIA_BASE_URL = env("MEDIA_BASE_URL", "").rstrip("/")
MEDIA_ON = all((MEDIA_S3_ENDPOINT, MEDIA_BUCKET, MEDIA_S3_KEY, MEDIA_S3_SECRET, MEDIA_BASE_URL))
# Only for /help: how many days the bucket keeps files (its own lifecycle rule).
MEDIA_KEEP_DAYS = env("MEDIA_KEEP_DAYS", "").strip()
TG_DOWNLOAD_LIMIT = 20 * 1000 * 1000  # the most a bot may download through the Bot API
ALBUM_WAIT_S = 2.0  # an album arrives as one message per item; wait this long for the rest
STATE_DIR = os.path.expanduser(env("STATE_DIR", "~/.local/state/meshtastic-telegram"))
TOPICS_FILE = os.path.join(STATE_DIR, f"topics-{TG_CHAT_ID}.json")
TG_API = f"https://api.telegram.org/bot{TG_TOKEN}/"
# Links into a private supergroup's topics: https://t.me/c/<id without -100>/<thread>
TG_LINK_BASE = (f"https://t.me/c/{str(TG_CHAT_ID)[4:]}/" if str(TG_CHAT_ID).startswith("-100")
                else None)
TITLES_FILE = os.path.join(STATE_DIR, f"topic-titles-{TG_CHAT_ID}.json")


class Gateway:
    """One gateway node: the place it listens in, its node id and where to reach it.
    The first comes from MESH_PLACE/MESH_NODE_ID/MESH_HOST and keeps the original
    topic keys and state files; the others get their node id as a prefix
    (e.g. "5e6f7a8b/dm:123"). Renaming a place only renames its topics."""

    def __init__(self, place, node_id, host, index):
        self.place = place.strip() or f"Gateway {index + 1}"
        self.node_id = "!" + node_id.strip().lower().lstrip("!")
        self.num = int(self.node_id[1:], 16)
        self.host = (host or "").strip() or None
        self.serial = (self.host.split(":", 1)[1] if self.host and self.host.startswith("serial:")
                       else None)
        self.primary = index == 0
        # Keys and file names use the node id, so a place can be renamed freely.
        self.kp = "" if self.primary else self.node_id[1:] + "/"
        sfx = "" if self.primary else "-" + self.node_id[1:]
        self.state_file = os.path.join(STATE_DIR, "host" + sfx)
        self.maps_file = os.path.join(STATE_DIR, f"messages-{TG_CHAT_ID}{sfx}.json")
        self.last_up_file = os.path.join(STATE_DIR, "last_up" + sfx)
        self.colors = PLACE_COLORS[index % len(PLACE_COLORS)]


def read_gateways():
    """MESH_GATEWAYS adds gateways as place=node_id@host, comma-separated, e.g.
    "Cabin=5e6f7a8b@100.64.0.2" (host: port 4403 open there, or serial:/dev/...)."""
    gws = [Gateway(env("MESH_PLACE", "Home"), NODE_ID, MESH_HOST, 0)]
    for item in env("MESH_GATEWAYS", "").split(","):
        if not item.strip():
            continue
        place, _, rest = item.partition("=")
        node, _, host = rest.partition("@")
        if not node.strip() or not host.strip():
            sys.exit(f"MESH_GATEWAYS: expected place=node_id@host, got {item.strip()!r}")
        gws.append(Gateway(place, node, host, len(gws)))
    return gws


GATEWAYS = read_gateways()
MULTI = len(GATEWAYS) > 1
GATEWAY_NUMS = {g.num for g in GATEWAYS}


def scrub(text):
    """Keep the bot token out of logs (requests puts the URL in its errors)."""
    return str(text).replace(TG_TOKEN, "<token>")


class LRU(collections.OrderedDict):
    def __init__(self, size=2000):
        super().__init__()
        self.size = size

    def put(self, key, value):
        self[key] = value
        self.move_to_end(key)
        while len(self) > self.size:
            self.popitem(last=False)


def u16(s):
    """Length in UTF-16 code units, the unit of Telegram entity offsets."""
    return len(s.encode("utf-16-le")) // 2


def mention_spans(text, names, at_only=()):
    """(start, end) of each whole-word mention of one of names in text, @ included.
    A name whose lowercase is in at_only counts only with the @."""
    def alts(ns):
        return "|".join(re.escape(n) for n in sorted(ns, key=len, reverse=True))
    plain = [n for n in names if n.lower() not in at_only]
    at = [n for n in names if n.lower() in at_only]
    forms = ([f"@?(?:{alts(plain)})"] if plain else []) + ([f"@(?:{alts(at)})"] if at else [])
    if not forms:
        return []
    rx = re.compile(rf"(?<![\w!@])(?:{'|'.join(forms)})(?!\w)", re.IGNORECASE)
    return [m.span() for m in rx.finditer(text)]


class Rich:
    """Message text plus Telegram entities (bold, links, commands), built left to right."""

    def __init__(self):
        self.text, self.entities = "", []

    def add(self, s, *entities):
        for e in entities:
            if e and s:
                self.entities.append({"offset": u16(self.text), "length": u16(s), **e})
        self.text += s
        return self


# The emoji Telegram allows as reactions (Bot API ReactionTypeEmoji), without U+FE0F.
TG_REACTIONS = set(
    "👍 👎 ❤ 🔥 🥰 👏 😁 🤔 🤯 😱 🤬 😢 🎉 🤩 🤮 💩 🙏 👌 🕊 🤡 🥱 🥴 😍 🐳 ❤\u200d🔥 🌚 🌭 💯 🤣 ⚡ "
    "🍌 🏆 💔 🤨 😐 🍓 🍾 💋 🖕 😈 😴 😭 🤓 👻 👨\u200d💻 👀 🎃 🙈 😇 😨 🤝 ✍ 🤗 🫡 🎅 🎄 ☃ 💅 "
    "🤪 🗿 🆒 💘 🙉 🦄 😘 💊 🙊 😎 👾 🤷\u200d♂ 🤷 🤷\u200d♀ 😡".split())
# Close stand-ins for common mesh emoji that Telegram does not offer as reactions.
REACTION_ALIASES = {**dict.fromkeys("😀😃😄😆🙂😊☺😸", "😁"), **dict.fromkeys("😂😹", "🤣"),
                    **dict.fromkeys("♥💕💖💗💓💞💙💚💛🧡💜🖤🤍🤎❣", "❤"),
                    **dict.fromkeys("✅✔🆗", "👌"), "🙌": "👏",
                    **dict.fromkeys("😥😞😔☹🙁", "😢")}


def tg_reaction(emoji):
    """The Telegram reaction that shows a mesh emoji, or None if there is none close."""
    e = "".join(c for c in emoji.strip() if c != "\ufe0f" and not "\U0001f3fb" <= c <= "\U0001f3ff")
    e = REACTION_ALIASES.get(e, e)
    return e if e in TG_REACTIONS else None


def pick_reaction(tally):
    """One reaction for a message (bots may set only one): the most common, latest on ties."""
    shown = [r for r in (tg_reaction(e) for e, *_ in tally) if r]
    return max(reversed(shown), key=shown.count) if shown else None


def reaction_line(tally):
    """'😀 Ana, Ivo · ☕ Marko': who reacted with what, grouped by emoji."""
    groups = {}
    for emoji, name, _ in tally:
        groups.setdefault(emoji, []).append(name)
    return " · ".join(f"{e} {', '.join(names)}" for e, names in groups.items())


def hm(t):
    return time.strftime("%H:%M", time.localtime(t))


def duration(seconds):
    mins = round(seconds / 60)
    return f"{mins} min" if mins < 60 else f"{mins // 60} h {mins % 60} min"


def split_text(text):
    """Split text into chunks of at most CHUNK_BYTES UTF-8 bytes, on spaces."""
    budget = CHUNK_BYTES - 8  # room for a "(1/3) " prefix
    chunks, cur = [], ""
    for word in text.split(" "):
        cand = f"{cur} {word}" if cur else word
        if len(cand.encode()) <= budget:
            cur = cand
            continue
        if cur:
            chunks.append(cur)
        while len(word.encode()) > budget:
            cut = budget
            while len(word[:cut].encode()) > budget:
                cut -= 1
            chunks.append(word[:cut])
            word = word[cut:]
        cur = word
    if cur:
        chunks.append(cur)
    if len(chunks) > 1:
        chunks = [f"({i}/{len(chunks)}) {c}" for i, c in enumerate(chunks, 1)]
    return chunks


class MediaError(Exception):
    """A photo, video or file that cannot go out; the text says why."""


def s3_put(key, body, content_type, file_name=""):
    """Upload one object to the media bucket (S3 API, signature v4)."""
    url = f"{MEDIA_S3_ENDPOINT}/{MEDIA_BUCKET}/{urllib.parse.quote(key)}"
    host = urllib.parse.urlsplit(url).netloc
    now = datetime.datetime.now(datetime.timezone.utc)
    amz_date, day = now.strftime("%Y%m%dT%H%M%SZ"), now.strftime("%Y%m%d")
    payload = hashlib.sha256(body).hexdigest()
    inline = content_type.split("/")[0] in ("image", "video", "audio")
    ascii_name = "".join(c if c.isascii() and c.isprintable() and c not in '"\\' else "_"
                         for c in file_name)
    headers = {"host": host, "content-type": content_type, "x-amz-content-sha256": payload,
               "x-amz-date": amz_date,
               "content-disposition": ("inline" if inline else "attachment")
               + (f'; filename="{ascii_name}"' if ascii_name else "")}
    signed = ";".join(sorted(headers))
    canonical = "\n".join(["PUT", urllib.parse.urlsplit(url).path, "",
                           *(f"{k}:{headers[k]}" for k in sorted(headers)), "", signed, payload])
    scope = f"{day}/auto/s3/aws4_request"
    to_sign = "\n".join(["AWS4-HMAC-SHA256", amz_date, scope,
                         hashlib.sha256(canonical.encode()).hexdigest()])
    k = ("AWS4" + MEDIA_S3_SECRET).encode()
    for part in (day, "auto", "s3", "aws4_request"):
        k = hmac.new(k, part.encode(), hashlib.sha256).digest()
    signature = hmac.new(k, to_sign.encode(), hashlib.sha256).hexdigest()
    headers["authorization"] = (f"AWS4-HMAC-SHA256 Credential={MEDIA_S3_KEY}/{scope}, "
                                f"SignedHeaders={signed}, Signature={signature}")
    del headers["host"]
    r = requests.put(url, data=body, headers=headers, timeout=180)
    if r.status_code >= 300:
        raise RuntimeError(f"upload failed: HTTP {r.status_code} {r.text[:200]}")


def new_media_key():
    alphabet = "abcdefghijkmnopqrstuvwxyzABCDEFGHJKLMNPQRSTUVWXYZ23456789"  # no 0/O, 1/l/I
    return "".join(secrets.choice(alphabet) for _ in range(6))


def media_item(msg):
    """(kind, Telegram file, file name, MIME type) of the upload in msg, or None."""
    for kind in ("photo", "video", "animation", "video_note", "voice", "audio", "document"):
        if kind in msg:
            f = msg[kind][-1] if kind == "photo" else msg[kind]  # photo: the largest size
            mime = f.get("mime_type") or {"photo": "image/jpeg", "voice": "audio/ogg",
                                          "video_note": "video/mp4"}.get(kind, "application/octet-stream")
            return kind, f, f.get("file_name") or "", mime
    return None


def clean_image(data, mime, name):
    """Re-encode an image without its metadata (location included), turned upright.
    HEIC becomes JPEG so that browsers can show it."""
    try:
        from PIL import Image, ImageOps
        try:
            import pillow_heif
            pillow_heif.register_heif_opener()
        except ImportError:
            pass
        im = ImageOps.exif_transpose(Image.open(io.BytesIO(data)))
    except Exception as e:
        raise MediaError(f"couldn't open {name or 'the image'} to remove its location data "
                         f"({e.__class__.__name__})")
    out = io.BytesIO()
    if mime == "image/png" or (im.mode in ("RGBA", "LA", "P") and "transparency" in im.info) \
            or im.mode in ("RGBA", "LA"):
        im.save(out, "PNG", optimize=True)
        mime, ext = "image/png", ".png"
    else:
        im.convert("RGB").save(out, "JPEG", quality=90)
        mime, ext = "image/jpeg", ".jpg"
    return out.getvalue(), mime, (os.path.splitext(name)[0] + ext) if name else ""


def clean_av(data, mime, name):
    """Copy the audio and video streams into a fresh file without metadata (phones
    write the recording location into videos)."""
    ext = (os.path.splitext(name)[1].lower() or mimetypes.guess_extension(mime) or ".bin")
    with tempfile.TemporaryDirectory() as d:
        src, dst = os.path.join(d, "in" + ext), os.path.join(d, "out" + ext)
        with open(src, "wb") as f:
            f.write(data)
        cmd = ["ffmpeg", "-v", "error", "-y", "-i", src, "-map", "0:v?", "-map", "0:a?",
               "-map_metadata", "-1", "-map_chapters", "-1", "-c", "copy"]
        if ext in (".mp4", ".mov", ".m4v", ".m4a"):
            cmd += ["-movflags", "+faststart"]
        try:
            r = subprocess.run(cmd + [dst], capture_output=True, timeout=180)
        except (OSError, subprocess.TimeoutExpired):
            raise MediaError(f"couldn't remove the location data from {name or 'it'} "
                             "(ffmpeg missing or too slow)")
        if r.returncode or not os.path.exists(dst) or not os.path.getsize(dst):
            raise MediaError(f"couldn't remove the location data from {name or 'it'}")
        with open(dst, "rb") as f:
            return f.read(), mime, name


def clean_media(data, kind, mime, name):
    """Drop location and other metadata before anything is made public."""
    if kind == "photo":
        return data, "image/jpeg", name  # Telegram already re-encoded it without metadata
    if mime.startswith("image/") and mime not in ("image/gif", "image/svg+xml"):
        return clean_image(data, mime, name)
    if kind in ("video", "animation", "video_note", "voice", "audio") \
            or mime.startswith(("video/", "audio/")):
        return clean_av(data, mime, name)
    return data, mime, name


class TelegramError(Exception):
    def __init__(self, method, description, status, retry_after):
        super().__init__(f"{method}: {status} {description}")
        self.description = description or ""
        self.status, self.retry_after = status, retry_after

    @property
    def thread_gone(self):
        d = self.description.lower()
        return "thread not found" in d or "topic_deleted" in d or "topic_closed" in d


class Topic:
    """Where a Telegram message goes: a named topic the bridge keeps (created on
    first use), an existing thread id, or the General/plain chat (None)."""

    def __init__(self, key, title, color, intro, keep_title=False):
        self.key, self.title, self.color, self.intro = key, title, color, intro
        self.keep_title = keep_title  # rename the topic when this title changes


GATEWAY_TOPIC = Topic("gateway", "🛰 Gateway", YELLOW,
                      "Gateway notices: when a radio is offline for more than a few "
                      "minutes, edited to say when it came back. "
                      "Commands (/status, /nodes, /dm) work in any topic.")


class Telegram:
    def __init__(self):
        self.http = requests.Session()
        self.outbox = queue.Queue(maxsize=1000)
        self.forum = None  # True for a group with topics; learned from Telegram
        self.lock = threading.Lock()
        self.topics_broken = False
        self.net_fail_at = 0.0  # last time Telegram could not be reached at all
        self.owner, self.owner_tried = None, 0.0  # the group's creator, tagged on mentions
        try:
            with open(TOPICS_FILE) as f:
                self.topics = {k: int(v) for k, v in json.load(f).items()}
        except (OSError, ValueError):
            self.topics = {}
        try:
            with open(TITLES_FILE) as f:
                self.titles = dict(json.load(f))  # topic key -> title it was given
        except (OSError, ValueError, TypeError):
            self.titles = {}

    def call(self, method, http_timeout=30, **params):
        r = self.http.post(TG_API + method, json=params, timeout=http_timeout)
        data = r.json()
        if not data.get("ok"):
            retry = (data.get("parameters") or {}).get("retry_after")
            raise TelegramError(method, data.get("description"), r.status_code, retry)
        return data["result"]

    # ----- topics -----------------------------------------------------------
    def is_forum(self):
        if self.forum is None:
            self.forum = bool(self.call("getChat", chat_id=TG_CHAT_ID).get("is_forum"))
            log.info("telegram chat is %s", "a group with topics" if self.forum else
                     "a plain chat (no topics)")
        return self.forum

    def find_owner(self):
        """The group's creator: the person a mention on the mesh tags."""
        if self.owner or time.time() - self.owner_tried < 600:
            return self.owner
        self.owner_tried = time.time()
        try:
            for m in self.call("getChatAdministrators", chat_id=TG_CHAT_ID):
                user = m.get("user") or {}
                if m.get("status") == "creator" and not user.get("is_bot"):
                    self.owner = {"id": user["id"], "is_bot": False,
                                  "first_name": user.get("first_name") or "you"}
        except Exception as e:  # a one-to-one chat has no admins; mentions need no tag there
            log.info("no group owner to tag on mentions: %s", scrub(e))
        return self.owner

    def download(self, file_id):
        f = self.call("getFile", file_id=file_id)
        r = self.http.get(TG_API.replace("/bot", "/file/bot", 1) + f["file_path"], timeout=180)
        r.raise_for_status()
        return r.content

    def key_for_thread(self, thread_id):
        with self.lock:
            for key, tid in self.topics.items():
                if tid == thread_id:
                    return key
        return None

    def topic_link(self, key):
        """t.me link that opens one of our topics, if it exists."""
        with self.lock:
            tid = self.topics.get(key)
        return f"{TG_LINK_BASE}{tid}" if tid and TG_LINK_BASE and self.forum else None

    def _save_topics(self):
        os.makedirs(STATE_DIR, exist_ok=True)
        for path, data in ((TOPICS_FILE, self.topics), (TITLES_FILE, self.titles)):
            with open(path + ".tmp", "w") as f:
                json.dump(data, f)
            os.replace(path + ".tmp", path)

    def forget_topic(self, key):
        with self.lock:
            if self.topics.pop(key, None) is not None:
                self.titles.pop(key, None)
                self._save_topics()

    def retitle(self, topic, tid):
        """Give an existing topic its current title (e.g. 📢 LongFast -> 📢 Home once a
        second place joins). Sender thread only."""
        try:
            self.call("editForumTopic", chat_id=TG_CHAT_ID, message_thread_id=tid,
                      name=topic.title[:128])
            log.info("renamed topic %s to %r", topic.key, topic.title)
        except TelegramError as e:
            if e.retry_after or not e.status or e.status >= 500 or e.thread_gone:
                raise
            if "not_modified" not in (e.description or "").lower():
                log.info("could not rename topic %s: %s", topic.key, e)
        with self.lock:
            self.titles[topic.key] = topic.title
            self._save_topics()

    def thread_for(self, topic):
        """Thread id for a Topic, creating the topic if needed (sender thread only)."""
        with self.lock:
            tid = self.topics.get(topic.key)
            stale = tid and topic.keep_title and self.titles.get(topic.key) != topic.title
        if tid:
            if stale:
                self.retitle(topic, tid)
            return tid
        if self.topics_broken:
            return None
        try:
            res = self.call("createForumTopic", chat_id=TG_CHAT_ID, name=topic.title[:128],
                            icon_color=topic.color)
        except TelegramError as e:
            if e.retry_after or not e.status or e.status >= 500:
                raise
            self.topics_broken = True
            log.error("cannot create topics: %s", e)
            self.post(f"⚠️ I can't create topics here ({e.description}). Make me an admin "
                      "with 'Manage topics', then restart the bridge. Until then everything "
                      "lands in General.", None)
            return None
        tid = res["message_thread_id"]
        with self.lock:
            self.topics[topic.key] = tid
            self.titles[topic.key] = topic.title
            self._save_topics()
        log.info("created topic %r (thread %s)", topic.title, tid)
        if topic.intro:
            self.post(topic.intro, tid)
        return tid

    # ----- sending ----------------------------------------------------------
    def post(self, text, thread, reply_to=None, entities=None, silent=False, edit=None):
        """Send a message, or with edit=<message id> replace that message's text."""
        text = text[:4000]
        params = {"chat_id": TG_CHAT_ID, "text": text,
                  "link_preview_options": {"is_disabled": True}}
        if entities:
            end = u16(text)
            params["entities"] = [e for e in entities if e["offset"] + e["length"] <= end]
        if edit:
            return self.call("editMessageText", message_id=edit, **params)
        if thread:
            params["message_thread_id"] = thread
        if reply_to:
            params["reply_parameters"] = {"message_id": reply_to,
                                          "allow_sending_without_reply": True}
        if silent:
            params["disable_notification"] = True
        return self.call("sendMessage", **params)

    def send(self, text, where=None, reply_to=None, on_sent=None, flat_prefix="",
             entities=None, silent=False, holder=None, edit_of=None):
        """Queue a message. where: a Topic, a thread id, or None (General).
        holder: a dict that gets the sent message's "id"; setting its "cancelled"
        drops the message if it has not gone out yet. edit_of: such a holder; if
        its message went out, edit that message instead of sending a new one."""
        self._queue({"text": text, "where": where, "reply_to": reply_to, "on_sent": on_sent,
                     "flat_prefix": flat_prefix, "entities": entities, "silent": silent,
                     "holder": holder, "edit_of": edit_of})

    def do(self, fn):
        """Run fn on the sender thread, in order with the queued messages."""
        self._queue({"call": fn})

    def _queue(self, item):
        try:
            self.outbox.put_nowait(item)
        except queue.Full:
            log.warning("telegram outbox full, dropping a message")

    def delete(self, message_id):
        try:
            self.call("deleteMessage", chat_id=TG_CHAT_ID, message_id=message_id)
        except Exception as e:  # tidying only
            log.info("could not delete message %s: %s", message_id, scrub(e))

    def ensure(self, topic):
        """Create a topic ahead of time (no message beyond its intro)."""
        self.send(None, where=topic)

    def react(self, message_id, emoji):
        try:
            self.call("setMessageReaction", chat_id=TG_CHAT_ID, message_id=message_id,
                      reaction=[{"type": "emoji", "emoji": emoji}])
        except Exception as e:  # cosmetic only
            log.debug("reaction failed: %s", scrub(e))

    def sender_loop(self):
        while True:
            item = self.outbox.get()
            if "call" in item:
                try:
                    item["call"]()
                except Exception as e:
                    log.warning("telegram task failed: %s", scrub(e))
                continue
            delay, retries_left = 5, 2
            while True:
                holder, edit_of = item["holder"], item["edit_of"]
                if holder and holder.get("cancelled"):
                    break
                edit = edit_of.get("id") if edit_of else None
                try:
                    where, text, entities = item["where"], item["text"], item["entities"]
                    if self.is_forum():
                        thread = (None if edit else self.thread_for(where)
                                  if isinstance(where, Topic) else where)
                    else:
                        thread = None
                        if text is not None and item["flat_prefix"]:
                            shift = u16(item["flat_prefix"])
                            text = item["flat_prefix"] + text
                            entities = [{**e, "offset": e["offset"] + shift}
                                        for e in entities or []]
                    if text is None:
                        break
                    msg = self.post(text, thread, item["reply_to"], entities, item["silent"], edit)
                    if holder is not None and not edit:
                        holder["id"] = msg["message_id"]
                    if item["on_sent"] and not edit:
                        item["on_sent"](msg)
                    break
                except TelegramError as e:
                    if e.retry_after:
                        time.sleep(e.retry_after)
                        continue
                    if e.thread_gone and retries_left:
                        retries_left -= 1
                        if isinstance(item["where"], Topic):
                            self.forget_topic(item["where"].key)  # recreated on retry
                        else:
                            item["where"] = None
                        continue
                    if edit and e.status == 400 and retries_left:
                        retries_left -= 1  # the message to edit is gone: send a new one
                        edit_of["id"] = None
                        continue
                    if item["entities"] and e.status == 400 and "entit" in e.description.lower():
                        log.error("telegram refused the formatting, sending plain: %s", e)
                        item["entities"] = None
                        continue
                    if e.status and 400 <= e.status < 500:
                        log.error("telegram refused a message: %s", e)
                        break
                    log.warning("telegram send failed: %s", e)
                except Exception as e:
                    self.net_fail_at = time.time()
                    log.warning("telegram send failed: %s", scrub(e))
                time.sleep(delay)
                delay = min(delay * 2, 120)

    # ----- receiving --------------------------------------------------------
    def poll_loop(self, handler):
        offset, delay = None, 5
        while True:
            try:
                params = {"timeout": 50, "allowed_updates": ["message"]}
                if offset is not None:
                    params["offset"] = offset
                self.find_owner()
                for upd in self.call("getUpdates", http_timeout=65, **params):
                    offset = upd["update_id"] + 1
                    msg = upd.get("message")
                    if not msg:
                        continue
                    if msg["chat"]["id"] != TG_CHAT_ID:
                        log.info("ignoring a message from chat %s", msg["chat"]["id"])
                        continue
                    if msg.get("migrate_to_chat_id"):
                        log.error("this group became chat %s; run setup_telegram.py again",
                                  msg["migrate_to_chat_id"])
                        continue
                    if (msg.get("from") or {}).get("is_bot"):
                        continue
                    if "is_forum" in msg["chat"]:
                        self.forum = bool(msg["chat"]["is_forum"])
                    try:
                        handler(msg)
                    except Exception:
                        log.exception("handling a Telegram message failed")
                delay = 5
            except TelegramError as e:
                log.warning("telegram poll: %s", e)
                time.sleep(e.retry_after or delay)
                delay = min(delay * 2, 120)
            except Exception as e:
                self.net_fail_at = time.time()
                log.warning("telegram poll: %s", scrub(e))
                time.sleep(delay)
                delay = min(delay * 2, 120)


def user_of(num):
    """A node's announced user info, from whichever gateway knows it."""
    for m in Mesh.instances:
        iface = m.iface
        user = ((iface.nodesByNum or {}).get(num, {}) if iface else {}).get("user")
        if user:
            return user
    return {}


class Mesh:
    instances = []  # every gateway connection, for names any of them heard

    def __init__(self, tg, gw=None):
        self.tg = tg
        self.gw = gw or GATEWAYS[0]
        self.num, self.node_id = self.gw.num, self.gw.node_id
        # How notices name this gateway: "Gateway ..." alone, "The Cabin gateway ..." with several.
        self.gw_name = f"The {self.gw.place} gateway" if MULTI else "Gateway"
        Mesh.instances.append(self)
        self.iface = None
        self.host = None
        self.lost = threading.Event()
        self.ready = threading.Event()
        self.last_rx = 0.0
        self.up_since = None
        self.outbox = queue.Queue(maxsize=200)
        self.pending = {}        # telegram message id -> unconfirmed send
        self.pending_lock = threading.Lock()
        self.epoch = 0           # bumps on every (re)connect
        self.boot = None         # node's reboot counter at the last connect
        self.rebooted = False
        self.tg_by_pkt = LRU()   # mesh packet id -> telegram message id
        self.pkt_by_tg = LRU()   # telegram message id -> (from, packet id, channel, is_dm)
        self.body_by_tg = LRU(500)  # telegram message id -> (text, entities) we forwarded
        self.reactions = LRU(500)   # telegram message id -> [[emoji, name, node], ...]
        self.react_lock = threading.Lock()
        self.maps_dirty = False
        self.load_maps()
        pub.subscribe(self.on_receive, "meshtastic.receive")
        pub.subscribe(self.on_lost, "meshtastic.connection.lost")

    # ----- connection -------------------------------------------------------
    def probe(self, host, timeout=0.6):
        try:
            with socket.create_connection((host, 4403), timeout=timeout):
                return True
        except OSError:
            return False

    def scan(self):
        net = ipaddress.ip_network(SCAN_CIDR, strict=False)
        hosts = [str(h) for h in net.hosts()]
        with ThreadPoolExecutor(64) as pool:
            found = [h for h, ok in zip(hosts, pool.map(self.probe, hosts)) if ok]
        log.info("scan of %s found port 4403 open on %s", SCAN_CIDR, found or "nothing")
        return found

    def candidates(self):
        """Yield ("serial", path) or ("tcp", host) places the node may be."""
        gw = self.gw
        if gw.serial:
            for path in sorted(glob.glob(gw.serial)) or [gw.serial]:
                yield "serial", path
            return
        if not gw.host and gw.primary:  # auto: a USB-attached ESP32 first, then the LAN
            for path in sorted(glob.glob(USB_GLOB)):
                yield "serial", path
        known = [gw.host]
        try:
            with open(gw.state_file) as f:
                known.append(f.read().strip())
        except OSError:
            pass
        known = [h for h in dict.fromkeys(known) if h and not h.startswith("/dev/")]
        # The node drops an API connection that arrives right after a bare port
        # check (it treats the check as a second client), so pause after checking.
        for h in known:
            if self.probe(h, 3):
                time.sleep(PROBE_SETTLE_S)
                yield "tcp", h
        if not gw.primary:  # only the first gateway is searched for on the LAN
            return
        found = [h for h in self.scan() if h not in known]
        if found:
            time.sleep(PROBE_SETTLE_S)
        for h in found:
            yield "tcp", h

    def connect(self):
        for kind, host in self.candidates():
            iface = None
            try:
                if kind == "serial":
                    iface = meshtastic.serial_interface.SerialInterface(host, timeout=60)
                else:
                    iface = meshtastic.tcp_interface.TCPInterface(host, timeout=60)
                num = iface.myInfo.my_node_num
                if num != self.num:
                    log.info("%s is !%08x, not %s; skipping", host, num, self.node_id)
                    iface.close()
                    continue
            except Exception as e:
                log.warning("connecting to %s failed: %s", host, e)
                if iface:
                    try:
                        iface.close()
                    except Exception:
                        pass
                continue
            self.keepalive(iface)
            boot = getattr(iface.myInfo, "reboot_count", None)
            self.rebooted = None not in (self.boot, boot) and boot != self.boot
            self.boot = boot
            self.epoch += 1
            self.iface, self.host = iface, host
            self.lost.clear()
            self.last_rx = time.time()
            self.up_since = time.time()
            os.makedirs(STATE_DIR, exist_ok=True)
            with open(self.gw.state_file, "w") as f:
                f.write(host)
            self.ready.set()
            return
        raise RuntimeError(f"gateway node {self.node_id} not found")

    @staticmethod
    def keepalive(iface):
        s = getattr(iface, "socket", None)
        if not s:
            return
        s.setsockopt(socket.SOL_SOCKET, socket.SO_KEEPALIVE, 1)
        for opt, val in (("TCP_KEEPIDLE", 60), ("TCP_KEEPINTVL", 15), ("TCP_KEEPCNT", 4)):
            if hasattr(socket, opt):
                s.setsockopt(socket.IPPROTO_TCP, getattr(socket, opt), val)

    def teardown(self):
        self.ready.clear()
        iface, self.iface = self.iface, None
        if iface:
            try:
                iface.close()
            except Exception:
                pass

    def on_lost(self, interface):
        if interface is self.iface:
            log.warning("connection to the node was lost")
            self.lost.set()

    def enabled_channels(self):
        try:
            return [c.index for c in self.iface.localNode.channels if c.role != 0]
        except Exception:
            return [CHANNEL]

    def read_last_up(self):
        try:
            with open(self.gw.last_up_file) as f:
                return float(f.read().strip())
        except (OSError, ValueError):
            return None

    def mark_up(self):
        try:
            os.makedirs(STATE_DIR, exist_ok=True)
            with open(self.gw.last_up_file, "w") as f:
                f.write(f"{time.time():.0f}")
        except OSError:
            pass

    def outage_text(self, since, until):
        text = (f"🟢 {self.gw_name} was offline {hm(since)}–{hm(until)} ({duration(until - since)}); "
                f"back now at {self.host}.")
        if self.tg.net_fail_at > since:
            text += " The bridge lost its internet too, so its own network was probably down."
        return text

    def run(self):
        delay, down_since, first = 5, time.time(), True
        notice = None  # the 🔴 notice for the current outage, once one is due
        while True:
            try:
                self.connect()
                me = self.name_of(self.num)
                log.info("connected to %s (%s) at %s (reboot count %s)", me, self.node_id,
                         self.host, self.boot)
                if self.rebooted:
                    which = f"{self.gw.place} gateway" if MULTI else "gateway"
                    self.tg.send(f"ℹ️ The {which} radio restarted (restart #{self.boot}), from a "
                                 "power blip or a crash. If this repeats, check its power supply.",
                                 where=GATEWAY_TOPIC, silent=True)
                    self.resend_lost()
                for index in self.enabled_channels():
                    self.tg.ensure(self.channel_topic(index, self.channel_name(index)))
                if first:
                    last_up = self.read_last_up()
                    if last_up is None or time.time() - last_up > QUIET_RESTART_S:
                        since = f"; it was off since {hm(last_up)}" if last_up else ""
                        what = f"{self.gw.place} gateway" if MULTI else "Mesh gateway"
                        self.tg.send(f"🟢 {what} online: {me} ({self.node_id}) at "
                                     f"{self.host}{since}.", where=GATEWAY_TOPIC, silent=True)
                elif notice:
                    notice["cancelled"] = True  # not sent yet (Telegram down too)? drop it
                    self.tg.send(self.outage_text(down_since, time.time()), where=GATEWAY_TOPIC,
                                 silent=True, edit_of=notice)
                else:
                    log.info("back after %s; too short to mention",
                             duration(time.time() - down_since))
                first, notice, delay = False, None, 5
                self.mark_up()
                last_beat = time.time()
                while not self.lost.wait(30):
                    self.mark_up()
                    self.save_maps()
                    self.expire_pending()
                    if time.time() - self.last_rx > WATCHDOG_S:
                        raise RuntimeError(f"nothing from the node for {WATCHDOG_S}s")
                    if time.time() - last_beat > 300:
                        self.iface.sendHeartbeat()
                        last_beat = time.time()
                down_since = time.time()
            except Exception as e:
                log.warning("mesh: %s", e)
                if self.ready.is_set():
                    down_since = time.time()
            self.teardown()
            if not notice and not first and time.time() - down_since > DOWN_NOTICE_S:
                notice = {"id": None}
                self.tg.send(f"🔴 {self.gw_name} {self.node_id} offline since {hm(down_since)}; retrying. "
                             "Messages you send now wait until it is back.", where=GATEWAY_TOPIC,
                             holder=notice)
            time.sleep(delay)
            delay = min(delay * 2, 300)

    # ----- reply bookkeeping (survives restarts) ----------------------------
    def load_maps(self):
        try:
            with open(self.gw.maps_file) as f:
                data = json.load(f)
            for pkt, tg_id in data.get("tg_by_pkt", []):
                self.tg_by_pkt.put(pkt, tg_id)
            for tg_id, *rest in data.get("pkt_by_tg", []):
                self.pkt_by_tg.put(tg_id, tuple(rest))
            for tg_id, text, entities in data.get("body_by_tg", []):
                self.body_by_tg.put(tg_id, (text, entities))
            for tg_id, tally in data.get("reactions", []):
                self.reactions.put(tg_id, tally)
        except (OSError, ValueError, TypeError):
            pass

    def save_maps(self):
        if not self.maps_dirty:
            return
        self.maps_dirty = False
        try:
            data = {"tg_by_pkt": list(self.tg_by_pkt.items())[-1000:],
                    "pkt_by_tg": [[k, *v] for k, v in list(self.pkt_by_tg.items())[-1000:]],
                    "body_by_tg": [[k, *v] for k, v in list(self.body_by_tg.items())[-300:]],
                    "reactions": [[k, v] for k, v in list(self.reactions.items())[-300:]]}
            os.makedirs(STATE_DIR, exist_ok=True)
            path = self.gw.maps_file
            with open(path + ".tmp", "w") as f:
                json.dump(data, f)
            os.replace(path + ".tmp", path)
        except (OSError, RuntimeError) as e:  # RuntimeError: changed while copying; next time
            self.maps_dirty = True
            log.debug("saving message map: %s", e)

    # ----- topics -----------------------------------------------------------
    def channel_topic(self, index, name):
        gw = self.gw
        if not MULTI:
            return Topic(f"ch:{index}", f"📢 {name}", gw.colors[0],
                         f"Public channel {name}. Everyone in radio range can read it. "
                         f"Anything you write in this topic goes out on {name}.", keep_title=True)
        title = f"📢 {gw.place}" + (f" · {name}" if index else "")
        return Topic(f"{gw.kp}ch:{index}", title, gw.colors[0],
                     f"{name} as heard by the {gw.place} gateway ({self.name_of(self.num)}). "
                     f"Everyone in radio range there can read it. Anything you write in this "
                     f"topic goes out on {name} in {gw.place}; replies go out there too.",
                     keep_title=True)

    def dm_topic(self, num, name):
        gw = self.gw
        key = f"{gw.kp}dm:{num}"
        title, via = f"✉️ {name}", ""
        if MULTI:
            via = f" through the {gw.place} gateway"
            with self.tg.lock:
                elsewhere = any(k != key and k.rsplit("/", 1)[-1] == f"dm:{num}" for k in self.tg.topics)
            if elsewhere:  # the same person in two places: say which this is
                title += f" · {gw.place}"
        return Topic(key, title, gw.colors[1],
                     f"Direct messages with {name} (!{num:08x}){via}. Anything you write in "
                     "this topic goes to them as a DM.")

    # ----- mesh -> telegram -------------------------------------------------
    def name_of(self, num):
        iface = self.iface
        user = ((iface.nodesByNum or {}).get(num, {}) if iface else {}).get("user", {})
        return ALIASES.get(num) or user.get("longName") or user_of(num).get("longName") or f"!{num:08x}"

    def channel_name(self, index):
        try:
            node = self.iface.localNode
            name = node.channels[index].settings.name
            if name:
                return name
            preset = node.localConfig.lora.modem_preset
            enum = type(node.localConfig.lora).ModemPreset
            return "".join(w.title() for w in enum.Name(preset).split("_"))
        except Exception:
            return f"ch{index}"

    def on_receive(self, packet, interface):
        if interface is not self.iface:
            return
        self.last_rx = time.time()
        d = packet.get("decoded") or {}
        if d.get("portnum") != "TEXT_MESSAGE_APP":
            return
        frm, to = packet.get("from"), packet.get("to")
        if frm in GATEWAY_NUMS or to not in (self.num, BROADCAST):
            return  # our own messages, also when another of our gateways hears them
        text = d.get("text") or ""
        is_dm = to == self.num
        ch = packet.get("channel", 0)
        name = self.name_of(frm)
        pkt_id = packet.get("id")
        reply_to = self.tg_by_pkt.get(d.get("replyId")) if d.get("replyId") else None
        is_reaction = bool(d.get("emoji"))
        if is_reaction and not reply_to:
            log.info("%s reacted %s to a message not in Telegram; skipped", name, text)
            return
        meta = []
        if packet.get("hopStart") is not None and packet.get("hopLimit") is not None:
            hops = packet["hopStart"] - packet["hopLimit"]
            if hops:
                meta.append(f"{hops} hop{'s' if hops > 1 else ''}")
            elif packet.get("rxSnr") is not None:
                # SNR is measured on the last radio link only, so it describes the
                # sender's signal only when nothing relayed the message.
                meta.append(f"direct, SNR {packet['rxSnr']:.0f}")
            else:
                meta.append("direct")
        # Header, kept to one line on a phone: the name, then in a channel either a
        # link on the name to their ✉️ topic or, until that topic exists, a tappable
        # /dm_<id> that opens it; then hops. A ✉️ topic needs neither.
        msg = Rich()
        link = None if is_dm else self.tg.topic_link(f"{self.gw.kp}dm:{frm}")
        msg.add(name, {"type": "bold"}, link and {"type": "text_link", "url": link})
        if self.tg.forum is False:
            if not name.startswith("!"):
                meta.insert(0, f"!{frm:08x}")
        elif not is_dm and not link:
            msg.add(" ").add(f"/dm_{frm:08x}", {"type": "bot_command"})
        if meta:
            msg.add(" · " + " · ".join(meta))
        if is_reaction:
            msg.add(f" reacted {text}")
        else:
            self.add_body(msg, frm, text, is_dm, reply_to, d.get("replyId"))
        place = f"{self.gw.place} · " if MULTI else ""
        if is_dm:
            where, prefix = self.dm_topic(frm, name), f"✉️ {place}DM from "
        else:
            chname = self.channel_name(ch)
            where, prefix = self.channel_topic(ch, chname), f"💬 {place}{chname} · "
        if is_reaction:
            def fallback():  # no reaction or edit can show it: a quiet reply
                self.tg.send(msg.text, where=where, reply_to=reply_to, flat_prefix=prefix,
                             entities=msg.entities, silent=True)
            self.on_reaction(reply_to, frm, name, text, fallback)
            return

        def remember(sent):
            tg_id = sent["message_id"]
            self.pkt_by_tg.put(tg_id, (frm, pkt_id, ch, is_dm))
            self.body_by_tg.put(tg_id, (sent.get("text") or "", sent.get("entities")))
            if pkt_id:
                self.tg_by_pkt.put(pkt_id, tg_id)
            self.maps_dirty = True

        self.tg.send(msg.text, where=where, reply_to=reply_to, on_sent=remember,
                     flat_prefix=prefix, entities=msg.entities)

    def my_names(self):
        """What people on the mesh call you: the gateway's and MESH_MY_NODES' long and
        short names and ids."""
        names = set()
        for num in (*GATEWAY_NUMS, *MY_NODES):
            user = user_of(num)
            long_name, short = (user.get("longName") or "").strip(), (user.get("shortName") or "").strip()
            for n in (long_name, re.sub(r"\s*\(.*\)$", "", long_name)):  # "Base 1 (unattended)"
                if len(n) >= 3:
                    names.add(n)
            if len(short) >= 3 and short.isalnum():  # emoji or two letters would match too much
                names.add(short)
            names.update((f"!{num:08x}", f"{num:08x}"))
        return names

    def add_body(self, msg, frm, text, is_dm, reply_to, reply_id):
        """The message text under the header. A reply whose original never reached
        Telegram says so. In a channel, a mention of you (or a reply to your node) tags
        the group's owner, which notifies them even in a muted topic."""
        if reply_id and not reply_to:
            msg.add("\n").add("↩ reply to a message not in this chat", {"type": "italic"})
        msg.add("\n")
        owner = self.tg.owner
        if is_dm or frm in MY_NODES or frm in GATEWAY_NUMS or not owner:
            msg.add(text)
            return
        tag = {"type": "text_mention", "user": owner}
        pos = 0
        for a, b in mention_spans(text, self.my_names(), MENTION_AT_ONLY):
            msg.add(text[pos:a]).add(text[a:b], tag)
            pos = b
        msg.add(text[pos:])
        replied = self.pkt_by_tg.get(reply_to) if reply_to else None
        if pos == 0 and replied and (replied[0] in MY_NODES or replied[0] in GATEWAY_NUMS):
            msg.add(" ").add("🔔", tag)

    def on_reaction(self, tg_id, frm, name, emoji, fallback):
        """A mesh emoji reaction to a Telegram message: shown as a Telegram reaction
        (one per message, from Telegram's set). On a message the bot forwarded, a line
        under it also says who reacted with what, including emoji Telegram lacks."""
        with self.react_lock:
            tally = [r for r in self.reactions.get(tg_id, []) if r[2] != frm]  # one per node
            tally.append([emoji, name, frm])
            self.reactions.put(tg_id, tally)
            self.maps_dirty = True
        shown = pick_reaction(tally)
        body = self.body_by_tg.get(tg_id)  # None: a message you sent, or forgotten

        def task():
            reacted = False
            if shown:
                try:
                    self.tg.call("setMessageReaction", chat_id=TG_CHAT_ID, message_id=tg_id,
                                 reaction=[{"type": "emoji", "emoji": shown}])
                    reacted = True
                except TelegramError as e:
                    log.info("reaction %s on %s refused: %s", shown, tg_id, e)
            if body:
                text, entities = body
                line = reaction_line(tally)
                r = Rich().add(text + "\n\n").add(line, {"type": "italic"})
                try:
                    self.tg.post(r.text, None, entities=(entities or []) + r.entities, edit=tg_id)
                    return
                except TelegramError as e:
                    log.info("could not edit %s for a reaction: %s", tg_id, e)
            if not (reacted and tg_reaction(emoji) == shown):
                fallback()  # this emoji is not what the one reaction shows

        self.tg.do(task)

    # ----- telegram -> mesh -------------------------------------------------
    def queue_text(self, tg_msg_id, text, thread, dest=BROADCAST, channel=CHANNEL, reply_id=None):
        chunks = split_text(text)
        if len(chunks) > MAX_CHUNKS:
            self.tg.send(f"Too long for the mesh ({len(chunks)} parts); keep it under "
                         f"about {MAX_CHUNKS * 190} characters.", thread, reply_to=tg_msg_id)
            return
        try:
            self.outbox.put_nowait((tg_msg_id, thread, chunks, dest, channel, reply_id, 0))
        except queue.Full:
            self.tg.send("Mesh send queue is full; try again later.", thread, reply_to=tg_msg_id)
            return
        if not self.ready.is_set():
            self.tg.send(f"{self.gw_name} is offline; this goes out when it reconnects.", thread,
                         reply_to=tg_msg_id)

    def sender_loop(self):
        while True:
            item = self.outbox.get()
            tg_msg_id, thread, chunks, dest, channel, reply_id, attempt = item
            self.ready.wait()
            results = {"ok": 0, "fail": None, "n": len(chunks)}
            lock = threading.Lock()

            def on_response(resp, results=results, tg_msg_id=tg_msg_id, thread=thread):
                routing = (resp.get("decoded") or {}).get("routing") or {}
                reason = routing.get("errorReason", "NONE")
                with lock:
                    if reason == "NONE":
                        results["ok"] += 1
                        if results["ok"] == results["n"] and not results["fail"]:
                            self.settle(tg_msg_id)
                            if tg_msg_id not in self.reactions:
                                self.tg.react(tg_msg_id, "👌")
                    elif not results["fail"]:
                        self.settle(tg_msg_id)
                        results["fail"] = reason
                        self.tg.react(tg_msg_id, "👎")
                        why = {"MAX_RETRANSMIT": "nobody relayed or answered",
                               "NO_RESPONSE": "no answer"}.get(reason, reason)
                        self.tg.send(f"Not confirmed on the mesh: {why}.", thread,
                                     reply_to=tg_msg_id)

            with self.pending_lock:
                self.pending[tg_msg_id] = {"item": item, "at": time.time(), "epoch": self.epoch}
            try:
                for chunk in chunks:
                    pkt = self.iface.sendData(
                        chunk.encode(), destinationId=dest, portNum=TEXT_PORT,
                        wantAck=True, onResponse=on_response, onResponseAckPermitted=True,
                        channelIndex=channel, replyId=reply_id)
                    if pkt is not None and getattr(pkt, "id", None):
                        self.tg_by_pkt.put(pkt.id, tg_msg_id)
                        self.maps_dirty = True
                    time.sleep(1.5)
                self.tg.react(tg_msg_id, "✍")
            except Exception as e:
                log.warning("mesh send failed: %s", e)
                self.settle(tg_msg_id)
                self.tg.send(f"Could not hand that to the radio ({e}); retrying when "
                             "the gateway reconnects.", thread, reply_to=tg_msg_id)
                self.lost.set()
                try:
                    self.outbox.put_nowait(item)
                except queue.Full:
                    pass
                time.sleep(5)

    def settle(self, tg_msg_id):
        with self.pending_lock:
            self.pending.pop(tg_msg_id, None)

    def resend_lost(self):
        """The node restarted: sends it had not confirmed died with its queue."""
        with self.pending_lock:
            lost = [p for p in self.pending.values() if p["epoch"] < self.epoch]
            for p in lost:
                self.pending.pop(p["item"][0], None)
        for p in lost:
            item = p["item"]
            tg_msg_id, thread = item[0], item[1]
            if item[6] >= 1:
                self.tg.react(tg_msg_id, "🤷")
                self.tg.send("The radio restarted again before confirming this. Please send it "
                             "again.", thread, reply_to=tg_msg_id)
                continue
            log.info("radio restarted; resending telegram message %s", tg_msg_id)
            self.tg.send("↻ The radio restarted before confirming this; sending it again.",
                         thread, reply_to=tg_msg_id)
            try:
                self.outbox.put_nowait(item[:6] + (item[6] + 1,))
            except queue.Full:
                pass

    def expire_pending(self):
        now = time.time()
        with self.pending_lock:
            old = [p for p in self.pending.values() if now - p["at"] > ACK_TIMEOUT_S]
            for p in old:
                self.pending.pop(p["item"][0], None)
        for p in old:
            tg_msg_id, thread = p["item"][0], p["item"][1]
            self.tg.react(tg_msg_id, "🤷")
            self.tg.send("No confirmation from the radio, so it may not have gone out.", thread,
                         reply_to=tg_msg_id)

    # ----- commands ---------------------------------------------------------
    def trace(self, num, thread, reply_to):
        if not self.ready.is_set():
            self.tg.send(f"{self.gw_name} is offline; try again when it is back.", thread, reply_to=reply_to)
            return
        target, answered = self.name_of(num), threading.Event()

        def on_response(p):
            answered.set()
            d = p.get("decoded") or {}
            if d.get("portnum") == "ROUTING_APP":
                reason = (d.get("routing") or {}).get("errorReason", "NONE")
                if reason != "NONE":
                    self.tg.send(f"Trace to {target} failed: {reason}.", thread, reply_to=reply_to)
                return
            rd = mesh_pb2.RouteDiscovery()
            rd.ParseFromString(d.get("payload") or b"")
            self.tg.send(self.trace_text(p, rd, target), thread, reply_to=reply_to)

        self.iface.sendData(mesh_pb2.RouteDiscovery(), destinationId=num, portNum=TRACE_PORT,
                            wantResponse=True, onResponse=on_response, channelIndex=CHANNEL)
        self.tg.send(f"Tracing the path to {target}; this can take up to a minute.", thread,
                     reply_to=reply_to)

        def give_up():
            if not answered.is_set():
                self.tg.send(f"Trace to {target}: no answer within 2 minutes. It may be out of "
                             "range, asleep, or the mesh dropped the trace.", thread,
                             reply_to=reply_to)
        threading.Timer(120, give_up).start()

    def trace_text(self, p, rd, target):
        def hop(n):
            return "unknown relay" if n == BROADCAST else self.name_of(n)

        def snr(v):
            if v == UNKNOWN_SNR:
                return "?"
            db = v / 4
            mark = "🟢" if db >= -7 else ("🟡" if db >= -15 else "🔴")
            return f"{mark} {db:+.1f} dB"

        def leg(path, snrs):
            if len(snrs) != len(path) - 1:
                return " → ".join(hop(n) for n in path)
            out = hop(path[0])
            for n, v in zip(path[1:], snrs):
                out += f" → {hop(n)} ({snr(v)})"
            return out

        me, them = p["to"], p["from"]
        lines = [f"Path to {target}:", "Out: " + leg([me, *rd.route, them], list(rd.snr_towards))]
        if p.get("hopStart") is not None and len(rd.snr_back) == len(rd.route_back) + 1:
            lines.append("Back: " + leg([them, *rd.route_back, me], list(rd.snr_back)))
        hops = len(rd.route)
        lines.append("Direct link, no relay needed." if hops == 0 else
                     f"{hops} relay{'s' if hops > 1 else ''} in between.")
        lines.append("Signal: 🟢 solid (above -7 dB), 🟡 workable, 🔴 marginal (LongFast gives "
                     "out near -20 dB).")
        return "\n".join(lines)

    def rename(self, arg, thread, reply_to):
        long_name, _, short_name = (x.strip() for x in arg.partition("|"))
        if not long_name:
            self.tg.send("Usage: /rename <long name> [| <short name, up to 4 characters>]",
                         thread, reply_to=reply_to)
            return
        if len(long_name.encode()) > 39 or len(short_name.encode()) > 4:
            self.tg.send("Too long: the long name fits 39 bytes and the short name 4 bytes "
                         "(an emoji counts as 4).", thread, reply_to=reply_to)
            return
        if not self.ready.is_set():
            self.tg.send(f"{self.gw_name} is offline; try again when it is back.", thread, reply_to=reply_to)
            return
        try:
            self.iface.localNode.setOwner(long_name=long_name, short_name=short_name or None)
        except BaseException as e:  # the library calls sys.exit on some errors
            self.tg.send(f"Rename failed: {e!r}", thread, reply_to=reply_to)
            return
        user = (self.iface.nodesByNum or {}).get(self.num, {}).setdefault("user", {})
        user["longName"] = long_name
        if short_name:
            user["shortName"] = short_name
        which = f"The {self.gw.place} gateway" if MULTI else "The gateway"
        self.tg.send(f"{which} is now “{long_name}”" + (f" ({short_name})" if short_name else "")
                     + ". Other nodes see the new name when it next announces itself, usually "
                     "within minutes.", thread, reply_to=reply_to)

    def hops(self, arg, thread, reply_to):
        def say(text):
            self.tg.send(text, thread, reply_to=reply_to)
        if not self.ready.is_set():
            say(f"{self.gw_name} is offline; try again when it is back.")
            return
        lora = self.iface.localNode.localConfig.lora
        old, arg = lora.hop_limit, arg.strip()
        if not arg:
            which = f"the {self.gw.place} gateway" if MULTI else "the gateway"
            say(f"Messages from {which} may take up to {old} relay{'s' if old != 1 else ''}. "
                "Change it with /hops <1-7>; 3 is the usual setting. This only affects what the "
                "gateway sends; other people's messages travel as far as their own setting allows.")
            return
        if not arg.isdigit() or not 1 <= int(arg) <= 7:
            say("Usage: /hops <1-7>, e.g. /hops 4. Plain /hops shows the current value.")
            return
        new = int(arg)
        if new == old:
            say(f"The hop limit is already {old}.")
            return
        try:
            lora.hop_limit = new
            self.iface.localNode.writeConfig("lora")
        except BaseException as e:  # the library calls sys.exit on some errors
            lora.hop_limit = old
            say(f"Could not change the hop limit: {e!r}")
            return
        log.info("hop limit %d -> %d", old, new)
        text = f"Hop limit changed from {old} to {new}. The radio keeps running; no restart needed."
        if new > 3:
            text += (" Each extra hop adds airtime for everyone nearby, so set it back with "
                     "/hops 3 when you no longer need the reach.")
        say(text)

    def find_node(self, ref):
        nodes = (self.iface.nodesByNum or {}) if self.iface else {}
        ref_l = ref.lower().lstrip("!")
        try:
            num = int(ref_l, 16)
            if len(ref_l) == 8:
                return num, None
        except ValueError:
            pass
        exact, partial = [], []
        for num, n in nodes.items():
            u = n.get("user") or {}
            names = [u.get("longName", "").lower(), u.get("shortName", "").lower(),
                     ALIASES.get(num, "").lower()]
            if ref_l in names:
                exact.append(num)
            elif any(ref_l in x for x in names if x):
                partial.append(num)
        hits = exact or partial
        if len(hits) == 1:
            return hits[0], None
        if not hits:
            return None, f"No node matches '{ref}'. Try /nodes."
        names = ", ".join(f"{self.name_of(h)} (!{h:08x})" for h in hits[:8])
        return None, f"'{ref}' matches several nodes: {names}"

    def nodes_text(self):
        if not self.iface:
            return "Gateway is offline."
        now, rows = time.time(), []
        for num, n in (self.iface.nodesByNum or {}).items():
            heard = n.get("lastHeard") or 0
            if num == self.num or now - heard > 3 * 3600:
                continue
            hops = n.get("hopsAway")
            hop_s = "direct" if hops == 0 else (f"{hops} hops" if hops is not None else "? hops")
            snr = n.get("snr")
            snr_s = f" · SNR {snr}" if snr is not None and hops == 0 else ""
            rows.append((heard, f"{self.name_of(num)} (!{num:08x}) · {hop_s}{snr_s} · "
                                f"{(now - heard) / 60:.0f} min ago"))
        rows.sort(reverse=True)
        if not rows:
            return "No nodes heard in the last 3 hours."
        return f"{len(rows)} nodes heard in the last 3 hours:\n" + "\n".join(r for _, r in rows[:40])

    def status_text(self):
        if not self.ready.is_set():
            return f"🔴 {self.gw_name} {self.node_id} is offline; reconnecting."
        mins = (time.time() - self.up_since) / 60
        info = self.iface.getMyNodeInfo() or {}
        dm = info.get("deviceMetrics") or {}
        util = dm.get("channelUtilization")
        util_s = f" · channel busy {util:.0f}%" if util is not None else ""
        hop_s = f" · hop limit {self.iface.localNode.localConfig.lora.hop_limit}"
        place = f"{self.gw.place}: " if MULTI else ""
        return (f"🟢 {place}{self.name_of(self.num)} ({self.node_id}) at {self.host}, connected "
                f"{mins:.0f} min · last packet {time.time() - self.last_rx:.0f}s ago{util_s}{hop_s}")


def media_help():
    if not MEDIA_ON:
        return "Only text goes over the mesh; photos and files stay here.\n"
    keep = f" and the files are deleted after {MEDIA_KEEP_DAYS} days" if MEDIA_KEEP_DAYS else ""
    return ("Photos, videos and files (up to 20 MB) go out as short links with their caption; "
            f"location data is removed first{keep}.\n")


HELP_TOPICS = (
    "Each conversation has its own topic:\n"
    "📢 LongFast: the public channel; write there to post to everyone in range.\n"
    "✉️ <name>: one per person; write there to DM them.\n"
    "🛰 Gateway: notices when the radio is offline for a while.\n"
    "In 📢, tap /dm_… next to a sender to open a DM topic with them; once it exists, "
    "their name links to it instead.\n"
    "A message naming your node tags you, so it notifies you even with 📢 muted.\n"
    + media_help() +
    "Reply to a message to answer it on the mesh (Meshtastic apps show it as a reply). "
    "Reply with /dm <text> to answer its sender privately instead.\n"
    "/dm <name or !id> <text>: DM someone new (opens their topic)\n"
    "/nodes: nodes heard in the last 3 hours\n"
    "/trace <name or !id>: radio path and signal strength to a node\n"
    "/rename <long name> | <short>: change the gateway's name on the mesh\n"
    "/hops [1-7]: show or set how far the gateway's own messages may travel\n"
    "/status: gateway state\n"
    "Reactions on your message: ✍ handed to the radio, 👌 relayed or delivered, "
    "👎 nobody picked it up. Emoji reactions from the mesh show as reactions too; "
    "under a forwarded message a line says who reacted.")
if MULTI:
    _places = " and ".join(g.place for g in GATEWAYS)
    HELP_TOPICS = (
        f"Gateways in {_places}. Each place has its own topics:\n"
        "📢 <place>: the public channel as heard there; write there to post from that place.\n"
        "✉️ <name>: one per person, coloured like their place's 📢; write there to DM them.\n"
        "🛰 Gateway: notices when a radio is offline for a while.\n"
        "A reply goes out from the gateway that heard the message you reply to.\n"
        "In 📢, tap /dm_… next to a sender to open a DM topic with them; once it exists, "
        "their name links to it instead.\n"
        "A message naming one of your nodes tags you, so it notifies you even with 📢 muted.\n"
        + media_help() +
        "Reply with /dm <text> to answer a sender privately.\n"
        "/dm <name or !id> <text>: DM someone new, from the place that last heard them\n"
        "/nodes, /status: in a place's topic, that gateway; in 🛰 Gateway, all of them\n"
        "/trace <name or !id>: radio path and signal strength to a node\n"
        "/rename <long name> | <short>, /hops [1-7]: send them in a place's topic, for that gateway\n"
        "Reactions on your message: ✍ handed to the radio, 👌 relayed or delivered, "
        "👎 nobody picked it up. Emoji reactions from the mesh show as reactions too.")
HELP_FLAT = (
    "Write a message here and it goes out on the mesh (LongFast) from the gateway node.\n"
    "Reply to a forwarded message to answer it: a DM gets a DM back. Reply with "
    "/dm <text> to answer a channel message privately.\n"
    "/dm <name or !id> <text>: direct message\n"
    "/nodes: nodes heard in the last 3 hours\n"
    "/status: gateway state\n"
    "Reactions on your message: ✍ handed to the radio, 👌 relayed or delivered, "
    "👎 nobody picked it up.\n"
    "Tip: in a group with Topics on, each conversation gets its own topic.")
MEDIA = {"photo": "photos", "sticker": "stickers", "document": "files", "voice": "voice messages",
         "video": "videos", "audio": "audio", "animation": "GIFs", "video_note": "video messages",
         "location": "locations", "contact": "contacts", "poll": "polls"}
LINK_TTL_S = 120  # the "open the DM topic" link tidies itself away after this


def make_handler(tg, meshes):
    meshes = list(meshes) if isinstance(meshes, (list, tuple)) else [meshes]
    first = meshes[0]

    def mesh_of_key(key):
        """The gateway a topic belongs to; None for 🛰 Gateway and General."""
        if not key:
            return None
        for m in meshes:
            if m.gw.kp and key.startswith(m.gw.kp):
                return m
        return first if key.startswith(("ch:", "dm:")) else None

    def replied_to(msg):
        """(gateway, (from, packet id, channel, is_dm)) of a forwarded message replied to."""
        mid = (msg.get("reply_to_message") or {}).get("message_id")
        if mid:
            for m in meshes:
                target = m.pkt_by_tg.get(mid)
                if target:
                    return m, target
        return None

    def mesh_for_node(num):
        """The gateway that heard num most recently (the first one if none has)."""
        best, seen = first, -1
        for m in meshes:
            node = ((m.iface.nodesByNum or {}).get(num) if m.iface else None) or {}
            if node and (node.get("lastHeard") or 0) > seen:
                best, seen = m, node.get("lastHeard") or 0
        return best

    def find(ref, m):
        """Look a node up in gateway m, or in every gateway when m is None."""
        if m is not None:
            return (m, *m.find_node(ref))
        first_err = None
        for mm in meshes:
            num, err = mm.find_node(ref)
            if num is not None:
                return mesh_for_node(num), num, None
            first_err = first_err or err
        return None, None, first_err

    def open_dm(m, num, origin, cmd_mid):
        """Make sure num has a ✉️ topic, tidy away the tapped command, and leave a
        short-lived link to the topic where the command was tapped."""
        name = m.name_of(num)
        topic = m.dm_topic(num, name)

        def task():
            tid = tg.thread_for(topic)  # creates the topic (with its intro) if needed
            tg.delete(cmd_mid)
            url = tg.topic_link(topic.key)
            if not tid or not url or origin == tid:
                return
            r = Rich().add("✉️ ").add(f"Open the DM topic with {name}",
                                      {"type": "text_link", "url": url})
            sent = tg.post(r.text, origin, entities=r.entities, silent=True)
            threading.Timer(LINK_TTL_S, tg.delete, args=(sent["message_id"],)).start()

        tg.do(task)

    def route(mid, text, thread, key, replied):
        """Send text to wherever a message written here goes: the sender of the
        message it replies to (from the gateway that heard it), the topic's channel or
        person, or LongFast in a flat chat. False if this topic leads nowhere."""
        if replied:
            m, (frm, pkt_id, ch, is_dm) = replied
            if is_dm:
                m.queue_text(mid, text, thread, dest=frm, reply_id=pkt_id)
            else:
                m.queue_text(mid, text, thread, channel=ch, reply_id=pkt_id)
            return True
        m = mesh_of_key(key)
        k = key[len(m.gw.kp):] if m else ""
        if k.startswith("ch:"):
            m.queue_text(mid, text, thread, channel=int(k[3:]))
        elif k.startswith("dm:"):
            m.queue_text(mid, text, thread, dest=int(k[3:]))
        elif not tg.forum:
            first.queue_text(mid, text, thread)
        else:
            return False
        return True

    albums, albums_lock = {}, threading.Lock()
    uploads = ThreadPoolExecutor(max_workers=2)

    def take_media(msg, thread, key, replied):
        """Upload now, or for an album once all of its items are in."""
        gid = msg.get("media_group_id")
        if not gid:
            uploads.submit(send_media, [msg], thread, key, replied)
            return

        def flush():
            with albums_lock:
                album = albums.pop(gid)
            uploads.submit(send_media, album["msgs"], thread, key, album["replied"])

        with albums_lock:
            album = albums.setdefault(gid, {"msgs": [], "replied": None, "timer": None})
            album["msgs"].append(msg)
            album["replied"] = album["replied"] or replied
            if album["timer"]:
                album["timer"].cancel()
            album["timer"] = threading.Timer(ALBUM_WAIT_S, flush)
            album["timer"].daemon = True
            album["timer"].start()

    def upload(msg):
        kind, f, name, mime = media_item(msg)
        size = f.get("file_size") or 0
        if size > TG_DOWNLOAD_LIMIT:
            raise MediaError(f"{name or 'the ' + kind.replace('_', ' ')} is {size / 1e6:.0f} MB, "
                             "and Telegram lets the bot fetch at most 20 MB")
        try:
            data = tg.download(f["file_id"])
        except TelegramError as e:
            raise MediaError(f"Telegram wouldn't hand over {name or 'the file'} ({e})")
        data, mime, name = clean_media(data, kind, mime, name)
        key = new_media_key()
        s3_put(key, data, mime, name)
        return f"{MEDIA_BASE_URL}/{key}"

    def send_media(msgs, thread, key, replied):
        """Upload every item, then send the caption and all the links as one text."""
        msgs = sorted(msgs, key=lambda m: m["message_id"])
        head = next((m for m in msgs if m.get("caption")), msgs[0])
        mid = head["message_id"]
        try:
            links = [upload(m) for m in msgs]
        except MediaError as e:
            tg.send(f"Not sent: {e}.", thread, reply_to=mid, silent=True)
            return
        except Exception as e:
            log.warning("media upload failed: %s", scrub(e))
            tg.send("Not sent: the upload failed. Try again in a bit.", thread, reply_to=mid,
                    silent=True)
            return
        text = " ".join([(head.get("caption") or "").strip(), *links]).strip()
        if route(mid, text, thread, key, replied):  # show it as mesh users get it
            tg.send("\n".join(split_text(text)), thread, reply_to=mid, silent=True)

    def send_dm(m, mid, num, body, thread, key):
        m.queue_text(mid, body, thread, dest=num)
        if tg.forum and key != f"{m.gw.kp}dm:{num}":
            tg.send(f"➡️ You (via /dm): {body}", where=m.dm_topic(num, m.name_of(num)))

    def handle(msg):
        mid, text = msg["message_id"], (msg.get("text") or "").strip()
        forum = bool(tg.forum)
        thread = msg.get("message_thread_id") if msg.get("is_topic_message") else None
        key = tg.key_for_thread(thread) if thread else None
        replied = replied_to(msg)
        target = replied[1] if replied else None
        here = mesh_of_key(key)  # the gateway this topic belongs to (None: 🛰 or General)

        def say(reply, reply_to=None):
            tg.send(reply, thread, reply_to=reply_to)

        def one_gateway(what):
            """The gateway a gateway-wide command is for; None (after saying so) if unclear."""
            m = (replied[0] if replied else here) or (None if MULTI else first)
            if m is None:
                places = " or ".join(f"📢 {g.place}" for g in GATEWAYS)
                say(f"There are {len(meshes)} gateways: send {what} in {places} (or a ✉️ topic "
                    "of that place) so I know which one.", mid)
            return m

        if not text:
            kind = next((k for k in MEDIA if k in msg), None)
            meshbound = replied or not forum or here is not None
            if kind and meshbound and MEDIA_ON and media_item(msg):
                take_media(msg, thread, key, replied)
            elif kind and meshbound:
                note = f"Not sent: the mesh carries only text, so {MEDIA[kind]} can't go."
                if msg.get("caption"):
                    note += " Send the caption as a message if you want it on the mesh."
                tg.send(note, thread, reply_to=mid, silent=True)
            return  # service messages (topic created, member joined, ...)
        cmd, _, rest = text.partition(" ")
        cmd = cmd.split("@")[0].lower()
        rest = rest.strip()
        if cmd in ("/start", "/help"):
            say(HELP_TOPICS if forum else HELP_FLAT)
        elif cmd in ("/nodes", "/status"):
            ms = [here] if here else meshes
            parts = []
            for m in ms:
                body = m.nodes_text() if cmd == "/nodes" else m.status_text()
                parts.append(f"{m.gw.place}: {body}" if len(ms) > 1 and cmd == "/nodes" else body)
            say("\n\n".join(parts) if cmd == "/nodes" else "\n".join(parts))
        elif cmd == "/trace":
            if not rest:
                say("Usage: /trace <name or !id>", mid)
                return
            m, num, err = find(rest, here)
            if err:
                say(err, mid)
                return
            m.trace(num, thread, mid)
        elif cmd == "/rename":
            m = one_gateway("/rename")
            if m:
                m.rename(rest, thread, mid)
        elif cmd == "/hops":
            m = one_gateway("/hops")
            if m:
                m.hops(rest, thread, mid)
        elif cmd.startswith("/dm_"):  # tapped next to a sender in a channel topic
            try:
                num = int(cmd[4:], 16)
            except ValueError:
                say("Usage: /dm_<node id>, e.g. /dm_1a2b3c4d", mid)
                return
            m = here or mesh_for_node(num)
            if rest:
                send_dm(m, mid, num, rest, thread, key)
            elif forum:
                open_dm(m, num, thread, mid)
            else:
                say(f"Reply to their message with /dm <text>, or write /dm !{num:08x} <text>.",
                    mid)
        elif cmd == "/dm" and target and target[0] not in GATEWAY_NUMS:
            # /dm as a reply: answer the sender of that message privately, from the
            # gateway that heard it
            if rest:
                send_dm(replied[0], mid, target[0], rest, thread, key)
            elif forum:
                open_dm(replied[0], target[0], thread, mid)
            else:
                say("Usage: reply to a message with /dm <text>", mid)
        elif cmd == "/dm":
            ref, _, body = rest.partition(" ")
            body = body.strip()
            if not ref or not body:
                say("Usage: /dm <name or !id> <text>, or reply to someone's message with "
                    "/dm <text>", mid)
                return
            m, num, err = find(ref, here)
            if err:
                say(err, mid)
                return
            send_dm(m, mid, num, body, thread, key)
        elif text.startswith("/"):
            say("Unknown command. /help lists them.", mid)
        elif not route(mid, text, thread, key, replied):
            where = "a 📢 topic" if MULTI else "📢 LongFast"
            say(f"Nothing was sent from this topic. Write in {where} to post publicly, "
                "or in a ✉️ topic to DM someone. /dm <name> <text> opens a new DM topic.", mid)

    return handle


def main():
    logging.basicConfig(level=os.environ.get("LOG_LEVEL", "INFO"),
                        format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    for noisy in ("meshtastic", "urllib3"):
        logging.getLogger(noisy).setLevel(logging.WARNING)
    tg = Telegram()
    meshes = [Mesh(tg, gw) for gw in GATEWAYS]
    handle = make_handler(tg, meshes)

    try:
        tg.call("setMyCommands", commands=[
            {"command": "dm", "description": "Direct message a node: /dm <name or !id> <text>"},
            {"command": "nodes", "description": "Nodes heard in the last 3 hours"},
            {"command": "trace", "description": "Path and signal to a node: /trace <name or !id>"},
            {"command": "rename", "description": "Rename the gateway: /rename <long name> | <short>"},
            {"command": "hops", "description": "Show or set the gateway's hop limit: /hops [1-7]"},
            {"command": "status", "description": "Gateway state"},
            {"command": "help", "description": "How this works"}])
    except Exception as e:
        log.warning("setMyCommands: %s", scrub(e))

    log.info("gateways: %s", ", ".join(f"{g.place} {g.node_id}" + (f" at {g.host}" if g.host else "")
                                       for g in GATEWAYS))
    log.info("media uploads %s", f"go to {MEDIA_BASE_URL}" if MEDIA_ON else "are off (MEDIA_* not set)")

    def fatal(fn):  # a dead loop must take the process down so systemd restarts it
        def run():
            try:
                fn()
            except BaseException:
                log.exception("%s died", getattr(fn, "__qualname__", fn))
            os._exit(1)
        return run

    loops = [tg.sender_loop, lambda: tg.poll_loop(handle)]
    for m in meshes:
        loops += [m.sender_loop, m.run]
    threads = [threading.Thread(target=fatal(f), daemon=True) for f in loops]
    for t in threads:
        t.start()
    for t in threads:
        t.join()


if __name__ == "__main__":
    main()
