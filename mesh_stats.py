#!/usr/bin/env python3
"""Channel-use statistics for Meshtastic gateways: collect, keep, publish.

How busy is the radio channel, and with what?

- Every minute the collector asks each gateway node for its LocalStats. The request
  goes to the node itself and is answered inside it: nothing is transmitted. LocalStats
  carry the channel utilization the radio measures (all LoRa activity on the frequency,
  decodable or not, the node's own transmissions included), the node's own airtime, its
  noise floor and its packet counters (received, malformed, duplicates, relayed).
- Every packet the node passes to the API (channel broadcasts and messages to it) is
  logged: sender, type, hops, signal, size and airtime, computed as the firmware does.
  Message text and positions are never stored.

publish() turns the database into stats.json for dashboard/index.html, written to a
folder and/or uploaded to an S3-compatible bucket, every few minutes.

bridge.py runs this for its gateways. To run it without the Telegram bridge:
  python mesh_stats.py --node Home=192.168.1.20 [--node Cabin=serial:/dev/ttyACM0]
or list the nodes in STATS_NODES="Home=192.168.1.20,Cabin=serial:/dev/ttyACM0".
A node serves one API client at a time, so run either this or the bridge for a node.
Settings come from the environment (STATS_*, see README.md).
"""
import argparse
import json
import logging
import math
import os
import sqlite3
import tempfile
import threading
import time

import s3put

log = logging.getLogger("stats")


def env(name, default=""):
    return os.environ.get(name, default).strip()


STATE_DIR = os.path.expanduser(env("STATE_DIR", "~/.local/state/meshtastic-telegram"))
DB_PATH = os.path.expanduser(env("STATS_DB", os.path.join(STATE_DIR, "channel-stats.sqlite")))
SAMPLE_S = int(env("STATS_SAMPLE_S", "60"))
PUBLISH_S = int(env("STATS_PUBLISH_S", "300"))
KEEP_DAYS = int(env("STATS_KEEP_DAYS", "400"))  # packet rows; minute samples are kept
OUT_DIR = os.path.expanduser(env("STATS_OUT_DIR"))
S3_PREFIX = env("STATS_S3_PREFIX")  # e.g. "dash/": upload stats.json and index.html there
S3 = {k: env(f"STATS_S3_{k}") or env(f"MEDIA_S3_{k}")
      for k in ("ENDPOINT", "KEY", "SECRET")}
S3["BUCKET"] = env("STATS_S3_BUCKET") or env("MEDIA_BUCKET")
S3_REGION = env("STATS_S3_REGION") or "auto"  # "auto" for Cloudflare R2; the bucket's region elsewhere
HIDE_NAMES = env("STATS_HIDE_NAMES") in ("1", "true", "yes")
TITLE = env("STATS_TITLE", "Mesh channel use")
PAGE = os.path.join(os.path.dirname(os.path.abspath(__file__)), "dashboard", "index.html")
BROADCAST = 0xFFFFFFFF

# Modem presets as (bandwidth kHz, spreading factor, coding rate 4/x), from the firmware's
# modemPresetToParams. WIDE: the 2.4 GHz band (region LORA_24).
PRESETS = {
    "SHORT_TURBO": (500, 7, 5), "SHORT_FAST": (250, 7, 5), "SHORT_SLOW": (250, 8, 5),
    "MEDIUM_FAST": (250, 9, 5), "MEDIUM_SLOW": (250, 10, 5), "MEDIUM_TURBO": (500, 9, 5),
    "LONG_TURBO": (500, 11, 8), "LONG_FAST": (250, 11, 5), "LONG_MODERATE": (125, 11, 8),
    "LONG_SLOW": (125, 12, 8), "LITE_FAST": (125, 9, 5), "LITE_SLOW": (125, 10, 5),
    "NARROW_FAST": (62.5, 7, 6), "NARROW_SLOW": (62.5, 8, 6),
    "TINY_FAST": (15.6, 7, 5), "TINY_SLOW": (15.6, 8, 6),
}
WIDE_BW = {500: 1625.0, 250: 812.5, 125: 406.25}
BW_CODES = {31: 31.25, 62: 62.5, 200: 203.125, 400: 406.25, 800: 812.5, 1600: 1625.0}
PREAMBLE = 16  # symbols; Meshtastic uses 16 instead of LoRa's usual 8
HEADER_BYTES = 16  # Meshtastic's packet header, sent ahead of the payload


def radio_params(lora, region=None):
    """Preset name, region, bandwidth, spreading factor and coding rate of a LoRaConfig."""
    try:
        enum = type(lora)
        region = region or enum.RegionCode.Name(lora.region)
        if lora.use_preset:
            name = enum.ModemPreset.Name(lora.modem_preset)
            bw, sf, cr = PRESETS.get(name, PRESETS["LONG_FAST"])
            if region == "LORA_24":
                bw = WIDE_BW.get(bw, bw)
        else:
            name = "CUSTOM"
            bw = BW_CODES.get(lora.bandwidth, lora.bandwidth) or 250
            sf, cr = lora.spread_factor or 11, lora.coding_rate or 5
    except Exception:
        name, region, (bw, sf, cr) = "LONG_FAST", region or "?", PRESETS["LONG_FAST"]
    return {"preset": name, "region": region, "bw_khz": bw, "sf": sf, "cr": cr}


def airtime_ms(nbytes, bw_khz=250, sf=11, cr=5, **_):
    """Time on air of a LoRa packet of nbytes (header included), as the firmware computes it."""
    tsym = (1 << sf) / (bw_khz * 1000.0)
    de = 1 if tsym > 0.016 else 0  # low data rate optimization
    symbols = 8 + max(math.ceil((8 * nbytes - 4 * sf + 28 + 16) / (4 * (sf - 2 * de))) * cr, 0)
    return (PREAMBLE + 4.25 + symbols) * tsym * 1000


def on_air_bytes(packet):
    """Bytes a received packet took on air (header included), or None if unknown."""
    raw = packet.get("raw")
    if raw is None:
        return None
    try:
        if raw.WhichOneof("payload_variant") == "decoded":
            n = len(raw.decoded.SerializeToString())
            if getattr(raw, "pki_encrypted", False):
                n += 12  # PKI adds a nonce and an auth tag
        else:
            n = len(raw.encrypted)
    except Exception:
        return None
    return n + HEADER_BYTES


SCHEMA = """
CREATE TABLE IF NOT EXISTS samples (
  gw TEXT, ts INTEGER, chutil REAL, airtx REAL, noise REAL, online INTEGER, total INTEGER,
  uptime INTEGER, d_rx INTEGER, d_bad INTEGER, d_dupe INTEGER, d_tx INTEGER,
  d_relay INTEGER, d_cancel INTEGER, rx INTEGER, bad INTEGER, dupe INTEGER, tx INTEGER,
  relay INTEGER, cancel INTEGER);
CREATE INDEX IF NOT EXISTS samples_gw_ts ON samples (gw, ts);
CREATE TABLE IF NOT EXISTS packets (
  gw TEXT, ts INTEGER, src INTEGER, port TEXT, hops INTEGER, hop_start INTEGER,
  snr REAL, rssi INTEGER, bytes INTEGER, airtime_ms REAL, dm INTEGER);
CREATE INDEX IF NOT EXISTS packets_gw_ts ON packets (gw, ts);
CREATE TABLE IF NOT EXISTS nodes (num INTEGER PRIMARY KEY, long_name TEXT, short_name TEXT,
  updated INTEGER);
CREATE TABLE IF NOT EXISTS gateways (gw TEXT PRIMARY KEY, info TEXT, updated INTEGER);
"""
COUNTERS = ("numPacketsRx", "numPacketsRxBad", "numRxDupe", "numPacketsTx", "numTxRelay",
            "numTxRelayCanceled")


class Store:
    """The SQLite database, shared by every gateway's collector and the publisher."""

    def __init__(self, path=DB_PATH):
        os.makedirs(os.path.dirname(path) or ".", exist_ok=True)
        self.path = path
        self.db = sqlite3.connect(path, check_same_thread=False, isolation_level=None)
        self.lock = threading.Lock()
        with self.lock:
            self.db.execute("PRAGMA journal_mode=WAL")
            self.db.executescript(SCHEMA)

    def q(self, sql, args=()):
        with self.lock:
            return self.db.execute(sql, args).fetchall()


class GatewayStats:
    """Collects for one gateway node. Call on_connect, on_packet and request."""

    def __init__(self, store, node_id, place):
        self.store = store
        self.gw = "!" + node_id.lower().lstrip("!")
        self.num = int(self.gw[1:], 16)
        self.place = place
        self.radio = radio_params(None)
        self.prev = None  # the last sample's (ts, uptime, counters), for deltas
        self.named = {}   # node number -> when its name was last saved
        row = store.q("SELECT ts, uptime, rx, bad, dupe, tx, relay, cancel FROM samples "
                      "WHERE gw = ? ORDER BY ts DESC LIMIT 1", (self.gw,))
        if row:
            self.prev = (row[0][0], row[0][1], tuple(row[0][2:]))

    def on_connect(self, iface):
        lora = iface.localNode.localConfig.lora
        self.radio = radio_params(lora)
        me = (iface.nodesByNum or {}).get(self.num, {}).get("user", {})
        meta = getattr(iface, "metadata", None)
        info = {"place": self.place, "id": self.gw, "name": me.get("longName") or self.gw,
                "hw": me.get("hwModel"), "firmware": getattr(meta, "firmware_version", None),
                "hop_limit": getattr(lora, "hop_limit", None), **self.radio}
        self.store.q("INSERT OR REPLACE INTO gateways VALUES (?, ?, ?)",
                     (self.gw, json.dumps(info), int(time.time())))

    def request(self, iface):
        """Ask the node for its LocalStats. Addressed to itself, so it stays off the air."""
        from meshtastic.protobuf import portnums_pb2, telemetry_pb2
        t = telemetry_pb2.Telemetry()
        t.local_stats.CopyFrom(telemetry_pb2.LocalStats())
        iface.sendData(t, destinationId=self.num, portNum=portnums_pb2.PortNum.TELEMETRY_APP,
                       wantResponse=True)

    def on_packet(self, packet, iface=None):
        frm = packet.get("from")
        d = packet.get("decoded") or {}
        now = int(time.time())
        if frm == self.num:  # the node itself: our LocalStats answers, its own telemetry
            stats = (d.get("telemetry") or {}).get("localStats")
            if d.get("portnum") == "TELEMETRY_APP" and stats:
                self.sample(stats, now)
            return
        if frm is None or packet.get("viaMqtt"):
            return
        port = d.get("portnum") or ("ENCRYPTED" if packet.get("encrypted") is not None else "UNKNOWN")
        hs, hl = packet.get("hopStart"), packet.get("hopLimit")
        hops = hs - hl if hs is not None and hl is not None and hs >= hl else None
        n = on_air_bytes(packet)
        at = round(airtime_ms(n, **self.radio), 1) if n else None
        self.store.q("INSERT INTO packets VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                     (self.gw, now, frm, port, hops, hs, packet.get("rxSnr"), packet.get("rxRssi"),
                      n, at, int(packet.get("to") != BROADCAST)))
        self.remember_name(frm, d.get("user") if port == "NODEINFO_APP" else None, iface, now)

    def remember_name(self, num, user, iface, now):
        if not user and now - self.named.get(num, 0) < 86400:
            return
        if not user and iface is not None:
            user = (iface.nodesByNum or {}).get(num, {}).get("user")
        if user and (user.get("longName") or user.get("shortName")):
            self.store.q("INSERT OR REPLACE INTO nodes VALUES (?, ?, ?, ?)",
                         (num, user.get("longName"), user.get("shortName"), now))
            self.named[num] = now

    def sample(self, s, now):
        if self.prev and now - self.prev[0] < SAMPLE_S * 3 / 4:
            return  # a second answer, or stats the node sent on its own between our requests
        counters = tuple(int(s.get(k) or 0) for k in COUNTERS)
        uptime = int(s.get("uptimeSeconds") or 0)
        deltas = (None,) * len(counters)
        if self.prev and now - self.prev[0] <= 900:
            _, prev_up, prev_c = self.prev
            rebooted = uptime < prev_up or any(c < p for c, p in zip(counters, prev_c))
            deltas = counters if rebooted else tuple(c - p for c, p in zip(counters, prev_c))
        noise = s.get("noiseFloor")
        self.store.q("INSERT INTO samples VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, "
                     "?, ?, ?, ?, ?, ?)",
                     (self.gw, now, float(s.get("channelUtilization") or 0.0),
                      float(s.get("airUtilTx") or 0.0), float(noise) if noise else None,
                      s.get("numOnlineNodes"), s.get("numTotalNodes"), uptime, *deltas, *counters))
        self.prev = (now, uptime, counters)


# ----- export ---------------------------------------------------------------
RANGES = {"24h": 86400, "7d": 7 * 86400, "30d": 30 * 86400, "all": None}


def r2(x, nd=2):
    return None if x is None else round(x, nd)


def range_summary(store, gw, since, hide_names):
    where, args = "gw = ? AND ts >= ?", (gw, since or 0)
    (n, avg, busy_frac, tx_frac, rx, dupe, bad, relay), = store.q(
        "SELECT COUNT(*), AVG(chutil), SUM(chutil) / 100.0, SUM(airtx) / 100.0, SUM(d_rx), "
        f"SUM(d_dupe), SUM(d_bad), SUM(d_relay) FROM samples WHERE {where}", args)
    types = store.q("SELECT port, COUNT(*), SUM(airtime_ms) / 1000.0 FROM packets "
                    f"WHERE {where} GROUP BY port ORDER BY 3 DESC", args)
    nodes = store.q(
        "SELECT p.src, n.long_name, n.short_name, COUNT(*), SUM(p.airtime_ms) / 1000.0, "
        "AVG(p.hops), MAX(p.ts) FROM packets p LEFT JOIN nodes n ON n.num = p.src "
        f"WHERE p.{where.replace(' AND ts', ' AND p.ts')} GROUP BY p.src ORDER BY 5 DESC LIMIT 15",
        args)
    hops = dict(store.q(f"SELECT COALESCE(hops, -1), COUNT(*) FROM packets WHERE {where} "
                        "GROUP BY 1", args))
    heard = sum(t[1] for t in types)
    return {
        "from": since, "samples": n, "avg": r2(avg),
        "busy_s": r2((busy_frac or 0) * SAMPLE_S, 0), "tx_s": r2((tx_frac or 0) * SAMPLE_S, 0),
        "rx": rx, "dupes": dupe, "bad": bad, "relayed": relay, "heard": heard,
        "decoded_s": r2(sum(t[2] or 0 for t in types), 1),
        "types": [[p, c, r2(a or 0, 1)] for p, c, a in types],
        "nodes": [[f"!{num:08x}", None if hide_names else (long_name or short_name), c,
                   r2(a or 0, 1), r2(h, 1), last]
                  for num, long_name, short_name, c, a, h, last in nodes],
        "hops": [hops.get(i, 0) for i in range(8)] + [hops.get(-1, 0)],
    }


def snapshot(store, now=None, hide_names=HIDE_NAMES, title=TITLE):
    now = int(now or time.time())
    out = {"version": 1, "generated": now, "title": title, "sample_s": SAMPLE_S, "gateways": []}
    for gw, info, _ in store.q("SELECT gw, info, updated FROM gateways ORDER BY rowid"):
        info = json.loads(info)
        latest = store.q("SELECT ts, chutil, airtx, noise, online, total FROM samples "
                         "WHERE gw = ? ORDER BY ts DESC LIMIT 1", (gw,))
        first = store.q("SELECT MIN(ts) FROM samples WHERE gw = ?", (gw,))[0][0]
        recent = store.q("SELECT ts / 300 * 300, AVG(chutil), MAX(chutil) FROM samples "
                         "WHERE gw = ? AND ts >= ? GROUP BY 1 ORDER BY 1", (gw, now - 2 * 86400))
        hourly = store.q(
            "SELECT ts / 3600 * 3600 AS h, AVG(chutil), MAX(chutil), COUNT(*), SUM(d_rx), "
            "SUM(d_dupe), AVG(airtx) FROM samples WHERE gw = ? AND ts >= ? GROUP BY h ORDER BY h",
            (gw, now - 400 * 86400))
        heard = dict((h, (c, a)) for h, c, a in store.q(
            "SELECT ts / 3600 * 3600, COUNT(*), SUM(airtime_ms) / 1000.0 FROM packets "
            "WHERE gw = ? AND ts >= ? GROUP BY 1", (gw, now - 400 * 86400)))
        lt = latest[0] if latest else None
        out["gateways"].append({
            **info, "first": first,
            "latest": lt and {"ts": lt[0], "chutil": r2(lt[1]), "airtx": r2(lt[2]),
                              "noise": r2(lt[3], 1), "online": lt[4], "total": lt[5]},
            "recent": [[t, r2(a), r2(m)] for t, a, m in recent],
            # [hour, avg %, max %, samples, packets received, duplicates, own TX %,
            #  packets passed to the API, their airtime s]
            "hourly": [[h, r2(a), r2(m), n, rx, d, r2(tx), *heard.get(h, (0, 0))]
                       for h, a, m, n, rx, d, tx in hourly],
            "ranges": {name: range_summary(store, gw, now - span if span else None, hide_names)
                       for name, span in RANGES.items()},
        })
        for row in out["gateways"][-1]["hourly"]:
            row[-1] = r2(row[-1] or 0, 1)
    return out


class Publisher:
    """Writes stats.json and the dashboard page every PUBLISH_S seconds."""

    def __init__(self, store, out_dir=OUT_DIR, s3=S3, prefix=S3_PREFIX, every=PUBLISH_S,
                 hide_names=HIDE_NAMES, title=TITLE, region=S3_REGION):
        self.store, self.out_dir, self.every, self.region = store, out_dir, every, region
        self.s3 = s3 if prefix and all(s3.values()) else None
        self.prefix, self.hide_names, self.title = prefix, hide_names, title
        self.page_sent = None  # (page bytes, when) last uploaded
        self.pruned = 0

    @property
    def enabled(self):
        return bool(self.out_dir or self.s3)

    def describe(self):
        where = [w for w in (self.out_dir, self.s3 and f"bucket {self.s3['BUCKET']}/{self.prefix}") if w]
        return " and ".join(where) or "nowhere (no STATS_OUT_DIR or STATS_S3_PREFIX)"

    def start(self):
        threading.Thread(target=self.loop, name="stats-publisher", daemon=True).start()

    def loop(self):
        time.sleep(20)  # let the gateways connect and take a first sample
        while True:
            try:
                self.publish_once()
            except Exception as e:
                log.warning("publishing stats failed: %s", e)
            time.sleep(self.every)

    def publish_once(self):
        now = time.time()
        if now - self.pruned > 86400:
            self.store.q("DELETE FROM packets WHERE ts < ?", (int(now - KEEP_DAYS * 86400),))
            self.pruned = now
        body = json.dumps(snapshot(self.store, now, self.hide_names, self.title),
                          separators=(",", ":")).encode()
        with open(PAGE, "rb") as f:
            page = f.read()
        if self.out_dir:
            os.makedirs(self.out_dir, exist_ok=True)
            for name, data in (("stats.json", body), ("index.html", page)):
                fd, tmp = tempfile.mkstemp(dir=self.out_dir)
                with os.fdopen(fd, "wb") as f:
                    f.write(data)
                os.chmod(tmp, 0o644)
                os.replace(tmp, os.path.join(self.out_dir, name))
        if self.s3:
            put = lambda key, data, ctype: s3put.put(
                self.s3["ENDPOINT"], self.s3["BUCKET"], self.s3["KEY"], self.s3["SECRET"],
                self.prefix + key, data, ctype, {"cache-control": "public, max-age=60"},
                region=self.region)
            put("stats.json", body, "application/json")
            # The page rarely changes; send it when it does, and daily so a bucket
            # lifecycle rule never deletes it.
            if not self.page_sent or self.page_sent[0] != page or now - self.page_sent[1] > 86400:
                put("index.html", page, "text/html; charset=utf-8")
                self.page_sent = (page, now)


# ----- standalone -----------------------------------------------------------
def run_node(store, place, host, stop):
    """Keep one node connected and sampled, without the Telegram bridge."""
    import meshtastic.serial_interface
    import meshtastic.tcp_interface
    from pubsub import pub
    stats, delay = None, 5
    while not stop.is_set():
        iface, lost = None, threading.Event()
        try:
            if host.startswith("serial:"):
                iface = meshtastic.serial_interface.SerialInterface(host[7:], timeout=60)
            else:
                iface = meshtastic.tcp_interface.TCPInterface(host, timeout=60)
            num = iface.myInfo.my_node_num
            stats = stats or GatewayStats(store, f"!{num:08x}", place)

            def on_receive(packet, interface):
                if interface is iface:
                    stats.on_packet(packet, iface)

            def on_lost(interface):
                if interface is iface:
                    lost.set()
            pub.subscribe(on_receive, "meshtastic.receive")
            pub.subscribe(on_lost, "meshtastic.connection.lost")
            stats.on_connect(iface)
            log.info("%s: connected to !%08x at %s", place, num, host)
            delay = 5
            while not lost.is_set() and not stop.is_set():
                stats.request(iface)
                lost.wait(SAMPLE_S)
            pub.unsubscribe(on_receive, "meshtastic.receive")
            pub.unsubscribe(on_lost, "meshtastic.connection.lost")
        except Exception as e:
            log.warning("%s: %s", place, e)
        if iface:
            try:
                iface.close()
            except Exception:
                pass
        stop.wait(delay)
        delay = min(delay * 2, 300)


def parse_nodes(items):
    """["Home=192.168.1.20", "serial:/dev/ttyACM0"] -> [("Home", "192.168.1.20"), ("Node 2", ...)]."""
    nodes = []
    for item in (x.strip() for x in items if x and x.strip()):
        place, sep, host = item.partition("=")
        if not sep:
            place, host = f"Node {len(nodes) + 1}", item
        nodes.append((place.strip(), host.strip()))
    return nodes


def main():
    ap = argparse.ArgumentParser(description="Collect and publish Meshtastic channel-use stats.")
    ap.add_argument("--node", action="append", metavar="PLACE=HOST",
                    help="a node: place name, then an IP/hostname or serial:/dev/... "
                         "(default: the comma-separated STATS_NODES)")
    ap.add_argument("--once", action="store_true", help="publish once from the database and exit")
    args = ap.parse_args()
    nodes = parse_nodes(args.node or env("STATS_NODES").split(","))
    if not nodes and not args.once:
        ap.error("no nodes: pass --node PLACE=HOST or set STATS_NODES")
    logging.basicConfig(level=env("LOG_LEVEL", "INFO"),
                        format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    store = Store()
    pub_ = Publisher(store)
    if args.once:
        pub_.publish_once()
        return
    stop = threading.Event()
    for place, host in nodes:
        threading.Thread(target=run_node, args=(store, place, host, stop), daemon=True).start()
    log.info("stats in %s; publishing to %s", store.path, pub_.describe())
    if pub_.enabled:
        pub_.start()
    try:
        while True:
            time.sleep(3600)
    except KeyboardInterrupt:
        stop.set()


if __name__ == "__main__":
    main()
