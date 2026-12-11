"""Offline test of mesh_stats.py: airtime, collection, counters across a reboot, export."""
import json, os, sys, tempfile
P = os.path.dirname(os.path.abspath(__file__))
TMP = tempfile.mkdtemp(prefix="stats-test-")
os.environ.update(STATS_DB=os.path.join(TMP, "s.sqlite"), STATS_OUT_DIR=os.path.join(TMP, "out"),
                  STATS_S3_PREFIX="", STATS_SAMPLE_S="60")
sys.path.insert(0, os.path.dirname(P))
import mesh_stats as ms
from meshtastic.protobuf import config_pb2, mesh_pb2, portnums_pb2

FAILS = []
def check(cond, what):
    print(("  ok   " if cond else "  FAIL ") + what, flush=True)
    if not cond: FAILS.append(what)

print("A. airtime matches the firmware's formula")
check(round(ms.airtime_ms(66)) == 723, f"LongFast, 50-byte payload: {ms.airtime_ms(66):.1f} ms")
check(round(ms.airtime_ms(66, 250, 9, 5)) == 211, "MediumFast is about 3.4x shorter")
check(round(ms.airtime_ms(66, 125, 12, 8)) == 4596, f"LongSlow uses low data rate optimization: {ms.airtime_ms(66, 125, 12, 8):.0f}")
lora = config_pb2.Config.LoRaConfig(use_preset=True, modem_preset=config_pb2.Config.LoRaConfig.MEDIUM_FAST,
                                    region=config_pb2.Config.LoRaConfig.EU_868)
check(ms.radio_params(lora) == {"preset": "MEDIUM_FAST", "region": "EU_868", "bw_khz": 250, "sf": 9, "cr": 5},
      f"preset read from the config: {ms.radio_params(lora)}")

print("B. packets and samples are collected; text and positions are not stored")
store = ms.Store()
gw = ms.GatewayStats(store, "!a1b2c3d4", "Home")

class Iface:
    nodesByNum = {0x11110001: {"user": {"longName": "Demo one", "shortName": "D1"}}}

def packet(frm, port, payload, hops=1, to=ms.BROADCAST):
    raw = mesh_pb2.MeshPacket(**{"from": frm}, to=to, hop_start=3, hop_limit=3 - hops)
    raw.decoded.portnum = port
    raw.decoded.payload = payload
    return {"from": frm, "to": to, "hopStart": 3, "hopLimit": 3 - hops, "rxSnr": 4.5, "rxRssi": -100,
            "raw": raw, "decoded": {"portnum": portnums_pb2.PortNum.Name(port), "text": "secret words"}}

gw.on_packet(packet(0x11110001, portnums_pb2.TEXT_MESSAGE_APP, b"secret words"), Iface())
gw.on_packet(packet(0x11110002, portnums_pb2.POSITION_APP, b"\x0d" * 20, hops=0), Iface())
gw.on_packet({"from": 0x11110003, "to": ms.BROADCAST, "encrypted": b"x" * 30,
              "raw": mesh_pb2.MeshPacket(encrypted=b"x" * 30)}, Iface())
gw.on_packet({"from": 0x11110004, "to": ms.BROADCAST, "viaMqtt": True, "decoded": {"portnum": "TEXT_MESSAGE_APP"}}, Iface())
rows = store.q("SELECT src, port, hops, bytes, airtime_ms FROM packets ORDER BY rowid")
check([r[1] for r in rows] == ["TEXT_MESSAGE_APP", "POSITION_APP", "ENCRYPTED"], f"ports {rows}")
check(rows[0][3] == 16 + len(packet(1, 1, b"secret words")["raw"].decoded.SerializeToString()), "size = header + payload")
check(rows[2][3] == 46, "an undecodable packet counts its encrypted bytes")
dump = open(store.path, "rb").read()
check(b"secret words" not in dump, "message text is not in the database")
check(store.q("SELECT long_name FROM nodes WHERE num = ?", (0x11110001,)) == [("Demo one",)], "names come from the node list")

t = int(__import__('time').time()) - 5000
def stats(chutil, rx, dupe, up):
    return {"from": 0xa1b2c3d4, "decoded": {"portnum": "TELEMETRY_APP", "telemetry": {"localStats": {
        "channelUtilization": chutil, "airUtilTx": 1.0, "noiseFloor": -101, "numPacketsRx": rx,
        "numRxDupe": dupe, "uptimeSeconds": up}}}}
gw.sample(stats(10.0, 100, 10, 1000)["decoded"]["telemetry"]["localStats"], t)
gw.sample(stats(14.0, 130, 16, 1060)["decoded"]["telemetry"]["localStats"], t + 60)
gw.sample(stats(14.0, 131, 16, 1065)["decoded"]["telemetry"]["localStats"], t + 65)  # a second answer
gw.sample(stats(12.0, 5, 1, 30)["decoded"]["telemetry"]["localStats"], t + 120)        # rebooted
gw.sample(stats(30.0, 9, 2, 60)["decoded"]["telemetry"]["localStats"], t + 150)         # pushed by the node, 30 s later
gw.sample(stats(12.0, 25, 4, 3000)["decoded"]["telemetry"]["localStats"], t + 2000)    # after a long gap
d = store.q("SELECT ts - ?, d_rx, d_dupe FROM samples ORDER BY ts", (t,))
check(d == [(0, None, None), (60, 30, 6), (120, 5, 1), (2000, None, None)], f"deltas, extra answers skipped {d}")
gw.on_packet(stats(9.0, 30, 5, 3060), Iface())
check(store.q("SELECT COUNT(*) FROM samples")[0][0] == 5, "a LocalStats answer from the node is a sample")
check(store.q("SELECT COUNT(*) FROM packets")[0][0] == 3, "...and not a heard packet")

print("C. export")
gw.on_connect(type("I", (), {"localNode": type("N", (), {"localConfig": type("C", (), {"lora": lora})()})(),
                             "nodesByNum": {0xa1b2c3d4: {"user": {"longName": "homebase"}}},
                             "metadata": None})())
snap = ms.snapshot(store, now=t + 2100)
g = snap["gateways"][0]
check(g["place"] == "Home" and g["preset"] == "MEDIUM_FAST" and g["name"] == "homebase", "gateway info")
check(g["latest"]["chutil"] == 9.0 and g["latest"]["noise"] == -101, f"latest {g['latest']}")
a = g["ranges"]["all"]
check(a["samples"] == 5 and a["rx"] == 35 and a["dupes"] == 7, f"range sums {a['samples']} {a['rx']} {a['dupes']}")
check(a["busy_s"] == round((10 + 14 + 12 + 12 + 9) / 100 * 60), f"busy seconds {a['busy_s']}")
check(a["heard"] == 3 and a["hops"][0] == 1 and a["hops"][1] == 1 and a["hops"][8] == 1, f"hops {a['hops']}")
check([n[0] for n in a["nodes"]][:1] == ["!11110003"] or len(a["nodes"]) == 3, "nodes listed")
hidden = ms.snapshot(store, now=t + 2100, hide_names=True)
check(all(n[1] is None for n in hidden["gateways"][0]["ranges"]["all"]["nodes"]), "STATS_HIDE_NAMES drops names")

print("D. publishing to a folder")
pub = ms.Publisher(store)
check(pub.enabled and pub.s3 is None, f"folder only: {pub.describe()}")
pub.publish_once()
out = os.environ["STATS_OUT_DIR"]
check(json.load(open(os.path.join(out, "stats.json")))["gateways"][0]["id"] == "!a1b2c3d4", "stats.json written")
check(b"Mesh channel use" in open(os.path.join(out, "index.html"), "rb").read(), "dashboard page copied")

print("E. running on its own")
check(ms.parse_nodes(["Home=192.168.1.20", " serial:/dev/ttyACM0 ", ""]) ==
      [("Home", "192.168.1.20"), ("Node 2", "serial:/dev/ttyACM0")], "STATS_NODES entries, with and without a place")
regions = []
ms.s3put.put = lambda *a, **k: regions.append(k.get("region"))
ms.Publisher(store, out_dir="", s3={"ENDPOINT": "https://s3.example", "BUCKET": "b", "KEY": "k", "SECRET": "s"},
             prefix="dash/", region="eu-central-1").publish_once()
check(regions == ["eu-central-1", "eu-central-1"], f"uploads signed for the bucket's region: {regions}")

print("\nRESULT", "PASS" if not FAILS else f"FAIL {len(FAILS)}: {FAILS}", flush=True)
sys.exit(1 if FAILS else 0)
