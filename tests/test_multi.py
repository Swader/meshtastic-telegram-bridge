"""Offline test of two gateways (Home + Cabin) sharing one Telegram group."""
import itertools, json, os, shutil, sys, threading, time, types
import tempfile
P = os.path.dirname(os.path.abspath(__file__))
STATE = tempfile.mkdtemp(prefix="bridge-test-")
shutil.rmtree(STATE, ignore_errors=True); os.makedirs(STATE)
CHAT = -1001234567890
# An existing single-gateway install: 📢 LongFast is thread 5, a DM topic with šime exists.
json.dump({"ch:0": 5, "gateway": 7, "dm:1554098974": 9}, open(f"{STATE}/topics-{CHAT}.json", "w"))
os.environ.update(MESH_STATS="0", TG_TOKEN="123:TESTTOKEN", TG_CHAT_ID=str(CHAT), MESH_NODE_ID="a1b2c3d4",
                  MESH_HOST="10.9.9.9", MESH_PLACE="Home", MESH_GATEWAYS="Cabin=b5e6f708@10.8.8.8",
                  STATE_DIR=STATE, MESH_DOWN_NOTICE_S="3", MESH_MY_NODES="c0ffee34")
sys.path.insert(0, os.path.dirname(P))  # bridge.py
import requests
import bridge

FAILS = []
def check(cond, what):
    print(("  ok   " if cond else "  FAIL ") + what, flush=True)
    if not cond: FAILS.append(what)

ids = itertools.count(100); calls = []
def fake_call(self, method, http_timeout=30, **p):
    if method == "getChat": return {"id": CHAT, "type": "supergroup", "is_forum": True}
    if method == "getChatAdministrators":
        return [{"status": "creator", "user": {"id": 5, "is_bot": False, "first_name": "Owner"}}]
    if method == "getUpdates": time.sleep(1); return []
    calls.append((method, p))
    if method == "createForumTopic": return {"message_thread_id": next(ids)}
    if method == "sendMessage":
        return {"message_id": next(ids), "text": p["text"], **({"entities": p["entities"]} if p.get("entities") else {})}
    return True
bridge.Telegram.call = fake_call
def since(n): return calls[n:]
def sent(cs, method="sendMessage"): return [p for m, p in cs if m == method]

class FakeLoRa:
    ModemPreset = types.SimpleNamespace(Name=lambda v: "LONG_FAST")
    modem_preset, hop_limit = 0, 3
HOSTS = {"10.9.9.9": (0xa1b2c3d4, {0xa1b2c3d4: {"user": {"longName": "homebase", "shortName": "c3d4"}},
                                   0x5ca1ab1e: {"user": {"longName": "šime_42", "shortName": "šim"}, "lastHeard": 100}}),
         "10.8.8.8": (0xb5e6f708, {0xb5e6f708: {"user": {"longName": "Base 2", "shortName": "f708"}},
                                   0x11111111: {"user": {"longName": "Ivo Horvat", "shortName": "ivn"}, "lastHeard": 200},
                                   0x5ca1ab1e: {"user": {"longName": "šime_42", "shortName": "šim"}, "lastHeard": 50}})}
DOWN = set(); IFACES = {}; SENDS = []
class FakeIface:
    def __init__(self, host, timeout=60):
        if host in DOWN: raise ConnectionRefusedError("no route to host")
        num, nodes = HOSTS[host]
        self.host = host
        self.myInfo = types.SimpleNamespace(my_node_num=num, reboot_count=3)
        self.nodesByNum = {k: dict(v) for k, v in nodes.items()}
        self.localNode = types.SimpleNamespace(
            channels=[types.SimpleNamespace(index=0, role=1, settings=types.SimpleNamespace(name=""))],
            localConfig=types.SimpleNamespace(lora=FakeLoRa()),
            writeConfig=lambda section: None)
        self.pkt = itertools.count(7000 if host == "10.8.8.8" else 5000)
        IFACES[host] = self
    def close(self): pass
    def sendHeartbeat(self): pass
    def getMyNodeInfo(self): return {}
    def sendData(self, *a, **k):
        SENDS.append((self.host, a, k)); return types.SimpleNamespace(id=next(self.pkt))
bridge.meshtastic.tcp_interface.TCPInterface = FakeIface
bridge.Mesh.probe = lambda self, host, timeout=0.6: True
bridge.Mesh.scan = lambda self: []
bridge.PROBE_SETTLE_S = 0

def wait_for(cond, timeout=20):
    end = time.time() + timeout
    while time.time() < end:
        if cond(): return True
        time.sleep(0.1)
    return False

check(bridge.MULTI and [g.place for g in bridge.GATEWAYS] == ["Home", "Cabin"], "two gateways configured")
tg = bridge.Telegram(); tg.find_owner()
home, zg = [bridge.Mesh(tg, g) for g in bridge.GATEWAYS]
handle = bridge.make_handler(tg, [home, zg])
threading.Thread(target=tg.sender_loop, daemon=True).start()
for m in (home, zg):
    threading.Thread(target=m.run, daemon=True).start()
    threading.Thread(target=m.sender_loop, daemon=True).start()
tg.forum = True

print("A. both connect; 📢 LongFast becomes 📢 Home, 📢 Cabin is created in blue")
check(wait_for(lambda: home.ready.is_set() and zg.ready.is_set()), "both connected")
check(wait_for(lambda: "b5e6f708/ch:0" in tg.topics), "Cabin channel topic made")
time.sleep(1)
ren = sent(calls, "editForumTopic")
check(len(ren) == 1 and ren[0]["message_thread_id"] == 5 and ren[0]["name"] == "📢 Home", f"renamed: {ren}")
mk = [p for p in sent(calls, "createForumTopic") if p["name"] == "📢 Cabin"]
check(len(mk) == 1 and mk[0]["icon_color"] == bridge.BLUE, f"created: {mk}")
online = [p["text"] for p in sent(calls) if p["text"].startswith("🟢")]
check(any(t.startswith("🟢 Home gateway online: homebase") for t in online)
      and any(t.startswith("🟢 Cabin gateway online: Base 2") for t in online), f"online notices: {online}")
zg_lf = tg.topics["b5e6f708/ch:0"]

def rx(mesh, frm, text, to=bridge.BROADCAST, pid=None, reply=None, hops=2):
    d = {"portnum": "TEXT_MESSAGE_APP", "text": text}
    if reply: d["replyId"] = reply
    mesh.on_receive({"from": frm, "to": to, "id": pid or next(ids), "decoded": d, "channel": 0,
                     "hopStart": 3, "hopLimit": 3 - hops}, mesh.iface)

def tgmsg(text, thread, reply_to=None):
    m = {"message_id": next(ids), "message_thread_id": thread, "is_topic_message": True, "text": text,
         "chat": {"id": CHAT}, "from": {"id": 5}}
    if reply_to: m["reply_to_message"] = {"message_id": reply_to}
    handle(m); return m["message_id"]

print("B. a Cabin broadcast lands in 📢 Cabin with no place tag")
n = len(calls)
rx(zg, 0x11111111, "bok svima", pid=9001)
check(wait_for(lambda: sent(since(n))), "forwarded")
p = sent(since(n))[0]
check(p["message_thread_id"] == zg_lf and p["text"].startswith("Ivo Horvat /dm_11111111 · 2 hops\nbok svima")
      and "Cabin" not in p["text"], f"{p['message_thread_id']} {p['text']!r}")
zg_msg = zg.tg_by_pkt.get(9001)

print("C. a reply to it goes out from Base 2, as a reply")
SENDS.clear()
tgmsg("bok Ivane", 5, reply_to=zg_msg)  # even when written in another topic
check(wait_for(lambda: SENDS), "sent")
host, a, k = SENDS[0]
check(host == "10.8.8.8" and k.get("replyId") == 9001 and k.get("destinationId") == bridge.BROADCAST, f"{host} {k}")

print("D. text in 📢 Cabin goes out in Cabin; in 📢 Home it goes out at home")
SENDS.clear(); tgmsg("pozdrav iz ZG", zg_lf); tgmsg("pozdrav doma", 5)
check(wait_for(lambda: len(SENDS) == 2), "two sends")
check(sorted((h, a[0]) for h, a, k in SENDS) == [("10.8.8.8", b"pozdrav iz ZG"), ("10.9.9.9", b"pozdrav doma")],
      f"{[(h, a[0]) for h, a, k in SENDS]}")

print("E. a DM to Base 2 opens a rose ✉️ topic; writing there DMs from Cabin")
n = len(calls)
rx(zg, 0x11111111, "jesi tu?", to=0xb5e6f708)
check(wait_for(lambda: "b5e6f708/dm:286331153" in tg.topics), "topic made")
mk = [p for p in sent(since(n), "createForumTopic")]
check(mk and mk[0]["name"] == "✉️ Ivo Horvat" and mk[0]["icon_color"] == bridge.ROSE, f"{mk}")
SENDS.clear(); tgmsg("tu sam", tg.topics["b5e6f708/dm:286331153"])
check(wait_for(lambda: SENDS) and SENDS[0][0] == "10.8.8.8" and SENDS[0][2]["destinationId"] == 0x11111111, f"{SENDS}")

print("F. someone who already has a Home ✉️ topic DMs Cabin: the new topic says Cabin")
n = len(calls)
rx(zg, 0x5ca1ab1e, "hej", to=0xb5e6f708)
check(wait_for(lambda: "b5e6f708/dm:1554098974" in tg.topics), "second topic")
mk = sent(since(n), "createForumTopic")
check(mk and mk[0]["name"] == "✉️ šime_42 · Cabin", f"{mk}")

print("G. one gateway hearing the other one's message: skipped")
n = len(calls)
rx(zg, 0xa1b2c3d4, "pozdrav doma")
time.sleep(1.5)
check(not sent(since(n)), f"{[p['text'] for p in sent(since(n))]}")

print("H. /status in 🛰 Gateway lists both; /hops there asks which; in 📢 Cabin it is Cabin's")
gw = tg.topics["gateway"]
n = len(calls); tgmsg("/status", gw)
check(wait_for(lambda: sent(since(n))), "answered")
t = sent(since(n))[0]["text"]
check("Home: homebase" in t and "Cabin: Base 2" in t, f"{t!r}")
n = len(calls); tgmsg("/hops", gw)
check(wait_for(lambda: sent(since(n))) and sent(since(n))[0]["text"].startswith("There are 2 gateways"),
      f"{[p['text'] for p in sent(since(n))]}")
n = len(calls); tgmsg("/hops", zg_lf)
check(wait_for(lambda: sent(since(n))) and "the Cabin gateway may take up to 3" in sent(since(n))[0]["text"],
      f"{[p['text'] for p in sent(since(n))]}")

print("I. /dm by name in 🛰 Gateway: sent from the place that heard them")
SENDS.clear(); n = len(calls); tgmsg("/dm Ivo Horvat vidimo se", gw)
check(wait_for(lambda: SENDS) and SENDS[0][0] == "10.8.8.8" and SENDS[0][2]["destinationId"] == 0x11111111, f"{SENDS}")
check(wait_for(lambda: [p for p in sent(since(n)) if p["text"].startswith("➡️ You (via /dm)")
                        and p.get("message_thread_id") == tg.topics["b5e6f708/dm:286331153"]]), "copy in the Cabin ✉️ topic")
SENDS.clear(); tgmsg("/dm šime_42 bok", gw)  # heard at home more recently (lastHeard 100 > 50)
check(wait_for(lambda: SENDS) and SENDS[0][0] == "10.9.9.9", f"{SENDS}")

print("J. a mention of Base 2 in Cabin tags you")
n = len(calls)
rx(zg, 0x11111111, "Base 2 jel me čuješ?")
check(wait_for(lambda: sent(since(n))), "forwarded")
ents = sent(since(n))[0].get("entities") or []
check(any(e["type"] == "text_mention" for e in ents), f"{ents}")

print("J2. a name set as @-only (MESH_MENTION_AT_ONLY) tags you only with the @")
bridge.MENTION_AT_ONLY = {"base 2"}
for text, tagged in (("idemo na Base 2 sutra", []), ("@base 2 jel me čuješ?", ["@base 2"]),
                     ("!b5e6f708 javi se", ["!b5e6f708"])):
    n = len(calls)
    rx(zg, 0x11111111, text)
    check(wait_for(lambda: sent(since(n))), f"forwarded {text!r}")
    p = sent(since(n))[0]
    b = p["text"].encode("utf-16-le")  # Telegram counts offsets in UTF-16 units
    got = [b[e["offset"] * 2:(e["offset"] + e["length"]) * 2].decode("utf-16-le")
           for e in p.get("entities") or [] if e["type"] == "text_mention"]
    check(got == tagged, f"{text!r} tagged {got}")
bridge.MENTION_AT_ONLY = set()

print("K. Cabin goes down for a while: the notice names Cabin; Home is untouched")
n = len(calls)
DOWN.add("10.8.8.8"); zg.lost.set()
check(wait_for(lambda: any(p["text"].startswith("🔴") for p in sent(since(n))), 25), "notice")
red = [p["text"] for p in sent(since(n)) if p["text"].startswith("🔴")]
check(red[0].startswith("🔴 The Cabin gateway !b5e6f708 offline since"), f"{red}")
check(home.ready.is_set(), "home still connected")
SENDS.clear(); tgmsg("još doma", 5)
check(wait_for(lambda: SENDS) and SENDS[0][0] == "10.9.9.9", "home still sends")
DOWN.discard("10.8.8.8")
check(wait_for(lambda: sent(since(n), "editMessageText"), 25), "edited when back")
ed = sent(since(n), "editMessageText")
check(ed and ed[0]["text"].startswith("🟢 The Cabin gateway was offline"), f"{ed and ed[0]['text']}")

print("L. state files are per place")
zg.maps_dirty = True; zg.save_maps(); home.maps_dirty = True; home.save_maps()
files = sorted(os.listdir(STATE))
check(f"messages-{CHAT}-b5e6f708.json" in files and f"messages-{CHAT}.json" in files
      and "host-b5e6f708" in files and "last_up-b5e6f708" in files, f"{files}")
titles = json.load(open(f"{STATE}/topic-titles-{CHAT}.json"))
check(titles.get("ch:0") == "📢 Home" and titles.get("b5e6f708/ch:0") == "📢 Cabin", f"{titles}")

print("\nRESULT", "PASS" if not FAILS else f"FAIL {len(FAILS)}: {FAILS}", flush=True)
os._exit(1 if FAILS else 0)
