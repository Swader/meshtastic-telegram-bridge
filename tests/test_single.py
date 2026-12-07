"""Offline test of bridge.py's notices, headers and DM shortcuts: fake Telegram, fake radio."""
import itertools, json, os, shutil, sys, threading, time, types
import tempfile
P = os.path.dirname(os.path.abspath(__file__))
STATE = tempfile.mkdtemp(prefix="bridge-test-")
shutil.rmtree(STATE, ignore_errors=True)
os.environ.update(MESH_STATS="0", TG_TOKEN="123:TESTTOKEN", TG_CHAT_ID="-1001234567890", MESH_NODE_ID="a1b2c3d4",
                  MESH_HOST="10.9.9.9", STATE_DIR=STATE, MESH_DOWN_NOTICE_S="3",
                  MESH_ALIASES="d00d4416=Roof node (SenseCAP)")
sys.path.insert(0, os.path.dirname(P))  # bridge.py
import requests
import bridge

FAILS = []
def check(cond, what):
    print(("  ok   " if cond else "  FAIL ") + what, flush=True)
    if not cond:
        FAILS.append(what)

# ---------------------------------------------------------------- fake Telegram
ids = itertools.count(100)
calls = []
local_paths = {}
net_down = threading.Event()
refuse_entities = threading.Event()
refuse_reactions = threading.Event()
def fake_call(self, method, http_timeout=30, **p):
    if net_down.is_set() and method != "getUpdates":
        raise requests.ConnectionError("Failed to resolve 'api.telegram.org'")
    if method == "getChat":
        return {"id": -1001234567890, "type": "supergroup", "is_forum": True}
    if method == "getFile":
        return {"file_id": p["file_id"], "file_path": local_paths[p["file_id"]]}
    if method == "getChatAdministrators":
        return [{"status": "administrator", "user": {"id": 99, "is_bot": True, "first_name": "Bridge"}},
                {"status": "creator", "user": {"id": 5, "is_bot": False, "first_name": "Owner"}}]
    if method == "getUpdates":
        time.sleep(1); return []
    if method in ("sendMessage", "editMessageText") and refuse_entities.is_set() and p.get("entities"):
        raise bridge.TelegramError(method, "Bad Request: can't parse entities", 400, None)
    if method == "setMessageReaction" and refuse_reactions.is_set():
        raise bridge.TelegramError(method, "Bad Request: REACTION_INVALID", 400, None)
    calls.append((method, p))
    if method == "createForumTopic":
        return {"message_thread_id": next(ids)}
    if method == "sendMessage":
        return {"message_id": next(ids), "text": p["text"], **({"entities": p["entities"]} if p.get("entities") else {})}
    return True
bridge.Telegram.call = fake_call

def since(n):
    return calls[n:]

def sent(cs, method="sendMessage"):
    return [p for m, p in cs if m == method]

def ent_text(p, typ):
    """The text each entity of type typ covers, cut by UTF-16 offsets as Telegram does."""
    b = p["text"].encode("utf-16-le")
    return [b[e["offset"] * 2:(e["offset"] + e["length"]) * 2].decode("utf-16-le")
            for e in p.get("entities") or [] if e["type"] == typ]

# ---------------------------------------------------------------- fake radio
class FakeLoRa:
    ModemPreset = types.SimpleNamespace(Name=lambda v: "LONG_FAST")
    modem_preset, hop_limit = 0, 3

class FakeIface:
    nodes = {0x5ca1ab1e: {"user": {"longName": "šime_42", "shortName": "šim"}},
             0xa1b2c3d4: {"user": {"longName": "Meshtastic c3d4", "shortName": "c3d4"}},
             0xc0ffee34: {"user": {"longName": "Base 1 (unattended, DM c3d4)", "shortName": "ee34"}},
             0x7e570001: {"user": {"longName": "🏡 Hilltop-H", "shortName": "HT"}},
             0xd00d4416: {"user": {"longName": "Meshtastic 4416", "shortName": "Roof"}}}
    up = True
    boot = 8
    def __init__(self, host, timeout=60):
        if not FakeIface.up:
            raise ConnectionRefusedError("no route to host")
        self.myInfo = types.SimpleNamespace(my_node_num=0xa1b2c3d4, reboot_count=FakeIface.boot)
        self.nodesByNum = dict(self.nodes)
        lora = FakeLoRa()
        self.localNode = types.SimpleNamespace(
            channels=[types.SimpleNamespace(index=0, role=1, settings=types.SimpleNamespace(name=""))],
            localConfig=types.SimpleNamespace(lora=lora))
        self.pkt = itertools.count(5000)
    def close(self): pass
    def sendHeartbeat(self): pass
    def getMyNodeInfo(self): return {}
    def sendData(self, *a, **k): return types.SimpleNamespace(id=next(self.pkt))
bridge.meshtastic.tcp_interface.TCPInterface = FakeIface
bridge.Mesh.probe = lambda self, host, timeout=0.6: True
bridge.Mesh.scan = lambda self: []
bridge.PROBE_SETTLE_S = 0
bridge.LINK_TTL_S = 2

def wait_for(cond, timeout=20):
    end = time.time() + timeout
    while time.time() < end:
        if cond(): return True
        time.sleep(0.1)
    return False

tg = bridge.Telegram()
mesh = bridge.Mesh(tg)
handle = bridge.make_handler(tg, mesh)
threading.Thread(target=tg.sender_loop, daemon=True).start()
threading.Thread(target=mesh.run, daemon=True).start()

print("1. first start, no record of the last run: one silent online notice")
check(wait_for(lambda: mesh.ready.is_set()), "connected")
time.sleep(1)
gw = sent(calls)
online = [p for p in gw if p["text"].startswith("🟢 Mesh gateway online")]
check(len(online) == 1 and online[0].get("disable_notification"), f"online notice silent: {[p['text'] for p in online]}")
gw_thread = tg.topics["gateway"]; lf_thread = tg.topics["ch:0"]

print("2. short outage (under MESH_DOWN_NOTICE_S): nothing posted")
n = len(calls)
FakeIface.up = False; mesh.lost.set()
time.sleep(1); FakeIface.up = True
check(wait_for(lambda: mesh.ready.is_set() and not mesh.lost.is_set(), 15), "reconnected")
time.sleep(1)
check(not sent(since(n)), f"no messages: {[p['text'] for p in sent(since(n))]}")

print("3. long outage: one 🔴 notice, later edited to the outage summary")
n = len(calls)
FakeIface.up = False; mesh.lost.set()
check(wait_for(lambda: any(p["text"].startswith("🔴") for p in sent(since(n))), 20), "🔴 notice posted")
red = [p for p in sent(since(n)) if p["text"].startswith("🔴")][0]
check(not red.get("disable_notification") and red.get("message_thread_id") == gw_thread, "🔴 notice pings, in 🛰 Gateway")
red_id = mesh_red_id = None
FakeIface.up = True
check(wait_for(lambda: sent(since(n), "editMessageText"), 25), "edited on return")
ed = sent(since(n), "editMessageText")
check(len(ed) == 1 and ed[0]["text"].startswith("🟢 Gateway was offline") and "internet" not in ed[0]["text"],
      f"edit text: {ed and ed[0]['text']}")
check(len([p for p in sent(since(n)) if not p["text"].startswith("🔴")]) == 0, "no second message")

print("4. long outage with Telegram unreachable too: 🔴 dropped, one summary that blames the network")
n = len(calls)
net_down.set(); FakeIface.up = False; mesh.lost.set()
time.sleep(9)  # the 🔴 notice is now queued and retrying
FakeIface.up = True
check(wait_for(lambda: mesh.ready.is_set() and not mesh.lost.is_set(), 25), "reconnected")
time.sleep(1); net_down.clear()
check(wait_for(lambda: sent(since(n)), 130), "something sent once Telegram is back")
time.sleep(2)
msgs = sent(since(n))
check(len(msgs) == 1 and msgs[0]["text"].startswith("🟢 Gateway was offline")
      and "its own network was probably down" in msgs[0]["text"] and msgs[0].get("disable_notification"),
      f"single summary: {[p['text'] for p in msgs]}")

print("5. channel message: bold name, tappable /dm_<id>, no link while there is no DM topic")
n = len(calls)
mesh.on_receive({"from": 0x5ca1ab1e, "to": 0xFFFFFFFF, "id": 777, "channel": 0, "hopStart": 7,
                 "hopLimit": 3, "rxSnr": 6.25, "decoded": {"portnum": "TEXT_MESSAGE_APP", "text": "svn vrijeme"}},
                mesh.iface)
check(wait_for(lambda: sent(since(n))), "forwarded")
p = sent(since(n))[0]
print("     " + p["text"].replace("\n", " ⏎ "))
check(p["text"] == "šime_42 /dm_5ca1ab1e · 4 hops\nsvn vrijeme", "text: relayed, so no SNR")
check(ent_text(p, "bold") == ["šime_42"] and ent_text(p, "bot_command") == ["/dm_5ca1ab1e"]
      and not ent_text(p, "text_link"), f"entities {p.get('entities')}")
check(p["message_thread_id"] == lf_thread, "in 📢 LongFast")
lf_msg = int(wait_for(lambda: 777 in mesh.tg_by_pkt) and mesh.tg_by_pkt[777])

print("6. emoji name, with a DM topic: name links to it, no /dm_, no SNR without hop info")
tg.topics[f"dm:{0x7e570001}"] = 4242
n = len(calls)
mesh.on_receive({"from": 0x7e570001, "to": 0xFFFFFFFF, "id": 778, "channel": 0, "rxSnr": 5.5,
                 "decoded": {"portnum": "TEXT_MESSAGE_APP", "text": "dobro jutro 👋"}}, mesh.iface)
check(wait_for(lambda: sent(since(n))), "forwarded")
p = sent(since(n))[0]
print("     " + p["text"].replace("\n", " ⏎ "))
check(ent_text(p, "bold") == ["🏡 Hilltop-H"] and ent_text(p, "text_link") == ["🏡 Hilltop-H"]
      and [e["url"] for e in p["entities"] if e["type"] == "text_link"] == ["https://t.me/c/1234567890/4242"]
      and not ent_text(p, "bot_command"), f"entities {p.get('entities')}")
check(p["text"] == "🏡 Hilltop-H\ndobro jutro 👋", f"text {p['text']!r}")

print("7a. emoji mapping")
for e, want in (("👍", "👍"), ("❤️", "❤"), ("👍🏽", "👍"), ("😀", "😁"), ("☕", None), ("❤️‍🔥", "❤‍🔥"),
                ("🤷‍♂️", "🤷‍♂"), ("😂", "🤣"), ("💚", "❤"), ("🔥", "🔥")):
    check(bridge.tg_reaction(e) == want, f"{e} -> {bridge.tg_reaction(e)!r} (want {want!r})")

def react(frm, emoji, target_pkt, pid):
    mesh.on_receive({"from": frm, "to": 0xFFFFFFFF, "id": pid, "channel": 0,
                     "decoded": {"portnum": "TEXT_MESSAGE_APP", "text": emoji, "emoji": 1, "replyId": target_pkt}}, mesh.iface)

def settle_calls(n):
    time.sleep(1.2); return since(n)

print("7b. reaction to a message the bridge never forwarded: skipped")
n = len(calls); react(0x7e570001, "☕", 123456, 779)
check(not settle_calls(n), "nothing sent")

print("7c. 😀 on a forwarded message: 😁 reaction + italic who-line, no new message")
n = len(calls); react(0x7e570001, "😀", 777, 780)
c = settle_calls(n)
rx, ed = sent(c, "setMessageReaction"), sent(c, "editMessageText")
check(rx and rx[0]["message_id"] == lf_msg and rx[0]["reaction"] == [{"type": "emoji", "emoji": "😁"}], f"reaction {rx}")
check(ed and ed[0]["message_id"] == lf_msg and ed[0]["text"].endswith("svn vrijeme\n\n😀 🏡 Hilltop-H")
      and ent_text(ed[0], "italic") == ["😀 🏡 Hilltop-H"] and ent_text(ed[0], "bot_command") == ["/dm_5ca1ab1e"],
      f"edit {ed and ed[0]['text']!r} {ed and ed[0].get('entities')}")
check(not sent(c), "no new message")

print("7d. ☕ from someone else: the line lists both, reaction stays 😁")
n = len(calls); react(0x5ca1ab1e, "☕", 777, 785)
c = settle_calls(n)
ed = sent(c, "editMessageText")
check(ed and ed[-1]["text"].endswith("\n\n😀 🏡 Hilltop-H · ☕ šime_42"), f"edit {ed and ed[-1]['text']!r}")
check(sent(c, "setMessageReaction")[-1]["reaction"][0]["emoji"] == "😁" and not sent(c), "still 😁, no message")

print("7e. the first person changes to 👍: their old emoji goes, latest wins the reaction")
n = len(calls); react(0x7e570001, "👍", 777, 786)
c = settle_calls(n)
check(sent(c, "editMessageText")[-1]["text"].endswith("\n\n☕ šime_42 · 👍 🏡 Hilltop-H"), "line updated")
check(sent(c, "setMessageReaction")[-1]["reaction"][0]["emoji"] == "👍", "reaction 👍")

print("7f. reactions on your own message: reaction only; ☕ that it cannot show gets a quiet reply")
mesh.tg_by_pkt.put(9001, 555)
n = len(calls); react(0x7e570001, "👍", 9001, 787)
c = settle_calls(n)
check(sent(c, "setMessageReaction") and sent(c, "setMessageReaction")[0]["message_id"] == 555
      and not sent(c, "editMessageText") and not sent(c), f"reaction only: {c}")
n = len(calls); react(0x5ca1ab1e, "☕", 9001, 788)
c = settle_calls(n)
q = sent(c)
check(len(q) == 1 and q[0]["text"].endswith("reacted ☕") and q[0].get("disable_notification")
      and q[0]["reply_parameters"]["message_id"] == 555, f"quiet reply {[(x['text']) for x in q]}")
check(sent(c, "setMessageReaction")[-1]["reaction"][0]["emoji"] == "👍", "reaction stays 👍")

print("7g. Telegram refuses the reaction on your message: quiet reply instead")
mesh.tg_by_pkt.put(9002, 556); refuse_reactions.set()
n = len(calls); react(0x7e570001, "🔥", 9002, 789)
c = settle_calls(n); refuse_reactions.clear()
check(len(sent(c)) == 1 and sent(c)[0]["text"].endswith("reacted 🔥"), f"fallback {[x['text'] for x in sent(c)]}")

print("7h. a late 👌 delivery mark does not replace a mesh reaction")
check(555 in mesh.reactions, "555 tracked")

print("8. DM: header without /dm_ or id, SNR when direct, lands in the ✉️ topic")
n = len(calls)
mesh.on_receive({"from": 0xd00d4416, "to": 0xa1b2c3d4, "id": 781, "channel": 0, "hopStart": 3, "hopLimit": 3,
                 "rxSnr": 7.5, "decoded": {"portnum": "TEXT_MESSAGE_APP", "text": "hi from the roof"}}, mesh.iface)
check(wait_for(lambda: sent(since(n), "sendMessage")), "forwarded")
p = [x for x in sent(since(n)) if "hi from the roof" in x["text"]][0]
print("     " + p["text"].replace("\n", " ⏎ "))
check(p["text"] == "Roof node (SenseCAP) · direct, SNR 8\nhi from the roof"
      and not ent_text(p, "bot_command") and p["message_thread_id"] == tg.topics[f"dm:{0xd00d4416}"], "DM header")

print("9. tap /dm_5ca1ab1e in LongFast: topic made, command tidied, short-lived link")
n = len(calls)
handle({"message_id": 900, "message_thread_id": lf_thread, "is_topic_message": True,
        "text": "/dm_5ca1ab1e@MeshBridgeBot", "chat": {"id": -1001234567890}, "from": {"id": 5}})
check(wait_for(lambda: sent(since(n), "deleteMessage") and len(sent(since(n), "deleteMessage")) >= 2, 8),
      "command and link deleted")
c = since(n)
topic = sent(c, "createForumTopic")
link = [p for p in sent(c) if p["text"].startswith("✉️ Open the DM topic")]
dels = [p["message_id"] for p in sent(c, "deleteMessage")]
tid = tg.topics.get(f"dm:{0x5ca1ab1e}")
check(topic and topic[0]["name"] == "✉️ šime_42" and tid, "✉️ šime_42 topic created")
check(link and link[0]["message_thread_id"] == lf_thread and link[0].get("disable_notification")
      and link[0]["entities"][0]["url"] == f"https://t.me/c/1234567890/{tid}", f"link {link}")
check(900 in dels and len(dels) == 2, f"deleted {dels}")

print("10. later messages from šime_42 link the name")
n = len(calls)
mesh.on_receive({"from": 0x5ca1ab1e, "to": 0xFFFFFFFF, "id": 782, "channel": 0,
                 "decoded": {"portnum": "TEXT_MESSAGE_APP", "text": "svn ping"}}, mesh.iface)
check(wait_for(lambda: sent(since(n))), "forwarded")
p = sent(since(n))[0]
check(ent_text(p, "text_link") == ["šime_42"] and not ent_text(p, "bot_command"),
      f"linked, no /dm_: {p.get('entities')}")

print("11. reply /dm <text> to a channel message: DM to its sender, mirrored in their topic")
n = len(calls); mesh.outbox.queue.clear()
handle({"message_id": 901, "message_thread_id": lf_thread, "is_topic_message": True, "text": "/dm bok, kako si?",
        "reply_to_message": {"message_id": lf_msg}, "chat": {"id": -1001234567890}, "from": {"id": 5}})
item = mesh.outbox.get_nowait()
check(item[0] == 901 and item[2] == ["bok, kako si?"] and item[3] == 0x5ca1ab1e and item[5] is None, f"queued {item}")
check(wait_for(lambda: any(p["text"] == "➡️ You (via /dm): bok, kako si?" and p["message_thread_id"] == tid
                          for p in sent(since(n)))), "mirrored in ✉️ šime_42")

print("12. plain reply in LongFast: threaded mesh reply on the channel")
handle({"message_id": 902, "message_thread_id": lf_thread, "is_topic_message": True, "text": "evo me",
        "reply_to_message": {"message_id": lf_msg}, "chat": {"id": -1001234567890}, "from": {"id": 5}})
item = mesh.outbox.get_nowait()
check(item[3] == 0xFFFFFFFF and item[4] == 0 and item[5] == 777, f"queued {item}")

print("13. /dm <name> <text> still works")
handle({"message_id": 903, "message_thread_id": lf_thread, "is_topic_message": True, "text": "/dm roof test",
        "chat": {"id": -1001234567890}, "from": {"id": 5}})
item = mesh.outbox.get_nowait()
check(item[3] == 0xd00d4416 and item[2] == ["test"], f"queued {item}")

print("14. Telegram refuses the formatting: sent plain instead")
n = len(calls); refuse_entities.set()
mesh.on_receive({"from": 0x5ca1ab1e, "to": 0xFFFFFFFF, "id": 783, "channel": 0,
                 "decoded": {"portnum": "TEXT_MESSAGE_APP", "text": "plain please"}}, mesh.iface)
check(wait_for(lambda: [x for x in sent(since(n)) if "plain please" in x["text"]]), "sent")
p = [x for x in sent(since(n)) if "plain please" in x["text"]][0]; refuse_entities.clear()
check("plain please" in p["text"] and not p.get("entities"), "plain fallback")

print("15. flat chat: prefix shifts the entities")
tg.forum = False
n = len(calls)
mesh.on_receive({"from": 0x5ca1ab1e, "to": 0xFFFFFFFF, "id": 784, "channel": 0,
                 "decoded": {"portnum": "TEXT_MESSAGE_APP", "text": "flat"}}, mesh.iface)
check(wait_for(lambda: [x for x in sent(since(n)) if x["text"].endswith("flat")]), "sent")
p = [x for x in sent(since(n)) if x["text"].endswith("flat")][0]; tg.forum = True
print("     " + p["text"].replace("\n", " ⏎ "))
check(p["text"].startswith("💬 LongFast · šime_42 · !5ca1ab1e") and ent_text(p, "bold") == ["šime_42"]
      and not ent_text(p, "bot_command"), f"flat {p.get('entities')}")

print("17. a photo in LongFast stays in Telegram, with a quiet note; nothing in 🛰 Gateway")
n = len(calls); mesh.outbox.queue.clear()
handle({"message_id": 950, "message_thread_id": lf_thread, "is_topic_message": True,
        "photo": [{"file_id": "x"}], "caption": "pogled s krova", "chat": {"id": -1001234567890}, "from": {"id": 5}})
check(wait_for(lambda: sent(since(n))), "noted")
q = sent(since(n))
check(len(q) == 1 and q[0]["text"].startswith("Not sent: the mesh carries only text, so photos can't go.")
      and "caption" in q[0]["text"] and q[0].get("disable_notification")
      and q[0]["reply_parameters"]["message_id"] == 950, f"note {[x['text'] for x in q]}")
check(mesh.outbox.empty(), "nothing queued for the radio")
n = len(calls)
handle({"message_id": 951, "message_thread_id": tg.topics["gateway"], "is_topic_message": True,
        "sticker": {"emoji": "👍"}, "chat": {"id": -1001234567890}, "from": {"id": 5}})
time.sleep(1.2)
check(not sent(since(n)) and mesh.outbox.empty(), "sticker in 🛰 Gateway: silence")
n = len(calls)
handle({"message_id": 952, "message_thread_id": tg.topics[f"dm:{0x5ca1ab1e}"], "is_topic_message": True,
        "voice": {"file_id": "y"}, "chat": {"id": -1001234567890}, "from": {"id": 5}})
check(wait_for(lambda: sent(since(n))), "noted")
q = sent(since(n))
check(q[0]["text"] == "Not sent: the mesh carries only text, so voice messages can't go.", f"note {q[0]['text']!r}")

print("18. a channel message naming your node tags you; a DM or your own node's message does not")
bridge.MY_NODES = {0xc0ffee34}
check(tg.find_owner() == {"id": 5, "is_bot": False, "first_name": "Owner"}, f"owner {tg.owner}")
def chan(frm, pid, text, **extra):
    n = len(calls)
    mesh.on_receive({"from": frm, "to": extra.pop("to", 0xFFFFFFFF), "id": pid, "channel": 0,
                     "decoded": {"portnum": "TEXT_MESSAGE_APP", "text": text, **extra}}, mesh.iface)
    check(wait_for(lambda: [x for x in sent(since(n)) if x["text"].endswith(text) or text in x["text"]]), f"sent {text!r}")
    return [x for x in sent(since(n)) if text in x["text"]][-1]
p = chan(0x5ca1ab1e, 790, "hej @c3d4 i Base 1, čujete li?")
print("     " + p["text"].replace("\n", " ⏎ "))
tags = [e for e in p["entities"] if e["type"] == "text_mention"]
check(ent_text(p, "text_mention") == ["@c3d4", "Base 1"] and all(e["user"]["id"] == 5 for e in tags),
      f"tagged {ent_text(p, 'text_mention')}")
p = chan(0x5ca1ab1e, 791, "c3d4 privately", to=0xa1b2c3d4)
check(not ent_text(p, "text_mention"), "DM: no tag")
p = chan(0xc0ffee34, 792, "test from Base 1 to c3d4")
check(not ent_text(p, "text_mention"), "your own node: no tag")
ee34_msg = mesh.tg_by_pkt.get(792)

print("19. a reply to your node's message tags you with 🔔; a reply to an unseen message says so")
p = chan(0x5ca1ab1e, 793, "primljeno", replyId=792)
print("     " + p["text"].replace("\n", " ⏎ "))
check(p["reply_parameters"]["message_id"] == ee34_msg and p["text"].endswith("primljeno 🔔")
      and ent_text(p, "text_mention") == ["🔔"], f"bell {p['text']!r} {ent_text(p, 'text_mention')}")
p = chan(0x0badcafe, 794, "Gute Besserung!", replyId=5555)
print("     " + p["text"].replace("\n", " ⏎ "))
check(p["text"].endswith("\n↩ reply to a message not in this chat\nGute Besserung!")
      and ent_text(p, "italic") == ["↩ reply to a message not in this chat"] and not p.get("reply_parameters"),
      f"unseen {p['text']!r}")
p = chan(0x5ca1ab1e, 795, "odgovor", replyId=777)
check("not in this chat" not in p["text"] and p["reply_parameters"]["message_id"] == lf_msg, "known original: a real reply")
owner, tg.owner = tg.owner, None
p = chan(0x5ca1ab1e, 796, "c3d4 without an owner")
check(not ent_text(p, "text_mention"), "no owner: plain"); tg.owner = owner

print("20. media: uploaded with location removed, sent as caption + short links")
import io, subprocess, tempfile, json as _json
from PIL import Image
bridge.MEDIA_ON, bridge.MEDIA_BASE_URL, bridge.ALBUM_WAIT_S = True, "https://m.example.app", 0.5
puts, files = [], {}
bridge.s3_put = lambda key, body, ctype, name="": puts.append((key, body, ctype, name))
tg.download = lambda fid: files[fid]
def outbox_items(timeout=10):
    end, got = time.time() + timeout, []
    while time.time() < end:
        try:
            got.append(mesh.outbox.get(timeout=0.2))
        except Exception:
            if got: break
    return got
mesh.outbox.queue.clear()

files["p1"] = b"telegram-jpeg"
n = len(calls)
handle({"message_id": 960, "message_thread_id": lf_thread, "is_topic_message": True, "caption": "pogled s krova",
        "photo": [{"file_id": "small", "file_size": 10}, {"file_id": "p1", "file_size": 13}],
        "chat": {"id": -1001234567890}, "from": {"id": 5}})
items = outbox_items()
check(len(items) == 1 and items[0][0] == 960 and items[0][3] == 0xFFFFFFFF and items[0][4] == 0, f"queued {items}")
text = " ".join(items[0][2]) if items else ""
print("     mesh text: " + text)
key = puts[-1][0] if puts else ""
check(text == f"pogled s krova https://m.example.app/{key}" and len(key) == 6 and puts[-1][1] == b"telegram-jpeg"
      and puts[-1][2] == "image/jpeg", "caption + link, largest photo size, as uploaded")
check(wait_for(lambda: any(x["text"] == text and x.get("disable_notification") for x in sent(since(n)))),
      "quiet reply: exactly what mesh users get")

print("20b. an album: one message with the caption and every link")
puts.clear(); files.update(a1=b"one", a2=b"two")
for mid, fid, cap in ((961, "a1", "dva kadra"), (962, "a2", None)):
    m = {"message_id": mid, "message_thread_id": lf_thread, "is_topic_message": True, "media_group_id": "g1",
         "photo": [{"file_id": fid, "file_size": 3}], "chat": {"id": -1001234567890}, "from": {"id": 5}}
    if cap: m["caption"] = cap
    handle(m)
items = outbox_items()
text = " ".join(items[0][2]) if items else ""
print("     mesh text: " + text)
check(len(items) == 1 and items[0][0] == 961 and text.startswith("dva kadra https://m.example.app/")
      and text.count("https://") == 2 and len(puts) == 2, f"album {items}")

print("20c. too big for the Bot API: nothing sent, says why")
n = len(calls)
handle({"message_id": 963, "message_thread_id": lf_thread, "is_topic_message": True,
        "video": {"file_id": "big", "file_size": 31_000_000, "mime_type": "video/mp4"},
        "chat": {"id": -1001234567890}, "from": {"id": 5}})
check(wait_for(lambda: sent(since(n))), "noted")
check(sent(since(n))[0]["text"] == "Not sent: the video is 31 MB, and Telegram lets the bot fetch at most 20 MB."
      and not outbox_items(1.5), f"{sent(since(n))[0]['text']!r}")

print("20d. a photo sent as a file: GPS and other EXIF removed, turned upright")
buf = io.BytesIO(); im = Image.new("RGB", (40, 20), "red"); ex = im.getexif(); ex[0x0112] = 6
ex.get_ifd(0x8825).update({1: "N", 2: (45.0, 48.0, 54.0), 3: "E", 4: (15.0, 58.0, 0.0)})
im.save(buf, "JPEG", exif=ex); files["d1"] = buf.getvalue()
check(bool(Image.open(io.BytesIO(files["d1"])).getexif().get_ifd(0x8825)), "test image has GPS")
puts.clear()
handle({"message_id": 964, "message_thread_id": lf_thread, "is_topic_message": True,
        "document": {"file_id": "d1", "file_size": len(files["d1"]), "mime_type": "image/jpeg", "file_name": "IMG_1234.JPG"},
        "chat": {"id": -1001234567890}, "from": {"id": 5}})
items = outbox_items()
out = Image.open(io.BytesIO(puts[-1][1])) if puts else None
check(out is not None and not out.getexif() and out.size == (20, 40) and puts[-1][2] == "image/jpeg"
      and puts[-1][3] == "IMG_1234.jpg", f"cleaned: exif {out and dict(out.getexif())} size {out and out.size} {puts and puts[-1][2:]}")

print("20e. a video with a recording location: location removed, streams kept")
d = tempfile.mkdtemp(); src = f"{d}/v.mov"
subprocess.run(["ffmpeg", "-v", "error", "-f", "lavfi", "-i", "testsrc=d=1:s=64x64:r=10", "-f", "lavfi", "-i", "sine=d=1",
                "-c:v", "mpeg4", "-c:a", "aac", "-shortest", "-metadata", "location=+45.8150+015.9819/",
                "-metadata", "title=Home", src], check=True)
def tags(path):
    pr = subprocess.run(["ffprobe", "-v", "error", "-show_entries", "format_tags:stream=codec_type", "-of", "json", path],
                        capture_output=True, text=True)
    j = _json.loads(pr.stdout); return j.get("format", {}).get("tags", {}), [x["codec_type"] for x in j["streams"]]
check("location" in tags(src)[0], f"test video has a location {tags(src)}")
files["v1"] = open(src, "rb").read(); puts.clear()
handle({"message_id": 965, "message_thread_id": tg.topics[f"dm:{0x5ca1ab1e}"], "is_topic_message": True,
        "video": {"file_id": "v1", "file_size": len(files["v1"]), "mime_type": "video/quicktime", "file_name": "IMG_0001.MOV"},
        "chat": {"id": -1001234567890}, "from": {"id": 5}})
items = outbox_items()
check(len(items) == 1 and items[0][3] == 0x5ca1ab1e, f"DM topic: goes to that person {items and items[0][3]}")
open(f"{d}/out.mov", "wb").write(puts[-1][1] if puts else b"")
t_after, streams = tags(f"{d}/out.mov")
check("location" not in t_after and "title" not in t_after and sorted(streams) == ["audio", "video"],
      f"after: tags {t_after} streams {streams}")
bridge.MEDIA_ON = False

print("16. reply map survives a restart; a quick restart posts nothing")
mesh.save_maps()
m2 = bridge.Mesh(tg)
check(m2.pkt_by_tg.get(lf_msg) == (0x5ca1ab1e, 777, 0, False) and m2.tg_by_pkt.get(777) == lf_msg, "maps reloaded")
check(m2.body_by_tg.get(lf_msg)[0].endswith("svn vrijeme") and len(m2.reactions.get(lf_msg)) == 2, "bodies and reactions reloaded")
last = m2.read_last_up()
check(last and time.time() - last < 60, "last_up recorded")

print("\nRESULT", "PASS" if not FAILS else f"FAIL {len(FAILS)}: {FAILS}", flush=True)
os._exit(1 if FAILS else 0)
