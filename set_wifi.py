"""Put a Meshtastic ESP32 node on Wi-Fi over USB serial.

Asks for the Wi-Fi password without echoing it and never prints it.
On ESP32 boards Meshtastic turns Bluetooth off while Wi-Fi is on.

Usage: python set_wifi.py <serial-port> <expected-node-id, e.g. !1a2b3c4d> <ssid>
"""
import getpass
import io
import sys
import time

import meshtastic.serial_interface

if len(sys.argv) != 4:
    sys.exit(__doc__.strip().splitlines()[-1])
port, expected, ssid = sys.argv[1], "!" + sys.argv[2].lower().lstrip("!"), sys.argv[3]

psk = getpass.getpass(f"Wi-Fi password for '{ssid}' (typing is hidden), then Enter: ")
if not 8 <= len(psk) <= 63:
    sys.exit("A WPA2 password is 8-63 characters. Nothing was written.")

iface = meshtastic.serial_interface.SerialInterface(port, debugOut=io.StringIO())
try:
    me = f"!{iface.myInfo.my_node_num:08x}"
    if me != expected:
        sys.exit(f"Connected node is {me}, not {expected}. Nothing was written.")
    node = iface.localNode
    net = node.localConfig.network
    net.wifi_enabled = True
    net.wifi_ssid = ssid
    net.wifi_psk = psk
    node.writeConfig("network")
    print(f"Saved Wi-Fi '{ssid}' on {me}. The node now reboots and joins Wi-Fi; "
          "its Bluetooth turns off.")
    time.sleep(8)
finally:
    try:
        iface.close()
    except Exception:
        pass
