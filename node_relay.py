#!/usr/bin/env python3
"""Serve a Meshtastic node's API on a fixed address, for a bridge on another machine.

The bridge connects to RELAY_LISTEN exactly as it would to a node on Wi-Fi (port 4403,
same framing). One client at a time: a new connection replaces the old one, so a
restarted bridge gets straight back in. The node is either:

- on Wi-Fi in this LAN (RELAY_NODE_MAC): found by its MAC in the ARP table, so a new
  DHCP address does not matter. The node is only contacted once the client sends
  something, so a bare port check never reaches it (the node drops the next real
  connection after one). If the node is also plugged into this machine (RELAY_SERIAL
  set), its USB log is read and dropped: an ESP32-S3 whose USB port is attached but
  never read stalls on its own log and stops answering on Wi-Fi.
- on USB (RELAY_SERIAL): the port stays open the whole time, because on ESP32-S3 boards
  opening and closing it can restart the node. What the node sends while nobody is
  connected (its log) is dropped.

Settings (environment):
  RELAY_NODE_MAC   the node's Wi-Fi MAC, e.g. aa:bb:cc:dd:ee:ff (Wi-Fi mode)
  RELAY_NODE_SCAN  subnet to ping when the MAC is not in the ARP table, e.g. 192.168.1.0/24
  RELAY_SERIAL     glob for the node's port, e.g. /dev/serial/by-id/*AABBCCDDEEFF* (USB mode)
  RELAY_LISTEN     address:port to listen on, e.g. 127.0.0.1:4403
  RELAY_ALLOW      optional comma-separated client IPs; others are refused
"""
import glob
import ipaddress
import logging
import os
import select
import socket
import subprocess
import sys
import termios
import time
from concurrent.futures import ThreadPoolExecutor

import serial

SERIAL_GLOB = os.environ.get("RELAY_SERIAL", "/dev/serial/by-id/usb-Espressif*")
LISTEN = os.environ.get("RELAY_LISTEN", "127.0.0.1:4403")
ALLOW = {a.strip() for a in os.environ.get("RELAY_ALLOW", "").split(",") if a.strip()}
NODE_MAC = os.environ.get("RELAY_NODE_MAC", "").strip().lower()
NODE_SCAN = os.environ.get("RELAY_NODE_SCAN", "").strip()
DRAIN_USB = bool(os.environ.get("RELAY_SERIAL"))  # Wi-Fi mode: read the node's USB log if attached

log = logging.getLogger("relay")


def open_serial(wait=True):
    """Open the node's port, waiting for it to appear (or None at once if not wait)."""
    missing_logged = False
    while True:
        paths = sorted(glob.glob(SERIAL_GLOB))
        if not paths and not wait:
            return None
        if not paths:
            if not missing_logged:
                log.warning("no port matches %s; waiting for the node", SERIAL_GLOB)
                missing_logged = True
            time.sleep(5)
            continue
        path = paths[0]
        try:
            # As the Meshtastic library does: keep DTR up when the port closes,
            # because dropping it restarts some boards.
            with open(path) as f:
                attrs = termios.tcgetattr(f)
                attrs[2] &= ~termios.HUPCL
                termios.tcsetattr(f, termios.TCSAFLUSH, attrs)
            port = serial.Serial(path, 115200, exclusive=True, timeout=0, write_timeout=10)
            log.info("opened %s", os.path.realpath(path))
            return port
        except (OSError, serial.SerialException) as e:
            log.warning("cannot open %s: %s", path, e)
            if not wait:
                return None
            time.sleep(5)


def arp_ips(mac):
    """IPv4 addresses the ARP table has for mac, freshest first."""
    with open("/proc/net/arp") as f:
        rows = [line.split() for line in f.readlines()[1:]]
    return [r[0] for r in rows if len(r) >= 4 and r[3].lower() == mac and r[2] != "0x0"]


def sweep():
    """Ping the subnet so the node's address lands in the ARP table."""
    if not NODE_SCAN:
        return
    hosts = [str(h) for h in ipaddress.ip_network(NODE_SCAN, strict=False).hosts()]
    with ThreadPoolExecutor(64) as pool:
        list(pool.map(lambda h: subprocess.run(["ping", "-c1", "-W1", h], capture_output=True), hosts))


def connect_node(last):
    """A TCP connection to the node on Wi-Fi, or None. Tries the last good address first."""
    for refresh in (False, True):
        if refresh:
            sweep()
        for ip in dict.fromkeys(([last] if last and not refresh else []) + arp_ips(NODE_MAC)):
            try:
                sock = socket.create_connection((ip, 4403), timeout=5)
                sock.settimeout(None)
                keepalive(sock)
                return sock, ip
            except OSError as e:
                log.info("node not at %s: %s", ip, e)
    log.warning("node %s not found on the LAN", NODE_MAC)
    return None, last


def keepalive(sock):
    sock.setsockopt(socket.SOL_SOCKET, socket.SO_KEEPALIVE, 1)
    for opt, val in (("TCP_KEEPIDLE", 60), ("TCP_KEEPINTVL", 15), ("TCP_KEEPCNT", 4)):
        if hasattr(socket, opt):
            sock.setsockopt(socket.IPPROTO_TCP, getattr(socket, opt), val)


def close(sock):
    if sock:
        try:
            sock.close()
        except OSError:
            pass
    return None


def accept(listener, client, why="replaced by a new connection"):
    """Accept a waiting connection; returns (new client or None if refused, old client)."""
    conn, addr = listener.accept()
    if ALLOW and addr[0] not in ALLOW:
        log.warning("refused %s (not in RELAY_ALLOW)", addr[0])
        conn.close()
        return None, client
    keepalive(conn)
    log.info("client %s connected", addr[0])
    return conn, drop(client, why)


def wifi_main(listener):
    client = node = None
    last_ip = None
    usb, usb_retry = None, 0.0  # the node's USB port, if attached here: drained
    while True:
        if usb is None and DRAIN_USB and time.time() >= usb_retry:
            usb = open_serial(wait=False)
            usb_retry = time.time() + 30
        watch = [listener] + [s for s in (client, node, usb) if s]
        readable, _, _ = select.select(watch, [], [], 30)
        if usb and usb in readable:
            try:
                usb.read(usb.in_waiting or 1)
            except (OSError, serial.SerialException) as e:
                log.info("node's USB port went away: %s", e)
                usb.close()
                usb, usb_retry = None, time.time() + 5
        if listener in readable:
            conn, client = accept(listener, client)
            if conn:
                node = close(node)  # the node serves one client; start fresh for the new one
                client = conn
        if client and client in readable:
            try:
                data = client.recv(4096)
            except OSError:
                data = b""
            if not data:
                client = drop(client, "disconnected")
                node = close(node)
            else:
                if node is None:
                    node, ip = connect_node(last_ip)
                    if node is None:
                        client = drop(client, "dropped: the node is unreachable")
                        continue
                    if ip != last_ip:
                        log.info("node is at %s", ip)
                    last_ip = ip
                log.debug("client -> node %d bytes", len(data))
                try:
                    node.sendall(data)
                except OSError as e:
                    log.warning("writing to the node failed: %s", e)
                    node = close(node)
                    client = drop(client, "dropped: the node went away")
        if node and node in readable:
            try:
                data = node.recv(4096)
            except OSError:
                data = b""
            if not data:
                log.info("the node closed the connection")
                node = close(node)
                client = drop(client, "dropped: the node closed the connection")
                continue
            log.debug("node -> client %d bytes", len(data))
            if client:
                try:
                    client.sendall(data)
                except OSError:
                    client = drop(client, "went away")
                    node = close(node)


def drop(client, why):
    if client:
        try:
            peer = client.getpeername()[0]
        except OSError:
            peer = "?"
        log.info("client %s %s", peer, why)
        try:
            client.close()
        except OSError:
            pass
    return None


def main():
    logging.basicConfig(level=os.environ.get("LOG_LEVEL", "INFO"),
                        format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    host, _, port = LISTEN.rpartition(":")
    listener = socket.create_server((host, int(port)))
    log.info("listening on %s%s", LISTEN, f" for {', '.join(sorted(ALLOW))}" if ALLOW else "")
    if NODE_MAC:
        log.info("node on Wi-Fi, MAC %s%s", NODE_MAC, f", scanning {NODE_SCAN} if needed" if NODE_SCAN else "")
        return wifi_main(listener)
    node, client = None, None
    while True:
        if node is None:
            node = open_serial()
        watch = [listener, node] + ([client] if client else [])
        readable, _, _ = select.select(watch, [], [], 60)

        if listener in readable:
            conn, client = accept(listener, client)
            if conn:
                client = conn

        if node in readable:
            try:
                data = node.read(node.in_waiting or 1)
            except (OSError, serial.SerialException) as e:
                log.warning("node port failed: %s", e)
                node.close()
                node = None
                client = drop(client, "dropped: the node went away")
                continue
            if data and client:
                try:
                    client.sendall(data)
                except OSError:
                    client = drop(client, "went away")

        if client and client in readable:
            try:
                data = client.recv(4096)
            except OSError:
                data = b""
            if not data:
                client = drop(client, "disconnected")
            else:
                try:
                    node.write(data)
                except (OSError, serial.SerialException) as e:
                    log.warning("writing to the node failed: %s", e)
                    node.close()
                    node = None
                    client = drop(client, "dropped: the node went away")


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        sys.exit(0)
