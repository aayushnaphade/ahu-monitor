#!/usr/bin/env python3
"""Wait for one live AHU status message and add it to data/ahu.sqlite. Subscribe only.

Broker settings come from the MQTT_SETTINGS environment variable (JSON with
fallback_ip, port, topic, username, password). Nothing about them is printed:
the logs of a public repository are public.
"""
import json, os, socket, sqlite3, struct, sys, time

DB = os.path.join(os.path.dirname(os.path.abspath(__file__)), "data", "ahu.sqlite")
WAIT_S = 90


def text_field(text):
    b = text.encode("utf-8")
    return struct.pack(">H", len(b)) + b


def packet(kind, body):
    n, length = len(body), bytearray()
    while True:
        n, d = divmod(n, 128)
        length.append(d | (128 if n else 0))
        if not n:
            return bytes([kind]) + bytes(length) + body


def read(sock, n):
    data = b""
    while len(data) < n:
        chunk = sock.recv(n - len(data))
        if not chunk:
            raise OSError("broker closed the connection")
        data += chunk
    return data


def read_packet(sock):
    head, n, mult = read(sock, 1)[0], 0, 1
    for _ in range(4):
        b = read(sock, 1)[0]
        n += (b & 127) * mult
        mult *= 128
        if not b & 128:
            break
    if n > 1 << 20:
        raise OSError("oversized message")
    return head, read(sock, n)


def connect(cfg):
    """A logged-in broker connection."""
    user, password = cfg.get("username", ""), cfg.get("password", "")
    flags = 2 | (128 if user else 0) | (64 if password else 0)
    hello = text_field("MQTT") + bytes([4, flags, 0, 180]) + text_field("ahu_pages_%d" % int(time.time()))
    hello += (text_field(user) if user else b"") + (text_field(password) if password else b"")
    for attempt in range(4):              # the broker sometimes lets a connection time out
        try:
            sock = socket.create_connection((cfg["fallback_ip"], int(cfg["port"])), timeout=15)
            break
        except OSError:
            if attempt == 3:
                raise
            time.sleep(5)
    sock.sendall(packet(0x10, hello))
    head, body = read_packet(sock)
    if head != 0x20 or body[1:2] != b"\x00":
        sock.close()
        raise OSError("broker refused login")
    return sock


def subscribe(sock, cfg):
    sock.sendall(packet(0x82, struct.pack(">H", 1) + text_field(cfg["topic"] + "/ahu/status") + b"\x00"))


def status_from(head, body):
    """The status in a live (not retained) publish packet, or None."""
    if head & 0xF0 != 0x30 or head & 1:
        return None
    start = 2 + struct.unpack(">H", body[:2])[0] + (2 if head & 6 else 0)
    return json.loads(body[start:].decode("utf-8"))


def latest_status(cfg):
    """The first live status message, or None."""
    deadline = time.monotonic() + WAIT_S
    with connect(cfg) as sock:
        subscribe(sock, cfg)
        while time.monotonic() < deadline:
            sock.settimeout(max(1.0, deadline - time.monotonic()))
            try:
                status = status_from(*read_packet(sock))
            except socket.timeout:
                break
            if status:
                return status
    return None


def number(value):
    return float(value) if isinstance(value, (int, float)) else None


def row_from(status, now):
    """Only these readings are published."""
    vfd = status.get("vfd") or {}
    running = vfd.get("running")
    return (int(now), number(status.get("temp")), number(status.get("rh")), number(status.get("setpoint_c")),
            number(vfd.get("out_hz")), None if running is None else int(bool(running)), number(vfd.get("amps")),
            number(status.get("ahu6_kw")), number(status.get("ahu7_kw")),
            number(status.get("ahu6_kwh")), number(status.get("ahu7_kwh")))


def store(path, row):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    db = sqlite3.connect(path)
    with db:
        db.execute("CREATE TABLE IF NOT EXISTS readings (t INTEGER PRIMARY KEY, temp REAL, rh REAL, setpoint REAL,"
                   " hz REAL, running INTEGER, amps REAL, ahu6_kw REAL, ahu7_kw REAL, ahu6_kwh REAL, ahu7_kwh REAL)")
        if row:
            db.execute("INSERT OR REPLACE INTO readings VALUES (?,?,?,?,?,?,?,?,?,?,?)", row)
    db.close()


def main():
    status = None
    try:
        status = latest_status(json.loads(os.environ["MQTT_SETTINGS"]))
    except KeyError:
        print("MQTT_SETTINGS is not set; publishing the existing history only.")
    except (OSError, ValueError, struct.error) as exc:
        print("Could not read the broker (%s)." % type(exc).__name__)
    store(DB, row_from(status, time.time()) if status else None)
    print("Added one reading." if status else "No new reading.")


if __name__ == "__main__":
    sys.exit(main())
