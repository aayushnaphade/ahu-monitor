#!/usr/bin/env python3
"""Send one signed setpoint command and wait for the controller to confirm it.

Run by the "Change setpoint" workflow. Needs MQTT_SETTINGS, AHU_CMD_KEY and SETPOINT.
The controller checks the signature, the command's age and the allowed range again.
"""
import hashlib, hmac, json, os, socket, struct, sys, time

from collect import connect, packet, read_packet, status_from, subscribe, text_field

LOW, HIGH = 22.0, 27.0


def signed(key, command):
    body = json.dumps(dict(command, ts=time.time()))
    return json.dumps({"body": body, "sig": hmac.new(key.encode(), body.encode(), hashlib.sha256).hexdigest()})


def wait_for(sock, wanted, seconds):
    """The first status message that satisfies `wanted`, or None."""
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        sock.settimeout(max(1.0, deadline - time.monotonic()))
        try:
            status = status_from(*read_packet(sock))
        except socket.timeout:
            return None
        if status and wanted(status):
            return status
    return None


def main():
    value = float(os.environ.get("SETPOINT", "nan"))
    if not LOW <= value <= HIGH:
        return "Setpoint must be %.0f to %.0f C." % (LOW, HIGH)
    key = os.environ.get("AHU_CMD_KEY", "").strip()
    if len(key) < 32 or not os.environ.get("MQTT_SETTINGS"):
        return "The repository secrets MQTT_SETTINGS and AHU_CMD_KEY are not set."
    try:
        cfg = json.loads(os.environ["MQTT_SETTINGS"])
        with connect(cfg) as sock:
            subscribe(sock, cfg)
            if not wait_for(sock, lambda s: True, 60):
                return "The controller is not reporting, so nothing was sent."
            command = {"cmd": "setpoint", "value": value, "id": "%d" % (time.time() * 1000)}
            message = text_field(cfg["topic"] + "/ahu/cmd") + signed(key, command).encode("utf-8")
            sock.sendall(packet(0x30, message))
            status = wait_for(sock, lambda s: (s.get("reply") or {}).get("id") == command["id"], 40)
    except (OSError, ValueError, KeyError, struct.error) as exc:
        return "Could not reach the broker (%s)." % type(exc).__name__
    if not status:
        return "Sent, but the controller did not confirm it. Check the dashboard."
    print("Controller says: %s" % status["reply"]["message"])
    if status.get("setpoint_c") != value:
        return "The setpoint was not changed."


if __name__ == "__main__":
    sys.exit(main())
