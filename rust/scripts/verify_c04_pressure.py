#!/usr/bin/env python3
"""Live loopback acceptance test for admission and slow-viewer replay/gap behavior."""

import argparse
import base64
import shlex
import socket
import threading
import time
import uuid

from verify_agent_ws import HandshakeError, WebSocket, create_terminal, request, send_input, wait_event


def authenticated(endpoint, token, receive_buffer=None):
    ws = WebSocket(endpoint, token, receive_buffer=receive_buffer)
    hello = ws.recv_json()
    assert hello.get("type") == "hello", hello
    return ws


def verify_connection_admission(endpoint, token, maximum):
    clients = []
    replacement = None
    try:
        for _ in range(maximum):
            clients.append(authenticated(endpoint, token))

        rejected = False
        probe = None
        try:
            probe = WebSocket(endpoint, token)
            probe.sock.settimeout(2)
            probe.recv_json()
        except (HandshakeError, ConnectionError, OSError, socket.timeout):
            rejected = True
        finally:
            if probe is not None:
                probe.close()
        assert rejected, f"connection {maximum + 1} was not rejected"

        clients[0].close()
        clients[0] = None
        time.sleep(0.2)
        replacement = authenticated(endpoint, token)
        print(
            f"PASS connection admission: {maximum} concurrent clients admitted, "
            f"{maximum + 1}th rejected, slot reused after disconnect"
        )
    finally:
        for client in clients:
            if client is not None:
                client.close()
        if replacement is not None:
            replacement.close()


def verify_slow_viewer(endpoint, token, output_bytes):
    controller = slow = healthy = None
    terminal = None
    terminal_closed = False
    healthy_stop = threading.Event()
    marker_seen = threading.Event()
    healthy_stats = {"frames": 0, "bytes": 0, "gap": False, "error": None}
    marker = b"RTERM_C04_SLOW_VIEWER_COMPLETE"

    try:
        controller = authenticated(endpoint, token)
        terminal = create_terminal(controller, f"c04-slow-viewer-{uuid.uuid4().hex[:8]}")

        # Keep the slow client's receive window deliberately small and do not
        # read from it until the PTY has emitted enough frames to force lag.
        slow = authenticated(endpoint, token, receive_buffer=1024)
        healthy = authenticated(endpoint, token)
        for viewer in (slow, healthy):
            viewer.send_json(request("attach", terminal_id=terminal["terminal_id"], after_seq=0))
            attached = wait_event(
                viewer,
                lambda event: event.get("type") == "attached",
            )
            assert attached.get("terminal_id") == terminal["terminal_id"]

        healthy.sock.settimeout(1)

        def drain_healthy_viewer():
            try:
                while not healthy_stop.is_set():
                    try:
                        event = healthy.recv_json()
                    except socket.timeout:
                        continue
                    if event.get("type") == "output":
                        data = base64.b64decode(event["frame"]["data_b64"])
                        healthy_stats["frames"] += 1
                        healthy_stats["bytes"] += len(data)
                        if marker in data:
                            marker_seen.set()
                    elif event.get("type") == "output_gap":
                        healthy_stats["gap"] = True
            except Exception as error:
                if not healthy_stop.is_set():
                    healthy_stats["error"] = repr(error)

        reader = threading.Thread(target=drain_healthy_viewer, daemon=True)
        reader.start()

        chunk_count, remainder = divmod(output_bytes, 8192)
        marker_b64 = base64.b64encode(marker).decode("ascii")
        pycode = (
            "import os,time,base64; "
            f"[ (os.write(1,b'Q'*8192),time.sleep(0.003)) for _ in range({chunk_count}) ]; "
            + (f"os.write(1,b'Q'*{remainder}); " if remainder else "")
            + f"os.write(1,b'\\n'+base64.b64decode('{marker_b64}')+b'\\n')"
        )
        command = ("python3 -c " + shlex.quote(pycode) + "\n").encode("ascii")
        request_id = str(uuid.uuid4())
        send_input(controller, terminal["terminal_id"], request_id, command)
        ack = wait_event(
            controller,
            lambda event: event.get("type") == "input_ack"
            and event.get("request_id") == request_id,
            timeout=10,
        )
        assert ack["accepted_bytes"] == len(command)

        if not marker_seen.wait(45):
            raise AssertionError(
                "healthy viewer did not receive the completion marker; "
                f"stats={healthy_stats}"
            )
        healthy_stop.set()
        healthy.sock.close()
        reader.join(timeout=3)
        assert healthy_stats["frames"] > 100, healthy_stats
        assert healthy_stats["bytes"] >= output_bytes, healthy_stats
        assert not healthy_stats["gap"], healthy_stats
        assert healthy_stats["error"] is None, healthy_stats

        # Resuming the slow viewer must drain buffered socket data, then surface
        # a real sequence gap and replay the retained tail including the marker.
        slow.sock.settimeout(8)
        gap = None
        replay_marker = False
        deadline = time.monotonic() + 45
        while time.monotonic() < deadline and (gap is None or not replay_marker):
            event = slow.recv_json()
            if event.get("type") == "output_gap":
                gap = event
            elif event.get("type") == "output":
                data = base64.b64decode(event["frame"]["data_b64"])
                replay_marker |= marker in data

        assert gap is not None, (
            "slow viewer did not receive an explicit OutputGap; "
            f"healthy={healthy_stats}"
        )
        assert gap["oldest_available_seq"] > gap["requested_after_seq"] + 1, gap
        assert replay_marker, "retained replay tail did not include the completion marker"
        print(
            "PASS slow-client recovery: healthy viewer consumed "
            f"{healthy_stats['bytes']} bytes in {healthy_stats['frames']} frames; "
            "slow viewer resumed with OutputGap and retained-tail replay"
        )

        slow.send_json(request("status", terminal_id=terminal["terminal_id"]))
        status = wait_event(
            slow,
            lambda event: event.get("type") == "terminal_status",
            timeout=10,
        )
        assert status["terminal"]["terminal_id"] == terminal["terminal_id"]
        assert status["terminal"]["status"] == "running"
        print("PASS PTY reader and shell remained alive while a viewer was backpressured")

        controller.send_json(request("close", terminal_id=terminal["terminal_id"]))
        closed = wait_event(
            controller,
            lambda event: event.get("type") == "closed"
            and event.get("terminal_id") == terminal["terminal_id"],
            timeout=10,
        )
        assert closed["terminal_id"] == terminal["terminal_id"]
        terminal_closed = True
        print("PASS exact TerminalId close after slow-viewer recovery")
    finally:
        healthy_stop.set()
        if controller is not None and terminal is not None and not terminal_closed:
            try:
                controller.send_json(request("close", terminal_id=terminal["terminal_id"]))
                wait_event(
                    controller,
                    lambda event: event.get("type") == "closed"
                    and event.get("terminal_id") == terminal["terminal_id"],
                    timeout=3,
                )
            except Exception:
                pass
        for ws in (healthy, slow, controller):
            if ws is not None:
                try:
                    ws.close()
                except OSError:
                    pass


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--endpoint", default="ws://127.0.0.1:17448/ws")
    parser.add_argument("--token-file", required=True)
    parser.add_argument("--max-connections", type=int, default=16)
    parser.add_argument("--output-bytes", type=int, default=4 * 1024 * 1024)
    args = parser.parse_args()

    with open(args.token_file, "r", encoding="utf-8") as token_file:
        token = token_file.read().strip()
    if len(token) < 32:
        raise SystemExit("agent token file is invalid")
    if args.max_connections < 2 or args.output_bytes < 2 * 1024 * 1024:
        raise SystemExit("test limits are too small to exercise admission/backpressure")

    verify_connection_admission(args.endpoint, token, args.max_connections)
    verify_slow_viewer(args.endpoint, token, args.output_bytes)
    print("C04 live connection and slow-viewer pressure checks passed")


if __name__ == "__main__":
    main()
