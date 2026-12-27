#!/usr/bin/env python3
"""Loopback admission and slow-viewer sequence continuity acceptance test."""

import argparse
import base64
import shlex
import socket
import threading
import time
import uuid

from verify_agent_ws import (
    HandshakeError,
    WebSocket,
    create_terminal,
    request,
    send_input,
    wait_event,
)


def authenticated(endpoint, token, receive_buffer=None):
    ws = WebSocket(endpoint, token)
    if receive_buffer is not None:
        ws.sock.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, receive_buffer)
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
            f"PASS admission: {maximum} clients admitted, "
            f"{maximum + 1}th rejected, slot reused"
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
    healthy_marker = threading.Event()
    healthy_stats = {"frames": 0, "bytes": 0, "gap": False, "error": None}
    slow_stats = {"frames": 0, "bytes": 0, "first_seq": None, "last_seq": None}
    marker = b"RTERM_C04_SEQUENCE_COMPLETE"
    gap = None
    sequence_errors = []
    expected_seq = None
    after_gap_expected_seq = None
    replayed_after_gap_frames = 0
    slow_marker = False

    try:
        controller = authenticated(endpoint, token)
        terminal = create_terminal(
            controller, f"c04-sequence-{uuid.uuid4().hex[:8]}"
        )

        # The slow viewer's receive window is deliberately small and its
        # application reader remains idle throughout output production.
        slow = authenticated(endpoint, token, receive_buffer=4096)
        healthy = authenticated(endpoint, token)
        for viewer in (slow, healthy):
            viewer.send_json(
                request(
                    "attach",
                    terminal_id=terminal["terminal_id"],
                    after_seq=0,
                )
            )
            attached = wait_event(
                viewer, lambda event: event.get("type") == "attached"
            )
            assert attached.get("terminal_id") == terminal["terminal_id"]
            if viewer is slow:
                expected_seq = attached["oldest_seq"] if attached["gap"] else 1
                if attached["gap"]:
                    gap = {
                        "requested_after_seq": 0,
                        "oldest_available_seq": attached["oldest_seq"],
                    }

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
                            healthy_marker.set()
                    elif event.get("type") == "output_gap":
                        healthy_stats["gap"] = True
            except Exception as error:
                if not healthy_stop.is_set():
                    healthy_stats["error"] = repr(error)

        reader = threading.Thread(target=drain_healthy_viewer, daemon=True)
        reader.start()

        # Write bounded chunks to force real PTY output while keeping the
        # completion marker out of the line echoed by the interactive shell.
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

        if not healthy_marker.wait(90):
            raise AssertionError(
                f"healthy viewer missed completion marker: {healthy_stats}"
            )
        healthy_stop.set()
        healthy.sock.close()
        reader.join(timeout=3)
        assert healthy_stats["frames"] > 100, healthy_stats
        assert healthy_stats["bytes"] >= output_bytes, healthy_stats
        assert healthy_stats["error"] is None, healthy_stats

        # Drain the slow viewer. A real OutputGap is required only when the
        # ring evicted sequences the attachment had not yet queued. If the
        # retained ring covers the lag, every delivered sequence must remain
        # continuous from Attached.next_seq.
        slow.sock.settimeout(8)
        deadline = time.monotonic() + 90
        while (
            time.monotonic() < deadline
            and not slow_marker
            and (gap is None or replayed_after_gap_frames < 32)
        ):
            event = slow.recv_json()
            event_type = event.get("type")
            if event_type == "output_gap":
                gap = event
                assert gap["oldest_available_seq"] > gap["requested_after_seq"] + 1
                after_gap_expected_seq = gap["oldest_available_seq"]
            elif event_type == "output":
                frame = event["frame"]
                sequence = frame["sequence"]
                data = base64.b64decode(frame["data_b64"])
                slow_stats["frames"] += 1
                slow_stats["bytes"] += len(data)
                if slow_stats["first_seq"] is None:
                    slow_stats["first_seq"] = sequence
                slow_stats["last_seq"] = sequence

                if gap is None:
                    if sequence != expected_seq:
                        sequence_errors.append((expected_seq, sequence))
                    expected_seq = sequence + 1
                else:
                    if sequence != after_gap_expected_seq:
                        sequence_errors.append((after_gap_expected_seq, sequence))
                    after_gap_expected_seq = sequence + 1
                    replayed_after_gap_frames += 1

                slow_marker = marker in data

        assert gap is not None, (
            "slow viewer did not surface an explicit OutputGap; "
            f"stats={slow_stats}"
        )
        assert replayed_after_gap_frames >= 32, (
            "slow viewer did not receive a sufficient retained replay sample; "
            f"frames={replayed_after_gap_frames}, stats={slow_stats}"
        )
        assert not sequence_errors, (
            "slow viewer sequence discontinuity lacked a corresponding OutputGap: "
            f"{sequence_errors[:8]}"
        )
        print(
            "PASS slow viewer: explicit OutputGap and retained replay "
            f"({replayed_after_gap_frames} sequential replay frames, "
            f"sequence through {slow_stats['last_seq']})"
        )

        controller.send_json(request("status", terminal_id=terminal["terminal_id"]))
        status = wait_event(
            controller,
            lambda event: event.get("type") == "terminal_status",
            timeout=10,
        )
        assert status["terminal"]["terminal_id"] == terminal["terminal_id"]
        assert status["terminal"]["status"] == "running"
        print("PASS PTY remained running while viewer was backpressured")

        controller.send_json(request("close", terminal_id=terminal["terminal_id"]))
        closed = wait_event(
            controller,
            lambda event: event.get("type") == "closed"
            and event.get("terminal_id") == terminal["terminal_id"],
            timeout=10,
        )
        assert closed["terminal_id"] == terminal["terminal_id"]
        terminal_closed = True
        print("PASS exact TerminalId close")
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
    parser.add_argument("--output-bytes", type=int, default=16 * 1024 * 1024)
    args = parser.parse_args()

    with open(args.token_file, "r", encoding="utf-8") as token_file:
        token = token_file.read().strip()
    if len(token) < 32:
        raise SystemExit("agent token file is invalid")
    if args.max_connections < 2 or args.output_bytes < 2 * 1024 * 1024:
        raise SystemExit("test limits are too small to exercise admission/backpressure")

    verify_connection_admission(args.endpoint, token, args.max_connections)
    verify_slow_viewer(args.endpoint, token, args.output_bytes)
    print("C04 slow-reader sequence acceptance passed")


if __name__ == "__main__":
    main()
