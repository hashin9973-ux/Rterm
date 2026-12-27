#!/usr/bin/env python3
"""Live slow-WebSocket-viewer isolation and output-replay acceptance test."""
import argparse
import base64
import socket
import time
import uuid

from verify_agent_ws import WebSocket, create_terminal, request, send_input, wait_event


def attached(ws, terminal_id):
    ws.send_json(request("attach", terminal_id=terminal_id, after_seq=0))
    event = wait_event(ws, lambda item: item.get("type") == "attached")
    assert event["terminal_id"] == terminal_id, event


def receive_burst(ws, terminal_id, timeout):
    deadline = time.monotonic() + timeout
    previous_sequence = None
    frame_count = 0
    tail = b""
    gap_seen = False
    while time.monotonic() < deadline:
        event = ws.recv_json()
        if event.get("terminal_id") != terminal_id:
            continue
        if event.get("type") == "output_gap":
            gap_seen = True
            raise AssertionError(f"unexpected OutputGap while retained ring covers burst: {event}")
        if event.get("type") != "output":
            continue
        frame = event["frame"]
        sequence = frame["sequence"]
        if previous_sequence is not None and sequence != previous_sequence + 1:
            raise AssertionError(
                f"output sequence discontinuity: expected {previous_sequence + 1}, got {sequence}"
            )
        previous_sequence = sequence
        frame_count += 1
        tail = (tail + base64.b64decode(frame["data_b64"]))[-128:]
        if frame_count % 4096 == 0:
            print(
                f"viewer={id(ws)} frames={frame_count} last_sequence={previous_sequence}",
                flush=True,
            )
        if b"RTERM_SLOW_VIEWER_DONE" in tail:
            return frame_count, previous_sequence, gap_seen
    raise TimeoutError(
        f"timed out waiting for completed PTY output burst; "
        f"frames={frame_count}, last_sequence={previous_sequence}, tail={tail!r}"
    )


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--endpoint", default="ws://127.0.0.1:18747/ws")
    parser.add_argument("--token-file", required=True)
    parser.add_argument("--timeout", type=int, default=90)
    args = parser.parse_args()
    with open(args.token_file, "r", encoding="utf-8") as token_file:
        token = token_file.read().strip()

    slow = WebSocket(args.endpoint, token)
    # Constrain the unread peer receive window to force real TCP backpressure.
    slow.sock.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 16 * 1024)
    healthy = WebSocket(args.endpoint, token)
    terminal = None
    try:
        assert slow.recv_json().get("type") == "hello"
        assert healthy.recv_json().get("type") == "hello"
        terminal = create_terminal(healthy, "slow-viewer-isolation")
        terminal_id = terminal["terminal_id"]
        attached(healthy, terminal_id)
        attached(slow, terminal_id)

        command_id = str(uuid.uuid4())
        command = (
            b"head -c 3145728 /dev/zero; "
            b"printf '%s%s\\n' 'RTERM_SLOW_' 'VIEWER_DONE'\n"
        )
        send_input(healthy, terminal_id, command_id, command)
        healthy_count, healthy_last, _ = receive_burst(
            healthy, terminal_id, args.timeout
        )
        assert healthy_count > 256, healthy_count

        # Deliberately leave the first socket unread while the PTY emits 3 MiB.
        # Its send path must backpressure independently of the healthy observer.
        time.sleep(0.25)
        slow_count, slow_last, _ = receive_burst(slow, terminal_id, args.timeout)
        assert slow_count > 256, slow_count
        assert slow_last == healthy_last, (slow_last, healthy_last)
        print(
            "PASS live slow WebSocket isolation and ring replay: "
            f"healthy_frames={healthy_count}, slow_frames={slow_count}, "
            f"last_sequence={slow_last}, no OutputGap"
        )
    finally:
        slow.close()
        healthy.close()


if __name__ == "__main__":
    main()
