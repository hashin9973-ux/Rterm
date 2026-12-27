#!/usr/bin/env python3
"""Dependency-free WebSocket acceptance client for a local rterm-agent."""
import argparse
import base64
import json
import os
import secrets
import socket
import struct
import time
import uuid


class HandshakeError(RuntimeError):
    def __init__(self, status):
        super().__init__(f"WebSocket handshake returned HTTP {status}")
        self.status = status


class WebSocket:
    def __init__(self, endpoint, token, receive_buffer=None):
        from urllib.parse import urlparse
        parsed = urlparse(endpoint)
        if parsed.scheme != "ws" or not parsed.hostname:
            raise ValueError("this smoke test accepts ws:// loopback endpoints only")
        self.sock = None
        last_error = None
        for family, socktype, proto, _, sockaddr in socket.getaddrinfo(
            parsed.hostname,
            parsed.port or 80,
            type=socket.SOCK_STREAM,
        ):
            candidate = socket.socket(family, socktype, proto)
            if receive_buffer is not None:
                candidate.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, receive_buffer)
                if hasattr(socket, "TCP_WINDOW_CLAMP"):
                    candidate.setsockopt(
                        socket.IPPROTO_TCP,
                        socket.TCP_WINDOW_CLAMP,
                        max(1024, receive_buffer // 4),
                    )
            candidate.settimeout(5)
            try:
                candidate.connect(sockaddr)
            except OSError as error:
                last_error = error
                candidate.close()
                continue
            self.sock = candidate
            break
        if self.sock is None:
            if last_error is not None:
                raise last_error
            raise OSError("no usable address found for WebSocket endpoint")
        self.sock.settimeout(8)
        self.buffer = b""
        key = base64.b64encode(secrets.token_bytes(16)).decode("ascii")
        path = parsed.path or "/"
        if parsed.query:
            path += "?" + parsed.query
        request = (
            f"GET {path} HTTP/1.1\r\n"
            f"Host: {parsed.hostname}:{parsed.port or 80}\r\n"
            "Upgrade: websocket\r\n"
            "Connection: Upgrade\r\n"
            f"Sec-WebSocket-Key: {key}\r\n"
            "Sec-WebSocket-Version: 13\r\n"
            f"Authorization: Bearer {token}\r\n\r\n"
        ).encode("ascii")
        self.sock.sendall(request)
        response = self._read_http_headers()
        status = int(response.split(b"\r\n", 1)[0].split()[1])
        if status != 101:
            self.sock.close()
            raise HandshakeError(status)
        accept = base64.b64encode(
            __import__("hashlib").sha1(
                (key + "258EAFA5-E914-47DA-95CA-C5AB0DC85B11").encode("ascii")
            ).digest()
        )
        accept_header = next(
            (
                line.split(b":", 1)[1].strip()
                for line in response.split(b"\r\n")
                if line.lower().startswith(b"sec-websocket-accept:")
            ),
            None,
        )
        if accept_header != accept:
            self.sock.close()
            raise RuntimeError("invalid WebSocket accept digest")

    def _read_http_headers(self):
        while b"\r\n\r\n" not in self.buffer:
            chunk = self.sock.recv(4096)
            if not chunk:
                raise ConnectionError("agent closed during WebSocket handshake")
            self.buffer += chunk
        head, self.buffer = self.buffer.split(b"\r\n\r\n", 1)
        return head + b"\r\n\r\n"

    def _read_exact(self, size):
        while len(self.buffer) < size:
            chunk = self.sock.recv(max(4096, size - len(self.buffer)))
            if not chunk:
                raise ConnectionError("WebSocket connection closed")
            self.buffer += chunk
        result, self.buffer = self.buffer[:size], self.buffer[size:]
        return result

    def _send_frame(self, opcode, payload=b""):
        mask = secrets.token_bytes(4)
        length = len(payload)
        header = bytearray([0x80 | opcode])
        if length < 126:
            header.append(0x80 | length)
        elif length <= 0xFFFF:
            header.append(0x80 | 126)
            header.extend(struct.pack("!H", length))
        else:
            header.append(0x80 | 127)
            header.extend(struct.pack("!Q", length))
        masked = bytes(value ^ mask[index & 3] for index, value in enumerate(payload))
        self.sock.sendall(bytes(header) + mask + masked)

    def send_json(self, value):
        self._send_frame(1, json.dumps(value, separators=(",", ":")).encode("utf-8"))

    def recv_json(self):
        while True:
            first, second = self._read_exact(2)
            opcode = first & 0x0F
            length = second & 0x7F
            if length == 126:
                length = struct.unpack("!H", self._read_exact(2))[0]
            elif length == 127:
                length = struct.unpack("!Q", self._read_exact(8))[0]
            if length > 16 * 1024 * 1024:
                raise ValueError("agent frame exceeded smoke-test safety limit")
            mask = self._read_exact(4) if second & 0x80 else None
            payload = self._read_exact(length)
            if mask:
                payload = bytes(value ^ mask[index & 3] for index, value in enumerate(payload))
            if opcode == 8:
                raise ConnectionError("agent sent WebSocket close")
            if opcode == 9:
                self._send_frame(10, payload)
                continue
            if opcode == 1:
                return json.loads(payload.decode("utf-8"))

    def close(self):
        try:
            self._send_frame(8)
        except OSError:
            pass
        self.sock.close()


def request(kind, **fields):
    return {"type": kind, **fields}


def wait_event(ws, predicate, timeout=8):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        event = ws.recv_json()
        if predicate(event):
            return event
    raise TimeoutError("timed out waiting for expected agent event")


def create_terminal(ws, name):
    ws.send_json(request(
        "create_terminal",
        request_id=str(uuid.uuid4()),
        name=name,
        shell="/bin/sh",
        cwd="/tmp",
        cols=100,
        rows=30,
    ))
    event = wait_event(ws, lambda e: e.get("type") in ("terminal_created", "error"))
    if event.get("type") != "terminal_created":
        raise AssertionError(f"create {name} failed: {event}")
    return event["terminal"]


def send_input(ws, terminal_id, request_id, command):
    data = base64.b64encode(command).decode("ascii")
    ws.send_json(request(
        "input", terminal_id=terminal_id, request_id=request_id, data_b64=data
    ))


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--endpoint", default="ws://127.0.0.1:17447/ws")
    parser.add_argument("--token-file", required=True)
    args = parser.parse_args()
    with open(args.token_file, "r", encoding="utf-8") as token_file:
        token = token_file.read().strip()
    if len(token) < 32:
        raise SystemExit("agent token file is invalid")

    try:
        WebSocket(args.endpoint, "invalid-smoke-test-token")
        raise AssertionError("invalid bearer token was accepted")
    except HandshakeError as error:
        assert error.status == 401, error.status
    print("PASS invalid bearer token rejected with HTTP 401")

    first = WebSocket(args.endpoint, token)
    hello = first.recv_json()
    assert hello.get("type") == "hello", hello
    runtime_id = hello["runtime"]["runtime_instance_id"]
    one = create_terminal(first, "external-smoke-one")
    two = create_terminal(first, "external-smoke-two")
    assert one["terminal_id"] != two["terminal_id"]
    assert one["runtime_instance_id"] == runtime_id
    assert two["runtime_instance_id"] == runtime_id

    first.send_json(request("list_terminals"))
    inventory = wait_event(first, lambda e: e.get("type") == "terminal_list")
    listed_ids = {item["terminal_id"] for item in inventory["terminals"]}
    assert {one["terminal_id"], two["terminal_id"]}.issubset(listed_ids)
    print("PASS authenticated terminal inventory returns exact IDs")

    first.send_json(request(
        "create_terminal",
        request_id=str(uuid.uuid4()),
        name="EXTERNAL-SMOKE-ONE",
        shell="/bin/sh",
        cwd="/tmp",
        cols=80,
        rows=24,
    ))
    duplicate = wait_event(first, lambda e: e.get("type") == "error")
    assert duplicate.get("code") == "create_failed", duplicate
    print("PASS multiple PTYs use distinct IDs; duplicate names are rejected")

    first.send_json(request(
        "attach", terminal_id=one["terminal_id"], after_seq=0
    ))
    attached = wait_event(first, lambda e: e.get("type") == "attached")
    assert attached["terminal_id"] == one["terminal_id"]

    first.send_json(request(
        "resize", terminal_id=one["terminal_id"], cols=123, rows=41
    ))
    resized = wait_event(first, lambda e: e.get("type") == "resized")
    assert (resized["cols"], resized["rows"]) == (123, 41)

    dedup_id = str(uuid.uuid4())
    command = b"printf 'RTERM_WS_SMOKE_OK\\n'\n"
    send_input(first, one["terminal_id"], dedup_id, command)
    send_input(first, one["terminal_id"], dedup_id, command)
    acknowledgements = []
    output_seen = False
    while len(acknowledgements) < 2 or not output_seen:
        event = first.recv_json()
        if event.get("type") == "input_ack" and event.get("request_id") == dedup_id:
            acknowledgements.append(event)
        elif event.get("type") == "output":
            decoded = base64.b64decode(event["frame"]["data_b64"])
            output_seen |= b"RTERM_WS_SMOKE_OK" in decoded
    assert sorted(item["duplicate"] for item in acknowledgements) == [False, True]
    assert output_seen
    print("PASS input acknowledgements, duplicate request suppression, PTY output and resize")

    # Drop the socket without Detach: the agent must keep the same PTY alive.
    first.close()
    time.sleep(0.2)
    second = WebSocket(args.endpoint, token)
    assert second.recv_json().get("type") == "hello"
    replay_id = str(uuid.uuid4())
    send_input(second, one["terminal_id"], replay_id,
               b"printf 'RTERM_REPLAY_WHILE_VIEWER_GONE\\n'\n")
    ack = wait_event(
        second, lambda e: e.get("type") == "input_ack" and e.get("request_id") == replay_id
    )
    assert ack["accepted_bytes"] > 0
    time.sleep(0.35)
    second.close()

    third = WebSocket(args.endpoint, token)
    assert third.recv_json().get("type") == "hello"
    third.send_json(request("attach", terminal_id=one["terminal_id"], after_seq=0))
    attached_again = False
    replay_seen = False
    for _ in range(128):
        event = third.recv_json()
        if event.get("type") == "attached":
            assert event["terminal_id"] == one["terminal_id"]
            attached_again = True
        elif event.get("type") == "output":
            frame = event["frame"]
            decoded = base64.b64decode(frame["data_b64"])
            replay_seen |= b"RTERM_REPLAY_WHILE_VIEWER_GONE" in decoded
        if attached_again and replay_seen:
            break
    assert attached_again and replay_seen
    print("PASS hard viewer disconnect preserves TerminalId and replays output on reattach")

    bounded = create_terminal(third, "external-smoke-bounded")
    terminals = (one, two, bounded)
    large_output = b"printf '%02048d\\n' 1\n"
    for terminal in terminals:
        request_id = str(uuid.uuid4())
        send_input(third, terminal["terminal_id"], request_id, large_output)
        ack = wait_event(
            third,
            lambda e, wanted=request_id:
                e.get("type") == "input_ack" and e.get("request_id") == wanted,
        )
        assert ack["accepted_bytes"] > 0
    time.sleep(0.45)

    aggregate_retained = 0
    for terminal in terminals:
        third.send_json(request(
            "read_output",
            terminal_id=terminal["terminal_id"],
            after_seq=0,
            max_frames=4096,
        ))
        snapshot = wait_event(
            third,
            lambda e, wanted=terminal["terminal_id"]:
                e.get("type") == "output_snapshot" and
                e.get("terminal_id") == wanted,
        )
        assert snapshot["gap"] is True, snapshot
        assert snapshot["oldest_seq"] > 1, snapshot
        retained = sum(
            len(base64.b64decode(frame["data_b64"]))
            for frame in snapshot["frames"]
        )
        assert retained <= 1024, (terminal["name"], retained)
        aggregate_retained += retained

    assert aggregate_retained <= 3072, aggregate_retained
    print(
        "PASS three concurrent PTYs stay within 1,024-byte per-session shares "
        f"and 3,072-byte runtime total (retained={aggregate_retained})"
    )

    for terminal in (one, two, bounded):
        third.send_json(request("close", terminal_id=terminal["terminal_id"]))
        wait_event(
            third,
            lambda e, wanted=terminal["terminal_id"]:
                e.get("type") in ("closed", "error") and
                e.get("terminal_id") == wanted,
        )
    third.close()
    print("PASS exact-ID close operations; independent WebSocket acceptance complete")


if __name__ == "__main__":
    main()
