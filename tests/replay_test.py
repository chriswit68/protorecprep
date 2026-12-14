#!/usr/bin/env python3
"""End-to-end tests for the replay mode.

The tests record schema-free raw byte streams with the real binary, replay the
resulting captures into a local sink server and compare the received bytes.
They also cover multi-chunk sessions, pacing, long recorded gaps, unreachable
targets, damaged capture tails and direction filtering.
"""

import os
import re
import shutil
import signal
import socket
import struct
import subprocess
import sys
import tempfile
import threading
import time


def check(condition: bool, message: str) -> None:
    if not condition:
        raise AssertionError(message)


def pick_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


def wait_for_server(port: int, deadline: float) -> socket.socket:
    last_error = None
    while time.time() < deadline:
        try:
            sock = socket.create_connection(("127.0.0.1", port), timeout=1.0)
            sock.settimeout(5.0)
            return sock
        except OSError as exc:  # noqa: BLE001
            last_error = exc
            time.sleep(0.05)
    raise RuntimeError(f"server did not start: {last_error}")


class SinkServer:
    """Accepts any number of connections and records bytes per connection.

    `data()` returns the concatenation of every connection's payload; `payloads()`
    returns one buffer per accepted connection.
    """

    def __init__(self) -> None:
        self._listener = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self._listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self._listener.bind(("127.0.0.1", 0))
        self._listener.listen(16)
        self._listener.settimeout(0.05)
        self.port = self._listener.getsockname()[1]
        self._lock = threading.Lock()
        self._data = bytearray()
        self._buffers: list[bytearray] = []
        self._connections = 0
        self._closed_connections = 0
        self._stop = False
        self._handlers: list[threading.Thread] = []
        self._thread = threading.Thread(target=self._accept_loop, daemon=True)
        self._thread.start()

    def _accept_loop(self) -> None:
        while not self._stop:
            try:
                conn, _ = self._listener.accept()
            except socket.timeout:
                continue
            except OSError:
                return
            with self._lock:
                self._connections += 1
                buffer = bytearray()
                self._buffers.append(buffer)
            handler = threading.Thread(target=self._read_connection, args=(conn, buffer), daemon=True)
            self._handlers.append(handler)
            handler.start()

    def _read_connection(self, conn: socket.socket, buffer: bytearray) -> None:
        conn.settimeout(0.05)
        try:
            while not self._stop:
                try:
                    chunk = conn.recv(65536)
                except socket.timeout:
                    continue
                except OSError:
                    break
                if not chunk:
                    break
                with self._lock:
                    buffer.extend(chunk)
                    self._data.extend(chunk)
        finally:
            with self._lock:
                self._closed_connections += 1
            conn.close()

    def wait_bytes(self, expected: int, deadline: float) -> None:
        while time.time() < deadline:
            with self._lock:
                if len(self._data) >= expected:
                    return
            time.sleep(0.02)

    def wait_closed(self, expected: int, deadline: float) -> bool:
        while time.time() < deadline:
            with self._lock:
                if self._closed_connections >= expected:
                    return True
            time.sleep(0.02)
        return False

    def data(self) -> bytes:
        with self._lock:
            return bytes(self._data)

    def payloads(self) -> list[bytes]:
        """Per-connection payloads, in accept order."""
        with self._lock:
            return [bytes(buffer) for buffer in self._buffers]

    @property
    def connections(self) -> int:
        with self._lock:
            return self._connections

    @property
    def closed_connections(self) -> int:
        with self._lock:
            return self._closed_connections

    def close(self) -> None:
        self._stop = True
        self._thread.join(timeout=2.0)
        try:
            self._listener.close()
        except OSError:
            pass
        for handler in self._handlers:
            handler.join(timeout=2.0)


def _start_recorder(
    binary: str,
    out_dir: str,
    port: int,
    chunk_interval: str,
) -> tuple[subprocess.Popen, object, str]:
    os.makedirs(out_dir, exist_ok=True)
    stderr_path = os.path.join(out_dir, "record-stderr.log")
    stderr_file = open(stderr_path, "wb")  # noqa: SIM115
    proc = subprocess.Popen(
        [
            binary,
            "record",
            "--listen", f"127.0.0.1:{port}",
            "--out", out_dir,
            "--flat",
            "--framing", "raw",
            "--fsync-interval", "0",
            "--write-batch", "4KiB",
            "--chunk-interval", chunk_interval,
            "--log-level", "warn",
        ],
        stdout=subprocess.DEVNULL,
        stderr=stderr_file,
    )
    return proc, stderr_file, stderr_path


def _finish_recorder(proc: subprocess.Popen, stderr_file, stderr_path: str) -> None:
    try:
        time.sleep(0.2)
        proc.send_signal(signal.SIGINT)
        rc = proc.wait(timeout=20)
        check(rc == 0, f"recorder exited with {rc}: {open(stderr_path).read()}")
    finally:
        if proc.poll() is None:
            proc.kill()
            proc.wait()
        stderr_file.close()


def record_capture(
    binary: str,
    out_dir: str,
    port: int,
    steps: list[tuple[bytes, float]],
    chunk_interval: str = "1m",
) -> None:
    """Records raw bytes; `steps` contains (payload, sleep_after) pairs."""
    proc, stderr_file, stderr_path = _start_recorder(binary, out_dir, port, chunk_interval)
    try:
        sock = wait_for_server(port, time.time() + 10.0)
        for payload, delay in steps:
            sock.sendall(payload)
            if delay > 0:
                time.sleep(delay)
        sock.close()
    finally:
        _finish_recorder(proc, stderr_file, stderr_path)


def record_capture_multi(
    binary: str,
    out_dir: str,
    port: int,
    streams: list[list[tuple[bytes, float]]],
    chunk_interval: str = "1m",
) -> None:
    """Records several simultaneous client connections.

    Each entry of `streams` describes one connection as a list of
    (payload, sleep_after) pairs. Rounds are sent in lockstep across the
    connections so the capture interleaves data from distinct stream ids.
    """
    proc, stderr_file, stderr_path = _start_recorder(binary, out_dir, port, chunk_interval)
    try:
        socks = [wait_for_server(port, time.time() + 10.0)]
        for _ in range(len(streams) - 1):
            extra = socket.create_connection(("127.0.0.1", port), timeout=1.0)
            extra.settimeout(5.0)
            socks.append(extra)
        rounds = max(len(stream) for stream in streams)
        for index in range(rounds):
            for sock, stream in zip(socks, streams):
                if index >= len(stream):
                    continue
                payload, delay = stream[index]
                sock.sendall(payload)
                if delay > 0:
                    time.sleep(delay)
        for sock in socks:
            sock.close()
    finally:
        _finish_recorder(proc, stderr_file, stderr_path)


def run_replay(
    binary: str, args: list[str], timeout: float = 30.0, raw: bool = False
) -> subprocess.CompletedProcess:
    """Runs a replay; `raw` keeps stderr as bytes so '\r' is not normalised."""
    return subprocess.run(
        [binary, "replay", *args],
        capture_output=True,
        text=not raw,
        timeout=timeout,
    )


def capture_files(directory: str) -> list[str]:
    return sorted(
        os.path.join(directory, name)
        for name in os.listdir(directory)
        if name.startswith("capture-") and name.endswith(".pcr")
    )


def progress_lines(stderr: str) -> list[str]:
    """Returns newline-delimited progress lines.

    Splitting on '\\n' only (not str.splitlines) is deliberate: it verifies that
    non-TTY progress output is emitted as complete log lines instead of bare
    '\\r' updates, which line-oriented log consumers such as Docker Compose
    never display until the line is terminated.
    """
    return [
        line
        for line in stderr.split("\n")
        if re.fullmatch(r"(\[\d+/\d+\] )?\S+\.pcr\s+\d+%", line)
    ]


def _crc32c(data: bytes) -> int:
    """CRC32C (reflected Castagnoli), matching lib/protorecrep's crc32c()."""
    crc = 0xFFFFFFFF
    for byte in data:
        crc ^= byte
        for _ in range(8):
            crc = (crc >> 1) ^ (0x82F63B78 if crc & 1 else 0)
    return crc ^ 0xFFFFFFFF


def _pcr_record(record_type: int, payload: bytes) -> bytes:
    return struct.pack("<BII", record_type, len(payload), _crc32c(payload)) + payload


def _stream_open_payload(stream_id: int, ts_ns: int, peer: bytes, type_name: bytes) -> bytes:
    return struct.pack("<IqHH", stream_id, ts_ns, len(peer), len(type_name)) + peer + type_name


def _data_payload(stream_id: int, direction: int, ts_ns: int, data: bytes) -> bytes:
    return struct.pack("<IB3xq", stream_id, direction, ts_ns) + data


def _stream_close_payload(stream_id: int, ts_ns: int) -> bytes:
    return struct.pack("<IB3xq", stream_id, 0, ts_ns)


def _trailer_payload(records: int, bytes_count: int, ts_ns: int) -> bytes:
    return struct.pack("<QQB3xq", records, bytes_count, 1, ts_ns)


def _write_gap_capture(path: str, session_uuid: bytes, start_ns: int,
                       records: list[tuple[int, bytes]]) -> None:
    """Writes a minimal raw-framing .pcr chunk with caller-provided timestamps.

    The layout mirrors lib/protorecrep/src/format.cpp: an 80-byte file header
    (76 fixed bytes plus the CRC) followed by length/CRC-prefixed records.
    """
    fixed = (
        b"PCRP"
        + struct.pack("<HHI", 1, 0, 80)
        + session_uuid
        + b"\x00" * 4            # framing=raw plus padding
        + struct.pack("<q", start_ns)
        + bytes(32)              # proto digest (schema checking is not used here)
        + struct.pack("<I", 0)   # descriptor length
    )
    check(len(fixed) == 76, f"unexpected .pcr header size: {len(fixed)}")
    with open(path, "wb") as fh:
        fh.write(fixed + struct.pack("<I", _crc32c(fixed)))
        for record_type, payload in records:
            fh.write(_pcr_record(record_type, payload))


def replay_to_sink(
    binary: str, source_args: list[str], extra_args: list[str], raw: bool = False
) -> tuple[bytes, subprocess.CompletedProcess, int]:
    sink = SinkServer()
    try:
        result = run_replay(
            binary,
            [*source_args, "--target", f"127.0.0.1:{sink.port}", *extra_args],
            raw=raw,
        )
        # Give the sink a moment to drain the final bytes.
        time.sleep(0.1)
        return sink.data(), result, sink.connections
    finally:
        sink.close()


def test_single_file(binary: str, workdir: str) -> None:
    out_dir = os.path.join(workdir, "single")
    payloads = [b"hello-", b"replay-" * 200, b"end"]
    record_capture(binary, out_dir, pick_port(), [(p, 0.0) for p in payloads])
    files = capture_files(out_dir)
    check(len(files) == 1, f"expected one capture file, got {files}")

    expected = b"".join(payloads)
    received, result, connections = replay_to_sink(
        binary,
        ["--rec", files[0]],
        ["--speed", "0", "--direction", "in", "--log-level", "warn"],
        raw=True,
    )
    stderr = result.stderr.decode("utf-8", "replace")
    check(result.returncode == 0, f"replay failed: {stderr}")
    check(connections == 1, f"expected one replay connection, got {connections}")
    check(received == expected, f"byte mismatch: got {len(received)}, expected {len(expected)}")
    # stderr is a pipe here, so the default (auto) mode must emit plain lines.
    check("\r" not in stderr, f"non-TTY progress used carriage returns: {stderr!r}")
    lines = progress_lines(stderr)
    check(len(lines) >= 2, f"expected separate progress lines: {stderr!r}")
    check(files[0] in lines[-1], f"progress line missing capture path: {stderr!r}")
    check(lines[-1].endswith("100%"), f"progress did not reach 100%: {stderr!r}")

    # --progress off suppresses the progress output entirely.
    _, off_result, _ = replay_to_sink(
        binary,
        ["--rec", files[0]],
        ["--speed", "0", "--direction", "in", "--log-level", "warn", "--progress", "off"],
        raw=True,
    )
    off_stderr = off_result.stderr.decode("utf-8", "replace")
    check(off_result.returncode == 0, f"--progress off replay failed: {off_stderr}")
    check(files[0] not in off_stderr, f"--progress off still printed the path: {off_stderr!r}")

    # --progress inline forces the single in-place line even without a TTY.
    _, inline_result, _ = replay_to_sink(
        binary,
        ["--rec", files[0]],
        ["--speed", "0", "--direction", "in", "--log-level", "warn", "--progress", "inline"],
        raw=True,
    )
    inline_stderr = inline_result.stderr.decode("utf-8", "replace")
    check(inline_result.returncode == 0, f"--progress inline replay failed: {inline_stderr}")
    check("\r" in inline_stderr, f"inline progress missing carriage return: {inline_stderr!r}")


def test_multi_chunk(binary: str, workdir: str) -> None:
    out_dir = os.path.join(workdir, "chunks")
    steps = [(b"first-" * 50, 0.25), (b"second-" * 50, 0.25), (b"third-" * 50, 0.0)]
    record_capture(binary, out_dir, pick_port(), steps, chunk_interval="100ms")
    files = capture_files(out_dir)
    check(len(files) >= 2, f"expected multiple capture chunks, got {files}")

    expected = b"".join(payload for payload, _ in steps)
    received, result, connections = replay_to_sink(
        binary,
        ["--dir", out_dir],
        ["--speed", "0", "--direction", "in", "--log-level", "warn"],
        raw=True,
    )
    stderr = result.stderr.decode("utf-8", "replace")
    check(result.returncode == 0, f"replay failed: {stderr}")
    check(connections == 1, f"stream was split across {connections} connections")
    check(received == expected, f"multi-chunk byte mismatch: got {len(received)}, expected {len(expected)}")
    check(all(path in stderr for path in files), f"progress lines missing files: {stderr!r}")
    check(
        f"[1/{len(files)}]" in stderr and f"[{len(files)}/{len(files)}]" in stderr,
        f"multi-file progress prefix missing: {stderr!r}",
    )
    lines = progress_lines(stderr)
    check("\r" not in stderr, f"non-TTY progress used carriage returns: {stderr!r}")
    check(
        any(line.startswith(f"[1/{len(files)}] ") for line in lines),
        f"first chunk progress prefix missing: {stderr!r}",
    )
    check(
        any(line.startswith(f"[{len(files)}/{len(files)}] ") for line in lines),
        f"last chunk progress prefix missing: {stderr!r}",
    )
    check(len(lines) >= 2 * len(files), f"expected start/end lines per chunk: {stderr!r}")


def test_multi_chunk_pacing(binary: str, workdir: str) -> None:
    """Paced replays across chunk boundaries must not invent huge gaps."""
    out_dir = os.path.join(workdir, "chunk-pacing")
    steps = [(b"alpha-" * 40, 0.3), (b"beta-" * 40, 0.3), (b"gamma-" * 40, 0.0)]
    record_capture(binary, out_dir, pick_port(), steps, chunk_interval="200ms")
    files = capture_files(out_dir)
    check(len(files) >= 2, f"expected multiple capture chunks, got {files}")

    expected = b"".join(payload for payload, _ in steps)
    sink = SinkServer()
    start = time.monotonic()
    try:
        try:
            result = run_replay(
                binary,
                [
                    "--dir", out_dir,
                    "--target", f"127.0.0.1:{sink.port}",
                    "--speed", "1",
                    "--direction", "in",
                    "--log-level", "warn",
                ],
                timeout=10.0,
            )
        except subprocess.TimeoutExpired as exc:  # noqa: TRY302
            raise AssertionError(f"paced multi-chunk replay stalled: {exc}") from exc
        time.sleep(0.1)
        received = sink.data()
    finally:
        sink.close()
    elapsed = time.monotonic() - start

    check(result.returncode == 0, f"paced multi-chunk replay failed: {result.stderr}")
    check(received == expected, f"paced multi-chunk byte mismatch: got {len(received)}, expected {len(expected)}")
    check(elapsed < 8.0, f"paced multi-chunk replay was far too slow: {elapsed:.2f}s")


def test_multi_stream(binary: str, workdir: str) -> None:
    out_dir = os.path.join(workdir, "multi-stream")
    stream_a = [(b"alpha-", 0.0), (b"one", 0.01), (b"-tail", 0.0)]
    stream_b = [(b"beta-", 0.0), (b"two", 0.01), (b"-tail", 0.0)]
    record_capture_multi(binary, out_dir, pick_port(), [stream_a, stream_b])
    files = capture_files(out_dir)
    check(bool(files), "multi-stream recording produced no capture files")

    expected_a = b"".join(payload for payload, _ in stream_a)
    expected_b = b"".join(payload for payload, _ in stream_b)

    sink = SinkServer()
    try:
        result = run_replay(
            binary,
            [
                "--dir", out_dir,
                "--target", f"127.0.0.1:{sink.port}",
                "--speed", "0",
                "--direction", "in",
                "--log-level", "warn",
            ],
        )
        time.sleep(0.1)
        payloads = sink.payloads()
        connections = sink.connections
    finally:
        sink.close()

    check(result.returncode == 0, f"multi-stream replay failed: {result.stderr}")
    check(connections == 2, f"expected two connections, got {connections}")
    check(len(payloads) == 2, f"expected two payload buffers, got {len(payloads)}")
    check(
        sorted(payloads) == sorted([expected_a, expected_b]),
        f"per-connection payloads differ: {payloads}",
    )


def test_pacing(binary: str, workdir: str) -> None:
    out_dir = os.path.join(workdir, "pacing")
    gap = 1.0
    record_capture(binary, out_dir, pick_port(), [(b"early", 0.0), (b"late", gap)])
    files = capture_files(out_dir)
    check(len(files) == 1, f"expected one pacing capture, got {files}")

    expected = b"earlylate"
    start = time.monotonic()
    received, result, _ = replay_to_sink(
        binary,
        ["--rec", files[0]],
        ["--speed", "2", "--direction", "in", "--log-level", "warn"],
    )
    elapsed_2x = time.monotonic() - start
    check(result.returncode == 0, f"2x replay failed: {result.stderr}")
    check(received == expected, "2x replay payload mismatch")
    check(elapsed_2x >= gap * 0.35, f"2x replay was too fast: {elapsed_2x:.3f}s")
    check(elapsed_2x < gap * 1.5, f"2x replay was too slow: {elapsed_2x:.3f}s")

    start = time.monotonic()
    received, result, _ = replay_to_sink(
        binary,
        ["--rec", files[0]],
        ["--speed", "0", "--direction", "in", "--log-level", "warn"],
    )
    elapsed_max = time.monotonic() - start
    check(result.returncode == 0, f"max-speed replay failed: {result.stderr}")
    check(received == expected, "max-speed replay payload mismatch")
    check(elapsed_max < gap * 0.5, f"max-speed replay was throttled: {elapsed_max:.3f}s")


def test_unreachable_target(binary: str, workdir: str) -> None:
    out_dir = os.path.join(workdir, "unreachable")
    record_capture(binary, out_dir, pick_port(), [(b"data", 0.0)])
    files = capture_files(out_dir)
    dead_port = pick_port()
    result = run_replay(
        binary,
        [
            "--rec", files[0],
            "--target", f"127.0.0.1:{dead_port}",
            "--speed", "0",
            "--connect-timeout", "100ms",
            "--connect-retries", "2",
            "--retry-interval", "50ms",
            "--log-level", "warn",
        ],
        timeout=20,
    )
    check(result.returncode == 1, f"unreachable target not detected: {result.returncode}")
    combined = result.stdout + result.stderr
    check("cannot connect" in combined or "connect" in combined, f"missing connect error: {combined}")


def test_damaged_tail(binary: str, workdir: str) -> None:
    out_dir = os.path.join(workdir, "damaged")
    payloads = [b"valid-prefix-" * 40]
    record_capture(binary, out_dir, pick_port(), [(payloads[0], 0.0)])
    files = capture_files(out_dir)
    check(len(files) == 1, f"expected one capture, got {files}")
    with open(files[0], "ab") as fh:
        fh.write(b"\x02\x40\x00\x00\x00\x01\x02\x03\x04\x05")

    received, result, _ = replay_to_sink(
        binary, ["--rec", files[0]], ["--speed", "0", "--direction", "in", "--log-level", "warn"]
    )
    check(result.returncode == 0, f"non-strict damaged replay failed: {result.stderr}")
    check(received == payloads[0], "valid prefix was not replayed")
    check("damaged capture" in result.stderr, f"damage warning missing: {result.stderr}")

    sink = SinkServer()
    try:
        strict = run_replay(
            binary,
            [
                "--rec", files[0],
                "--target", f"127.0.0.1:{sink.port}",
                "--speed", "0",
                "--strict",
                "--log-level", "warn",
            ],
        )
    finally:
        sink.close()
    check(strict.returncode == 1, f"strict damaged replay should fail, got {strict.returncode}")
    check("damaged capture" in (strict.stdout + strict.stderr), strict.stderr)


def test_direction_out(binary: str, workdir: str) -> None:
    out_dir = os.path.join(workdir, "direction")
    record_capture(binary, out_dir, pick_port(), [(b"inbound-only", 0.0)])
    files = capture_files(out_dir)
    received, result, connections = replay_to_sink(
        binary, ["--rec", files[0]], ["--speed", "0", "--direction", "out", "--log-level", "warn"]
    )
    check(result.returncode == 0, f"direction=out replay failed: {result.stderr}")
    check(connections == 0, f"direction=out opened {connections} connection(s)")
    check(received == b"", f"direction=out sent {len(received)} bytes")


def test_proto_validation(binary: str, proto: str, workdir: str) -> None:
    out_dir = os.path.join(workdir, "proto")
    record_capture(binary, out_dir, pick_port(), [(b"schema-free", 0.0)])
    files = capture_files(out_dir)

    received, result, _ = replay_to_sink(
        binary,
        ["--rec", files[0]],
        ["--speed", "0", "--direction", "in", "--proto", proto, "--log-level", "warn"],
    )
    check(result.returncode == 0, f"schema mismatch without --strict failed: {result.stderr}")
    check(received == b"schema-free", "schema mismatch changed replayed bytes")
    check("different schema" in result.stderr, f"schema warning missing: {result.stderr}")

    sink = SinkServer()
    try:
        strict = run_replay(
            binary,
            [
                "--rec", files[0],
                "--target", f"127.0.0.1:{sink.port}",
                "--speed", "0",
                "--proto", proto,
                "--strict",
                "--log-level", "warn",
            ],
        )
    finally:
        sink.close()
    check(strict.returncode == 1, f"strict schema mismatch should fail, got {strict.returncode}")
    check("different schema" in (strict.stdout + strict.stderr), strict.stderr)


def test_server_close_during_pause(binary: str, workdir: str) -> None:
    """A target close during a pacing pause must be detected immediately.

    Replay drains target responses, so a FIN is visible even while the runner
    is waiting out a recorded gap. Without reading it would only fail on the
    next write (or silently reconnect).
    """
    out_dir = os.path.join(workdir, "server-close")
    record_capture(binary, out_dir, pick_port(), [(b"first", 1.0), (b"second", 0.0)])
    files = capture_files(out_dir)
    check(len(files) == 1, f"expected one capture, got {files}")

    listener = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    listener.bind(("127.0.0.1", 0))
    listener.listen(1)
    listener.settimeout(10.0)
    received = bytearray()

    def serve() -> None:
        conn, _ = listener.accept()
        conn.settimeout(10.0)
        try:
            chunk = conn.recv(65536)
            received.extend(chunk)
            conn.sendall(b"response" * 1024)
        finally:
            conn.close()

    thread = threading.Thread(target=serve, daemon=True)
    thread.start()
    try:
        result = run_replay(
            binary,
            [
                "--rec", files[0],
                "--target", f"127.0.0.1:{listener.getsockname()[1]}",
                "--speed", "0.1",  # 1 s recorded gap -> 10 s pause
                "--log-level", "debug",
            ],
            timeout=20.0,
        )
    finally:
        thread.join(timeout=5.0)
        listener.close()

    check(result.returncode == 1, f"lost target connection not detected: {result.stderr}")
    check("closed by server" in result.stderr,
          f"peer close during pause was not reported: {result.stderr}")
    check(b"second" not in bytes(received),
          "replay continued sending after the target closed")


def test_idle_close_reconnects_lazily(binary: str, workdir: str) -> None:
    """An idle target close must not burn reconnects; the next record reconnects."""
    out_dir = os.path.join(workdir, "idle-close")
    record_capture(binary, out_dir, pick_port(), [(b"first", 1.0), (b"second", 0.0)])
    files = capture_files(out_dir)
    check(len(files) == 1, f"expected one capture, got {files}")

    listener = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    listener.bind(("127.0.0.1", 0))
    listener.listen(2)
    listener.settimeout(20.0)
    payloads: list[bytes] = []

    def serve() -> None:
        for index in range(2):
            conn, _ = listener.accept()
            conn.settimeout(20.0)
            data = bytearray()
            try:
                while True:
                    chunk = conn.recv(65536)
                    if not chunk:
                        break
                    data.extend(chunk)
                    if index == 0:
                        conn.sendall(b"response" * 16)
                        break  # close the first connection during the pause
            finally:
                payloads.append(bytes(data))
                conn.close()

    thread = threading.Thread(target=serve, daemon=True)
    thread.start()
    try:
        result = run_replay(
            binary,
            [
                "--rec", files[0],
                "--target", f"127.0.0.1:{listener.getsockname()[1]}",
                "--speed", "0.1",
                "--reconnect",
                "--log-level", "warn",
            ],
            timeout=30.0,
        )
    finally:
        thread.join(timeout=5.0)
        listener.close()

    check(result.returncode == 0, f"lazy reconnect replay failed: {result.stderr}")
    check(payloads == [b"first", b"second"], f"unexpected connection payloads: {payloads}")


def test_target_responses_drained(binary: str, workdir: str) -> None:
    """Replay must read and discard whatever the target sends back."""
    out_dir = os.path.join(workdir, "responses")
    payload = b"x" * 200_000
    # The trailing record keeps replay alive long enough for the response to
    # arrive (0.5 s recorded gap at speed 0.2 -> 2.5 s pause).
    record_capture(binary, out_dir, pick_port(), [(payload, 0.5), (b"end", 0.0)])
    payload += b"end"
    files = capture_files(out_dir)
    check(len(files) == 1, f"expected one capture, got {files}")

    listener = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    listener.bind(("127.0.0.1", 0))
    listener.listen(1)
    listener.settimeout(10.0)
    outcome: dict[str, object] = {}
    response = b"y" * 65536

    def serve() -> None:
        try:
            conn, _ = listener.accept()
            conn.settimeout(10.0)
            try:
                conn.sendall(response)
                data = bytearray()
                # Read until replay closes; closing earlier races with replay's
                # own finish and would be reported as a lost connection.
                while True:
                    chunk = conn.recv(65536)
                    if not chunk:
                        break
                    data.extend(chunk)
                outcome["data"] = bytes(data)
            finally:
                conn.close()
        except OSError as exc:  # noqa: BLE001
            # A reset during final teardown is fine once the payload arrived.
            if "data" not in outcome:
                outcome["error"] = str(exc)

    thread = threading.Thread(target=serve, daemon=True)
    thread.start()
    try:
        result = run_replay(
            binary,
            [
                "--rec", files[0],
                "--target", f"127.0.0.1:{listener.getsockname()[1]}",
                "--speed", "0.2",
                "--log-level", "debug",
            ],
            timeout=20.0,
        )
    finally:
        thread.join(timeout=10.0)
        listener.close()

    check("error" not in outcome, f"response sink failed: {outcome.get('error')}")
    check(result.returncode == 0, f"replay with responses failed: {result.stderr}")
    check(outcome.get("data") == payload, "replayed payload was not received in full")
    check("discarded" in result.stderr and "64.00 KiB received" in result.stderr,
          f"target responses were not drained: {result.stderr}")


def test_graceful_stream_close(binary: str, workdir: str) -> None:
    """A StreamClose must be FIN + EOF drain, not a TCP RST.

    The server sends an ACK for the replayed payload and then waits for replay
    to close. Replay has to consume the ACK before the final close; closing with
    unread receive data makes the OS emit RST, which the server sees as
    WSAECONNRESET while waiting for the next header.
    """
    out_dir = os.path.join(workdir, "graceful-close")
    payload = b"z" * 100_000
    record_capture(binary, out_dir, pick_port(), [(payload, 0.0)])
    files = capture_files(out_dir)
    check(len(files) == 1, f"expected one capture, got {files}")

    listener = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    listener.bind(("127.0.0.1", 0))
    listener.listen(1)
    listener.settimeout(10.0)
    outcome: dict[str, object] = {}

    def serve() -> None:
        try:
            conn, _ = listener.accept()
            conn.settimeout(10.0)
            data = bytearray()
            try:
                while True:
                    chunk = conn.recv(65536)
                    if not chunk:
                        outcome["eof"] = True
                        break
                    data.extend(chunk)
                    conn.sendall(b"ack" * 1024)
                outcome["data"] = bytes(data)
            except ConnectionResetError as exc:  # noqa: BLE001
                outcome["reset"] = str(exc)
            finally:
                conn.close()
        except OSError as exc:  # noqa: BLE001
            outcome["error"] = str(exc)

    thread = threading.Thread(target=serve, daemon=True)
    thread.start()
    try:
        result = run_replay(
            binary,
            [
                "--rec", files[0],
                "--target", f"127.0.0.1:{listener.getsockname()[1]}",
                "--speed", "0",
                "--finish-timeout", "2s",
                "--log-level", "debug",
            ],
            timeout=20.0,
        )
    finally:
        thread.join(timeout=10.0)
        listener.close()

    check("error" not in outcome, f"graceful-close server failed: {outcome.get('error')}")
    check("reset" not in outcome, f"replay closed with TCP RST: {outcome.get('reset')}")
    check(outcome.get("eof") is True, f"replay did not send FIN/EOF: {outcome}")
    check(outcome.get("data") == payload, "replayed payload was not received in full")
    check(result.returncode == 0, f"graceful close replay failed: {result.stderr}")


def test_long_recorded_gaps(binary: str, workdir: str) -> None:
    """Replays synthetic chunks whose timestamps span seconds up to hours.

    No real time may pass for the recorded gaps unless pacing is requested,
    and a target that closes while replay waits out a gap must not lose data.
    """
    check(_crc32c(b"123456789") == 0xE3069283, "CRC32C helper does not match the capture format")

    gap_dir = os.path.join(workdir, "long-gaps")
    os.makedirs(gap_dir, exist_ok=True)
    session_uuid = bytes(range(16))
    base_ns = 1_700_000_000_000_000_000
    stream_id = 7
    open_record, data_record, close_record, trailer_record = 1, 2, 3, 5

    def ts(seconds: int) -> int:
        return base_ns + seconds * 1_000_000_000

    first = b"chunk-1-a" + b"chunk-1-b"
    rest = b"chunk-25" + b"chunk-26" + b"chunk-27"
    expected = first + rest

    t_chunk1 = 0
    t_chunk25 = 2 + 23 * 3600        # 23 h gap after chunk 1
    t_chunk26 = t_chunk25 + 2 * 3600 + 45
    t_chunk27 = t_chunk26 + 3600

    _write_gap_capture(
        os.path.join(gap_dir, "capture-000001.pcr"), session_uuid, base_ns,
        [
            (open_record, _stream_open_payload(stream_id, ts(t_chunk1), b"127.0.0.1:1", b"")),
            (data_record, _data_payload(stream_id, 0, ts(t_chunk1), b"chunk-1-a")),
            (data_record, _data_payload(stream_id, 0, ts(t_chunk1 + 2), b"chunk-1-b")),
            (trailer_record, _trailer_payload(3, len(first), ts(t_chunk1 + 2))),
        ],
    )
    _write_gap_capture(
        os.path.join(gap_dir, "capture-000025.pcr"), session_uuid, base_ns,
        [
            (data_record, _data_payload(stream_id, 0, ts(t_chunk25), b"chunk-25")),
            (trailer_record, _trailer_payload(1, 8, ts(t_chunk25))),
        ],
    )
    _write_gap_capture(
        os.path.join(gap_dir, "capture-000026.pcr"), session_uuid, base_ns,
        [
            (data_record, _data_payload(stream_id, 0, ts(t_chunk26), b"chunk-26")),
            (trailer_record, _trailer_payload(1, 8, ts(t_chunk26))),
        ],
    )
    _write_gap_capture(
        os.path.join(gap_dir, "capture-000027.pcr"), session_uuid, base_ns,
        [
            (data_record, _data_payload(stream_id, 0, ts(t_chunk27), b"chunk-27")),
            (close_record, _stream_close_payload(stream_id, ts(t_chunk27))),
            (trailer_record, _trailer_payload(2, 8, ts(t_chunk27))),
        ],
    )

    # At max speed the recorded timeline is irrelevant: all bytes arrive in
    # one connection, and the missing chunk numbers are reported.
    received, result, connections = replay_to_sink(
        binary, ["--dir", gap_dir], ["--speed", "0", "--direction", "in", "--log-level", "warn"]
    )
    check(result.returncode == 0, f"max-speed gap replay failed: {result.stderr}")
    check(connections == 1, f"expected one replay connection, got {connections}")
    check(received == expected, f"gap replay byte mismatch: got {len(received)}, expected {len(expected)}")
    check("capture chunks 2..24 are missing" in result.stderr,
          f"missing chunk warning absent: {result.stderr}")

    # With pacing enabled, --max-gap must keep the multi-hour waits short.
    sink = SinkServer()
    start = time.monotonic()
    try:
        result = run_replay(
            binary,
            [
                "--dir", gap_dir,
                "--target", f"127.0.0.1:{sink.port}",
                "--speed", "1",
                "--max-gap", "150ms",
                "--direction", "in",
                "--log-level", "warn",
            ],
            timeout=15.0,
        )
        time.sleep(0.1)
        received = sink.data()
    finally:
        sink.close()
    elapsed = time.monotonic() - start
    check(result.returncode == 0, f"paced gap replay failed: {result.stderr}")
    check(received == expected, f"paced gap replay byte mismatch: got {len(received)} bytes")
    check(elapsed < 5.0, f"hours-long gaps were not capped by --max-gap: {elapsed:.2f}s")

    # A target closing during the long pause must not abort the replay with
    # --reconnect: the next record simply opens a fresh connection.
    listener = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    listener.bind(("127.0.0.1", 0))
    listener.listen(2)
    listener.settimeout(20.0)
    connections_data: list[bytes] = []

    def serve() -> None:
        for index in range(2):
            conn, _ = listener.accept()
            conn.settimeout(10.0)
            data = bytearray()
            try:
                while True:
                    chunk = conn.recv(65536)
                    if not chunk:
                        break
                    data.extend(chunk)
                    if index == 0 and len(data) >= len(first):
                        break  # close while replay is waiting out the 23 h gap
            finally:
                connections_data.append(bytes(data))
                conn.close()

    thread = threading.Thread(target=serve, daemon=True)
    thread.start()
    try:
        result = run_replay(
            binary,
            [
                "--dir", gap_dir,
                "--target", f"127.0.0.1:{listener.getsockname()[1]}",
                "--speed", "1",
                "--max-gap", "150ms",
                "--reconnect",
                "--direction", "in",
                "--log-level", "warn",
            ],
            timeout=20.0,
        )
    finally:
        thread.join(timeout=5.0)
        listener.close()

    check(result.returncode == 0, f"replay after gap-time close failed: {result.stderr}")
    check(connections_data == [first, rest],
          f"unexpected connection payloads after idle close: {connections_data}")


def test_missing_chunk_warning(binary: str, workdir: str) -> None:
    """A hole in the chunk numbering must be reported as a recorded pause."""
    out_dir = os.path.join(workdir, "chunk-gap-source")
    record_capture(binary, out_dir, pick_port(), [(b"first", 0.2), (b"second", 0.0)],
                   chunk_interval="100ms")
    files = capture_files(out_dir)
    check(len(files) >= 2, f"expected multiple capture chunks, got {files}")

    gap_dir = os.path.join(workdir, "chunk-gap")
    os.makedirs(gap_dir, exist_ok=True)
    shutil.copyfile(files[0], os.path.join(gap_dir, "capture-000001.pcr"))
    shutil.copyfile(files[-1], os.path.join(gap_dir, "capture-000005.pcr"))

    _, result, _ = replay_to_sink(
        binary, ["--dir", gap_dir], ["--speed", "0", "--direction", "in", "--log-level", "warn"]
    )
    check(result.returncode == 0, f"replay with chunk gap failed: {result.stderr}")
    check("capture chunks 2..4 are missing" in result.stderr,
          f"missing chunk warning absent: {result.stderr}")


def build_typed_frame(type_id: int, payload: bytes) -> bytes:
    return struct.pack("<II", type_id, len(payload)) + payload


def test_init_message_on_replay(binary: str, proto: str, workdir: str) -> None:
    """An initial proto message can be injected when replaying a later chunk."""
    proto_dir = os.path.dirname(proto)
    version_proto = os.path.join(proto_dir, "VersionMessage.proto")
    version_json = os.path.join(proto_dir, "VersionMessage.json")
    check(os.path.exists(version_proto), f"missing {version_proto}")
    check(os.path.exists(version_json), f"missing {version_json}")

    def rec_typed(out_dir: str, messages: list[bytes]) -> None:
        os.makedirs(out_dir, exist_ok=True)
        port = pick_port()
        stderr_path = os.path.join(out_dir, "record-stderr.log")
        stderr_file = open(stderr_path, "wb")
        proc = subprocess.Popen(
            [binary, "record", "--listen", f"127.0.0.1:{port}", "--out", out_dir, "--flat",
             "--proto", version_proto, "--framing", "typed-length-le",
             "--type-map", "0=sea.protocol.VersionInformation",
             "--fsync-interval", "0", "--write-batch", "4KiB", "--log-level", "warn"],
            stdout=subprocess.DEVNULL, stderr=stderr_file)
        try:
            sock = wait_for_server(port, time.time() + 10.0)
            for msg in messages:
                sock.sendall(msg)
                time.sleep(0.05)
            sock.close()
        finally:
            _finish_recorder(proc, stderr_file, stderr_path)

    handshake = build_typed_frame(0, b"\x20\x02\x30\x02")  # major=2, patch=2
    payload = build_typed_frame(0, b"\x20\x09\x30\x09")    # major=9, patch=9

    hs_dir = os.path.join(workdir, "init-hs")
    pl_dir = os.path.join(workdir, "init-pl")
    rec_typed(hs_dir, [handshake])
    rec_typed(pl_dir, [payload])

    hs_files = capture_files(hs_dir)
    pl_files = capture_files(pl_dir)
    check(len(hs_files) == 1, f"expected one handshake capture: {hs_files}")
    check(len(pl_files) == 1, f"expected one payload capture: {pl_files}")

    ref_data, ref_result, _ = replay_to_sink(binary, ["--rec", hs_files[0]], ["--speed", "0", "--log-level", "warn"])
    check(ref_result.returncode == 0, f"reference replay failed: {ref_result.stderr}")
    check(ref_data == handshake, f"reference replay mismatch: {ref_data!r}")

    # Envelope JSON (example file): contains type, type_id, message.
    got_data, got_result, _ = replay_to_sink(
        binary,
        ["--rec", pl_files[0], "--proto", version_proto, "--init-content-file", version_json],
        ["--speed", "0", "--log-level", "warn"])
    check(got_result.returncode == 0, f"init replay failed: {got_result.stderr}")
    check(got_data == handshake + payload,
          f"init replay mismatch: expected {(handshake + payload)!r}, got {got_data!r}")

    # Body-only JSON + explicit type/type-id also works.
    got2, res2, _ = replay_to_sink(
        binary,
        ["--rec", pl_files[0], "--proto", version_proto,
         "--init-type", "sea.protocol.VersionInformation", "--init-type-id", "0",
         "--init-content", '{"major":2,"patch":2}'],
        ["--speed", "0", "--log-level", "warn"])
    check(res2.returncode == 0, f"init replay (body-only) failed: {res2.stderr}")
    check(got2 == handshake + payload,
          f"init replay (body-only) mismatch: expected {(handshake + payload)!r}, got {got2!r}")


def main() -> int:
    binary = os.path.abspath(sys.argv[1])
    proto = os.path.abspath(sys.argv[2])
    workdir = tempfile.mkdtemp(prefix="prp-replay-")

    try:
        test_single_file(binary, workdir)
        test_multi_chunk(binary, workdir)
        test_multi_chunk_pacing(binary, workdir)
        test_multi_stream(binary, workdir)
        test_pacing(binary, workdir)
        test_unreachable_target(binary, workdir)
        test_damaged_tail(binary, workdir)
        test_direction_out(binary, workdir)
        test_server_close_during_pause(binary, workdir)
        test_idle_close_reconnects_lazily(binary, workdir)
        test_target_responses_drained(binary, workdir)
        test_graceful_stream_close(binary, workdir)
        test_missing_chunk_warning(binary, workdir)
        test_long_recorded_gaps(binary, workdir)
        if not os.environ.get("PRP_SKIP_PROTO_TESTS"):
            test_proto_validation(binary, proto, workdir)
            test_init_message_on_replay(binary, proto, workdir)
        print("replay integration test passed")
        return 0
    finally:
        if os.environ.get("PRP_KEEP_TEST_ARTIFACTS"):
            print(f"artifacts kept in {workdir}")
        else:
            shutil.rmtree(workdir, ignore_errors=True)


if __name__ == "__main__":
    try:
        sys.exit(main())
    except AssertionError as exc:
        print(f"FAILED: {exc}", file=sys.stderr)
        sys.exit(1)
