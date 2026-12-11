"""observation_ledger — a local observation ledger for 24 independent channels.

The ledger records, for every sampling tick and every channel (0..23), either
a signed integer value or a revocation (``None``).  A single :meth:`Ledger.apply`
call is one atomic batch: rows are applied in input order and, when the same
``(tick, channel)`` occurs more than once inside the batch, the last row wins.

``summary(start, stop, channels)`` returns ``(count, sums)`` where ``count`` is
the number of ticks in the half-open interval ``[start, stop)`` at which every
requested channel has a live (non-revoked) value, and ``sums[i]`` is the sum of
the values of the ``i``-th requested channel over exactly those common ticks.

Storage layout (a directory passed to :func:`open_store`)::

    ledger.lock      flock coordination file
    ledger.meta      format marker
    commits.log      fixed-size commit records: sequence watermark plus the
                     committed length of every per-channel file (the atomic
                     batch publication barrier and recovery table)
    ch-00.log ... ch-23.log
                     append-only channel frame streams; one frame per batch
                     that touched the channel

A batch becomes visible atomically when its fixed-size commit record is appended.
Readers snapshot the latest complete commit sequence and ignore any later
frames.  A process that acquires the writer lock after a hard kill truncates
orphaned (uncommitted) tails using the length table of the last commit record,
so an unconfirmed batch can never appear partially.

The module uses only the Python standard library and POSIX ``fcntl`` (Linux).
"""

from __future__ import annotations

import errno
import fcntl
import os
import struct
import threading
import zlib

__all__ = ["open_store", "Ledger", "CHANNEL_COUNT", "FORMAT_VERSION"]

CHANNEL_COUNT = 24
FORMAT_VERSION = 1

# Commit record layout (little-endian, no alignment padding):
#   u32 magic | u64 seq | 24 * u32 channel_file_length | u32 crc32
_COMMIT_MAGIC = 0x4C424F31  # "O B L 1" in little-endian byte order
_COMMIT_STRUCT = struct.Struct("<IQ24II")
COMMIT_RECORD_SIZE = _COMMIT_STRUCT.size  # 112 bytes
_COMMIT_CRC_LEN = COMMIT_RECORD_SIZE - 4

# Channel block frame on disk:
#   u32 frame_len            length of the following (payload + crc) bytes
#   payload:
#       u64 seq
#       u32 record_count
#       record*: uvarint(tick) | u8 flags | [zigzag-uvarint(value)]
#   u32 crc32(payload)
_FRAME_LEN_STRUCT = struct.Struct("<I")
_SEQ_STRUCT = struct.Struct("<Q")
_COUNT_STRUCT = struct.Struct("<I")
_CRC_STRUCT = struct.Struct("<I")

_FLAG_REVOKED = 0x01

_META_NAME = "ledger.meta"
_LOCK_NAME = "ledger.lock"
_COMMITS_NAME = "commits.log"


# ---------------------------------------------------------------------------
# Low-level integer / frame encoding
# ---------------------------------------------------------------------------


def encode_uvarint(value: int) -> bytes:
    """Encode a non-negative integer as unsigned LEB128."""
    if value < 0:
        raise ValueError("uvarint requires a non-negative integer")
    out = bytearray()
    while True:
        byte = value & 0x7F
        value >>= 7
        if value:
            out.append(byte | 0x80)
        else:
            out.append(byte)
            return bytes(out)


def decode_uvarint(buf: bytes, pos: int) -> tuple[int, int]:
    """Decode an unsigned LEB128 at ``pos``; return ``(value, new_pos)``."""
    result = 0
    shift = 0
    while True:
        if pos >= len(buf):
            raise ValueError("truncated uvarint")
        byte = buf[pos]
        pos += 1
        result |= (byte & 0x7F) << shift
        if not (byte & 0x80):
            return result, pos
        shift += 7
        if shift > 70 * 2:  # generous bound for arbitrary Python ints
            raise ValueError("uvarint too long")


def encode_zigzag(value: int) -> bytes:
    if value >= 0:
        zig = value << 1
    else:
        zig = ((-value) << 1) - 1
    return encode_uvarint(zig)


def decode_zigzag(buf: bytes, pos: int) -> tuple[int, int]:
    zig, pos = decode_uvarint(buf, pos)
    value = (zig >> 1) ^ -(zig & 1)
    return value, pos


def _encode_channel_frame(seq: int, records: list[tuple[int, int | None]]) -> bytes:
    """Build one channel block frame.

    ``records`` is a list of ``(tick, value_or_None)`` already collapsed to the
    last in-batch correction and sorted by tick.
    """
    payload = bytearray()
    payload += _SEQ_STRUCT.pack(seq)
    payload += _COUNT_STRUCT.pack(len(records))
    for tick, value in records:
        payload += encode_uvarint(tick)
        if value is None:
            payload.append(_FLAG_REVOKED)
        else:
            payload.append(0)
            payload += encode_zigzag(value)
    crc = zlib.crc32(bytes(payload)) & 0xFFFFFFFF
    body = bytes(payload) + _CRC_STRUCT.pack(crc)
    return _FRAME_LEN_STRUCT.pack(len(body)) + body


def _encode_commit_record(seq: int, lengths: list[int]) -> bytes:
    if len(lengths) != CHANNEL_COUNT:
        raise ValueError("length table must have 24 entries")
    record = _COMMIT_STRUCT.pack(_COMMIT_MAGIC, seq, *lengths, 0)
    crc = zlib.crc32(record[:_COMMIT_CRC_LEN]) & 0xFFFFFFFF
    return record[:_COMMIT_CRC_LEN] + _CRC_STRUCT.pack(crc)


def _parse_commit_record(buf: bytes) -> tuple[int, list[int]] | None:
    if len(buf) != COMMIT_RECORD_SIZE:
        return None
    magic, seq, *rest = _COMMIT_STRUCT.unpack(buf)
    crc_stored = rest[-1]
    lengths = list(rest[:-1])
    if magic != _COMMIT_MAGIC:
        return None
    crc_calc = zlib.crc32(buf[:_COMMIT_CRC_LEN]) & 0xFFFFFFFF
    if crc_calc != crc_stored:
        return None
    return seq, lengths


def _write_all(fd: int, data: bytes) -> None:
    view = memoryview(data)
    while view:
        written = os.write(fd, view)
        if written <= 0:
            raise OSError("short write to ledger file")
        view = view[written:]


# ---------------------------------------------------------------------------
# Parameter validation
# ---------------------------------------------------------------------------


def _check_tick(tick: object) -> int:
    if not isinstance(tick, int):
        raise ValueError("tick must be a non-negative integer")
    if tick < 0:
        raise ValueError("tick must be non-negative")
    return tick


def _check_channel(channel: object) -> int:
    if not isinstance(channel, int):
        raise ValueError("channel must be an integer in 0..23")
    if channel < 0 or channel >= CHANNEL_COUNT:
        raise ValueError("channel must be in 0..23")
    return channel


def _check_value(value: object) -> int | None:
    if value is None:
        return None
    if not isinstance(value, int):
        raise ValueError("value must be a signed integer or None (revocation)")
    return value


def _normalize_rows(rows: object) -> list[tuple[int, int, int | None]]:
    if isinstance(rows, (str, bytes)):
        raise ValueError("rows must be an iterable of (tick, channel, value) triples")
    try:
        raw_rows = list(rows)  # type: ignore[arg-type]
    except TypeError as exc:
        raise ValueError("rows must be an iterable of (tick, channel, value) triples") from exc

    normalized: list[tuple[int, int, int | None]] = []
    for index, row in enumerate(raw_rows):
        try:
            tick, channel, value = row  # type: ignore[misc]
        except (TypeError, ValueError) as exc:
            raise ValueError(
                f"row #{index} must be a (tick, channel, value) triple"
            ) from exc
        tick = _check_tick(tick)
        channel = _check_channel(channel)
        value = _check_value(value)
        normalized.append((tick, channel, value))
    return normalized


def _validate_bounds(start: object, stop: object) -> tuple[int, int]:
    if not isinstance(start, int) or not isinstance(stop, int):
        raise ValueError("start and stop must be integers")
    if start < 0 or stop < 0:
        raise ValueError("start and stop must be non-negative")
    if start > stop:
        raise ValueError("start must be <= stop for a half-open interval")
    return start, stop


def _validate_channels(channels: object) -> list[int]:
    if isinstance(channels, (str, bytes)):
        raise ValueError("channels must be a sequence of integers in 0..23")
    try:
        raw = list(channels)  # type: ignore[arg-type]
    except TypeError as exc:
        raise ValueError("channels must be a sequence of integers in 0..23") from exc

    result: list[int] = []
    seen: set[int] = set()
    for channel in raw:
        channel = _check_channel(channel)
        if channel in seen:
            raise ValueError(f"duplicate channel in summary request: {channel}")
        seen.add(channel)
        result.append(channel)
    return result


# ---------------------------------------------------------------------------
# Store
# ---------------------------------------------------------------------------


class Ledger:
    """A local observation ledger handle returned by :func:`open_store`."""

    def __init__(self, path: str) -> None:
        self.path = path
        self._closed = False
        self._apply_lock = threading.Lock()

        # Bytes actually read from files inside the store directory through
        # this handle's I/O layer (used by the local acceptance entry point).
        self.bytes_read = 0

        self._lock_fd: int | None = None
        self._writer = False
        self._commit_fd: int | None = None
        self._channel_fds: list[int] | None = None
        self._seq = 0
        self._lengths: list[int] = [0] * CHANNEL_COUNT
        # channel -> (snapshot_seq, full effective tick->value map).  Entries
        # are immutable for a given committed sequence; the cold query process
        # makes at most one pass and never benefits from (or depends on) this.
        self._map_cache: dict[int, tuple[int, dict[int, int | None]]] = {}

        os.makedirs(path, exist_ok=True)

        lock_path = os.path.join(path, _LOCK_NAME)
        self._lock_fd = os.open(lock_path, os.O_RDWR | os.O_CREAT, 0o644)
        try:
            fcntl.flock(self._lock_fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError as exc:
            if exc.errno not in (errno.EAGAIN, errno.EACCES, errno.EWOULDBLOCK):
                os.close(self._lock_fd)
                self._lock_fd = None
                raise
            # Another process owns the writer lock: this handle is read-only.
            self._writer = False
            return

        self._writer = True
        self._initialize_writer()

    # -- initialization / recovery -----------------------------------------

    def _store_path(self, name: str) -> str:
        return os.path.join(self.path, name)

    def _read_counted(self, fd: int, size: int | None = None) -> bytes:
        if size is not None:
            buf = os.read(fd, size)
            self.bytes_read += len(buf)
            return buf
        chunks: list[bytes] = []
        while True:
            chunk = os.read(fd, 1 << 20)
            if not chunk:
                break
            self.bytes_read += len(chunk)
            chunks.append(chunk)
        return b"".join(chunks)

    def _read_file(self, name: str) -> bytes:
        fd = os.open(self._store_path(name), os.O_RDONLY)
        try:
            return self._read_counted(fd)
        finally:
            os.close(fd)

    def _parse_watermark_at(self, fd: int) -> tuple[int, tuple[int, list[int]] | None]:
        """Return ``(committed_length, record)`` for the newest complete commit.

        ``committed_length`` is the byte offset just past the winning record,
        i.e. the length commits.log should be truncated to during recovery.
        """
        size = os.fstat(fd).st_size
        if size < COMMIT_RECORD_SIZE:
            return 0, None
        aligned = (size // COMMIT_RECORD_SIZE) * COMMIT_RECORD_SIZE
        first_off = aligned - COMMIT_RECORD_SIZE
        for back in range(0, 8):
            off = first_off - back * COMMIT_RECORD_SIZE
            if off < 0:
                break
            buf = os.pread(fd, COMMIT_RECORD_SIZE, off)
            self.bytes_read += len(buf)
            if len(buf) == COMMIT_RECORD_SIZE:
                record = _parse_commit_record(buf)
                if record is not None:
                    return off + COMMIT_RECORD_SIZE, record
        return 0, None

    def _initialize_writer(self) -> None:
        # Format marker (created once).
        meta_path = self._store_path(_META_NAME)
        if not os.path.exists(meta_path):
            meta = (
                f"observation-ledger\nformat={FORMAT_VERSION}\n"
                f"channels={CHANNEL_COUNT}\n"
            ).encode("utf-8")
            meta_fd = os.open(meta_path, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o644)
            try:
                _write_all(meta_fd, meta)
            finally:
                os.close(meta_fd)
        else:
            try:
                marker = self._read_file(_META_NAME)
            except OSError:
                marker = b""
            if marker and not marker.startswith(b"observation-ledger"):
                raise RuntimeError(
                    f"path {self.path!r} is not an observation_ledger store"
                )

        self._commit_fd = os.open(
            self._store_path(_COMMITS_NAME), os.O_RDWR | os.O_CREAT | os.O_APPEND, 0o644
        )
        self._channel_fds = [
            os.open(
                self._store_path(f"ch-{channel:02d}.log"),
                os.O_RDWR | os.O_CREAT | os.O_APPEND,
                0o644,
            )
            for channel in range(CHANNEL_COUNT)
        ]

        # Recover from a process killed mid-batch: roll every file back to the
        # length table of the last complete commit record.
        good_len, watermark = self._parse_watermark_at(self._commit_fd)
        if watermark is None:
            self._seq = 0
            self._lengths = [0] * CHANNEL_COUNT
            if os.fstat(self._commit_fd).st_size != 0:
                os.ftruncate(self._commit_fd, 0)
        else:
            seq, lengths = watermark
            self._seq = seq
            self._lengths = list(lengths)
            if os.fstat(self._commit_fd).st_size > good_len:
                os.ftruncate(self._commit_fd, good_len)

        for channel, fd in enumerate(self._channel_fds):
            committed_len = self._lengths[channel]
            actual = os.fstat(fd).st_size
            if actual > committed_len:
                os.ftruncate(fd, committed_len)

    # -- public API ---------------------------------------------------------

    @property
    def is_writer(self) -> bool:
        """Whether this handle owns the writer lock (and may call apply)."""
        return self._writer and not self._closed

    def apply(self, rows: object) -> None:
        """Commit one atomic batch of ``(tick, channel, value)`` rows.

        ``value`` is a signed integer or ``None`` for a revocation.  Rows are
        consumed in input order; repeated corrections of the same
        ``(tick, channel)`` inside the batch resolve to the last row.  Returns
        ``None`` on success.  Invalid arguments raise ``ValueError`` and leave
        the store untouched.
        """
        if self._closed:
            raise RuntimeError("observation ledger handle is closed")
        if not self._writer or self._commit_fd is None or self._channel_fds is None:
            raise RuntimeError(
                "this handle is read-only: another process holds the writer lock"
            )

        batch = _normalize_rows(rows)  # validate everything before any mutation
        if not batch:
            return None

        with self._apply_lock:
            # Collapse same-key repeats within this batch, last write wins.
            collapsed: dict[tuple[int, int], int | None] = {}
            for tick, channel, value in batch:
                collapsed[(tick, channel)] = value

            by_channel: dict[int, list[tuple[int, int | None]]] = {
                channel: [] for channel in range(CHANNEL_COUNT)
            }
            for (tick, channel), value in collapsed.items():
                by_channel[channel].append((tick, value))

            seq = self._seq + 1
            new_lengths = list(self._lengths)

            # Data blocks first ...
            for channel in range(CHANNEL_COUNT):
                records = by_channel[channel]
                if not records:
                    continue
                records.sort(key=lambda item: item[0])
                frame = _encode_channel_frame(seq, records)
                fd = self._channel_fds[channel]
                _write_all(fd, frame)
                new_lengths[channel] = os.fstat(fd).st_size

            # ... then the atomic commit barrier (fixed-size record).
            _write_all(self._commit_fd, _encode_commit_record(seq, new_lengths))

            self._seq = seq
            self._lengths = new_lengths

        return None

    def _read_snapshot_seq(self) -> int:
        try:
            fd = os.open(self._store_path(_COMMITS_NAME), os.O_RDONLY)
        except FileNotFoundError:
            return 0
        try:
            _good_len, watermark = self._parse_watermark_at(fd)
        finally:
            os.close(fd)
        if watermark is None:
            return 0
        return watermark[0]

    def _channel_full_map(
        self, channel: int, snapshot_seq: int
    ) -> dict[int, int | None]:
        """Return the full effective ``tick -> value`` map at ``snapshot_seq``.

        ``None`` values are tombstones (revocations).  Only frames belonging to
        commits at or below ``snapshot_seq`` are replayed, so every channel is
        evaluated at the same committed version.  Results are cached per
        ``(channel, seq)``; a new watermark simply replaces the entry.
        """
        cached = self._map_cache.get(channel)
        if cached is not None and cached[0] == snapshot_seq:
            return cached[1]

        name = f"ch-{channel:02d}.log"
        try:
            data = self._read_file(name)
        except FileNotFoundError:
            result: dict[int, int | None] = {}
            self._map_cache[channel] = (snapshot_seq, result)
            return result

        result = {}
        offset = 0
        total = len(data)

        while offset + _FRAME_LEN_STRUCT.size <= total:
            (frame_len,) = _FRAME_LEN_STRUCT.unpack_from(data, offset)
            body_start = offset + _FRAME_LEN_STRUCT.size
            body_end = body_start + frame_len
            # A length below the CRC size, or a frame running past EOF, means
            # a writer is appending a frame / a killed writer left a tail.
            if frame_len < _CRC_STRUCT.size or body_end > total:
                break

            body = data[body_start:body_end]
            payload = body[:-_CRC_STRUCT.size]
            (crc_stored,) = _CRC_STRUCT.unpack(body[-_CRC_STRUCT.size:])
            if (zlib.crc32(payload) & 0xFFFFFFFF) != crc_stored:
                break

            (seq,) = _SEQ_STRUCT.unpack_from(payload, 0)
            if seq > snapshot_seq:
                # Per-channel block sequences are monotonic; everything after
                # this belongs to a newer (possibly in-flight) commit.
                break

            (record_count,) = _COUNT_STRUCT.unpack_from(payload, _SEQ_STRUCT.size)
            pos = _SEQ_STRUCT.size + _COUNT_STRUCT.size
            for _ in range(record_count):
                tick, pos = decode_uvarint(payload, pos)
                flags = payload[pos]
                pos += 1
                if flags & _FLAG_REVOKED:
                    value: int | None = None
                else:
                    value, pos = decode_zigzag(payload, pos)
                result[tick] = value

            offset = body_end

        self._map_cache[channel] = (snapshot_seq, result)
        return result

    def summary(
        self, start: object, stop: object, channels: object
    ) -> tuple[int, list[int]]:
        """Return ``(count, sums)`` for the half-open interval ``[start, stop)``.

        ``channels`` is an ordered sequence of distinct channel ids (0..23);
        ``sums`` follows that order.  Ticks missing any requested channel are
        excluded from both the count and every sum.
        """
        if self._closed:
            raise RuntimeError("observation ledger handle is closed")

        start, stop = _validate_bounds(start, stop)
        channel_list = _validate_channels(channels)

        if not channel_list:
            return 0, []

        snapshot_seq = self._read_snapshot_seq()

        # Resolve channels in input order and intersect lazily: once the common
        # tick set is empty the answer is fixed, so later channels need no I/O.
        full_maps: list[dict[int, int | None]] = []
        common: set[int] | None = None
        for channel in channel_list:
            channel_map = self._channel_full_map(channel, snapshot_seq)
            full_maps.append(channel_map)
            present = {
                tick
                for tick, value in channel_map.items()
                if start <= tick < stop and value is not None
            }
            if common is None:
                common = present
            else:
                common = common & present
                if not common:
                    return 0, [0] * len(channel_list)

        assert common is not None
        if not common:  # pragma: no cover - the loop above handles this
            return 0, [0] * len(channel_list)

        sums = [
            sum(channel_map[tick] for tick in common)  # type: ignore[arg-type]
            for channel_map in full_maps
        ]
        return len(common), sums

    def close(self) -> None:
        """Release all file descriptors and the writer lock. Idempotent."""
        if self._closed:
            return
        self._closed = True

        if self._channel_fds is not None:
            for fd in self._channel_fds:
                try:
                    os.close(fd)
                except OSError:
                    pass
            self._channel_fds = None

        if self._commit_fd is not None:
            try:
                os.close(self._commit_fd)
            except OSError:
                pass
            self._commit_fd = None

        if self._lock_fd is not None:
            try:
                fcntl.flock(self._lock_fd, fcntl.LOCK_UN)
            except OSError:
                pass
            try:
                os.close(self._lock_fd)
            except OSError:
                pass
            self._lock_fd = None

    def __enter__(self) -> "Ledger":
        return self

    def __exit__(self, exc_type, exc, tb) -> None:
        self.close()


def open_store(path: str | os.PathLike[str]) -> Ledger:
    """Open (or create) the observation ledger stored in directory ``path``.

    The first process to open the directory acquires the writer lock and runs
    crash recovery; concurrent opens while a writer is alive return read-only
    handles that observe committed snapshots.
    """
    if isinstance(path, bytes):
        path = os.fsdecode(path)
    elif not isinstance(path, str):
        path = os.fspath(path)
        if isinstance(path, bytes):  # pragma: no cover - defensive
            path = os.fsdecode(path)
    return Ledger(path)
