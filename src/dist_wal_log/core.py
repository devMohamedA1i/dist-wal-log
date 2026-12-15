"""Append-only write-ahead log with CRC32 framing and segment rotation."""

from __future__ import annotations

import json
import os
import struct
import zlib
from pathlib import Path

HEADER = struct.Struct(">II")  # payload length, crc32(payload)


def encode_record(payload_obj):
    payload = json.dumps(payload_obj, sort_keys=True).encode()
    return HEADER.pack(len(payload), zlib.crc32(payload)) + payload


def decode_stream(data):
    records = []
    offset = 0
    corrupt_at = None
    while offset + HEADER.size <= len(data):
        length, crc = HEADER.unpack_from(data, offset)
        end = offset + HEADER.size + length
        if end > len(data):
            corrupt_at = offset
            break
        payload = data[offset + HEADER.size : end]
        if zlib.crc32(payload) != crc:
            corrupt_at = offset
            break
        records.append(json.loads(payload.decode()))
        offset = end
    if corrupt_at is None and offset != len(data):
        corrupt_at = offset
    return {
        "records": records,
        "valid_bytes": offset if corrupt_at is None else corrupt_at,
        "corrupt_at": corrupt_at,
    }


class WriteAheadLog:
    def __init__(self, directory, max_segment_bytes=1_000_000, sync=False):
        self.dir = Path(directory)
        self.dir.mkdir(parents=True, exist_ok=True)
        self.max_segment_bytes = int(max_segment_bytes)
        self.sync = bool(sync)
        self._segment = self._segments()[-1] if self._segments() else self._new_segment(1)

    def _segments(self):
        return sorted(self.dir.glob("wal-*.log"))

    def _new_segment(self, number):
        path = self.dir / f"wal-{number:06d}.log"
        path.touch(exist_ok=True)
        return path

    def _next_number(self):
        segs = self._segments()
        if not segs:
            return 1
        return int(segs[-1].stem.split("-")[1]) + 1

    def append(self, record):
        data = encode_record(record)
        size = self._segment.stat().st_size if self._segment.exists() else 0
        if size and size + len(data) > self.max_segment_bytes:
            self._segment = self._new_segment(self._next_number())
            size = 0
        offset = size
        with self._segment.open("ab") as handle:
            handle.write(data)
            if self.sync:
                handle.flush()
                os.fsync(handle.fileno())
        return {"segment": self._segment.name, "offset": offset, "bytes": len(data)}

    def read_all(self):
        records = []
        corrupt = []
        for segment in self._segments():
            decoded = decode_stream(segment.read_bytes())
            records.extend(decoded["records"])
            if decoded["corrupt_at"] is not None:
                corrupt.append(
                    {
                        "segment": segment.name,
                        "corrupt_at": decoded["corrupt_at"],
                        "valid_bytes": decoded["valid_bytes"],
                    }
                )
        return {
            "records": records,
            "corrupt": corrupt,
            "segments": [s.name for s in self._segments()],
        }

    def recover(self):
        """Truncate corrupt tails per segment; return recovery report."""
        report = []
        for segment in self._segments():
            data = segment.read_bytes()
            decoded = decode_stream(data)
            if decoded["corrupt_at"] is not None:
                with segment.open("r+b") as handle:
                    handle.truncate(decoded["valid_bytes"])
                report.append(
                    {
                        "segment": segment.name,
                        "truncated_at": decoded["valid_bytes"],
                        "dropped_bytes": len(data) - decoded["valid_bytes"],
                    }
                )
        return {"recovered": self.read_all()["records"], "truncations": report}

    def stats(self):
        segs = self._segments()
        return {
            "segments": len(segs),
            "bytes": sum(s.stat().st_size for s in segs),
            "records": len(self.read_all()["records"]),
        }
