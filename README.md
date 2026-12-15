# dist-wal-log

Append-only write-ahead log with CRC32-framed records, size-based segment rotation, and crash recovery that truncates corrupt tails. Written in Python for distributed systems, queues, and resilience, it runs locally and its test suite is fully testable offline.

## Problem

Durable systems replay a WAL after crashes. Framing each record with length+CRC32 lets recovery keep the valid prefix and drop a torn/corrupt tail instead of failing outright.

## Quickstart

1. Install:

```bash
python -m venv .venv && source .venv/bin/activate
pip install -e ".[dev]"
```

2. Append records:

```bash
dist-wal-log append --dir waldata '{"op":"set","k":"x"}'
```

3. Replay valid records:

```bash
dist-wal-log read --dir waldata --json
```

## Architecture

Records encode as `>II length,crc32` + JSON payload. Segments `wal-NNNNNN.log` rotate at `max_segment_bytes`. `read_all` stops each segment at its first corrupt record; `recover` truncates there and reports dropped bytes.

## Usage

```python
from dist_wal_log import WriteAheadLog

wal = WriteAheadLog("waldata")
wal.append({"op": "set", "k": "x"})
print(wal.read_all()["records"])
```

CLI commands: `append --dir DIR [--sync] RECORD`, `read --dir DIR [--json]`, and `recover --dir DIR [--json]`.

## License

Apache-2.0. See [LICENSE](LICENSE).
