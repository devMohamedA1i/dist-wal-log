"""CLI for dist-wal-log."""

from __future__ import annotations

import argparse
import json
import sys

from . import __version__
from .core import WriteAheadLog


def build_parser():
    p = argparse.ArgumentParser(
        prog="dist-wal-log", description="Append to and replay a segmented WAL."
    )
    sub = p.add_subparsers(dest="command", required=True)
    app = sub.add_parser("append", help="append a JSON record")
    app.add_argument("--dir", required=True)
    app.add_argument("record", help="JSON object to append")
    app.add_argument("--sync", action="store_true")
    read = sub.add_parser("read", help="replay all valid records")
    read.add_argument("--dir", required=True)
    read.add_argument("--json", action="store_true")
    recover = sub.add_parser("recover", help="truncate corrupt tails, then replay")
    recover.add_argument("--dir", required=True)
    recover.add_argument("--json", action="store_true")
    p.add_argument("--version", action="version", version=f"%(prog)s {__version__}")
    return p


def main(argv=None):
    args = build_parser().parse_args(argv)
    try:
        if args.command == "append":
            wal = WriteAheadLog(args.dir, sync=args.sync)
            result = wal.append(json.loads(args.record))
            print(json.dumps(result))
            return 0
        wal = WriteAheadLog(args.dir)
        if args.command == "recover":
            report = wal.recover()
            print(
                json.dumps(report, indent=2)
                if args.json
                else f"recovered={len(report['recovered'])} truncations={report['truncations']}"
            )
            return 0
        result = wal.read_all()
        if args.json:
            print(json.dumps(result, indent=2))
        else:
            for record in result["records"]:
                print(json.dumps(record, sort_keys=True))
            if result["corrupt"]:
                print(f"# corrupt segments: {result['corrupt']}", file=sys.stderr)
        return 0
    except Exception as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
