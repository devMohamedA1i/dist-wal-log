from dist_wal_log import WriteAheadLog, decode_stream, encode_record
from dist_wal_log.cli import main


def test_roundtrip_and_rotation(tmp_path):
    wal = WriteAheadLog(tmp_path, max_segment_bytes=60)
    for i in range(6):
        wal.append({"n": i})
    assert wal.stats()["segments"] >= 2
    result = wal.read_all()
    assert [r["n"] for r in result["records"]] == list(range(6))
    assert result["corrupt"] == []


def test_corruption_recovery(tmp_path):
    wal = WriteAheadLog(tmp_path)
    wal.append({"ok": 1})
    wal.append({"ok": 2})
    segment = wal._segments()[-1]
    with segment.open("ab") as handle:
        handle.write(b"GARBAGE!")
    replayed = wal.read_all()
    assert len(replayed["records"]) == 2
    assert replayed["corrupt"]
    report = wal.recover()
    assert len(report["recovered"]) == 2
    assert wal.read_all()["corrupt"] == []


def test_framing():
    raw = encode_record({"a": 1}) + encode_record({"b": 2})
    decoded = decode_stream(raw)
    assert decoded["records"] == [{"a": 1}, {"b": 2}]
    assert decoded["corrupt_at"] is None


def test_cli(tmp_path, capsys):
    assert main(["append", "--dir", str(tmp_path), '{"x": 1}']) == 0
    assert main(["read", "--dir", str(tmp_path), "--json"]) == 0
    assert '"x": 1' in capsys.readouterr().out
