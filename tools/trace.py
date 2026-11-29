#!/usr/bin/env python3
"""Print the events in tango-ucx trace files, from every process, in time order.

tango-ucx writes them when TANGO_UCX_TRACE_DIR is set, unless it was built with
-DTANGO_UCX_TRACE=OFF.
"""

from __future__ import annotations

import argparse
import json
import mmap
import re
import struct
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
MAGIC = 0x3143525458435554
VERSION = 1
HEADER = struct.Struct("<QIIQQQ24s")
RECORD = struct.Struct("<QQQQQII")


def event_names() -> dict[int, str]:
    text = (ROOT / "src/transport/trace.h").read_text(encoding="utf-8")
    body = text[text.index("enum class Event") :]
    body = body[: body.index("};")]
    return {int(v): name for name, v in re.findall(r"(\w+) = (\d+),", body)}


def read(path: Path) -> tuple[dict, list[dict]]:
    with path.open("rb") as f, mmap.mmap(f.fileno(), 0, access=mmap.ACCESS_READ) as m:
        magic, version, record_bytes, capacity, pid, head, process = HEADER.unpack_from(m, 0)
        if magic != MAGIC or version != VERSION or record_bytes != RECORD.size:
            raise ValueError(f"{path} is not a version {VERSION} tango-ucx trace")
        info = {"pid": pid, "process": process.split(b"\0")[0].decode(errors="replace"),
                "written": head, "lost": max(0, head - capacity)}
        records = []
        for at in range(max(0, head - capacity), head):
            offset = HEADER.size + (at % capacity) * RECORD.size
            stamp, ns, key, a, b, event, c = RECORD.unpack_from(m, offset)
            if stamp == at + 1 and RECORD.unpack_from(m, offset)[0] == stamp:
                records.append({"ns": ns, "pid": pid, "event": event, "key": key,
                                "a": a, "b": b, "c": c})
    return info, records


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("dir", type=Path, help="the TANGO_UCX_TRACE_DIR the processes wrote to")
    parser.add_argument("--json", action="store_true", help="one JSON object per line")
    args = parser.parse_args()
    names = event_names()
    records = []
    for path in sorted(args.dir.glob("tango-ucx-*.trace")):
        info, found = read(path)
        print(f"# {path.name}: {info['process']} pid {info['pid']}, {info['written']} events, "
              f"{info['lost']} overwritten", file=sys.stderr)
        records += found
    records.sort(key=lambda r: r["ns"])
    start = records[0]["ns"] if records else 0
    for r in records:
        r["event"] = names.get(r["event"], str(r["event"]))
        if args.json:
            print(json.dumps(r))
        else:
            print(f"{(r['ns'] - start) / 1e6:12.3f} ms  {r['pid']:>7}  {r['event']:<15}"
                  f"  {r['key']:#018x}  a={r['a']} b={r['b']} c={r['c']}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
