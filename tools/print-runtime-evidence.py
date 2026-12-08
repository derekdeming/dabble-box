#!/usr/bin/env python3
"""Print only bounded logs from the workflow's synthetic validation guests.

Job logs do not consume GitHub artifact-storage allowance. Never point this at
production workload diagnostics in a public workflow.
"""
from pathlib import Path
import sys

root = Path(sys.argv[1])
if root.is_dir():
    files = [root / name for name in ["report.json", "burst.json", "node-burst.json", "host.log", "control.log"]]
    files += sorted((root / "private-console-tails").glob("*.log"))[:8]
    for path in files:
        if path.is_file():
            with path.open("rb") as source:
                source.seek(max(0, path.stat().st_size - 65536))
                data = source.read(65536)
            print(f"--- {path.name} ---")
            # Escape control characters so console output cannot inject workflow commands.
            text = data.decode("utf-8", errors="replace")
            for line in text.splitlines():
                print("| " + "".join(char if char.isprintable() or char == "\t" else "?" for char in line))
else:
    print("No runtime report: execution did not reach the microVM experiment.")
