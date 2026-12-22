#!/usr/bin/env python3
"""Fail unless every library source has exact 100% line, function and region coverage."""
import json
from pathlib import Path
import subprocess
import sys

root = Path(__file__).resolve().parent.parent
report = subprocess.check_output(
    ["swift", "test", "--show-codecov-path"], cwd=root, text=True
).strip()
data = json.loads(Path(report).read_text())
expected = {str(path.resolve()) for path in (root / "Sources").rglob("*.swift")}
seen = set()
failures = []
for dataset in data["data"]:
    for file in dataset["files"]:
        path = str(Path(file["filename"]).resolve())
        if path not in expected:
            continue
        seen.add(path)
        rel = Path(path).relative_to(root)
        measurements = []
        incomplete = False
        for metric in ("lines", "functions", "regions"):
            value = file["summary"][metric]
            covered, total = value["covered"], value["count"]
            measurements.append(f"{metric}: {covered}/{total} ({100 * covered / max(total, 1):.2f}%)")
            if total == 0 or covered != total:
                incomplete = True
                failures.append(f"{Path(path).name}: incomplete {metric}")
        print(f"{rel} — {', '.join(measurements)}")
        if incomplete:
            uncovered_lines = sorted({
                seg[0] for seg in file.get("segments", [])
                if len(seg) >= 4 and seg[3] and seg[2] == 0
            })
            if uncovered_lines:
                print(f"  uncovered segment lines: {uncovered_lines}")
            for fn in dataset.get("functions", []):
                filenames = [str(Path(f).resolve()) for f in fn.get("filenames", [])]
                if path in filenames and fn.get("count", 0) == 0:
                    regions = fn.get("regions", [])
                    first_line = regions[0][0] if regions else "?"
                    print(f"  uncovered function (line {first_line}): {fn.get('name', '<unknown>')}")
            for fn in dataset.get("functions", []):
                filenames = [str(Path(f).resolve()) for f in fn.get("filenames", [])]
                if path not in filenames:
                    continue
                for region in fn.get("regions", []):
                    if len(region) >= 5 and region[4] == 0:
                        print(f"  uncovered region: L{region[0]}:{region[1]}-L{region[2]}:{region[3]} in {fn.get('name', '<unknown>')}")
if not expected or seen != expected:
    failures.append(f"Missing library coverage: {sorted(expected - seen)}")
if failures:
    sys.exit("Coverage gate FAILED: " + "; ".join(failures))
print("Coverage gate PASSED: 100% of library lines, functions and regions.")
