"""Create a reproducible, configurable sample without loading the huge CSV."""
from __future__ import annotations

import argparse
import csv
from pathlib import Path


def create_sample(input_path: str, output_path: str, rows: int) -> int:
    if rows <= 0:
        raise ValueError("rows must be positive")
    written = 0
    with Path(input_path).open("r", encoding="utf-8-sig", newline="") as source, Path(output_path).open(
        "w", encoding="utf-8", newline=""
    ) as target:
        reader = csv.reader(source)
        writer = csv.writer(target)
        try:
            header = next(reader)
        except StopIteration:
            raise ValueError("input CSV is empty")
        writer.writerow(header)
        for row in reader:
            if written >= rows:
                break
            writer.writerow(row)
            written += 1
    print(f"[Sample] wrote {written} data rows to {output_path}")
    return written


def main() -> int:
    parser = argparse.ArgumentParser(description="Extract a reproducible streaming sample")
    parser.add_argument("--input", required=True)
    parser.add_argument("--output", default="data/orders_sample.csv")
    parser.add_argument("--rows", type=int, default=100000)
    args = parser.parse_args()
    create_sample(args.input, args.output, args.rows)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
