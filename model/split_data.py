"""Phase 2.1 — Time-based data split.

Sorts creditcard.csv by the Time column:
  - First 70% -> data/splits/history.csv  (historical data for offline training + testing)
  - Last 30%  -> data/splits/stream.csv   (the part the producer streams to Kafka)

A time-based split is used instead of a random one: in real life a model is trained on the past
and applied to future transactions. This also prevents data leakage.

Usage (on the host, no extra libraries needed):
    python model/split_data.py
"""
import csv
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
SRC = ROOT / "data" / "creditcard.csv"
OUT_DIR = ROOT / "data" / "splits"
HISTORY_RATIO = 0.70


def main() -> None:
    if not SRC.exists():
        raise SystemExit(f"Not found: {SRC}\nDownload creditcard.csv from Kaggle into the data/ folder.")

    with SRC.open(newline="") as f:
        reader = csv.reader(f)
        header = next(reader)
        rows = list(reader)

    t_idx = header.index("Time")
    c_idx = header.index("Class")
    # Sort by time (oldest first) instead of shuffling: the model must learn from the past only
    rows.sort(key=lambda r: float(r[t_idx]))  # already sorted, but make sure

    # Cut at 70%: everything before is history (training + test), everything after is the stream
    cut = int(len(rows) * HISTORY_RATIO)
    parts = {"history": rows[:cut], "stream": rows[cut:]}

    # Write each part to its own CSV and print a summary (rows, frauds, time range)
    OUT_DIR.mkdir(parents=True, exist_ok=True)
    print(f"Total: {len(rows):,} rows")
    for name, part in parts.items():
        path = OUT_DIR / f"{name}.csv"
        with path.open("w", newline="") as f:
            w = csv.writer(f)
            w.writerow(header)
            w.writerows(part)
        frauds = sum(1 for r in part if r[c_idx].strip('"') == "1")
        t0, t1 = float(part[0][t_idx]), float(part[-1][t_idx])
        print(f"  {name:8s}: {len(part):>7,} rows | fraud: {frauds:>4} ({100 * frauds / len(part):.3f}%) "
              f"| Time: {t0:>9,.0f} – {t1:>9,.0f} s  ->  {path.relative_to(ROOT)}")


if __name__ == "__main__":
    main()
