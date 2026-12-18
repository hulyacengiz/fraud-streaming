"""Threshold analysis — how the decision threshold trades precision against recall.

The model outputs P(fraud). A transaction becomes an alert when P(fraud) >= threshold.
  - lower threshold  -> more frauds caught (recall up), more false alarms (precision down)
  - higher threshold -> fewer false alarms, more frauds missed

This script compares that trade-off on two data sets:
  1. Offline test set  : from models/metrics.json (written by train.py)
  2. Live stream       : from the PostgreSQL table "predictions" (written by Spark), if reachable

Outputs:
  docs/figures/threshold_analysis.png   chart for the documentation
  docs/figures/threshold_analysis.csv   the numbers behind it

Usage (on the host, virtual environment active, PostgreSQL running for the live part):
    python model/threshold_analysis.py
"""
import csv
import json
import os
from pathlib import Path

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402

ROOT = Path(__file__).resolve().parent.parent
METRICS_JSON = ROOT / "models" / "metrics.json"
OUT_DIR = ROOT / "docs" / "figures"
PG_DSN = os.getenv("PG_DSN", "postgresql://fraud:fraud@localhost:5433/fraud")

# Validated categorical palette (light surface) + text inks
SERIES = {"precision": ("#257de0", "-"), "recall": ("#f47230", "--"), "f1": ("#00b894", ":")}
TEXT, TEXT_2, GRID = "#191919", "#666666", "#e6e6e6"


def metrics_at(rows, threshold):
    """rows: list of (probability, label). Returns counts + precision/recall/F1 at one threshold."""
    # TP = caught fraud, FP = false alarm, FN = missed fraud
    tp = sum(1 for p, y in rows if p >= threshold and y == 1)
    fp = sum(1 for p, y in rows if p >= threshold and y == 0)
    fn = sum(1 for p, y in rows if p < threshold and y == 1)
    prec = tp / (tp + fp) if tp + fp else None   # no alerts -> precision is undefined (0/0)
    rec = tp / (tp + fn) if tp + fn else 0.0
    f1 = 2 * prec * rec / (prec + rec) if prec and prec + rec else 0.0
    return {"threshold": threshold, "tp": tp, "fp": fp, "fn": fn,
            "precision": None if prec is None else round(prec, 4), "recall": round(rec, 4),
            "f1": round(f1, 4)}


def clean(table):
    """metrics.json stores precision 0.0 where there were no alerts; treat that as undefined."""
    for r in table:
        if r["tp"] + r["fp"] == 0:
            r["precision"] = None
    return table


def load_live(thresholds):
    """Score distribution of the live stream from PostgreSQL (one row per transaction)."""
    try:
        import psycopg
        with psycopg.connect(PG_DSN, connect_timeout=5) as conn:
            # One row per transaction (latest score if a tx_id was scored more than once),
            # with the true label so precision/recall can be measured on the live stream
            rows = conn.execute("""
                SELECT DISTINCT ON (tx_id) fraud_probability, label
                FROM predictions WHERE label IS NOT NULL
                ORDER BY tx_id, id DESC""").fetchall()
    except Exception as e:  # noqa: BLE001
        print(f"Live stream skipped (PostgreSQL not reachable: {e})")
        return None, 0, 0
    if not rows:
        print("Live stream skipped (table 'predictions' is empty)")
        return None, 0, 0
    frauds = sum(y for _, y in rows)
    return [metrics_at(rows, t) for t in thresholds], len(rows), frauds


def plot_panel(ax, table, title, selected):
    xs = [r["threshold"] for r in table]
    ends = {}
    for key, (color, style) in SERIES.items():
        ys = [float("nan") if r[key] is None else r[key] for r in table]   # gap where undefined
        ax.plot(xs, ys, color=color, linestyle=style, linewidth=2, solid_capstyle="round")
        last = max(i for i, y in enumerate(ys) if y == y)     # last defined point
        ends[key] = (xs[last], ys[last])
    # direct labels at the line ends, pushed apart so they never overlap
    min_gap, placed = 0.08, []
    for key, (x_end, y) in sorted(ends.items(), key=lambda kv: kv[1][1]):
        y = max(y, placed[-1] + min_gap) if placed else y
        placed.append(y)
        ax.annotate({"f1": "F1"}.get(key, key.capitalize()), xy=(x_end, y),
                    xytext=(x_end + 0.015, y), textcoords="data", va="center", ha="left",
                    fontsize=9, color=TEXT, annotation_clip=False,
                    xycoords="data")
    ax.axvline(selected, color=TEXT_2, linewidth=1, linestyle=(0, (4, 3)))
    ax.annotate(f"selected\nthreshold {selected}", xy=(selected, 1.02), xycoords=("data", "axes fraction"),
                ha="center", va="bottom", fontsize=8, color=TEXT_2)
    ax.set_title(title, loc="left", fontsize=10, color=TEXT, pad=26)

    ax.set_xlim(min(xs), max(xs) + 0.12)  # room for the end labels
    ax.set_xticks([round(t * 0.1, 1) for t in range(1, 10)])
    ax.set_ylim(0, 1.0)
    xlabel = "Decision threshold  (alert if P(fraud) ≥ threshold)"
    if any(r["precision"] is None for r in table):
        xlabel += "\nPrecision not drawn where no alerts were raised (0/0)"
    ax.set_xlabel(xlabel, fontsize=9, color=TEXT_2)
    ax.grid(axis="y", color=GRID, linewidth=0.8)
    ax.tick_params(colors=TEXT_2, labelsize=8, length=0)
    for side in ("top", "right", "left"):
        ax.spines[side].set_visible(False)
    ax.spines["bottom"].set_color(GRID)


def print_table(name, table):
    print(f"\n{name}")
    print(f"{'thr':>5} {'TP':>4} {'FP':>5} {'FN':>4} {'precision':>10} {'recall':>8} {'F1':>7}")
    for r in table:
        prec = "-" if r["precision"] is None else f"{r['precision']:.3f}"
        print(f"{r['threshold']:5.2f} {r['tp']:4d} {r['fp']:5d} {r['fn']:4d} "
              f"{prec:>10} {r['recall']:8.3f} {r['f1']:7.3f}")


def main() -> None:
    # Offline test-set results come from metrics.json (no retraining needed)
    meta = json.loads(METRICS_JSON.read_text())
    selected = meta["threshold"]
    test_table = clean(meta["models"][meta["selected_model"]]["by_threshold"])
    thresholds = [r["threshold"] for r in test_table]
    n_test_fraud = test_table[0]["tp"] + test_table[0]["fn"]

    live_table, n_live, n_live_fraud = load_live(thresholds)

    print_table(f"Offline test set ({meta['test_rows']:,} transactions, {n_test_fraud} frauds) — "
                f"model {meta['selected_model']}", test_table)
    if live_table:
        print_table(f"Live stream ({n_live:,} transactions, {n_live_fraud} frauds)", live_table)

    # ---- chart: one panel per data set, same axes (small multiples, no dual axis) ----
    panels = [(test_table, f"Offline test set — {meta['test_rows']:,} transactions, {n_test_fraud} frauds")]
    if live_table:
        panels.append((live_table, f"Live stream — {n_live:,} transactions, {n_live_fraud} frauds"))
    fig, axes = plt.subplots(1, len(panels), figsize=(5.6 * len(panels), 4.2), sharey=True, squeeze=False)
    for ax, (table, title) in zip(axes[0], panels):
        plot_panel(ax, table, title, selected)
    axes[0][0].set_ylabel("Score", fontsize=9, color=TEXT_2)
    fig.suptitle(f"Precision / recall trade-off by decision threshold ({meta['selected_model']})",
                 x=0.01, ha="left", fontsize=11, color=TEXT)
    fig.tight_layout(rect=(0, 0, 0.97, 0.95))

    OUT_DIR.mkdir(parents=True, exist_ok=True)
    png, csv_path = OUT_DIR / "threshold_analysis.png", OUT_DIR / "threshold_analysis.csv"
    fig.savefig(png, dpi=200, facecolor="white")
    with csv_path.open("w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["dataset", "threshold", "tp", "fp", "fn", "precision", "recall", "f1"])
        for name, table in (("test", test_table), ("live", live_table or [])):
            for r in table:
                w.writerow([name, r["threshold"], r["tp"], r["fp"], r["fn"],
                            r["precision"], r["recall"], r["f1"]])
    print(f"\nSaved -> {png.relative_to(ROOT)}  and  {csv_path.relative_to(ROOT)}")


if __name__ == "__main__":
    main()