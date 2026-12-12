#!/usr/bin/env python3
"""
Plots ShardBank bench results (ROADMAP 7.5).

BenchMain writes one directory per run under results/ (run.json, ops.csv, percentiles.csv,
report.txt). This script reads them and draws PNGs, each with the run's setup line printed
under it (ROADMAP 7.7). It never computes a number the bench did not record: it picks,
groups and draws.

  python scripts/plot.py list
  python scripts/plot.py latency  results/20261207-123005_smallbank-uniform
  python scripts/plot.py spectrum results/20261207-123005_smallbank-uniform
  python scripts/plot.py sweep "results/*_cross-heavy*" --x remote --y goodput,abort
  python scripts/plot.py sweep "results/*_smallbank-uniform*" --x theta --y abort --by-op

  latency   graph 5: p50 and p99 per operation type at one mix (median of the repeats,
            whiskers from the lowest to the highest repeat)
  spectrum  each type's whole latency distribution against the percentile; an open loop
            draws response time (solid) and service time (dashed): the gap is coordinated
            omission (ROADMAP 7.11)
  sweep     graphs 1, 2 and 6: a metric against a parameter, one point per value of it,
            pooled over the repeats of every run at that value. It warns when the runs
            differ in anything besides the swept parameter - the confound ARCHITECTURE 16
            warns about - and names what differs under the graph.

Paths may be globs: PowerShell does not expand them, so this script does. A directory that
holds runs (results/) stands for all of them. Only complete runs are plotted unless
--include-incomplete. Needs matplotlib (pip install matplotlib).
"""

import argparse
import csv
import glob
import json
import statistics
import sys
import textwrap
from pathlib import Path

FORMAT = "shardbank-bench/1"
OPERATIONS = ["BALANCE", "DEPOSIT_CHECKING", "WRITE_CHECK", "SEND_PAYMENT", "AMALGAMATE", "TRANSACT_SAVINGS"]

# Color follows the operation, never its position in a graph: BALANCE is blue everywhere.
# Slots 1-6 of the dataviz reference palette, checked as a set (light mode, adjacent pairs).
OP_COLOR = dict(zip(OPERATIONS, ["#257de0", "#f47230", "#00b894", "#f2a600", "#ee7fac", "#008a17"]))
SERIES = ["#257de0", "#f47230", "#00b894", "#f2a600"]
INK, INK2, GRID, AXIS, SURFACE = "#191919", "#666666", "#e7e7e7", "#c2c2c2", "#ffffff"
FADED = 0.35

# Results.THIN_TAIL: a percentile with fewer samples than this above it is the slowest few
# requests, not an estimate.
THIN_TAIL = 10


def die(message):
    print(message, file=sys.stderr)
    sys.exit(2)


# ---- reading runs ----------------------------------------------------------------------------

class Run:
    def __init__(self, directory):
        self.dir = directory
        try:
            self.data = json.loads((directory / "run.json").read_text(encoding="utf-8"))
        except (OSError, ValueError) as e:
            die(f"{directory}: cannot read run.json: {e}")
        if self.data.get("format") != FORMAT:
            die(f"{directory}: format {self.data.get('format')!r}; this script reads {FORMAT}")
        self.name = self.data["run"]
        self.status = self.data["status"]
        self.params = self.data["parameters"]
        self.setup_line = self.data.get("setupLine", {})
        self.repeats = self.data["repeats"]

    def ops(self):
        """The operation types any repeat sent, in ARCHITECTURE 20's order."""
        sent = {op for rep in self.repeats for op in rep["operations"]}
        return [op for op in OPERATIONS if op in sent]

    def open_loop(self):
        return self.params["loop"] == "open"


def find_runs(patterns, include_incomplete=True):
    dirs = []
    for pattern in patterns:
        matches = sorted(glob.glob(pattern)) or [pattern]
        for match in matches:
            p = Path(match)
            if p.is_file() and p.name == "run.json":
                p = p.parent
            if (p / "run.json").is_file():
                dirs.append(p)
            elif p.is_dir():
                dirs.extend(sorted(c for c in p.iterdir() if (c / "run.json").is_file()))
            else:
                die(f"no run at {match}")
    seen, runs = set(), []
    for d in dirs:
        key = d.resolve()
        if key not in seen:
            seen.add(key)
            runs.append(Run(d))
    if not include_incomplete:
        skipped = [r for r in runs if r.status != "complete"]
        for r in skipped:
            print(f"skipped {r.name}: status {r.status}"
                  + (f" ({r.data['failure']})" if r.data.get("failure") else ""), file=sys.stderr)
        runs = [r for r in runs if r.status == "complete"]
    return runs


def one_run(path):
    runs = find_runs([path])
    if len(runs) != 1:
        die(f"{path}: expected one run, found {len(runs)}")
    return runs[0]


def read_percentiles(run):
    with open(run.dir / "percentiles.csv", newline="", encoding="utf-8") as f:
        return [dict(row, repeat=int(row["repeat"]), percentile=float(row["percentile"]),
                     value_ms=float(row["value_ms"]), count=int(row["count"])) for row in csv.DictReader(f)]


# ---- numbers ---------------------------------------------------------------------------------

def spread(values):
    """(median, lowest, highest), or None for no values."""
    values = [v for v in values if v is not None]
    if not values:
        return None
    return statistics.median(values), min(values), max(values)


def thin(count, percentile):
    return count * (100 - percentile) / 100 + 1e-9 < THIN_TAIL


def fmt(value):
    return f"{value:,.1f}" if abs(value) >= 10 else f"{value:.2f}"


# ---- drawing ---------------------------------------------------------------------------------

def pyplot(show):
    try:
        import matplotlib
        if not show:
            matplotlib.use("Agg")
        import matplotlib.pyplot as plt
    except ImportError:
        die("needs matplotlib: pip install matplotlib")
    plt.rcParams.update({
        "font.family": "sans-serif",
        "font.sans-serif": ["Segoe UI", "Helvetica", "Arial", "DejaVu Sans"],
        "font.size": 9,
        "axes.titlesize": 11,
        "axes.titleweight": "semibold",
        "axes.titlelocation": "left",
        "axes.titlecolor": INK,
        "axes.labelcolor": INK2,
        "xtick.color": INK2,
        "ytick.color": INK2,
        "legend.frameon": False,
        "legend.fontsize": 8,
        "figure.facecolor": SURFACE,
        "axes.facecolor": SURFACE,
    })
    return plt


def style(ax, grid_axis="y"):
    for side in ("top", "right"):
        ax.spines[side].set_visible(False)
    for side in ("left", "bottom"):
        ax.spines[side].set_color(AXIS)
        ax.spines[side].set_linewidth(0.8)
    ax.tick_params(length=0, labelsize=8)
    ax.grid(True, axis=grid_axis, color=GRID, linewidth=0.8, linestyle="-")
    ax.set_axisbelow(True)


def log_y(ax):
    """A log y axis with plain ticks - 1, 2, 5, 10, 20, 50 ... - instead of powers of ten."""
    from matplotlib.ticker import FuncFormatter, LogLocator, NullLocator
    ax.set_yscale("log")
    ax.yaxis.set_major_locator(LogLocator(base=10, subs=(1, 2, 5)))
    ax.yaxis.set_minor_locator(NullLocator())
    ax.yaxis.set_major_formatter(FuncFormatter(lambda v, _: f"{v:g}"))


def setup_footer(runs):
    """The setup parts every run shares, and the names of the parts that differ."""
    keys = []
    for run in runs:
        keys.extend(k for k in run.setup_line if k not in keys)
    same, differ = [], []
    for k in keys:
        values = {run.setup_line.get(k) for run in runs}
        if len(values) == 1 and None not in values:
            same.append(values.pop())
        else:
            differ.append(k)
    return same, differ


def finish(plt, fig, footer, out, show):
    lines = []
    for paragraph in footer:
        lines.extend(textwrap.wrap(paragraph, width=int(fig.get_figwidth() * 19)) or [""])
    fig.text(0.012, 0.012, "\n".join(lines), fontsize=7, color=INK2, ha="left", va="bottom",
             linespacing=1.4)
    bottom = (0.3 + 0.14 * len(lines)) / fig.get_figheight()
    fig.tight_layout(rect=(0, bottom, 1, 1))
    out.parent.mkdir(parents=True, exist_ok=True)
    fig.savefig(out, dpi=150, facecolor=SURFACE)
    print(f"wrote {out}")
    if show:
        plt.show()
    plt.close(fig)


def footer_for(runs, extra=(), swept=None):
    """The shared setup line, then what differs between the runs: the swept part is the x axis,
    anything else is named as a difference. A run that did not complete says so."""
    same, differ = setup_footer(runs)
    paragraphs = [" | ".join(same)]
    for run in runs:
        if run.status != "complete":
            paragraphs.append(f"RUN {run.status.upper()}: {run.name}, {len(run.repeats)} of {run.params['repeats']}"
                              " repeats" + (f" - {run.data['failure']}" if run.data.get("failure") else ""))
    others = [d for d in differ if d != swept]
    if swept in differ:
        paragraphs.append(f"varies along the x axis: {swept}")
    if others:
        paragraphs.append("ALSO differs between runs: " + ", ".join(others))
    paragraphs.extend(extra)
    return paragraphs


# ---- list ------------------------------------------------------------------------------------

def cmd_list(args):
    runs = find_runs(args.paths or ["results"])
    if not runs:
        print("no runs found")
        return
    rows = [["run", "status", "mix", "accounts", "remote", "load", "repeats", "goodput tx/s", "money", "note"]]
    for run in runs:
        good = spread([rep["goodput"] for rep in run.repeats])
        goodput = "-" if good is None else (fmt(good[0]) if len(run.repeats) == 1
                                            else f"{fmt(good[0])} [{fmt(good[1])}-{fmt(good[2])}]")
        rows.append([run.name, run.status, run.params["mix"], run.params.get("accountPicker", ""),
                     f"{run.params['remote']:.2f}", run.setup_line.get("load", ""),
                     f"{len(run.repeats)}/{run.params['repeats']}", goodput,
                     (run.data.get("money") or {}).get("verdict", "-"), run.data.get("note", "")])
    widths = [max(len(str(row[i])) for row in rows) for i in range(len(rows[0]))]
    for row in rows:
        print("  ".join(str(cell).ljust(w) for cell, w in zip(row, widths)).rstrip())


# ---- latency (graph 5) -----------------------------------------------------------------------

def cmd_latency(args):
    plt = pyplot(args.show)
    from matplotlib.patches import Patch
    run = one_run(args.run)
    if not run.repeats:
        die(f"{run.name}: no finished repeat to plot")
    percentiles = [p.strip() for p in args.percentiles.split(",")]
    if len(percentiles) > len(SERIES):
        die(f"at most {len(SERIES)} percentiles in one graph")
    kind = args.kind
    ops = run.ops()

    fig, ax = plt.subplots(figsize=(10, 5.4))
    style(ax)
    # Bars at most 24 px wide with a 2 px gap between neighbours (at 96 px per inch).
    unit_px = fig.get_figwidth() * 0.85 * 96 / max(1, len(ops))
    width = min(0.8 / len(percentiles), 24 / unit_px)
    gap = 2 / unit_px
    any_thin = False
    for i, p in enumerate(percentiles):
        offset = (i - (len(percentiles) - 1) / 2) * (width + gap)
        heights, low, high, faded = [], [], [], []
        for op in ops:
            values = [rep["operations"][op][kind]["percentilesMs"].get(p) for rep in run.repeats
                      if op in rep["operations"]]
            s = spread(values)
            if s is None:
                die(f"{run.name}: no p{p} recorded; the bench records {', '.join(recorded_percentiles(run))}")
            heights.append(s[0])
            low.append(s[0] - s[1])
            high.append(s[2] - s[0])
            is_thin = any(p in rep["operations"][op][kind]["thin"] for rep in run.repeats if op in rep["operations"])
            faded.append(is_thin)
            any_thin |= is_thin
        xs = [x + offset for x in range(len(ops))]
        bars = ax.bar(xs, heights, width, color=SERIES[i], label=f"p{p}", linewidth=0)
        for bar, is_thin in zip(bars, faded):
            if is_thin:
                bar.set_alpha(FADED)
        if len(run.repeats) > 1:
            ax.errorbar(xs, heights, yerr=[low, high], fmt="none", ecolor=INK2, elinewidth=1, capsize=3)
    ax.set_xticks(range(len(ops)), ops)
    ax.set_ylabel(f"{kind} time, ms")
    if args.log:
        log_y(ax)
    handles, labels = ax.get_legend_handles_labels()
    if any_thin:
        handles.append(Patch(facecolor=INK2, alpha=FADED, linewidth=0))
        labels.append(f"faded: fewer than {THIN_TAIL} samples above it - the slowest few, not an estimate")
    ax.legend(handles, labels, loc="upper left")
    loop = "open loop" if run.open_loop() else "closed loop"
    ax.set_title(f"{kind.capitalize()} time by operation - {run.params['mix']}, {loop}")
    repeats = len(run.repeats)
    note = (f"median of {repeats} repeats; whiskers span the lowest to the highest repeat" if repeats > 1
            else "one repeat: no spread to show - use --repeats 3 or more before comparing")
    out = Path(args.output) if args.output else run.dir / f"latency_{kind}.png"
    finish(plt, fig, footer_for([run], [f"run {run.name}; {note}"]), out, args.show)


def recorded_percentiles(run):
    rep = run.repeats[0]
    op = next(iter(rep["operations"].values()))
    return ["p" + k for k in op["response"]["percentilesMs"]]


# ---- spectrum --------------------------------------------------------------------------------

NINES = [(1, "0%"), (2, "50%"), (10, "90%"), (100, "99%"), (1000, "99.9%"), (10000, "99.99%"), (100000, "99.999%")]


def cmd_spectrum(args):
    plt = pyplot(args.show)
    from matplotlib.lines import Line2D
    run = one_run(args.run)
    rows = read_percentiles(run)
    if not rows:
        die(f"{run.name}: no finished repeat to plot")
    repeat = args.repeat
    if repeat not in {r["repeat"] for r in rows}:
        die(f"{run.name}: no repeat {repeat}; it has {sorted({r['repeat'] for r in rows})}")
    ops = [op.strip() for op in args.ops.split(",")] if args.ops else run.ops()
    kinds = ["response", "service"] if run.open_loop() else ["response"]

    fig, ax = plt.subplots(figsize=(10, 5.6))
    style(ax, grid_axis="both")
    right = 1
    for op in ops:
        for kind in kinds:
            # 100% itself sits at infinity on this axis; the max is in run.json.
            points = [(1 / (1 - r["percentile"] / 100), r["value_ms"]) for r in rows
                      if r["repeat"] == repeat and r["operation"] == op and r["kind"] == kind
                      and r["percentile"] < 100]
            if not points:
                continue
            right = max(right, points[-1][0])
            ax.plot([x for x, _ in points], [y for _, y in points], color=OP_COLOR.get(op, INK2),
                    linewidth=2 if kind == "response" else 1.5,
                    linestyle="-" if kind == "response" else (0, (4, 2)),
                    solid_capstyle="round", solid_joinstyle="round")
    ax.set_xscale("log")
    ticks = [(x, label) for x, label in NINES if x <= right * 1.01]
    ax.set_xticks([x for x, _ in ticks], [label for _, label in ticks])
    ax.minorticks_off()
    ax.set_xlim(1, right)
    ax.set_xlabel("percentile")
    ax.set_ylabel("latency, ms")
    if args.log:
        log_y(ax)
    handles = [Line2D([], [], color=OP_COLOR.get(op, INK2), linewidth=2) for op in ops]
    labels = list(ops)
    if len(kinds) == 2:
        handles += [Line2D([], [], color=INK2, linewidth=2),
                    Line2D([], [], color=INK2, linewidth=1.5, linestyle=(0, (4, 2)))]
        labels += ["response time (from due)", "service time (from send)"]
    ax.legend(handles, labels, loc="upper left")
    loop = "open loop: response vs service time" if run.open_loop() else "closed loop"
    ax.set_title(f"Latency by percentile - {run.params['mix']}, {loop}, repeat {repeat}")
    notes = [f"run {run.name}; each curve's right end is its slowest few requests - "
             f"a p99 needs 1,000 samples of its type, a p99.9 10,000"]
    out = Path(args.output) if args.output else run.dir / f"spectrum_r{repeat}.png"
    finish(plt, fig, footer_for([run], notes), out, args.show)


# ---- sweep (graphs 1, 2, 6) ------------------------------------------------------------------

# --x: how to read it from a run, its axis label, the setup-line part it lives in, and the
# parameters that move with it (so they are not reported as a confound).
def _median_cross(run):
    s = spread([rep.get("twoAccountCrossShardPercent") for rep in run.repeats])
    return None if s is None else s[0]


X_AXES = {
    "remote": (lambda r: r.params["remote"], "P(partner in another cluster), --remote", "partner", {"remote"}),
    "cross": (_median_cross, "% of two-account operations that crossed shards (measured)", "partner", {"remote"}),
    "theta": (lambda r: r.params.get("theta"), "Zipfian theta", "accounts", {"theta", "accountPicker"}),
    "hotspot-probability": (lambda r: r.params.get("hotspotProbability"), "share of accesses to the hot set",
                            "accounts", {"hotspotProbability", "accountPicker"}),
    "hotspot-accounts": (lambda r: r.params.get("hotspotAccounts"), "hot set size, accounts",
                         "accounts", {"hotspotAccounts", "accountPicker"}),
    "rate": (lambda r: r.params["rate"], "offered load, ops/s (--rate)", "load", {"rate"}),
    "clients": (lambda r: r.params["clients"], "clients", "load", {"clients"}),
}

LATENCY = {"p50", "p95", "p99", "p99.9", "mean"}
METRIC_LABEL = {"goodput": "committed tx/s", "abort": "aborted, % of answered"}


def metric_values(run, metric, op, kind):
    """The metric in each repeat of run: for one operation type, or for the run as a whole (op None)."""
    out = []
    for rep in run.repeats:
        if op is None:
            out.append(rep["goodput"] if metric == "goodput" else rep["abortPercent"])
            continue
        o = rep["operations"].get(op)
        if o is None:
            continue
        if metric == "goodput":
            out.append(o["committedPerSecond"])
        elif metric == "abort":
            out.append(o["abortPercent"])
        elif metric == "mean":
            out.append(o[kind]["meanMs"])
        else:
            out.append(o[kind]["percentilesMs"].get(metric[1:]))
    return out


def metric_thin(run, metric, op, kind):
    if metric not in LATENCY or metric == "mean" or op is None:
        return False
    return any(op in rep["operations"] and metric[1:] in rep["operations"][op][kind]["thin"] for rep in run.repeats)


def cmd_sweep(args):
    plt = pyplot(args.show)
    from matplotlib.lines import Line2D
    if args.x not in X_AXES:
        die(f"--x must be one of {', '.join(X_AXES)}")
    read_x, x_label, x_part, x_params = X_AXES[args.x]
    metrics = [m.strip() for m in args.y.split(",")]
    for m in metrics:
        if m not in METRIC_LABEL and m not in LATENCY:
            die(f"--y {m}: choose from goodput, abort, p50, p95, p99, p99.9, mean")
    runs = [r for r in find_runs(args.runs, args.include_incomplete) if r.repeats]
    if not runs:
        die("no runs to plot")
    points = {}
    for run in runs:
        x = read_x(run)
        if x is None:
            die(f"{run.name}: has no {args.x} (selection {run.params['selection']}, {run.setup_line.get('load', '')})"
                " - leave it out of this sweep: name the runs, or narrow the glob")
        points.setdefault(x, []).append(run)
    if len(points) < 2:
        print(f"WARNING: every run has {args.x} = {next(iter(points))}: one point, not a sweep", file=sys.stderr)

    # The confound check: runs at different x should differ in x only.
    confounds = []
    tied = (x_params | {"loop", "arrivals"}) if args.x == "rate" else x_params
    for key in sorted({k for r in runs for k in r.params} - tied - {"repeats"}):
        values = {json.dumps(r.params.get(key), sort_keys=True) for r in runs}
        if len(values) > 1:
            confounds.append(key)
            print(f"WARNING: parameter {key} differs between runs: {', '.join(sorted(values))}"
                  " - the curve mixes that change with the swept one", file=sys.stderr)

    control = None
    if args.control:
        control_run = one_run(args.control)
        control = spread([rep["goodput"] for rep in control_run.repeats])
        if control is None:
            die(f"{control_run.name}: no finished repeat")
    if args.relative and control is None:
        die("--relative needs --control")

    kind = args.kind
    fig, axes = plt.subplots(len(metrics), 1, sharex=True, figsize=(10, 1.2 + 3.3 * len(metrics)), squeeze=False)
    xs = sorted(points)
    any_thin = False
    for ax, metric in zip(axes[:, 0], metrics):
        style(ax, grid_axis="both")
        per_op = args.by_op or metric in LATENCY
        series = [op for op in OPERATIONS if any(op in r.ops() for r in runs)] if per_op else [None]
        ends = []
        for i, op in enumerate(series):
            color = OP_COLOR[op] if op else SERIES[0]
            mids, lows, highs, x_used, thins = [], [], [], [], []
            for x in xs:
                values = [v for run in points[x] for v in metric_values(run, metric, op, kind)]
                s = spread(values)
                if s is None:
                    continue
                scale = control[0] if (args.relative and metric == "goodput" and op is None) else 1
                mids.append(s[0] / scale)
                lows.append(s[1] / scale)
                highs.append(s[2] / scale)
                x_used.append(x)
                thins.append(any(metric_thin(run, metric, op, kind) for run in points[x]))
            if not x_used:
                continue
            if any(h > l for h, l in zip(highs, lows)):
                ax.fill_between(x_used, lows, highs, color=color, alpha=0.12, linewidth=0)
            ax.plot(x_used, mids, color=color, linewidth=2, solid_capstyle="round", solid_joinstyle="round",
                    label=op or "all operations", zorder=3)
            for x, y, t in zip(x_used, mids, thins):
                ax.plot([x], [y], marker="o", markersize=6.5, markeredgewidth=1.5,
                        markerfacecolor=SURFACE if t else color, markeredgecolor=color if t else SURFACE, zorder=4)
                any_thin |= t
            ends.append((x_used[-1], mids[-1], op or "all operations"))
        if control is not None and metric == "goodput" and not per_op:
            level = 1.0 if args.relative else control[0]
            ax.axhline(level, color=INK2, linewidth=1, linestyle=(0, (4, 3)), zorder=2)
            ax.annotate(f"control: {control_run.params['mix']}"
                        + ("" if args.relative else f", {fmt(control[0])} tx/s"),
                        (1, level), xycoords=("axes fraction", "data"), xytext=(-4, 4),
                        textcoords="offset points", ha="right", va="bottom", fontsize=8, color=INK2)
        label = METRIC_LABEL.get(metric, f"{metric} {kind} time, ms")
        if args.relative and metric == "goodput" and not per_op:
            label = "committed tx/s, fraction of the control"
        ax.set_ylabel(label)
        if metric in LATENCY and args.log:
            log_y(ax)
        if len(series) > 1:
            # Beside the plot, never over a line.
            ax.legend(loc="upper left", bbox_to_anchor=(1.01, 1.0))
            direct_labels(ax, ends)
    axes[-1, 0].set_xlabel(x_label)
    title = " and ".join(METRIC_LABEL.get(m, m) for m in metrics)
    axes[0, 0].set_title(f"{title[0].upper() + title[1:]} vs {args.x} - {len(runs)} runs")

    notes = [f"each point: median over every repeat of the runs at that {args.x}; band: lowest to highest"]
    if any_thin:
        notes.append(f"hollow point: fewer than {THIN_TAIL} samples above that percentile in some repeat"
                     " - the slowest few, not an estimate")
    if confounds:
        notes.append("WARNING: not a clean sweep - besides " + args.x + ", these parameters differ between runs: "
                     + ", ".join(confounds))
    out = Path(args.output) if args.output else common_parent(runs) / (
        f"sweep_{args.x}_{'-'.join(metrics)}{'_by-op' if args.by_op else ''}.png")
    finish(plt, fig, footer_for(runs, notes, swept=x_part), out, args.show)


def direct_labels(ax, ends):
    """Up to four series also get a name at their last point, unless two would collide."""
    if not 2 <= len(ends) <= 4:
        return
    low, high = ax.get_ylim()
    ys = sorted(y for _, y, _ in ends)
    if any(b - a < 0.06 * (high - low) for a, b in zip(ys, ys[1:])):
        return
    left, right = ax.get_xlim()
    ax.set_xlim(left, right + 0.18 * (right - left))
    for x, y, name in ends:
        ax.annotate(name, (x, y), xytext=(8, 0), textcoords="offset points", va="center",
                    fontsize=8, color=INK2, annotation_clip=False)


def common_parent(runs):
    parents = {run.dir.parent.resolve() for run in runs}
    return parents.pop() if len(parents) == 1 else Path("results")


# ---- main ------------------------------------------------------------------------------------

def main():
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0].strip(),
                                     formatter_class=argparse.RawDescriptionHelpFormatter, epilog=__doc__)
    sub = parser.add_subparsers(dest="command", required=True)

    p = sub.add_parser("list", help="one line per run: status, mix, load, goodput, money check")
    p.add_argument("paths", nargs="*", help="run directories, globs, or a directory of runs [results]")
    p.set_defaults(func=cmd_list)

    def drawing(p):
        p.add_argument("-o", "--output", help="the PNG to write")
        p.add_argument("--show", action="store_true", help="also open a window")

    p = sub.add_parser("latency", help="graph 5: p50/p99 per operation type")
    p.add_argument("run")
    p.add_argument("--percentiles", default="50,99", help="from 50, 95, 99, 99.9 [50,99]")
    p.add_argument("--kind", choices=["response", "service"], default="response")
    p.add_argument("--log", action="store_true", help="log y axis")
    drawing(p)
    p.set_defaults(func=cmd_latency)

    p = sub.add_parser("spectrum", help="each type's latency against the percentile")
    p.add_argument("run")
    p.add_argument("--repeat", type=int, default=1)
    p.add_argument("--ops", help="comma-separated operation types [all sent]")
    p.add_argument("--log", action="store_true", help="log y axis")
    drawing(p)
    p.set_defaults(func=cmd_spectrum)

    p = sub.add_parser("sweep", help="graphs 1, 2, 6: a metric against a parameter across runs")
    p.add_argument("runs", nargs="+", help="run directories or globs")
    p.add_argument("--x", required=True, help=", ".join(X_AXES))
    p.add_argument("--y", default="goodput", help="comma-separated: goodput, abort, p50, p95, p99, p99.9, mean")
    p.add_argument("--by-op", action="store_true", help="one line per operation type (latency always is)")
    p.add_argument("--kind", choices=["response", "service"], default="response")
    p.add_argument("--control", help="a run whose goodput is drawn as the ceiling (single-shard-only)")
    p.add_argument("--relative", action="store_true", help="goodput as a fraction of --control's")
    p.add_argument("--log", action="store_true", help="log y axis for latency")
    p.add_argument("--include-incomplete", action="store_true", help="plot failed and unfinished runs too")
    drawing(p)
    p.set_defaults(func=cmd_sweep)

    args = parser.parse_args()
    args.func(args)


if __name__ == "__main__":
    main()
