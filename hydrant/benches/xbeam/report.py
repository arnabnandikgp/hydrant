#!/usr/bin/env python3
"""Aggregates the JSON lines of benches/xbeam/run.sh into the tables and charts of docs/study/hydrant-vs-crossbeam.html.

Usage: report.py <matrix.jsonl> <template.html> <out.html>

The template holds the prose. Every `<!--@name-->` in it is replaced by the table or chart of that name; `{{name}}` by one number.
"""

import gzip
import json
import re
import statistics
import sys
from collections import defaultdict

SERIES = {
    "hydrant-port": ("hydrant, reader thread", "var(--c1)"),
    "hydrant-follower": ("hydrant, reader process", "var(--c2)"),
    "cb-channel": ("crossbeam channel", "var(--c3)"),
}
NAMES = {
    "cb-channel": "crossbeam channel",
    "cb-arrayqueue": "crossbeam ArrayQueue",
    "hydrant-port": "hydrant, reader thread (port)",
    "hydrant-follower": "hydrant, reader process (follower)",
    "shaq-thread": "shaq broadcast, reader thread",
    "shaq-process": "shaq broadcast, reader process",
    "tokio-broadcast": "tokio broadcast",
    "disruptor": "disruptor",
    "bus": "bus",
    "iceoryx2": "iceoryx2 publish-subscribe, reader process",
    "iceoryx2-overflow": "iceoryx2 publish-subscribe with safe overflow, reader process",
    "uds": "Unix socket per reader process",
}
INPROC = ["tokio-broadcast", "disruptor", "bus"]
# the other cross-process fan-outs
IPC = ["iceoryx2", "iceoryx2-overflow", "uds"]
ORDER = ["cb-channel", "cb-arrayqueue", "hydrant-port", "hydrant-follower", "shaq-thread", "shaq-process"] + INPROC + IPC
SHORT = {
    "cb-channel": "crossbeam channel",
    "cb-arrayqueue": "crossbeam ArrayQueue",
    "hydrant-port": "hydrant, reader thread",
    "hydrant-follower": "hydrant, reader process",
    "tokio-broadcast": "tokio broadcast",
    "disruptor": "disruptor",
    "bus": "bus",
    "iceoryx2": "iceoryx2, process",
    "iceoryx2-overflow": "iceoryx2 overflow, process",
    "uds": "Unix sockets, process",
}
# how each contender publishes when its queue is full: (lossy, lossless)
PUBLISH = {
    "cb-channel": (", try_send", ", blocking send"),
    "disruptor": (", try_publish", ", blocking publish"),
    "bus": (", try_broadcast", ", blocking broadcast"),
    "iceoryx2": (", discard data", ", retry until delivered"),
    "uds": (", drop when the socket is full", ", blocking write"),
}
SIZES = [300, 1100, 4096, 131072]
RATES = [8300, 100000, 0]
CLIFF = [60000, 80000, 90000]


def load(path):
    runs = []
    opener = gzip.open if path.endswith(".gz") else open
    with opener(path, "rt") as f:
        for line in f:
            line = line.strip()
            if line.startswith("{"):
                runs.append(json.loads(line))
    return runs


def metrics(run):
    readers = run["per_reader"]
    measured = min(r["lat"]["n"] for r in readers)
    window = max(run["window_s"], 1e-9)
    return {
        "prod_mean": run["producer"]["mean"],
        "prod_p50": run["producer"]["p50"],
        "prod_p99": run["producer"]["p99"],
        "prod_max": run["producer"]["max"],
        "lat_p50": run["lat"]["p50"],
        "lat_p99": run["lat"]["p99"],
        "lat_p999": run["lat"]["p999"],
        "achieved": run["achieved"],
        "delivered": measured / window,
        "loss": max(0.0, 1 - measured / max(run["sent"], 1)),
        "dropped": run["dropped"],
    }


def key(run):
    return (run["contender"], run["mode"], run["readers"], run["size"], run["rate"], run["lossless"], run["window_s"] > 4)


class Agg:
    def __init__(self, runs):
        self.groups = defaultdict(list)
        self.raw = defaultdict(list)
        for run in runs:
            self.groups[key(run)].append(metrics(run))
            self.raw[key(run)].append(run)

    def get(self, contender, mode, readers, size, rate, stall=False, lossless=None):
        if lossless is None:
            lossless = rate == 0
        return self.groups.get((contender, mode, readers, size, rate, lossless, stall))

    def med(self, metric, *args, **kw):
        rows = self.get(*args, **kw)
        if not rows:
            return None
        return statistics.median(r[metric] for r in rows)

    def spread(self, metric, *args, **kw):
        rows = self.get(*args, **kw)
        if not rows:
            return None
        values = [r[metric] for r in rows]
        return min(values), max(values), len(values)


def ns(value):
    if value is None:
        return "–"
    if value >= 1e9:
        return f"{value / 1e9:.2f} s"
    if value >= 1e6:
        return f"{value / 1e6:.1f} ms"
    if value >= 10_000:
        return f"{value / 1e3:.0f} µs"
    if value >= 1000:
        return f"{value / 1e3:.1f} µs"
    return f"{value:.0f} ns"


def rate_text(value):
    if value is None:
        return "–"
    if value >= 1e6:
        return f"{value / 1e6:.2f} M/s"
    if value >= 1e3:
        return f"{value / 1e3:.0f} k/s"
    return f"{value:.0f}/s"


def rate_short(value):
    if value >= 1e6:
        return f"{value / 1e6:.1f}M"
    if value >= 1e3:
        return f"{value / 1e3:.0f}k"
    return f"{value:.0f}"


def size_text(size):
    return {300: "300 B", 1100: "1,100 B", 4096: "4 KiB", 131072: "128 KiB"}[size]


def rate_label(rate):
    return {8300: "8,300 msg/s", 100000: "100,000 msg/s", 0: "as fast as possible"}[rate]


def esc(text):
    return text.replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;")


# ---------------------------------------------------------------- charts

def nice_max(value):
    if value <= 0:
        return 1
    import math
    exp = 10 ** math.floor(math.log10(value))
    for step in (1, 2, 2.5, 5, 10):
        if value <= step * exp:
            return step * exp
    return 10 * exp


def ticks(top):
    import math
    for n in (4, 5, 2):
        step = top / n
        unit = 10 ** math.floor(math.log10(step))
        if abs(step / unit - round(step / unit, 1)) < 1e-9:
            return [step * i for i in range(n + 1)]
    return [top * i / 4 for i in range(5)]


def grouped_bars(groups, series, fmt, ytitle, height=260, width=760):
    """groups: labels on x; series: [(name, color, [value or None per group])]."""
    left, right, top, bottom = 64, 16, 30, 40
    plot_w, plot_h = width - left - right, height - top - bottom
    vmax = nice_max(max((v for _, _, values in series for v in values if v is not None), default=1))
    out = [f'<svg class="sv" viewBox="0 0 {width} {height}" role="img" aria-label="{esc(ytitle)}">']
    for t in ticks(vmax):
        y = top + plot_h - plot_h * t / vmax
        out.append(f'<line class="gridl" x1="{left}" x2="{width - right}" y1="{y:.1f}" y2="{y:.1f}"/>')
        out.append(f'<text class="mu" x="{left - 8}" y="{y + 4:.1f}" text-anchor="end">{esc(fmt(t))}</text>')
    out.append(f'<text class="mu" x="0" y="12">{esc(ytitle)}</text>')
    group_w = plot_w / len(groups)
    bar_w = min(50, (group_w - 16) / len(series))
    for gi, label in enumerate(groups):
        gx = left + gi * group_w
        inner = bar_w * len(series)
        x0 = gx + (group_w - inner) / 2
        for si, (name, color, values) in enumerate(series):
            value = values[gi]
            x = x0 + si * bar_w
            if value is None:
                out.append(f'<text class="mu" x="{x + bar_w / 2:.1f}" y="{top + plot_h - 4}" text-anchor="middle">n/a</text>')
                continue
            h = max(1.0, plot_h * value / vmax)
            y = top + plot_h - h
            r = min(4, h / 2, (bar_w - 2) / 2)
            out.append(
                f'<path d="M{x + 1:.1f},{top + plot_h:.1f} V{y + r:.1f} Q{x + 1:.1f},{y:.1f} {x + 1 + r:.1f},{y:.1f} '
                f'H{x + bar_w - 1 - r:.1f} Q{x + bar_w - 1:.1f},{y:.1f} {x + bar_w - 1:.1f},{y + r:.1f} V{top + plot_h:.1f} Z" '
                f'fill="{color}"><title>{esc(name)}, {esc(label)}: {esc(fmt(value))}</title></path>'
            )
            out.append(f'<text class="lab" x="{x + bar_w / 2:.1f}" y="{y - 5:.1f}" text-anchor="middle">{esc(fmt(value))}</text>')
        out.append(f'<text x="{gx + group_w / 2:.1f}" y="{height - bottom + 18}" text-anchor="middle">{esc(label)}</text>')
    out.append(f'<line class="axis" x1="{left}" x2="{width - right}" y1="{top + plot_h}" y2="{top + plot_h}"/>')
    out.append("</svg>")
    return "\n".join(out)


FAMILY = {"hydrant-port": "var(--c1)", "hydrant-follower": "var(--c2)", "cb-channel": "var(--c3)"}


def hbars(rows, fmt, title, note=None):
    """rows: [(name, value)], drawn smallest first; hydrant and crossbeam in their colors, the rest grey."""
    rows = sorted((r for r in rows if r[1] is not None), key=lambda r: r[1])
    width, left, right, row_h, top = 760, 300, 90, 26, 26
    height = top + row_h * len(rows) + 8
    vmax = max((v for _, v, _ in rows), default=1)
    out = [f'<svg class="sv" viewBox="0 0 {width} {height}" role="img" aria-label="{esc(title)}">',
           f'<text class="mu" x="0" y="14">{esc(title)}</text>']
    for i, (name, value, key) in enumerate(rows):
        y = top + i * row_h
        w = max(2.0, (width - left - right) * value / vmax)
        color = FAMILY.get(key, "var(--mute)")
        out.append(f'<text x="{left - 10}" y="{y + 15}" text-anchor="end">{esc(name)}</text>')
        out.append(f'<rect x="{left}" y="{y + 4}" width="{w:.1f}" height="{row_h - 9}" rx="3" fill="{color}"><title>{esc(name)}: {esc(fmt(value))}</title></rect>')
        out.append(f'<text class="lab" x="{left + w + 6:.1f}" y="{y + 15}">{esc(fmt(value))}</text>')
    out.append("</svg>")
    return "\n".join(out)


def legend(keys):
    items = []
    for k in keys:
        name, color = SERIES[k]
        name = name
        items.append(f'<span><svg width="12" height="12"><rect width="12" height="12" rx="2" fill="{color}"/></svg>{esc(name)}</span>')
    return '<div class="legend" aria-hidden="true">' + "".join(items) + "</div>"


# ---------------------------------------------------------------- tables

def table(head, rows, numeric_from=1):
    out = ['<div class="tablewrap"><table><thead><tr>']
    for i, h in enumerate(head):
        cls = ' class="n"' if i >= numeric_from else ""
        out.append(f"<th{cls}>{h}</th>")
    out.append("</tr></thead><tbody>")
    for row in rows:
        if isinstance(row, str):
            out.append(f'<tr class="sec"><td colspan="{len(head)}">{row}</td></tr>')
            continue
        out.append("<tr>")
        for i, cell in enumerate(row):
            cls = ' class="n"' if i >= numeric_from else ""
            out.append(f"<td{cls}>{cell}</td>")
        out.append("</tr>")
    out.append("</tbody></table></div>")
    return "".join(out)


def main():
    runs = load(sys.argv[1])
    agg = Agg(runs)
    template = open(sys.argv[2]).read()
    parts = {}
    values = {}

    rounds = sorted({r["round"] for r in runs})
    values["rounds"] = str(len(rounds))
    values["runs"] = f"{len(runs):,}"
    values["clock"] = f'{statistics.median(r["clock_ns"] for r in runs):.0f}'

    main_keys = ["cb-channel", "hydrant-port", "hydrant-follower"]

    # producer cost vs readers
    for mode, readers_list in (("block", [1, 2, 8, 32]), ("spin", [1, 2, 8])):
        series = []
        for k in main_keys:
            series.append((SERIES[k][0], SERIES[k][1], [agg.med("prod_mean", k, mode, n, 1100, 8300) for n in readers_list]))
        svg = grouped_bars([f"{n} reader{'s' if n > 1 else ''}" for n in readers_list], series, ns, "ns per message")
        parts[f"chart-producer-{mode}"] = svg

    # latency p50 / p99 at 8,300 msg/s, 1,100 B, spin and block
    for mode, readers_list in (("spin", [1, 2, 8]),):
        for q in ("p50", "p99"):
            series = []
            for k in main_keys:
                series.append((SERIES[k][0], SERIES[k][1], [agg.med(f"lat_{q}", k, mode, n, 1100, 8300) for n in readers_list]))
            parts[f"chart-latency-{mode}-{q}"] = grouped_bars(
                [f"{n} reader{'s' if n > 1 else ''}" for n in readers_list], series, ns, f"{q} latency")

    # by size at 8,300 msg/s, 1 reader, spin: one panel per size, each on its own scale
    for name, metric, title in (("latency-size-p50", "lat_p50", "median latency"),
                                ("latency-size-p99", "lat_p99", "p99 latency"),
                                ("producer-size", "prod_mean", "ns per message")):
        panels = []
        for s in SIZES:
            series = [(SERIES[k][0], SERIES[k][1], [agg.med(metric, k, "spin", 1, s, 8300)]) for k in main_keys]
            svg = grouped_bars([size_text(s)], series, ns, title, height=210, width=260)
            panels.append(f'<div class="scroll">{svg}</div>')
        parts[f"chart-{name}"] = '<div class="grid4">' + "".join(panels) + "</div>"

    # throughput per reader at saturation, small multiples by size
    panels = []
    for s in SIZES:
        series = []
        for k in main_keys:
            series.append((SERIES[k][0], SERIES[k][1], [agg.med("delivered", k, "spin", n, s, 0) for n in (1, 2, 8)]))
        svg = grouped_bars(["1 reader", "2 readers", "8 readers"], series, rate_short,
                           f"{size_text(s)}: msg/s each reader read", height=240, width=480)
        panels.append(f'<div class="scroll">{svg}</div>')
    parts["chart-throughput"] = '<div class="gridw">' + "".join(panels) + "</div>"

    # sleeping readers' latency: one panel per reader count, each on its own scale
    for q in ("p50", "p99"):
        panels = []
        for n in (1, 2, 8, 32):
            series = [(SERIES[k][0], SERIES[k][1], [agg.med(f"lat_{q}", k, "block", n, 1100, 8300)]) for k in main_keys]
            svg = grouped_bars([f"{n} reader{'s' if n > 1 else ''}"], series, ns, f"{q} latency", height=210, width=260)
            panels.append(f'<div class="scroll">{svg}</div>')
        parts[f"chart-latency-block-{q}"] = '<div class="grid4">' + "".join(panels) + "</div>"

    # full tables
    def full_table(mode, contenders, readers_list):
        rows = []
        head = ["contender", "readers", "producer mean", "producer p99", "latency p50", "p99", "p99.9", "msg/s each reader read", "lost"]
        for s in SIZES:
            for rate in RATES:
                rows.append(f"{size_text(s)}, {rate_label(rate)}")
                for k in contenders:
                    for n in readers_list:
                        if not agg.get(k, mode, n, s, rate):
                            continue
                        lo, hi, count = agg.spread("prod_mean", k, mode, n, s, rate)
                        loss = agg.med("loss", k, mode, n, s, rate)
                        rows.append([
                            NAMES[k], str(n),
                            f'{ns(agg.med("prod_mean", k, mode, n, s, rate))} <span class="pnote">({ns(lo)}–{ns(hi)})</span>',
                            ns(agg.med("prod_p99", k, mode, n, s, rate)),
                            ns(agg.med("lat_p50", k, mode, n, s, rate)),
                            ns(agg.med("lat_p99", k, mode, n, s, rate)),
                            ns(agg.med("lat_p999", k, mode, n, s, rate)),
                            rate_text(agg.med("delivered", k, mode, n, s, rate)),
                            "0" if loss < 1e-6 else f"{loss * 100:.2f} %",
                        ])
        return table(head, rows, numeric_from=1)

    parts["table-spin"] = full_table("spin", ["cb-channel", "cb-arrayqueue", "hydrant-port", "hydrant-follower"], [1, 2, 8])
    parts["table-block"] = full_table("block", ["cb-channel", "hydrant-port", "hydrant-follower"], [1, 2, 8, 32])
    parts["table-shaq"] = full_table_shaq(agg)
    # the other in-process broadcasts, against crossbeam and hydrant's reader thread; block for disruptor is a 50 µs sleep between polls
    parts["table-inproc-spin"] = full_table("spin", ["cb-channel", "hydrant-port"] + INPROC, [1, 2, 8])
    parts["table-inproc-block"] = full_table("block", ["cb-channel", "hydrant-port"] + INPROC, [1, 2, 8, 32])
    # the other cross-process fan-outs, against hydrant's and shaq's reader processes
    parts["table-ipc-spin"] = full_table("spin", ["hydrant-follower", "shaq-process"] + IPC, [1, 2, 8])
    parts["table-ipc-block"] = full_table("block", ["hydrant-follower", "shaq-process"] + IPC, [1, 2, 8, 32])

    # stalled reader
    rows = []
    for k, lossless in [("cb-channel", False), ("cb-channel", True), ("cb-arrayqueue", False), ("hydrant-port", False),
                        ("hydrant-follower", False), ("shaq-thread", False), ("shaq-process", False),
                        ("tokio-broadcast", False), ("disruptor", False), ("disruptor", True), ("bus", False), ("bus", True),
                        ("iceoryx2", False), ("iceoryx2", True), ("iceoryx2-overflow", False), ("uds", False), ("uds", True)]:
        raw = agg.raw.get((k, "spin", 2, 1100, 8300, lossless, True))
        if not raw:
            continue
        def med(f):
            return statistics.median(f(r) for r in raw)
        name = SHORT[k] if k in SHORT else NAMES[k]
        if k in PUBLISH:
            name += ", waits" if lossless else ", drops"
        rows.append([
            name,
            ns(med(lambda r: r["producer"]["max"])),
            f'{med(lambda r: r["per_reader"][0]["missed"]):,.0f}',
            ns(med(lambda r: r["per_reader"][0]["lat"]["p999"])),
            f'{med(lambda r: r["per_reader"][1]["missed"]):,.0f}',
            f'{med(lambda r: r["per_reader"][1]["lapped"]):,.0f}',
            ns(med(lambda r: r["per_reader"][1]["lat"]["max"])),
            f'{med(lambda r: r["sent"]):,.0f}',
        ])
    parts["table-stall"] = table(
        ["contender", "longest publish", "reader 1: missed", "reader 1: p99.9", "reader 2: missed",
         "reader 2: told lapped", "reader 2: oldest read", "sent"], rows)

    # single numbers for the prose
    def put(name, value):
        values[name] = value
    for k in ORDER:
        for mode in ("spin", "block"):
            for n in (1, 2, 8, 32):
                for s in SIZES:
                    for rate in RATES + CLIFF:
                        if not agg.get(k, mode, n, s, rate):
                            continue
                        base = f"{k}.{mode}.{n}.{s}.{rate}"
                        put(base + ".prod", ns(agg.med("prod_mean", k, mode, n, s, rate)))
                        put(base + ".p50", ns(agg.med("lat_p50", k, mode, n, s, rate)))
                        put(base + ".p99", ns(agg.med("lat_p99", k, mode, n, s, rate)))
                        put(base + ".p999", ns(agg.med("lat_p999", k, mode, n, s, rate)))
                        put(base + ".rate", rate_text(agg.med("delivered", k, mode, n, s, rate)))
                        put(base + ".loss", f'{agg.med("loss", k, mode, n, s, rate) * 100:.1f} %')

    # every contender on one scale, for the overview
    def label(k, mode):
        return NAMES[k] + ("" if mode == "spin" else "")
    for mode, n in (("spin", 1), ("spin", 8), ("block", 1), ("block", 8)):
        for metric, title, name in (("prod_mean", "producer, ns per message", "prod"), ("lat_p50", "median latency", "p50"),
                                    ("lat_p99", "p99 latency", "p99")):
            rows = [(NAMES[k], agg.med(metric, k, mode, n, 1100, 8300), k) for k in ORDER if not k.startswith("shaq")]
            parts[f"rank-{mode}-{n}-{name}"] = '<div class="scroll">' + hbars(
                [r for r in rows if r[1] is not None], ns,
                f"{title}: {n} reader{'s' if n > 1 else ''}, {mode}, 1,100 B at 8,300 msg/s") + "</div>"

    charts = []
    for mode, n, metric, title in (("spin", 8, "prod_mean", "producer, mean ns per message"),
                                   ("spin", 1, "lat_p50", "median latency"),
                                   ("spin", 8, "lat_p99", "p99 latency"),
                                   ("block", 8, "prod_mean", "producer, mean ns per message"),
                                   ("block", 8, "lat_p50", "median latency"),
                                   ("block", 32, "prod_mean", "producer, mean ns per message")):
        rows = [(SHORT[k], agg.med(metric, k, mode, n, 1100, 8300), k) for k in ORDER
                if not k.startswith("shaq") and not (mode == "block" and k == "disruptor")]
        readers = f"{n} reader{'s' if n > 1 else ''}"
        charts.append('<figure><div class="scroll">' + hbars(rows, ns, f"{title}: {readers}, {'spinning' if mode == 'spin' else 'sleeping'}") +
                      f'</div><figcaption>{readers}, readers {"spinning" if mode == "spin" else "sleeping"}, 1,100 B at 8,300 msg/s. Smallest first.</figcaption></figure>')
    parts["overview-charts"] = "".join(charts)

    # where a reader stops keeping up with 128 KiB messages
    rows = []
    for k in ("hydrant-follower", "hydrant-port", "cb-channel", "iceoryx2"):
        for rate in (8300, 60000, 80000, 90000, 100000, 0):
            got = agg.get(k, "spin", 2, 131072, rate)
            if not got:
                continue
            loss = agg.med("loss", k, "spin", 2, 131072, rate)
            rows.append([NAMES[k], rate_label(rate) if rate in (8300, 100000, 0) else f"{rate:,} msg/s",
                         rate_text(agg.med("achieved", k, "spin", 2, 131072, rate)),
                         rate_text(agg.med("delivered", k, "spin", 2, 131072, rate)),
                         "0" if loss < 1e-6 else f"{loss * 100:.1f} %",
                         ns(agg.med("lat_p50", k, "spin", 2, 131072, rate)),
                         ns(agg.med("prod_mean", k, "spin", 2, 131072, rate))])
    parts["table-cliff"] = table(["contender", "rate asked", "sent", "each reader read", "lost", "latency p50", "producer mean"], rows, numeric_from=2)

    parts["legend"] = legend(main_keys)
    stalled = agg.raw.get(("cb-channel", "spin", 2, 1100, 8300, True, True))
    if stalled:
        values["stall.block"] = ns(statistics.median(r["producer"]["max"] for r in stalled))

    out = template
    for name, html in parts.items():
        out = out.replace(f"<!--@{name}-->", html)
    missing = set(re.findall(r"\{\{([^}]+)\}\}", out)) - set(values)
    for name in missing:
        print(f"missing value: {name}", file=sys.stderr)
    out = re.sub(r"\{\{([^}]+)\}\}", lambda m: values.get(m.group(1), "??"), out)
    for name in re.findall(r"<!--@([^>]+)-->", out):
        print(f"missing part: {name}", file=sys.stderr)
    open(sys.argv[3], "w").write(out)


def full_table_shaq(agg):
    rows = []
    head = ["contender", "mode", "readers", "producer mean", "latency p50", "p99", "p99.9", "msg/s each reader read", "lost"]
    for s in SIZES:
        for rate in (8300, 0):
            rows.append(f"{size_text(s)}, {rate_label(rate)}")
            for k in ("shaq-thread", "shaq-process", "hydrant-port", "cb-channel"):
                for mode in ("spin", "block"):
                    for n in (1, 8):
                        if not agg.get(k, mode, n, s, rate):
                            continue
                        loss = agg.med("loss", k, mode, n, s, rate)
                        rows.append([
                            NAMES[k], mode, str(n),
                            ns(agg.med("prod_mean", k, mode, n, s, rate)),
                            ns(agg.med("lat_p50", k, mode, n, s, rate)),
                            ns(agg.med("lat_p99", k, mode, n, s, rate)),
                            ns(agg.med("lat_p999", k, mode, n, s, rate)),
                            rate_text(agg.med("delivered", k, mode, n, s, rate)),
                            "0" if loss < 1e-6 else f"{loss * 100:.2f} %",
                        ])
    return table(head, rows, numeric_from=3)


if __name__ == "__main__":
    main()
