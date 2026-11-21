# Copyright 2026 Couchbase, Inc.
# SPDX-License-Identifier: Apache-2.0
"""Writes docs/throughput.svg, latency.svg, cpu.svg, async-notify.svg and
async-notify-scaling.svg from the 1 KiB sweep and
the fio device limit in BENCHMARKS.md (16 flushers, 32 chunks, pinned to
NUMA node 1).
Run from the repository root: python3 tools/bench_charts.py"""

import math

THREADS = [1, 2, 4, 8, 16, 32, 64, 128, 256, 512, 1024, 2048]
LAT_THREADS = THREADS[:8]  # latency past 128 writers is queueing, so stop there
DURABLE_APS = [71e3, 84e3, 166e3, 311e3, 544e3, 831e3, 1164e3, 1590e3, 1913e3, 2188e3, 2147e3, 1946e3]
# Async notify (Append callbacks), 64 commits in flight per thread (bc1c167,
# jemalloc), one or ten records per commit; measured up to 256 threads.
NOTIFY_APS = [968e3, 1594e3, 2297e3, 2752e3, 2851e3, 3126e3, 3895e3, 3992e3, 4277e3, None, None, None]
NOTIFY_GBS = [1.80, 2.24, 2.88, 3.15, 3.12, 3.36, 4.15, 4.24, 4.53, None, None, None]
NOTIFY10_APS = [2751e3, 3457e3, 3943e3, 5290e3, 6003e3, 6100e3, 7335e3, 7574e3, 7570e3, None, None, None]
NOTIFY10_GBS = [3.26, 3.86, 4.26, 5.65, 6.38, 6.46, 7.75, 8.00, 7.99, None, None, None]
BATCH10_APS = [494e3, 609e3, 969e3, 1525e3, 2323e3, 3117e3, 3696e3, 4554e3, 5759e3, 6777e3, 6385e3, 6306e3]
DURABLE_GBS = [0.29, 0.34, 0.38, 0.64, 1.05, 1.53, 1.81, 2.08, 2.26, 2.45, 2.34, 2.09]  # bytes written, one record per commit
BATCH10_GBS = [0.61, 0.75, 1.17, 1.71, 2.59, 3.52, 4.06, 4.91, 6.14, 7.20, 6.76, 6.67]  # bytes written, ten records per commit
ASYNC_GBS = [3.21, 3.73, 5.58, 8.46, 8.47, 8.03, 8.07, 7.99, 7.65, 7.76, 8.06, 7.60]  # bytes written, appends never wait
LATENCY_US = {  # durable commit latency, one record per commit
    "p50": [13, 23, 23, 24, 27, 36, 52, 75],
    "p99": [33, 37, 38, 43, 49, 64, 94, 159],
    "p99.9": [43, 48, 50, 56, 81, 112, 117, 200],
}
BATCH10_LATENCY_US = {  # durable commit latency, ten records per commit
    "p50": [19, 31, 39, 50, 67, 104, 174, 269],
    "p99": [30, 57, 66, 93, 100, 144, 300, 514],
    "p99.9": [49, 105, 100, 142, 138, 171, 358, 701],
}
CORES = {  # CPU cores the whole process used (writers and flushers)
    "batch 1": [0.89, 1.62, 2.15, 3.75, 6.58, 11.13, 15.13, 17.75, 19.16, 18.19, 17.63, 16.51],
    "batch 10": [0.91, 1.42, 1.75, 2.51, 4.07, 6.33, 7.52, 9.38, 12.01, 14.35, 13.86, 16.01],
    "async": [1.50, 2.52, 4.60, 8.10, 12.14, 20.28, 23.97, 24.15, 23.33, 24.57, 26.97, 28.29],
}
CPU_US = {  # CPU microseconds per append
    "batch 1": [12.5, 19.2, 13.0, 12.1, 12.1, 13.4, 13.0, 11.2, 10.0, 8.3, 8.2, 8.5],
    "batch 10": [1.8, 2.3, 1.8, 1.6, 1.7, 2.0, 2.0, 2.1, 2.1, 2.1, 2.2, 2.5],
    "async": [0.5, 0.7, 0.9, 1.0, 1.5, 2.7, 3.1, 3.2, 3.2, 3.3, 3.5, 3.9],
}
# One record per commit, at bc1c167 with jemalloc: (threads, commits/s,
# p50 µs, cores, p99.9 µs). Blocking: WaitDurable per commit. Async notify:
# Append callbacks, 64 commits in flight per thread.
BLOCKING = [(1, 73e3, 12, 0.91, 39), (2, 85e3, 23, 1.63, 47), (4, 163e3, 23, 2.06, 56),
            (8, 305e3, 25, 3.71, 63), (16, 547e3, 27, 6.61, 66), (32, 838e3, 36, 11.18, 82),
            (64, 1194e3, 51, 14.97, 111), (128, 1592e3, 75, 17.72, 222),
            (256, 1883e3, 122, 18.75, 446), (512, 2164e3, 211, 18.03, 790)]
ASYNC_NOTIFY = [(1, 968e3, 32, 7.13, 135), (2, 1594e3, 47, 7.55, 193), (4, 2297e3, 75, 6.78, 241),
             (8, 2752e3, 138, 6.15, 439), (16, 2851e3, 279, 5.41, 894),
             (32, 3126e3, 559, 5.71, 1329), (64, 3895e3, 873, 7.69, 2038),
             (128, 3992e3, 1763, 8.74, 3640), (256, 4277e3, 3310, 10.18, 6643)]
BLOCKING_LABELS = {8, 32, 128, 512}
NUM_CPUS = 40  # logical CPUs the benchmark may run on
FIO_DSYNC_1M_GBS = 8.31  # 1 MiB O_DSYNC writes, 16 jobs
FIO_SYNC_4K_IOPS = 155e3  # 4 KiB synced writes, 64 jobs

STYLE = """<style>
.bg{fill:#fcfcfb}.t1{fill:#0b0b0b}.t2{fill:#52514e}.mu{fill:#898781}
.grid{stroke:#e4e3df}.axis{stroke:#898781}.ref{stroke:#52514e}
.s1{fill:#2a78d6}.s2{fill:#eb6834}.s3{fill:#1baf7a}.s4{fill:#eda100}.s5{fill:#e87ba4}
.l1{stroke:#2a78d6}.l2{stroke:#eb6834}.l3{stroke:#1baf7a}.l4{stroke:#eda100}.l5{stroke:#e87ba4}.ln{fill:none}
@media (prefers-color-scheme:dark){
.bg{fill:#1a1a19}.t1{fill:#f0efec}.t2{fill:#c3c2b7}.grid{stroke:#383835}.ref{stroke:#c3c2b7}
.s1{fill:#3987e5}.s2{fill:#d95926}.s3{fill:#199e70}.s4{fill:#c98500}.s5{fill:#d55181}
.l1{stroke:#3987e5}.l2{stroke:#d95926}.l3{stroke:#199e70}.l4{stroke:#c98500}.l5{stroke:#d55181}}
text{font-family:-apple-system,"Segoe UI",Helvetica,Arial,sans-serif}
</style>"""


def nice_max(v):
    mag = 10 ** math.floor(math.log10(v))
    for m in (1, 2, 2.5, 3, 5, 10):
        if v <= m * mag:
            return m * mag


def fmt(v, unit):
    if unit == "count":
        if v == 0:
            return "0"
        if v >= 1e6:
            return f"{v / 1e6:g}M"
        return f"{v / 1e3:g}k"
    return f"{v:g}"


def marker(shape, x, y, cls):
    if shape == "circle":
        return f'<circle class="{cls}" cx="{x:.1f}" cy="{y:.1f}" r="4"/>'
    if shape == "down":
        return (f'<path class="{cls}" d="M{x:.1f},{y + 5:.1f} L{x + 5:.1f},{y - 4:.1f} '
                f'L{x - 5:.1f},{y - 4:.1f} Z"/>')
    if shape == "triangle":
        return (f'<path class="{cls}" d="M{x:.1f},{y - 5:.1f} L{x + 5:.1f},{y + 4:.1f} '
                f'L{x - 5:.1f},{y + 4:.1f} Z"/>')
    if shape == "square":
        return f'<rect class="{cls}" x="{x - 4:.1f}" y="{y - 4:.1f}" width="8" height="8" rx="1"/>'
    return (f'<path class="{cls}" d="M{x:.1f},{y - 5:.1f} L{x + 5:.1f},{y:.1f} '
            f'L{x:.1f},{y + 5:.1f} L{x - 5:.1f},{y:.1f} Z"/>')


def panel(x0, y0, w, h, title, subtitle, series, unit, refs=(), threads=THREADS,
          mid_label=None):
    """series: (name, values, class, marker). refs: (value, label) lines.
    A series that stops early is labelled right of its last point, or, with
    mid_label "above" or "below", by its middle point, where another line
    ends beside it; with "legend" it is left to the legend."""
    out = [f'<text class="t1" x="{x0}" y="{y0 - 34}" font-size="15" font-weight="600">{title}</text>',
           f'<text class="t2" x="{x0}" y="{y0 - 16}" font-size="12">{subtitle}</text>']
    top = nice_max(max([max(x for x in v if x is not None) for _, v, _, _ in series] +
                       [r for r, _ in refs]))
    xs = [x0 + w * i / (len(threads) - 1) for i in range(len(threads))]

    def y(v):
        return y0 + h - h * v / top

    for k in range(6):  # five intervals: round steps for every nice_max
        v = top * k / 5
        out.append(f'<line class="grid" x1="{x0}" x2="{x0 + w}" y1="{y(v):.1f}" y2="{y(v):.1f}" stroke-width="1"/>')
        out.append(f'<text class="mu" x="{x0 - 8}" y="{y(v) + 4:.1f}" font-size="11" text-anchor="end">{fmt(v, unit)}</text>')
    out.append(f'<line class="axis" x1="{x0}" x2="{x0 + w}" y1="{y0 + h}" y2="{y0 + h}" stroke-width="1"/>')
    for x, t in zip(xs, threads):
        out.append(f'<text class="mu" x="{x:.1f}" y="{y0 + h + 18}" font-size="11" text-anchor="middle">{t}</text>')
    out.append(f'<text class="t2" x="{x0 + w / 2}" y="{y0 + h + 38}" font-size="12" text-anchor="middle">writer threads</text>')
    for value, label in refs:
        out.append(f'<line class="ref" x1="{x0}" x2="{x0 + w}" y1="{y(value):.1f}" y2="{y(value):.1f}" '
                   f'stroke-width="1.5" stroke-dasharray="5 4"/>')
        out.append(f'<line class="ref" x1="{x0 + 8}" x2="{x0 + 32}" y1="{y0 + 16}" y2="{y0 + 16}" '
                   f'stroke-width="1.5" stroke-dasharray="5 4"/>')
        out.append(f'<text class="t2" x="{x0 + 38}" y="{y0 + 20}" font-size="11">{label}</text>')
    for name, vals, cls, shape in series:
        known = [(x, v) for x, v in zip(xs, vals) if v is not None]
        pts = " ".join(f"{x:.1f},{y(v):.1f}" for x, v in known)
        out.append(f'<polyline class="ln {cls.replace("s", "l")}" points="{pts}" stroke-width="2" stroke-linejoin="round"/>')
        out += [marker(shape, x, y(v), cls) for x, v in known]
    if len(series) > 1:
        # End labels, pushed at least 15px apart so they never overlap.
        full = [(name, vals) for name, vals, _, _ in series if vals[-1] is not None]
        ends = sorted((y(vals[-1]), name) for name, vals in full)
        last = -1e9
        for ly, name in ends:
            ly = max(ly, last + 15)
            last = ly
            out.append(f'<text class="t1" x="{xs[-1] + 10:.1f}" y="{ly + 4:.1f}" font-size="12">{name}</text>')
        for name, vals, _, _ in series:
            if vals[-1] is None:
                known = [k for k, v in enumerate(vals) if v is not None]
                if mid_label == "legend":
                    continue
                if mid_label:
                    i = known[len(known) // 2 - 1]
                    dy = -12 if mid_label == "above" else 20
                    out.append(f'<text class="t1" x="{xs[i]:.1f}" y="{y(vals[i]) + dy:.1f}" '
                               f'font-size="12" text-anchor="middle">{name}</text>')
                else:
                    i = known[-1]
                    out.append(f'<text class="t1" x="{xs[i] + 10:.1f}" y="{y(vals[i]) + 4:.1f}" '
                               f'font-size="12">{name}</text>')
    return out


def xy_panel(x0, y0, w, h, title, subtitle, series, col, xmax, ymax):
    """series: (name, points, class, marker); points are BLOCKING-shaped
    tuples, x is commits/s and y is point[col]. Each point is labelled with
    its writer count."""
    out = [f'<text class="t1" x="{x0}" y="{y0 - 34}" font-size="15" font-weight="600">{title}</text>',
           f'<text class="t2" x="{x0}" y="{y0 - 16}" font-size="12">{subtitle}</text>']

    def X(v):
        return x0 + w * v / xmax

    def Y(v):
        return y0 + h - h * v / ymax

    for k in range(6):
        v = ymax * k / 5
        out.append(f'<line class="grid" x1="{x0}" x2="{x0 + w}" y1="{Y(v):.1f}" y2="{Y(v):.1f}" stroke-width="1"/>')
        out.append(f'<text class="mu" x="{x0 - 8}" y="{Y(v) + 4:.1f}" font-size="11" text-anchor="end">{v:g}</text>')
        xv = xmax * k / 5
        out.append(f'<text class="mu" x="{X(xv):.1f}" y="{y0 + h + 18}" font-size="11" '
                   f'text-anchor="middle">{fmt(xv, "count")}</text>')
    out.append(f'<line class="axis" x1="{x0}" x2="{x0 + w}" y1="{y0 + h}" y2="{y0 + h}" stroke-width="1"/>')
    out.append(f'<text class="t2" x="{x0 + w / 2}" y="{y0 + h + 38}" font-size="12" '
               f'text-anchor="middle">durable commits per second</text>')
    for name, pts, cls, shape in series:
        line = " ".join(f"{X(p[1]):.1f},{Y(p[col]):.1f}" for p in pts)
        out.append(f'<polyline class="ln {cls.replace("s", "l")}" points="{line}" stroke-width="2" stroke-linejoin="round"/>')
        above = cls == "s4"
        for p in pts:
            out.append(marker(shape, X(p[1]), Y(p[col]), cls))
            # Callbacks to the right of their points, blocking to the left,
            # so the two lines' labels never meet.
            if above:
                out.append(f'<text class="mu" x="{X(p[1]) + 8:.1f}" y="{Y(p[col]) + 4:.1f}" '
                           f'font-size="10">{p[0]}</text>')
            elif p[0] in BLOCKING_LABELS:
                out.append(f'<text class="mu" x="{X(p[1]) - 8:.1f}" y="{Y(p[col]) - 4:.1f}" '
                           f'font-size="10" text-anchor="end">{p[0]}</text>')
    return out


def async_notify_chart():
    blk = ("blocking: one thread per commit", BLOCKING, "s1", "circle")
    # Up to 32 threads: past that p50 is milliseconds and flattens the rest.
    cbk = ("async notify: 64 commits in flight per thread",
           [p for p in ASYNC_NOTIFY if p[0] <= 32], "s4", "triangle")
    body = xy_panel(70, 100, 330, 210, "Commit latency, p50 (µs)",
                    "1 KiB records, one per commit; labels are threads",
                    [blk, cbk], 2, 3.5e6, 600)
    body += xy_panel(560, 100, 330, 210, "Commit latency, p99.9 (µs)", "the same runs",
                     [blk, cbk], 4, 3.5e6, 1500)
    body += legend(70, 30, [blk, cbk])
    open("docs/async-notify.svg", "w").write(
        svg(980, 380, body, "p50 and p99.9 commit latency against commits per second, "
            "for blocking commits and for async notify"))


def async_notify_scaling_chart():
    threads = [p[0] for p in BLOCKING]
    by = {p[0]: p for p in ASYNC_NOTIFY}

    def col(points, k):
        return [points[t][k] if t in points else None for t in threads]

    blk_by = {p[0]: p for p in BLOCKING}
    blk = ("blocking", "s1", "circle")
    cbk = ("async notify", "s4", "triangle")
    body = panel(70, 100, 330, 210, "Durable commits per second",
                 "1 KiB records, one per commit; async notify: 64 in flight per thread",
                 [(blk[0], col(blk_by, 1), blk[1], blk[2]), (cbk[0], col(by, 1), cbk[1], cbk[2])],
                 "count", threads=threads)
    body += panel(560, 100, 330, 210, "CPU cores used", "writers and flushers, the same runs",
                  [(blk[0], col(blk_by, 3), blk[1], blk[2]), (cbk[0], col(by, 3), cbk[1], cbk[2])],
                  "", threads=threads)
    body += legend(70, 30, [(blk[0], [], blk[1], blk[2]), (cbk[0], [], cbk[1], cbk[2])])
    open("docs/async-notify-scaling.svg", "w").write(
        svg(980, 380, body, "Durable commits per second and CPU cores by threads, "
            "for blocking commits and for async notify"))


def legend(x, y, series):
    out = []
    for name, _, cls, shape in series:
        out.append(marker(shape, x, y, cls))
        out.append(f'<text class="t2" x="{x + 10}" y="{y + 4}" font-size="12">{name}</text>')
        x += 24 + 7 * len(name)
    return out


def svg(w, h, body, label):
    return (f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 {w} {h}" width="{w}" height="{h}" '
            f'role="img" aria-label="{label}">\n{STYLE}\n<rect class="bg" width="{w}" height="{h}" rx="8"/>\n'
            + "\n".join(body) + "\n</svg>\n")


def main():
    b1 = ("batch 1", "s1", "circle")
    b10 = ("batch 10", "s2", "square")
    asy = ("async", "s3", "diamond")
    cbk = ("async notify, batch 1", "s4", "triangle")
    cbk10 = ("async notify, batch 10", "s5", "down")

    def ser(spec, vals):
        return (spec[0], vals, spec[1], spec[2])

    body = panel(70, 100, 330, 210, "Durable appends per second",
                 "1 KiB records; async notify: 64 commits in flight per thread",
                 [ser(b10, BATCH10_APS), ser(b1, DURABLE_APS), ser(cbk, NOTIFY_APS),
                  ser(cbk10, NOTIFY10_APS)], "count",
                 [(FIO_SYNC_4K_IOPS, "device limit: 155k synced 4 KiB writes/s (fio)")],
                 mid_label="legend")
    body += panel(560, 100, 330, 210, "Bytes written per second (GB/s)", "the same runs, and async appends",
                  [ser(asy, ASYNC_GBS), ser(b10, BATCH10_GBS), ser(b1, DURABLE_GBS),
                   ser(cbk, NOTIFY_GBS), ser(cbk10, NOTIFY10_GBS)], "",
                  [(FIO_DSYNC_1M_GBS, "device limit: 8.3 GB/s of O_DSYNC writes (fio)")],
                  mid_label="legend")
    body += legend(70, 30, [ser(b1, []), ser(b10, []), ser(asy, []), ser(cbk, []),
                            ser(cbk10, [])])
    open("docs/throughput.svg", "w").write(
        svg(980, 380, body, "Durable appends per second, and bytes written per second against the device limit, by writer threads"))

    def pct(lat):
        return [("p50", lat["p50"], "s1", "circle"), ("p99", lat["p99"], "s2", "square"),
                ("p99.9", lat["p99.9"], "s3", "diamond")]

    body = panel(70, 100, 330, 210, "Commit latency, 1 record (µs)", "1 KiB records, append to durable",
                 pct(LATENCY_US), "", threads=LAT_THREADS)
    body += panel(560, 100, 330, 210, "Commit latency, 10 records (µs)", "1 KiB records, append to durable",
                  pct(BATCH10_LATENCY_US), "", threads=LAT_THREADS)
    body += legend(760, 30, pct(LATENCY_US))
    open("docs/latency.svg", "w").write(
        svg(980, 380, body, "Durable commit latency p50, p99 and p99.9 at one and ten records per commit, by writer threads"))

def cpu_chart():
    def modes(table):
        return [("batch 1", table["batch 1"], "s1", "circle"),
                ("batch 10", table["batch 10"], "s2", "square"),
                ("async", table["async"], "s3", "diamond")]

    body = panel(70, 100, 330, 210, "CPU cores used", "writers and flushers, 1 KiB records",
                 modes(CORES), "", [(NUM_CPUS, f"CPU limit: {NUM_CPUS} logical CPUs")])
    body += panel(560, 100, 330, 210, "CPU per append (µs)", "the same runs",
                  modes(CPU_US), "")
    body += legend(640, 30, modes(CORES))
    open("docs/cpu.svg", "w").write(
        svg(980, 380, body, "CPU cores used and CPU microseconds per append, by writer threads"))


if __name__ == "__main__":
    main()
    cpu_chart()
    async_notify_chart()
    async_notify_scaling_chart()
