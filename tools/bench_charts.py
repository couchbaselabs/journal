# Copyright 2026 Couchbase, Inc.
# SPDX-License-Identifier: Apache-2.0
"""Writes docs/throughput.svg and docs/latency.svg from the 1 KiB sweep and
the fio device limit in BENCHMARKS.md (16 flushers, 32 chunks, pinned to
one NUMA node).
Run from the repository root: python3 tools/bench_charts.py"""

import math

THREADS = [1, 2, 4, 8, 16, 32, 64, 128, 256, 512, 1024, 2048]
LAT_THREADS = THREADS[:8]  # latency past 128 writers is queueing, so stop there
DURABLE_APS = [72e3, 84e3, 163e3, 306e3, 540e3, 841e3, 1177e3, 1548e3, 2003e3, 2181e3, 2174e3, 1961e3]
BATCH10_APS = [482e3, 618e3, 970e3, 1483e3, 2280e3, 3060e3, 3720e3, 4589e3, 5840e3, 6760e3, 6406e3, 6434e3]
DURABLE_GBS = [0.30, 0.34, 0.37, 0.62, 1.04, 1.57, 1.84, 2.03, 2.37, 2.44, 2.37, 2.11]  # bytes written, one record per commit
BATCH10_GBS = [0.59, 0.76, 1.18, 1.67, 2.55, 3.45, 4.09, 4.95, 6.23, 7.18, 6.79, 6.80]  # bytes written, ten records per commit
ASYNC_GBS = [3.40, 3.43, 4.84, 7.90, 7.88, 7.92, 7.75, 8.20, 8.15, 8.09, 7.94, 7.79]  # bytes written, appends never wait
LATENCY_US = {  # durable commit latency, one record per commit
    "p50": [13, 23, 23, 25, 27, 35, 51, 76],
    "p99": [25, 38, 39, 45, 51, 68, 110, 181],
    "p99.9": [80, 83, 85, 93, 100, 118, 145, 247],
}
BATCH10_LATENCY_US = {  # durable commit latency, ten records per commit
    "p50": [19, 30, 39, 50, 68, 105, 173, 267],
    "p99": [30, 49, 83, 118, 118, 153, 297, 510],
    "p99.9": [88, 92, 121, 162, 158, 183, 355, 704],
}
FIO_DSYNC_1M_GBS = 8.31  # 1 MiB O_DSYNC writes, 16 jobs
FIO_SYNC_4K_IOPS = 155e3  # 4 KiB synced writes, 64 jobs

STYLE = """<style>
.bg{fill:#fcfcfb}.t1{fill:#0b0b0b}.t2{fill:#52514e}.mu{fill:#898781}
.grid{stroke:#e4e3df}.axis{stroke:#898781}.ref{stroke:#52514e}
.s1{fill:#2a78d6}.s2{fill:#eb6834}.s3{fill:#1baf7a}
.l1{stroke:#2a78d6}.l2{stroke:#eb6834}.l3{stroke:#1baf7a}.ln{fill:none}
@media (prefers-color-scheme:dark){
.bg{fill:#1a1a19}.t1{fill:#f0efec}.t2{fill:#c3c2b7}.grid{stroke:#383835}.ref{stroke:#c3c2b7}
.s1{fill:#3987e5}.s2{fill:#d95926}.s3{fill:#199e70}
.l1{stroke:#3987e5}.l2{stroke:#d95926}.l3{stroke:#199e70}}
text{font-family:-apple-system,"Segoe UI",Helvetica,Arial,sans-serif}
</style>"""


def nice_max(v):
    mag = 10 ** math.floor(math.log10(v))
    for m in (1, 2, 2.5, 5, 10):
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
    if shape == "square":
        return f'<rect class="{cls}" x="{x - 4:.1f}" y="{y - 4:.1f}" width="8" height="8" rx="1"/>'
    return (f'<path class="{cls}" d="M{x:.1f},{y - 5:.1f} L{x + 5:.1f},{y:.1f} '
            f'L{x:.1f},{y + 5:.1f} L{x - 5:.1f},{y:.1f} Z"/>')


def panel(x0, y0, w, h, title, subtitle, series, unit, refs=(), threads=THREADS):
    """series: (name, values, class, marker). refs: (value, label) lines."""
    out = [f'<text class="t1" x="{x0}" y="{y0 - 34}" font-size="15" font-weight="600">{title}</text>',
           f'<text class="t2" x="{x0}" y="{y0 - 16}" font-size="12">{subtitle}</text>']
    top = nice_max(max([max(v) for _, v, _, _ in series] + [r for r, _ in refs]))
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
        pts = " ".join(f"{x:.1f},{y(v):.1f}" for x, v in zip(xs, vals))
        out.append(f'<polyline class="ln {cls.replace("s", "l")}" points="{pts}" stroke-width="2" stroke-linejoin="round"/>')
        out += [marker(shape, x, y(v), cls) for x, v in zip(xs, vals)]
    if len(series) > 1:
        # End labels, pushed at least 15px apart so they never overlap.
        ends = sorted((y(vals[-1]), name) for name, vals, _, _ in series)
        last = -1e9
        for ly, name in ends:
            ly = max(ly, last + 15)
            last = ly
            out.append(f'<text class="t1" x="{xs[-1] + 10:.1f}" y="{ly + 4:.1f}" font-size="12">{name}</text>')
    return out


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

    def ser(spec, vals):
        return (spec[0], vals, spec[1], spec[2])

    body = panel(70, 100, 330, 210, "Durable appends per second", "1 KiB records, each commit waits for durability",
                 [ser(b10, BATCH10_APS), ser(b1, DURABLE_APS)], "count",
                 [(FIO_SYNC_4K_IOPS, "device limit: 155k synced 4 KiB writes/s (fio)")])
    body += panel(560, 100, 330, 210, "Bytes written per second (GB/s)", "the same runs, and async appends",
                  [ser(asy, ASYNC_GBS), ser(b10, BATCH10_GBS), ser(b1, DURABLE_GBS)], "",
                  [(FIO_DSYNC_1M_GBS, "device limit: 8.3 GB/s of O_DSYNC writes (fio)")])
    body += legend(640, 30, [ser(b1, []), ser(b10, []), ser(asy, [])])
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

if __name__ == "__main__":
    main()
