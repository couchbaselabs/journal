# Copyright 2026 Couchbase, Inc.
# SPDX-License-Identifier: Apache-2.0
"""Writes docs/throughput.svg and docs/latency.svg from the 1 KiB sweep in
BENCHMARKS.md. Run from the repository root: python3 tools/bench_charts.py"""

import math

THREADS = [1, 2, 4, 8, 16, 32, 64, 128]
DURABLE_APS = [64e3, 82e3, 151e3, 264e3, 417e3, 576e3, 692e3, 737e3]
ASYNC_APS = [2.97e6, 2.64e6, 2.03e6, 2.92e6, 3.61e6, 4.14e6, 5.77e6, 4.99e6]
LATENCY_US = {  # durable commit latency
    "p50": [13, 22, 25, 27, 35, 52, 89, 169],
    "p99": [79, 67, 56, 61, 75, 100, 141, 262],
    "p99.9": [110, 148, 107, 100, 172, 171, 167, 291],
}

STYLE = """<style>
.bg{fill:#fcfcfb}.t1{fill:#0b0b0b}.t2{fill:#52514e}.mu{fill:#898781}
.grid{stroke:#e4e3df}.axis{stroke:#898781}
.s1{fill:#2a78d6}.s2{fill:#eb6834}.s3{fill:#1baf7a}
.l1{stroke:#2a78d6}.l2{stroke:#eb6834}.l3{stroke:#1baf7a}.ln{fill:none}
@media (prefers-color-scheme:dark){
.bg{fill:#1a1a19}.t1{fill:#f0efec}.t2{fill:#c3c2b7}.grid{stroke:#383835}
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
    if unit == "M":
        return f"{v / 1e6:g}M"
    if unit == "k":
        return f"{v / 1e6:g}M" if v >= 1e6 else f"{v / 1e3:g}k"
    return f"{v:g}"


def marker(shape, x, y, cls):
    if shape == "circle":
        return f'<circle class="{cls}" cx="{x:.1f}" cy="{y:.1f}" r="4"/>'
    if shape == "square":
        return f'<rect class="{cls}" x="{x - 4:.1f}" y="{y - 4:.1f}" width="8" height="8" rx="1"/>'
    return (f'<path class="{cls}" d="M{x:.1f},{y - 5:.1f} L{x + 5:.1f},{y:.1f} '
            f'L{x:.1f},{y + 5:.1f} L{x - 5:.1f},{y:.1f} Z"/>')


def panel(x0, y0, w, h, title, series, unit, ylabel):
    """series: list of (name, values, css class, marker shape)."""
    out = [f'<text class="t1" x="{x0}" y="{y0 - 34}" font-size="15" font-weight="600">{title}</text>',
           f'<text class="t2" x="{x0}" y="{y0 - 16}" font-size="12">{ylabel}</text>']
    top = nice_max(max(max(v) for _, v, _, _ in series))
    xs = [x0 + w * i / (len(THREADS) - 1) for i in range(len(THREADS))]

    def y(v):
        return y0 + h - h * v / top

    for k in range(5):
        v = top * k / 4
        out.append(f'<line class="grid" x1="{x0}" x2="{x0 + w}" y1="{y(v):.1f}" y2="{y(v):.1f}" stroke-width="1"/>')
        out.append(f'<text class="mu" x="{x0 - 8}" y="{y(v) + 4:.1f}" font-size="11" text-anchor="end">{fmt(v, unit)}</text>')
    out.append(f'<line class="axis" x1="{x0}" x2="{x0 + w}" y1="{y0 + h}" y2="{y0 + h}" stroke-width="1"/>')
    for x, t in zip(xs, THREADS):
        out.append(f'<text class="mu" x="{x:.1f}" y="{y0 + h + 18}" font-size="11" text-anchor="middle">{t}</text>')
    out.append(f'<text class="t2" x="{x0 + w / 2}" y="{y0 + h + 38}" font-size="12" text-anchor="middle">writer threads</text>')
    for name, vals, cls, shape in series:
        pts = " ".join(f"{x:.1f},{y(v):.1f}" for x, v in zip(xs, vals))
        out.append(f'<polyline class="ln {cls.replace("s", "l")}" points="{pts}" stroke-width="2" stroke-linejoin="round"/>')
        out += [marker(shape, x, y(v), cls) for x, v in zip(xs, vals)]
        if len(series) > 1:
            out.append(f'<text class="t1" x="{xs[-1] + 10:.1f}" y="{y(vals[-1]) + 4:.1f}" font-size="12">{name}</text>')
        else:
            out.append(f'<text class="t1" x="{xs[-1]:.1f}" y="{y(vals[-1]) - 12:.1f}" font-size="12" '
                       f'text-anchor="end">{fmt(vals[-1], unit)}</text>')
    return out


def svg(w, h, body, label):
    return (f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 {w} {h}" width="{w}" height="{h}" '
            f'role="img" aria-label="{label}">\n{STYLE}\n<rect class="bg" width="{w}" height="{h}" rx="8"/>\n'
            + "\n".join(body) + "\n</svg>\n")


def main():
    body = panel(70, 70, 300, 200, "Durable commits per second", [("durable", DURABLE_APS, "s1", "circle")], "k",
                 "1 KiB records, each append waits for durability")
    body += panel(500, 70, 300, 200, "Async appends per second", [("async", ASYNC_APS, "s1", "circle")], "M",
                  "1 KiB records, appends never wait")
    open("docs/throughput.svg", "w").write(svg(860, 340, body, "Durable and async appends per second by writer threads"))

    series = [("p50", LATENCY_US["p50"], "s1", "circle"), ("p99", LATENCY_US["p99"], "s2", "square"),
              ("p99.9", LATENCY_US["p99.9"], "s3", "diamond")]
    body = panel(70, 70, 600, 220, "Durable commit latency (µs)", series, "",
                 "1 KiB records, from append to durable")
    legend_x = 70
    for name, _, cls, shape in series:
        body.append(marker(shape, legend_x + 360, 44, cls))
        body.append(f'<text class="t2" x="{legend_x + 370}" y="48" font-size="12">{name}</text>')
        legend_x += 70
    open("docs/latency.svg", "w").write(svg(760, 360, body, "Durable commit latency p50, p99 and p99.9 by writer threads"))


if __name__ == "__main__":
    main()
