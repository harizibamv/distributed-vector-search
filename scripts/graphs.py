"""Draws the graphs of docs/RESULTS.md from the JSON files that the load generator writes.

usage: python scripts/graphs.py docs/results
"""
import json
import math
import pathlib
import sys

W, H, LEFT, RIGHT, TOP, BOTTOM = 720, 400, 64, 110, 64, 52
SURFACE, INK, MUTED, GRID = "#ffffff", "#191919", "#666666", "#e6e6e6"
SERIES = ["#257de0", "#f47230", "#00b894"]


class Chart:
    def __init__(self, title, subtitle, xlabel, x, y, xticks, yticks, logx=False, logy=False):
        self.x, self.y, self.logx, self.logy = x, y, logx, logy
        self.out = [
            f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 {W} {H}" font-family="system-ui, sans-serif" font-size="12">',
            f'<title>{title}</title><rect width="{W}" height="{H}" fill="{SURFACE}"/>',
            f'<text x="16" y="24" font-size="15" font-weight="600" fill="{INK}">{title}</text>',
            f'<text x="16" y="42" fill="{MUTED}">{subtitle}</text>',
        ]
        for v, label in yticks:
            py = self.py(v)
            self.out.append(f'<line x1="{LEFT}" x2="{W - RIGHT}" y1="{py:.1f}" y2="{py:.1f}" stroke="{GRID}"/>')
            self.text(LEFT - 8, py + 4, label, "end", MUTED)
        for v, label in xticks:
            self.text(self.px(v), H - BOTTOM + 20, label, "middle", MUTED)
        self.text((LEFT + W - RIGHT) / 2, H - 10, xlabel, "middle", MUTED)

    @staticmethod
    def part(v, lo, hi, log):
        return (math.log(v / lo) / math.log(hi / lo)) if log else (v - lo) / (hi - lo)

    def px(self, v):
        return LEFT + self.part(v, *self.x, self.logx) * (W - LEFT - RIGHT)

    def py(self, v):
        return H - BOTTOM - self.part(v, *self.y, self.logy) * (H - TOP - BOTTOM)

    def text(self, x, y, s, anchor="start", colour=INK):
        self.out.append(f'<text x="{x:.1f}" y="{y:.1f}" text-anchor="{anchor}" fill="{colour}">{s}</text>')

    def line(self, points, colour):
        at = [(self.px(x), self.py(y)) for x, y in points]
        d = " ".join(f"{x:.1f},{y:.1f}" for x, y in at)
        self.out.append(f'<polyline points="{d}" fill="none" stroke="{colour}" stroke-width="2" stroke-linejoin="round" stroke-linecap="round"/>')
        for x, y in at:
            self.out.append(f'<circle cx="{x:.1f}" cy="{y:.1f}" r="4.5" fill="{colour}" stroke="{SURFACE}" stroke-width="2"/>')
        return at

    def save(self, path):
        path.write_text("\n".join(self.out + ["</svg>", ""]), encoding="utf-8", newline="\n")


def ticks(lo, hi):
    """Round values for a logarithmic axis."""
    out, p = [], 10 ** math.floor(math.log10(lo))
    while p <= hi:
        out += [(p * m, f"{p * m:g}") for m in (1, 2, 5) if lo <= p * m <= hi]
        p *= 10
    return out


def free_spot(x, y, width, points, used):
    """Returns the place for a label beside a point that touches no line and no other label."""
    inked = [(ax + (bx - ax) * i / 40, ay + (by - ay) * i / 40) for (ax, ay), (bx, by) in zip(points, points[1:]) for i in range(41)]
    spots = [(x - width / 2, y + 20), (x - width - 10, y + 4), (x + 10, y + 4), (x - width / 2, y - 12)]
    for sx, sy in spots:
        box = (sx - 2, sy - 11, sx + width + 2, sy + 3)
        clear = all(not (box[0] < px < box[2] and box[1] < py < box[3]) for px, py in inked)
        if clear and all(box[2] < u[0] or u[2] < box[0] or box[3] < u[1] or u[3] < box[1] for u in used):
            used.append(box)
            return sx, sy
    return None


def recall(d, run):
    rows = [r for r in run["rows"] if r["strategy"] != "exact"]
    exact = next(r for r in run["rows"] if r["strategy"] == "exact")
    hi = math.ceil(max(r["p50_ms"] for r in rows) * 1.15)
    lo = math.floor(min(r["recall"] for r in rows) * 200 - 0.5) / 200
    step = max(1, math.ceil(hi / 8))
    c = Chart(
        "Recall is complete at ef 100; more effort only adds latency",
        f'recall@10 by ef_search. {run["vectors"]:,} vectors, {run["dim"]} dimensions, one client. Exact search: {exact["p50_ms"]:.0f} ms.',
        "median latency at the client, ms", (0, hi), (lo, 1.0),
        [(v, str(v)) for v in range(0, hi + 1, step)],
        [(lo + i * 0.005, f"{lo + i * 0.005:.3f}") for i in range(round((1 - lo) / 0.005) + 1)],
    )
    at, used = c.line([(r["p50_ms"], r["recall"]) for r in rows], SERIES[0]), []
    for r, (x, y) in zip(rows, at):
        label = f'ef {r["ef"]}'
        spot = free_spot(x, y, 6.5 * len(label), at, used)
        if spot:
            c.text(*spot, label)
    c.save(d / "recall.svg")


def filters(d, run):
    rows = run["rows"]
    values = [r["p50_ms"] for r in rows]
    lo, hi = min(values) / 1.3, max(values) * 1.3
    c = Chart(
        "Rare matches favour exact search, common ones the graph",
        f'Median latency in ms by strategy, ef_search 100. {run["vectors"]:,} vectors, {run["dim"]} dimensions, one client. Both axes are logarithmic.',
        "share of items that match the filter", (0.001, 0.5), (lo, hi),
        [(m, f"{m * 100:g}%") for m in sorted({r["matching"] for r in rows})], ticks(lo, hi), True, True,
    )
    ends = []
    for name, label, colour in zip(("exact", "filtered", "post_filter"), ("exact", "filtered graph", "post-filter"), SERIES):
        at = c.line([(r["matching"], r["p50_ms"]) for r in rows if r["strategy"] == name], colour)
        ends.append([at[-1][1], label])
    ends.sort()
    for i in range(1, len(ends)):
        ends[i][0] = max(ends[i][0], ends[i - 1][0] + 15)
    for y, label in ends:
        c.text(W - RIGHT + 12, y + 4, label)
    x = LEFT
    for label, colour in zip(("exact", "filtered graph", "post-filter"), SERIES):
        c.out.append(f'<line x1="{x}" x2="{x + 16}" y1="54" y2="54" stroke="{colour}" stroke-width="2"/>')
        c.text(x + 22, 58, label, colour=MUTED)
        x += 120
    c.save(d / "filters.svg")


if __name__ == "__main__":
    folder = pathlib.Path(sys.argv[1])
    recall(folder, json.loads((folder / "recall.json").read_text(encoding="utf-8")))
    filters(folder, json.loads((folder / "filters.json").read_text(encoding="utf-8")))
