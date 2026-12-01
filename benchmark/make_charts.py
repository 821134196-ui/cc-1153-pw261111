"""Render benchmark.json into dependency-free inline SVG charts."""

import json
import os

W, H = 760, 360
MARGIN = 64
COLORS = {"whole": "#2563eb", "segmented": "#dc2626"}


def _axis(x0, y0, x1, y1):
    return (f'<line x1="{x0}" y1="{y0}" x2="{x1}" y2="{y0}" stroke="#374151" stroke-width="1.5"/>'
            f'<line x1="{x0}" y1="{y0}" x2="{x0}" y2="{y1}" stroke="#374151" stroke-width="1.5"/>')


def _bar_chart(series, labels, title, ylabel, fname):
    """series: {name: [(x_label, value), ...]}"""
    n_groups = len(labels)
    plot_w = W - 2 * MARGIN
    plot_h = H - MARGIN - 48
    ymax = max(v for vals in series.values() for _, v in vals) * 1.15
    gw = plot_w / n_groups
    bw = gw / (len(series) + 1)
    parts = [f'<svg xmlns="http://www.w3.org/2000/svg" width="{W}" height="{H}" '
             f'viewBox="0 0 {W} {H}" font-family="sans-serif">',
             f'<rect width="{W}" height="{H}" fill="white"/>',
            f'<text x="{W/2}" y="28" text-anchor="middle" font-size="17" font-weight="bold">{title}</text>']
    parts.append(_axis(MARGIN, H - 48, W - 24, H - 48))
    # gridlines + y labels
    for g in range(5):
        yv = ymax * g / 4
        y = H - 48 - plot_h * g / 4
        parts.append(f'<line x1="{MARGIN}" y1="{y:.1f}" x2="{W-24}" y2="{y:.1f}" '
                     f'stroke="#e5e7eb" stroke-width="1"/>')
        parts.append(f'<text x="{MARGIN-8}" y="{y+4:.1f}" text-anchor="end" '
                     f'font-size="11" fill="#4b5563">{yv:.0f}</text>')
    parts.append(f'<text transform="translate(20,{H/2}) rotate(-90)" text-anchor="middle" '
                 f'font-size="12" fill="#374151">{ylabel}</text>')
    for gi, lab in enumerate(labels):
        gx = MARGIN + gi * gw
        parts.append(f'<text x="{gx + gw/2:.1f}" y="{H-30}" text-anchor="middle" '
                     f'font-size="12" fill="#374151">skew {lab}</text>')
        for si, (name, vals) in enumerate(series.items()):
            v = vals[gi][1]
            bh = plot_h * v / ymax
            x = gx + bw * 0.7 + si * bw
            y = H - 48 - bh
            parts.append(f'<rect x="{x:.1f}" y="{y:.1f}" width="{bw*0.9:.1f}" height="{bh:.1f}" '
                         f'fill="{COLORS[name]}" opacity="0.85"/>')
            parts.append(f'<text x="{x + bw*0.45:.1f}" y="{y-5:.1f}" text-anchor="middle" '
                         f'font-size="10" fill="#111827">{v:g}</text>')
    lx = W - 200
    for si, name in enumerate(series):
        parts.append(f'<rect x="{lx}" y="{44 + si*20}" width="14" height="14" fill="{COLORS[name]}"/>')
        parts.append(f'<text x="{lx+20}" y="{55 + si*20}" font-size="12">{name}-bucket copy</text>')
    parts.append("</svg>")
    with open(os.path.join("/workspace/reports", fname), "w") as f:
        f.write("\n".join(parts))


def _line_chart(curves, title, fname):
    plot_w = W - 2 * MARGIN
    plot_h = H - MARGIN - 48
    ymax = max(max(c) for c in curves.values()) * 1.1
    xmax = max(len(c) for c in curves.values()) - 1
    parts = [f'<svg xmlns="http://www.w3.org/2000/svg" width="{W}" height="{H}" '
             f'viewBox="0 0 {W} {H}" font-family="sans-serif">',
             f'<rect width="{W}" height="{H}" fill="white"/>',
             f'<text x="{W/2}" y="28" text-anchor="middle" font-size="17" font-weight="bold">{title}</text>',
             _axis(MARGIN, H - 48, W - 24, H - 48)]
    for g in range(5):
        yv = ymax * g / 4
        y = H - 48 - plot_h * g / 4
        parts.append(f'<line x1="{MARGIN}" y1="{y:.1f}" x2="{W-24}" y2="{y:.1f}" '
                     f'stroke="#e5e7eb" stroke-width="1"/>')
        parts.append(f'<text x="{MARGIN-8}" y="{y+4:.1f}" text-anchor="end" '
                     f'font-size="11" fill="#4b5563">{yv:.0f}</text>')
    parts.append(f'<text x="{W/2}" y="{H-18}" text-anchor="middle" font-size="12" '
                 f'fill="#374151">migration step</text>')
    parts.append(f'<text transform="translate(20,{H/2}) rotate(-90)" text-anchor="middle" '
                 f'font-size="12" fill="#374151">records pending in target</text>')
    for name, curve in curves.items():
        pts = []
        for i, v in enumerate(curve):
            x = MARGIN + plot_w * i / max(1, xmax)
            y = H - 48 - plot_h * v / ymax
            pts.append(f"{x:.1f},{y:.1f}")
        parts.append(f'<polyline points="{" ".join(pts)}" fill="none" '
                     f'stroke="{COLORS[name]}" stroke-width="2.5"/>')
        for i, v in enumerate(curve):
            x = MARGIN + plot_w * i / max(1, xmax)
            y = H - 48 - plot_h * v / ymax
            parts.append(f'<circle cx="{x:.1f}" cy="{y:.1f}" r="3" fill="{COLORS[name]}"/>')
    lx = W - 200
    for si, name in enumerate(curves):
        parts.append(f'<rect x="{lx}" y="{44 + si*20}" width="14" height="14" fill="{COLORS[name]}"/>')
        parts.append(f'<text x="{lx+20}" y="{55 + si*20}" font-size="12">{name}-bucket copy</text>')
    parts.append("</svg>")
    with open(os.path.join("/workspace/reports", fname), "w") as f:
        f.write("\n".join(parts))


def main():
    with open("/workspace/reports/benchmark.json") as f:
        data = json.load(f)
    skews = sorted({r["skew"] for r in data})

    wa = {s: [] for s in ("whole", "segmented")}
    data_kb = {s: [] for s in ("whole", "segmented")}
    commits = {s: [] for s in ("whole", "segmented")}
    for s in ("whole", "segmented"):
        for skew in skews:
            r = next(x for x in data if x["strategy"] == s and x["skew"] == skew)
            logical = r["live_keys"] * 24
            wa[s].append((skew, round(r["total_data_write_bytes"] / logical, 1)))
            data_kb[s].append((skew, round(r["total_data_write_bytes"] / 1024, 1)))
            commits[s].append((skew, r["dir_commits"]))

    _bar_chart(wa, skews, "Write amplification by skew (physical / logical payload)",
               "amplification (x)", "chart_write_amplification.svg")
    _bar_chart(data_kb, skews, "Total data-file bytes written (KB)", "KB",
               "chart_data_bytes.svg")
    _bar_chart(commits, skews, "Directory commits (durable steps / fsync count proxy)",
               "commits", "chart_commits.svg")

    curves = {}
    for s in ("whole", "segmented"):
        r = next(x for x in data if x["strategy"] == s and x["skew"] == 1.1)
        if r["splits"]:
            curves[s] = r["splits"][0]["pending_curve"]
    _line_chart(curves, "Pending target records per step, first split (skew=1.1)",
                "chart_pending_curve.svg")
    print("wrote 4 SVG charts to /workspace/reports")


if __name__ == "__main__":
    main()
