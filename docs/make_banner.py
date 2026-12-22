"""Generate docs/banner-dark.svg and docs/banner-light.svg, the README header, from one
template. Edit this and run `python docs/make_banner.py`, rather than editing the SVGs."""

import pathlib

OUT = pathlib.Path(__file__).parent
W, H = 1000, 250
X0, X1, Y = 120, 880, 192  # pipeline track
STAGES = ["Snowflake", "plan", "unload", "reconcile", "S3 · Delta · Iceberg"]
CYCLE = 6.0  # seconds for one dot to cross
DOTS = 3  # dots on the track at once
STEP = CYCLE / DOTS  # a dot passes each node this often

THEMES = {
    "dark": dict(
        track="#30363d",
        label="#8b949e",
        node="#0d1117",
        ok="#3fb950",
        g=("#56d4ff", "#5b8cff", "#a371f7"),
    ),
    "light": dict(
        track="#d0d7de",
        label="#57606a",
        node="#ffffff",
        ok="#1a7f37",
        g=("#0a9fd8", "#2f5bea", "#7c3aed"),
    ),
}


def svg(t):
    g0, g1, g2 = t["g"]
    xs = [X0 + i * (X1 - X0) / (len(STAGES) - 1) for i in range(len(STAGES))]
    span = X1 - X0
    nodes, rings = [], []
    for i, (x, name) in enumerate(zip(xs, STAGES, strict=True)):
        delay = (i * CYCLE / (len(STAGES) - 1)) % STEP
        ok = name == "reconcile"
        colour = t["ok"] if ok else t["g"][1]
        rings.append(
            f'<circle class="ring" cx="{x:.1f}" cy="{Y}" r="9" stroke="{colour}" style="animation-delay:{delay:.2f}s"/>'
        )
        nodes.append(
            f'<circle cx="{x:.1f}" cy="{Y}" r="7" fill="{t["node"]}" stroke="{colour}" stroke-width="2.5"/>'
        )
        if ok:
            nodes.append(
                f'<path d="M{x - 3.4:.1f} {Y + 0.2} l2.4 2.4 l4.6 -4.8" fill="none" stroke="{t["ok"]}" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"/>'
            )
        nodes.append(
            f'<text class="label" x="{x:.1f}" y="{Y + 32}" text-anchor="middle">{name}</text>'
        )
    dots = "\n    ".join(
        f'<g class="dot" style="animation-delay:{-k * STEP:.2f}s">'
        f'<rect x="{X0 - 44}" y="{Y - 1.5}" width="44" height="3" rx="1.5" fill="url(#tail)"/>'
        f'<circle cx="{X0}" cy="{Y}" r="5" fill="{g1}"/></g>'
        for k in range(DOTS)
    )
    return f'''<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 {W} {H}" width="{W}" height="{H}" role="img" aria-labelledby="title desc">
  <title id="title">lakefreight</title>
  <desc id="desc">The name lakefreight above a pipeline: data flows from Snowflake through plan, unload and reconcile into S3 as Delta and Iceberg tables.</desc>
  <defs>
    <linearGradient id="ink" x1="250" y1="0" x2="750" y2="0" gradientUnits="userSpaceOnUse">
      <stop offset="0" stop-color="{g0}"/>
      <stop offset="0.5" stop-color="{g1}"/>
      <stop offset="1" stop-color="{g2}"/>
    </linearGradient>
    <linearGradient id="shine" x1="0" y1="0" x2="1" y2="0">
      <stop offset="0" stop-color="#ffffff" stop-opacity="0"/>
      <stop offset="0.5" stop-color="#ffffff" stop-opacity="0.55"/>
      <stop offset="1" stop-color="#ffffff" stop-opacity="0"/>
    </linearGradient>
    <linearGradient id="flow" x1="{X0}" y1="0" x2="{X1}" y2="0" gradientUnits="userSpaceOnUse">
      <stop offset="0" stop-color="{g0}"/>
      <stop offset="1" stop-color="{g2}"/>
    </linearGradient>
    <linearGradient id="tail" x1="0" y1="0" x2="1" y2="0">
      <stop offset="0" stop-color="{g0}" stop-opacity="0"/>
      <stop offset="1" stop-color="{g1}" stop-opacity="0.9"/>
    </linearGradient>
    <clipPath id="name"><text class="name" x="{W / 2}" y="118" text-anchor="middle">lakefreight</text></clipPath>
  </defs>
  <style>
    .name {{ font: 800 104px -apple-system, BlinkMacSystemFont, "Segoe UI", "Helvetica Neue", Helvetica, Arial, sans-serif; letter-spacing: -3px; }}
    .label {{ font: 500 14px ui-monospace, SFMono-Regular, Menlo, Consolas, "Liberation Mono", monospace; fill: {t["label"]}; }}
    .title {{ animation: rise 0.9s cubic-bezier(.2,.7,.2,1) both; }}
    .shine {{ animation: sweep 7s ease-in-out 1s infinite; }}
    .pipe {{ animation: fade 0.8s ease-out 0.5s both; }}
    .dot {{ animation: travel {CYCLE}s linear infinite; }}
    .ring {{ fill: none; stroke-width: 2; opacity: 0; transform-box: fill-box; transform-origin: center; animation: pulse {STEP}s ease-out infinite; }}
    @keyframes rise {{ from {{ opacity: 0; transform: translateY(14px); }} to {{ opacity: 1; transform: none; }} }}
    @keyframes fade {{ from {{ opacity: 0; }} to {{ opacity: 1; }} }}
    @keyframes sweep {{ 0% {{ transform: translateX(-260px); }} 45%, 100% {{ transform: translateX({W + 60}px); }} }}
    @keyframes travel {{
      0% {{ transform: translateX(0); opacity: 0; }}
      6% {{ opacity: 1; }}
      94% {{ opacity: 1; }}
      100% {{ transform: translateX({span}px); opacity: 0; }}
    }}
    @keyframes pulse {{ 0% {{ opacity: 0.9; transform: scale(1); }} 70%, 100% {{ opacity: 0; transform: scale(2.4); }} }}
    @media (prefers-reduced-motion: reduce) {{
      .title, .pipe, .shine, .dot, .ring {{ animation: none; }}
      .dot, .ring {{ display: none; }}
    }}
  </style>
  <g class="title">
    <text class="name" x="{W / 2}" y="118" text-anchor="middle" fill="url(#ink)">lakefreight</text>
    <g clip-path="url(#name)"><rect class="shine" x="0" y="20" width="200" height="120" fill="url(#shine)"/></g>
  </g>
  <g class="pipe">
    <line x1="{X0}" y1="{Y}" x2="{X1}" y2="{Y}" stroke="{t["track"]}" stroke-width="2" stroke-dasharray="1 7" stroke-linecap="round"/>
    {"".join(rings)}
    {dots}
    {"".join(nodes)}
  </g>
</svg>
'''


for name, theme in THEMES.items():
    (OUT / f"banner-{name}.svg").write_text(svg(theme))
    print("wrote", OUT / f"banner-{name}.svg")
