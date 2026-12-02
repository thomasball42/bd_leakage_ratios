# -*- coding: utf-8 -*-
"""
country_flow_map.py's map of where one country's leakage goes abroad, drawn over a
GeoTIFF binned in percentile groups, such as a LIFE layer: `python
country_flow_map_life.py [ISO ...] [--tif PATH] [--band B] [--bins N | --percentiles P ...]
[--ticks T ...] [--no-flip] [--clean] [--regions] [--arc-scale X] [--coverage F] [--labels N] [--metric M]
[--item ITEM] [--size S] [--no-subtitle] [--config CONFIG]`
(default: GBR, TIF's band 1, 8 groups of an eighth of the pixels each, the legend's
scale marked at the 0th, 25th, 50th, 75th and 100th percentiles, and
country_flow_map.py's defaults). One figure per displacing country C, in the scratch
figures' profiles/ folder:

  flow_map_life_{ISO}_{item}_{metric}_size{S}.png

or with --clean, one figure of the raster alone, whatever the countries, with no
arcs, dots, labels, title, legend nor the globe's edge, only the land and the raster
over it:

  flow_map_life_clean_{TIF's name}_band{B}.png

It's the size of the other figures' map, at the same resolution, with the same
extent, so that it lies exactly under them.

The flows are country_flow_map.py's, the same ones drawn, but in one ink with a thin
halo, not in their regions' colours, so that they stand out from the raster, and
--arc-scale times as wide. The labels still give the countries' shares of the
leakage abroad. With --regions, the arcs and dots are in their regions' colours,
still with the halo, and the legend has each region's share, as
country_flow_map.py's, with the raster's scale above it:

  flow_map_life_regions_{ISO}_{item}_{metric}_size{S}.png

The raster: the band's pixels with a value (not NaN) are ranked, each counted once
whatever its area, and split into --bins groups of equal shares of them, or at
--percentiles, each group a step of matplotlib's Greens, sampled evenly from its
lightest, #f7fcf5, for the lowest group, to its darkest, #00441b, for the highest.
The legend's scale has the groups side by side, each as wide as its share of the
pixels, marked only at --ticks' percentiles, not group by group. By default the
values are ranked negated, so that the
most negative (in a LIFE layer, the greatest loss of persistence) are the top
percentiles; --no-flip ranks them as they are. Each pixel of the map takes the group
of the GeoTIFF's pixel under its centre, through the inverse of _map.py's projection,
so the raster lines up with _map.py's land and capitals. The pixels without a value
are left clear, over _map.py's land. The GeoTIFF needs to be in longitude and
latitude (EPSG:4326, say), and is read with GDAL's command-line tools.
"""

import argparse
import json
import shutil
import subprocess
import tempfile
from pathlib import Path

import numpy as np
from matplotlib.patches import Rectangle

import _common as c
import _map
from _map import DOT, SMALLEST_DOT, WIDEST

pf, fm, plt = c.pf, c.fm, c.plt
TIF = Path("/maps/tsb42/plantation_life/food_life_mapspam/data/data_dirs/2010/deltap_final/"
           "scaled_permissive_NR_0.25.tif")
ALPHA = 0.2, 0.9  # the arcs' opacity, at their start and end, as country_flow_map.py's
ARCS = pf.INK  # the arcs' and dots' colour
HALO = 1.6  # the width the arcs' halo adds, in points
RING = 64  # the area of the ring at C's capital, in points²
NICE = np.array([0.1, 0.2, 0.5, 1, 2, 5, 10, 20, 50, 100])  # the legend's flows, in %
# the raster's groups' colours, sampled evenly from this one-hue ramp, light (#f7fcf5) to dark (#00441b)
RAMP = plt.matplotlib.colormaps["Greens"]
DPI = 200  # c.save's

parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
parser.add_argument("countries", nargs="*", default=["GBR"], help="ISO3 codes (default: GBR)")
parser.add_argument("--tif", type=Path, default=TIF, help=f"the GeoTIFF, in longitude and latitude (default: {TIF})")
parser.add_argument("--band", type=int, default=1, help="the GeoTIFF's band, from 1 (default: 1)")
splits = parser.add_mutually_exclusive_group()
splits.add_argument("--bins", type=int, default=8,
                    help="the groups, each an equal share of the pixels with a value (default: 8)")
splits.add_argument("--percentiles", type=float, nargs="+",
                    help="where the groups split instead, in percentiles of the pixels with a value, e.g. 50 75 90 99")
parser.add_argument("--ticks", type=float, nargs="+", default=[0, 25, 50, 75, 100],
                    help="the percentiles marked on the legend's scale (default: 0 25 50 75 100)")
parser.add_argument("--no-flip", action="store_true",
                    help="rank the values as they are, the largest the top percentiles, not negated")
parser.add_argument("--clean", action="store_true",
                    help="draw the raster alone, over the land, with nothing else, whatever the countries")
parser.add_argument("--regions", action="store_true",
                    help="colour the arcs and dots by the region where the leakage lands, with each region's share "
                         "in the legend, as country_flow_map.py does")
parser.add_argument("--arc-scale", type=float, default=1.5,
                    help="multiply the arcs' widths by this, from country_flow_map.py's (default: 1.5)")
parser.add_argument("--coverage", type=float, default=0.95,
                    help="the share of C's leakage abroad that the flows drawn carry, the largest first, or 1 for "
                         "every flow (default: 0.95)")
parser.add_argument("--labels", type=int, default=10, help="the countries receiving the most labelled (default: 10)")
parser.add_argument("--metric", choices=fm.METRICS, default="bd", help="(default: bd)")
parser.add_argument("--item", default=fm.PORTFOLIO, help="an item code or name, or portfolio (default)")
parser.add_argument("--size", type=float, default=1, help="the displacement size, the run's nearest (default: 1)")
parser.add_argument("--no-subtitle", "--nosub", action="store_true",
                    help="leave out the grey description under the title")
parser.add_argument("--config", type=Path, default=c._run_paths.DEFAULT_CONFIG, help=c._run_paths.CONFIG_HELP)
args = parser.parse_args()
if not args.arc_scale > 0:
    parser.error("--arc-scale is above 0")
if not 0 < args.coverage <= 1:
    parser.error("--coverage is a share, above 0 and at most 1")
if args.percentiles is None and args.bins < 2:
    parser.error("--bins is 2 or more")
cuts = (np.array(args.percentiles) if args.percentiles is not None else
        np.linspace(0, 100, args.bins + 1)[1:-1])
if not ((0 < cuts) & (cuts < 100)).all() or (np.diff(cuts) <= 0).any():
    parser.error("--percentiles are between 0 and 100, rising")
if not all(0 <= t <= 100 for t in args.ticks):
    parser.error("--ticks are percentiles, from 0 to 100")
for tool in ["gdalinfo", "gdal_translate"]:
    if not shutil.which(tool):
        parser.error(f"needs GDAL's {tool} on the PATH")


def read_band(path: Path, band: int) -> tuple[np.ndarray, list[float], str]:
    """The GeoTIFF's band, as float32 with NaN where it has no value, its geotransform, and its description."""
    info = json.loads(subprocess.run(["gdalinfo", "-json", str(path)], check=True, capture_output=True,
                                     text=True).stdout)
    if not 1 <= band <= len(info["bands"]):
        raise SystemExit(f"{path} has bands 1 to {len(info['bands'])}, not {band}")
    if info.get("coordinateSystem", {}).get("wkt", "").split("[", 1)[0] not in ("GEOGCRS", "GEOGCS"):
        raise SystemExit(f"{path} isn't in longitude and latitude")
    width, height = info["size"]
    with tempfile.TemporaryDirectory() as folder:
        raw = Path(folder) / "band.raw"
        subprocess.run(["gdal_translate", "-q", "-b", str(band), "-ot", "Float32", "-of", "ENVI", str(path), str(raw)],
                       check=True)
        header = raw.with_suffix(".hdr").read_text()
        big = "byte order = 1" in header
        values = np.fromfile(raw, ">f4" if big else "<f4").reshape(height, width).astype(np.float32)
    nodata = info["bands"][band - 1].get("noDataValue")
    if nodata is not None and not (isinstance(nodata, str) or np.isnan(nodata)):
        values[values == nodata] = np.nan
    return values, info["geoTransform"], info["bands"][band - 1].get("description", "")


def inverse_equal_earth(x: np.ndarray, y: np.ndarray) -> tuple[np.ndarray, np.ndarray]:
    """The longitudes and latitudes, in degrees, of _map.equal_earth's x and y (NaN off the globe): its y is
    θ(a1 + a2θ² + a3θ⁴ + a4θ⁶), solved for θ by Newton's method, and its x then gives the longitude."""
    a1, a2, a3, a4 = 1.340264, -0.081106, 0.000893, 0.003796
    theta = y / a1
    for _ in range(12):
        t2 = theta ** 2
        f = theta * (a1 + t2 * (a2 + t2 * (a3 + a4 * t2))) - y
        theta = theta - f / (a1 + t2 * (3 * a2 + t2 * (5 * a3 + 7 * a4 * t2)))
    t2 = theta ** 2
    sine = 2 / np.sqrt(3) * np.sin(theta)
    with np.errstate(invalid="ignore"):
        lat = np.degrees(np.arcsin(np.where(np.abs(sine) <= 1, sine, np.nan)))
        lon = np.degrees(x * 3 * (9 * a4 * t2 ** 4 + 7 * a3 * t2 ** 3 + 3 * a2 * t2 + a1) / (2 * np.sqrt(3) * np.cos(theta)))
    return lon, lat


values, transform, description = read_band(args.tif, args.band)
ranked = values if args.no_flip else -values
has_value = np.isfinite(ranked)
edges = np.percentile(ranked[has_value], cuts)
group = np.full(values.shape, -1, np.int8)  # -1 where there's no value
group[has_value] = np.searchsorted(edges, ranked[has_value], side="right")
counts = np.bincount(group[has_value], minlength=len(cuts) + 1)
print(f"{args.tif.name}, band {args.band} ({description or 'no description'}): {has_value.sum():,} pixels with a "
      f"value, split at {', '.join(f'{p:g}th {e:.3g}' for p, e in zip(cuts, edges))}"
      f"{'' if args.no_flip else ' (negated)'}, into groups of {', '.join(f'{n:,}' for n in counts)}")
colours = RAMP(np.linspace(0, 1, len(cuts) + 1))
SCALE = 6.0  # the legend's scale's width, in the legend's units, from the 0th percentile to the 100th
RAISE = 1.8  # with --regions, how much taller the legend is, in its units, for the raster's scale above the regions


def raster_image(ax: plt.Axes) -> tuple[np.ndarray, tuple[float, float, float, float]]:
    """The groups' colours on the map's pixels, as an RGBA image (clear where there's no value, off the globe, or
    south of _map.SOUTH), and its extent, the map's."""
    x0, x1, y0, y1 = ax.get_xlim() + ax.get_ylim()
    box = ax.get_window_extent()
    columns, rows = int(round(box.width / ax.figure.dpi * DPI)), int(round(box.height / ax.figure.dpi * DPI))
    x = x0 + (np.arange(columns) + 0.5) * (x1 - x0) / columns
    y = y1 - (np.arange(rows) + 0.5) * (y1 - y0) / rows  # top row first
    lon, lat = inverse_equal_earth(x[None, :], y[:, None])
    origin_x, step_x, _, origin_y, _, step_y = transform
    with np.errstate(invalid="ignore"):
        on_map = (np.abs(lon) <= 180) & (lat >= _map.SOUTH)
        column = np.floor((np.where(on_map, lon, 0) - origin_x) / step_x).astype(int) % values.shape[1]
        row = np.floor((np.where(on_map, lat, 0) - origin_y) / step_y).astype(int).clip(0, values.shape[0] - 1)
    g = np.where(on_map, group[row, column], -1)
    image = np.zeros((rows, columns, 4))
    image[g >= 0] = colours[g[g >= 0]]
    return image, (x0, x1, y0, y1)


def draw_raster(ax: plt.Axes, globe: plt.Polygon) -> None:
    """The raster, over the land and clipped to the globe's edge."""
    image, extent = raster_image(ax)
    raster = ax.imshow(image, extent=extent, origin="upper", interpolation="nearest", zorder=0.5)
    raster.set_clip_path(globe)
    ax.set_xlim(extent[:2])
    ax.set_ylim(extent[2:])


if args.clean:  # the raster alone, in a figure the size of _map.frame's map
    x0, x1, y0, y1 = _map.view()
    map_width = _map.FIG_WIDTH - 0.4
    fig = plt.figure(figsize=(map_width, map_width * (y1 - y0) / (x1 - x0)), facecolor=pf.SURFACE)
    ax = fig.add_axes((0, 0, 1, 1))
    ax.set_aspect("equal")
    ax.set_xlim(x0, x1)
    ax.set_ylim(y0, y1)
    ax.axis("off")
    edge = np.concatenate([_map.equal_earth(np.full(90, 180), np.linspace(_map.SOUTH, 90, 90)),
                           _map.equal_earth(np.full(90, -180), np.linspace(90, _map.SOUTH, 90))])
    globe = ax.add_patch(plt.Polygon(edge, facecolor="none", edgecolor="none", zorder=0))  # to clip to, unseen
    ax.add_collection(plt.matplotlib.collections.PolyCollection(_map.land(), facecolors=_map.LAND,
                                                                edgecolors="none", zorder=0))
    draw_raster(ax, globe)
    c.save(fig, f"flow_map_life_clean_{args.tif.stem}_band{args.band}.png", args.config, folder=c.PROFILES)
    raise SystemExit

m = c.load(args.item, args.config)
i = fm.size_index(m, args.size)
size = pf.size_text(m, m["sizes"][i])
isos = np.array(m["location_isos"])
names = c.attributes()["name"].dropna().to_dict()
where, placed = _map.capitals(list(isos))
region = c.region_of(list(isos))
region_colour = {**c.REGION_COLOURS, c.NO_REGION: c.MUTED}


def name(iso: str) -> str:
    """The World Bank's name for a country, or its code where it has none."""
    return names.get(iso, iso)


def percent(share: float) -> str:
    """A share as a %, to a decimal place, or <0.1% where it'd round to none."""
    return "<0.1%" if 0 < share < 0.0005 else f"{share:.1%}"


def amount(value: float) -> str:
    """A positive amount to 3 significant figures, as x × 10^n where it's below 0.01 or above 9,999."""
    power = int(np.floor(np.log10(value)))
    return f"{value:.3g}" if -2 <= power <= 3 else rf"{value / 10.0 ** power:.2f}$\times10^{{{power}}}$"


for iso in args.countries:
    if iso not in m["country_isos"]:
        print(f"No {iso} in the flow matrices of {c.item_label(m)}")
        continue
    leaked = np.nan_to_num(m[f"{args.metric}_leaked"][i, list(m["country_isos"]).index(iso)].astype(float))
    home = isos == iso
    flow = np.where(home, 0, leaked).clip(0)  # to each location abroad, per kg displaced
    total = flow.sum()
    if not total > 0:
        print(f"{iso} leaks nothing abroad, or has no extensified result; skipping")
        continue
    source = _map.capitals([iso])
    if not source[1].all():
        print(f"{iso} has no capital; skipping")
        continue
    start = source[0][0]

    # the flows drawn: the largest, until they carry --coverage of the leakage, of those to countries placed
    into = np.argsort(-flow)
    into = into[(flow[into] > 0) & placed[into]]
    carried = np.cumsum(flow[into]) / total
    drawn = into[:min(len(into), np.searchsorted(carried, args.coverage - 1e-9) + 1)]
    print(f"{iso}: {len(drawn):,} flows of {len(into):,}, carrying {flow[drawn].sum() / total:.2%} of the leakage "
          "abroad")
    largest = flow[into[0]]

    def width(f: float) -> float:
        """An arc's width at its end, in points, for flow f."""
        return args.arc_scale * WIDEST * np.sqrt(f / largest)

    def area(f: np.ndarray) -> np.ndarray:
        """A dot's area, in points², for flow f."""
        return np.maximum(SMALLEST_DOT, DOT * f / largest)

    stays = leaked[home].sum() / leaked.sum()
    layer = f"{args.tif.stem}{f', {description}' if description else ''}"
    # with --regions, _map.frame's legend RAISE units taller, at the same scale, the raster's scale in the space above
    # the regions' legend
    coloured = "in that country's region's colour, " if args.regions else ""
    height = _map.LEGEND_HEIGHT
    if args.regions:
        _map.LEGEND_HEIGHT = height + RAISE * (height - 0.2) / 2
    try:
        fig, ax, globe, legend = _map.frame(
            f"{name(iso)}, {c.item_label(m).lower()}: {pf.NAMES[args.metric]} leaking abroad, to {len(into):,} "
            f"countries, displacing {size}, over LIFE scores",
            "" if args.no_subtitle else
            f"The leakage abroad is {amount(total)} {pf.UNITS[args.metric]} per kg displaced. Each arc runs from the "
            f"displacing country's capital, ringed, to that of where the leakage lands, "
            f"{coloured}growing towards it; its width "
            f"there, and the dot's area, are the flow. The {len(drawn):,} largest flows, "
            f"{flow[drawn].sum() / total:.0%} of the leakage abroad, are drawn. {stays:.0%} of all the leakage stays "
            f"at home, and isn't shown. Underneath, {layer} (band {args.band}), its pixels ranked"
            f"{'' if args.no_flip else ', the most negative highest'}, each counted once, in percentile groups.")
    finally:
        _map.LEGEND_HEIGHT = height
    up = RAISE if args.regions else 0  # how far the raster's scale is raised, in the legend's units
    legend.set_ylim(0, 2 + up)

    # the raster, over the land, then the arcs' halos and the arcs, the smallest first, the dots, the largest first,
    # and C's ring
    draw_raster(ax, globe)
    colour_of = {k: region_colour[region[isos[k]]] if args.regions else ARCS for k in into}
    arcs = [(start, where[k], width(flow[k]), colour_of[k]) for k in drawn[::-1]]
    _map.draw_arcs(ax, globe, [(p, q, w + HALO, pf.SURFACE) for p, q, w, _ in arcs], ALPHA)
    _map.draw_arcs(ax, globe, arcs, ALPHA)
    ax.scatter(*where[into].T, s=area(flow[into]), facecolor=[colour_of[k] for k in into], edgecolor=pf.SURFACE,
               linewidth=0.8, zorder=2)
    ax.scatter(*start, s=RING, facecolor=pf.SURFACE, edgecolor=pf.INK, linewidth=1.8, zorder=3)

    # C, and the countries receiving the most, named, clear of each other and of the dots that show
    radii = np.sqrt(area(flow)) / 2
    ring = np.sqrt(RING) / 2 + 0.9
    _map.label(ax, [(start, ring, name(iso), "bold")]
               + [(where[k], radii[k], f"{name(isos[k])} {percent(flow[k] / total)}", "normal")
                  for k in into[:args.labels]],
               [(start, ring)] + [(where[k], radii[k]) for k in into if radii[k] > 2])

    # the legend: the raster's groups side by side, as wide as their shares, marked at --ticks, and the land with no
    # value; with --regions, under them, the regions' colours and shares; and the arcs' widths and dots' areas
    legend.text(0, 1.9 + up, f"LIFE score there, percentile of the pixels with one"
                             f"{'' if args.no_flip else ', most loss highest'}",
                ha="left", va="top", fontsize=8.5, color=pf.INK_2)
    bounds = SCALE / 100 * np.concatenate([[0], cuts, [100]])
    for colour, lo, hi in zip(colours, bounds, bounds[1:]):
        legend.add_patch(Rectangle((lo, 0.85 + up), hi - lo, 0.4, facecolor=colour, edgecolor="none"))
    for t in args.ticks:
        x = SCALE * t / 100
        legend.plot([x, x], [0.85 + up, 0.76 + up], color=pf.INK_2, linewidth=0.6, solid_capstyle="butt")
        legend.text(x, 0.68 + up, f"{t:g}", ha="center", va="top", fontsize=8.5, color=pf.INK)
    legend.add_patch(Rectangle((SCALE + 0.6, 0.85 + up), 0.9, 0.4, facecolor=_map.LAND, edgecolor="none"))
    legend.text(SCALE + 1.05, 0.68 + up, "No value", ha="center", va="top", fontsize=8.5, color=pf.INK)
    if args.regions:  # as country_flow_map.py's
        legend.text(0, 1.9, "Where the leakage lands, by region, % of the leakage abroad", ha="left", va="top",
                    fontsize=8.5, color=pf.INK_2)
        regions = {r: sum(flow[k] for k in range(len(isos)) if region[isos[k]] == r)
                   for r in [*c.REGION_COLOURS, c.NO_REGION]}
        for p, (r, f) in enumerate((r, f) for r, f in regions.items() if f > 0):
            x, y = 2.65 * (p % 4), 1.1 - 0.7 * (p // 4)
            legend.plot([x, x + 0.35], [y, y], color=region_colour[r], linewidth=3, solid_capstyle="round")
            legend.text(x + 0.5, y, f"{c.GROUP_LABELS.get(r, r)} {percent(f / total)}", ha="left", va="center",
                        fontsize=8.5, color=pf.INK)
    key = pf.INK_2 if args.regions else ARCS  # the flows' key's colour
    legend.text(10.9, 1.9, "Flow, % of the leakage abroad: arc's end, dot's area", ha="left", va="top",
                fontsize=8.5, color=pf.INK_2)
    # the largest of NICE there is a flow of, and two smaller
    top = max(4, np.searchsorted(NICE, 100 * largest / total, side="right") - 1)
    for p, share in enumerate(NICE[[top - 4, top - 2, top]]):
        x = 10.95 + 1.4 * p
        f = share / 100 * total
        legend.plot([x, x + 0.45], [0.75, 0.75], color=key, linewidth=width(f), solid_capstyle="butt")
        legend.scatter([x + 0.45], [0.75], s=area(f), facecolor=key, edgecolor=pf.SURFACE, linewidth=0.8,
                       clip_on=False, zorder=3)
        legend.text(x + 0.82, 0.75, f"{share:g}%", ha="left", va="center", fontsize=8.5, color=pf.INK)

    c.save(fig, f"flow_map_life{'_regions' if args.regions else ''}_{iso}_{c.stem(m)}_{args.metric}"
                f"_size{m['sizes'][i]:.3g}.png", args.config, folder=c.PROFILES)
