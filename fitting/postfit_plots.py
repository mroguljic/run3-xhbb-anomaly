#!/usr/bin/env python3
"""Post-fit projection plots for the 2DAlphabet fits.

2DAlphabet's own StdPlots always projects into exactly three slices per axis
(the loop is a hardcoded `range(3)`). This module reads the same post-fit inputs
and projects them however we like:

    inclusive   one projection per axis, integrating the other axis completely
    perbin      one projection per bin of the other axis

Every projection is written on both a linear and a logarithmic y axis, as both
PDF and PNG.

Input is `postfitshapes_<b|s>.root`, written by StdPlots via
`PostFit2DShapesFromWorkspace`. It holds a TH2 per process in one directory per
(region, X subspace, prefit/postfit), e.g. `PC_Region0_postfit/TT`. The
subspaces are contiguous in m_jj and share the m_jY binning, so a region's full
2D distribution is just a concatenation along X.

The uncertainty band is the post-fit `TotalBkg` error added in quadrature over
the integrated bins. That ignores bin-to-bin correlations, which are large for
an alphabet transfer function, so the band is least trustworthy where the most
bins are summed -- the inclusive mode. Per-bin projections are unaffected along
the integrated axis (one bin, nothing to sum).
"""

import argparse
import sys
from pathlib import Path

import numpy as np
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
import mplhep as hep  # noqa: E402
import ROOT  # noqa: E402

REPO_ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(REPO_ROOT))
from plotting.config import (  # noqa: E402
    MATPLOTLIB_RCPARAMS,
    PROCESSES,
    PROCESS_TYPE_DEFAULTS,
)

from make_config import lumi_text  # noqa: E402

# Regions whose data is never plotted. The SR plane is blinded in full.
BLINDED_REGIONS = ("FS", "PS")

# Luminosity of the years summed into the fit input, from filelists/xsecs.py.
DEFAULT_LUMI_TEXT = lumi_text()

# Bookkeeping histograms in the shapes file that are not stackable processes.
TOTAL_HISTS = ("TotalBkg", "TotalProcs", "TotalSig")

AXIS_LABELS = {"x": r"$m_{jj}$ [GeV]", "y": r"$m_{jY}$ [GeV]"}

# Post-fit process names -> keys in plotting/config.py, so that pre-fit template
# plots and post-fit plots use one set of colours and labels. 'Background' is the
# transfer-function estimate of QCD and has no template file of its own, hence
# the alias rather than an entry in PROCESSES.
PROCESS_ALIASES = {"data_obs": "data", "Background": "QCD"}

# Fit processes with no entry in plotting/config.py PROCESSES (the data/MC plots do not
# show them).
FIT_ONLY_STYLES = {
    "Higgs": (r"H$\rightarrow$b$\bar{\rm b}$", "#964a8b", "bkg"),
}


def _style(process):
    """Return (label, color, kind) for a post-fit process name."""
    if process in FIT_ONLY_STYLES:
        return FIT_ONLY_STYLES[process]
    key = "QCD" if process.startswith("Background") else PROCESS_ALIASES.get(process, process)
    if key in PROCESSES:
        entry = PROCESSES[key]
        return entry.get("label", key), entry.get("color"), entry.get("type", "bkg")
    # Signal points other than the one listed in plotting/config.py.
    kind = "signal" if process.startswith("MX") else "bkg"
    return process, PROCESS_TYPE_DEFAULTS[kind]["color"], kind


def _th2_to_arrays(hist):
    """Return (values, errors, xedges, yedges) as numpy arrays, excluding overflow."""
    nx, ny = hist.GetNbinsX(), hist.GetNbinsY()
    values = np.array([[hist.GetBinContent(i, j) for j in range(1, ny + 1)]
                       for i in range(1, nx + 1)])
    errors = np.array([[hist.GetBinError(i, j) for j in range(1, ny + 1)]
                       for i in range(1, nx + 1)])
    xedges = np.array([hist.GetXaxis().GetBinLowEdge(i) for i in range(1, nx + 2)])
    yedges = np.array([hist.GetYaxis().GetBinLowEdge(j) for j in range(1, ny + 2)])
    return values, errors, xedges, yedges


def discover_regions(shapes_file, stage="postfit"):
    """Map region name -> ordered subspace directory names, from the file keys.

    Directory names look like '<REGION>_Region<N>_<stage>'. Sorting on N keeps
    the subspaces in increasing m_jj, which is what makes the stitch valid.
    """
    regions = {}
    for key in shapes_file.GetListOfKeys():
        name = key.GetName()
        if not name.endswith("_" + stage):
            continue
        body = name[: -len("_" + stage)]
        region, _, subspace = body.rpartition("_")
        if not region or not subspace.startswith("Region"):
            continue
        regions.setdefault(region, []).append((int(subspace[len("Region"):]), name))
    return {r: [n for _, n in sorted(subs)] for r, subs in regions.items()}


def read_region(shapes_file, subspace_dirs):
    """Stitch a region's subspaces into full 2D arrays.

    Returns (processes, xedges, yedges) where processes maps name -> (values,
    errors), each of shape (n_x, n_y).
    """
    per_subspace = []
    for dirname in subspace_dirs:
        directory = shapes_file.Get(dirname)
        if not directory:
            raise IOError("No directory %s in the shapes file" % dirname)
        contents = {}
        xedges = yedges = None
        for key in directory.GetListOfKeys():
            name = key.GetName()
            values, errors, xedges, yedges = _th2_to_arrays(directory.Get(name))
            contents[name] = (values, errors)
        per_subspace.append((contents, xedges, yedges))

    names = set(per_subspace[0][0])
    for contents, _, _ in per_subspace[1:]:
        names &= set(contents)

    processes = {}
    for name in sorted(names):
        values = np.concatenate([c[name][0] for c, _, _ in per_subspace], axis=0)
        errors = np.concatenate([c[name][1] for c, _, _ in per_subspace], axis=0)
        processes[name] = (values, errors)

    # Subspaces are contiguous, so the full X edge list drops each repeated seam.
    xedges = np.concatenate(
        [per_subspace[0][1]] + [x[1:] for _, x, _ in per_subspace[1:]]
    )
    return processes, xedges, per_subspace[0][2]


def _project(values, errors, axis, lo, hi):
    """Integrate bins [lo, hi] of the *other* axis; errors add in quadrature.

    axis='x' keeps the X axis and sums over Y, axis='y' keeps Y and sums over X.
    """
    if axis == "x":
        return values[:, lo:hi + 1].sum(axis=1), np.sqrt((errors[:, lo:hi + 1] ** 2).sum(axis=1))
    return values[lo:hi + 1, :].sum(axis=0), np.sqrt((errors[lo:hi + 1, :] ** 2).sum(axis=0))


def _slice_ranges(mode, nbins):
    """(lo, hi) index pairs of the integrated axis, for the requested mode."""
    if mode == "inclusive":
        return [(0, nbins - 1)]
    if mode == "perbin":
        return [(i, i) for i in range(nbins)]
    raise ValueError("Unknown projection mode %r" % mode)


def _slice_label(edges, lo, hi, name):
    """Describe the integrated range, e.g. 'inclusive' or '180 < m_jY < 200 GeV'."""
    if lo == 0 and hi == len(edges) - 2:
        return "%s inclusive" % name
    return r"%g < %s < %g GeV" % (edges[lo], name, edges[hi + 1])


def plot_projection(outstem, edges, stack, signals, data, total, blind,
                    xlabel, subtitle, lumi_text, log_y=False):
    """One projection: stacked backgrounds, signal overlays, data, ratio panel.

    stack/signals are lists of (label, color, values); data and total are
    (values, errors) or None. Written as both PDF and PNG next to each other.
    """
    plt.style.use(hep.style.CMS)
    plt.rcParams.update(MATPLOTLIB_RCPARAMS)

    fig, (ax, rax) = plt.subplots(
        2, 1, sharex=True, figsize=(9, 9),
        gridspec_kw={"height_ratios": [3, 1], "hspace": 0.08},
    )

    centers = 0.5 * (edges[:-1] + edges[1:])
    widths = np.diff(edges)

    if stack:
        ax.hist(
            [centers] * len(stack), bins=edges,
            weights=[values for _, _, values in stack],
            stacked=True, histtype="stepfilled",
            label=[label for label, _, _ in stack],
            color=[color for _, color, _ in stack],
        )

    total_values, total_errors = total
    ax.bar(centers, 2 * total_errors, width=widths, bottom=total_values - total_errors,
           color="none", hatch="///", edgecolor="dimgray", linewidth=0.0,
           label="Bkg. unc.")

    for label, color, values in signals:
        ax.step(edges, np.append(values, values[-1]), where="post",
                color=color, linewidth=2.5, label=label)

    if data is not None and not blind:
        data_values, data_errors = data
        ax.errorbar(centers, data_values, yerr=data_errors, xerr=0.5 * widths,
                    fmt="o", color="black", markersize=5, linewidth=1.5, label="Data")

    ax.set_ylabel("Events")
    ax.set_yscale("log" if log_y else "linear")

    # Headroom, so the legend and the region label do not sit on top of the data.
    peak = max(float((total_values + total_errors).max()),
               float(data[0].max()) if data is not None and not blind else 0.0)
    if log_y:
        ax.set_ylim(0.5, max(peak, 1.0) * 100)
    else:
        ax.set_ylim(0, max(peak, 1.0) * 1.6)

    # Matplotlib hands back the stacked entries in reverse; undo that so the
    # legend lists the backgrounds largest-first, i.e. bottom-up as drawn.
    handles, labels = ax.get_legend_handles_labels()
    order = list(range(len(stack)))[::-1] + list(range(len(stack), len(handles)))
    ax.legend([handles[i] for i in order], [labels[i] for i in order],
              ncol=2, fontsize=16, loc="upper right")

    hep.cms.label(ax=ax, label="WiP", data=not blind, rlabel=lumi_text)
    ax.text(0.04, 0.95, subtitle, transform=ax.transAxes, fontsize=16, va="top")

    # Ratio panel. Guard against empty bins in the denominator.
    safe = np.where(total_values > 0, total_values, np.nan)
    rax.bar(centers, 2 * total_errors / safe, width=widths, bottom=1 - total_errors / safe,
            color="none", hatch="///", edgecolor="dimgray", linewidth=0.0)
    rax.axhline(1.0, color="gray", linestyle="--", linewidth=1.0)
    if data is not None and not blind:
        data_values, data_errors = data
        rax.errorbar(centers, data_values / safe, yerr=data_errors / safe,
                     xerr=0.5 * widths, fmt="o", color="black", markersize=5, linewidth=1.5)
        rax.set_ylim(0.0, 2.0)
    else:
        rax.set_ylim(0.5, 1.5)
        rax.text(0.02, 0.82, "blinded", transform=rax.transAxes, fontsize=14, va="top")
    rax.set_ylabel("Data / Bkg.", fontsize=16)
    rax.set_xlabel(xlabel)
    rax.set_xlim(edges[0], edges[-1])

    outstem.parent.mkdir(parents=True, exist_ok=True)
    written = []
    for extension in ("pdf", "png"):
        path = outstem.with_name(outstem.name + "." + extension)
        fig.savefig(str(path), bbox_inches="tight")
        written.append(path)
    plt.close(fig)
    return written


def make_region_plots(processes, xedges, yedges, region, mode, outdir, lumi_text):
    """Write every projection for one region and one mode. Returns paths written."""
    blind = region in BLINDED_REGIONS
    written = []

    for axis in ("x", "y"):
        kept_edges = xedges if axis == "x" else yedges
        other_edges = yedges if axis == "x" else xedges
        other_name = r"$m_{jY}$" if axis == "x" else r"$m_{jj}$"

        for index, (lo, hi) in enumerate(_slice_ranges(mode, len(other_edges) - 1)):
            stack, signals, data = [], [], None
            for name, (values, errors) in processes.items():
                if name in TOTAL_HISTS:
                    continue
                label, color, kind = _style(name)
                projected, _ = _project(values, errors, axis, lo, hi)
                if kind == "data":
                    data = (projected, np.sqrt(np.maximum(projected, 0.0)))
                elif kind == "signal":
                    signals.append((label, color, projected))
                else:
                    stack.append((label, color, projected))

            # Largest background at the bottom of the stack.
            stack.sort(key=lambda item: item[2].sum(), reverse=True)
            total = _project(*processes["TotalBkg"], axis=axis, lo=lo, hi=hi)

            suffix = "inclusive" if mode == "inclusive" else "bin%02d" % index
            subtitle = "%s\n%s" % (region, _slice_label(other_edges, lo, hi, other_name))

            for log_y in (False, True):
                outstem = Path(outdir) / region / (
                    "proj%s_%s%s" % (axis, suffix, "_logy" if log_y else ""))
                written += plot_projection(
                    outstem, kept_edges, stack, signals, data, total, blind,
                    AXIS_LABELS[axis], subtitle, lumi_text, log_y=log_y,
                )

    return written


def make_plots(area_dir, fittag="b", stage="postfit", modes=("inclusive", "perbin"),
               outdir=None, lumi_text=None):
    """Produce projection plots for every region of one fitted project area."""
    lumi_text = lumi_text or DEFAULT_LUMI_TEXT
    area_dir = Path(area_dir)
    shapes_path = area_dir / ("postfitshapes_%s.root" % fittag)
    if not shapes_path.exists():
        raise SystemExit(
            "No %s. Run 'run_fit.py fit' (which writes the post-fit shapes) first."
            % shapes_path)

    shapes_file = ROOT.TFile.Open(str(shapes_path))
    regions = discover_regions(shapes_file, stage)
    if not regions:
        raise SystemExit("No '<region>_Region<N>_%s' directories in %s" % (stage, shapes_path))

    outdir = Path(outdir) if outdir else area_dir / "projections" / ("%s_%s" % (fittag, stage))
    written = []
    for region, subspace_dirs in sorted(regions.items()):
        processes, xedges, yedges = read_region(shapes_file, subspace_dirs)
        for mode in modes:
            written += make_region_plots(
                processes, xedges, yedges, region, mode, outdir / mode, lumi_text)
        if region in BLINDED_REGIONS:
            print("  %s: blinded, no data drawn" % region)
    shapes_file.Close()

    print("Wrote %d plots under %s" % (len(written), outdir))
    return written


def parse_args(argv=None):
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("area", help="Fitted area, e.g. fitting/output/CR/MX2000_MY200")
    parser.add_argument("--fittag", default="b", choices=["b", "s"],
                        help="Background-only or signal+background fit (default: %(default)s)")
    parser.add_argument("--stage", default="postfit", choices=["prefit", "postfit"],
                        help="Which shapes to plot (default: %(default)s)")
    parser.add_argument("--modes", nargs="+", default=["inclusive", "perbin"],
                        choices=["inclusive", "perbin"],
                        help="Projection modes to produce (default: %(default)s)")
    parser.add_argument("--outdir", default=None,
                        help="Output directory (default: <area>/projections/...)")
    parser.add_argument("--lumi-text", default=DEFAULT_LUMI_TEXT)
    return parser.parse_args(argv)


def main(argv=None):
    args = parse_args(argv)
    make_plots(args.area, fittag=args.fittag, stage=args.stage, modes=tuple(args.modes),
               outdir=args.outdir, lumi_text=args.lumi_text)
    return 0


if __name__ == "__main__":
    sys.exit(main())
