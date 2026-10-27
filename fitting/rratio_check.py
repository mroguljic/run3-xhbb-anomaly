#!/usr/bin/env python3
"""Measure the residual pass/fail ratio (R_ratio) in the CR and compare it with the fit.

The CR transfer function is `QCD_PC = QCD_FC x S(m_jY) x R(m_jj, m_jY)`, with S the
initial RPF (fixed, from the anti-QCD sideband) and R the fitted polynomial. This
measures R bin by bin directly from data, without the fit's freedom in the fail bins:

    R_meas = (PC_data - TT_PC) / ((FC_data - TT_FC) x S_prefit(m_jY))

and compares it with the fitted R. If the fitted form is right, R_meas scatters
around it with no trend in m_jj or m_jY.

**Only TF order 0 (a constant R) is supported for now.** For higher orders the plots
would have to compare against the post-fit polynomial per bin rather than a single
constant; `make_plots` refuses any fit with more than one RPF parameter.

TT is the post-fit TT (TTxsec/LundTT, the Xbb-mistag rateParams and shape nuisances at their fitted values), read from
`postfitshapes_b.root`. Its uncertainty is not propagated into R_meas (TT is ~1% of
PC and ~8% of FC). Error bars are data statistics only: Garwood intervals on PC,
Poisson on FC.

Also shown: the post-fit TF divided by S_prefit, `Background_0_PC / Background_FC / S_prefit`,
i.e. the constant times each row's S-nuisance pull -- what the fit effectively used per
m_jY row.

`run_fit.py plot` calls this for every CR order-0 fit. Standalone, in the 2DAlphabet
environment (see README.md):

    python3 fitting/rratio_check.py fitting/output/CR/MX2000_MY200_tf0
"""

import argparse
import math
import re
import sys
from pathlib import Path

import numpy as np
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
import mplhep as hep  # noqa: E402
import ROOT  # noqa: E402
from scipy import stats  # noqa: E402

sys.path.insert(0, str(Path(__file__).resolve().parent))
from postfit_plots import DEFAULT_LUMI_TEXT, discover_regions, read_region  # noqa: E402

FAIL, PASS = "FC", "PC"
RPF_PATTERN = re.compile(r"^Background_rpf_\d+_%s_par\d+$" % FAIL)
CONSTANT_PAR = "Background_rpf_0_%s_par0" % FAIL


def garwood(n):
    """68% Garwood interval on a Poisson count (array)."""
    n = np.asarray(n, dtype=float)
    lo = np.where(n > 0, stats.chi2.ppf(0.15865, 2 * n) / 2, 0.)
    hi = stats.chi2.ppf(0.84135, 2 * (n + 1)) / 2
    return lo, hi


def poisson_pull(observed, expected):
    """Signed likelihood-ratio significance, per bin."""
    observed, expected = np.asarray(observed, float), np.asarray(expected, float)
    with np.errstate(divide="ignore", invalid="ignore"):
        term = np.where(observed > 0, observed * np.log(observed / expected), 0.)
    deviance = np.maximum(0., 2. * (term - (observed - expected)))
    return np.sign(observed - expected) * np.sqrt(deviance)


def load(area):
    """Data, post-fit TT and backgrounds in FC/PC, the fitted constant and S."""
    import json

    shapes = ROOT.TFile.Open(str(area / "postfitshapes_b.root"))
    regions = discover_regions(shapes, "postfit")
    fail, xedges, yedges = read_region(shapes, regions[FAIL])
    pas, _, _ = read_region(shapes, regions[PASS])
    shapes.Close()

    diag = ROOT.TFile.Open(str(area / "fitDiagnosticsTest.root"))
    result = diag.Get("fit_b")
    params = {p.GetName(): (p.getVal(), p.getError()) for p in result.floatParsFinal()}
    diag.Close()
    rpf = sorted(n for n in params if RPF_PATTERN.match(n))
    if rpf != [CONSTANT_PAR]:
        raise NotImplementedError("R_ratio plots support TF order 0 only; %s has %s"
                                  % (area.name, ", ".join(rpf)))

    with open(str(area.parent / "initial_rpf.json")) as handle:
        initial = json.load(handle)
    if not np.allclose(initial["mjy_edges"], yedges):
        raise ValueError("initial_rpf.json m_jY edges %s differ from the fit's %s"
                         % (initial["mjy_edges"], list(yedges)))
    return {
        "xedges": xedges, "yedges": yedges,
        "data_pass": pas["data_obs"][0], "data_fail": fail["data_obs"][0],
        "tt_pass": pas["TT"][0], "tt_fail": fail["TT"][0],
        "bkg_pass": pas["Background_0"][0], "bkg_fail": fail["Background"][0],
        "S": np.array(initial["shape"]), "S_err": np.array(initial["shape_err"]),
        "constant": params[CONSTANT_PAR],
    }


def measured_ratio(data_pass, tt_pass, data_fail, fail_sub, denominator):
    """R_meas = (data_pass - tt_pass) / denominator with asymmetric stat errors.

    `denominator` is (FC - TT) x S, already summed as needed; `data_fail` and `fail_sub`
    (FC data and FC - TT, summed the same way) give the FC relative stat error.
    """
    ratio = (data_pass - tt_pass) / denominator
    lo, hi = garwood(data_pass)
    fail_rel = np.sqrt(np.maximum(data_fail, 1.)) / np.abs(fail_sub)
    err_lo = np.hypot((data_pass - lo) / denominator, np.abs(ratio) * fail_rel)
    err_hi = np.hypot((hi - data_pass) / denominator, np.abs(ratio) * fail_rel)
    return ratio, err_lo, err_hi


def _save(fig, outstem):
    for suffix in ("png", "pdf"):
        fig.savefig("%s.%s" % (outstem, suffix), bbox_inches="tight")
    plt.close(fig)


def _constant_band(ax, c, c_err, label=True):
    ax.axhline(1e3 * c, color="tab:red", linewidth=2,
               label="Residual: %.2f $\\pm$ %.2f" % (1e3 * c, 1e3 * c_err) if label else None)
    ax.axhspan(1e3 * (c - c_err), 1e3 * (c + c_err), color="tab:red", alpha=0.2, linewidth=0)


def plot_projection(outstem, edges, ratio, err_lo, err_hi, effective, c, c_err, xlabel, lumi,
                    s_band=None, note=None):
    centers, half = 0.5 * (edges[:-1] + edges[1:]), 0.5 * (edges[1:] - edges[:-1])
    fig, ax = plt.subplots(figsize=(10, 8))
    if s_band is not None:
        ax.bar(centers, 2e3 * c * s_band, bottom=1e3 * c * (1 - s_band), width=2 * half,
               color="tab:blue", alpha=0.15, edgecolor="none",
               label="Constant $\\times$ TF initial uncert.")
    _constant_band(ax, c, c_err)
    ax.stairs(1e3 * effective, edges, color="tab:blue", linewidth=2, linestyle="--",
              label="Post-fit / initial TF")
    ax.errorbar(centers, 1e3 * ratio, xerr=half, yerr=[1e3 * err_lo, 1e3 * err_hi], fmt="o",
                color="black", markersize=6, label="Data TF ratio (t$\\bar{t}$ subtracted)")
    ax.set_xlim(edges[0], edges[-1])
    top = float(np.nanmax(1e3 * (ratio + err_hi)))
    ax.set_ylim(0, max(1.6 * top, 12))
    ax.set_xlabel(xlabel)
    ax.set_ylabel(r"$R_{\mathrm{ratio}}$ $\times 10^{3}$")
    if note:
        ax.text(0.03, 0.97, note, transform=ax.transAxes, ha="left", va="top", fontsize=16)
    ax.legend(loc="upper right", fontsize=15)
    hep.cms.label(ax=ax, label="WiP", data=True, rlabel=lumi, fontsize=18)
    _save(fig, outstem)


def plot_per_row(outstem, d, ratio, err_lo, err_hi, effective):
    xedges, yedges = d["xedges"], d["yedges"]
    c, c_err = d["constant"]
    centers, half = 0.5 * (xedges[:-1] + xedges[1:]), 0.5 * (xedges[1:] - xedges[:-1])
    ny = len(yedges) - 1
    ncol = 3
    nrow = int(math.ceil(ny / ncol))
    fig, axes = plt.subplots(nrow, ncol, figsize=(18, 5 * nrow), sharex=True)
    for j, ax in enumerate(axes.flat):
        if j >= ny:
            ax.set_visible(False)
            continue
        s_rel = d["S_err"][j] / d["S"][j]
        ax.axhspan(1e3 * c * (1 - s_rel), 1e3 * c * (1 + s_rel), color="tab:blue", alpha=0.15, linewidth=0)
        _constant_band(ax, c, c_err, label=False)
        ax.axhline(1e3 * effective[0, j], color="tab:blue", linestyle="--", linewidth=1.5)
        ax.errorbar(centers, 1e3 * ratio[:, j], xerr=half,
                    yerr=[1e3 * err_lo[:, j], 1e3 * err_hi[:, j]], fmt="o", color="black", markersize=4)
        ax.text(0.03, 0.95, "$m_{jY}$ %g-%g GeV\nPC data = %d"
                % (yedges[j], yedges[j + 1], d["data_pass"][:, j].sum()),
                transform=ax.transAxes, ha="left", va="top", fontsize=14)
        ax.set_xlim(xedges[0], xedges[-1])
        ax.set_ylim(0, 25)
        ax.tick_params(labelsize=13)
        if j % ncol == 0:
            ax.set_ylabel(r"$R_{\mathrm{ratio}}$ $\times 10^{3}$", fontsize=15)
        if j >= ny - ncol:
            ax.set_xlabel(r"$m_{jj}$ [GeV]", fontsize=15)
    fig.suptitle("Measured $R_{\\mathrm{ratio}}$ per $m_{jY}$ row (red: residual; blue dashed: "
                 "post-fit / initial TF; blue band: constant $\\times$ TF initial uncert.)", fontsize=16, y=0.995)
    fig.tight_layout()
    _save(fig, outstem)


def make_plots(area, outdir=None, lumi_text=DEFAULT_LUMI_TEXT):
    """Write the R_ratio plots for one fitted CR run directory into `outdir`
    (default `<area>/rratio`). Raises NotImplementedError for TF order > 0."""
    area = Path(area).resolve()
    outdir = Path(outdir) if outdir else area / "rratio"
    outdir.mkdir(parents=True, exist_ok=True)
    plt.style.use(hep.style.CMS)

    d = load(area)
    c, c_err = d["constant"]
    S = d["S"]
    fail_sub = d["data_fail"] - d["tt_fail"]
    denominator = fail_sub * S[None, :]
    effective = d["bkg_pass"] / d["bkg_fail"] / S[None, :]

    ratio, err_lo, err_hi = measured_ratio(d["data_pass"], d["tt_pass"], d["data_fail"],
                                           fail_sub, denominator)

    def project(axis):
        """Projection onto one axis; the fail side is summed as (FC - TT) x S, bin by bin."""
        dp, tp, den = (d["data_pass"].sum(axis=axis), d["tt_pass"].sum(axis=axis),
                       denominator.sum(axis=axis))
        r, lo, hi = measured_ratio(dp, tp, d["data_fail"].sum(axis=axis), fail_sub.sum(axis=axis), den)
        eff = (effective * denominator).sum(axis=axis) / den
        return r, lo, hi, eff, poisson_pull(dp, c * den + tp)

    rx, rx_lo, rx_hi, effx, pulls_x = project(1)
    ry, ry_lo, ry_hi, effy, pulls_y = project(0)

    plot_projection(str(outdir / "rratio_vs_mjy"), d["yedges"], ry, ry_lo, ry_hi, effy, c, c_err,
                    r"$m_{jY}$ [GeV]", lumi_text, s_band=d["S_err"] / S,
                    note="$\\chi^2$ vs constant = %.1f / %d" % (float(np.sum(pulls_y ** 2)), len(ry)))
    plot_projection(str(outdir / "rratio_vs_mjj"), d["xedges"], rx, rx_lo, rx_hi, effx, c, c_err,
                    r"$m_{jj}$ [GeV]", lumi_text,
                    note="$m_{jY}$ integrated (FC weighted by S)\n"
                         "$\\chi^2$ vs constant = %.1f / %d" % (float(np.sum(pulls_x ** 2)), len(rx)))
    plot_per_row(str(outdir / "rratio_vs_mjj_per_mjy"), d, ratio, err_lo, err_hi, effective)
    print("R_ratio plots (constant %.2f +- %.2f e-3) written to %s" % (1e3 * c, 1e3 * c_err, outdir))
    return outdir


def parse_args(argv=None):
    parser = argparse.ArgumentParser(description=__doc__,
                                     formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("area", help="Fitted CR run directory, e.g. fitting/output/CR/MX2000_MY200_tf0")
    parser.add_argument("--outdir", default=None, help="Default: <area>/rratio")
    parser.add_argument("--lumi-text", default=DEFAULT_LUMI_TEXT)
    return parser.parse_args(argv)


def main(argv=None):
    args = parse_args(argv)
    ROOT.gROOT.SetBatch(True)
    make_plots(args.area, args.outdir, args.lumi_text)
    return 0


if __name__ == "__main__":
    sys.exit(main())
