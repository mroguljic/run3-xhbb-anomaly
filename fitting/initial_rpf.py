"""Initial pass/fail ratio (RPF) in m_jY, measured in the anti-QCD sideband.
---------------
Captures the binned shape of RPF in a sideband so that the fit only has to account for residual difference
"""

import ctypes
import json
import math
import sys
from pathlib import Path

import numpy as np
import ROOT

REPO_ROOT = Path(__file__).resolve().parent.parent
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))
from cuts import TEMPLATE_TAGGING_WPS  # noqa: E402

# The fit sums 2024+2025 templates and both years share identical tagging WPs
# (cuts.py copies 2024's config to 2025), so either year's config is equivalent here.
_WPS = TEMPLATE_TAGGING_WPS["2024"]

THN_NAME = "inclusive_h_xbb_vs_y_antiqcd"
# THnD axis order: m_jj, m_jY, H Xbb, Y anti-QCD.
AX_MJJ, AX_MJY, AX_XBB, AX_AQ = 0, 1, 2, 3

# Sideband used only to measure this initial shape (not the analysis Control region):
# below Control's own lower boundary, down to an arbitrary floor with enough stats.
SIDEBAND_ANTIQCD = (0.1, _WPS["y_antiqcd_wp_lo"])
XBB_PASS = (_WPS["h_xbb_wp"], 1.0)
XBB_FAIL = (_WPS["h_xbb_wp_lo"], _WPS["h_xbb_wp"])
BLINDED_ANTIQCD_MIN = _WPS["y_antiqcd_wp"]   # the SR; never integrated for data
NUISANCE_PREFIX = "InitialRPF_mjy"


def _bin_range(axis, lo, hi):
    """First and last bin of `axis` spanning exactly [lo, hi); raise if lo or hi is not an edge."""
    first, last = axis.FindBin(lo + 1e-6), axis.FindBin(hi - 1e-6)
    if (abs(axis.GetBinLowEdge(first) - lo) > 1e-6 * max(1, abs(lo))
            or abs(axis.GetBinUpEdge(last) - hi) > 1e-6 * max(1, abs(hi))):
        raise ValueError("%s: [%g, %g] is not on the bin edges of the %s axis of %s"
                         % (axis.GetTitle(), lo, hi, axis.GetName(), THN_NAME))
    return first, last


def _integrate(thn, mjj, mjy, xbb, antiqcd):
    """Sum of weights and its error over a box of the joint histogram."""
    ranges = {AX_MJJ: mjj, AX_MJY: mjy, AX_XBB: xbb, AX_AQ: antiqcd}
    for index, (lo, hi) in ranges.items():
        axis = thn.GetAxis(index)
        axis.SetRange(*_bin_range(axis, lo, hi))
    projection = thn.Projection(AX_MJJ)
    error = ctypes.c_double(0.)
    value = projection.IntegralAndError(0, projection.GetNbinsX() + 1, error)
    projection.Delete()
    for index in ranges:
        thn.GetAxis(index).SetRange(0, 0)
    return value, error.value


def _open(templates_dir, antiqcd, data_file="templates_JetMET.root", tt_file="templates_TT.root"):
    """Open the data and TT joint histograms, refusing any sideband that reaches the SR."""
    if antiqcd[1] > BLINDED_ANTIQCD_MIN:
        raise ValueError("Sideband %s reaches into the blinded SR (anti-QCD > %g)"
                         % (antiqcd, BLINDED_ANTIQCD_MIN))
    handles = {}
    for key, name in (("data", data_file), ("tt", tt_file)):
        root_file = ROOT.TFile.Open(str(Path(templates_dir) / name))
        if not root_file or root_file.IsZombie():
            raise IOError("Cannot open %s" % (Path(templates_dir) / name))
        thn = root_file.Get(THN_NAME)
        if not thn:
            raise IOError("No %s in %s" % (THN_NAME, name))
        handles[key] = (root_file, thn)
    return handles


def _box_ratio(handles, mjj, mjy, antiqcd):
    """TT-subtracted pass/fail ratio in one (m_jj, m_jY) box, with its statistical error
    (data Poisson plus TT MC stat)."""
    def box(key, xbb):
        return _integrate(handles[key][1], mjj, mjy, xbb, antiqcd)
    (dp, dp_err), (df, df_err) = box("data", XBB_PASS), box("data", XBB_FAIL)
    (tp, tp_err), (tf, tf_err) = box("tt", XBB_PASS), box("tt", XBB_FAIL)
    numerator, denominator = dp - tp, df - tf
    ratio = numerator / denominator
    rel = math.sqrt((dp_err ** 2 + tp_err ** 2) / numerator ** 2
                    + (df_err ** 2 + tf_err ** 2) / denominator ** 2)
    return {"pass": dp, "fail": df, "tt_pass": tp, "tt_fail": tf,
            "ratio": ratio, "ratio_err": ratio * rel}


def measure(templates_dir, mjy_edges, mjj_range=(900., 4000.), antiqcd=SIDEBAND_ANTIQCD):
    """Measure the sideband pass/fail ratio per m_jY bin, TT subtracted.

    Returns a dict with the absolute ratio, the shape S normalised to the inclusive
    sideband ratio, and their statistical uncertainties (data Poisson plus TT MC stat).
    """
    handles = _open(templates_dir, antiqcd)
    rows = []
    for lo, hi in zip(mjy_edges[:-1], mjy_edges[1:]):
        row = _box_ratio(handles, mjj_range, (lo, hi), antiqcd)
        row.update({"lo": lo, "hi": hi})
        rows.append(row)
    for root_file, _ in handles.values():
        root_file.Close()

    inclusive = (sum(r["pass"] - r["tt_pass"] for r in rows)
                 / sum(r["fail"] - r["tt_fail"] for r in rows))
    ratio = np.array([r["ratio"] for r in rows])
    ratio_err = np.array([r["ratio_err"] for r in rows])
    return {
        "mjy_edges": [float(e) for e in mjy_edges],
        "mjj_range": list(mjj_range),
        "antiqcd": list(antiqcd),
        "inclusive_ratio": inclusive,
        "ratio": ratio.tolist(),
        "ratio_err": ratio_err.tolist(),
        "shape": (ratio / inclusive).tolist(),
        "shape_err": (ratio_err / inclusive).tolist(),
        "rows": rows,
    }


def measure_mjj(templates_dir, mjy_range, mjj_range=(900., 4000.), antiqcd=SIDEBAND_ANTIQCD):
    """The same sideband ratio projected on m_jj instead (m_jY integrated over `mjy_range`).

    Not used by the fit: it is the evidence that mjj dependence is weak. 
    Binned in the joint histogram's own m_jj edges within `mjj_range`.
    """
    handles = _open(templates_dir, antiqcd)
    axis = handles["data"][1].GetAxis(AX_MJJ)
    edges = [axis.GetBinLowEdge(b) for b in range(1, axis.GetNbins() + 2)]
    edges = [e for e in edges if mjj_range[0] - 1e-6 <= e <= mjj_range[1] + 1e-6]
    rows = [_box_ratio(handles, (lo, hi), mjy_range, antiqcd) for lo, hi in zip(edges[:-1], edges[1:])]
    for root_file, _ in handles.values():
        root_file.Close()

    inclusive = (sum(r["pass"] - r["tt_pass"] for r in rows)
                 / sum(r["fail"] - r["tt_fail"] for r in rows))
    shape = np.array([r["ratio"] for r in rows]) / inclusive
    shape_err = np.array([r["ratio_err"] for r in rows]) / inclusive
    return {
        "mjj_edges": edges,
        "mjy_range": list(mjy_range),
        "antiqcd": list(antiqcd),
        "inclusive_ratio": inclusive,
        "shape": shape.tolist(),
        "shape_err": shape_err.tolist(),
        # Flatness test, not a fit: chi2 of the shape against 1, one dof lost to the normalisation.
        "chi2_flat": float(np.sum(((shape - 1.) / shape_err) ** 2)),
        "ndf_flat": len(rows) - 1,
    }


def make_object(name, binning, measurement):
    """Build shape S as a 2DAlphabet Generic2D: flat in m_jj, one constrained nuisance per m_jY bin.

    Not BinnedDistribution.AddShapeTemplates: it adds only one nuisance per call and uses a
    different (sigmoid-blended) interpolation, so the bin variables are built here directly.
    """
    from TwoDAlphabet.alphawrap import Generic2D

    out = Generic2D(name, binning)
    shape, shape_err = measurement["shape"], measurement["shape_err"]
    if len(shape) != len(binning.ybinList) - 1:
        raise ValueError("Initial RPF has %d m_jY bins, the fit binning %d"
                         % (len(shape), len(binning.ybinList) - 1))
    thetas = []
    for ybin, (value, error) in enumerate(zip(shape, shape_err), start=1):
        theta = ROOT.RooRealVar("%s%d" % (NUISANCE_PREFIX, ybin), "%s%d" % (NUISANCE_PREFIX, ybin),
                                0., -5., 5.)
        thetas.append(theta)
        out.nuisances.append({"name": theta.GetName(), "constraint": "param 0 1", "obj": theta})
        formula = "%.8g*pow(%.8g,@0)" % (value, 1. + error / value)
        for cat in out.subspaces:
            for xbin in range(1, len(binning.xbinByCat[cat])):
                bin_name = "%s_%s_bin_%s-%s" % (name, cat, xbin, ybin)
                out.binVars[bin_name] = ROOT.RooFormulaVar(bin_name, bin_name, formula,
                                                           ROOT.RooArgList(theta))
    out._varStorage.extend(thetas)   # keep the RooRealVars alive
    return out


def plot(measurement, out_dir, lumi_text):
    """Plot S with its uncertainties (binned, no fit) and write the numbers next to it."""
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt
    import mplhep as hep

    out_dir = Path(out_dir)
    out_dir.mkdir(parents=True, exist_ok=True)
    edges = np.array(measurement["mjy_edges"])
    centers, half = (edges[:-1] + edges[1:]) / 2, (edges[1:] - edges[:-1]) / 2
    shape, err = np.array(measurement["shape"]), np.array(measurement["shape_err"])
    lo, hi = measurement["antiqcd"]

    plt.style.use(hep.style.CMS)
    fig, ax = plt.subplots(figsize=(10, 8))
    ax.bar(centers, 2 * err, bottom=shape - err, width=2 * half, color="tab:blue", alpha=0.25,
           edgecolor="none", label="Stat. uncertainty (one nuisance per bin)")
    ax.stairs(shape, edges, color="tab:blue", linewidth=2, label="Initial RPF($m_{jY}$)")
    ax.errorbar(centers, shape, yerr=err, fmt="o", color="black", markersize=5)
    ax.axhline(1.0, color="gray", linestyle="--", linewidth=1)
    ax.set_xlim(edges[0], edges[-1])
    ax.set_ylim(0, max(2.0, float(np.max(shape + err)) * 1.3))
    ax.set_xlabel(r"$m_{jY}$ [GeV]")
    ax.set_ylabel("Pass/fail ratio / inclusive")
    ax.text(0.03, 0.97,
            "Sideband: %.1f < anti-QCD $\\leq$ %.1f\nXbb > 0.99 / 0.5-0.99, t$\\bar{t}$ subtracted\n"
            "Inclusive ratio = %.2f $\\times10^{-3}$" % (lo, hi, 1e3 * measurement["inclusive_ratio"]),
            transform=ax.transAxes, ha="left", va="top", fontsize=16)
    ax.legend(loc="lower right", fontsize=16)
    hep.cms.label(ax=ax, label="WiP", data=True, rlabel=lumi_text)
    for suffix in ("png", "pdf"):
        fig.savefig(str(out_dir / ("initial_rpf.%s" % suffix)), bbox_inches="tight")
    plt.close(fig)

    with open(str(out_dir / "initial_rpf.json"), "w") as out_file:
        json.dump(measurement, out_file, indent=2)
    return out_dir / "initial_rpf.png"


def plot_mjj(measurement, out_dir, lumi_text):
    """Plot the sideband ratio vs m_jj (from `measure_mjj`), to show it is flat there."""
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt
    import mplhep as hep

    out_dir = Path(out_dir)
    out_dir.mkdir(parents=True, exist_ok=True)
    edges = np.array(measurement["mjj_edges"])
    centers, half = (edges[:-1] + edges[1:]) / 2, (edges[1:] - edges[:-1]) / 2
    shape, err = np.array(measurement["shape"]), np.array(measurement["shape_err"])
    lo, hi = measurement["antiqcd"]
    mjy_lo, mjy_hi = measurement["mjy_range"]

    plt.style.use(hep.style.CMS)
    fig, ax = plt.subplots(figsize=(10, 8))
    ax.errorbar(centers, shape, xerr=half, yerr=err, fmt="o", color="black", markersize=5,
                label="RPF, $\\chi^2$/ndf vs flat = %.1f/%d"
                      % (measurement["chi2_flat"], measurement["ndf_flat"]))
    ax.axhline(1.0, color="gray", linestyle="--", linewidth=1)
    ax.set_xlim(edges[0], edges[-1])
    ax.set_ylim(0, 2.4)
    ax.set_xlabel(r"$m_{jj}$ [GeV]")
    ax.set_ylabel("Pass/fail ratio / inclusive")
    ax.text(0.03, 0.97,
            "Sideband: %.1f < anti-QCD $\\leq$ %.1f\n"
            "Xbb > 0.99 / 0.5-0.99, t$\\bar{t}$ subtracted\n"
            "Inclusive ratio = %.2f $\\times10^{-3}$" % (lo, hi, 1e3 * measurement["inclusive_ratio"]),
            transform=ax.transAxes, ha="left", va="top", fontsize=16)
    ax.legend(loc="lower right", fontsize=16)
    hep.cms.label(ax=ax, label="WiP", data=True, rlabel=lumi_text)
    for suffix in ("png", "pdf"):
        fig.savefig(str(out_dir / ("initial_rpf_mjj.%s" % suffix)), bbox_inches="tight")
    plt.close(fig)

    with open(str(out_dir / "initial_rpf_mjj.json"), "w") as out_file:
        json.dump(measurement, out_file, indent=2)
    return out_dir / "initial_rpf_mjj.png"
