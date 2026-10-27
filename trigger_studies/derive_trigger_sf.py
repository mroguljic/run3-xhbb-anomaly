"""Trigger efficiencies and data/MC scale factors vs m_jY, from fill_trigger_histograms.py output.

Why m_jY: HLT_AK8DiPFJet250_250_SoftDropMass40 needs an online soft-drop mass above 40 GeV on
both jets, while offline the Y candidate only needs m_SD >= 40. The dijet leg therefore
turns on in m_jY, not in m_jj (where the old measurement showed a flat ~87% QCD plateau
against ~99% for signal). The PNet-tagged leg rescues events in Xbb, so the OR is measured
per H-candidate Xbb category (the analysis Fail and Pass bands).

Data efficiencies use the Muon PD with HLT_Mu50 required ("ref"). For MC, both "ref" (HLT_Mu50
also required, same composition bias as the data) and "noref" (the analysis population) are
available; the SF denominator is chosen with --mc-reference/--mc-selection, and the spread
between MC processes is reported so a systematic can be assigned.

Outputs, per year, in trigger_studies/sf/:
  plots/<year>/*.png          efficiency and SF figures
  trigger_sf_<year>.json      correctionlib SF, inputs (systematic, m_jY, m_jj, h_xbb)   [--write-sf]

Usage:
  anomaly_exec trigger_studies/derive_trigger_sf.py
  anomaly_exec trigger_studies/derive_trigger_sf.py --write-sf --mc-reference QCD --mc-selection noref
"""
import argparse
import glob
import json
import os
import sys

import numpy as np
import ROOT
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import mplhep as hep

REPO_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, REPO_ROOT)
from filelists.xsecs import get_int_lumi  # noqa: E402

ROOT.gROOT.SetBatch(True)
ROOT.gErrorIgnoreLevel = ROOT.kError
hep.style.use("CMS")

HIST_DIR = os.path.join(REPO_ROOT, "trigger_studies", "hists")
OUT_DIR = os.path.join(REPO_ROOT, "trigger_studies", "sf")

# THnD axis indices (see fill_trigger_histograms.AXES)
AX_MJJ, AX_MJY, AX_XBB, AX_YPT = 0, 1, 2, 3

# Sample groups: label -> glob of trig_<dataset>.root files within a year's directory
GROUPS = {
    "data": "trig_Muon*.root",
    "QCD": "trig_QCD-4Jets_HT-*.root",
    "TT": "trig_TTto*.root",
    "Z(qq)": "trig_Zto2Q-*.root",
    "MX2000_MY200": "trig_MX2000_MY200.root",
    "MX3000_MY300": "trig_MX3000_MY300.root",
    "MX1800_MY100": "trig_MX1800_MY100.root",
    "MX2500_MY400": "trig_MX2500_MY400.root",
    "MX3500_MY200": "trig_MX3500_MY200.root",
}
BKG_MC = ["QCD", "TT", "Z(qq)"]
SIGNALS = [g for g in GROUPS if g.startswith("MX")]
COLORS = {"data": "black", "QCD": "#5790fc", "TT": "#f89c20", "Z(qq)": "#964a8b",
          "MX2000_MY200": "#e42536", "MX3000_MY300": "#7a21dd", "MX1800_MY100": "#9c9ca1",
          "MX2500_MY400": "#a96b59", "MX3500_MY200": "#b9ac70"}

# H-candidate Xbb categories used by the analysis (cuts.TEMPLATE_REGION_BOUNDARIES)
XBB_CATEGORIES = {"Fail": (0.5, 0.99), "Pass": (0.99, 1.0)}

# m_jY binning of the SF: the fit binning (fitting/config_base.json)
SF_MJY_EDGES = [40, 60, 80, 100, 120, 140, 160, 200, 250, 600]

# Binning of the written SF, per Xbb category. Fail: the fit m_jY bins, and a coarse m_jj
# split because in the lowest m_jY bin (the online soft-drop mass turn-on) the SF rises
# with m_jj below ~1300 GeV (2025: 0.92 at 950 -> 0.97 above 1500); above m_jY 60 it is
# flat in m_jj. Pass: a single bin -- the PNet leg makes the OR ~99-100% efficient
# everywhere and the per-bin SFs are all consistent with 1 at 3-10% statistical precision.
SF_BINNING = {
    "Fail": {"m_jY": SF_MJY_EDGES, "m_jj": [900, 1100, 1300, 4000]},
    "Pass": {"m_jY": [40, 600], "m_jj": [900, 4000]},
}


# ----------------------------------------------------------------------------- loading
def load_group(year, pattern):
    """Sum the THnDs of every file matching pattern. Returns {name: THnD} or None."""
    files = sorted(glob.glob(os.path.join(HIST_DIR, year, pattern)))
    if not files:
        return None
    summed = {}
    for path in files:
        f = ROOT.TFile.Open(path)
        for key in f.GetListOfKeys():
            name = key.GetName()
            if name == "info":
                continue
            h = f.Get(name)
            if name in summed:
                summed[name].Add(h)
            else:
                summed[name] = h.Clone(f"{year}_{pattern}_{name}")
        f.Close()
    return summed


def load_year(year):
    groups = {}
    for label, pattern in GROUPS.items():
        hists = load_group(year, pattern)
        if hists is None:
            print(f"  [{year}] no files for {label} ({pattern})")
            continue
        groups[label] = hists
    return groups


# ----------------------------------------------------------------------------- projections
def project(hnd, axis, ranges):
    """Project a THnD on `axis` after restricting other axes to value ranges.

    ranges: {axis_index: (lo, hi)} in axis units; lo/hi must be bin edges.
    Returns (edges, sumw, sumw2) as numpy arrays (no under/overflow).
    """
    for i in range(hnd.GetNdimensions()):
        hnd.GetAxis(i).SetRange(0, 0)
    for i, (lo, hi) in ranges.items():
        ax = hnd.GetAxis(i)
        b_lo = ax.FindFixBin(lo + 1e-9)
        b_hi = ax.FindFixBin(hi - 1e-9)
        if abs(ax.GetBinLowEdge(b_lo) - lo) > 1e-6 or abs(ax.GetBinUpEdge(b_hi) - hi) > 1e-6:
            raise ValueError(f"range {lo}-{hi} is not aligned with the bin edges of axis {i}")
        ax.SetRange(b_lo, b_hi)
    h1 = hnd.Projection(axis, "E")
    n = h1.GetNbinsX()
    edges = np.array([h1.GetXaxis().GetBinLowEdge(i) for i in range(1, n + 2)])
    sumw = np.array([h1.GetBinContent(i) for i in range(1, n + 1)])
    sumw2 = np.array([h1.GetBinError(i) ** 2 for i in range(1, n + 1)])
    for i in range(hnd.GetNdimensions()):
        hnd.GetAxis(i).SetRange(0, 0)
    h1.Delete()
    return edges, sumw, sumw2


def rebin(edges, sumw, sumw2, new_edges):
    """Merge bins onto new_edges (which must be a subset of edges)."""
    idx = [int(np.argmin(np.abs(edges - e))) for e in new_edges]
    for e, i in zip(new_edges, idx):
        if abs(edges[i] - e) > 1e-6:
            raise ValueError(f"edge {e} not in the histogram binning")
    w = np.array([sumw[a:b].sum() for a, b in zip(idx[:-1], idx[1:])])
    w2 = np.array([sumw2[a:b].sum() for a, b in zip(idx[:-1], idx[1:])])
    return np.array(new_edges, dtype=float), w, w2


def project2d(hnd, ax_x, ax_y, ranges, x_edges, y_edges):
    """Sum a THnD into (x_edges x y_edges) cells after restricting other axes to ranges.

    Returns (sumw, sumw2) arrays of shape (len(x_edges)-1, len(y_edges)-1).
    """
    sumw = np.zeros((len(x_edges) - 1, len(y_edges) - 1))
    sumw2 = np.zeros_like(sumw)
    for i, (x_lo, x_hi) in enumerate(zip(x_edges[:-1], x_edges[1:])):
        for j, (y_lo, y_hi) in enumerate(zip(y_edges[:-1], y_edges[1:])):
            cell = dict(ranges)
            cell[ax_y] = (y_lo, y_hi)
            edges, w, w2 = project(hnd, ax_x, cell)
            _, w, w2 = rebin(edges, w, w2, [x_lo, x_hi])
            sumw[i, j], sumw2[i, j] = w[0], w2[0]
    return sumw, sumw2


def efficiency(passed, total, total_w2, is_data):
    """Efficiency and (low, high) errors per bin.

    Data: Clopper-Pearson on the (unweighted) counts. MC: normal approximation with the
    effective number of entries n_eff = (sum w)^2 / sum w^2 of the denominator.
    Bins with no denominator get NaN.
    """
    eff = np.full(len(total), np.nan)
    lo = np.full(len(total), np.nan)
    hi = np.full(len(total), np.nan)
    for i, (p, t) in enumerate(zip(passed, total)):
        if t <= 0:
            continue
        e = p / t
        eff[i] = e
        if is_data:
            n, k = int(round(t)), int(round(p))
            lo[i] = e - ROOT.TEfficiency.ClopperPearson(n, k, 0.682689, False)
            hi[i] = ROOT.TEfficiency.ClopperPearson(n, k, 0.682689, True) - e
        else:
            n_eff = t * t / total_w2[i] if total_w2[i] > 0 else 0.0
            if n_eff <= 0:
                continue
            ec = min(max(e, 0.0), 1.0)
            err = np.sqrt(max(ec * (1 - ec), 1.0 / n_eff) / n_eff)
            lo[i] = hi[i] = err
    return eff, lo, hi


def eff_curve(group, selection, requirement, axis, ranges, new_edges=None, is_data=False):
    """(edges, eff, err_lo, err_hi, sumw_total, sumw2_total) of `requirement` along `axis`."""
    edges, t, t2 = project(group[f"{selection}_total"], axis, ranges)
    _, p, p2 = project(group[f"{selection}_{requirement}"], axis, ranges)
    if new_edges is not None:
        _, p, p2 = rebin(edges, p, p2, new_edges)
        edges, t, t2 = rebin(edges, t, t2, new_edges)
    return (edges,) + efficiency(p, t, t2, is_data) + (t, t2)


def ratio(num, den):
    """SF and symmetric error from two (eff, lo, hi) tuples."""
    (n, n_lo, n_hi), (d, d_lo, d_hi) = num, den
    with np.errstate(divide="ignore", invalid="ignore"):
        sf = n / d
        err = sf * np.sqrt((0.5 * (n_lo + n_hi) / n) ** 2 + (0.5 * (d_lo + d_hi) / d) ** 2)
    return sf, err


def selection_for(label, mc_selection):
    return "ref" if label == "data" else mc_selection


# ----------------------------------------------------------------------------- plotting
def cms(ax, year):
    hep.cms.label(ax=ax, text="WiP", data=True, year=year, com=13.6,
                  lumi=get_int_lumi(year) / 1000.0, lumi_format="{0:.0f}")


def step_errorbar(ax, edges, y, lo, hi, **kw):
    centers = 0.5 * (edges[1:] + edges[:-1])
    halfw = 0.5 * (edges[1:] - edges[:-1])
    ok = np.isfinite(y) & np.isfinite(lo) & np.isfinite(hi)
    ax.errorbar(centers[ok], y[ok], xerr=halfw[ok], yerr=[lo[ok], hi[ok]], fmt="o",
                markersize=4, **kw)


def plot_eff_and_sf(groups, labels, requirement, axis, ranges, new_edges, x_label, title, out_path,
                    year, mc_selection, sf_labels):
    fig, (ax1, ax2) = plt.subplots(2, 1, figsize=(9, 9), sharex=True,
                                   gridspec_kw={"height_ratios": [3, 1.3]})
    cms(ax1, year)
    curves = {}
    edges = None
    for label in labels:
        if label not in groups:
            continue
        sel = selection_for(label, mc_selection)
        edges, eff, lo, hi, _, _ = eff_curve(groups[label], sel, requirement, axis, ranges, new_edges,
                                             is_data=(label == "data"))
        curves[label] = (eff, lo, hi)
        tag = f"{label} ({'HLT_Mu50' if sel == 'ref' else 'no ref.'})"
        step_errorbar(ax1, edges, eff, lo, hi, color=COLORS[label], label=tag)
    ax1.set_ylabel("Efficiency")
    ax1.set_ylim(0, 1.15)
    ax1.legend(fontsize=11, title=title, title_fontsize=12, loc="lower right", ncol=2)
    if "data" in curves:
        for label in sf_labels:
            if label in curves:
                sf, err = ratio(curves["data"], curves[label])
                step_errorbar(ax2, edges, sf, err, err, color=COLORS[label])
    ax2.axhline(1, color="gray", ls="--", lw=1)
    ax2.set_ylim(0.7, 1.3)
    ax2.set_ylabel("Data / MC")
    ax2.set_xlabel(x_label)
    fig.tight_layout()
    fig.savefig(out_path, dpi=120)
    plt.close(fig)
    print(f"  saved {out_path}")
    return curves


# ----------------------------------------------------------------------------- SF
def sf_table(groups, reference, mc_selection, binning=None):
    """SF per Xbb category on that category's (m_jY, m_jj) grid: eff_data(ref) / eff_MC.

    Returns {category: (sf, err)} with arrays of shape (n_mjy, n_mjj). Cells without a
    measurement get SF 1 with a 100% uncertainty.
    """
    binning = binning or SF_BINNING
    out = {}
    for cat, (lo, hi) in XBB_CATEGORIES.items():
        mjy, mjj = binning[cat]["m_jY"], binning[cat]["m_jj"]
        ranges = {AX_XBB: (lo, hi)}
        cells = {}
        for label, sel in (("data", "ref"), (reference, mc_selection)):
            t, t2 = project2d(groups[label][f"{sel}_total"], AX_MJY, AX_MJJ, ranges, mjy, mjj)
            p, _ = project2d(groups[label][f"{sel}_or"], AX_MJY, AX_MJJ, ranges, mjy, mjj)
            eff, e_lo, e_hi = efficiency(p.ravel(), t.ravel(), t2.ravel(), is_data=(label == "data"))
            cells[label] = (eff, e_lo, e_hi)
        sf, err = ratio(cells["data"], cells[reference])
        bad = ~np.isfinite(sf) | ~np.isfinite(err)
        sf[bad], err[bad] = 1.0, 1.0
        shape = (len(mjy) - 1, len(mjj) - 1)
        mc_eff, mc_lo, mc_hi = cells[reference]
        out[cat] = (sf.reshape(shape), err.reshape(shape),
                    mc_eff.reshape(shape), (0.5 * (mc_lo + mc_hi)).reshape(shape))
    return out


def mc_spread(tables, reference, cat):
    """Systematic from the choice of MC denominator, per cell.

    The data numerator is common to every SF, so the spread is the ratio of MC efficiencies:
    delta = eff_ref / eff_other - 1. Its statistical expectation is subtracted in quadrature,
    sqrt(max(delta^2 - sigma^2, 0)), so sparse cells (e.g. Z(qq) at high m_jY) do not turn MC
    noise into a systematic. Returns the absolute SF uncertainty, max over the other MC.
    """
    sf, _, eff_ref, err_ref = tables[reference][cat]
    spreads = []
    for label, t in tables.items():
        if label == reference:
            continue
        _, _, eff_o, err_o = t[cat]
        with np.errstate(divide="ignore", invalid="ignore"):
            delta = eff_ref / eff_o - 1.0
            sigma2 = (err_ref / eff_ref) ** 2 + (err_o / eff_o) ** 2
            spread = np.sqrt(np.clip(delta ** 2 - sigma2, 0.0, None))
        spreads.append(np.where(np.isfinite(spread), spread, 0.0))
    return sf * np.max(spreads, axis=0) if spreads else np.zeros_like(sf)


def write_correctionlib(year, tables, syst, reference, mc_selection, out_path):
    """Write the SF as a schema-v2 correctionlib file.

    Structure: systematic (nominal/up/down) -> h_xbb (Fail, Pass) -> (m_jY, m_jj) grid.
    up/down = nominal +- sqrt(stat^2 + syst^2), syst being the MC-process spread.
    """
    categories = list(XBB_CATEGORIES)
    xbb_edges = [XBB_CATEGORIES[categories[0]][0]] + [XBB_CATEGORIES[c][1] for c in categories]

    def node(shift):
        content = []
        for cat in categories:
            sf, err = tables[cat]
            values = sf + shift * np.sqrt(err ** 2 + syst[cat] ** 2)
            content.append({
                "nodetype": "multibinning", "inputs": ["m_jY", "m_jj"],
                "edges": [[float(e) for e in SF_BINNING[cat]["m_jY"]],
                          [float(e) for e in SF_BINNING[cat]["m_jj"]]],
                "content": [float(v) for v in np.clip(values, 0.0, None).ravel()],  # m_jj fastest
                "flow": "clamp",
            })
        return {"nodetype": "binning", "input": "h_xbb", "edges": [float(e) for e in xbb_edges],
                "content": content, "flow": "clamp"}

    cset = {
        "schema_version": 2,
        "description": f"Analysis trigger OR data/MC SF, {year}",
        "corrections": [{
            "name": "trigger_sf",
            "version": 1,
            "description": (
                "HLT_AK8DiPFJet250_250_SoftDropMass40 OR HLT_AK8PFJet250_SoftDropMass40_PNetBB0p06. "
                f"Data: Muon PD with HLT_Mu50. MC denominator: {reference} ({mc_selection}). "
                "Xbb Fail (0.5-0.99): binned in Y-candidate m_SD x m_jj; Xbb Pass (0.99-1): one bin. "
                "Uncertainty: stat (+) spread between QCD/TT/Z(qq) MC denominators."),
            "inputs": [
                {"name": "systematic", "type": "string", "description": "nominal, up, down"},
                {"name": "m_jY", "type": "real", "description": "y_cand_msd_nom [GeV]"},
                {"name": "m_jj", "type": "real", "description": "m_jj_nom [GeV]"},
                {"name": "h_xbb", "type": "real", "description": "h_cand_xbb"},
            ],
            "output": {"name": "weight", "type": "real"},
            "data": {"nodetype": "category", "input": "systematic", "content": [
                {"key": "nominal", "value": node(0.0)},
                {"key": "up", "value": node(+1.0)},
                {"key": "down", "value": node(-1.0)},
            ]},
        }],
    }
    with open(out_path, "w") as f:
        json.dump(cset, f, indent=1)
    import correctionlib
    check = correctionlib.CorrectionSet.from_file(out_path)["trigger_sf"]
    assert abs(check.evaluate("nominal", 50.0, 950.0, 0.7) - tables["Fail"][0][0, 0]) < 1e-9
    assert abs(check.evaluate("nominal", 300.0, 2000.0, 0.995) - tables["Pass"][0][0, 0]) < 1e-9
    print(f"  wrote {out_path}")


# ----------------------------------------------------------------------------- main
def process_year(year, args):
    print(f"\n==================== {year}")
    groups = load_year(year)
    if "data" not in groups:
        print("  no data, skipping")
        return None
    plot_dir = os.path.join(OUT_DIR, "plots", year)
    os.makedirs(plot_dir, exist_ok=True)
    mjy_fine = [40, 50, 60, 70, 80, 90, 100, 120, 140, 160, 200, 250, 300, 600]
    mc_labels = [l for l in BKG_MC + SIGNALS if l in groups]

    # 1. Dijet leg vs m_jY (analysis Xbb range), and vs m_jj above the online-mass turn-on
    plot_eff_and_sf(groups, ["data"] + mc_labels, "dijet", AX_MJY, {AX_XBB: (0.5, 1.0)}, mjy_fine,
                    "$m_{jY}$ [GeV]", "AK8DiPFJet250_250_SD40, Xbb > 0.5",
                    os.path.join(plot_dir, "dijet_eff_vs_mjy.png"), year, args.mc_selection, BKG_MC)
    plot_eff_and_sf(groups, ["data"] + mc_labels, "dijet", AX_MJJ,
                    {AX_XBB: (0.5, 1.0), AX_MJY: (100, 600)}, None,
                    "$m_{jj}$ [GeV]", "AK8DiPFJet250_250_SD40, Xbb > 0.5, $m_{jY}$ > 100",
                    os.path.join(plot_dir, "dijet_eff_vs_mjj_mjy100.png"), year, args.mc_selection,
                    BKG_MC)

    # 2. OR vs m_jY per Xbb category
    for cat, (lo, hi) in XBB_CATEGORIES.items():
        plot_eff_and_sf(groups, ["data"] + mc_labels, "or", AX_MJY, {AX_XBB: (lo, hi)}, SF_MJY_EDGES,
                        "$m_{jY}$ [GeV]", f"Trigger OR, H Xbb {cat} ({lo}-{hi})",
                        os.path.join(plot_dir, f"or_eff_vs_mjy_{cat}.png"), year, args.mc_selection,
                        BKG_MC)

    # 3. Effect of requiring HLT_Mu50 in MC (fixed m_jY bin, Xbb Fail)
    print("  MC OR efficiency ratio with/without HLT_Mu50, Xbb Fail, per SF m_jY bin:")
    for label in BKG_MC:
        if label not in groups:
            continue
        _, e_ref, *_ = eff_curve(groups[label], "ref", "or", AX_MJY, {AX_XBB: (0.5, 0.99)}, SF_MJY_EDGES)
        _, e_no, *_ = eff_curve(groups[label], "noref", "or", AX_MJY, {AX_XBB: (0.5, 0.99)}, SF_MJY_EDGES)
        print(f"    {label:6s} " + " ".join(f"{r:.3f}" for r in e_ref / e_no))

    # 4. Does the SF factorise in m_jj? SF vs m_jj in m_jY slices, Xbb Fail
    fig, ax = plt.subplots(figsize=(9, 6))
    cms(ax, year)
    for (lo, hi), color in zip([(40, 60), (60, 100), (100, 600)], ["#5790fc", "#f89c20", "#e42536"]):
        ranges = {AX_XBB: (0.5, 0.99), AX_MJY: (lo, hi)}
        e, *d, _, _ = eff_curve(groups["data"], "ref", "or", AX_MJJ, ranges, is_data=True)
        _, *m, _, _ = eff_curve(groups[args.mc_reference], args.mc_selection, "or", AX_MJJ, ranges)
        sf, err = ratio(tuple(d), tuple(m))
        step_errorbar(ax, e, sf, err, err, color=color, label=f"$m_{{jY}}$ {lo}-{hi}")
    ax.axhline(1, color="gray", ls="--", lw=1)
    ax.set_ylim(0.7, 1.3)
    ax.set_xlabel("$m_{jj}$ [GeV]")
    ax.set_ylabel(f"SF (data / {args.mc_reference})")
    ax.legend(fontsize=13, title="Trigger OR, Xbb Fail", title_fontsize=13)
    fig.tight_layout()
    out = os.path.join(plot_dir, "or_sf_vs_mjj_slices.png")
    fig.savefig(out, dpi=120)
    plt.close(fig)
    print(f"  saved {out}")

    # 5. SF on the output binning for every background MC, and the spread between them
    tables = {label: sf_table(groups, label, args.mc_selection) for label in BKG_MC if label in groups}
    for cat in XBB_CATEGORIES:
        mjy, mjj = SF_BINNING[cat]["m_jY"], SF_BINNING[cat]["m_jj"]
        print(f"  OR SF, Xbb {cat}, MC '{args.mc_selection}'; columns m_jj {mjj}:")
        for i in range(len(mjy) - 1):
            row = f"    m_jY {mjy[i]:>3}-{mjy[i + 1]:<3}"
            for label, t in tables.items():
                sf, err = t[cat][:2]
                row += f" | {label:5s} " + " ".join(f"{sf[i, j]:.3f}+-{err[i, j]:.3f}" for j in range(sf.shape[1]))
            print(row)
    return tables


def main():
    parser = argparse.ArgumentParser(description=__doc__,
                                     formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--years", nargs="+", default=["2024", "2025"])
    parser.add_argument("--mc-reference", default="QCD", choices=BKG_MC,
                        help="MC process defining the SF denominator")
    parser.add_argument("--mc-selection", default="noref", choices=["noref", "ref"],
                        help="Require HLT_Mu50 in MC too (ref) or not (noref)")
    parser.add_argument("--write-sf", action="store_true",
                        help="Write trigger_sf_<year>.json (syst: see mc_spread)")
    args = parser.parse_args()

    for year in args.years:
        tables = process_year(year, args)
        if not tables or not args.write_sf:
            continue
        reference = {cat: t[:2] for cat, t in tables[args.mc_reference].items()}
        syst = {cat: mc_spread(tables, args.mc_reference, cat) for cat in XBB_CATEGORIES}
        for cat in XBB_CATEGORIES:
            total = np.sqrt(reference[cat][1] ** 2 + syst[cat] ** 2)
            print(f"  {year} {cat}: SF {reference[cat][0].min():.3f}-{reference[cat][0].max():.3f}, "
                  f"MC-spread syst {syst[cat].min():.3f}-{syst[cat].max():.3f}, "
                  f"total unc {total.min():.3f}-{total.max():.3f}")
        os.makedirs(OUT_DIR, exist_ok=True)
        write_correctionlib(year, reference, syst, args.mc_reference, args.mc_selection,
                            os.path.join(OUT_DIR, f"trigger_sf_{year}.json"))


if __name__ == "__main__":
    main()
