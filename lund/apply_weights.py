"""Compute Lund plane reweighting factors and the anti-QCD tagger scale factor.

Reads a preselection skim of a signal sample, reweights the Y candidate jet with the
Lund plane data/MC ratio, and reports the corrected efficiency of the Y anti-QCD
selection together with the full uncertainty breakdown.

Run from the repo root, e.g.:

    anomaly_exec lund/apply_weights.py -i preselection_MX2000_MY200_batch_0.root -y 2024 \\
        -o lund/output/sf_MX2000_MY200.json
"""

import argparse
import json
import os
import sys

import numpy as np

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from cuts import TEMPLATE_REGION_BOUNDARIES
from lund import config
from lund.inputs import load_inputs
from lund.reweighter import build_reweighter


def region_mask(scores: np.ndarray, bounds) -> np.ndarray:
    """Build the selection mask for one tagger region.

    Args:
        scores (np.ndarray): Per jet tagger scores.
        bounds (tuple): (lower, upper) region boundaries; None means unbounded.

    Returns:
        np.ndarray: Boolean mask of jets in the region.
    """
    lower, upper = bounds
    mask = np.ones(len(scores), dtype=bool)
    if lower is not None:
        mask &= scores > lower
    if upper is not None:
        mask &= scores <= upper
    return mask


def efficiency_uncertainties(mask: np.ndarray, weights: dict, nom_weights: np.ndarray) -> dict:
    """Corrected efficiency of a cut and its uncertainty breakdown.

    Statistical and pT-extrapolation uncertainties come from the spread of the toy
    variations; the remaining sources come from up/down weight pairs. Any bias in the
    toy mean relative to the nominal is added to the corresponding uncertainty.

    Args:
        mask (np.ndarray): Boolean mask of jets passing the cut.
        weights (dict): Output of `LundReweighter.get_all_weights`.
        nom_weights (np.ndarray): Nominal event weights, without Lund weights.

    Returns:
        dict: Efficiencies, the scale factor, and the per-source uncertainties.
    """
    eff_nom = float(np.average(mask, weights=nom_weights))
    eff_rw = float(np.average(mask, weights=weights["nom"]))

    n_toys = weights["stat_vars"].shape[1]
    stat_effs = np.array([np.average(mask, weights=weights["stat_vars"][:, i]) for i in range(n_toys)])
    pt_effs = np.array([np.average(mask, weights=weights["pt_vars"][:, i]) for i in range(n_toys)])
    eff_stat_unc = float(abs(stat_effs.mean() - eff_rw) + stat_effs.std())
    eff_pt_unc = float(abs(pt_effs.mean() - eff_rw) + pt_effs.std())

    sys_uncs = {}
    skipped = []
    for key in config.SYS_KEYS:
        if f"{key}_up" not in weights:
            continue
        up, down = weights[f"{key}_up"], weights[f"{key}_down"]
        # A variation the tool declined to compute is left as the zeros it was
        # initialised with (e.g. 'distortion' needs >= 1000 jets, 'bquark' needs an
        # h_bl_ratio in the ratio file). Those are not a zero uncertainty.
        if not np.any(up) or not np.any(down):
            skipped.append(key)
            continue
        eff_up = float(np.average(mask, weights=up))
        eff_down = float(np.average(mask, weights=down))
        sys_uncs[key] = [eff_up - eff_rw, eff_down - eff_rw]

    # Up/down variations are frequently asymmetric and can both point the same way
    # (see the upstream FAQ), so take the largest excursion in each direction.
    total_up = eff_stat_unc**2 + eff_pt_unc**2
    total_down = eff_stat_unc**2 + eff_pt_unc**2
    for up_var, down_var in sys_uncs.values():
        total_up += max(up_var, down_var, 0.0) ** 2
        total_down += min(up_var, down_var, 0.0) ** 2
    total_up = float(total_up**0.5)
    total_down = float(total_down**0.5)

    return {
        "sys_not_computed": skipped,
        "eff_nominal": eff_nom,
        "eff_corrected": eff_rw,
        "scale_factor": eff_rw / eff_nom if eff_nom > 0 else float("nan"),
        "unc_stat": eff_stat_unc,
        "unc_pt_extrap": eff_pt_unc,
        "unc_sys": sys_uncs,
        "eff_unc_up": total_up,
        "eff_unc_down": total_down,
        "sf_unc_up": total_up / eff_nom if eff_nom > 0 else float("nan"),
        "sf_unc_down": total_down / eff_nom if eff_nom > 0 else float("nan"),
    }


def main() -> None:
    """Entry point: compute and report the Lund plane scale factors."""
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("-i", "--input", required=True, help="Preselection skim(s) of one MC sample: a ROOT file, a quoted glob pattern, or a .txt file list.")
    parser.add_argument("-y", "--year", default="2024", help="Data-taking year. Defaults to 2024.")
    parser.add_argument("-o", "--output", default=None, help="Write results to this JSON file.")
    parser.add_argument("-n", "--max-events", type=int, default=None, help="Limit the number of jets processed.")
    parser.add_argument("--ratio-file", default=None, help="Override the Lund plane ratio file for this year.")
    parser.add_argument(
        "--no-subjet-rescale",
        action="store_true",
        help="Do not rescale subjets to the corrected AK8 pT (reproduces upstream's examples).",
    )
    parser.add_argument(
        "--no-normalize",
        action="store_true",
        help="Skip upstream's weight normalisation. By default (as upstream recommends) weights are "
        "normalised to unit mean separately per prong multiplicity and flattened in jet pT, so the "
        "correction changes the substructure only -- not the mix of 2/3/4-prong jets or the pT "
        "spectrum. A single global factor would cancel in the SF; this per-class one does not.",
    )
    parser.add_argument(
        "--xbb-min",
        type=float,
        default=0.5,
        help="Lower bound on the H-candidate Xbb score in the jet selection. Default 0.5: every "
        "event that enters the templates (Fail + Pass).",
    )
    options = parser.parse_args()

    import ROOT  # Imported late so --help works without the container.

    ratio_path = options.ratio_file or config.RATIO_FILES[options.year]
    if not os.path.exists(ratio_path):
        raise FileNotFoundError(f"Lund plane ratio file not found: {ratio_path}")
    if options.ratio_file is None and options.year in config.PLACEHOLDER_RATIO_YEARS:
        print(
            f"\n*** WARNING: {options.year} has no Lund plane ratio of its own. Using {ratio_path}.\n"
            "*** These numbers validate the machinery and indicate the size of the correction.\n"
            "*** They are NOT a publishable calibration -- see lund/PLAN.md.\n"
        )

    print(f"Reading {options.input}")
    inputs = load_inputs(options.input, year=options.year, xbb_min=options.xbb_min,
                         max_events=options.max_events)
    print(f"  {len(inputs)} of {inputs.n_read} events pass the analysis selection (H Xbb > {options.xbb_min})")
    if len(inputs) == 0:
        raise RuntimeError("No jets to reweight.")

    ratio_file = ROOT.TFile.Open(ratio_path)
    reweighter = build_reweighter(ratio_file, rescale_subjets=not options.no_subjet_rescale)

    print("Computing Lund plane weights (reclustering, this is the slow part)")
    lund_weights = reweighter.get_all_weights(
        inputs.pf_cands,
        inputs.gen_parts_eta_phi,
        inputs.ak8_jets,
        gen_parts_pdg_ids=inputs.gen_parts_pdg_ids,
        nToys=config.N_TOYS,
        normalize=not options.no_normalize,
    )

    # Fold in the MC event weights; the tool only returns the Lund factors.
    for key, value in lund_weights.items():
        if isinstance(value, np.ndarray) and ("nom" in key or "up" in key or "down" in key):
            lund_weights[key] = value * inputs.weights

    n_prongs = np.asarray(lund_weights["n_prongs"])
    diagnostics = {
        "n_jets": len(inputs),
        "n_zero_prong": int((n_prongs == 0).sum()),
        "bad_match_frac": float(np.mean(lund_weights["bad_match"])),
        "reclust_still_bad_match_frac": float(np.mean(lund_weights["reclust_still_bad_match"])),
        "n_prongs_mean": float(n_prongs.mean()),
        "n_prongs_counts": {int(p): int((n_prongs == p).sum()) for p in np.unique(n_prongs)},
        "lund_weight_mean": float(np.mean(lund_weights["nom"] / inputs.weights)),
    }
    print("\nDiagnostics")
    print(f"  prongs found        : {diagnostics['n_prongs_counts']}")
    if diagnostics["n_zero_prong"]:
        frac = diagnostics["n_zero_prong"] / len(inputs)
        print(
            f"  no gen quark in jet : {diagnostics['n_zero_prong']} ({frac:.1%}) -- these get weight 1, "
            "they are Y candidates not matched to the hard process"
        )
    print(f"  bad match fraction  : {diagnostics['bad_match_frac']:.3f}  (want < 0.1 x n_prongs)")
    print(f"  still bad after +/-1: {diagnostics['reclust_still_bad_match_frac']:.3f}")
    print(f"  mean Lund weight    : {diagnostics['lund_weight_mean']:.3f}")

    results = {
        "input": options.input,
        "year": options.year,
        "ratio_file": ratio_path,
        "ratio_is_placeholder": options.ratio_file is None and options.year in config.PLACEHOLDER_RATIO_YEARS,
        "subjet_rescale": not options.no_subjet_rescale,
        "normalized": not options.no_normalize,
        "xbb_min": options.xbb_min,
        "n_read": inputs.n_read,
        "diagnostics": diagnostics,
        "regions": {},
    }

    # The Y score defines two regions that both carry signal, so both need a scale
    # factor; they are anti-correlated and should enter the fit as one nuisance.
    boundaries = TEMPLATE_REGION_BOUNDARIES[options.year]
    print("\nY anti-QCD regions")
    for region in ("Signal", "Control"):
        mask = region_mask(inputs.antiqcd, boundaries[region])
        summary = efficiency_uncertainties(mask, lund_weights, inputs.weights)
        summary["boundaries"] = list(boundaries[region])
        summary["n_pass"] = int(mask.sum())
        results["regions"][region] = summary
        print(
            f"  {region:8s} {str(boundaries[region]):18s} "
            f"eff {summary['eff_nominal']:.4f} -> {summary['eff_corrected']:.4f}  "
            f"SF {summary['scale_factor']:.3f} +{summary['sf_unc_up']:.3f}/-{summary['sf_unc_down']:.3f}"
        )
        breakdown = "  ".join(f"{k} {v[0]:+.4f}/{v[1]:+.4f}" for k, v in summary["unc_sys"].items())
        print(f"           stat {summary['unc_stat']:.4f}  pt {summary['unc_pt_extrap']:.4f}  {breakdown}")
        if summary["sys_not_computed"]:
            print(f"           NOT computed (missing ingredients): {summary['sys_not_computed']}")

    ratio_file.Close()

    if options.output:
        os.makedirs(os.path.dirname(os.path.abspath(options.output)), exist_ok=True)
        with open(options.output, "w") as handle:
            json.dump(results, handle, indent=2)
        print(f"\nWrote {options.output}")


if __name__ == "__main__":
    main()
