"""Lund-plane Y anti-QCD scale factors for the fit (summed 2024+2025).

lund/apply_weights.py (signal) and lund/combine_processes.py (TT) write one JSON per
process and year, `lund/output/sf_<process>_<year>.json`, with a scale factor and
asymmetric uncertainty per Y region (Signal: anti-QCD > 0.9, Control: 0.6-0.9). The fit
sums the years, so the SF used here is the yield-weighted mean over the years, with the
yields taken from that year's merged templates (both H Xbb regions of the Y region).
The uncertainties come mostly from the shared Lund-plane ratio and are combined as fully
correlated between years.

The SF is an overall efficiency correction (the upstream FAQ and the Run 2 analysis found
no significant shape change in m_jj or m_jY), so it enters as the process SCALE plus an
asymmetric lnN.
"""

import json
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parent.parent
LUND_OUTPUT = REPO_ROOT / "lund" / "output"

# Pass-region name -> Y region of the Lund JSONs
Y_REGIONS = {"S": "Signal", "C": "Control"}


def _y_region_yield(year_templates_dir, process, y_letter):
    """Nominal yield of a process in a Y region (Pass + Fail), from one year's merged templates."""
    import ROOT

    path = Path(year_templates_dir) / ("templates_%s.root" % process)
    handle = ROOT.TFile.Open(str(path))
    if not handle or handle.IsZombie():
        raise OSError("Could not open %s" % path)
    total = sum(handle.Get("template_%s%s_nom" % (h, y_letter)).Integral() for h in ("P", "F"))
    handle.Close()
    return total


def lund_sf(process, pass_region, templates_dir, years):
    """Year-combined Lund SF for `process` in the Y region of `pass_region`.

    Args:
        process (str): Fit process name, e.g. "TT" or "MX2000_MY200".
        pass_region (str): "PC" or "PS"; its second letter selects the Y region.
        templates_dir (str): The summed (Run3) template directory; the per-year merged
            templates are its siblings, `<templates_dir>/../<year>`.
        years (iterable of str): Years summed in the fit.

    Returns:
        dict: scale_factor, sf_unc_up, sf_unc_down (absolute) and ratio_is_placeholder.
    """
    y_letter = pass_region[1]
    y_region = Y_REGIONS[y_letter]
    per_year_dir = Path(templates_dir).resolve().parent

    weighted = {"scale_factor": 0.0, "sf_unc_up": 0.0, "sf_unc_down": 0.0}
    total = 0.0
    placeholder = False
    for year in years:
        path = LUND_OUTPUT / ("sf_%s_%s.json" % (process, year))
        if not path.exists():
            raise FileNotFoundError(
                "No Lund SF for %s %s (%s). Run lund/apply_weights.py (signal) or "
                "lund/combine_processes.py (TT) first." % (process, year, path))
        with open(str(path)) as handle:
            result = json.load(handle)
        region = result["regions"][y_region]
        weight = _y_region_yield(per_year_dir / year, process, y_letter)
        for key in weighted:
            weighted[key] += weight * region[key]
        total += weight
        placeholder = placeholder or result.get("ratio_is_placeholder", False)

    out = {key: value / total for key, value in weighted.items()}
    out["ratio_is_placeholder"] = placeholder
    return out


def lnN_entry(sf):
    """Asymmetric lnN (relative to the SF applied as SCALE) for 2DAlphabet's SYSTEMATICS."""
    nominal = sf["scale_factor"]
    return {
        "VALDOWN": round(max(1e-3, (nominal - sf["sf_unc_down"]) / nominal), 4),
        "VALUP": round((nominal + sf["sf_unc_up"]) / nominal, 4),
    }
