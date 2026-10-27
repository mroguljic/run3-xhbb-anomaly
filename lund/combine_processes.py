"""Combine per-process Lund SFs (apply_weights.py outputs) into one SF per Y region.

The weights are computed per MC sample (upstream normalises them over a sample's jets),
but the fit uses one merged process, e.g. TT = TTto4Q + TTtoLNu2Q. The combined SF in a
Y region is the yield-weighted mean of the per-process SFs, with yields from that
process's lumi-scaled merged templates (both H Xbb regions, i.e. the same Xbb > 0.5
population apply_weights.py selects). The uncertainties are dominated by the shared
Lund-plane ratio, so they are combined as fully correlated (yield-weighted linear sum).

Usage:
  python3 lund/combine_processes.py -y 2024 --process TT \
      --inputs lund/output/sf_TTto4Q_2024.json lund/output/sf_TTtoLNu2Q_2024.json \
      -o lund/output/sf_TT_2024.json
"""

import argparse
import json
import os
import sys

import ROOT

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import cuts

DEFAULT_TEMPLATES_DIR = "condor/output/templates/merged"
Y_REGION_LETTER = {"Signal": "S", "Control": "C"}


def region_yield(templates_dir, year, process, y_region):
    """Nominal lumi-scaled yield of `process` in a Y region, summed over the H regions."""
    path = os.path.join(templates_dir, year, f"templates_{process}.root")
    handle = ROOT.TFile.Open(path)
    if not handle or handle.IsZombie():
        raise OSError(f"Could not open {path}")
    total = 0.0
    for h_region, region in cuts.TEMPLATE_REGIONS[year]:
        if region == y_region:
            total += handle.Get(f"template_{h_region[0]}{Y_REGION_LETTER[y_region]}_nom").Integral()
    handle.Close()
    return total


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("-y", "--year", required=True)
    parser.add_argument("--process", required=True, help="Name of the combined process, e.g. TT.")
    parser.add_argument("--inputs", nargs="+", required=True,
                        help="apply_weights.py JSONs, named sf_<sample>_<year>.json.")
    parser.add_argument("--templates-dir", default=DEFAULT_TEMPLATES_DIR)
    parser.add_argument("-o", "--output", required=True)
    options = parser.parse_args()

    per_sample = {}
    for path in options.inputs:
        sample = os.path.basename(path)[len("sf_"):-len(f"_{options.year}.json")]
        with open(path) as handle:
            per_sample[sample] = json.load(handle)

    results = {"year": options.year, "process": options.process, "samples": list(per_sample),
               "ratio_is_placeholder": any(r["ratio_is_placeholder"] for r in per_sample.values()),
               "regions": {}}
    print(f"{options.process} {options.year}")
    for y_region in ("Signal", "Control"):
        yields = {s: region_yield(options.templates_dir, options.year, s, y_region) for s in per_sample}
        total = sum(yields.values())
        combined = {key: sum(yields[s] * per_sample[s]["regions"][y_region][key] for s in per_sample) / total
                    for key in ("scale_factor", "sf_unc_up", "sf_unc_down")}
        combined["yields"] = yields
        combined["per_sample"] = {s: {k: per_sample[s]["regions"][y_region][k]
                                      for k in ("scale_factor", "sf_unc_up", "sf_unc_down", "sys_not_computed")}
                                  for s in per_sample}
        results["regions"][y_region] = combined
        print(f"  {y_region:8s} SF {combined['scale_factor']:.3f} +{combined['sf_unc_up']:.3f}"
              f"/-{combined['sf_unc_down']:.3f}   yield fractions "
              + ", ".join(f"{s} {y / total:.2f}" for s, y in yields.items()))

    with open(options.output, "w") as handle:
        json.dump(results, handle, indent=2)
    print(f"Wrote {options.output}")


if __name__ == "__main__":
    main()
