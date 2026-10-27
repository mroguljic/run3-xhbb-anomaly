"""Write the H-candidate Xbb efficiency SFs as correctionlib files (corrections/xbb_sf/).

Source: BTV boosted X->bb calibration with high-pT Z->bb, 2024 data (R. Gerosa et al.,
RG_06_17_26_Zbb_Calibration.pdf, slides 9 and 16): GloParT Xbb-vs-QCD
(Xbb / (Xbb + QCD), our h_cand_xbb) in pseudo-continuous bins MP [0.95, 0.975),
HP [0.975, 0.99), VHP >= 0.99, for jet pT [400, 500) and >= 500 GeV.

Choices made here, not in the measurement:
- 2025 uses the 2024 numbers (no 2025 measurement yet).
- pT 300-400 (our H candidate pT floor is 300) takes the 400-500 SF with its
  uncertainty doubled. It holds ~1-4% of the signal.
- Xbb 0.5-0.95 (lower half of our Fail region) is not measured: SF 1, no uncertainty.
  Signal in Fail does not matter for the fit, whose Fail-region QCD bins are free parameters
  and absorb it, so this needs no nuisance. (For reference: subtracting the cumulative-WP SFs,
  slides 22-23, gives 0.87 (400-500) and 1.27 (> 500) for 0.8-0.95.)

The SF applies to genuine X->bb jets only (TIMBER_modules/GenMatching.cc IsGenBBJet);
the caller sets it to 1 for anything else.

Usage: python3 corrections/make_xbb_sf.py
"""

import json
from pathlib import Path

OUT_DIR = Path(__file__).resolve().parent / "xbb_sf"
YEARS = ("2024", "2025")

PT_EDGES = [300.0, 400.0, 500.0, 14000.0]
XBB_EDGES = [0.5, 0.95, 0.975, 0.99, 1.0]

# (nominal, +unc, -unc) per Xbb bin above 0.95: MP, HP, VHP
MEASURED = {
    "400-500": [(0.91, 0.12, 0.10), (0.88, 0.09, 0.08), (0.92, 0.08, 0.06)],
    ">500":    [(0.86, 0.14, 0.12), (1.02, 0.12, 0.10), (0.95, 0.08, 0.07)],
}
LOW_PT_UNC_SCALE = 2.0
UNMEASURED_SF = (1.0, 0.0, 0.0)


def sf_table():
    """Return {pT bin index: [(nom, up, down) per Xbb bin incl. the 0.5-0.95 bin]}."""
    low_pt = [(nom, LOW_PT_UNC_SCALE * up, LOW_PT_UNC_SCALE * down) for nom, up, down in MEASURED["400-500"]]
    return {
        0: [UNMEASURED_SF] + low_pt,
        1: [UNMEASURED_SF] + MEASURED["400-500"],
        2: [UNMEASURED_SF] + MEASURED[">500"],
    }


def node(table, systematic):
    """Binning node (pT -> Xbb) for one systematic key."""
    pt_content = []
    for pt_bin in range(len(PT_EDGES) - 1):
        values = []
        for nom, up, down in table[pt_bin]:
            values.append({"nominal": nom, "up": nom + up, "down": nom - down}[systematic])
        pt_content.append({"nodetype": "binning", "input": "h_xbb", "edges": XBB_EDGES,
                           "content": values, "flow": "clamp"})
    return {"nodetype": "binning", "input": "h_pt", "edges": PT_EDGES, "content": pt_content, "flow": "clamp"}


def write(year, out_path):
    table = sf_table()
    systematics = ["nominal", "up", "down"]
    source = "2024 measurement" if year == "2024" else "2024 measurement, reused for 2025 (none yet)"
    cset = {
        "schema_version": 2,
        "description": f"H-candidate GloParT Xbb-vs-QCD efficiency SF, {year}",
        "corrections": [{
            "name": "xbb_sf",
            "version": 1,
            "description": (
                f"BTV high-pT Z->bb calibration ({source}). Genuine X->bb jets only. "
                "Xbb >= 0.95 and pT >= 400 measured; pT 300-400 uses 400-500 with doubled "
                "uncertainty; Xbb 0.5-0.95 unmeasured, SF 1 without uncertainty."),
            "inputs": [
                {"name": "systematic", "type": "string", "description": ", ".join(systematics)},
                {"name": "h_pt", "type": "real", "description": "h_cand_pt_nom [GeV]"},
                {"name": "h_xbb", "type": "real", "description": "h_cand_xbb"},
            ],
            "output": {"name": "weight", "type": "real"},
            "data": {"nodetype": "category", "input": "systematic",
                     "content": [{"key": s, "value": node(table, s)} for s in systematics]},
        }],
    }
    with open(out_path, "w") as f:
        json.dump(cset, f, indent=1)

    try:
        import correctionlib
    except ImportError:
        print(f"  wrote {out_path} (correctionlib not available, not validated)")
        return
    check = correctionlib.CorrectionSet.from_file(str(out_path))["xbb_sf"]
    assert abs(check.evaluate("nominal", 800.0, 0.995) - 0.95) < 1e-9
    assert abs(check.evaluate("up", 450.0, 0.98) - 0.97) < 1e-9
    assert abs(check.evaluate("down", 350.0, 0.96) - 0.71) < 1e-9
    assert abs(check.evaluate("up", 800.0, 0.7) - 1.0) < 1e-9
    print(f"  wrote {out_path}")


if __name__ == "__main__":
    OUT_DIR.mkdir(exist_ok=True)
    for year in YEARS:
        write(year, OUT_DIR / f"xbb_sf_{year}.json")
