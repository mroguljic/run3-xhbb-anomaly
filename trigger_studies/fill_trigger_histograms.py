"""Fill trigger-efficiency histograms straight from the stage-1 skims.

The trigeff_* histograms that selection_and_templating.py writes into every template
file are parameterised in m_jj (dijet leg) and h_cand_xbb (PNet leg) only. The dijet
path, HLT_AK8DiPFJet250_250_SoftDropMass40, also requires an online soft-drop mass
above 40 GeV on *both* jets, while offline the Y candidate only needs m_SD >= 40. Its
efficiency therefore depends on m_jY, which those histograms cannot see (it shows up
as a flat ~87% plateau in m_jj for QCD, against ~99% for a M_Y = 400 signal).

This script books pass/total histograms in (m_jj, m_jY, h_cand_xbb, Y pT) instead, at
exactly the kinematic node the templates use: it imports the column definitions and
cut functions from selection_and_templating.py rather than re-implementing them.

For every sample it books, per trigger requirement (none, dijet, pnetbb, OR):
  - "noref": no reference trigger (MC only; MC is not hardware-triggered)
  - "ref":   HLT_Mu50 required (cuts.REFERENCE_TRIGGER; the data denominator)
MC is booked both ways so that the effect of the reference trigger on the MC
efficiency can be measured instead of assumed.

MC is weighted by genWeight * pileup * xsec * lumi / sum(genWeight), so different
HT bins / processes can be added directly.

Usage (from the repo root, inside the analysis container):
  anomaly_exec trigger_studies/fill_trigger_histograms.py --year 2024 --dataset Muon0_2024C_v1
  anomaly_exec trigger_studies/fill_trigger_histograms.py --year 2024 --dataset TTto4Q --max-files 2
Output: trigger_studies/hists/<year>/trig_<dataset>.root
"""
import argparse
import os
import subprocess
import sys
import time

REPO_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, REPO_ROOT)

import ROOT  # noqa: E402

ROOT.gROOT.SetBatch(True)

from TIMBER import Analyzer  # noqa: E402
from TIMBER.Analyzer import Correction  # noqa: E402
import correctionlib._core as core  # noqa: E402

import cuts  # noqa: E402
from condor.config import EOS_ROOT, get_skims_dir  # noqa: E402
from corrections import corrections_paths  # noqa: E402
from filelists.xsecs import get_int_lumi, get_xsec  # noqa: E402
from selection_and_templating import (  # noqa: E402
    apply_h_mass_cut,
    apply_h_pt_cut,
    apply_mjj_cut,
    apply_y_mass_cut,
    apply_y_pt_cut,
    define_common_columns,
)

# Axes of the booked THnD: (m_jj, m_jY, h_cand_xbb, y_cand_pt). The m_jj and m_jY edges
# contain every edge of the fit binning (fitting/config_base.json), so an SF can be
# evaluated in fit bins exactly.
M_JJ_EDGES = [900, 1000, 1100, 1200, 1300, 1400, 1500, 1600, 1800, 2000, 2200, 2500, 3000, 4000]
M_JY_EDGES = list(range(40, 200, 10)) + [200, 225, 250, 275, 300, 400, 500, 600]
XBB_EDGES = [0.0, 0.1, 0.2, 0.3, 0.4, 0.5, 0.6, 0.7, 0.8, 0.9, 0.95, 0.97, 0.99, 0.995, 1.0]
Y_PT_EDGES = [300, 350, 400, 500, 700, 1000, 5000]
AXES = [
    ("m_jj_nom", "m_{jj} [GeV]", M_JJ_EDGES),
    ("y_cand_msd_nom", "m_{jY} [GeV]", M_JY_EDGES),
    ("h_cand_xbb", "H candidate Xbb", XBB_EDGES),
    ("y_cand_pt_nom", "Y candidate p_{T} [GeV]", Y_PT_EDGES),
]

# Trigger requirement -> expression. trig_dijet_pass / trig_pnetbb_pass are defined below.
REQUIREMENTS = {
    "total": None,
    "dijet": "trig_dijet_pass",
    "pnetbb": "trig_pnetbb_pass",
    "or": "trigger_pass",
}


def list_skim_files(year, dataset):
    """xrootd URLs of every skim file of one dataset."""
    store_dir = f"{get_skims_dir(year)}/{dataset}"
    host = EOS_ROOT.replace("root://", "").rstrip("/")
    result = subprocess.run(
        ["xrdfs", host, "ls", store_dir], capture_output=True, text=True, check=True)
    names = sorted(os.path.basename(n) for n in result.stdout.split() if n.endswith(".root"))
    if not names:
        raise RuntimeError(f"no skim files in {store_dir}")
    return [f"{EOS_ROOT}/{store_dir}/{n}" for n in names]


def sum_gen_weights(files):
    """Sum of genWeight before any cut: bin 1 of h_cutflow_weighted, summed over files."""
    total = 0.0
    for path in files:
        f = ROOT.TFile.Open(path)
        h = f.Get("h_cutflow_weighted")
        if not h:
            raise KeyError(f"h_cutflow_weighted missing in {path}")
        total += h.GetBinContent(1)
        f.Close()
    return total


def book(analyzer, name, weight):
    nbins = ROOT.std.vector("int")([len(edges) - 1 for _, _, edges in AXES])
    xbins = ROOT.std.vector("vector<double>")(
        [ROOT.std.vector("double")([float(e) for e in edges]) for _, _, edges in AXES])
    title = ";" + ";".join(label for _, label, _ in AXES)
    model = ROOT.RDF.THnDModel(name, title, len(AXES), nbins, xbins)
    columns = ROOT.std.vector("string")([col for col, _, _ in AXES] + [weight])
    return analyzer.DataFrame.HistoND(model, columns)


def main():
    parser = argparse.ArgumentParser(description=__doc__,
                                     formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--year", required=True, choices=sorted(cuts.triggers))
    parser.add_argument("--dataset", required=True,
                        help="Skim dataset directory name, e.g. Muon0_2024C_v1, TTto4Q, MX2000_MY200")
    parser.add_argument("--max-files", type=int, default=None, help="For quick tests")
    parser.add_argument("--out-dir", default=os.path.join(REPO_ROOT, "trigger_studies", "hists"))
    parser.add_argument("--threads", type=int, default=4)
    args = parser.parse_args()

    start = time.time()
    os.chdir(REPO_ROOT)  # TIMBER Correction paths below are relative to the repo root
    if args.threads > 1:
        ROOT.EnableImplicitMT(args.threads)

    files = list_skim_files(args.year, args.dataset)
    if args.max_files:
        files = files[:args.max_files]
    print(f"{args.dataset} ({args.year}): {len(files)} files")

    data_flag = args.dataset.startswith(("Muon", "JetMET"))
    filelist = os.path.join(args.out_dir, args.year, f"files_{args.dataset}.txt")
    os.makedirs(os.path.dirname(filelist), exist_ok=True)
    with open(filelist, "w") as f:
        f.write("\n".join(files) + "\n")

    analyzer = Analyzer.analyzer(filelist)
    define_common_columns(analyzer, data_flag, args.year)

    dijet_trigger, pnetbb_trigger = cuts.triggers[args.year]
    analyzer.Define("trig_dijet_pass", analyzer.GetTriggerString([dijet_trigger]))
    analyzer.Define("trig_pnetbb_pass", analyzer.GetTriggerString([pnetbb_trigger]))
    analyzer.Define("trig_reference_pass", analyzer.GetTriggerString([cuts.REFERENCE_TRIGGER[args.year]]))

    if data_flag:
        analyzer.Define("trig_weight", "1.0")
        norm = 1.0
    else:
        # Same pileup treatment as selection_and_templating.fill_templates_and_diagnostics
        pileup_file = corrections_paths.get_correction_path(args.year, "Pileup")
        collisions = list(core.CorrectionSet.from_file(pileup_file))
        assert len(collisions) == 1
        pu = Correction("PileUp_Corr", "TIMBER/Framework/src/PileUp_correctionlib_weight.cc",
                        [pileup_file, collisions[0], analyzer.isData], corrtype="weight")
        analyzer.AddCorrection(pu, {"Pileup_nTrueInt": "Pileup_nTrueInt"})
        sumw = sum_gen_weights(files)
        norm = get_xsec(args.dataset) * get_int_lumi(args.year) / sumw
        print(f"  sum(genWeight) = {sumw:.6g}, xsec*lumi/sumw = {norm:.6g}")
        analyzer.Define("trig_weight", f"event_weight * PileUp_Corr__nom * {norm!r}")

    # The nominal kinematic node of the templates (see fill_templates_and_diagnostics)
    apply_h_mass_cut(analyzer, args.year, "nom", "trig")
    apply_y_mass_cut(analyzer, args.year, "nom", "trig")
    apply_mjj_cut(analyzer, args.year, "nom", "trig")
    apply_h_pt_cut(analyzer, args.year, "nom", "trig")
    apply_y_pt_cut(analyzer, args.year, "nom", "trig")
    kinematic_node = analyzer.GetActiveNode()

    references = ["ref"] if data_flag else ["noref", "ref"]
    histograms = []
    for reference in references:
        for requirement, expression in REQUIREMENTS.items():
            analyzer.SetActiveNode(kinematic_node)
            if reference == "ref":
                analyzer.Cut(f"ref_{requirement}", "trig_reference_pass")
            if expression:
                analyzer.Cut(f"{reference}_{requirement}_pass", expression)
            histograms.append(book(analyzer, f"{reference}_{requirement}", "trig_weight"))

    out_path = os.path.join(args.out_dir, args.year, f"trig_{args.dataset}.root")
    out = ROOT.TFile(out_path, "RECREATE")
    for h in histograms:
        h.GetValue().Write()
    info = ROOT.TNamed("info", f"dataset={args.dataset} year={args.year} files={len(files)} "
                               f"data={data_flag} norm={norm!r}")
    info.Write()
    out.Close()
    os.remove(filelist)
    print(f"Wrote {out_path} in {(time.time() - start) / 60:.1f} min")


if __name__ == "__main__":
    main()
