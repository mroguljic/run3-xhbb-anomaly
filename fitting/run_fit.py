#!/usr/bin/env python3
"""Driver for the 2DAlphabet fits of the X->HY search, H->bb and Y->anomalous jet.

Must be run inside the 2DAlphabet environment (CMSSW + Combine + the twoD-env
virtualenv) -- see fitting/README.md.

One workspace is built per region pair and holds every signal point in
fitting/signal_points.py plus every transfer-function order in --tf-orders. The
card built by 'fit'/'limit' picks one signal and one order out of it, so neither
choice requires rebuilding the workspace.

Examples
--------
    python3 fitting/run_fit.py make  --region CR
    python3 fitting/run_fit.py fit   --region CR --signal MX2000_MY200
    python3 fitting/run_fit.py plot  --region CR --signal MX2000_MY200
    python3 fitting/run_fit.py gof   --region CR --signal MX2000_MY200
    python3 fitting/run_fit.py make  --region SR
    python3 fitting/run_fit.py limit --region SR --signal MX2000_MY200
"""

import argparse
import json
import os
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import fit_inputs  # noqa: E402
import initial_rpf  # noqa: E402
from make_config import lumi_text, resolve_config  # noqa: E402
from signal_points import SIGNALS  # noqa: E402

REPO_ROOT = Path(__file__).resolve().parent.parent
# The fit runs on the 2024+2025 sum. Each year's merged template is already an
# expected yield (xsec * L_year / sumw_year), and the two years' MC halves are
# disjoint (cuts.MC_YEAR_SPLIT), so adding them uses every simulated event exactly
# once and recovers the full MC statistics -- the Barlow-Beeston errors on the sum
# are correct. Summing into one set of regions rather than fitting the years as
# separate channels also keeps the fit to two regions, which is more stable.
DEFAULT_TEMPLATE_DIR = REPO_ROOT / "condor" / "output" / "templates" / "merged" / "Run3"
WORKDIR = REPO_ROOT / "fitting" / "output"

# (fail region, pass region) per fit area. The transfer function maps the first
# onto the second; both share the same anti-QCD tag category.
REGION_PAIRS = {
    "SR": ("FS", "PS"),
    "CR": ("FC", "PC"),
}

# 2024+2025 integrated luminosity (filelists/xsecs.py int_lumi, pb^-1 -> fb^-1),
# passed to StdPlots because 2DAlphabet's built-in lumi labels are Run-2 only.
LUMI_TEXT = lumi_text()

R_MIN, R_MAX = -1.0, 20.0


def _poly_form(order):
    """Build a total-degree 2D polynomial: every term x^a * y^b with a + b <= order.

    This is the parametrisation used by the Run-2 version of this analysis
    (AnomalousSearchFits/CR_run2.py), and it is what makes an F-test scan
    one-dimensional: a single integer order, with (n+1)(n+2)/2 parameters
    (1, 3, 6, 10, ... for n = 0, 1, 2, 3), instead of a two-index grid.

    The leading coefficient carries the overall pass/fail normalisation and the rest
    are relative corrections to it, hence the '@0*(1 + ...)' shape -- better
    conditioned than one flat sum, since the corrections start at zero.

    2DAlphabet maps bin centers onto [0,1] before evaluating, so coefficients are
    O(1). Powers are written as repeated multiplication ('x*x') rather than 'x**2'
    because ParametricFunction._replaceXY does a plain string substitution on the
    '*x' / '*y' tokens.
    """
    if order == 0:
        return "@0"
    terms = []
    index = 1
    for degree in range(1, order + 1):
        for x_power in range(degree, -1, -1):
            y_power = degree - x_power
            terms.append("@%d%s%s" % (index, "*x" * x_power, "*y" * y_power))
            index += 1
    return "@0*(1+" + "+".join(terms) + ")"


def n_rpf_params(order):
    """Number of coefficients in a total-degree polynomial of this order."""
    return (order + 1) * (order + 2) // 2


def tf_option(order):
    """Return the {'form', 'constraints'} dict for a TF order.

    Constraints follow the Run-2 analysis: every coefficient free in [-50, 50], the
    leading one starting at the rough pass/fail ratio and the corrections at zero.
    """
    form = _poly_form(order)
    constraints = {
        i: {"MIN": -50, "MAX": 50, "NOM": 0.005 if i == 0 else 0.0}
        for i in range(n_rpf_params(order))
    }
    return {"form": form, "constraints": constraints}


def _subtag(signal, order):
    """Run directory for one (signal, TF order).

    Combine writes fixed filenames (fitDiagnosticsTest.root,
    higgsCombine_gof_*.root), so every order needs its own directory or a scan
    overwrites the previous order's results.
    """
    return "%s_tf%s" % (signal, order)


def _select(row, args):
    """Ledger.select() predicate: keep one signal and one TF order.

    Everything that is neither a SIGNAL nor one of the per-order 'Background_<order>'
    objects is kept as-is (that includes the fail-region 'Background' distribution,
    whose name has no trailing underscore).
    """
    signal, order = args
    if row.process_type == "SIGNAL":
        return signal in row.process
    if "Background_" in row.process:
        return row.process == "Background_%s" % order
    return True


def _tt_pass_fraction(templates_dir, fail_region, pass_region, binning):
    """TT Pass / (Pass + Fail) in the fit range, from the summed nominal templates.

    The Lund SF (TT SCALE) is the same in both regions of a fit, so it cancels here.
    """
    import ROOT

    handle = ROOT.TFile.Open(str(Path(templates_dir) / "templates_TT.root"))
    yields = {}
    for region in (fail_region, pass_region):
        hist = handle.Get("template_%s_nom" % region)
        xaxis, yaxis = hist.GetXaxis(), hist.GetYaxis()
        yields[region] = hist.Integral(
            xaxis.FindBin(binning.xbinList[0] + 1e-3), xaxis.FindBin(binning.xbinList[-1] - 1e-3),
            yaxis.FindBin(binning.ybinList[0] + 1e-3), yaxis.FindBin(binning.ybinList[-1] - 1e-3))
    handle.Close()
    return yields[pass_region] / (yields[pass_region] + yields[fail_region])


def add_tt_mistag_rateparams(card_path, fail_region, pass_region, tt_pass_fraction):
    """Let the TT Xbb mistag float in the fit, keeping the total TT yield fixed (as in Run 2).

    The Pass-region TT yield gets a free multiplier in [0, 10]; the Fail region compensates,
    (1 - eps*m)/(1 - eps) with eps the pre-fit TT pass fraction, so Pass + Fail is unchanged.
    The TT normalisation itself is constrained by TTxsec and LundTT. Run 2 used [0, 3], but
    the CR fit sits at ~3 and a parameter on its bound upsets the minimiser.
    """
    lines = [
        "TTXbbMistag rateParam %s_Region* TT 1.0 [0.0,10.0]\n" % pass_region,
        "TTXbbMistagFail rateParam %s_Region* TT (1-%.6g*@0)/(1-%.6g) TTXbbMistag\n"
        % (fail_region, tt_pass_fraction, tt_pass_fraction),
    ]
    with open(card_path) as card:
        content = card.read()
    if "TTXbbMistag rateParam" in content:
        return
    with open(card_path, "a") as card:
        if not content.endswith("\n"):
            card.write("\n")
        card.writelines(lines)


def _make_card(twoD, args, subset, subtag):
    """MakeCard plus the TT mistag rateParams."""
    twoD.MakeCard(subset, subtag)
    with open("%s/tt_mistag.json" % args.area) as handle:
        info = json.load(handle)
    add_tt_mistag_rateparams("%s/%s/card.txt" % (args.area, subtag),
                             info["fail_region"], info["pass_region"], info["tt_pass_fraction"])


def _load_twoD(region):
    """Load an existing project area."""
    from TwoDAlphabet.twoDalphabet import TwoDAlphabet

    return TwoDAlphabet(region, "%s/runConfig.json" % region, loadPrevious=True)


def cmd_make(args):
    """Build the RooWorkspace: read templates, rebin, and book the TFs.

    2DAlphabet reads fit-binned copies of the merged templates in <area>/inputs, with
    negative MC bins zeroed at the fit binning (fit_inputs.py, log in clamp_log.json).
    """
    from TwoDAlphabet.alphawrap import BinnedDistribution, ParametricFunction
    from TwoDAlphabet.twoDalphabet import TwoDAlphabet

    missing = [s for s in SIGNALS
               if not (Path(args.templates_dir) / ("templates_%s.root" % s)).exists()]
    if missing:
        raise SystemExit("No template file in %s for: %s"
                         % (args.templates_dir, ", ".join(missing)))

    fail_region, pass_region = REGION_PAIRS[args.region]
    print("Building %s in area %s: %s -> %s, %d signals"
          % (args.region, args.area, fail_region, pass_region, len(SIGNALS)))

    options = {} if args.mcstats is None else {"mcstats": args.mcstats}
    if args.mcstats_threshold is not None:
        options["mcstats_threshold"] = args.mcstats_threshold
    config_path = resolve_config(
        args.templates_dir, fail_region, pass_region, SIGNALS,
        Path("configs") / ("%s.json" % args.area), options=options,
        inputs_dir=Path(args.area) / "inputs",
    )
    fit_inputs.prepare(config_path, args.templates_dir)
    twoD = TwoDAlphabet(args.area, config_path, loadPrevious=False)

    # data - (non-QCD MC backgrounds), per region: what the TF actually models.
    qcd_hists = twoD.InitQCDHists()
    binning, _ = twoD.GetBinningFor(fail_region)

    tt_pass_fraction = _tt_pass_fraction(args.templates_dir, fail_region, pass_region, binning)
    with open("%s/tt_mistag.json" % args.area, "w") as handle:
        json.dump({"fail_region": fail_region, "pass_region": pass_region,
                   "tt_pass_fraction": tt_pass_fraction}, handle, indent=2)
    print("  TT pass fraction (Xbb mistag rateParam): %.5f" % tt_pass_fraction)

    qcd_fail = BinnedDistribution(
        "Background_" + fail_region, qcd_hists[fail_region], binning, constant=False)
    twoD.AddAlphaObj("Background", fail_region, qcd_fail)

    # Binned initial RPF in m_jY from the anti-QCD sideband; the polynomial is a smooth
    # correction on top of it. See initial_rpf.py for why.
    measurement = initial_rpf.measure(args.templates_dir, binning.ybinList)
    plot_path = initial_rpf.plot(measurement, args.area, LUMI_TEXT)
    print("  initial RPF: %s (plot: %s)"
          % (" ".join("%.3f+-%.3f" % v for v in zip(measurement["shape"], measurement["shape_err"])),
             plot_path))
    # Its m_jj projection is not used, only plotted: the evidence that S depends on m_jY alone.
    initial_rpf.plot_mjj(
        initial_rpf.measure_mjj(args.templates_dir, (binning.ybinList[0], binning.ybinList[-1])),
        args.area, LUMI_TEXT)
    s_dist = initial_rpf.make_object("InitialRPF", binning, measurement)
    qcd_fail_s = qcd_fail.Multiply("Background_S_%s" % fail_region, s_dist)

    for order in args.tf_orders:
        option = tf_option(order)
        rpf = ParametricFunction(
            "Background_rpf_%s_%s" % (order, fail_region),
            binning, option["form"], constraints=option["constraints"],
        )
        qcd_pass = qcd_fail_s.Multiply("Background_pass_%s_%s" % (order, pass_region), rpf)
        twoD.AddAlphaObj("Background_%s" % order, pass_region, qcd_pass, title="Background")
        print("  booked TF order %s (%d params): %s"
              % (order, n_rpf_params(order), option["form"]))

    twoD.Save()


def cmd_fit(args):
    """Run the maximum-likelihood fit for the selected signal and TF order."""
    if args.region == "SR":
        raise SystemExit("The SR is blinded -- fit the CR, and use 'limit' for the SR.")
    twoD = _load_twoD(args.area)
    subtag = _subtag(args.signal, args.tf_order)
    subset = twoD.ledger.select(_select, args.signal, args.tf_order)
    _make_card(twoD, args, subset, subtag)
    twoD.MLfit(subtag, rMin=R_MIN, rMax=R_MAX, verbosity=args.verbosity)


def cmd_plot(args):
    """Produce the standard pre/post-fit plot set for an existing fit."""
    if args.region == "SR":
        raise SystemExit("The SR is blinded -- there is no SR fit to plot.")
    twoD = _load_twoD(args.area)
    subtag = _subtag(args.signal, args.tf_order)
    subset = twoD.ledger.select(_select, args.signal, args.tf_order)
    twoD.StdPlots(subtag, subset, lumiText=LUMI_TEXT)

    if args.projections:
        from postfit_plots import make_plots

        make_plots(Path(args.area) / subtag, fittag="b",
                   modes=tuple(args.projections), lumi_text=LUMI_TEXT)

    # Measured residual ratio vs the fitted TF (rratio_check.py). Order 0 only for now.
    if args.rratio:
        if args.tf_order != 0:
            print("R_ratio plots support TF order 0 only; skipped for order %d" % args.tf_order)
        else:
            from rratio_check import make_plots as make_rratio_plots

            make_rratio_plots(Path(args.area) / subtag, lumi_text=LUMI_TEXT)


def _cr_tf_params(args):
    """Post-fit TF parameters from the CR area, renamed for the SR.

    A blinded SR limit builds its Asimov dataset from the pre-fit model, and the
    pre-fit TF parameters are meaningless, so they are seeded from the CR fit.
    """
    if not os.path.exists("CR/runConfig.json"):
        raise SystemExit(
            "No CR area. Run 'make' and 'fit' with --region CR first, or pass "
            "--no-seed-from-cr to use pre-fit TF parameters.")
    params = _load_twoD("CR").GetParamsOnMatch(
        "rpf.*_%s" % args.tf_order, _subtag(args.signal, args.tf_order), "b")
    fail_cr, pass_cr = REGION_PAIRS["CR"]
    fail_sr, pass_sr = REGION_PAIRS["SR"]
    return {
        name.replace(fail_cr, fail_sr).replace(pass_cr, pass_sr): values["val"]
        for name, values in params.items()
    }


def cmd_limit(args):
    """Compute the upper limit -- expected only (Asimov) in the blinded SR."""
    set_params = {}
    if args.region == "SR" and args.seed_from_cr:
        set_params = _cr_tf_params(args)
        print("Seeding %d TF parameters from the CR fit" % len(set_params))

    twoD = _load_twoD(args.area)
    subtag = _subtag(args.signal, args.tf_order)
    subset = twoD.ledger.select(_select, args.signal, args.tf_order)
    _make_card(twoD, args, subset, subtag)
    twoD.Limit(
        subtag=subtag,
        blindData=(args.region == "SR"),
        verbosity=args.verbosity,
        setParams=set_params,
        condor=False,
    )


def _gof_pvalue(area, seed=123456):
    """Empirical GoF p-value: the fraction of toys whose test statistic reaches the data.

    2DAlphabet's own plot_gof fits a Gaussian to the toys and integrates it, after cutting
    the toy distribution at twice the observed value -- which is exactly the region that
    matters when the data sits in the tail. Counting toys needs no fit and no such cut.
    """
    import glob
    import math

    import ROOT

    data_file = ROOT.TFile.Open("%s/higgsCombine_gof_data.GoodnessOfFit.mH120.root" % area)
    tree = data_file.Get("limit")
    tree.GetEntry(0)
    data_ts = tree.limit

    toys = []
    for path in glob.glob("%s/higgsCombine_gof_toys.GoodnessOfFit.mH120.*.root" % area):
        toy_file = ROOT.TFile.Open(path)
        toy_tree = toy_file.Get("limit")
        for i in range(toy_tree.GetEntries()):
            toy_tree.GetEntry(i)
            if toy_tree.limit > 0:
                toys.append(toy_tree.limit)
        toy_file.Close()
    if not toys:
        raise SystemExit("No toys found in %s" % area)

    toys.sort()
    n = len(toys)
    n_above = sum(1 for value in toys if value >= data_ts)
    p_value = n_above / float(n)
    error = math.sqrt(max(p_value * (1 - p_value), 1.0 / n) / n)
    print("\nSaturated goodness of fit")
    print("  data test statistic : %.2f" % data_ts)
    print("  toys                : %d (median %.2f, 16%%-84%% %.2f-%.2f)"
          % (n, toys[n // 2], toys[int(0.16 * n)], toys[int(0.84 * n)]))
    print("  toys >= data        : %d" % n_above)
    if n_above:
        print("  p-value             : %.4f +/- %.4f  (%.2f sigma)"
              % (p_value, error, ROOT.Math.normal_quantile_c(p_value, 1)))
    else:
        print("  p-value             : < %.4f (no toy reached the data)" % (3.0 / n))
    return p_value


def cmd_gof(args):
    """Goodness-of-fit test, to judge whether the chosen TF order is adequate."""
    twoD = _load_twoD(args.area)
    subtag = _subtag(args.signal, args.tf_order)
    if not os.path.exists("%s/%s/card.txt" % (args.area, subtag)):
        _make_card(twoD, args, twoD.ledger.select(_select, args.signal, args.tf_order), subtag)
    # freezeSignal is interpolated straight into '--fixedSignalStrength %s', so it must be
    # the value r is frozen at, not a bool -- True would hand Combine the string "True".
    # It also has to be a *string*: 2DAlphabet drops the flag entirely for a falsy value,
    # so the int 0 would leave r floating.
    twoD.GoodnessOfFit(subtag, ntoys=args.ntoys, freezeSignal="0", condor=False)

    from TwoDAlphabet.plot import plot_gof

    plot_gof(args.area, subtag, condor=False)
    _gof_pvalue("%s/%s" % (args.area, subtag))


def _saturated_ts(twoD, args, order):
    """Saturated test statistic of the data for one TF order, and its parameter count.

    Only the *data* fit is needed for an F-test -- the p-value comes from the analytic
    F distribution, not from toys -- so this is seconds per order, unlike `gof`.
    """
    from TwoDAlphabet.helpers import execute_cmd
    import ROOT

    subtag = _subtag(args.signal, order)
    subset = twoD.ledger.select(_select, args.signal, order)
    _make_card(twoD, args, subset, subtag)

    area = "%s/%s" % (args.area, subtag)
    gof_file = "%s/higgsCombine_gof_data.GoodnessOfFit.mH120.root" % area
    if not os.path.exists(gof_file):
        cwd = os.getcwd()
        os.chdir(area)
        try:
            # r frozen at 0: the F-test compares background models, and the comparison
            # is only meaningful if both orders are evaluated the same way.
            execute_cmd("combine -M GoodnessOfFit -d card.txt --algo=saturated "
                        "--fixedSignalStrength 0 -n _gof_data -v 0")
        finally:
            os.chdir(cwd)

    result_file = ROOT.TFile.Open(gof_file)
    tree = result_file.Get("limit")
    tree.GetEntry(0)
    return tree.limit, n_rpf_params(order)


def cmd_ftest(args):
    """Scan TF orders: saturated statistic per order, F-test between consecutive ones.

    F = [(q1 - q2)/(p2 - p1)] / [q2/(n - p2)], compared against an F distribution with
    (p2 - p1, n - p2) degrees of freedom, following the Run-2 analysis
    (AnomalousSearchFits/CR_run2.py). n is the number of bins in one region.
    """
    import ROOT

    twoD = _load_twoD(args.area)
    binning = twoD.binnings["default"]
    n_bins = (len(binning.xbinList) - 1) * (len(binning.ybinList) - 1)

    orders = sorted(args.tf_orders)
    results = []
    for order in orders:
        ts, n_params = _saturated_ts(twoD, args, order)
        results.append((order, ts, n_params))
        print("  TF order %s: %d params, saturated test statistic %.2f" % (order, n_params, ts))

    print("\nF-test, %d bins per region" % n_bins)
    print("  %-14s %10s %10s %10s %10s" % ("comparison", "F", "dof", "p-value", "prefer"))
    for (o1, q1, p1), (o2, q2, p2) in zip(results, results[1:]):
        if p2 <= p1:
            continue
        if q1 - q2 <= 0:
            print("  %-14s %10s %10s %10s %10s"
                  % ("%s -> %s" % (o1, o2), "n/a", "", "", "lower (no improvement)"))
            continue
        f_stat = ((q1 - q2) / (p2 - p1)) / (q2 / (n_bins - p2))
        # P(F > F_obs): the probability the improvement is a fluctuation.
        p_value = 1.0 - ROOT.Math.fdistribution_cdf(f_stat, p2 - p1, n_bins - p2)
        print("  %-14s %10.2f %10s %10.4f %10s"
              % ("%s -> %s" % (o1, o2), f_stat, "%d, %d" % (p2 - p1, n_bins - p2), p_value,
                 "higher" if p_value < 0.05 else "lower"))
    print("\n  'higher' means the extra parameters improve the fit beyond chance at 5%.")


COMMANDS = {
    "make": cmd_make,
    "ftest": cmd_ftest,
    "fit": cmd_fit,
    "plot": cmd_plot,
    "limit": cmd_limit,
    "gof": cmd_gof,
}


def parse_args(argv=None):
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("command", choices=sorted(COMMANDS))
    parser.add_argument("--region", default="CR", choices=sorted(REGION_PAIRS),
                        help="CR = FC->PC (unblinded), SR = FS->PS (default: %(default)s)")
    parser.add_argument("--signal", default="MX2000_MY200", choices=SIGNALS, metavar="MX..._MY...",
                        help="Signal point to put in the card (default: %(default)s)")
    parser.add_argument("--tf-order", type=int, default=1,
                        help="TF order used when building the card: a total-degree "
                             "polynomial with (n+1)(n+2)/2 parameters (default: %(default)s)")
    parser.add_argument("--tf-orders", nargs="+", type=int, default=[0, 1, 2, 3],
                        help="TF orders booked into the workspace by 'make', and scanned "
                             "by 'ftest' (default: %(default)s)")
    parser.add_argument("--area", default=None,
                        help="Working-area directory under fitting/output (default: the "
                             "region name). Use a distinct area to keep a variation, e.g. "
                             "mcstats on versus off, side by side.")
    parser.add_argument("--mcstats", dest="mcstats", action="store_true", default=None,
                        help="Override OPTIONS.mcstats to true when building the workspace")
    parser.add_argument("--no-mcstats", dest="mcstats", action="store_false",
                        help="Override OPTIONS.mcstats to false when building the workspace")
    parser.add_argument("--mcstats-threshold", type=int, default=None,
                        help="Override OPTIONS.mcstats_threshold: effective-event count below "
                             "which a bin gets per-process MC-stat nuisances instead of one "
                             "shared Barlow-Beeston-lite nuisance. 0 forces BB-lite everywhere.")
    parser.add_argument("--templates-dir", default=str(DEFAULT_TEMPLATE_DIR),
                        help="Directory of merged template files (default: %(default)s)")
    parser.add_argument("--ntoys", type=int, default=500, help="Toys for the goodness-of-fit test")
    parser.add_argument("--verbosity", type=int, default=0)
    parser.add_argument("--no-seed-from-cr", dest="seed_from_cr", action="store_false",
                        help="Do not take SR transfer-function starting values from the CR fit")
    parser.add_argument("--projections", nargs="*", default=["inclusive", "perbin"],
                        choices=["inclusive", "perbin"],
                        help="postfit_plots.py projections that 'plot' adds on top of StdPlots; "
                             "pass with no values to skip them (default: %(default)s)")
    parser.add_argument("--no-rratio", dest="rratio", action="store_false",
                        help="Skip the measured-vs-fitted R_ratio plots that 'plot' makes for "
                             "TF order 0 (rratio_check.py)")
    return parser.parse_args(argv)


def main(argv=None):
    args = parse_args(argv)
    if args.tf_order not in args.tf_orders:
        raise SystemExit("--tf-order %s is not among the booked --tf-orders %s"
                         % (args.tf_order, args.tf_orders))

    if args.area is None:
        args.area = args.region
    args.templates_dir = str(Path(args.templates_dir).resolve())
    # 2DAlphabet writes its project areas into the current working directory.
    WORKDIR.mkdir(parents=True, exist_ok=True)
    os.chdir(str(WORKDIR))

    COMMANDS[args.command](args)
    return 0


if __name__ == "__main__":
    sys.exit(main())
