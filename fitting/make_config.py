"""Write a concrete 2DAlphabet config from fitting/config_base.json.

config_base.json holds everything that does not change between fits (data and
background processes, systematics, binning). What does change -- the template
directory, the fail/pass region pair and the signal processes -- is filled in
here.

2DAlphabet reads its templates from `inputs_dir` (fit-binned, non-negative copies written
by fit_inputs.py); everything else here (Lund SF yields) reads the merged `templates_dir`.

This is done in our own code rather than with 2DAlphabet's `findreplace`
argument: that routes through TwoDAlphabet.config.config_loop_replace, which
reassigns dictionary keys while iterating the same dictionary, and so raises
"RuntimeError: dictionary keys changed during iteration" as soon as a token is
used as a key -- which region and process names are.
"""

import json
import sys
from pathlib import Path

from lund_sfs import lnN_entry, lund_sf
from signal_points import signal_title

CONFIG_BASE = Path(__file__).resolve().parent / "config_base.json"
REPO_ROOT = CONFIG_BASE.parent.parent

# The years whose merged templates are summed into the fit input
# (condor/output/templates/merged/Run3). Keep in step with run_fit.DEFAULT_TEMPLATE_DIR.
FIT_YEARS = ("2024", "2025")

# TT systematics that do not apply to the signals
TT_ONLY_SYSTEMATICS = ("TTxsec", "LundTT")

# Background processes taken from MC (the rest is the data-driven TF estimate). "Higgs" is
# the sum of the SM H->bb samples (merge_templates.py group rule Higgs=*Hto2B*).
MC_BACKGROUNDS = ("TT", "Higgs")


def _report_lund(process, sf):
    print("  Lund SF %-14s %.3f +%.3f/-%.3f%s"
          % (process, sf["scale_factor"], sf["sf_unc_up"], sf["sf_unc_down"],
             "  (placeholder 2018 ratio)" if sf["ratio_is_placeholder"] else ""))


def lumi_text():
    """CMS luminosity label for the summed years, e.g. '221 $fb^{-1}$ (13.6 TeV)'.

    Read from filelists/xsecs.py so the label cannot drift away from the
    luminosity the templates were actually scaled with.
    """
    if str(REPO_ROOT) not in sys.path:
        sys.path.insert(0, str(REPO_ROOT))
    from filelists.xsecs import get_int_lumi

    total_fb = sum(get_int_lumi(year) for year in FIT_YEARS) / 1000.0
    return r"%.0f $fb^{-1}$ (13.6 TeV)" % total_fb


def resolve_config(templates_dir, fail_region, pass_region, signals, out_path, options=None,
                   inputs_dir=None):
    """Write the config for one fit and return the path it was written to.

    `options` overrides entries of the OPTIONS block, so a variation (say mcstats on
    versus off) can be built into its own working area without editing the base config.
    `inputs_dir` is where 2DAlphabet reads the templates (GLOBAL.path); by default the
    merged `templates_dir` itself.
    """
    with open(str(CONFIG_BASE)) as base_file:
        config = json.load(base_file)

    if options:
        config["OPTIONS"].update(options)

    # The fail region's per-bin yields are free parameters, so an MC-stat nuisance on
    # top of them is degenerate and the minimiser fails. Needs the mcstats_exclude_regions
    # option added to 2DAlphabet (jhu-tools/2DAlphabet master + local patch).
    config["OPTIONS"]["mcstats_exclude_regions"] = [fail_region]

    config["GLOBAL"]["path"] = str(Path(inputs_dir or templates_dir).resolve())

    # Lund-plane Y anti-QCD SF (lund_sfs.py): applied as SCALE, its uncertainty as an
    # asymmetric lnN. The Y region is that of the fit, so the CR fit uses the Control SF
    # and the SR fit the Signal SF. TT additionally gets the Pass/Fail Xbb-mistag
    # rateParams in run_fit.py (add_tt_mistag_rateparams), as in Run 2.
    tt_lund = lund_sf("TT", pass_region, templates_dir, FIT_YEARS)
    config["PROCESSES"]["TT"]["SCALE"] = tt_lund["scale_factor"]
    config["PROCESSES"]["TT"]["SYSTEMATICS"].append("LundTT")
    config["SYSTEMATICS"]["LundTT"] = lnN_entry(tt_lund)
    _report_lund("TT", tt_lund)

    # Signals carry the MC experimental/theory systematics, plus the H Xbb SF (shape).
    systematics = [s for s in config["PROCESSES"]["TT"]["SYSTEMATICS"] if s not in TT_ONLY_SYSTEMATICS]
    systematics.append("XbbSF")
    for signal in signals:
        signal_lund = lund_sf(signal, pass_region, templates_dir, FIT_YEARS)
        lund_name = "Lund_%s" % signal  # per signal: 2DAlphabet lnN values are per systematic, not per process
        config["SYSTEMATICS"][lund_name] = lnN_entry(signal_lund)
        _report_lund(signal, signal_lund)
        config["PROCESSES"][signal] = {
            "SYSTEMATICS": systematics + [lund_name],
            "SCALE": signal_lund["scale_factor"],
            "COLOR": "violet",
            "TYPE": "SIGNAL",
            "ALIAS": signal,
            "TITLE": signal_title(signal),
            "LOC": "path/FILE:HIST",
        }

    # TT and SM H->bb are taken from MC. Z/W+jets are non-resonant in (m_jj, m_jY) -- the Z
    # peak sits in the integrated H mass -- so they are left in the data-driven background and
    # absorbed by the TF, instead of injecting their sparse MC templates (Z alone is ~20%
    # of PC, mostly from few-event bins). Their PROCESSES entries are kept for switching back.
    # H->bb has a genuine bb H candidate, so it passes the Xbb tag far more often than QCD
    # and the TF cannot absorb it; VH also peaks in m_jY at the W/Z mass.
    processes = list(MC_BACKGROUNDS) + list(signals)
    config["REGIONS"] = {
        region: {"PROCESSES": processes, "BINNING": "default"}
        for region in (fail_region, pass_region)
    }

    out_path = Path(out_path).resolve()
    out_path.parent.mkdir(parents=True, exist_ok=True)
    with open(str(out_path), "w") as out_file:
        json.dump(config, out_file, indent=4)
    return str(out_path)
