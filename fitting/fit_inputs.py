"""The template files 2DAlphabet reads: fit-binned, with no negative MC bins.

The merged templates (condor/output/templates/merged/<period>) are plain sums of
negative-weight MC (powheg, MiNLO), so a few bins can be negative. Most of those cancel once
the fine bins are summed into the fit bins, so the clamp is done here, at the fit binning,
and nowhere upstream: the merged files stay unmodified sums.

`prepare` writes, for every process a 2DAlphabet config reads, a copy of its 2D templates
(all four regions, nominal and every variation) integrated into the config's binning. In MC,
a negative fit bin is set to zero (content and error) and the histogram is rescaled to its
own pre-clamp integral, so each variation keeps its normalisation effect. Data is only
rebinned. Every clamp is written to clamp_log.json next to the files.

Runs in the 2DAlphabet environment (called by run_fit.py make) or anomaly_exec.
"""

import array
import ctypes
import json
import re
from pathlib import Path

import ROOT

ROOT.TH1.AddDirectory(False)

TEMPLATE_RE = re.compile(r"^template_(FC|PC|FS|PS)_")


def fit_binned(hist, name, xedges, yedges):
    """Copy of a TH2 integrated into the fit bins (edges must fall on input bin edges)."""
    out = ROOT.TH2D(name, hist.GetTitle(), len(xedges) - 1, array.array("d", xedges),
                    len(yedges) - 1, array.array("d", yedges))
    out.Sumw2()
    xaxis, yaxis = hist.GetXaxis(), hist.GetYaxis()
    error = ctypes.c_double(0.)
    for i in range(len(xedges) - 1):
        for j in range(len(yedges) - 1):
            value = hist.IntegralAndError(
                xaxis.FindBin(xedges[i] + 1e-3), xaxis.FindBin(xedges[i + 1] - 1e-3),
                yaxis.FindBin(yedges[j] + 1e-3), yaxis.FindBin(yedges[j + 1] - 1e-3), error)
            out.SetBinContent(i + 1, j + 1, value)
            out.SetBinError(i + 1, j + 1, error.value)
    return out


def clamp_negative_bins(hist):
    """Zero the negative bins of a TH2 and rescale it to its pre-clamp integral.

    Returns the clamped bins as (x bin, y bin, original value). The integral is not
    restored if it is not positive (nothing sensible to rescale to).
    """
    integral = hist.Integral()
    clamped = []
    for i in range(1, hist.GetNbinsX() + 1):
        for j in range(1, hist.GetNbinsY() + 1):
            value = hist.GetBinContent(i, j)
            if value < 0:
                clamped.append((i, j, value))
                hist.SetBinContent(i, j, 0.)
                hist.SetBinError(i, j, 0.)
    if clamped and integral > 0 and hist.Integral() > 0:
        hist.Scale(integral / hist.Integral())
    return clamped


def _config_files(config):
    """{file name: is_data} for every process of a resolved 2DAlphabet config's regions."""
    file_pattern = config["GLOBAL"]["FILE"]
    used = {"data_obs"}
    for region in config["REGIONS"].values():
        used.update(region["PROCESSES"])
    files = {}
    for process, info in config["PROCESSES"].items():
        if process not in used:
            continue
        if info.get("LOC") != "path/FILE:HIST":
            raise ValueError("%s: LOC %r is not handled; only path/FILE:HIST is"
                             % (process, info.get("LOC")))
        files[file_pattern.replace("$process", info["ALIAS"])] = info["TYPE"] == "DATA"
    return files


def prepare(config_path, templates_dir, verbose=True):
    """Write the fit inputs of a resolved config into its GLOBAL.path; return the clamp log.

    Args:
        config_path: a config written by make_config.resolve_config, whose GLOBAL.path is
            the directory to fill (it is created).
        templates_dir: the merged templates to read (e.g. merged/Run3).
    """
    with open(str(config_path)) as handle:
        config = json.load(handle)
    binnings = {region["BINNING"] for region in config["REGIONS"].values()}
    if len(binnings) != 1:
        raise ValueError("The regions use different binnings (%s); one is expected"
                         % ", ".join(sorted(binnings)))
    binning = config["BINNING"][binnings.pop()]
    xedges, yedges = binning["X"]["BINS"], binning["Y"]["BINS"]
    out_dir = Path(config["GLOBAL"]["path"])
    if out_dir.resolve() == Path(templates_dir).resolve():
        raise ValueError("Fit inputs would overwrite the merged templates in %s" % out_dir)
    out_dir.mkdir(parents=True, exist_ok=True)

    log = {"templates_dir": str(Path(templates_dir).resolve()),
           "xbins": xedges, "ybins": yedges, "clamped": {}}
    for file_name, is_data in sorted(_config_files(config).items()):
        source = ROOT.TFile.Open(str(Path(templates_dir) / file_name))
        if not source or source.IsZombie():
            raise IOError("Cannot open %s" % (Path(templates_dir) / file_name))
        outputs = []
        for key in source.GetListOfKeys():
            name = key.GetName()
            if not TEMPLATE_RE.match(name):
                continue
            hist = fit_binned(source.Get(name), name, xedges, yedges)
            if not is_data:
                clamped = clamp_negative_bins(hist)
                if clamped:
                    log["clamped"].setdefault(file_name, {})[name] = [
                        {"xbin": i, "ybin": j, "value": value} for i, j, value in clamped]
            outputs.append(hist)
        source.Close()
        if not outputs:
            raise ValueError("No template_<region>_* histograms in %s" % file_name)

        target = ROOT.TFile.Open(str(out_dir / file_name), "RECREATE")
        for hist in outputs:
            target.WriteObject(hist, hist.GetName())
        target.Close()

    with open(str(out_dir / "clamp_log.json"), "w") as handle:
        json.dump(log, handle, indent=2)
    if verbose:
        n_hists = sum(len(hists) for hists in log["clamped"].values())
        n_bins = sum(len(bins) for hists in log["clamped"].values() for bins in hists.values())
        print("  fit inputs in %s: %d negative bins zeroed in %d histograms%s"
              % (out_dir, n_bins, n_hists,
                 "" if not n_hists else " (%s; see clamp_log.json)" % ", ".join(sorted(log["clamped"]))))
    return log
