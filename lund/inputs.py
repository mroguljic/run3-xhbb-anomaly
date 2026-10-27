"""Read the ingredients for Lund plane reweighting out of a preselection skim.

The Lund reweighting tool needs three things per jet: the PF candidates inside the
AK8 jet, the AK8 jet 4-vector, and the (eta, phi, pdgId) of the gen-level quarks
that define the prongs. `preselection.py` writes all of them
(`y_cand_pfcand_*`, `y_cand_*`, `lund_gen_*`), so no separate producer is needed.

Two things matter for the physics and are handled here:

* **Only quarks seed prongs.** `lund_gen_*` holds the whole hard-process decay chain
  (X, Y, H, W/Z, tops and their daughter quarks). The tool counts *every* gen particle
  it is given within dR < 0.8 of the jet as a prong, so passing the resonances too
  would turn a Y->WW->4q jet into a ~7-prong jet. Only |pdgId| <= 5 is kept, and only
  quarks from a resonance decay (`config.PRONG_MOTHER_PDGIDS`), which drops the POWHEG
  hardest emission in tt.
* **The analysis population.** The SF must describe the jets that enter the templates,
  so the nominal stage-2 kinematic selection, the trigger and the H-candidate Xbb range
  are applied (same values as `selection_and_templating.py`, read from `cuts.py`).

NanoAODv15 PF candidates are already PUPPI-weighted: for AK8 jets their 4-vector sum
reproduces the raw jet pT and mass to 0.1% (checked on the test files, 2026-09-29).
"""

import glob
from dataclasses import dataclass
from typing import List, Optional

import awkward as ak
import numpy as np
import uproot

import cuts
from lund import config


@dataclass
class LundInputs:
    """Per-jet inputs to `LundReweighter.get_all_weights`, plus what we cut on.

    Attributes:
        pf_cands (list[np.ndarray]): Per jet, an (n_cands, 4) array of PF candidate
            (px, py, pz, E) in GeV.
        gen_parts_eta_phi (np.ndarray): (n_jets, MAX_GEN_QUARKS, 2) gen quark
            directions, padded with `GEN_QUARK_PAD_VALUE`.
        gen_parts_pdg_ids (np.ndarray): (n_jets, MAX_GEN_QUARKS) gen quark pdgIds,
            padded with 0.
        ak8_jets (np.ndarray): (n_jets, 4) Y candidate (pt, eta, phi, m_SD).
        antiqcd (np.ndarray): (n_jets,) Y candidate anti-QCD tagger score.
        weights (np.ndarray): (n_jets,) nominal event weights (genWeight).
        n_read (int): Events read before the selection.
    """

    pf_cands: List[np.ndarray]
    gen_parts_eta_phi: np.ndarray
    gen_parts_pdg_ids: np.ndarray
    ak8_jets: np.ndarray
    antiqcd: np.ndarray
    weights: np.ndarray
    n_read: int = 0

    def __len__(self) -> int:
        return len(self.pf_cands)


def _to_cartesian(pt: np.ndarray, eta: np.ndarray, phi: np.ndarray, mass: np.ndarray) -> np.ndarray:
    """Convert (pt, eta, phi, mass) to the (px, py, pz, E) the tool expects."""
    px = pt * np.cos(phi)
    py = pt * np.sin(phi)
    pz = pt * np.sinh(eta)
    energy = np.sqrt(px * px + py * py + pz * pz + mass * mass)
    return np.stack([px, py, pz, energy], axis=-1)


def analysis_mask(arrays, year: str, xbb_min: float) -> np.ndarray:
    """Nominal stage-2 selection: H/Y mass, m_jj, H/Y pT, trigger OR, H Xbb > xbb_min."""
    sel = cuts.TEMPLATE_SELECTION[year]
    h_idx = arrays["h_cand_idx"]
    xbb_all = arrays["FatJet_globalParT3_Xbb"]
    qcd_all = arrays["FatJet_globalParT3_QCD"]
    h_xbb_raw = ak.to_numpy(xbb_all[ak.local_index(xbb_all) == h_idx][:, 0])
    h_qcd_raw = ak.to_numpy(qcd_all[ak.local_index(qcd_all) == h_idx][:, 0])
    h_xbb = h_xbb_raw / (h_xbb_raw + h_qcd_raw)

    trigger = np.zeros(len(arrays), dtype=bool)
    for path in cuts.triggers[year]:
        trigger |= np.asarray(arrays[path], dtype=bool)

    h_msd = np.asarray(arrays["h_cand_msd_nom"])
    return (
        (h_msd >= sel["h_cand_mass_min"]) & (h_msd <= sel["h_cand_mass_max"])
        & (np.asarray(arrays["y_cand_msd_nom"]) >= sel["y_cand_mass_min"])
        & (np.asarray(arrays["m_jj_nom"]) >= cuts.REGION_CUTS[year]["m_jj_min"])
        & (np.asarray(arrays["h_cand_pt_nom"]) > sel["h_cand_pt_min"])
        & (np.asarray(arrays["y_cand_pt_nom"]) > sel["y_cand_pt_min"])
        & trigger
        & (h_xbb > xbb_min)
    )


def input_files(path: str) -> List[str]:
    """Expand `path` (one ROOT file, a glob pattern, or a .txt list of files) to file paths."""
    if path.endswith(".txt"):
        with open(path) as handle:
            files = [line.strip() for line in handle if line.strip()]
    elif any(char in path for char in "*?["):
        files = sorted(glob.glob(path))
    else:
        files = [path]
    if not files:
        raise FileNotFoundError(f"No input files found for {path}")
    return files


def load_inputs(path: str, year: str = "2024", xbb_min: float = 0.5,
                max_events: Optional[int] = None, tree: str = "Events") -> LundInputs:
    """Load Lund reweighting inputs from a preselection skim, after the analysis selection.

    Args:
        path (str): Preselection output ROOT file, glob pattern or .txt file list (MC only -- data has no
            `lund_gen_*` branches).
        year (str): Selects the cut values in `cuts.py`.
        xbb_min (float): Lower bound on the H-candidate Xbb score. The default, 0.5, is
            the union of the Fail and Pass regions, i.e. every event in the templates.
        max_events (int, optional): Stop reading after this many events. None reads all.
        tree (str, optional): Tree name. Defaults to "Events".

    Returns:
        LundInputs: Per-jet arrays, one entry per selected event (one Y candidate each).

    Raises:
        KeyError: If the file predates the `lund_gen_*` branches.
    """
    branches = [
        "y_cand_pfcand_pt", "y_cand_pfcand_eta", "y_cand_pfcand_phi", "y_cand_pfcand_mass",
        "lund_gen_pt", "lund_gen_eta", "lund_gen_phi", "lund_gen_pdgId", "lund_gen_mothPdgId",
        "y_cand_pt_nom", "y_cand_msd_nom", "y_cand_idx",
        "h_cand_pt_nom", "h_cand_msd_nom", "h_cand_idx", "m_jj_nom",
        "FatJet_eta", "FatJet_phi", "FatJet_globalParT3_QCD", "FatJet_globalParT3_Xbb",
        "genWeight",
    ] + list(cuts.triggers[year])

    # Files are read and selected one at a time: a whole sample's PF candidates before the
    # selection would not fit in memory.
    selected = []
    n_read = 0
    for file_path in input_files(path):
        if max_events is not None and n_read >= max_events:
            break
        with uproot.open(file_path) as handle:
            events = handle[tree]
            available = set(events.keys())
            missing = [b for b in branches if b not in available]
            if missing:
                raise KeyError(
                    f"{file_path} is missing {missing}. Skims made before the Lund plane branches "
                    "were added (or with the old lund_genq_* layout) need to be reproduced with "
                    "the current preselection.py."
                )
            entry_stop = None if max_events is None else max_events - n_read
            file_arrays = events.arrays(branches, entry_stop=entry_stop, library="ak")
        n_read += len(file_arrays)
        # to_packed: a masked view would keep the whole file's buffers alive
        selected.append(ak.to_packed(file_arrays[analysis_mask(file_arrays, year, xbb_min)]))

    arrays = ak.concatenate(selected) if len(selected) > 1 else selected[0]
    n_jets = len(arrays)

    # PF candidates of the Y candidate jet, converted to (px, py, pz, E).
    pf_cands = [
        _to_cartesian(
            np.asarray(arrays["y_cand_pfcand_pt"][i], dtype=np.float64),
            np.asarray(arrays["y_cand_pfcand_eta"][i], dtype=np.float64),
            np.asarray(arrays["y_cand_pfcand_phi"][i], dtype=np.float64),
            np.asarray(arrays["y_cand_pfcand_mass"][i], dtype=np.float64),
        )
        for i in range(n_jets)
    ]

    # Gen quarks only (see module docstring), padded to a rectangular array. The tool
    # counts how many land within dR < 0.8 of the jet, so padded entries must never match.
    is_quark = (abs(arrays["lund_gen_pdgId"]) >= 1) & (abs(arrays["lund_gen_pdgId"]) <= 5)
    from_resonance = np.zeros_like(is_quark)
    for mother in config.PRONG_MOTHER_PDGIDS:
        from_resonance = from_resonance | (abs(arrays["lund_gen_mothPdgId"]) == mother)
    is_quark = is_quark & from_resonance
    genq_eta = arrays["lund_gen_eta"][is_quark]
    genq_phi = arrays["lund_gen_phi"][is_quark]
    genq_pdg = arrays["lund_gen_pdgId"][is_quark]
    n_q = config.MAX_GEN_QUARKS
    n_quarks = ak.to_numpy(ak.num(genq_eta)) if n_jets else np.zeros(0, dtype=int)
    if n_jets and n_quarks.max() > n_q:
        raise ValueError(f"up to {n_quarks.max()} hard-process quarks per event, more than "
                         f"config.MAX_GEN_QUARKS = {n_q}")
    gen_eta_phi = np.full((n_jets, n_q, 2), config.GEN_QUARK_PAD_VALUE, dtype=np.float64)
    gen_pdg_ids = np.zeros((n_jets, n_q), dtype=np.float64)
    for i in range(n_jets):
        k = n_quarks[i]
        gen_eta_phi[i, :k, 0] = np.asarray(genq_eta[i], dtype=np.float64)
        gen_eta_phi[i, :k, 1] = np.asarray(genq_phi[i], dtype=np.float64)
        gen_pdg_ids[i, :k] = np.asarray(genq_pdg[i], dtype=np.float64)

    # Y candidate 4-vector. Only pt (for the subjet rescaling) and eta/phi (for prong
    # matching) are used by the tool; the mass is carried for completeness.
    y_idx = np.asarray(arrays["y_cand_idx"], dtype=np.int64)
    fj_eta, fj_phi, fj_qcd = arrays["FatJet_eta"], arrays["FatJet_phi"], arrays["FatJet_globalParT3_QCD"]
    rows = range(n_jets)
    ak8_jets = np.stack(
        [
            np.asarray(arrays["y_cand_pt_nom"], dtype=np.float64),
            np.asarray([fj_eta[i][y_idx[i]] for i in rows], dtype=np.float64),
            np.asarray([fj_phi[i][y_idx[i]] for i in rows], dtype=np.float64),
            np.asarray(arrays["y_cand_msd_nom"], dtype=np.float64),
        ],
        axis=-1,
    ).reshape(n_jets, 4)
    antiqcd = np.asarray([1.0 - fj_qcd[i][y_idx[i]] for i in rows], dtype=np.float64)
    weights = np.asarray(arrays["genWeight"], dtype=np.float64)

    return LundInputs(
        pf_cands=pf_cands,
        gen_parts_eta_phi=gen_eta_phi,
        gen_parts_pdg_ids=gen_pdg_ids,
        ak8_jets=ak8_jets,
        antiqcd=antiqcd,
        weights=weights,
        n_read=n_read,
    )
