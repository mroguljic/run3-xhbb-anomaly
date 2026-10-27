"""Configuration for the Lund jet plane (LJP) reweighting of the Y candidate.

See lund/PLAN.md for the overall strategy. In short: the correction itself is a
data/MC Lund plane density ratio measured on boosted W jets, and it enters here as
a single swappable ROOT file. No Run 3 ratio exists yet (JME-23-001 provides
2016/2017/2018 only), so we run against the 2018 file to build and validate the
machinery, and swap in a Run 3 ratio when one exists.
"""

import os

# Root of the upstream LundReweighting checkout (https://github.com/OzAmram/LundReweighting).
# Not part of this repo -- see lund/README.md for how to get it.
LUND_REPO = os.environ.get(
    "LUND_REPO", os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "LundReweighting")
)

# Lund plane density ratio file to use per year.
#
# WARNING: 2024 currently points at the Run 2 (2018) measurement. The Lund plane is
# built from *reconstructed* constituents, and 2024 has different PF/tracker
# conditions and roughly twice the pileup of 2018, so this is a machinery-validation
# and scoping input, NOT a publishable correction.
RATIO_FILES = {
    "2024": os.path.join(LUND_REPO, "data", "ratio_2018.root"),
    "2025": os.path.join(LUND_REPO, "data", "ratio_2018.root"),
}

# Placeholder ratios that must not be used for a final result, keyed by year.
PLACEHOLDER_RATIO_YEARS = {"2024", "2025"}

# Number of gen-level hard-process quarks saved per event by preselection.py.
# Only quarks (|pdgId| <= 5) are kept by lund.inputs: 4 for XtoYHto4B (Y->bb, H->bb),
# 6 for XtoYHto2W2Bto4Q2B (Y->WW->4q, H->bb).
# Ragged arrays are padded to this length with a direction far from any jet.
MAX_GEN_QUARKS = 6

# Only quarks from a resonance decay seed prongs (|mother pdgId|): t, Z, W, H, Y (35 in our
# XtoYH samples). POWHEG tt has the hardest emission in the hard process too (a 7th quark,
# mother = incoming g/q, in ~27% of TTto4Q events); it is radiation, not a prong.
PRONG_MOTHER_PDGIDS = (6, 23, 24, 25, 35)

# eta/phi filler for padded gen quarks. Large enough that the tool's dR < 0.8 prong
# counting and dR < 0.2 subjet matching can never pick them up.
GEN_QUARK_PAD_VALUE = 999.0

# Rescale reclustered subjet pT so the subjets' vector sum matches the JEC-corrected
# AK8 jet pT (the tool's rescale_subjets="vec").
#
# The PF candidates in NanoAOD are uncorrected, and their vector sum recovers only
# ~94% of FatJet_pt. The ratio was derived with this rescaling applied
# (LundReweighting/scripts/reweight_W.py), but upstream's *application* examples
# leave it off, which biases the subjet pT low by ~6% and can push splittings into a
# neighbouring pT bin. We turn it on to match the derivation.
RESCALE_SUBJETS = True

# Number of toys for the statistical and pT-extrapolation uncertainties.
N_TOYS = 100

# Systematic variations returned by get_all_weights as up/down weight pairs.
# 'bquark' is only meaningful while the ratio file carries an h_bl_ratio histogram
# (the Run 2 files do); it is dropped automatically if absent.
SYS_KEYS = ["sys", "bquark", "prongs", "unclust", "distortion"]
