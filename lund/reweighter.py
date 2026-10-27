"""Thin wrapper around the upstream `LundReweighter` class.

Keeps our two deviations from upstream's example scripts in one place:
  * the vendored checkout is put on `sys.path` here rather than in every script;
  * reclustered subjets are rescaled to the JEC-corrected AK8 jet pT, matching how
    the ratio was derived (see `config.RESCALE_SUBJETS`).
"""

import os
import sys
from typing import Optional

from lund import config


def _import_upstream():
    """Import the upstream LundReweighter, adding the checkout to sys.path.

    Returns:
        type: The upstream `LundReweighter` class.

    Raises:
        ImportError: If the checkout or its dependencies are missing, with a hint.
    """
    if not os.path.isdir(config.LUND_REPO):
        raise ImportError(
            f"LundReweighting checkout not found at {config.LUND_REPO}. "
            "Run: git clone https://github.com/OzAmram/LundReweighting.git "
            "(see lund/README.md), or set $LUND_REPO."
        )
    if config.LUND_REPO not in sys.path:
        sys.path.insert(0, config.LUND_REPO)
    try:
        from utils.LundReweighter import LundReweighter
    except ModuleNotFoundError as exc:
        raise ImportError(
            f"Could not import the upstream LundReweighter ({exc}). It needs 'fastjet' and "
            "'scipy', which are in Docker/Dockerfile -- if your container image predates that, "
            "install them into your user site with: "
            "anomaly_exec -m pip install --user fastjet scipy"
        ) from exc
    return LundReweighter


def build_reweighter(ratio_file, rescale_subjets: Optional[bool] = None):
    """Construct a LundReweighter, optionally rescaling subjets to the corrected jet pT.

    Args:
        ratio_file (ROOT.TFile): Open Lund plane ratio file.
        rescale_subjets (bool, optional): Override `config.RESCALE_SUBJETS`.

    Returns:
        LundReweighter: Configured reweighter instance.
    """
    upstream = _import_upstream()
    if rescale_subjets is None:
        rescale_subjets = config.RESCALE_SUBJETS

    if not rescale_subjets:
        return upstream(f_ratio=ratio_file)

    class RescalingLundReweighter(upstream):
        """LundReweighter that scales reclustered subjets onto the corrected pT scale.

        NanoAOD PF candidates are uncorrected and their vector sum recovers only ~94%
        of `FatJet_pt`, so without this the subjet pT that selects the Lund plane pT
        bin is biased low relative to the derivation, which used
        `rescale_subjets="vec"`. `get_all_weights` does not expose the rescaling
        arguments, but it does pass the AK8 jet 4-vector through to this method, so
        the corrected pT is taken from there.
        """

        def get_splittings_and_matching(
            self, pf_cands, gen_particles_eta_phi, ak8_jet, rescale_subjets="vec", rescale_val=None, **kwargs
        ):
            if rescale_val is None:
                rescale_val = float(ak8_jet[0])
            return super().get_splittings_and_matching(
                pf_cands,
                gen_particles_eta_phi,
                ak8_jet,
                rescale_subjets=rescale_subjets,
                rescale_val=rescale_val,
                **kwargs,
            )

    return RescalingLundReweighter(f_ratio=ratio_file)
