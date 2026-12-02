# Cross sections in pb
# From xsdb unless otherwise specified

# Inclusive: https://twiki.cern.ch/twiki/bin/view/LHCPhysics/TtbarNNLO#Updated_reference_cross_sections
# W BR: https://doi.org/10.1103/PhysRevD.105.072008 is very close to 2/3 hadronic, 1/3 leptonic
inclusive_ttbar_xsec = 923.6
br_w_qq = 67.3 / 100.
br_w_lnu = 1. - br_w_qq
br_ttbar_4q = br_w_qq**2
br_ttbar_lnu2q = 2*br_w_qq*br_w_lnu
br_ttbar_2l2nu = br_w_lnu**2

# SM Higgs, mH = 125.0 GeV, 13.6 TeV (ad interim YR4 extrapolation):
# https://twiki.cern.ch/twiki/bin/view/LHCPhysics/LHCHWG136TeVxsec_extrap
# ZH total includes ggZH, so qqZH = ZH - ggZH. BR(H->bb) from YR4, BR(Z->qq) from PDG.
xsec_ggh = 52.23
xsec_vbfh = 4.078
xsec_wplush = 0.8889
xsec_wminush = 0.5677
xsec_zh = 0.9439
xsec_ggzh = 0.1360
xsec_tth = 0.5700
br_h_bb = 0.5824
br_z_qq = 69.91 / 100.
# GluGluH-Hto2B_Bin-PT-200: GenXSecAnalyzer (MiniAODv6, 3 files each) gives 0.5247 pb vs 30.20 pb for
# the inclusive GluGluH-Hto2B sample, i.e. the slice is 1.737% of inclusive ggH->bb
frac_ggh_pt200 = 0.5247 / 30.20


xsecs = {
    "TTto4Q": inclusive_ttbar_xsec * br_ttbar_4q,
    "TTtoLNu2Q": inclusive_ttbar_xsec * br_ttbar_lnu2q,
    "TTto2L2Nu": inclusive_ttbar_xsec * br_ttbar_2l2nu,    
    "QCD-4Jets_HT-400to600": 97400.,
    "QCD-4Jets_HT-600to800": 13560.,
    "QCD-4Jets_HT-800to1000": 3010.,
    "QCD-4Jets_HT-1000to1200": 890.3,
    "QCD-4Jets_HT-1200to1500": 384.8,
    "QCD-4Jets_HT-1500to2000": 127.3,
    "QCD-4Jets_HT-2000": 26.26,
    "Wto2Q-2Jets_HT-100": 1741.,
    "Wto2Q-2Jets_HT-200": 165.3,
    "Wto2Q-2Jets_HT-400": 8.962,
    "Wto2Q-2Jets_HT-600": 2.252,
    "Zto2Q-2Jets_HT-100": 706.5,
    "Zto2Q-2Jets_HT-200": 70.55,
    "Zto2Q-2Jets_HT-400": 3.792,
    "Zto2Q-2Jets_HT-600": 0.5073,
    "ZH_Hto2B_Zto2Q": (xsec_zh - xsec_ggzh) * br_h_bb * br_z_qq,
    "ggZH_Hto2B_Zto2Q": xsec_ggzh * br_h_bb * br_z_qq,
    "WplusH_Hto2B_Wto2Q": xsec_wplush * br_h_bb * br_w_qq,
    "WminusH_Hto2B_Wto2Q": xsec_wminush * br_h_bb * br_w_qq,
    "ggH_Hto2B_PT-200": xsec_ggh * br_h_bb * frac_ggh_pt200,
    "VBFH_Hto2B": xsec_vbfh * br_h_bb,
    "ttH_Hto2B": xsec_tth * br_h_bb,
}

int_lumi = {
    "2024": 109987.998903,
    "2025": 110590.0,
}

def get_xsec(process: str) -> float:
    """
    Get cross section for a given process.
    
    Args:
        process (str): Process name, e.g. "TTTo4Q"
    
    Returns:
        float: Cross section in pb
    """
    if process not in xsecs:
        if(process.startswith("MX")):
            return 0.001 # 1fb for signal samples
        raise ValueError(f"{process} is not listed in xsecs.py. Available processes: {list(xsecs.keys())}. Signal processes should start with 'MX'.")
    return xsecs[process]

def get_int_lumi(year: str) -> float:
    """
    Get integrated luminosity for a given year.
    
    Args:
        year (str): Year, e.g. "2022"
    
    Returns:
        float: Integrated luminosity in /pb
    """
    if year not in int_lumi:
        raise ValueError(f"Int. lumi for {year} is not listed in xsecs.py. Available years: {list(int_lumi.keys())}")
    return int_lumi[year]