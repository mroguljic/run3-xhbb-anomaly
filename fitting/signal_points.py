"""The signal points that go into the fit.

All of them live in a single 2DAlphabet workspace; the card built for a given
fit picks one out. To be expanded with more signals.
"""

SIGNALS = [
    "MX1200_MY500",
    "MX1800_MY100",
    "MX1800_MY300",
    "MX2000_MY200",
    "MX2500_MY400",
    "MX2500_MY500",
    "MX3000_MY200",
    "MX3000_MY300",
    "MX3500_MY200",
    "MX3500_MY300",
    "MX3500_MY400",
]


def signal_title(signal):
    """ROOT-latex legend title, e.g. 'm_{X} = 2000, m_{Y} = 200 GeV'."""
    mx, my = signal.replace("MX", "").split("_MY")
    return "m_{X} = %s, m_{Y} = %s GeV" % (mx, my)
