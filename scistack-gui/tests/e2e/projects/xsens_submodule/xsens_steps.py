"""The two XSENS steps of the xsens journey (test_xsens_submodule_journey.py).

Shaped like the AbilityForLife XSENS submodule: a PathInput loader over
zero-padded files (``6mwt-001.csv``) and a filter on its output.
"""

import pandas as pd


def load_xsens(filepath):
    """One 6MWT IMU file: its frames and knee angle."""
    return pd.read_csv(filepath)[["frame", "knee"]]


def filter_xsens(raw):
    """3-frame trailing moving average of the knee angle."""
    out = raw[["frame", "knee"]].copy()
    out["knee"] = raw["knee"].rolling(3, min_periods=1).mean()
    return out
