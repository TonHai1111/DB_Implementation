"""Put the index library (../pli) on sys.path.

The library modules import each other as top-level names (IBTree, PLITypes,
tools), so the experiment scripts import this module first instead of relying
on a machine-specific path or on the current directory.
"""
import os
import sys

LIB_DIR = os.path.normpath(
    os.path.join(os.path.dirname(os.path.abspath(__file__)), os.pardir, "pli"))

if LIB_DIR not in sys.path:
    sys.path.insert(0, LIB_DIR)

# Experiment output goes to <repo>/results, wherever the script is run from.
RESULTS_DIR = os.path.normpath(
    os.path.join(os.path.dirname(os.path.abspath(__file__)), os.pardir, os.pardir, "results"))


def results_path(name):
    """Return the path of a result file inside <repo>/results."""
    return os.path.join(RESULTS_DIR, name)
