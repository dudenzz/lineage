"""Load a built scenario as pandas DataFrames, ready for Valentine.

    from load import load_scenario, valentine_inputs
    tables, gt = load_scenario("datasets/valentine", "notrans_sel_tsf", 4)
    dfs, names = valentine_inputs(tables)
    matches = valentine_match(dfs, JaccardDistanceMatcher(), df_names=names)
"""
from pathlib import Path

import pandas as pd

REPO_ROOT = Path(__file__).resolve().parents[2]
DEFAULT_ROOT = REPO_ROOT / "datasets" / "valentine"


def scenario_index(root=DEFAULT_ROOT):
    """One row per built scenario: family, scenario, status, edges, empty_objects, ..."""
    return pd.read_csv(Path(root) / "index.csv")


def load_scenario(root=DEFAULT_ROOT, family="notrans_sel_tsf", number=1,
                  include_base=True, skip_empty=True):
    """Return ({table name: DataFrame}, ground truth DataFrame[source, target, row_links]).

    include_base: also return the 13 Northwind tables (the sources, and the hard negatives).
    skip_empty:   leave out tables with no rows; matchers have nothing to compare there.
    """
    scenario_dir = Path(root) / family / f"scenario{number}"
    manifest = pd.read_csv(scenario_dir / "manifest.csv")
    if not include_base:
        manifest = manifest[manifest["kind"] != "base"]
    if skip_empty:
        manifest = manifest[manifest["rows"] > 0]
    tables = {row["name"]: pd.read_csv(scenario_dir / row["file"])
              for _, row in manifest.iterrows()}
    ground_truth = pd.read_csv(scenario_dir / "ground_truth.csv")
    return tables, ground_truth


def valentine_inputs(tables):
    """Valentine >= 1.0 takes a list of DataFrames plus a list of names."""
    names = list(tables)
    return [tables[n] for n in names], names
