# Valentine lineage dataset

Builds the input for the *Rebuilding data lineage with Valentine* project: every `*_tsf`
scenario (9 families × 20 scripts) is run on Northwind, and every table it creates is exported
as a plain CSV, together with the true table-level lineage.

## Quick start (Linux / WSL)

```bash
# 1. SQL Server in Docker (localhost only, dev password)
docker compose -f src/valentine_data/docker-compose.yml up -d

# 2. Python deps
python -m venv .venv && . .venv/bin/activate
pip install -r src/valentine_data/requirements.txt

# 3. Build (≈5 min for all 180 scenarios)
export LINEAGE_DB_HOST=127.0.0.1,1433 LINEAGE_DB_USER=sa LINEAGE_DB_PASSWORD='Lineage_dev_2026!'
python src/valentine_data/build_dataset.py                       # everything
python src/valentine_data/build_dataset.py --families notrans_sel_tsf --scenarios 4   # one scenario
```

Use `127.0.0.1`, not `localhost`: the driver may try IPv6 first and fail to connect.
The same environment variables also make the original `src/benchmark_tool/tool.py` work against
this server. Without them it keeps its original Windows SQL Express setup.

## Output: `datasets/valentine/`

```
base/                         13 Northwind tables, exported once (binary picture columns dropped)
<family>/scenario<N>/
    tables/*.csv              tables, views and ##temp tables the script created
    manifest.csv              name, kind (table|view|temp|base), file, rows, cols
    ground_truth.csv          source, target, row_links  — the true directed edges
index.csv                     one row per scenario: status, edges, missing_nodes, empty_objects
```

`manifest.csv` also lists the Northwind base tables (paths point into `base/`), so a scenario
is the full set of candidate tables: the real sources plus every other table as a negative.

## How it is built

For each scenario, on a single connection:

1. **Reset**: drop everything the previous scenario created, empty `DataLineage`, restart
   `GlobalIDSequence`. The `_tsf` scripts never modify Northwind tables, so Northwind is loaded
   only once per build.
2. **Run** the script (batches split on `GO`, as in `benchmark_tool`).
3. **Export** the new tables and views, plus `##temp` tables. Temp tables have to be read before
   the connection closes, which is why the old `csv/` exports never contained them.
4. **Ground truth** = `SELECT DISTINCT SourceName, TargetName FROM DataLineage` (row-level
   lineage written by the scripts, collapsed to table level; `[Order Details]` → `Order Details`).

## What is in it

| Family group | New objects per scenario | Shape of lineage |
|---|---|---|
| `*_sel_tsf` (60) | 4: view → table → ##temp → final | chain of 4 edges from one base table |
| `*_join_tsf` (60) | 1 | 1–4 base tables → one joined table |
| `*_uni_tsf` (60) | 1 | 2–4 base tables → one union table |

`notrans` / `linear` / `nonlinear` = no transformation / linear / non-linear column
transformations.

In total there are 503 edges, no self-loops, and every ground-truth node has an exported table.
The scripts give new IDs (`GlobalIDSequence`) to rows in derived tables, so ID columns usually
do **not** carry values over.

**Empty chains (9 scenarios).** In some `*_sel_tsf` scripts the filter after the view matches no
Northwind rows (e.g. `linear_sel_tsf/scenario4`: `SupplierID = 3` among products on reorder).
The downstream tables exist but are empty, so no lineage is logged for them and the ground truth
holds only the base → view edge. They are listed in `index.csv` → `empty_objects`, and
`load_scenario(..., skip_empty=True)` leaves them out.

## Using it with Valentine (≥ 1.0)

```python
import sys; sys.path.insert(0, "src/valentine_data")
from load import load_scenario, valentine_inputs
from valentine import valentine_match
from valentine.algorithms import Coma, Cupid, DistributionBased, JaccardDistanceMatcher, SimilarityFlooding

tables, gt = load_scenario("datasets/valentine", "notrans_sel_tsf", 4)
dfs, names = valentine_inputs(tables)
matches = valentine_match(dfs, JaccardDistanceMatcher(), df_names=names)   # all table pairs
# {ColumnPair(source_table, source_column, target_table, target_column): score}
```

Valentine 1.0 takes a **list** of DataFrames. The older `valentine_match(df1, df2, matcher)`
form no longer works. `source`/`target` in a `ColumnPair` only reflect list order, not lineage
direction. By default it samples 1000 rows per table (`instance_sample_size`).
