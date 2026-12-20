"""Run probe_parquet_o9.py with every writer installed and record the resolved versions."""
import os, runpy, subprocess, sys
subprocess.run([sys.executable, "-m", "pip", "install", "-q", "datafusion==55.0.0", "fastparquet"], check=True)
from importlib.metadata import version
for p in ("pyarrow", "duckdb", "polars", "datafusion", "fastparquet"):
    print("table version", p, version(p), flush=True)
D = os.path.dirname(os.path.abspath(__file__)); sys.path.insert(0, D)
runpy.run_path(os.path.join(D, "probe_parquet_o9.py"), run_name="__main__")
