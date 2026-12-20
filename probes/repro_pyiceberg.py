import os, sys
_n = os.open(os.devnull, os.O_WRONLY); os.dup2(_n, 2)
import tempfile, pyarrow as pa, pyiceberg
from pyiceberg.catalog.sql import SqlCatalog
from pyiceberg.schema import Schema
from pyiceberg.types import NestedField, LongType, DoubleType
from pyiceberg.partitioning import PartitionSpec, PartitionField
from pyiceberg.transforms import IdentityTransform
w = tempfile.mkdtemp()
cat = SqlCatalog("c", uri=f"sqlite:///{w}/c.db", warehouse=f"file://{w}/wh"); cat.create_namespace("db")
S = Schema(NestedField(1, "id", LongType(), required=False), NestedField(2, "d", DoubleType(), required=False))
print("table", "pyiceberg", pyiceberg.__version__)
# 3. partitioned append with -0.0 and 0.0
t = cat.create_table("db.p", schema=S, partition_spec=PartitionSpec(PartitionField(2, 1000, IdentityTransform(), "d_p")))
t.append(pa.table({"id": pa.array([1, 2, 3], pa.int64()), "d": pa.array([-0.0, 0.0, 5.0], pa.float64())}))
t = cat.load_table("db.p")
print("table", "partitioned rows written:", t.scan().to_arrow().num_rows, sorted(t.scan().to_arrow().column("id").to_pylist()))
print("table", "data files:", [(f.file.record_count, str(f.file.partition)) for f in t.scan().plan_files()])
# 1 + 2. unpartitioned
u = cat.create_table("db.u", schema=S)
u.append(pa.table({"id": pa.array([1, 2], pa.int64()), "d": pa.array([0.0, 1.0], pa.float64())}))
u.append(pa.table({"id": pa.array([3, 4], pa.int64()), "d": pa.array([float("nan"), 1.0], pa.float64())}))
for rf in ["d = 0.0", "d in (0.0, 7.0)", "d in (0.0, 1.0)", "d in (7.0, 0.0)", "not d <= 1.0", "d > 1.0", "not d < 1.0"]:
    print("table", rf, "->", sorted(u.scan(row_filter=rf).to_arrow().column("id").to_pylist()))
# file whose values are all +0.0 (pyarrow writes bounds [-0.0, 0.0]) next to one holding 7.0
z = cat.create_table("db.z", schema=S)
z.append(pa.table({"id": pa.array([1, 2], pa.int64()), "d": pa.array([0.0, 0.0], pa.float64())}))
z.append(pa.table({"id": pa.array([3], pa.int64()), "d": pa.array([7.0], pa.float64())}))
z = cat.load_table("db.z")
print("table", "z bounds", [(f.file.record_count, f.file.lower_bounds.get(2), f.file.upper_bounds.get(2)) for f in z.scan().plan_files()])
for rf in ["d = 0.0", "d in (0.0, 7.0)", "d in (0.0, 8.0)", "d in (-0.0, 7.0)", "d = -0.0", "d >= 0.0", "d in (0.0, 7.0, 9.0)"]:
    print("table", "z", rf, "->", sorted(z.scan(row_filter=rf).to_arrow().column("id").to_pylist()),
          "files", len(list(z.scan(row_filter=rf).plan_files())))
