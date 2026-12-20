"""truncate(W) on INT_MIN / LONG_MIN: the partition value wraps to a large positive number, so range pruning
drops those rows. Writers: Spark + Iceberg Java, pyiceberg 0.12, Trino 484. Readers: Spark, Trino, pyiceberg.
Truth is computed in Python from the rows written."""
import glob, json, os, shutil, subprocess, sys
_null = os.open(os.devnull, os.O_WRONLY); os.dup2(_null, 2); sys.stderr = sys.stdout
ICE = os.environ.get("QP_ICEBERG", "1.12.0")
ROOT = os.path.join(os.environ.get("RUNNER_TEMP", "/tmp"), "qptmin"); shutil.rmtree(ROOT, ignore_errors=True); os.makedirs(ROOT)
subprocess.run([sys.executable, "-m", "pip", "install", "-q", "--disable-pip-version-check", "trino==0.340.0"], check=False)
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import pyarrow as pa


def use_java(v):
    for k, val in os.environ.items():
        if k.startswith(f"JAVA_HOME_{v}_"):
            os.environ["JAVA_HOME"] = val; os.environ["PATH"] = os.path.join(val, "bin") + os.pathsep + os.environ["PATH"]; return val


IMIN, LMIN = -2147483648, -9223372036854775808
ROWS = [(0, IMIN, LMIN), (1, IMIN + 3, LMIN + 3), (2, -21, -21), (3, 5, 5), (4, 2147483647, 9223372036854775807)]
PREDS = {  # predicate: python truth
    "i < -21": lambda i, l: i < -21, "i <= -21": lambda i, l: i <= -21, "i = -2147483648": lambda i, l: i == IMIN,
    "i > -2147483648": lambda i, l: i > IMIN, "i >= -2147483645": lambda i, l: i >= IMIN + 3, "i < 0": lambda i, l: i < 0,
    "i BETWEEN -2147483648 AND -2147483640": lambda i, l: IMIN <= i <= IMIN + 8, "i IN (-2147483648, 5)": lambda i, l: i in (IMIN, 5),
    "l < -21": lambda i, l: l < -21, "l = -9223372036854775808": lambda i, l: l == LMIN, "l > -9223372036854775808": lambda i, l: l > LMIN,
    "l <= -9223372036854775805": lambda i, l: l <= LMIN + 3,
}
def truth(p): return sorted(r[0] for r in ROWS if PREDS[p](r[1], r[2]))
bad = 0
def check(who, table, p, got):
    global bad
    w = truth(p); ok = sorted(got) == w; bad += not ok
    print(("FINDING" if not ok else "table ok"), who, table, "|", p, "| want", w, "| got", sorted(got), flush=True)

print("jvm spark java", use_java(21), flush=True)
from pyspark.sql import SparkSession
spark = (SparkSession.builder.master("local[1]").config("spark.ui.enabled", "false")
         .config("spark.jars.packages", f"org.apache.iceberg:iceberg-spark-runtime-4.0_2.13:{ICE}")
         .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
         .config("spark.sql.catalog.hc", "org.apache.iceberg.spark.SparkCatalog")
         .config("spark.sql.catalog.hc.type", "hadoop").config("spark.sql.catalog.hc.warehouse", f"file://{ROOT}/hwh").getOrCreate())
print("spark", spark.version, "iceberg", ICE, flush=True)
spark.sql("CREATE NAMESPACE hc.db")
spark.sql("CREATE TABLE hc.db.t (id INT, i INT, l BIGINT) USING iceberg PARTITIONED BY (truncate(10, i), truncate(10, l))")
spark.sql("INSERT INTO hc.db.t VALUES " + ", ".join(f"({a}, {b}, {c})" for a, b, c in ROWS))
for r in spark.sql("SELECT partition, record_count FROM hc.db.t.files").collect(): print("table spark files", r[0], r[1], flush=True)
for p in PREDS: check("spark-read", "spark-written", p, [r[0] for r in spark.sql(f"SELECT id FROM hc.db.t WHERE {p}").collect()])
print("table spark plan", spark.sql("SELECT id FROM hc.db.t WHERE i > -2147483648").collect(), flush=True)
spark.stop()

from pyiceberg.catalog.sql import SqlCatalog
from pyiceberg.schema import Schema
from pyiceberg.types import NestedField as F, IntegerType, LongType
from pyiceberg.partitioning import PartitionSpec, PartitionField
from pyiceberg.transforms import TruncateTransform
pyc = SqlCatalog("py", uri=f"sqlite:///{ROOT}/py.db", warehouse=f"file://{ROOT}/pwh"); pyc.create_namespace("db")
sch = Schema(F(1, "id", IntegerType(), required=False), F(2, "i", IntegerType(), required=False), F(3, "l", LongType(), required=False))
pt = pyc.create_table("db.t", schema=sch, partition_spec=PartitionSpec(PartitionField(2, 1000, TruncateTransform(10), "i_t"),
                                                                       PartitionField(3, 1001, TruncateTransform(10), "l_t")))
pt.append(pa.table({"id": pa.array([r[0] for r in ROWS], pa.int32()), "i": pa.array([r[1] for r in ROWS], pa.int32()),
                    "l": pa.array([r[2] for r in ROWS], pa.int64())}))
pt = pyc.load_table("db.t")
for r in pt.inspect.files().select(["partition"]).to_pylist(): print("table pyiceberg files", r, flush=True)
for p in PREDS:
    rf = "i >= -2147483648 and i <= -2147483640" if "BETWEEN" in p else p.replace("IN", "in")
    try: got = pt.scan(row_filter=rf, selected_fields=("id",)).to_arrow().column("id").to_pylist()
    except Exception as e:  # noqa: BLE001
        print("table pyiceberg-read error", p, str(e)[:160], flush=True); continue
    check("pyiceberg-read", "pyiceberg-written", p, got)

print("jvm trino java", use_java(25), flush=True)
import trino_server
sql = trino_server.start(f"{ROOT}/trino", plugins=("iceberg",), catalogs={"iceberg": {
    "connector.name": "iceberg", "iceberg.catalog.type": "TESTING_FILE_METASTORE", "hive.metastore.catalog.dir": f"file://{ROOT}/imeta",
    "fs.hadoop.enabled": "true", "iceberg.register-table-procedure.enabled": "true"}})
sql(f"CREATE SCHEMA iceberg.qp WITH (location = 'file://{ROOT}/ischema')", catalog="iceberg")
def register(name, meta):
    loc = json.load(open(meta))["location"]
    sql(f"CALL iceberg.system.register_table(schema_name => 'qp', table_name => '{name}', table_location => '{loc}', "
        f"metadata_file_name => '{os.path.basename(meta)}')", catalog="iceberg")
register("sp", sorted(glob.glob(f"{ROOT}/hwh/db/t/metadata/v*.metadata.json"), key=lambda p: int(p.rsplit('/v', 1)[1].split('.')[0]))[-1])
register("py", pt.metadata_location.replace("file://", ""))
sql("CREATE TABLE iceberg.qp.tr (id INT, i INT, l BIGINT) WITH (partitioning = ARRAY['truncate(i, 10)', 'truncate(l, 10)'])", catalog="iceberg")
sql("INSERT INTO iceberg.qp.tr VALUES " + ", ".join(f"({a}, {b}, {c})" for a, b, c in ROWS), catalog="iceberg")
for r in sql('SELECT partition, record_count FROM iceberg.qp."tr$files"', catalog="iceberg")[0]: print("table trino files", r, flush=True)
for t, label in (("sp", "spark-written"), ("py", "pyiceberg-written"), ("tr", "trino-written")):
    for p in PREDS:
        try: got = [r[0] for r in sql(f"SELECT id FROM iceberg.qp.{t} WHERE {p}", catalog="iceberg")[0]]
        except Exception as e:  # noqa: BLE001
            print("FINDING trino-read error", label, p, str(e)[:200], flush=True); bad += 1; continue
        check("trino-read", label, p, got)
print("SUMMARY wrong", bad, flush=True)
print("done", flush=True)
