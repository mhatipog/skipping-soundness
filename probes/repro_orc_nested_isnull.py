"""ORC-only repro: a SearchArgument IS_NULL on a nested struct field skips row groups whose only nulls come
from a NULL parent struct (RecordReaderImpl: IS_NULL -> hasNulls ? YES_NO : NO on the child's own stats).

Writes struct<id:int,s:struct<x:int>> with rows (1, NULL) and (2, {x: 5}) via orc-core, then reads with
isNull("s.x"), isNull("s"), nullSafeEquals and a top-level control. No Spark, no Iceberg.
"""
import hashlib, os, subprocess, sys, urllib.request
VERS = os.environ.get("QP_ORC", "2.3.1,2.1.4,1.9.8").split(",")
ROOT = os.path.join(os.environ.get("RUNNER_TEMP", "/tmp"), "qporc"); os.makedirs(ROOT, exist_ok=True)
JAVA = r'''
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.orc.storage.ql.exec.vector.LongColumnVector;
import org.apache.orc.storage.ql.exec.vector.StructColumnVector;
import org.apache.orc.storage.ql.exec.vector.VectorizedRowBatch;
import org.apache.orc.storage.ql.io.sarg.PredicateLeaf;
import org.apache.orc.storage.ql.io.sarg.SearchArgument;
import org.apache.orc.storage.ql.io.sarg.SearchArgumentFactory;
import org.apache.orc.*;

public class NestedIsNull {
  static long count(Reader r, SearchArgument sarg) throws Exception {
    Reader.Options o = r.options();
    if (sarg != null) o.searchArgument(sarg, new String[0]);
    RecordReader rr = r.rows(o);
    VectorizedRowBatch b = r.getSchema().createRowBatch();
    long n = 0;
    while (rr.nextBatch(b)) n += b.size;
    rr.close();
    return n;
  }

  public static void main(String[] a) throws Exception {
    Configuration conf = new Configuration();
    TypeDescription schema = TypeDescription.fromString("struct<id:int,s:struct<x:int>,t:int>");
    Path p = new Path(a[0]);
    Writer w = OrcFile.createWriter(p, OrcFile.writerOptions(conf).setSchema(schema).overwrite(true));
    VectorizedRowBatch b = schema.createRowBatch();
    LongColumnVector id = (LongColumnVector) b.cols[0];
    StructColumnVector s = (StructColumnVector) b.cols[1];
    LongColumnVector x = (LongColumnVector) s.fields[0];
    LongColumnVector t = (LongColumnVector) b.cols[2];
    id.vector[0] = 1; s.noNulls = false; s.isNull[0] = true; x.noNulls = false; x.isNull[0] = true; t.vector[0] = 7;
    id.vector[1] = 2; s.isNull[1] = false; x.isNull[1] = false; x.vector[1] = 5; t.vector[1] = 8;
    b.size = 2;
    w.addRowBatch(b);
    w.close();

    Reader r = OrcFile.createReader(p, OrcFile.readerOptions(conf));
    System.out.println("table orc " + OrcFile.class.getPackage().getImplementationVersion()
        + " stats s.x: " + r.getStatistics()[3]);
    long all = count(r, null);
    long xNull = count(r, SearchArgumentFactory.newBuilder().startAnd().isNull("s.x", PredicateLeaf.Type.LONG).end().build());
    long tNull = count(r, SearchArgumentFactory.newBuilder().startAnd().isNull("t", PredicateLeaf.Type.LONG).end().build());
    long xNse = count(r, SearchArgumentFactory.newBuilder().startAnd().nullSafeEquals("s.x", PredicateLeaf.Type.LONG, 5L).end().build());
    System.out.println("table no sarg rows " + all);
    System.out.println((xNull == 0 ? "FINDING" : "table") + " isNull(s.x) rows " + xNull + " (row id=1 has s = NULL, so s.x IS NULL; expected the row group to be read)");
    System.out.println("table control isNull(t) rows " + tNull + " (expected 0: t has no nulls)");
    System.out.println("table control nullSafeEquals(s.x, 5) rows " + xNse + " (expected 2)");
  }
}
'''
SAPI = os.path.join(ROOT, "hive-storage-api-2.8.1.jar")
if not os.path.exists(SAPI):
    urllib.request.urlretrieve("https://repo1.maven.org/maven2/org/apache/hive/hive-storage-api/2.8.1/hive-storage-api-2.8.1.jar", SAPI)
bad = 0
for v in VERS:
    jar = os.path.join(ROOT, f"orc-tools-{v}-uber.jar")
    url = f"https://repo1.maven.org/maven2/org/apache/orc/orc-tools/{v}/orc-tools-{v}-uber.jar"
    if not os.path.exists(jar):
        urllib.request.urlretrieve(url, jar)
    want = urllib.request.urlopen(url + ".sha1").read().decode().split()[0]
    assert hashlib.sha1(open(jar, "rb").read()).hexdigest() == want, "checksum"
    d = os.path.join(ROOT, v); os.makedirs(d, exist_ok=True)
    open(os.path.join(d, "NestedIsNull.java"), "w").write(JAVA)
    cp = jar  # the uber jar carries the relocated storage-api (org.apache.orc.storage)
    jc = subprocess.run(["javac", "-cp", cp, "-d", d, os.path.join(d, "NestedIsNull.java")], capture_output=True, text=True)
    if jc.returncode:
        for line in (jc.stdout + jc.stderr).splitlines()[:30]:
            print("table javac", v, line[:300], flush=True)
        continue
    out = subprocess.run(["java", "-cp", f"{d}:{cp}", "NestedIsNull", os.path.join(d, "t.orc")],
                         capture_output=True, text=True)
    print("table orc-tools", v, "exit", out.returncode, flush=True)
    for line in out.stdout.splitlines():
        print(line, flush=True)
        bad += line.startswith("FINDING")
    if out.returncode:
        print("table stderr", out.stderr[-1500:].replace("\n", " | "), flush=True)
print("SUMMARY versions", len(VERS), "wrong", bad, flush=True)
print("done", flush=True)
