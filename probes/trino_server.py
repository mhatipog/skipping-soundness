"""Start a local Trino from the cached server tarball (no Docker). Used by the Trino probes."""
import atexit, glob, os, shutil, subprocess, sys, tarfile, time, urllib.request


def start(root, plugins=("hive",), catalogs=None, version="484", port=18080):
    tag = "-".join(sorted(plugins))
    cache = os.path.expanduser("~/.cache/qp-trino")
    home = os.path.join(cache, f"trino-server-{version}-{tag}")
    if not os.path.exists(os.path.join(home, "bin", "launcher")):
        os.makedirs(cache, exist_ok=True)
        tgz = os.path.join(cache, f"trino-server-{version}.tar.gz")
        url = f"https://repo1.maven.org/maven2/io/trino/trino-server/{version}/trino-server-{version}.tar.gz"
        print("jvm downloading", url, flush=True); urllib.request.urlretrieve(url, tgz)
        tmp = os.path.join(cache, "x"); shutil.rmtree(tmp, ignore_errors=True)
        with tarfile.open(tgz) as tf: tf.extractall(tmp)
        os.remove(tgz)
        shutil.move(os.path.join(tmp, f"trino-server-{version}"), home); shutil.rmtree(tmp)
        for p in glob.glob(os.path.join(home, "plugin", "*")):
            if os.path.basename(p) not in plugins: shutil.rmtree(p)
    etc = os.path.join(root, "etc"); os.makedirs(os.path.join(etc, "catalog"), exist_ok=True)
    open(os.path.join(etc, "node.properties"), "w").write(f"node.environment=qp\nnode.id=qp1\nnode.data-dir={root}/node\n")
    open(os.path.join(etc, "config.properties"), "w").write(
        f"coordinator=true\nnode-scheduler.include-coordinator=true\nhttp-server.http.port={port}\n"
        f"discovery.uri=http://localhost:{port}\nquery.max-memory=1GB\nquery.max-memory-per-node=1GB\n")
    open(os.path.join(etc, "jvm.config"), "w").write("\n".join([
        "-server", "-Xmx3G", "-XX:+UseG1GC", "-XX:+ExplicitGCInvokesConcurrent", "-XX:+ExitOnOutOfMemoryError",
        "-XX:-OmitStackTraceInFastThrow", "-XX:ReservedCodeCacheSize=256M", "-Djdk.attach.allowAttachSelf=true",
        "-Dfile.encoding=UTF-8", "-XX:+EnableDynamicAgentLoading", "--add-opens=java.base/java.nio=ALL-UNNAMED",
        "--enable-native-access=ALL-UNNAMED", "-XX:+UnlockDiagnosticVMOptions", "-XX:G1NumCollectionsKeepPinned=10000000"]) + "\n")
    for name, props in (catalogs or {}).items():
        open(os.path.join(etc, "catalog", f"{name}.properties"), "w").write("\n".join(f"{k}={v}" for k, v in props.items()) + "\n")
    log = open(os.path.join(root, "server.log"), "w")
    srv = subprocess.Popen([os.path.join(home, "bin", "launcher"), "run", f"--etc-dir={etc}", f"--data-dir={root}/node"],
                           stdout=log, stderr=subprocess.STDOUT)
    atexit.register(lambda: (srv.terminate(), srv.wait(30)))
    import trino

    def sql(q, catalog="hive", schema="qp", props=None):
        conn = trino.dbapi.connect(host="localhost", port=port, user="qp", catalog=catalog, schema=schema,
                                   session_properties=props or {})
        cur = conn.cursor(); cur.execute(q); return cur.fetchall(), cur.stats
    t0 = time.time()
    while True:
        try:
            sql("SELECT 1"); break
        except Exception as e:  # noqa: BLE001
            if srv.poll() is not None or time.time() - t0 > 300:
                log.flush(); print("jvm trino failed to start", repr(e)[:200], flush=True)
                for line in open(os.path.join(root, "server.log")).read().splitlines()[-40:]: print("jvm |", line[:300])
                sys.exit(1)
            time.sleep(3)
    print("jvm trino", version, "started in", int(time.time() - t0), "s", flush=True)
    return sql
