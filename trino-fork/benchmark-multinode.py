#!/usr/bin/env python3
"""Compare Flight scan modes on local Trino 446 and Flight processes."""

import argparse
import hashlib
import json
import subprocess
import time
from pathlib import Path
from urllib.request import Request, urlopen

import duckdb


ROOT = Path(__file__).resolve().parents[1]
WORK = ROOT / "target/stage23"
SERVER = ROOT / "flight-server/target/arrow-flight-server-1.0.0-shaded.jar"
DEPS = ROOT / "target/stage07/flight-deps"
NETWORK = "arrowflight-stage23"
URL = "http://127.0.0.1:18088"
TOKEN = "stage23-local-development"
CONTROL = {"flight.early_dynamic_filter": "false", "flight.late_in_filter": "false",
           "flight.late_bloom_filter": "false", "flight.scan_sharing": "false",
           "flight.partial_aggregation_pushdown": "false", "join_distribution_type": "BROADCAST"}
MODES = {
    "native": {},
    "early": {"flight.early_dynamic_filter": "true"},
    "in": {"flight.late_in_filter": "true"},
    "bloom": {"flight.late_bloom_filter": "true"},
    "shared": {"flight.scan_sharing": "true"},
    "partial": {"flight.partial_aggregation_pushdown": "true"},
}
QUERY_STATS = ("elapsedTime", "executionTime", "physicalInputPositions", "physicalInputDataSize",
               "internalNetworkInputPositions", "internalNetworkInputDataSize", "totalCpuTime",
               "peakUserMemoryReservation", "peakTotalMemoryReservation", "outputPositions")
JOIN = """
    SELECT count(o.o_orderkey) FROM flight.tpchbench.orders o
    JOIN (SELECT c_custkey FROM flight.tpchbench.customer WHERE {condition}) c
    ON o.o_custkey = c.c_custkey
"""
QUERIES = {
    "tpch_order_flags": ("""
        SELECT l_returnflag, l_linestatus, count(*) AS n, sum(l_quantity) AS quantity,
               min(l_shipdate) AS first_ship, max(l_shipdate) AS last_ship
        FROM flight.tpchbench.lineitem WHERE l_shipdate <= DATE '1998-09-02'
        GROUP BY l_returnflag, l_linestatus ORDER BY 1, 2
    """, ("native", "partial")),
    "tpch_join_small": (JOIN.format(condition="c_custkey % 11 = 0 AND c_custkey < 25000"),
                        ("native", "early", "in", "bloom")),
    "tpch_join_large": (JOIN.format(condition="c_custkey % 2 = 0"), ("native", "early", "in", "bloom")),
    "tpch_shared_counts": ("""
        SELECT a.shipped, b.returned FROM
        (SELECT count(*) shipped FROM flight.tpchbench.lineitem WHERE l_linenumber <= 3) a
        CROSS JOIN (SELECT count(*) returned FROM flight.tpchbench.lineitem WHERE l_linenumber >= 2) b
    """, ("native", "shared")),
    "tpcds_q03": ("""
        SELECT d.d_year, i.i_brand_id AS brand_id, i.i_brand AS brand,
               sum(s.ss_ext_sales_price) AS sum_agg
        FROM flight.tpcdsbench.date_dim d, flight.tpcdsbench.store_sales s, flight.tpcdsbench.item i
        WHERE d.d_date_sk = s.ss_sold_date_sk AND s.ss_item_sk = i.i_item_sk
              AND i.i_manufact_id = 167 AND d.d_moy = 11
        GROUP BY d.d_year, i.i_brand, i.i_brand_id
        ORDER BY d.d_year, sum_agg DESC, brand_id LIMIT 100
    """, ("native", "early", "in", "bloom")),
    "tpcds_sales_counts": ("""
        SELECT s.ss_store_sk, count(*) AS n, count(s.ss_customer_sk) AS known,
               min(s.ss_ext_sales_price) AS cheapest, max(s.ss_ext_sales_price) AS dearest
        FROM flight.tpcdsbench.store_sales s GROUP BY s.ss_store_sk ORDER BY 1 NULLS LAST
    """, ("native", "partial")),
}


def docker(*args, check=True):
    """Run Docker and include CLI diagnostics on failure."""
    process = subprocess.run(["docker", *args], check=False, capture_output=True, text=True, timeout=180)
    if check and process.returncode:
        raise RuntimeError(f"docker {args}: {process.stderr.strip()}")
    return process.stdout.strip()


def bind(source, destination):
    """Build portable Docker bind syntax."""
    return f"type=bind,source={source},target={destination},readonly"


def datasets():
    """Generate the selected tables and split each one deterministically into six Parquet files."""
    sizes = {}
    with duckdb.connect() as db:
        for extension, generator, scale, tables in (
            ("tpch", "dbgen", 0.1, {"customer": "c_custkey", "orders": "o_orderkey", "lineitem": "l_orderkey"}),
            ("tpcds", "dsdgen", 0.01, {"date_dim": "d_date_sk", "item": "i_item_sk", "store_sales": "ss_item_sk"}),
        ):
            schema = extension + "bench"
            db.execute(f"INSTALL {extension}; LOAD {extension}; CREATE SCHEMA {schema}")
            db.execute(f"CALL {generator}(sf={scale}, schema='{schema}')")
            for table, key in tables.items():
                directory = WORK / "data" / schema / table
                directory.mkdir(parents=True, exist_ok=True)
                qualified = f"{schema}.{table}"
                for index in range(6):
                    path = (directory / f"part-{index}.parquet").as_posix().replace("'", "''")
                    db.execute(f"COPY (SELECT * FROM {qualified} WHERE coalesce({key}, 0) % 6 = {index}) "
                               f"TO '{path}' (FORMAT PARQUET, COMPRESSION SNAPPY)")
                sizes[qualified] = {"rows": db.execute(f"SELECT count(*) FROM {qualified}").fetchone()[0],
                                    "bytes": sum(path.stat().st_size for path in directory.glob("part-*.parquet"))}
    return sizes


def headers(mode):
    """Build independent session settings for each mode."""
    settings = CONTROL | MODES[mode]
    return {"X-Trino-User": "stage23", "Content-Type": "text/plain",
            "X-Trino-Session": ",".join(f"{key}={value}" for key, value in settings.items())}


def fetch(url, mode="native", data=None, method=None):
    """Call the coordinator API with a bounded timeout."""
    with urlopen(Request(url, data=data, headers=headers(mode), method=method), timeout=90) as response:
        body = response.read()
        return json.loads(body) if body else {}


def query(sql, mode="native", collect=True):
    """Collect ordered values, SQL types and per-query Trino statistics."""
    start = time.perf_counter()
    result = fetch(URL + "/v1/statement", mode, sql.encode())
    rows = []
    types = []
    while True:
        if "error" in result:
            raise RuntimeError(f"{result['error']['errorName']}: {result['error']['message']}")
        if "columns" in result:
            types = [column["type"] for column in result["columns"]]
        rows.extend(result.get("data", []))
        if "nextUri" not in result:
            break
        if time.perf_counter() - start > 120:
            fetch(result["nextUri"], mode, method="DELETE")
            raise RuntimeError(f"Query exceeded the 120 second observation window: {result['id']}")
        result = fetch(result["nextUri"], mode)
    if not collect:
        return rows
    info = fetch(URL + "/v1/query/" + result["id"], mode)
    return (types, rows), ({"elapsed_ms": round((time.perf_counter() - start) * 1000, 1),
                            "query_id": result["id"]}
                           | {key: info["queryStats"].get(key) for key in QUERY_STATS})


def await_workers(count):
    """Wait for coordinator discovery and a successful Flight data read."""
    deadline = time.monotonic() + 180
    last = None
    while time.monotonic() < deadline:
        try:
            if query("SELECT count(*) FROM system.runtime.nodes WHERE state = 'active'", collect=False) == [[count]]:
                query("SELECT l_orderkey FROM flight.tpchbench.lineitem LIMIT 1", collect=False)
                return
        except (OSError, RuntimeError) as error:
            last = error
        time.sleep(2)
    raise RuntimeError(f"Trino/Flight did not reach {count} active Trino nodes: {last}")


def cancel_query():
    """Cancel an in-progress statement and record the eventual query state."""
    sql = "SELECT count(DISTINCT rand()) FROM flight.tpchbench.orders CROSS JOIN UNNEST(sequence(1, 10000))"
    result = fetch(URL + "/v1/statement", data=sql.encode())
    deadline = time.monotonic() + 30
    while result.get("stats", {}).get("state") != "RUNNING":
        if "nextUri" not in result or time.monotonic() >= deadline:
            raise RuntimeError(f"Cancellation query never became active: {result}")
        result = fetch(result["nextUri"])
    fetch(result["nextUri"], method="DELETE")
    deadline = time.monotonic() + 30
    while time.monotonic() < deadline:
        info = fetch(URL + "/v1/query/" + result["id"])
        if info["state"] in ("FINISHED", "FAILED"):
            return {"state": info["state"], "query_id": result["id"], "failure": info.get("errorCode")}
        time.sleep(0.25)
    raise RuntimeError(f"Cancellation did not terminate {result['id']}")


def topology(image, flights, workers, repeats):
    """Run one Docker topology and retain its plans, samples and process logs."""
    label = f"{flights}f-{workers}w"
    run = WORK / label
    run.mkdir(exist_ok=True)
    flight_hosts = [f"stage23-flight-{number + 1}" for number in range(flights)]
    coordinator = "stage23-trino"
    trino_hosts = [coordinator] + [f"stage23-worker-{number + 1}" for number in range(workers)]
    created = []
    catalog = run / "flight.properties"
    catalog.write_text(f"connector.name=arrow_flight\nflight.host={flight_hosts[0]}\nflight.port=32010\n"
                       f"flight.bearer-token={TOKEN}\nflight.tls.enabled=false\n", encoding="utf-8")
    results = {"image": image, "flight_hosts": flight_hosts, "trino_hosts": trino_hosts, "queries": {}}
    try:
        for host in flight_hosts:
            docker("run", "-d", "--name", host, "--hostname", host, "--network", NETWORK,
                   "-e", "FLIGHT_ALLOW_INSECURE=true", "--mount", bind(SERVER, "/app/server.jar"),
                   "--mount", bind(DEPS, "/app/deps"), "--mount", bind(WORK / "data", "/data"),
                   "eclipse-temurin:21-jdk-jammy", "java", "-Xmx384m", "-XX:ActiveProcessorCount=2",
                   "-Dorg.slf4j.simpleLogger.log.pro.surpin.data.arrowflight.server.adapters.FlightSqlProducer=debug",
                   "--add-opens=java.base/java.nio=ALL-UNNAMED", "--add-opens=java.base/sun.nio.ch=ALL-UNNAMED",
                   "-DduckDbThreads=2", "-DduckDbWarmConnections=1", "-cp", "/app/server.jar:/app/deps/*",
                   "pro.surpin.data.arrowflight.server.HadoopArrowFlightServer", "--data-dir", "/data",
                   "--localhost", host, "--port", "32010", "--hosts", ",".join(flight_hosts))
            created.append(host)
        for host in trino_hosts:
            is_coordinator = host == coordinator
            config = run / f"{host}.properties"
            config.write_text(f"coordinator={str(is_coordinator).lower()}\nhttp-server.http.port=8080\n"
                              f"discovery.uri=http://{coordinator}:8080\nquery.max-memory=512MB\n"
                              "query.max-memory-per-node=256MB\nmemory.heap-headroom-per-node=256MB\n"
                              "dynamic-filtering.small-broadcast.max-distinct-values-per-driver=10000\n"
                              "dynamic-filtering.small-broadcast.max-size-per-driver=256kB\n"
                              "dynamic-filtering.small-broadcast.max-size-per-operator=512kB\n"
                              "dynamic-filtering.small.max-size-per-filter=512kB\n"
                              + (f"node-scheduler.include-coordinator={str(not workers).lower()}\n" if is_coordinator else ""),
                              encoding="utf-8")
            node = run / f"{host}.node"
            node.write_text(f"node.environment=stage23\nnode.id={host}\nnode.data-dir=/data/trino\n", encoding="utf-8")
            publish = ["-p", "127.0.0.1:18088:8080"] if is_coordinator else []
            docker("run", "-d", "--name", host, "--hostname", host, "--network", NETWORK, *publish,
                   "--entrypoint", "/usr/lib/trino/bin/run-trino",
                   "-e", "JAVA_TOOL_OPTIONS=-XX:ActiveProcessorCount=2",
                   "--mount", bind(config, "/etc/trino/config.properties"),
                   "--mount", bind(node, "/etc/trino/node.properties"),
                   "--mount", bind(catalog, "/etc/trino/catalog/flight.properties"), image)
            created.append(host)
        await_workers(len(trino_hosts))
        results["nodes"] = query("SELECT node_id, coordinator FROM system.runtime.nodes ORDER BY 1", collect=False)
        for label, (sql, modes) in QUERIES.items():
            reference = None
            results["queries"][label] = samples = {}
            for mode in modes:
                if mode != "native" and reference is None:
                    samples[mode] = {"error": "Native query did not produce a reference result"}
                    continue
                try:
                    plan = query("EXPLAIN " + sql, mode, collect=False)[0][0]
                    (run / f"{label}-{mode}.plan.txt").write_text(plan, encoding="utf-8")
                    result, _ = query(sql, mode)
                    if reference is None:
                        reference = result
                        samples["types"] = result[0]
                        samples["checksum"] = hashlib.sha256(json.dumps(result).encode()).hexdigest()
                    if reference != result:
                        raise RuntimeError(f"Types or values differ from native: {result}")
                    samples[mode] = []
                    for _ in range(repeats):
                        result, stats = query(sql, mode)
                        if reference != result:
                            raise RuntimeError("Types or values changed during repetitions")
                        samples[mode].append(stats)
                except (OSError, RuntimeError) as error:
                    samples[mode] = {"error": str(error)}
            print(f"{run.name} {label}", flush=True)
        try:
            results["cancellation"] = cancel_query()
        except (OSError, RuntimeError) as error:
            results["cancellation"] = {"error": str(error)}
        if flights > 1:
            sql = QUERIES["tpch_order_flags"][0]
            expected, _ = query(sql)
            docker("stop", flight_hosts[-1])
            try:
                actual, _ = query(sql)
                results["flight_stop"] = {"same_result": actual == expected}
            except (OSError, RuntimeError) as error:
                results["flight_stop"] = {"error": str(error)}
        return results
    finally:
        (run / "results.json").write_text(json.dumps(results, indent=2), encoding="utf-8")
        for host in reversed(created):
            logs = subprocess.run(["docker", "logs", host], capture_output=True, timeout=30)
            (run / f"{host}.log").write_bytes(logs.stdout + logs.stderr)
            docker("rm", "-f", host, check=False)


def main():
    """Build datasets and run each selected topology on one Docker host."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--image", default="arrowflight-trino-stage23:446")
    parser.add_argument("--repeats", type=int, default=3)
    parser.add_argument("--topology", choices=("1f-0w", "2f-0w", "2f-2w"), action="append")
    args = parser.parse_args()
    WORK.mkdir(parents=True, exist_ok=True)
    data = {"tables": datasets(), "duckdb_generator": duckdb.__version__, "warmup_per_mode": 1,
            "repeats": args.repeats, "image": docker("image", "inspect", args.image, "--format", "{{.Id}}"),
            "server_sha256": hashlib.sha256(SERVER.read_bytes()).hexdigest()}
    docker("network", "create", NETWORK)
    try:
        for label in args.topology or ("1f-0w", "2f-0w", "2f-2w"):
            flights, workers = int(label[0]), int(label[3])
            data[label] = topology(data["image"], flights, workers, args.repeats)
            (WORK / "results.json").write_text(json.dumps(data, indent=2), encoding="utf-8")
    finally:
        docker("network", "rm", NETWORK, check=False)


if __name__ == "__main__":
    main()
