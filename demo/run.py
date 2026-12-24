"""Build in a scratch checkout, then compare live input modes on Linux."""
import argparse
import csv
import hashlib
import json
import math
import os
from pathlib import Path
import signal
import statistics
import subprocess
import tempfile

ROOT = Path(__file__).resolve().parents[1]


def build(work, mode):
    # Only the scratch manifest gains a benchmark. The daemon is built first.
    tree = work / "source"
    tree.mkdir()
    archive = subprocess.check_output(["git", "-C", ROOT, "archive", "HEAD"])
    subprocess.run(["tar", "-xf", "-", "-C", tree], input=archive, check=True)
    cargo = ["cargo", "build", "--release", "--locked", "-p", "hydrant-solana"]

    def binary(kind, name):
        records = subprocess.check_output(
            [*cargo, kind, name, "--message-format=json-render-diagnostics"], cwd=tree
        )
        paths = [r["executable"] for r in map(json.loads, records.splitlines())
                 if r.get("executable") and r["target"]["name"] == name]
        path, = paths
        return path

    if mode == "grpc":
        os.environ["DAEMON"] = binary("--bin", "hydrant-solana")
    with (tree / "hydrant-solana/Cargo.toml").open("a") as f:
        f.write('\n[[bench]]\nname = "live_demo"\npath = "../demo/live.rs"\nharness = false\n')
    return binary("--bench", "live_demo")


def measure(binary, path, args, arm):
    path.mkdir()
    cmd = [binary, arm, args.case, str(args.seed), "4", str(args.hz), "16",
           str(args.warm), str(args.seconds), str(int(args.full))]
    subprocess.run(cmd + ["plan"], cwd=path, check=True)
    trace = (path / "trace").read_bytes()
    print(arm, hashlib.sha256(trace).hexdigest(), flush=True)
    with subprocess.Popen(cmd + [args.mode, str(args.clients)], cwd=path,
                          stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                          text=True, start_new_session=True) as proc:
        try:
            log, _ = proc.communicate(timeout=40 + args.seconds + args.warm)
        except BaseException:
            os.killpg(proc.pid, signal.SIGKILL)
            raise
    print(log, end="")
    if proc.returncode:
        raise RuntimeError(arm)
    assert trace == (path / "trace").read_bytes()
    if args.mode == "grpc":
        caps = [line for line in log.splitlines() if line.startswith("live-reader-batch-cap=")]
        assert caps == ([] if arm == "scalar" else ["live-reader-batch-cap=" + arm[5:]])
        with (path / "clients.csv").open() as f:
            rows = [list(map(int, r[1:])) for r in csv.reader(f)]
        clients = args.clients
        assert all(len(r) == 4 + clients for r in rows)
    else:
        line, = [line for line in log.splitlines() if line.startswith("RESULT ")]
        counters = dict(x.split("=") for x in line.split()[1:])
        keys = "missing duplicate corrupt order_errors gaps laps rejected failed_publishes shutdown_only"
        assert all(int(counters[k]) == 0 for k in keys.split())
        with (path / "events.csv").open() as f:
            rows = [list(map(int, r[3:8])) for r in csv.reader(f) if r[1] == "2"]
        clients = 1
    assert len(rows) == args.hz * args.seconds
    late = sum(r[2] - r[1] > max(1e6, 32e9 / args.hz) for r in rows)
    for size, name in [(165, "small"), (1 << 20, "large")]:
        latencies = [[r[4 + i] - r[2] for r in rows if r[0] == size] for i in range(clients)]
        if latencies[0]:
            for q in (50, 99):
                values = [sorted(a)[math.ceil(len(a) * q / 100) - 1] for a in latencies]
                print(f"{name} p{q} median {statistics.median(values)/1000:.2f} us, "
                      f"worst {max(values)/1000:.2f} us")
    print(f"{arm} delivered {len(rows)} per receiver, late starts {late}/{len(rows)}")
    return trace


if __name__ == "__main__":
    if not __debug__:
        raise SystemExit("Use Python without -O")
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("mode", choices=["journal", "grpc"])
    parser.add_argument("case", choices=["small4", "mixed4"])
    for option, default in [("hz", 2000), ("warm", 1), ("seconds", 1), ("seed", 401), ("clients", 2)]:
        parser.add_argument("--" + option, type=int, default=default)
    parser.add_argument("--full", action="store_true", help="verify all journal payload bytes")
    parser.add_argument("--arms", nargs="+", default=["scalar", "batch16"],
                        choices=["scalar", "batch1", "batch4", "batch8", "batch16", "batch32"])
    options = parser.parse_args()
    if min(options.hz, options.warm, options.seconds, options.seed, options.clients) < 1:
        parser.error("Supply positive counts")
    os.environ.setdefault("CARGO_TARGET_DIR", str(ROOT / "target"))
    os.environ.setdefault("CARGO_BUILD_JOBS", "2")
    os.environ["CARGO_INCREMENTAL"] = os.environ["CARGO_PROFILE_RELEASE_DEBUG"] = "0"
    with tempfile.TemporaryDirectory() as tmp:
        work = Path(tmp)
        exe = build(work, options.mode)
        traces = [measure(exe, work / str(i), options, a) for i, a in enumerate(options.arms)]
        assert all(t == traces[0] for t in traces)
