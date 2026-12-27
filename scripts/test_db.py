"""Run the test suite against a throwaway PostgreSQL 17 cluster.

The cluster lives in a private temporary directory, listens only on a free
loopback TCP port, has no Unix socket, and is stopped and deleted on exit. It
never touches an existing server. Extra arguments are passed to pytest; the
default target is the whole ``tests`` tree.

``TEST_DB_WORKERS=N`` runs pytest on N xdist workers, each against its own such
cluster, keeping every test file on one worker. The default is 1.

``--run <command> [args...]`` runs another command, such as the controlled
demo, against the same throwaway cluster instead of pytest. Only that command
sees ``CONFIRM_DISPOSABLE_FAULT_DATABASES=1``, and the confirmation is true by
construction because the cluster is deleted on exit.
"""

from __future__ import annotations

import os
import shutil
import socket
import subprocess
import sys
import tempfile
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

# Each fixture variable and the dedicated database name its tests require.
DATABASES = {
    "CONTINUUM_TEST_DATABASE_URL": "continuum_t03_test",
    "CONTINUUM_CHECKPOINT_D_TEST_DATABASE_URL": "continuum_checkpoint_d_test",
    "CONTINUUM_T05_TEST_DATABASE_URL": "continuum_t05_test",
    "CONTINUUM_T06_TEST_DATABASE_URL": "continuum_t06_test",
    "CONTINUUM_T07_TEST_DATABASE_URL": "continuum_t07_test",
    "CONTINUUM_T08_TEST_DATABASE_URL": "continuum_t08_test",
    "CONTINUUM_T09_TEST_DATABASE_URL": "continuum_t09_test",
    "CONTINUUM_T10_TEST_DATABASE_URL": "continuum_t10_test",
    "CONTINUUM_T11_TEST_DATABASE_URL": "continuum_t11_test",
    "CONTINUUM_T12_TEST_DATABASE_URL": "continuum_t12_test",
    "CONTINUUM_T13_TEST_DATABASE_URL": "continuum_t13_test",
    "CONTINUUM_T15_TEST_DATABASE_URL": "continuum_t15_test",
    "CONTINUUM_T16_TEST_DATABASE_URL": "continuum_t16_test",
    "CONTINUUM_T21_TEST_DATABASE_URL": "continuum_t21_test",
    "CONTINUUM_T22_TEST_DATABASE_URL": "continuum_t22_test",
    "CONTINUUM_T23_TEST_DATABASE_URL": "continuum_t23_test",
    "CONTINUUM_T35_TEST_DATABASE_URL": "continuum_t22_test",
    "CONTINUUM_T36_TEST_DATABASE_URL": "continuum_t36_test",
    "CONTINUUM_T37_TEST_DATABASE_URL": "continuum_t37_test",
    "CONTINUUM_T39_TEST_DATABASE_URL": "continuum_t39_test",
    "CONTINUUM_T40_TEST_DATABASE_URL": "continuum_t40_test",
    "CONTINUUM_T42_TEST_DATABASE_URL": "continuum_t42_test",
}

MAX_WORKERS = 4


def _bindir() -> Path:
    candidates = [
        os.environ.get("PG_BINDIR"),
        "/opt/homebrew/opt/postgresql@17/bin",
        "/usr/local/opt/postgresql@17/bin",
        "/usr/lib/postgresql/17/bin",
    ]
    pg_config = shutil.which("pg_config")
    if pg_config:
        candidates.append(
            subprocess.run([pg_config, "--bindir"], capture_output=True, text=True).stdout.strip()
        )
    for candidate in filter(None, candidates):
        postgres = Path(candidate) / "postgres"
        if postgres.exists():
            version = subprocess.run([postgres, "--version"], capture_output=True, text=True)
            if " 17." in version.stdout:
                return Path(candidate)
    raise SystemExit("PostgreSQL 17 server binaries not found; set PG_BINDIR")


def _warn_if_overloaded() -> None:
    """Hang guards in the database tests are 10 to 30 seconds. On a saturated
    host, subprocess start-up alone can exceed them, so a timeout there says
    more about the machine than about the code."""
    try:
        load = os.getloadavg()[0]
    except OSError:
        return
    cores = os.cpu_count() or 1
    if load > 2 * cores:
        print(
            f"warning: 1-minute load average {load:.0f} exceeds twice the {cores} cores; "
            "worker and migration hang guards may time out. Rerun failures in isolation "
            "on an idle machine before treating them as defects.",
            file=sys.stderr,
            flush=True,
        )


def _workers() -> int:
    value = os.environ.get("TEST_DB_WORKERS", "1")
    if not value.isdigit() or not 1 <= int(value) <= MAX_WORKERS:
        raise SystemExit(f"TEST_DB_WORKERS must be between 1 and {MAX_WORKERS}")
    return int(value)


def _free_ports(count: int) -> list[int]:
    # Hold every probe open until all are bound, so no port is handed out twice.
    probes = [socket.socket() for _ in range(count)]
    try:
        for probe in probes:
            probe.bind(("127.0.0.1", 0))
        return [int(probe.getsockname()[1]) for probe in probes]
    finally:
        for probe in probes:
            probe.close()


def _start_cluster(bindir: Path, root: Path, port: int) -> None:
    """Initialise and start one cluster under ``root``, with every fixture database."""
    data = root / "data"
    subprocess.run(
        [
            bindir / "initdb",
            "-D",
            data,
            "-U",
            "postgres",
            "-A",
            "trust",
            "--no-locale",
            "-E",
            "UTF8",
        ],
        check=True,
        stdout=subprocess.DEVNULL,
    )
    options = f"-p {port} -k '' -c listen_addresses=127.0.0.1 -c max_connections=200"
    subprocess.run(
        [bindir / "pg_ctl", "-D", data, "-o", options, "-l", root / "server.log", "-w", "start"],
        check=True,
        stdout=subprocess.DEVNULL,
    )
    for name in sorted(set(DATABASES.values())):
        subprocess.run(
            [
                bindir / "createdb",
                "-w",
                "-h",
                "127.0.0.1",
                "-p",
                str(port),
                "-U",
                "postgres",
                name,
            ],
            check=True,
        )


def main() -> int:
    arguments = sys.argv[1:]
    command: list[str] | None = None
    if arguments[:1] == ["--run"]:
        command = arguments[1:]
        if not command:
            raise SystemExit("usage: test_db.py --run <command> [args...]")
    workers = 1 if command is not None else _workers()
    bindir = _bindir()
    _warn_if_overloaded()
    root = Path(tempfile.mkdtemp(prefix="continuum-pg-"))
    ports = _free_ports(workers)
    clusters = [root / str(index) for index in range(workers)]
    try:
        for cluster in clusters:
            cluster.mkdir()
        with ThreadPoolExecutor(max_workers=workers) as pool:
            list(pool.map(_start_cluster, [bindir] * workers, clusters, ports))
        port = ports[0]
        env = dict(os.environ)
        for variable, name in DATABASES.items():
            env[variable] = f"postgresql://postgres@127.0.0.1:{port}/{name}"
        print(f"Disposable PostgreSQL 17 on 127.0.0.1:{', '.join(map(str, ports))}", flush=True)
        if command is not None:
            env["CONFIRM_DISPOSABLE_FAULT_DATABASES"] = "1"
            return subprocess.call(command, env=env)
        targets = arguments or ["tests"]
        if workers > 1:
            # tests/conftest.py points each worker at its own port.
            env["CONTINUUM_TEST_PG_PORTS"] = ",".join(map(str, ports))
            targets = ["-n", str(workers), "--dist", "loadfile", *targets]
        script = Path(__file__).with_name("run_tests.py")
        return subprocess.call([sys.executable, str(script), *targets], env=env)
    finally:
        for cluster in clusters:
            if (cluster / "data" / "postmaster.pid").exists():
                subprocess.run(
                    [bindir / "pg_ctl", "-D", cluster / "data", "-m", "fast", "-w", "stop"],
                    stdout=subprocess.DEVNULL,
                )
        shutil.rmtree(root, ignore_errors=True)


if __name__ == "__main__":
    raise SystemExit(main())
