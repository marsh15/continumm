"""Run the test suite against a throwaway PostgreSQL 17 cluster.

The cluster lives in a private temporary directory, listens only on a free
loopback TCP port, has no Unix socket, and is stopped and deleted on exit. It
never touches an existing server. Extra arguments are passed to pytest; the
default target is the whole ``tests`` tree.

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


def _free_port() -> int:
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        return int(probe.getsockname()[1])


def main() -> int:
    arguments = sys.argv[1:]
    command: list[str] | None = None
    if arguments[:1] == ["--run"]:
        command = arguments[1:]
        if not command:
            raise SystemExit("usage: test_db.py --run <command> [args...]")
    bindir = _bindir()
    _warn_if_overloaded()
    root = Path(tempfile.mkdtemp(prefix="continuum-pg-"))
    data = root / "data"
    port = _free_port()
    started = False
    try:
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
            [
                bindir / "pg_ctl",
                "-D",
                data,
                "-o",
                options,
                "-l",
                root / "server.log",
                "-w",
                "start",
            ],
            check=True,
            stdout=subprocess.DEVNULL,
        )
        started = True
        env = dict(os.environ)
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
        for variable, name in DATABASES.items():
            env[variable] = f"postgresql://postgres@127.0.0.1:{port}/{name}"
        print(f"Disposable PostgreSQL 17 on 127.0.0.1:{port}", flush=True)
        if command is not None:
            env["CONFIRM_DISPOSABLE_FAULT_DATABASES"] = "1"
            return subprocess.call(command, env=env)
        targets = arguments or ["tests"]
        script = Path(__file__).with_name("run_tests.py")
        return subprocess.call([sys.executable, str(script), *targets], env=env)
    finally:
        if started:
            subprocess.run(
                [bindir / "pg_ctl", "-D", data, "-m", "fast", "-w", "stop"],
                stdout=subprocess.DEVNULL,
            )
        shutil.rmtree(root, ignore_errors=True)


if __name__ == "__main__":
    raise SystemExit(main())
