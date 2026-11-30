"""Launch isolated PostgreSQL, emulated Linux Redis, API and three workers on Windows."""

import argparse
import os
import shutil
import signal
import socket
import subprocess
import sys
import time
import urllib.request
from pathlib import Path

from redis_vm import prepare_qemu, prepare_redis

ROOT = Path(__file__).resolve().parents[1]


def free_port(preferred):
    with socket.socket() as connection:
        try:
            connection.bind(("127.0.0.1", preferred))
        except OSError:
            connection.bind(("127.0.0.1", 0))
        return connection.getsockname()[1]


def wait_tcp(port, process, log_path):
    deadline = time.monotonic() + 60
    while time.monotonic() < deadline:
        if process.poll() is not None:
            raise RuntimeError(f"Service exited ({process.returncode}); inspect {log_path}")
        try:
            with socket.create_connection(("127.0.0.1", port), timeout=0.5):
                return
        except OSError:
            time.sleep(0.2)
    raise RuntimeError(f"Service on port {port} did not become ready; inspect {log_path}")


def postgres_bin():
    found = shutil.which("postgres")
    if found:
        return Path(found).parent
    base = Path(os.environ.get("ProgramFiles", "C:/Program Files")) / "PostgreSQL"
    candidates = sorted(base.glob("*/bin/postgres.exe"), reverse=True)
    if not candidates:
        raise RuntimeError("Install PostgreSQL 17+ first, or put its bin directory on PATH")
    return candidates[0].parent


def main():
    if sys.platform != "win32":
        raise RuntimeError("Use scripts/local.py with native services on Linux or macOS")
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--runtime-dir", type=Path, default=ROOT / ".runtime")
    parser.add_argument("--assets-dir", type=Path)
    parser.add_argument("--port", type=int, default=8000)
    args = parser.parse_args()
    runtime = args.runtime_dir.resolve()
    assets = args.assets_dir.resolve() if args.assets_dir else runtime / "assets"
    runtime.mkdir(parents=True, exist_ok=True)
    logs_dir = runtime / "logs"
    logs_dir.mkdir(exist_ok=True)
    pg = postgres_bin()
    qemu = prepare_qemu(assets)
    kernel, initramfs = prepare_redis(assets)
    data = runtime / "postgres"
    if not (data / "PG_VERSION").exists():
        subprocess.run(
            [
                str(pg / "initdb.exe"),
                "-D",
                str(data),
                "-U",
                "chronos",
                "--auth=trust",
                "--encoding=UTF8",
                "--locale=C",
            ],
            check=True,
        )
    pg_port, redis_port, api_port = free_port(55432), free_port(56379), free_port(args.port)
    processes, logs = [], []
    stopping = False

    def stop(*_):
        nonlocal stopping
        stopping = True

    signal.signal(signal.SIGINT, stop)
    signal.signal(signal.SIGTERM, stop)

    def launch(command, name, env=None):
        path = logs_dir / f"{name}.log"
        log = path.open("a", encoding="utf-8")
        logs.append(log)
        process = subprocess.Popen(
            command,
            cwd=ROOT,
            env=env,
            stdout=log,
            stderr=subprocess.STDOUT,
            creationflags=subprocess.CREATE_NO_WINDOW,
        )
        processes.append(process)
        return process, path

    try:
        database, log_path = launch(
            [
                str(pg / "postgres.exe"),
                "-D",
                str(data),
                "-p",
                str(pg_port),
                "-h",
                "127.0.0.1",
                "-c",
                "max_connections=100",
                "-c",
                "shared_buffers=128MB",
            ],
            "postgres",
        )
        wait_tcp(pg_port, database, log_path)
        for name in ("chronos", "chronos_test"):
            check = subprocess.run(
                [
                    str(pg / "psql.exe"),
                    "-h",
                    "127.0.0.1",
                    "-p",
                    str(pg_port),
                    "-U",
                    "chronos",
                    "-d",
                    "postgres",
                    "-tAc",
                    f"SELECT 1 FROM pg_database WHERE datname='{name}'",
                ],
                check=True,
                capture_output=True,
                text=True,
            )
            if check.stdout.strip() != "1":
                subprocess.run(
                    [
                        str(pg / "createdb.exe"),
                        "-h",
                        "127.0.0.1",
                        "-p",
                        str(pg_port),
                        "-U",
                        "chronos",
                        name,
                    ],
                    check=True,
                )
        broker, log_path = launch(
            [
                str(qemu),
                "-accel",
                "tcg",
                "-m",
                "384",
                "-smp",
                "2",
                "-display",
                "none",
                "-monitor",
                "none",
                "-serial",
                "stdio",
                "-kernel",
                str(kernel),
                "-initrd",
                str(initramfs),
                "-append",
                "console=ttyS0 rdinit=/init quiet",
                "-netdev",
                f"user,id=n0,hostfwd=tcp:127.0.0.1:{redis_port}-:6379",
                "-device",
                "e1000,netdev=n0",
            ],
            "redis-vm",
        )
        wait_tcp(redis_port, broker, log_path)
        # QEMU opens its forwarding socket before Redis finishes booting.
        import redis

        connection = redis.Redis(host="127.0.0.1", port=redis_port, socket_timeout=2)
        deadline = time.monotonic() + 60
        while time.monotonic() < deadline:
            try:
                if connection.ping():
                    break
            except redis.RedisError:
                time.sleep(0.2)
        else:
            raise RuntimeError(f"Redis did not boot; inspect {log_path}")
        connection.close()
        env = {
            **os.environ,
            "CF_DATABASE_URL": f"postgresql+asyncpg://chronos@127.0.0.1:{pg_port}/chronos",
            "CF_REDIS_URL": f"redis://127.0.0.1:{redis_port}/0",
        }
        application, log_path = launch(
            [sys.executable, str(ROOT / "scripts/local.py"), "--port", str(api_port)],
            "application",
            env,
        )
        wait_tcp(api_port, application, log_path)
        deadline = time.monotonic() + 30
        while time.monotonic() < deadline:
            try:
                with urllib.request.urlopen(f"http://127.0.0.1:{api_port}/health/ready", timeout=2):
                    break
            except OSError:
                time.sleep(0.2)
        else:
            raise RuntimeError(f"API not ready; inspect {log_path}")
        print(f"ChronosFlow is ready: http://127.0.0.1:{api_port}", flush=True)
        print(
            f"Test database: postgresql+asyncpg://chronos@127.0.0.1:{pg_port}/chronos_test",
            flush=True,
        )
        print(f"Test Redis: redis://127.0.0.1:{redis_port}/15", flush=True)
        print(f"Runtime and logs: {runtime}. Press Ctrl+C to stop this isolated demo.", flush=True)
        while not stopping:
            if any(p.poll() is not None for p in processes):
                raise RuntimeError(f"A service exited; inspect {logs_dir}")
            time.sleep(0.5)
    finally:
        # Stop the supervisor and its descendants first, then the owned data services.
        for process in reversed(processes):
            if process.poll() is None:
                subprocess.run(
                    ["taskkill", "/PID", str(process.pid), "/T", "/F"],
                    stdout=subprocess.DEVNULL,
                    stderr=subprocess.DEVNULL,
                    check=False,
                )
            process.wait(timeout=10)
        for log in logs:
            log.close()


if __name__ == "__main__":
    main()
