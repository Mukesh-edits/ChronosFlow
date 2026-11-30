"""Supervise the API and independent worker processes without Docker."""

import argparse
import os
import signal
import subprocess
import sys
import time
from pathlib import Path

from dotenv import load_dotenv


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--port", type=int, default=8000)
    parser.add_argument("--workers", type=int, default=3)
    args = parser.parse_args()
    root = Path(__file__).resolve().parents[1]
    os.chdir(root)
    load_dotenv(root / ".env")
    env = os.environ.copy()
    env.setdefault("CF_ENABLE_CHAOS", "true")
    processes = []
    stopping = False

    def stop(*_):
        nonlocal stopping
        stopping = True

    signal.signal(signal.SIGINT, stop)
    signal.signal(signal.SIGTERM, stop)
    try:
        processes.append(
            subprocess.Popen(
                [
                    sys.executable,
                    "-m",
                    "uvicorn",
                    "backend.api:app",
                    "--host",
                    "127.0.0.1",
                    "--port",
                    str(args.port),
                ],
                env=env,
            )
        )
        for index in range(args.workers):
            worker_env = {**env, "CF_WORKER_ID": f"worker-{index + 1}"}
            processes.append(
                subprocess.Popen([sys.executable, "-m", "backend.worker"], env=worker_env)
            )
        print(f"ChronosFlow dashboard: http://127.0.0.1:{args.port}", flush=True)
        print(
            "Crashed workers stay down for the demo. Restart this command to restore the fleet.",
            flush=True,
        )
        while not stopping:
            if processes[0].poll() is not None:
                raise RuntimeError(f"API exited with code {processes[0].returncode}")
            time.sleep(0.5)
    finally:
        for process in processes:
            if process.poll() is None:
                process.terminate()
        for process in processes:
            try:
                process.wait(timeout=10)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait()


if __name__ == "__main__":
    main()
