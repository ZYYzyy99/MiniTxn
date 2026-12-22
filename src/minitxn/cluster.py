"""Foreground cluster supervisor, with independent subprocesses."""
import argparse
import signal
import subprocess
import sys
import time
from .config import load_config

def main():
    p = argparse.ArgumentParser()
    p.add_argument("--config", default="config/cluster.json")
    p.add_argument("--data-dir", default="runs/default")
    args = p.parse_args()
    nodes = load_config(args.config)
    children = []
    stopping = False
    def stop(*_):
        nonlocal stopping
        stopping = True
    signal.signal(signal.SIGINT, stop)
    signal.signal(signal.SIGTERM, stop)
    try:
        for node in nodes:
            children.append(subprocess.Popen([sys.executable, "-m", "minitxn.server",
                "--node", node, "--config", args.config, "--data-dir", args.data_dir]))
        while not stopping:
            if any(child.poll() is not None for child in children):
                print("A node exited; shutting down M1 supervisor.", file=sys.stderr)
                return 1
            time.sleep(.1)
        return 0
    finally:
        for child in children:
            if child.poll() is None:
                child.terminate()
        for child in children:
            try:
                child.wait(timeout=3)
            except subprocess.TimeoutExpired:
                child.kill()
                child.wait()

if __name__ == "__main__":
    sys.exit(main())
