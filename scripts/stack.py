"""Manage the project's Docker stack: uv run --no-dev python scripts/stack.py up."""

import argparse
import os
import shutil
import subprocess
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("command", choices=["up", "down", "ps", "logs", "restart", "config"])
    parser.add_argument("arguments", nargs=argparse.REMAINDER, help="Additional Compose arguments")
    args = parser.parse_args()
    docker = shutil.which("docker")
    if not docker:
        parser.exit(1, "Docker with Compose is required. Install it and start Docker Engine.\n")
    if args.command == "up":
        try:
            with (ROOT / ".env").open("x") as output:
                output.write((ROOT / ".env.example").read_text())
        except FileExistsError:
            pass
    arguments = args.arguments or (["--build", "-d", "--wait"] if args.command == "up" else [])
    command = [
        docker,
        "compose",
        "-p",
        os.getenv("COMPOSE_PROJECT_NAME", "powerbank-hw"),
        args.command,
        *arguments,
    ]
    try:
        return subprocess.run(command, cwd=ROOT, check=False).returncode
    except KeyboardInterrupt:
        return 130


if __name__ == "__main__":
    raise SystemExit(main())
