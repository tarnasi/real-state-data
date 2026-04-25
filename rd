#!/usr/bin/env python3
"""
Real Data CLI - management, testing, and debugging tool.

Usage:
    python rd.py --help
    python rd.py run producer --file data/raw/transactions.csv --limit 1000
    python rd.py run consumer
    python rd.py run verify
    python rd.py run all --file data/raw/transactions.csv --delay 0.01
"""

from __future__ import annotations

import subprocess
import sys
from pathlib import Path

import click


ROOT_DIR = Path(__file__).resolve().parent
APP_DIR = ROOT_DIR / "app"


def _run_python_script(script_name: str, args: list[str] | None = None) -> None:
    """Run an app script with the same Python interpreter running this CLI."""
    script_path = APP_DIR / script_name
    if not script_path.exists():
        raise click.ClickException(f"Script not found: {script_path}")

    cmd = [sys.executable, str(script_path)]
    if args:
        cmd.extend(args)

    click.echo(f"[run] {' '.join(cmd)}")
    result = subprocess.run(cmd, cwd=str(ROOT_DIR), check=False)
    if result.returncode != 0:
        raise click.ClickException(f"Command failed with exit code {result.returncode}: {script_name}")


def _run_producer(
    file: str,
    delay: float,
    batch: int,
    topic: str,
    broker: str,
    limit: int | None,
) -> None:
    args = [
        "--file",
        file,
        "--delay",
        str(delay),
        "--batch",
        str(batch),
        "--topic",
        topic,
        "--broker",
        broker,
    ]
    if limit is not None:
        args.extend(["--limit", str(limit)])
    _run_python_script("producer.py", args)


def _run_consumer() -> None:
    _run_python_script("consumer.py")


def _run_verify() -> None:
    _run_python_script("verify.py")


@click.group()
@click.version_option("2.0.0", prog_name="rd")
def cli() -> None:
    """Real Data CLI - run producer, consumer, and verification scripts."""


@cli.command()
@click.argument(
    "target", type=click.Choice(["producer", "consumer", "verify", "all"], case_sensitive=False)
)
@click.option("--file", "file_", default="data/raw/transactions.csv", show_default=True, help="CSV file path for producer.")
@click.option("--delay", default=0.0, show_default=True, type=float, help="Delay between producer messages in seconds.")
@click.option("--batch", default=500, show_default=True, type=int, help="Producer progress log interval in rows.")
@click.option("--topic", default="listings", show_default=True, help="Kafka topic for producer.")
@click.option("--broker", default="localhost:29092", show_default=True, help="Kafka broker address for producer.")
@click.option("--limit", default=None, type=int, help="Optional max rows to publish in producer.")
def run(target: str, file_: str, delay: float, batch: int, topic: str, broker: str, limit: int | None) -> None:
    """Run one pipeline component or all components."""
    selected = target.lower()

    if selected == "producer":
        _run_producer(file_, delay, batch, topic, broker, limit)
        return

    if selected == "consumer":
        _run_consumer()
        return

    if selected == "verify":
        _run_verify()
        return

    # all: producer then verify. Consumer is long-running, so it is not auto-started.
    click.echo("[info] Running full non-blocking flow: producer -> verify")
    _run_producer(file_, delay, batch, topic, broker, limit)
    _run_verify()


if __name__ == "__main__":
    cli()
