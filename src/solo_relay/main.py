"""Command line entrypoint: ``python -m solo_relay.main --role relay|receiver``."""

from __future__ import annotations

import argparse
import asyncio
import logging
import sys

from .common import RuntimeConfig


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(prog="solo_relay", description="Capture-chunk relay and receivers")
    p.add_argument("--role", choices=["relay", "receiver"], default=None)
    p.add_argument("--host", default=None)
    p.add_argument("--port", type=int, default=None)
    p.add_argument("--data-dir", default=None)
    p.add_argument("--name", default=None, help="receiver name: index or cold")
    p.add_argument("--log-level", default="INFO")
    return p


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    role = args.role or ("receiver" if "--name" in sys.argv or args.name else "relay")

    logging.basicConfig(
        level=getattr(logging, args.log_level.upper(), logging.INFO),
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
        stream=sys.stderr,
    )

    cfg = RuntimeConfig.from_env(role)
    if args.host:
        cfg.host = args.host
    if args.port:
        cfg.port = args.port
    if args.data_dir:
        cfg.data_dir = args.data_dir
    if args.name:
        cfg.receiver_name = args.name
        if role == "receiver" and cfg.port == 8080:
            cfg.port = 8081 if args.name == "index" else 8082

    if role == "relay":
        from .relay import run_relay

        asyncio.run(run_relay(cfg))
    else:
        from .receiver import run_receiver

        asyncio.run(run_receiver(cfg))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
