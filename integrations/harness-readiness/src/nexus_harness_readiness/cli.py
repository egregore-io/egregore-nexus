"""Explicit operator CLI; no installation hooks, activation, daemon launch, or token discovery."""
import argparse
import asyncio
import json
from pathlib import Path
import signal
import sys

from egregore.nexus import NexusError

from .config import Config


def _unique_object(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError('duplicate configuration key')
        result[key] = value
    return result


async def _execute(args, config):
    from egregore.nexus import Nexus
    from .controller import Controller
    from .ledger import Ledger

    ledger = Ledger(args.state)
    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    installed = []
    try:
        for sig in (signal.SIGINT, signal.SIGTERM):
            loop.add_signal_handler(sig, stop.set)
            installed.append(sig)
        # Existing SDK resolves NEXUS_GATEWAY_URL/NEXUS_REST_TOKEN. This tool never reads
        # Nexus homes, copies keys, registers agents, or manufactures an operator identity.
        async with Nexus() as client:
            controller = Controller(client.agents, config, ledger,
                                    notify=lambda item: print(json.dumps(item, separators=(',', ':')), flush=True))
            if args.command == 'once':
                await controller.once()
            else:
                await controller.run(stop)
    finally:
        for sig in installed:
            loop.remove_signal_handler(sig)
        ledger.close()


def main(argv=None):
    parser = argparse.ArgumentParser(description='Optional operator policy for opted-in exited Nexus harnesses.')
    parser.add_argument('command', choices=('once', 'run'))
    parser.add_argument('--config', required=True, type=Path, help='Explicit JSON policy file (max 256 KiB)')
    parser.add_argument('--state', required=True, type=Path, help='Dedicated durable policy SQLite ledger; reuse across runs')
    args = parser.parse_args(argv)
    try:
        with args.config.open('rb') as source:
            data = source.read(262145)
        if len(data) > 262144:
            raise ValueError('configuration exceeds 256 KiB')
        config = Config.parse(json.loads(data, object_pairs_hook=_unique_object))
        asyncio.run(_execute(args, config))
    except (ValueError, OSError, RuntimeError, NexusError) as error:
        # Do not echo paths, raw configuration, bearer values or Gateway/provider error bodies.
        print(json.dumps({'event': 'controller_error', 'kind': type(error).__name__}), file=sys.stderr)
        return 1
    return 0
