"""`ic` command-line entry point.

  ic serve [--host 0.0.0.0 --port 8000]   API server
  ic worker                               job worker (pulls from the Postgres queue)
  ic migrate                              apply DB migrations
  ic committee TSLA                       run Stage 1 once, print JSON
  ic pipeline TSLA                        run committee + debate once, print JSON
"""
from __future__ import annotations

import argparse
import asyncio
import json
import sys


def _serve(args: argparse.Namespace) -> None:
    import uvicorn

    uvicorn.run("ic.api.app:app", host=args.host, port=args.port, reload=args.reload,
                proxy_headers=True, forwarded_allow_ips="*")


def _worker(_: argparse.Namespace) -> None:
    from ic.jobs.worker import main as worker_main

    worker_main()


def _migrate(_: argparse.Namespace) -> None:
    from ic.config import get_settings
    from ic.db.migrate import upgrade_head

    upgrade_head(get_settings().database_url)
    print("Database is at head.")


def _run_once(args: argparse.Namespace) -> None:
    from ic.agents import run_committee, run_pipeline
    from ic.config import get_settings
    from ic.log import configure_logging
    from ic.market import init_market

    s = get_settings()
    configure_logging(s)

    async def main() -> None:
        market = init_market(s)
        try:
            async def show(node: str, _update: dict) -> None:
                print(f"  ✓ {node}", file=sys.stderr)

            fn = run_committee if args.cmd == "committee" else run_pipeline
            result = await fn(args.ticker.upper(), on_event=show)
            print(json.dumps(result.model_dump(), indent=2))
        finally:
            await market.close()

    asyncio.run(main())


def main(argv: list[str] | None = None) -> None:
    p = argparse.ArgumentParser(prog="ic", description="Investment Committee backend")
    sub = p.add_subparsers(dest="cmd", required=True)

    sp = sub.add_parser("serve", help="run the API server")
    sp.add_argument("--host", default="127.0.0.1")
    sp.add_argument("--port", type=int, default=8000)
    sp.add_argument("--reload", action="store_true")
    sp.set_defaults(fn=_serve)

    sub.add_parser("worker", help="run a job worker").set_defaults(fn=_worker)
    sub.add_parser("migrate", help="apply database migrations").set_defaults(fn=_migrate)
    for name in ("committee", "pipeline"):
        rp = sub.add_parser(name, help=f"run the {name} once and print JSON")
        rp.add_argument("ticker")
        rp.set_defaults(fn=_run_once)

    args = p.parse_args(argv)
    args.fn(args)


if __name__ == "__main__":
    main()
