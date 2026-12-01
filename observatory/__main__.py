"""Run the observatory HTTP service with Python's standard library."""

from argparse import ArgumentParser
import logging
import os
from pathlib import Path
import signal
import threading

from .http import INFLIGHT_BYTES, MAX_BODY_BYTES, MAX_WORKERS, make_server
from .storage import ObservatoryStore

DEFAULT_STORAGE_BYTES = 20 * 1024**3


def main() -> None:
    parser = ArgumentParser(description="Universe Observatory HTTP service")
    parser.add_argument("--host", default=os.environ.get("OBS_HOST", "0.0.0.0"))
    parser.add_argument("--port", type=int, default=os.environ.get("OBS_PORT", "8000"))
    parser.add_argument("--data-dir", type=Path, default=os.environ.get("OBS_DATA_DIR", "data"))
    parser.add_argument(
        "--storage-bytes", type=int, default=os.environ.get("OBS_STORAGE_BYTES", DEFAULT_STORAGE_BYTES)
    )
    parser.add_argument("--max-workers", type=int, default=os.environ.get("OBS_MAX_WORKERS", MAX_WORKERS))
    parser.add_argument(
        "--max-body-bytes", type=int, default=os.environ.get("OBS_MAX_BODY_BYTES", MAX_BODY_BYTES)
    )
    parser.add_argument(
        "--inflight-bytes", type=int, default=os.environ.get("OBS_INFLIGHT_BYTES", INFLIGHT_BYTES)
    )
    options = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")

    if not 0 <= options.port <= 65535:
        parser.error("--port must be between 0 and 65535")
    store = ObservatoryStore(options.data_dir, options.storage_bytes)
    try:
        with make_server(
            store, options.host, options.port, max_workers=options.max_workers,
            max_body_bytes=options.max_body_bytes, inflight_bytes=options.inflight_bytes,
        ) as server:
            # shutdown() must run on a different thread from serve_forever().
            def stop(_signal, _frame):
                threading.Thread(target=server.shutdown, daemon=True).start()

            signal.signal(signal.SIGTERM, stop)
            host, port = server.server_address[:2]
            logging.info("Observatory HTTP listening on %s:%d", host, port)
            try:
                server.serve_forever(poll_interval=0.2)
            except KeyboardInterrupt:
                pass
    finally:
        store.close()


if __name__ == "__main__":
    main()
