"""Report physical pressure from the PostgreSQL node using a narrow monitor role."""

from __future__ import annotations

import argparse
import math
import shutil
import sys
import time
from pathlib import Path

from mycelial.services.database import create_pool
from mycelial.services.operator import report_disk_usage
from mycelial.services.settings import ServiceFault, load_database_settings


def main() -> int:
    """Sample every ten seconds; never substitute cached or client-node disk evidence."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--database", type=Path, required=True)
    parser.add_argument("--filesystem", type=Path, action="append", required=True)
    args = parser.parse_args()
    if any(not path.is_absolute() or not path.is_dir() for path in args.filesystem):
        parser.error("Filesystems must be absolute existing directories on the PostgreSQL node.")
    engine = None
    try:
        engine = create_pool(load_database_settings(args.database), 1, control=False)
        while True:
            percentages = []
            for path in args.filesystem:
                usage = shutil.disk_usage(path)
                # Include reserved/unavailable blocks in admission pressure.
                percentages.append(math.ceil(100 * (usage.total - usage.free) / usage.total))
            report_disk_usage(engine, max(percentages))
            time.sleep(10)
    except KeyboardInterrupt:
        return 130
    except OSError, ServiceFault:
        print("Storage monitor unavailable; ordinary admission will close.", file=sys.stderr)
        return 7
    finally:
        if engine is not None:
            engine.dispose()


if __name__ == "__main__":
    raise SystemExit(main())
