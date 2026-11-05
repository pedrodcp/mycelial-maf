"""Record native build dependencies without hostnames, local paths or secrets."""

from __future__ import annotations

import json
import platform
import ssl
import sysconfig

from cryptography.hazmat.backends.openssl.backend import backend
from psycopg import pq


def main() -> None:
    """Report actual installed libraries; a missing native driver fails the command."""
    print(
        json.dumps(
            {
                "python": platform.python_version(),
                "implementation": platform.python_implementation(),
                "gilDisabled": bool(sysconfig.get_config_var("Py_GIL_DISABLED")),
                "operatingSystem": platform.system(),
                "kernelRelease": platform.release(),
                "architecture": platform.machine(),
                "interpreterOpenSSL": ssl.OPENSSL_VERSION,
                "cryptographyOpenSSL": backend.openssl_version_text(),
                "libpqVersion": pq.version(),
                "psycopgImplementation": pq.__impl__,
            },
            indent=2,
        )
    )


if __name__ == "__main__":
    main()
