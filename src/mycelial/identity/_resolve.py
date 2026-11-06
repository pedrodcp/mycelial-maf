"""Resolve only a public endpoint hostname in a disposable, credential-free process."""

from __future__ import annotations

import ipaddress
import json
import socket
import sys


def main() -> int:
    """Return at most sixteen numeric addresses; the parent owns the kill deadline."""
    try:
        if len(sys.argv) != 3 or len(sys.argv[1]) > 253:
            return 1
        port = int(sys.argv[2])
        if not 0 < port <= 65535:
            return 1
        records = socket.getaddrinfo(
            sys.argv[1], port, type=socket.SOCK_STREAM, proto=socket.IPPROTO_TCP
        )
        addresses = []
        for record in records:
            address = str(ipaddress.ip_address(record[4][0]))
            if "%" in address:
                continue
            if address not in addresses:
                addresses.append(address)
            if len(addresses) == 16:
                break
        if not addresses:
            return 1
        print(json.dumps({"addresses": addresses}))
        return 0
    except OSError, ValueError:
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
