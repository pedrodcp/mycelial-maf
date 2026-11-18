"""Synthetic Q7 reference capabilities: ``profile.csv`` and ``checksum.bytes``.

Domain parsing and validation live here, never in ``mycelial``. The modules
``csv_profile``, ``byte_checksum``, ``profile_validator`` and
``checksum_validator`` are standalone (stdlib plus the installed ``mycelial``
SDK), so an operator can install each file as a pinned trusted-process script.
"""
