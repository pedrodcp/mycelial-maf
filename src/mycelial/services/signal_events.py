"""Constrain custom events to finite operator-registered, non-sensitive signals.

The source owner is responsible for choosing non-sensitive signal constants.
Content belongs behind separately authorised retained artifact references; an
identifier in an event never grants read, disclosure or execution authority.
"""

from __future__ import annotations

from typing import Any

import rfc8785

from mycelial.services.settings import ServiceFault


def validate_signal_source(schema: Any) -> None:
    """Reject open-ended content schemas before provisioning or receiving a signal.

    A finite enum/const remains general-purpose while preventing a publisher from
    attaching arbitrary new raw values. Ordinary schema validation still applies
    to the installed schema and each submitted signal.
    """
    if (
        not isinstance(schema, dict)
        or set(schema) - {"enum", "const", "$schema", "title", "description"}
        or ("enum" in schema) == ("const" in schema)
    ):
        raise ServiceFault("invalid_event_signal", 400)
    try:
        if len(rfc8785.dumps(schema)) > 65536:
            raise ServiceFault("payload_too_large", 413)
    except ValueError, TypeError:
        raise ServiceFault("invalid_event_signal", 400) from None
