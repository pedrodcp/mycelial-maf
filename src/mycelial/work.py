"""Share the fixed permission families of versioned peer work messages."""

from types import MappingProxyType

MESSAGE_SCOPES = MappingProxyType(
    {
        "work.request": "peer:work:request",
        "work.withdraw": "peer:work:request",
        "request.decision": "peer:task:report",
        "task.cancel": "peer:task:cancel",
        "task.input": "peer:task:input",
        "task.report": "peer:task:report",
    }
)
