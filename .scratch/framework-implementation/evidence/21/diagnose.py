"""Print only safe planning fault codes during a bounded diagnostic test run."""

import sys
from pathlib import Path

import pytest

from mycelial.services.settings import ServiceFault

sys.path.insert(0, str(Path(__file__).resolve().parents[4]))


def trace(frame, event, value):
    if not frame.f_code.co_filename.endswith('/services/planning.py'):
        return None
    if event == 'exception' and isinstance(value[1], ServiceFault):
        print('PLANNING_FAULT', frame.f_code.co_name, frame.f_lineno, value[1].code, flush=True)
    return trace


sys.settrace(trace)
raise SystemExit(pytest.main(sys.argv[1:]))
