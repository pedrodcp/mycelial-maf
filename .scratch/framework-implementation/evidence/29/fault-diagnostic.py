"""Report bounded fault codes only in the synthetic installed planning fixture."""

import re
import runpy
import traceback

from mycelial.services.settings import ServiceFault

original_init = ServiceFault.__init__


def report_fault(self, code, *args, **kwargs):
    """Report only bounded service codes and function names without private values."""
    if isinstance(code, str) and re.fullmatch("[a-z_]{1,64}", code):
        caller = traceback.extract_stack(limit=2)[0].name
        print("FAULT_DIAGNOSTIC", code, caller, flush=True)
    original_init(self, code, *args, **kwargs)


ServiceFault.__init__ = report_fault
runpy.run_path(".scratch/framework-implementation/evidence/22/run-pytest.py", run_name="__main__")
