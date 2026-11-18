"""Mycelial's general-purpose SDK package; runtime features arrive in later tickets."""

from mycelial._lazy_formats import install as _install_lazy_formats
from mycelial.security import install_legacy_jose_guard

install_legacy_jose_guard()
_install_lazy_formats()
