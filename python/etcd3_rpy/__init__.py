"""Async-first Python client for etcd with a Rust core.

Early development: the package exposes the version only; the full API
lands with the async bridge.

>>> import etcd3_rpy
>>> etcd3_rpy.__version__
'0.0.0'
"""

from etcd3_rpy._native import version as version

__all__ = ["__version__", "version"]

__version__ = version()
