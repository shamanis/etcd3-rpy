"""Unit tests for the package surface available in the skeleton."""

import etcd3_rpy


def test_version_is_exposed() -> None:
    assert etcd3_rpy.__version__ == "0.1.0"
    assert etcd3_rpy.version() == "0.1.0"
