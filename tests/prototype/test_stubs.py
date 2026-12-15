"""The generated stubs describe the Python API only: the runtime stays an
implementation detail invisible to typing."""

from pathlib import Path


def test_stubs_do_not_leak_the_runtime() -> None:
    stub = Path(__file__).parents[2] / "python" / "etcd3_rpy" / "_native" / "__init__.pyi"
    assert stub.exists(), f"stub not found at {stub}"
    assert "tokio" not in stub.read_text().lower(), "the stub mentions tokio"
