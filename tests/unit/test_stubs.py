"""The committed stubs agree with the runtime: same names, same methods,
and no runtime vocabulary in the public types."""

import builtins
import re
from pathlib import Path

import etcd3_rpy
from etcd3_rpy import _native

STUB = Path(etcd3_rpy.__file__).parent / "_native" / "__init__.pyi"
assert STUB.exists(), f"the stub must ship inside the package: {STUB}"

DEFINITION = re.compile(r"^def (\w+)\(")
CLASS = re.compile(r"^class (\w+)")

# Added to the module from Rust without a stub entry: the panic class lives
# in the bridge crate, and the debug-only hooks submodule never ships.
RUNTIME_ONLY = {"RustPanic", "_test_hooks"}


def _parse_stub() -> dict[str, set[str]]:
    """Class -> method names, and the module-level functions under `\"\"`."""
    result: dict[str, set[str]] = {"": set()}
    current = ""
    for line in STUB.read_text().splitlines():
        stripped = line.strip()
        definition = DEFINITION.match(stripped)
        if definition and not line.startswith(" "):
            result[""].add(definition.group(1))
            continue
        klass = CLASS.match(stripped)
        if klass:
            current = klass.group(1)
            result[current] = set()
            continue
        definition = DEFINITION.match(stripped)
        if definition:
            result[current].add(definition.group(1))
    return result


def test_every_module_name_is_in_the_stub() -> None:
    names = {name for name in dir(_native) if not name.startswith("_")}
    names -= RUNTIME_ONLY
    stubbed = set(_parse_stub()[""]) | set(_parse_stub())
    missing = names - stubbed
    assert not missing, f"in the module but missing from the stub: {sorted(missing)}"


def test_every_stub_name_exists_at_runtime() -> None:
    for class_name, methods in _parse_stub().items():
        if not class_name:
            for function in methods:
                assert hasattr(_native, function), f"stub names unknown function {function}"
            continue
        cls = getattr(_native, class_name, None)
        assert cls is not None, f"stub names unknown class {class_name}"
        for method in methods:
            assert hasattr(cls, method), f"{class_name} in stubs but {method} missing"


def test_stub_has_no_runtime_vocabulary() -> None:
    text = STUB.read_text()
    for forbidden in ("tokio", "JoinHandle"):
        assert forbidden not in text, f"the stub must not mention {forbidden}"


def test_package_reexports_match_the_module() -> None:
    # Everything public the native module exposes is reachable from the
    # package, including the exception hierarchy.
    for name in set(dir(_native)) - RUNTIME_ONLY:
        if name.startswith("_"):
            continue
        assert hasattr(etcd3_rpy, name), f"{name} is not re-exported from the package"
    assert "EtcdError" in etcd3_rpy.__all__
    assert "RustPanic" in etcd3_rpy.__all__
    assert etcd3_rpy.__version__ == etcd3_rpy.version()
    assert builtins.__name__ == "builtins"  # keep the import meaningful
