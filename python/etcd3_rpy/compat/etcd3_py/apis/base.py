"""The shared base of the API mixins."""

from collections.abc import Callable
from typing import Any

__all__ = ["BaseAPI"]


class BaseAPI:
    """The mixins' base: declares the transport hooks and attributes
    the composed client provides. The bodies live on BaseClient (the
    sync forms) and AioClient (the coroutine forms)."""

    timeout: "float | None"
    token: "str | None"

    def _run(self, fn: "Callable[[Any], Any]") -> Any:
        raise NotImplementedError

    def _run_decode(self, fn: "Callable[[Any], Any]", build: "Callable[[Any], Any]") -> Any:
        raise NotImplementedError

    def _run_with_header(
        self, fn: "Callable[[Any], Any]", build: "Callable[[Any, dict[str, Any]], Any]"
    ) -> Any:
        raise NotImplementedError

    def _refresh_header(self) -> "dict[str, Any]":
        raise NotImplementedError

    def _translate(self, exc: Exception) -> Exception:
        raise NotImplementedError
