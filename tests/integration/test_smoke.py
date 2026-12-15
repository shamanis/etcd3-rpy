"""Smoke test: the etcd container from the fixture answers."""

import json
import urllib.request

import pytest

pytestmark = pytest.mark.integration


def test_etcd_answers_health_check(etcd_url: str) -> None:
    with urllib.request.urlopen(f"{etcd_url}/health", timeout=10) as response:
        body = json.load(response)
    assert body["health"] == "true"
