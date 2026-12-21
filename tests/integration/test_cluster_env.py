"""Smoke checks of the cluster test environment itself: three etcd
containers answer, the JSON gateway sees every member, and a member
restarted from its data directory returns to the list. Nothing here
imports the library under test."""

import json
import urllib.request

import pytest

pytestmark = pytest.mark.integration


def test_every_member_answers_health(cluster_urls: list[str]) -> None:
    for url in cluster_urls:
        with urllib.request.urlopen(f"{url}/health", timeout=5) as response:
            assert b"true" in response.read(), url


def test_the_gateway_lists_the_three_members(cluster_urls: list[str]) -> None:
    request = urllib.request.Request(
        f"{cluster_urls[0]}/v3/cluster/member/list",
        data=b"{}",
        headers={"Content-Type": "application/json"},
    )
    with urllib.request.urlopen(request, timeout=5) as response:
        members = json.load(response)["members"]
    assert len(members) == 3
    assert all(member["name"] for member in members)
    assert all(len(member["clientURLs"]) == 1 for member in members)


def test_a_restarted_member_returns_to_the_list(own_cluster) -> None:  # type: ignore[no-untyped-def]
    own_cluster.stop("o1")
    own_cluster.restart("o1")
    members = own_cluster.member_list()
    assert len(members) == 3
    assert all(member["name"] for member in members)
