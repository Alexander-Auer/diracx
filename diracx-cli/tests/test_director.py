"""``dirac director`` and ``dirac pilots``.

The tests marked with ``with_cli_login`` run against the demo cluster, like
the other CLI tests. The others replace the API client with a recording
fake, to check what the commands ask for and how they show the answer.
"""

from __future__ import annotations

import json

import pytest

from diracx import cli

QUEUE = {
    "name": "htcondor-test",
    "site": "LCG.HTCondorTest.nl",
    "group": "campus",
    "vo": "diracAdmin",
    "modes": ["pilot", "push"],
    "limits": {"max_total": 6, "max_waiting": 3, "max_per_cycle": 2},
    "backend_kind": "htcondor-ce",
    "ce": "127.0.0.1:9619",
    "dry_run": False,
    "backed_off": True,
    "backoff_remaining": 2,
    "consecutive_failures": 1,
    "last_error": "ResourceUnavailableError: down",
    "last_cycle": None,
    "counts": {"Running": 2, "Submitted": 1},
}
SUBMISSION = {
    "Kind": "pilot",
    "Queue": "htcondor-test",
    "JobID": None,
    "PilotStamp": "55ca631b",
    "HandleKey": "htcondor-ce:127.0.0.1%3A9619:6.0",
    "Status": "Running",
}


class _Model(dict):
    def as_dict(self):
        return dict(self)


class FakeDirector:
    def __init__(self, calls):
        self.calls = calls

    async def queues(self):
        self.calls.append(("queues", None, {}))
        return [_Model(QUEUE)]

    async def search_submissions(self, body, *, cls, **kwargs):
        self.calls.append(("search", json.loads(body.read()), kwargs))
        return cls(None, [SUBMISSION], {"Content-Range": "submissions 0-0/1"})

    async def summarize_submissions(self, body):
        self.calls.append(("summary", json.loads(body.read()), {}))
        return [{"Queue": "htcondor-test", "Status": "Running", "count": 2}]


class FakePilots:
    def __init__(self, calls):
        self.calls = calls

    async def search(self, *, cls, **kwargs):
        self.calls.append(("pilots.search", None, kwargs))
        return cls(None, [{"PilotStamp": "55ca631b", "Status": "Done"}], {})

    async def summary(self, **kwargs):
        self.calls.append(("pilots.summary", None, kwargs))
        return [{"GridSite": "LCG.HTCondorTest.nl", "Status": "Done", "count": 3}]


@pytest.fixture
def api(monkeypatch):
    """Replace the API client of both command groups; return the calls made."""
    from diracx.core.preferences import get_diracx_preferences

    monkeypatch.setenv("DIRACX_URL", "https://diracx.test.invalid")
    get_diracx_preferences.cache_clear()
    calls: list = []

    class FakeClient:
        async def __aenter__(self):
            self.director = FakeDirector(calls)
            self.pilots = FakePilots(calls)
            return self

        async def __aexit__(self, *exc):
            return False

    monkeypatch.setattr(cli.director, "AsyncDiracClient", FakeClient)
    monkeypatch.setattr(cli.pilots, "AsyncDiracClient", FakeClient)
    yield calls
    get_diracx_preferences.cache_clear()


async def test_queues_prints_json_when_not_a_terminal(api, capfd):
    await cli.director.queues()
    out = json.loads(capfd.readouterr().out)
    assert out == [QUEUE]


async def test_queues_as_a_table(api, capfd, monkeypatch):
    monkeypatch.setenv("DIRACX_OUTPUT_FORMAT", "RICH")
    monkeypatch.setenv("COLUMNS", "200")
    from diracx.core.preferences import get_diracx_preferences

    get_diracx_preferences.cache_clear()
    try:
        await cli.director.queues()
    finally:
        get_diracx_preferences.cache_clear()
    out = capfd.readouterr().out
    assert "htcondor-test" in out
    assert "127.0.0.1:9619 (htcondor-ce)" in out
    assert "6/3/2" in out
    assert "2 cycle(s): ResourceUnavailableError: down" in out
    assert "Running=2 Submitted=1" in out


async def test_submissions_filters_by_queue_and_mode(api, capfd):
    await cli.director.submissions(
        queue="htcondor-test", mode="pilot", condition=["Status eq Running"], per_page=5
    )
    [(name, body, kwargs)] = api
    assert name == "search"
    assert body["search"] == [
        {"parameter": "Status", "operator": "eq", "value": "Running"},
        {"parameter": "Queue", "operator": "eq", "value": "htcondor-test"},
        {"parameter": "Kind", "operator": "eq", "value": "pilot"},
    ]
    assert "HandleKey" in body["parameters"]
    assert kwargs == {"page": 1, "per_page": 5}
    assert json.loads(capfd.readouterr().out) == [SUBMISSION]


async def test_submissions_all_columns(api, capfd):
    await cli.director.submissions(all=True)
    [(_, body, _)] = api
    assert "parameters" not in body


async def test_summary_groups_by_queue_kind_and_status(api, capfd):
    await cli.director.summary()
    [(name, body, _)] = api
    assert body == {"grouping": ["Queue", "Kind", "Status"], "search": []}
    assert json.loads(capfd.readouterr().out)[0]["count"] == 2


async def test_pilots_search_and_summary(api, capfd):
    await cli.pilots.search(condition=["Status eq Done"])
    await cli.pilots.summary(group_by=["Status"])
    (_, _, search), (_, _, summary) = api
    assert search["search"] == [
        {"parameter": "Status", "operator": "eq", "value": "Done"}
    ]
    assert "PilotStamp" in search["parameters"]
    assert summary == {"grouping": ["Status"], "search": []}
    out = capfd.readouterr().out
    assert "55ca631b" in out
    assert "LCG.HTCondorTest.nl" in out


async def test_director_against_the_demo(with_cli_login, capfd):
    await cli.director.queues()
    assert isinstance(json.loads(capfd.readouterr().out), list)
    await cli.director.submissions()
    assert isinstance(json.loads(capfd.readouterr().out), list)
    await cli.director.summary()
    assert isinstance(json.loads(capfd.readouterr().out), list)


async def test_pilots_against_the_demo(with_cli_login, capfd):
    await cli.pilots.search()
    assert isinstance(json.loads(capfd.readouterr().out), list)
    await cli.pilots.summary()
    assert isinstance(json.loads(capfd.readouterr().out), list)
