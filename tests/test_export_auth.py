import json
from unittest.mock import Mock

import pytest
import requests

from target_api.target import TargetApi


@pytest.fixture
def export(tmp_path, monkeypatch, request):
    monkeypatch.setenv("BASE_URL", "https://cbx1.test/")
    config = tmp_path / "config.json"
    batch = getattr(request, "param", True)
    config.write_text(json.dumps({"OrgId": "org", "Code": "key", "batch_size": 1, "process_as_batch": batch}))
    target = TargetApi(config=[str(config)], validate_config=False)
    target._process_schema_message({
        "type": "SCHEMA",
        "stream": "contacts",
        "schema": {"type": "object", "properties": {"lookupKey": {"type": "string"}}},
        "key_properties": [],
    })
    login = Mock(side_effect=[response(200, sessionToken=token, maxAge=3600) for token in ("old", "new")])
    monkeypatch.setattr(requests, "get", login)
    sent = []
    replies = []

    def send(**kwargs):
        sent.append((kwargs["headers"]["Authorization"], kwargs["data"]))
        return replies.pop(0)

    monkeypatch.setattr(requests, "request", send)
    return target.get_sink("contacts"), login, sent, replies


def response(status, **data):
    result = requests.Response()
    result.status_code = status
    result._content = json.dumps({"data": data}).encode()
    return result


def test_401_replays_same_batch_once_and_reuses_new_token(export):
    sink, login, sent, replies = export
    replies.append(response(401))
    replies.extend(response(200, results=[{"lookupKey": key, "status": "SUCCESS"}]) for key in ("a", "b"))
    sink.process_batch({"records": [{"lookupKey": "a"}, {"lookupKey": "b"}]})
    assert [token for token, _ in sent] == ["Bearer old", "Bearer new", "Bearer new"]
    assert sent[0][1] == sent[1][1] != sent[2][1]
    assert login.call_count == 2
    assert sink.latest_state["summary"]["contacts"]["success"] == 2


@pytest.mark.parametrize("login_fails", [True, False])
def test_failed_auth_stops_before_next_batch(export, login_fails):
    sink, login, sent, replies = export
    if login_fails:
        login.side_effect = [response(200, sessionToken="old", maxAge=3600), response(401)]
    replies.extend([response(401), response(401)])
    with pytest.raises(SystemExit) as error:
        sink.process_batch({"records": [{"lookupKey": "a"}, {"lookupKey": "b"}]})
    assert error.value.code
    assert login.call_count == 2
    assert len(sent) == (1 if login_fails else 2)
    assert not sink.latest_state["bookmarks"]["contacts"]


@pytest.mark.parametrize("export", [False], indirect=True)
def test_second_401_stops_record_export(export):
    sink, login, sent, replies = export
    replies.extend([response(401), response(401)])
    with pytest.raises(SystemExit, match="401"):
        sink.process_record({"lookupKey": "a"}, {})
    assert len(sent) == login.call_count == 2
    assert not sink.latest_state["bookmarks"]["contacts"]


def test_forbidden_does_not_trigger_login_retry(export):
    sink, login, sent, replies = export
    replies.append(response(403))
    sink.process_batch({"records": [{"lookupKey": "a"}]})
    assert len(sent) == login.call_count == 1
    assert sink.latest_state["summary"]["contacts"]["fail"] == 1


@pytest.mark.parametrize(
    "failure, expected",
    [
        (response(401), "HTTP 401"),
        (response(503), "HTTP 503"),
        (requests.Timeout("timeout at https://cbx1.test/?code=secret-key"), "Timeout"),
        (response(200, sessionToken="", maxAge=3600), "invalid token response"),
        (response(200, maxAge=3600), "invalid token response"),
    ],
)
def test_login_error_reports_safe_reason_only(export, failure, expected, caplog):
    sink, login, sent, _ = export
    if isinstance(failure, requests.Response):
        failure.url = "https://cbx1.test/api/g/v1/auth/tokens?code=secret-key"
    login.side_effect = [failure]
    with pytest.raises(SystemExit) as error:
        sink.process_batch({"records": [{"lookupKey": "a"}]})
    assert expected in str(error.value)
    assert "secret-key" not in str(error.value) + caplog.text
    assert error.value.__cause__ is None
    assert error.value.__suppress_context__
    assert not sent
