"""Tests standard target features using the built-in SDK tests library."""

from __future__ import annotations

import json
import logging
import typing as t

import pytest
import requests
from singer_sdk.exceptions import FatalAPIError, RetriableAPIError

try:
    from singer_sdk.testing import get_target_test_class
except ImportError:
    get_target_test_class = None

from target_api.client import ApiSink
from target_api.sinks import sanitize_record_utf8
from target_api.target import TargetApi

# TODO: Initialize minimal target config
SAMPLE_CONFIG: dict[str, t.Any] = {}


if get_target_test_class:
    # Run standard built-in target tests from SDK versions that expose them:
    StandardTargetTests = get_target_test_class(
        target_class=TargetApi,
        config=SAMPLE_CONFIG,
    )

    class TestTargetApi(StandardTargetTests):  # type: ignore[misc, valid-type]  # noqa: E501
        """Standard Target Tests."""

        @pytest.fixture(scope="class")
        def resource(self):  # noqa: ANN201
            """Generic external resource.

            This fixture is useful for setup and teardown of external resources,
            such output folders, tables, buckets etc. for use during testing.

            Example usage can be found in the SDK samples test suite:
            https://github.com/meltano/sdk/tree/main/tests/samples
            """
            return "resource"


# TODO: Create additional tests as appropriate for your target.


def test_batch_sink_drains_when_full(tmp_path, monkeypatch):
    """Regression coverage for the custom record processing override."""
    config_path = tmp_path / "config.json"
    config_path.write_text(
        json.dumps({"process_as_batch": True, "batch_size": 2, "OrgId": "org-id"})
    )

    target = TargetApi(config=[str(config_path)], validate_config=False)
    drain_calls = []

    def fake_drain_one(sink):
        drain_calls.append((sink.stream_name, sink.current_size))
        draining_status = sink.start_drain()
        assert len(draining_status["records"]) == 2
        sink.mark_drained()

    monkeypatch.setattr(target, "drain_one", fake_drain_one)

    target._process_schema_message(
        {
            "type": "SCHEMA",
            "stream": "contacts",
            "schema": {
                "type": "object",
                "properties": {
                    "sourceRecordId": {"type": ["string", "null"]},
                    "lookupKey": {"type": ["string", "null"]},
                    "source": {"type": ["string", "null"]},
                    "data": {"type": ["string", "null"]},
                },
            },
            "key_properties": [],
        }
    )

    for index in range(2):
        target._process_record_message(
            {
                "type": "RECORD",
                "stream": "contacts",
                "record": {
                    "sourceRecordId": str(index),
                    "lookupKey": f"user-{index}@example.com",
                    "source": "HUBSPOT",
                    "data": "{}",
                },
            }
        )

    assert drain_calls == [("contacts", 2)]


def test_drain_all_drains_active_sinks_sequentially(tmp_path, monkeypatch):
    """Final drain should not process multiple stream sinks concurrently."""
    config_path = tmp_path / "config.json"
    config_path.write_text(
        json.dumps({"process_as_batch": True, "batch_size": 20, "OrgId": "org-id"})
    )

    target = TargetApi(config=[str(config_path)], validate_config=False)
    calls = []

    def fake_drain_all(sinks, parallelism):
        calls.append(([sink.stream_name for sink in sinks], parallelism))

    monkeypatch.setattr(target, "_drain_all", fake_drain_all)
    target._sinks_active = {
        "accounts": t.cast(t.Any, type("Sink", (), {"stream_name": "accounts"})()),
        "contacts": t.cast(t.Any, type("Sink", (), {"stream_name": "contacts"})()),
    }
    monkeypatch.setattr(target, "_write_state_message", lambda state: None)
    monkeypatch.setattr(target, "_reset_max_record_age", lambda: None)

    target.drain_all()

    assert calls == [
        ([], 1),
        (["accounts", "contacts"], 1),
    ]


def test_sanitize_record_utf8_repairs_mojibake(caplog):
    """Mojibake — UTF-8 bytes that were decoded as latin-1 and re-encoded as
    UTF-8 — is salvageable. ftfy reverses it, so the original name reaches
    CBX1 instead of being silently dropped."""
    record = {
        "sourceRecordId": "rec-mojibake",
        "lookupKey": "user@example.com",
        "firstName": "CafÃ©",  # mojibake of "Café"
        "lastName": "MÃ¼ller",  # mojibake of "Müller"
        "data": {
            "company": "Acme",
            "notes": "naÃ¯ve",  # mojibake of "naïve"
        },
    }

    with caplog.at_level(logging.WARNING):
        cleaned = sanitize_record_utf8(record, "contacts", logging.getLogger("test"))

    assert cleaned == {
        "sourceRecordId": "rec-mojibake",
        "lookupKey": "user@example.com",
        "firstName": "Café",
        "lastName": "Müller",
        "data": {
            "company": "Acme",
            "notes": "naïve",
        },
    }
    json.dumps(cleaned).encode("utf-8")

    warnings = [r for r in caplog.records if r.levelno == logging.WARNING]
    assert len(warnings) == 1
    msg = warnings[0].getMessage()
    assert "Repaired" in msg
    assert "firstName" in msg
    assert "lastName" in msg
    assert "data.notes" in msg


def test_sanitize_record_utf8_repairs_lone_surrogates(caplog):
    """Lone surrogates (from errors='surrogateescape' decoding) get replaced
    with U+FFFD via ftfy — the field is preserved so any remaining valid
    context survives, instead of dropping the whole leaf."""
    bad = "lone-surrogate-\udce9"
    record = {
        "sourceRecordId": "rec-1",
        "lookupKey": "user@example.com",
        "firstName": bad,
        "data": {
            "company": "Acme",
            "notes": bad,
            "tags": ["clean", bad, "also-clean"],
        },
    }

    with caplog.at_level(logging.WARNING):
        cleaned = sanitize_record_utf8(record, "contacts", logging.getLogger("test"))

    repaired_value = "lone-surrogate-�"
    assert cleaned == {
        "sourceRecordId": "rec-1",
        "lookupKey": "user@example.com",
        "firstName": repaired_value,
        "data": {
            "company": "Acme",
            "notes": repaired_value,
            "tags": ["clean", repaired_value, "also-clean"],
        },
    }
    json.dumps(cleaned).encode("utf-8")

    warnings = [r for r in caplog.records if r.levelno == logging.WARNING]
    assert len(warnings) == 1
    msg = warnings[0].getMessage()
    assert "Repaired" in msg
    assert "firstName" in msg
    assert "data.notes" in msg
    assert "data.tags[1]" in msg
    assert "rec-1" in msg


def test_sanitize_record_utf8_passthrough_for_clean_record(caplog):
    """Clean UTF-8 strings — including non-ASCII names like Zoë and the
    intentionally weird 'X Æ A-Xii' / 'John 3rd' — pass through unchanged
    with no log output."""
    record = {
        "sourceRecordId": "rec-2",
        "lookupKey": "héllo@example.com",
        "firstName": "X Æ A-Xii",
        "middleName": "John 3rd",
        "data": {"name": "Zoë", "tags": ["α", "β"]},
    }
    with caplog.at_level(logging.WARNING):
        cleaned = sanitize_record_utf8(
            record, "contacts", logging.getLogger("test")
        )
    assert cleaned == record
    assert [r for r in caplog.records if r.levelno == logging.WARNING] == []


def test_sanitize_record_utf8_repairs_invalid_dict_keys():
    """Lone-surrogate dict keys are repaired (replaced with U+FFFD) so
    json.dumps stops shipping malformed keys to CBX1 — both at the top
    level and nested."""
    bad_key = "key-\udce9"
    repaired_key = "key-�"
    record = {
        "sourceRecordId": "rec-4",
        bad_key: "outer-value",
        "data": {
            "good": "ok",
            bad_key: "inner-value",
        },
    }

    cleaned = sanitize_record_utf8(record, "contacts", logging.getLogger("test"))

    assert bad_key not in cleaned
    assert bad_key not in cleaned["data"]
    assert cleaned == {
        "sourceRecordId": "rec-4",
        repaired_key: "outer-value",
        "data": {
            "good": "ok",
            repaired_key: "inner-value",
        },
    }
    json.dumps(cleaned).encode("utf-8")


def test_sanitize_record_utf8_repairs_lookupkey_with_lone_surrogate():
    """A malformed lookupKey is now repaired instead of dropped. The record
    no longer falls through the no-lookupKey skip path; CBX1 sees a string
    with a replacement char and can match or reject as appropriate."""
    record = {
        "sourceRecordId": "rec-3",
        "lookupKey": "bad-\udce9-domain.com",
        "domain": "bad-\udce9-domain.com",
    }
    cleaned = sanitize_record_utf8(record, "accounts", logging.getLogger("test"))
    assert cleaned["lookupKey"] == "bad-�-domain.com"
    assert cleaned["domain"] == "bad-�-domain.com"
    assert cleaned["sourceRecordId"] == "rec-3"


def _sink_with_stream(stream_name: str) -> ApiSink:
    """Build a bare ApiSink for stream-name routing checks.

    _get_object_type / _get_lookup_field read only self.stream_name, so the sink
    is constructed without going through the SDK's __init__ (which would need a
    target, schema and live config).
    """
    sink = ApiSink.__new__(ApiSink)
    sink.stream_name = stream_name
    return sink


@pytest.mark.parametrize(
    ("stream", "object_type", "lookup_field"),
    [
        ("deals", "DEAL", "id"),
        ("associations_deals_companies", "DEAL_COMPANY_LINK", "lookupKey"),
        ("associations_deals_contacts", "DEAL_CONTACT_LINK", "lookupKey"),
        ("forms", "FORM", "lookupKey"),
        ("form_submissions", "FORM_SUBMISSION", "lookupKey"),
    ],
)
def test_exact_name_streams_route_correctly(stream, object_type, lookup_field):
    """Exact-name streams resolve via the table, not substring matching."""
    sink = _sink_with_stream(stream)
    assert sink._get_object_type() == object_type
    assert sink._get_lookup_field() == lookup_field


@pytest.mark.parametrize(
    ("stream", "object_type"),
    [
        ("segments", "SEGMENT"),
        ("segment_membership_changes", "SEGMENT_MEMBERSHIP_CHANGES"),
        ("segment_membership_full_batch", "SEGMENT_MEMBERSHIP_FULL_BATCH"),
    ],
)
def test_segment_streams_route_correctly(stream, object_type):
    """Only the object type is asserted: these records carry their own lookupKey,
    so _get_lookup_field is never consulted for them."""
    assert _sink_with_stream(stream)._get_object_type() == object_type


@pytest.mark.parametrize("stream", ["associations_deals_companies", "associations_deals_contacts"])
def test_link_streams_are_not_misrouted_to_account_or_contact(stream):
    """Regression guard for the substring-matching trap.

    "associations_deals_companies" contains "company" and "associations_deals_contacts" contains
    "contact", so if the exact-name table is ever removed or consulted after the
    substring branches, both streams would POST edge records to the existing
    ACCOUNT/CONTACT ingestion endpoints and silently corrupt AccountV2/ContactV2.
    """
    sink = _sink_with_stream(stream)
    assert sink._get_object_type() not in {"ACCOUNT", "CONTACT"}
    assert sink._get_lookup_field() not in {"domain", "email"}


@pytest.mark.parametrize(
    ("stream", "object_type", "lookup_field"),
    [
        ("accounts", "ACCOUNT", "domain"),
        ("companies", "ACCOUNT", "domain"),
        ("contacts", "CONTACT", "email"),
        ("leads", "CONTACT", "email"),
    ],
)
def test_existing_streams_keep_substring_routing(stream, object_type, lookup_field):
    """The account/contact sync must be untouched by the exact-name table."""
    sink = _sink_with_stream(stream)
    assert sink._get_object_type() == object_type
    assert sink._get_lookup_field() == lookup_field


def test_unknown_stream_still_raises():
    with pytest.raises(ValueError, match="Unsupported stream type"):
        _sink_with_stream("invoices")._get_object_type()


def test_skipped_records_count_as_existing_not_failed(tmp_path, monkeypatch):
    """A SKIPPED result (CBX1 already holds the record) must not fail the job."""
    monkeypatch.setenv("BASE_URL", "http://cbx1.test/")
    config_path = tmp_path / "config.json"
    config_path.write_text(json.dumps({"process_as_batch": True, "OrgId": "org-id"}))
    target = TargetApi(config=[str(config_path)], validate_config=False)
    target._process_schema_message(
        {
            "type": "SCHEMA",
            "stream": "form_submissions",
            "schema": {"type": "object", "properties": {"lookupKey": {"type": ["string", "null"]}}},
            "key_properties": [],
        }
    )
    sink = target.get_sink("form_submissions")
    response = {
        "data": {
            "results": [
                {"lookupKey": "new@example.com", "status": "SUCCESS", "entityId": "1"},
                {"lookupKey": "seen@example.com", "status": "SKIPPED", "error": "Duplicate submission: 42"},
                {"lookupKey": "bad@example.com", "status": "FAILED", "error": "boom"},
            ]
        }
    }
    monkeypatch.setattr(sink, "make_batch_request", lambda records: response)

    sink.process_batch(
        {"records": [{"lookupKey": key} for key in ("new@example.com", "seen@example.com", "bad@example.com")]}
    )

    summary = sink.latest_state["summary"]["form_submissions"]
    assert summary["fail"] == 1
    assert summary["existing"] == 1
    # The SDK counts an existing record as a success too, so existing is a subset of success.
    assert summary["success"] == 2
    assert all("is_duplicate" not in state for state in sink.latest_state["bookmarks"]["form_submissions"])


@pytest.mark.parametrize(
    "status, error",
    [(401, FatalAPIError), (429, RetriableAPIError), (500, RetriableAPIError)],
)
def test_http_errors_omit_payloads(status, error, caplog):
    sink = _sink_with_stream("contacts")
    sink._config = {}
    sink.logger = logging.getLogger(__name__)
    response = requests.Response()
    response.status_code = status
    response.request = requests.Request(
        "POST", "https://example.org/records?key=secret", data=b"customer" * 655360
    ).prepare()
    response._content = b"private" * 100000

    with pytest.raises(error) as caught:
        sink.validate_response(response)

    output = caplog.text + str(caught.value)
    assert len(output) < 512
    assert str(status) in output
    assert "contacts" in output
    assert not any(value in output for value in ("customer", "private", "secret"))
