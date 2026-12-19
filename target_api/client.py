from __future__ import annotations

import json
import os
from sys import getsizeof

from pydantic import BaseModel
from target_api.auth import Cbx1Authenticator
from target_hotglue.auth import ApiAuthenticator
from target_hotglue.client import HotglueBaseSink
from target_hotglue.common import HGJSONEncoder
import requests
import urllib3
from singer_sdk.exceptions import FatalAPIError, RetriableAPIError
import backoff

from target_api.constants import ORG_ID_KEY

urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)

class ApiSink(HotglueBaseSink):
    auth_state = {}

    # Exact stream name -> EntityType. Consulted BEFORE the substring matching in
    # _get_object_type, which cannot express these streams:
    # "associations_deals_companies" contains "companies" and
    # "associations_deals_contacts" contains "contact", so the substring branches
    # would route both onto the ACCOUNT/CONTACT ingestion endpoints and silently
    # upsert edge records into AccountV2/ContactV2.
    STREAM_OBJECT_TYPES = {
        "deals": "DEAL",
        "associations_deals_companies": "DEAL_COMPANY_LINK",
        "associations_deals_contacts": "DEAL_CONTACT_LINK",
        "forms": "FORM",
        "form_submissions": "FORM_SUBMISSION",
        "segments": "SEGMENT",
        "segment_membership_changes": "SEGMENT_MEMBERSHIP_CHANGES",
        "segment_membership_full_batch": "SEGMENT_MEMBERSHIP_FULL_BATCH",
    }

    # Exact stream name -> the field the backend upserts on. Deals key on the
    # HubSpot deal id; association edges key on the "{from_id}:{to_id}" composite
    # the ETL builds, since an edge has no object id of its own.
    STREAM_LOOKUP_FIELDS = {
        "deals": "id",
        "associations_deals_companies": "lookupKey",
        "associations_deals_contacts": "lookupKey",
        "forms": "lookupKey",
        "form_submissions": "lookupKey",
    }

    @property
    def name(self):
        return self.stream_name

    @property
    def authenticator(self):
        return Cbx1Authenticator(self._target, self.auth_state)

    @property
    def base_url(self) -> str:
        return os.getenv("BASE_URL")

    def _get_source(self, record: dict = None) -> str:
        """Get EnrichmentSource from record.source or CONNECTOR_ID env var."""
        valid_sources = ["SALESFORCE", "HUBSPOT", "MARKETO"]
        if record and record.get("source"):
            source = record.get("source").upper()
            if source in valid_sources:
                return source

        connector_id = os.getenv("CONNECTOR_ID", "HUBSPOT").upper()
        if connector_id not in valid_sources:
            raise ValueError(f"Invalid CONNECTOR_ID: {connector_id}. Must be one of: {', '.join(valid_sources)}")
        return connector_id

    def _get_object_type(self) -> str:
        """Map stream name to EntityType."""
        stream_lower = self.stream_name.lower()
        exact_match = self.STREAM_OBJECT_TYPES.get(stream_lower)
        if exact_match:
            return exact_match
        if "account" in stream_lower or "company" in stream_lower or "companies" in stream_lower:
            return "ACCOUNT"
        elif "contact" in stream_lower or "lead" in stream_lower:
            return "CONTACT"
        raise ValueError(f"Unsupported stream type: {self.stream_name}")

    def get_endpoint(self, record: dict = None) -> str:
        """Get endpoint for a specific record or use default."""
        source = self._get_source(record)
        object_type = self._get_object_type()
        return f"api/t/v1/targets/integrations/{source}/{object_type}/records"
    
    @property
    def endpoint(self) -> str:
        return self.get_endpoint()

    def get_bulk_endpoint(self, record: dict = None) -> str:
        """Get bulk endpoint for a specific record or use default."""
        return self.get_endpoint(record)
    
    @property
    def bulk_endpoint(self) -> str:
        # Both single and bulk now use the same endpoint
        return self.endpoint

    def _get_lookup_field(self) -> str:
        """Return the lookup field based on stream name."""
        stream_lower = self.stream_name.lower()
        exact_match = self.STREAM_LOOKUP_FIELDS.get(stream_lower)
        if exact_match:
            return exact_match
        if "account" in stream_lower or "company" in stream_lower or "companies" in stream_lower:
            return "domain"
        elif "contact" in stream_lower or "lead" in stream_lower:
            return "email"
        return "id"

    @property
    def unified_schema(self) -> BaseModel:
        return None

    @property
    def custom_headers(self) -> dict:
        custom_headers = {
            "User-Agent": self._config.get("user_agent", "target-api <hello@hotglue.xyz>")
        }
        config_custom_headers = self._config.get("custom_headers") or list()
        for ch in config_custom_headers:
            if not isinstance(ch, dict):
                continue
            name = ch.get("name")
            value = ch.get("value")
            if not isinstance(name, str) or not isinstance(value, str):
                continue
            custom_headers[name] = value

        custom_headers["x-organisation-id"] = self.config.get(ORG_ID_KEY)
        return custom_headers

    @property
    def is_full(self) -> bool:
        is_full_in_length = super().is_full
        is_full_in_bytes = False

        if self._config.get("max_size_in_bytes") and self._pending_batch:
            max_size_in_bytes = int(self._config.get("max_size_in_bytes"))
            batch_size_in_bytes = getsizeof(json.dumps(self._pending_batch["records"], cls=HGJSONEncoder))
            is_full_in_bytes = batch_size_in_bytes >= max_size_in_bytes * 0.9

        return is_full_in_length or is_full_in_bytes

    def validate_response(self, response: requests.Response) -> None:
        """Validate HTTP response."""
        status = response.status_code
        if 400 <= status < 600:
            error = {"status_code": status, "body": f"HTTP {status} for stream {self.stream_name[:100]}"}
            if status == 429 or status >= 500:
                raise RetriableAPIError(error)
            raise FatalAPIError(error)

    def _request(
        self, http_method, endpoint, params={}, request_data=None, headers={}, verify=True
    ) -> requests.Response:
        url = self.url(endpoint)
        headers.update(self.default_headers)
        headers.update({"Content-Type": "application/json"})
        params.update(self.params)

        data = (
            json.dumps(request_data, cls=HGJSONEncoder)
            if request_data is not None
            else None
        )

        response = self._send(http_method, url, params, headers, data, verify)
        if response.status_code == 401:
            self.authenticator.invalidate()
            headers.update(self.default_headers)
            response = self._send(http_method, url, params, headers, data, verify)
            if response.status_code == 401:
                # Both sinks catch Exception and continue with the next record.
                raise SystemExit("HTTP 401 after reauthentication. Stopping export.")
        return response

    @backoff.on_exception(
        backoff.expo,
        (RetriableAPIError, requests.exceptions.ReadTimeout),
        max_tries=2,
        factor=2,
    )
    def _send(self, http_method, url, params, headers, data, verify):
        response = requests.request(
            method=http_method,
            url=url,
            params=params,
            headers=headers,
            data=data,
            verify=verify,
            timeout=30
        )
        if response.status_code != 401:
            self.validate_response(response)
        return response
