from __future__ import annotations

import errno
import hashlib
import json
import math
import os
import socket
import ssl
import sys
import threading
import time
from contextlib import contextmanager, nullcontext
from contextvars import ContextVar
from dataclasses import dataclass, field
from datetime import datetime, timezone
from enum import Enum
from functools import lru_cache
from http.client import IncompleteRead
from typing import (
    Any,
    Callable,
    Iterable,
    Iterator,
    Mapping,
    MutableMapping,
    Optional,
    Tuple,
    Union,
)
from urllib.error import HTTPError, URLError
from urllib.parse import quote, urlencode, urlsplit
from urllib.request import (
    HTTPRedirectHandler,
    HTTPSHandler,
    Request,
    build_opener,
    urlopen,
)

from typing_extensions import Literal


class RequestStatus(str, Enum):
    NOVA = "nova"
    PENDENTE = "pendente"
    CONCLUIDA = "concluida"
    ERRO = "erro"
    CANCELADA = "cancelada"


class RequestEventStatus(str, Enum):
    SUCESSO = "sucesso"
    ERRO = "erro"


class TransactionStatus(str, Enum):
    RUNNING = "running"
    SUCCESS = "success"
    FAILED = "failed"
    PARTIALLY_COMPLETED = "partially_completed"


class FinalTransactionStatus(str, Enum):
    SUCCESS = "success"
    FAILED = "failed"
    PARTIALLY_COMPLETED = "partially_completed"


class ExecutionCompletionStatus(str, Enum):
    SUCCESS = "success"
    ERROR = "error"
    STOPPED = "stopped"


class TransactionItemStatus(str, Enum):
    SUCCESS = "success"
    ERROR = "error"


REQUEST_STATUSES = tuple(status.value for status in RequestStatus)
REQUEST_EVENT_STATUSES = tuple(status.value for status in RequestEventStatus)
TRANSACTION_STATUSES = tuple(status.value for status in TransactionStatus)
FINAL_TRANSACTION_STATUSES = tuple(status.value for status in FinalTransactionStatus)
EXECUTION_COMPLETION_STATUSES = tuple(
    status.value for status in ExecutionCompletionStatus
)
TRANSACTION_ITEM_STATUSES = tuple(status.value for status in TransactionItemStatus)

TransactionStatusValue = Union[TransactionStatus, str]
FinalTransactionStatusValue = Union[FinalTransactionStatus, TransactionStatus, str]
ExecutionCompletionStatusValue = Union[ExecutionCompletionStatus, str]
TransactionItemStatusValue = Union[TransactionItemStatus, str]
JsonObject = dict[str, Any]
TransactionItemInput = Mapping[str, Any]

Sender = Callable[
    [str, JsonObject, Mapping[str, str], float],
    Tuple[int, Optional[JsonObject]],
]


class RunnerProgressError(RuntimeError):
    """Raised when transaction reporting fails in strict mode."""


@dataclass(frozen=True)
class RunnerProgressConfig:
    progress_url: Optional[str]
    execution_id: Optional[str]
    token: Optional[str] = field(repr=False)
    timeout: float = 5.0

    @classmethod
    def from_env(
        cls,
        env: Optional[Mapping[str, str]] = None,
        *,
        timeout: float = 5.0,
    ) -> "RunnerProgressConfig":
        source = os.environ if env is None else env
        progress_url = _clean_env_value(source.get("RUNNER_PROGRESS_URL"))
        execution_id = _clean_env_value(source.get("RUNNER_PROGRESS_EXECUTION_ID"))

        if execution_id is None:
            execution_id = _clean_env_value(source.get("RUNNER_EXECUTION_ID"))

        return cls(
            progress_url=progress_url,
            execution_id=execution_id,
            token=_clean_env_value(source.get("RUNNER_PROGRESS_TOKEN")),
            timeout=timeout,
        )

    @property
    def is_available(self) -> bool:
        return bool(self.progress_url and self.execution_id and self.token)

    def transaction_url(self) -> Optional[str]:
        if not self.progress_url or not self.execution_id:
            return None

        base_url = self.progress_url.rstrip("/")
        execution_id = quote(self.execution_id, safe="")
        return f"{base_url}/internal/executions/{execution_id}/transactions"

    def transaction_items_url(self, transaction_id: str) -> Optional[str]:
        transaction_url = self.transaction_url()
        if not transaction_url:
            return None

        encoded_transaction_id = quote(transaction_id, safe="")
        return f"{transaction_url}/{encoded_transaction_id}/items"

    def completion_status_url(self) -> Optional[str]:
        if not self.progress_url or not self.execution_id:
            return None

        base_url = self.progress_url.rstrip("/")
        execution_id = quote(self.execution_id, safe="")
        return f"{base_url}/internal/executions/{execution_id}/completion-status"


@dataclass(frozen=True)
class CompletionStatusReportResult:
    sent: bool
    noop: bool
    status_code: Optional[int] = None
    response: Optional[JsonObject] = None
    error: Optional[str] = None

    @property
    def ok(self) -> bool:
        return self.noop or (
            self.sent
            and self.error is None
            and self.status_code is not None
            and 200 <= self.status_code < 300
        )


@dataclass(frozen=True)
class TransactionReportResult:
    sent: bool
    noop: bool
    seq: Optional[int] = None
    status_code: Optional[int] = None
    response: Optional[JsonObject] = None
    error: Optional[str] = None
    transaction_id: Optional[str] = None

    @property
    def ok(self) -> bool:
        return self.noop or (
            self.sent
            and self.error is None
            and self.status_code is not None
            and 200 <= self.status_code < 300
        )


class _ExecutionSequence:
    def __init__(self) -> None:
        self.lock = threading.Lock()
        self.next_seq = 0


# Keep the high-water mark across client lifetimes, without retaining credentials.
_sequences: dict[bytes, _ExecutionSequence] = {}
_sequences_lock = threading.Lock()


def _sequence_for(endpoint: str) -> _ExecutionSequence:
    key = hashlib.sha256(endpoint.encode()).digest()
    with _sequences_lock:
        if key not in _sequences:
            _sequences[key] = _ExecutionSequence()
        return _sequences[key]


class RunnerProgressClient:
    def __init__(
        self,
        config: Optional[RunnerProgressConfig] = None,
        *,
        sender: Optional[Sender] = None,
        raise_on_error: bool = False,
        managed: bool = False,
        getter: Optional[Sender] = None,
    ) -> None:
        self.config = config or RunnerProgressConfig.from_env()
        self.managed = managed
        self.raise_on_error = managed or raise_on_error
        self._sender = sender or (_managed_post if managed else _send_json)
        self._getter = getter or _managed_get
        if managed:
            _validate_managed_config(self.config)

    def _headers(self) -> dict[str, str]:
        return {
            "Authorization": f"Bearer {self.config.token}",
            "Content-Type": "application/json",
            "Accept": "application/json",
            "User-Agent": "runner-python-sdk/0.2.0",
        }

    def _managed_call(
        self, path: str, payload: Optional[JsonObject] = None
    ) -> JsonObject:
        endpoint = self.config.transaction_url()
        if not self.managed or not endpoint:
            raise RunnerProgressError("This operation requires managed=True.")
        url = endpoint.rsplit("/", 1)[0] + path
        # Completion must wait for in-flight retries, even on another client.
        with _sequence_for(endpoint).lock if path == "/complete" else nullcontext():
            _, response = _deliver(
                self._getter if payload is None else self._sender,
                url,
                json.dumps(payload or {}, allow_nan=False),
                self._headers(),
                self.config.timeout,
                safe=payload is None or path == "/complete",
            )
        if not isinstance(response, dict):
            raise RunnerProgressError("Invalid managed response.")
        return response

    def get_current_request(self) -> JsonObject:
        request = self._managed_call("/request")
        if (
            not isinstance(request.get("id"), str)
            or not request["id"].strip()
            or not isinstance(request.get("identification"), str)
            or "data" not in request
            or not isinstance(request["data"], (dict, type(None)))
            or not isinstance(request.get("services"), list)
        ):
            raise RunnerProgressError("Invalid request response.")
        return request

    def pending_items(self) -> list[JsonObject]:
        """Return the server's ordered work list. Never infer units from codes."""
        rows = self.get_current_request().get("pendingItems")
        if not isinstance(rows, list):
            raise RunnerProgressError("Missing unit plan.")
        seen = set()
        for row in rows:
            if not isinstance(row, dict) or not isinstance(row.get("input"), dict):
                raise RunnerProgressError("Invalid unit plan.")
            key = _unit_key(row.get("unitKey"))
            _required(row.get("serviceItemCode"), "serviceItemCode")
            if key in seen:
                raise RunnerProgressError("Duplicate unit.")
            seen.add(key)
        return rows

    def upload_pdf(self, unit: Mapping[str, Any], content: bytes) -> str:
        from uuid import UUID

        endpoint = self.config.transaction_url()
        if (
            not self.managed
            or not endpoint
            or not content.startswith(b"%PDF-")
            or len(content) > 10485760
        ):
            raise RunnerProgressError("Invalid managed PDF.")
        url = (
            endpoint.rsplit("/", 1)[0]
            + "/unit-documents/"
            + str(UUID(unit["serviceItemId"]))
        )
        headers = dict(self._headers())
        headers.update(
            {
                "Content-Type": "application/pdf",
                "X-Unit-Key": str(UUID(unit["unitKey"])),
                "X-Content-Sha256": hashlib.sha256(content).hexdigest(),
            }
        )
        status, response = _managed_http(
            url, content, headers, self.config.timeout, method="PUT"
        )
        if status != 200 or not response or not isinstance(response.get("id"), str):
            raise RunnerProgressError("Document not confirmed.")
        return response["id"]

    def is_delivered(self, *, service_item_code: str, unit_key: str) -> bool:
        query = urlencode(
            {
                "serviceItemCode": _required(service_item_code, "service_item_code"),
                "unitKey": _unit_key(unit_key),
            }
        )
        delivered = self._managed_call("/delivery?" + query).get("delivered")
        if not isinstance(delivered, bool):
            raise RunnerProgressError("Invalid delivery response.")
        return delivered

    def complete(
        self, *, status: ExecutionCompletionStatusValue, output_data: Mapping[str, Any]
    ) -> JsonObject:
        value = _enum_value(status, ExecutionCompletionStatus, "status")
        if value == "stopped" or not isinstance(output_data, Mapping):
            raise ValueError("Expected success or error and an output_data object.")
        result = self._managed_call(
            "/complete",
            {
                "status": value,
                "outputData": dict(output_data),
            },
        )
        if result.get("ok") is not True:
            raise RunnerProgressError("Completion not confirmed.")
        return result

    def renew(self) -> JsonObject:
        result = self._managed_call("/renew", {})
        if not isinstance(result.get("expiresAt"), str) or not result["expiresAt"]:
            raise RunnerProgressError("Invalid renewal response.")
        return result

    @property
    def is_available(self) -> bool:
        return self.config.is_available

    def request_completion_status(
        self,
        status: ExecutionCompletionStatusValue,
    ) -> CompletionStatusReportResult:
        status_value = _enum_value(
            status,
            ExecutionCompletionStatus,
            "completion status",
        )

        return self._emit_completion_status_to_url(
            self.config.completion_status_url(),
            {"status": status_value},
        )

    def set_completion_status(
        self,
        status: ExecutionCompletionStatusValue,
    ) -> CompletionStatusReportResult:
        return self.request_completion_status(status)

    def create_transaction(
        self,
        *,
        key: str,
        label: Optional[str] = None,
        request_id: Optional[str] = None,
        status: Optional[TransactionStatusValue] = None,
        message: Optional[str] = None,
        total_items: Optional[int] = None,
        metadata: Optional[Mapping[str, Any]] = None,
        item: Optional[TransactionItemInput] = None,
        items: Optional[Iterable[TransactionItemInput]] = None,
    ) -> "Transaction":
        result = self.report_transaction(
            key=key,
            label=label,
            request_id=request_id,
            status=status,
            message=message,
            total_items=total_items,
            metadata=metadata,
            item=item,
            items=items,
        )

        if self.managed and not result.transaction_id:
            raise RunnerProgressError("Missing transaction id.")
        return Transaction(
            client=self,
            key=key,
            label=label,
            request_id=request_id,
            total_items=total_items,
            metadata=metadata,
            transaction_id=result.transaction_id,
            creation_result=result,
        )

    def report_transaction(
        self,
        *,
        key: str,
        label: Optional[str] = None,
        request_id: Optional[str] = None,
        status: Optional[TransactionStatusValue] = None,
        message: Optional[str] = None,
        total_items: Optional[int] = None,
        metadata: Optional[Mapping[str, Any]] = None,
        item: Optional[TransactionItemInput] = None,
        items: Optional[Iterable[TransactionItemInput]] = None,
    ) -> TransactionReportResult:
        payload = self._build_transaction_payload(
            key=key,
            label=label,
            request_id=request_id,
            status=status,
            message=message,
            total_items=total_items,
            metadata=metadata,
        )

        if item is not None:
            payload["item"] = self._build_transaction_item_payload_from(item)

        if items is not None:
            payload["items"] = self._build_transaction_items_payload(items)

        return self._emit_to_url(self.config.transaction_url(), payload)

    def finish_transaction(
        self,
        *,
        key: str,
        status: FinalTransactionStatusValue,
        label: Optional[str] = None,
        request_id: Optional[str] = None,
        message: Optional[str] = None,
        total_items: Optional[int] = None,
        metadata: Optional[Mapping[str, Any]] = None,
    ) -> TransactionReportResult:
        final_status = _enum_value(
            status,
            FinalTransactionStatus,
            "finish_transaction status",
        )

        return self.report_transaction(
            key=key,
            label=label,
            request_id=request_id,
            status=final_status,
            message=message,
            total_items=total_items,
            metadata=metadata,
        )

    def add_transaction_item(
        self,
        *,
        transaction_id: str,
        status: TransactionItemStatusValue,
        message: Optional[str] = None,
        value: Any,
        service_item_code: Optional[str] = None,
        unit_key: Optional[str] = None,
    ) -> TransactionReportResult:
        return self.add_transaction_items(
            transaction_id=transaction_id,
            items=[
                {
                    "status": status,
                    "message": message,
                    "value": value,
                    "service_item_code": service_item_code,
                    "unit_key": unit_key,
                }
            ],
        )

    def add_transaction_items(
        self,
        *,
        transaction_id: str,
        items: Iterable[TransactionItemInput],
    ) -> TransactionReportResult:
        cleaned_transaction_id = transaction_id.strip()
        if not cleaned_transaction_id or (
            self.managed and cleaned_transaction_id in (".", "..")
        ):
            return self._failure_without_seq("transaction_id must be non-empty.")

        payload: JsonObject = {
            "timestamp": _utc_timestamp(),
            "items": self._build_transaction_items_payload(items),
        }

        return self._emit_to_url(
            self.config.transaction_items_url(cleaned_transaction_id),
            payload,
        )

    def main_transaction(
        self,
        *,
        key: str,
        label: Optional[str] = None,
        request_id: Optional[str] = None,
        total_items: Optional[int] = None,
        metadata: Optional[Mapping[str, Any]] = None,
    ) -> "Transaction":
        return Transaction(
            client=self,
            key=key,
            label=label,
            request_id=request_id,
            total_items=total_items,
            metadata=metadata,
        )

    def _build_transaction_payload(
        self,
        *,
        key: str,
        label: Optional[str],
        request_id: Optional[str],
        status: Optional[TransactionStatusValue],
        message: Optional[str],
        total_items: Optional[int],
        metadata: Optional[Mapping[str, Any]],
    ) -> JsonObject:
        transaction_key = key.strip()
        if not transaction_key:
            raise ValueError("key must be a non-empty string.")

        status_value = (
            _enum_value(status, TransactionStatus, "status")
            if status is not None
            else None
        )

        if total_items is not None and (
            not isinstance(total_items, int) or total_items < 0
        ):
            raise ValueError("total_items must be a non-negative integer.")

        payload: JsonObject = {
            "timestamp": _utc_timestamp(),
            "transactionKey": transaction_key,
        }

        _put_optional(payload, "request_id", request_id)
        _put_optional(payload, "transactionLabel", label)
        _put_optional(payload, "status", status_value)
        _put_optional(payload, "message", message)
        _put_optional(payload, "totalItems", total_items)
        _put_optional(
            payload,
            "metadata",
            dict(metadata) if metadata is not None else None,
        )

        return payload

    def _build_transaction_items_payload(
        self,
        items: Iterable[TransactionItemInput],
    ) -> list[JsonObject]:
        payload_items = [
            self._build_transaction_item_payload_from(item) for item in items
        ]

        if not payload_items:
            raise ValueError("items must contain at least one transaction item.")

        return payload_items

    def _build_transaction_item_payload_from(
        self,
        item: TransactionItemInput,
    ) -> JsonObject:
        unit_key = item.get("unit_key")
        if unit_key is None:
            unit_key = item.get("unitKey")
        service_item_code = item.get("service_item_code")
        if service_item_code is None:
            service_item_code = item.get("serviceItemCode")

        return self._build_transaction_item_payload(
            status=item["status"],
            message=item.get("message"),
            value=item["value"],
            service_item_code=service_item_code,
            unit_key=unit_key,
        )

    def _build_transaction_item_payload(
        self,
        *,
        status: TransactionItemStatusValue,
        message: Optional[str],
        value: Any,
        service_item_code: Optional[str] = None,
        unit_key: Optional[str] = None,
    ) -> JsonObject:
        status_value = _enum_value(status, TransactionItemStatus, "item status")
        if status_value == TransactionItemStatus.ERROR.value and (
            message is None or not message.strip()
        ):
            raise ValueError("item message is required when status is error.")
        _ensure_json_serializable(value, "item value")
        if service_item_code is not None and not isinstance(service_item_code, str):
            raise ValueError("item service_item_code must be a string.")

        payload: JsonObject = {
            "status": status_value,
            "value": value,
        }
        _put_optional(payload, "message", message)
        _put_optional(
            payload,
            "serviceItemCode",
            _clean_env_value(service_item_code),
        )
        if self.managed:
            _required(service_item_code, "service_item_code")
        if self.managed or unit_key is not None:
            payload["unitKey"] = _unit_key(unit_key)
        return payload

    def _emit_to_url(
        self,
        url: Optional[str],
        payload: JsonObject,
    ) -> TransactionReportResult:
        if not self.config.is_available or url is None or self.config.token is None:
            return TransactionReportResult(sent=False, noop=True)

        endpoint = self.config.transaction_url()
        if endpoint is None:
            return TransactionReportResult(sent=False, noop=True)

        headers = self._headers()

        sequence = _sequence_for(endpoint)
        with sequence.lock:
            seq = sequence.next_seq
            body = {"seq": seq, **payload}
            if self.managed:
                frozen = json.dumps(body, allow_nan=False)
                sequence.next_seq += 1
                status_code, response = _deliver(
                    self._sender, url, frozen, headers, self.config.timeout, safe=True
                )
            else:
                sequence.next_seq += 1
                try:
                    status_code, response = self._sender(
                        url, body, headers, self.config.timeout
                    )
                except Exception as exc:
                    return self._failure(seq, str(exc), exc)

        if status_code < 200 or status_code >= 300:
            message = _error_message_from_response(status_code, response)
            return self._failure(seq, message)

        return TransactionReportResult(
            sent=True,
            noop=False,
            seq=seq,
            status_code=status_code,
            response=response,
            transaction_id=_extract_transaction_id(response),
        )

    def _emit_completion_status_to_url(
        self,
        url: Optional[str],
        payload: JsonObject,
    ) -> CompletionStatusReportResult:
        if not self.config.is_available or url is None or self.config.token is None:
            return CompletionStatusReportResult(sent=False, noop=True)

        headers = self._headers()

        try:
            if self.managed:
                status_code, response = _deliver(
                    self._sender,
                    url,
                    json.dumps(payload, allow_nan=False),
                    headers,
                    self.config.timeout,
                    safe=False,
                )
            else:
                status_code, response = self._sender(
                    url, payload, headers, self.config.timeout
                )
        except Exception as exc:  # noqa: BLE001 - strict mode re-raises below.
            return self._completion_status_failure(str(exc), exc)

        if status_code < 200 or status_code >= 300:
            message = _error_message_from_response(status_code, response)
            return self._completion_status_failure(message)

        return CompletionStatusReportResult(
            sent=True,
            noop=False,
            status_code=status_code,
            response=response,
        )

    def _failure_without_seq(self, message: str) -> TransactionReportResult:
        if self.raise_on_error:
            raise RunnerProgressError(message)

        return TransactionReportResult(
            sent=False,
            noop=False,
            error=message,
        )

    def _completion_status_failure(
        self,
        message: str,
        cause: Optional[BaseException] = None,
    ) -> CompletionStatusReportResult:
        if self.raise_on_error:
            raise RunnerProgressError(message) from cause

        return CompletionStatusReportResult(
            sent=False,
            noop=False,
            error=message,
        )

    def _failure(
        self,
        seq: int,
        message: str,
        cause: Optional[BaseException] = None,
    ) -> TransactionReportResult:
        if self.raise_on_error:
            raise RunnerProgressError(message) from cause

        return TransactionReportResult(
            sent=False,
            noop=False,
            seq=seq,
            error=message,
        )


class Transaction:
    def __init__(
        self,
        *,
        client: RunnerProgressClient,
        key: str,
        label: Optional[str],
        request_id: Optional[str] = None,
        total_items: Optional[int] = None,
        metadata: Optional[Mapping[str, Any]] = None,
        transaction_id: Optional[str] = None,
        creation_result: Optional[TransactionReportResult] = None,
    ) -> None:
        self._client = client
        self.key = key
        self.label = label
        self.request_id = request_id
        self.total_items = total_items
        self.metadata = metadata
        self.id = transaction_id
        self.creation_result = creation_result

    def __enter__(self) -> "Transaction":
        result = self.report(status=TransactionStatus.RUNNING)
        if self._client.managed and not result.transaction_id:
            raise RunnerProgressError("Missing transaction id.")
        return self

    def __exit__(
        self,
        exc_type: Optional[type[BaseException]],
        exc: Optional[BaseException],
        traceback: Any,
    ) -> Literal[False]:
        if exc is None:
            self.finish(status=FinalTransactionStatus.SUCCESS)
            return False

        # A secondary reporting failure must not mask the business exception.
        try:
            self.finish(
                status=FinalTransactionStatus.FAILED,
                message=type(exc).__name__
                if self._client.managed
                else str(exc) or type(exc).__name__,
            )
        except Exception:
            pass
        return False

    def report(
        self,
        *,
        status: Optional[TransactionStatusValue] = TransactionStatus.RUNNING,
        message: Optional[str] = None,
        total_items: Optional[int] = None,
        metadata: Optional[Mapping[str, Any]] = None,
    ) -> TransactionReportResult:
        result = self._client.report_transaction(
            key=self.key,
            label=self.label,
            request_id=self.request_id,
            status=status,
            message=message,
            total_items=self.total_items if total_items is None else total_items,
            metadata=self.metadata if metadata is None else metadata,
        )
        self._apply_result(result)
        return result

    def finish(
        self,
        *,
        status: FinalTransactionStatusValue,
        message: Optional[str] = None,
        total_items: Optional[int] = None,
        metadata: Optional[Mapping[str, Any]] = None,
    ) -> TransactionReportResult:
        result = self._client.finish_transaction(
            key=self.key,
            label=self.label,
            request_id=self.request_id,
            status=status,
            message=message,
            total_items=self.total_items if total_items is None else total_items,
            metadata=self.metadata if metadata is None else metadata,
        )
        self._apply_result(result)
        return result

    def addItem(
        self,
        *,
        status: TransactionItemStatusValue,
        message: Optional[str] = None,
        value: Any,
        service_item_code: Optional[str] = None,
        unit_key: Optional[str] = None,
    ) -> TransactionReportResult:
        return self.add_item(
            status=status,
            message=message,
            value=value,
            service_item_code=service_item_code,
            unit_key=unit_key,
        )

    def success(
        self, unit: Mapping[str, Any], value: Mapping[str, Any]
    ) -> TransactionReportResult:
        return self.add_item(
            status="success",
            unit_key=unit["unitKey"],
            service_item_code=unit["serviceItemCode"],
            value=dict(value),
        )

    def fail(self, unit: Mapping[str, Any], code: str) -> TransactionReportResult:
        return self.add_item(
            status="error",
            message="Unit failed",
            unit_key=unit["unitKey"],
            service_item_code=unit["serviceItemCode"],
            value={"codigoerro": code},
        )

    def add_item(
        self,
        *,
        status: TransactionItemStatusValue,
        message: Optional[str] = None,
        value: Any,
        service_item_code: Optional[str] = None,
        unit_key: Optional[str] = None,
    ) -> TransactionReportResult:
        if self.id is None:
            return self._missing_transaction_id_result()

        result = self._client.add_transaction_item(
            transaction_id=self.id,
            status=status,
            message=message,
            value=value,
            service_item_code=service_item_code,
            unit_key=unit_key,
        )
        self._apply_result(result)
        return result

    def addItems(
        self,
        items: Iterable[TransactionItemInput],
    ) -> TransactionReportResult:
        return self.add_items(items)

    def add_items(
        self,
        items: Iterable[TransactionItemInput],
    ) -> TransactionReportResult:
        if self.id is None:
            return self._missing_transaction_id_result()

        result = self._client.add_transaction_items(
            transaction_id=self.id,
            items=items,
        )
        self._apply_result(result)
        return result

    def _apply_result(self, result: TransactionReportResult) -> None:
        if result.transaction_id:
            self.id = result.transaction_id

    def _missing_transaction_id_result(self) -> TransactionReportResult:
        if not self._client.is_available:
            return TransactionReportResult(sent=False, noop=True)

        return self._client._failure_without_seq(
            "Transaction id is required before adding transaction items."
        )


_active_client: ContextVar[Optional[RunnerProgressClient]] = ContextVar(
    "runner_active_client", default=None
)


@contextmanager
def execution_context(
    client: Union[RunnerProgressClient, RunnerProgressConfig],
) -> Iterator[RunnerProgressClient]:
    """Bind a client or create a fresh one from a config for this execution."""
    if isinstance(client, RunnerProgressConfig):
        client = RunnerProgressClient(client)

    if not isinstance(client, RunnerProgressClient):
        raise TypeError("Expected a RunnerProgressClient or RunnerProgressConfig.")

    token = _active_client.set(client)
    try:
        yield client
    finally:
        _active_client.reset(token)


_default_client: Optional[RunnerProgressClient] = None
_default_client_lock = threading.Lock()


def get_default_client() -> RunnerProgressClient:
    global _default_client

    active = _active_client.get()
    if active is not None:
        return active

    with _default_client_lock:
        if _default_client is None:
            _default_client = RunnerProgressClient()

        return _default_client


def request_completion_status(
    status: ExecutionCompletionStatusValue,
) -> CompletionStatusReportResult:
    return get_default_client().request_completion_status(status)


def set_completion_status(
    status: ExecutionCompletionStatusValue,
) -> CompletionStatusReportResult:
    return get_default_client().set_completion_status(status)


def create_transaction(
    *,
    key: str,
    label: Optional[str] = None,
    request_id: Optional[str] = None,
    status: Optional[TransactionStatusValue] = None,
    message: Optional[str] = None,
    total_items: Optional[int] = None,
    metadata: Optional[Mapping[str, Any]] = None,
    item: Optional[TransactionItemInput] = None,
    items: Optional[Iterable[TransactionItemInput]] = None,
) -> Transaction:
    return get_default_client().create_transaction(
        key=key,
        label=label,
        request_id=request_id,
        status=status,
        message=message,
        total_items=total_items,
        metadata=metadata,
        item=item,
        items=items,
    )


def report_transaction(
    *,
    key: str,
    label: Optional[str] = None,
    request_id: Optional[str] = None,
    status: Optional[TransactionStatusValue] = None,
    message: Optional[str] = None,
    total_items: Optional[int] = None,
    metadata: Optional[Mapping[str, Any]] = None,
    item: Optional[TransactionItemInput] = None,
    items: Optional[Iterable[TransactionItemInput]] = None,
) -> TransactionReportResult:
    return get_default_client().report_transaction(
        key=key,
        label=label,
        request_id=request_id,
        status=status,
        message=message,
        total_items=total_items,
        metadata=metadata,
        item=item,
        items=items,
    )


def finish_transaction(
    *,
    key: str,
    status: FinalTransactionStatusValue,
    label: Optional[str] = None,
    request_id: Optional[str] = None,
    message: Optional[str] = None,
    total_items: Optional[int] = None,
    metadata: Optional[Mapping[str, Any]] = None,
) -> TransactionReportResult:
    return get_default_client().finish_transaction(
        key=key,
        status=status,
        label=label,
        request_id=request_id,
        message=message,
        total_items=total_items,
        metadata=metadata,
    )


def main_transaction(
    *,
    key: str,
    label: Optional[str] = None,
    request_id: Optional[str] = None,
    total_items: Optional[int] = None,
    metadata: Optional[Mapping[str, Any]] = None,
) -> Transaction:
    return get_default_client().main_transaction(
        key=key,
        label=label,
        request_id=request_id,
        total_items=total_items,
        metadata=metadata,
    )


def is_available() -> bool:
    return get_default_client().is_available


def get_current_request() -> JsonObject:
    return get_default_client().get_current_request()


def is_delivered(*, service_item_code: str, unit_key: str) -> bool:
    return get_default_client().is_delivered(
        service_item_code=service_item_code, unit_key=unit_key
    )


def complete(
    *, status: ExecutionCompletionStatusValue, output_data: Mapping[str, Any]
) -> JsonObject:
    return get_default_client().complete(status=status, output_data=output_data)


def renew() -> JsonObject:
    return get_default_client().renew()


def _unit_key(key: Optional[str]) -> str:
    return _required(key, "unit_key")


def _required(key: Optional[str], name: str) -> str:
    if not isinstance(key, str) or not key.strip():
        raise ValueError(f"{name} must be a non-empty string.")
    return key.strip()


def _clean_env_value(value: Optional[str]) -> Optional[str]:
    if value is None:
        return None

    cleaned = value.strip()
    return cleaned or None


def _put_optional(
    payload: MutableMapping[str, Any],
    key: str,
    value: Any,
) -> None:
    if value is not None:
        payload[key] = value


def _enum_value(value: Any, enum_type: type[Enum], field_name: str) -> str:
    if isinstance(value, enum_type):
        return str(value.value)

    if isinstance(value, str):
        allowed_values = {str(item.value) for item in enum_type}
        if value in allowed_values:
            return value

    allowed = ", ".join(str(item.value) for item in enum_type)
    raise ValueError(f"{field_name} must be one of: {allowed}")


def _ensure_json_serializable(value: Any, field_name: str) -> None:
    try:
        json.dumps(value)
    except (TypeError, ValueError) as exc:
        raise ValueError(f"{field_name} must be JSON serializable.") from exc


def _utc_timestamp() -> str:
    return datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")


def _error_message_from_response(
    status_code: int,
    response: Optional[JsonObject],
) -> str:
    if not response:
        return f"Runner progress endpoint returned HTTP {status_code}."

    error = response.get("error")
    message = response.get("message")
    details = " - ".join(str(part) for part in (error, message) if part)

    if details:
        return f"Runner progress endpoint returned HTTP {status_code}: {details}"

    return f"Runner progress endpoint returned HTTP {status_code}."


def _extract_transaction_id(response: Optional[JsonObject]) -> Optional[str]:
    if not response:
        return None

    transaction = response.get("transaction")
    if not isinstance(transaction, Mapping):
        return None

    transaction_id = transaction.get("id")
    return transaction_id if isinstance(transaction_id, str) else None


def _send_json(
    url: str,
    payload: JsonObject,
    headers: Mapping[str, str],
    timeout: float,
) -> Tuple[int, Optional[JsonObject]]:
    data = json.dumps(payload, separators=(",", ":")).encode("utf-8")
    request = Request(
        url,
        data=data,
        headers=dict(headers),
        method="POST",
    )

    try:
        with urlopen(request, timeout=timeout) as response:
            return response.status, _decode_response(response.read())
    except HTTPError as exc:
        body = exc.read()
        return exc.code, _decode_response(body)
    except URLError as exc:
        raise RunnerProgressError(str(exc.reason)) from exc


def _decode_response(body: Union[bytes, bytearray]) -> Optional[JsonObject]:
    if not body:
        return None

    decoded = body.decode("utf-8")
    if not decoded.strip():
        return None

    parsed = json.loads(decoded)
    return parsed if isinstance(parsed, dict) else {"value": parsed}


def _validate_managed_config(config: RunnerProgressConfig) -> None:
    try:
        url = urlsplit(config.progress_url or "")
        valid = (
            bool(url.hostname)
            and (
                url.scheme == "https"
                or (
                    url.scheme == "http"
                    and url.hostname in ("localhost", "127.0.0.1", "::1")
                )
            )
            and url.port != 0
            and url.username is None
            and not url.query
            and not url.fragment
            and config.execution_id not in (".", "..")
            and all(
                v and v.strip() == v and not any(c.isspace() for c in v)
                for v in (config.progress_url, config.execution_id, config.token)
            )
            and math.isfinite(config.timeout)
            and config.timeout > 0
        )
    except (TypeError, ValueError):
        valid = False
    if not valid:
        raise RunnerProgressError("Invalid or missing managed configuration.")


def _transient(exc: BaseException) -> bool:
    if isinstance(exc, URLError):
        exc = exc.reason
    if isinstance(exc, socket.gaierror):
        return exc.errno == socket.EAI_AGAIN
    if isinstance(exc, ssl.SSLError):
        # Older Python builds can expose OpenSSL 3 EOF as a generic SSLError.
        return isinstance(exc, (ssl.SSLEOFError, ssl.SSLZeroReturnError)) or (
            getattr(exc, "reason", None) == "UNEXPECTED_EOF_WHILE_READING"
        )
    # socket.timeout is distinct from TimeoutError on Python 3.9.
    return isinstance(
        exc, (socket.timeout, TimeoutError, ConnectionError, IncompleteRead)
    ) or (
        isinstance(exc, OSError)
        and exc.errno in (errno.ENETUNREACH, errno.EHOSTUNREACH, errno.ENETDOWN)
    )


def _deliver(
    sender: Sender,
    url: str,
    body: str,
    headers: Mapping[str, str],
    timeout: float,
    *,
    safe: bool,
) -> Tuple[int, Optional[JsonObject]]:
    attempts = 3 if safe else 1
    for attempt in range(attempts):
        try:
            code, result = sender(url, json.loads(body), dict(headers), timeout)
        except Exception as exc:
            if not _transient(exc):
                raise RunnerProgressError("Managed transport failed.") from None
            message = "Managed connection interrupted."
        else:
            if 200 <= code < 300:
                if result is not None and not isinstance(result, dict):
                    raise RunnerProgressError("Invalid managed response.")
                return code, result
            message = f"Managed endpoint returned HTTP {code}."
            if code not in (408, 429, 500, 502, 503, 504):
                break
        if attempt + 1 < attempts:
            time.sleep(0.25 * 2**attempt)
    raise RunnerProgressError(message)


class _NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


def _managed_get(
    url: str, payload: JsonObject, headers: Mapping[str, str], timeout: float
) -> Tuple[int, Optional[JsonObject]]:
    return _managed_http(url, None, headers, timeout)


def _managed_post(
    url: str, payload: JsonObject, headers: Mapping[str, str], timeout: float
) -> Tuple[int, Optional[JsonObject]]:
    return _managed_http(url, json.dumps(payload).encode(), headers, timeout)


class _ManagedSocket(ssl.SSLSocket):
    def do_handshake(self, block=False):
        try:
            return super().do_handshake(block)
        except FileNotFoundError as exc:
            # Python can surface stale ENOENT on EOF during a TLS handshake.
            # Never reinterpret errors for actual files or certificate validation.
            if exc.filename is not None:
                raise
            raise ConnectionResetError("TLS handshake interrupted") from exc


@lru_cache(maxsize=1)
def _tls_context() -> ssl.SSLContext:
    # Reuse verified trust settings across retries without sharing connections.
    context = ssl.create_default_context()
    if sys.version_info < (3, 11):
        context.sslsocket_class = _ManagedSocket
    return context


def _managed_http(
    url: str,
    data: Optional[bytes],
    headers: Mapping[str, str],
    timeout: float,
    *,
    method: Optional[str] = None,
) -> Tuple[int, Optional[JsonObject]]:
    request = Request(url, data=data, headers=dict(headers), method=method)
    try:
        handlers = [_NoRedirect()]
        if request.type == "https":
            handlers.append(HTTPSHandler(context=_tls_context()))
        with build_opener(*handlers).open(request, timeout=timeout) as response:
            body = response.read()
            return response.status, json.loads(body) if body else None
    except HTTPError as exc:
        exc.close()
        return exc.code, None
