#!/usr/bin/env python3
"""A2A v1.0 Agent Card and JSON-RPC server for the ArcGIS Hub Datasets Scraper Apify Actor.

Serves the Agent-to-Agent discovery files and a working JSON-RPC 2.0 binding that
executes the public Apify Actor benthepythondev/arcgis-hub-datasets-scraper and returns
normalized ArcGIS Hub dataset records (and a deterministic catalog summary) as A2A task artifacts.

Routes:
    GET  /.well-known/agent-card.json   A2A v1.0 AgentCard
    GET  /.well-known/agents.json       agents.json catalog (array of agents)
    POST /a2a                           A2A JSON-RPC 2.0 binding
    GET  /health                        health check
    GET  /                              endpoint index

Environment:
    APIFY_TOKEN          Apify API token used to run the Actor (required for requests)
    A2A_PUBLIC_URL       public origin for advertised URLs, e.g. https://agent.example.com
    APIFY_BASE_URL       override the Apify API base (default https://api.apify.com)
    A2A_ACTOR_ID         override the Actor id (default benthepythondev~arcgis-hub-datasets-scraper)
    A2A_BEARER_TOKEN     when set, POST /a2a requires Authorization: Bearer <token>
    A2A_RUN_TIMEOUT      seconds to wait for an Actor run (default 240)
"""
from __future__ import annotations

import argparse
import base64
import copy
import hashlib
import hmac
import json
import math
import os
import pathlib
import re
import sys
import threading
import time
import uuid
from collections import Counter
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.error import HTTPError, URLError
from urllib.parse import quote, urlencode, urlparse
from urllib.request import Request, urlopen

ROOT = pathlib.Path(__file__).resolve().parent
CARD_PATH = ROOT / "agent-card.json"
AGENTS_PATH = ROOT / "agents.json"

PRODUCT_URL = "https://apify.com/benthepythondev/arcgis-hub-datasets-scraper"
DEFAULT_ACTOR = "benthepythondev~arcgis-hub-datasets-scraper"
DEFAULT_APIFY_BASE = "https://api.apify.com"
A2A_VERSION = "1.0"
MAX_BODY_BYTES = 1_000_000
MAX_TASKS = 500
MIN_RESULTS = 1
MAX_RESULTS = 1000
DEFAULT_MAX_RESULTS = 3
MIN_QUERY_LENGTH = 1
MAX_QUERY_LENGTH = 300
DEFAULT_QUERY = "climate"

SKILL_CATALOG = "arcgis.catalog"
SKILL_SUMMARY = "arcgis.catalog_summary"
SKILL_IDS = (SKILL_CATALOG, SKILL_SUMMARY)

ALLOWED_INPUT_KEYS = ("query", "maxResults")

TERMINAL_STATES = {
    "TASK_STATE_COMPLETED",
    "TASK_STATE_FAILED",
    "TASK_STATE_CANCELED",
    "TASK_STATE_REJECTED",
}
TASK_STATES = {
    "TASK_STATE_SUBMITTED",
    "TASK_STATE_WORKING",
    "TASK_STATE_COMPLETED",
    "TASK_STATE_FAILED",
    "TASK_STATE_CANCELED",
    "TASK_STATE_REJECTED",
    "TASK_STATE_INPUT_REQUIRED",
    "TASK_STATE_AUTH_REQUIRED",
}


def _now() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


class A2AError(Exception):
    def __init__(self, code: int, message: str, reason: str = "", metadata: dict | None = None):
        super().__init__(message)
        self.code = code
        self.message = message
        self.reason = reason
        self.metadata = metadata or {}


class InvalidParams(A2AError):
    def __init__(self, message: str, metadata: dict | None = None):
        super().__init__(-32602, message, "INVALID_PARAMS", metadata)


class ConfigError(Exception):
    pass


class ApifyRunError(Exception):
    pass


class TaskCanceled(Exception):
    def __init__(self, run_id: str = ""):
        super().__init__("task canceled")
        self.run_id = run_id


def _rpc_error(rpc_id, code: int, message: str, reason: str = "", metadata: dict | None = None) -> dict:
    err: dict = {"code": code, "message": message}
    if reason:
        err["data"] = [
            {
                "@type": "type.googleapis.com/google.rpc.ErrorInfo",
                "reason": reason,
                "domain": "a2a-protocol.org",
                "metadata": metadata or {},
            }
        ]
    return {"jsonrpc": "2.0", "id": rpc_id, "error": err}


def _agent_message(text: str, task_id: str, context_id: str) -> dict:
    return {
        "messageId": uuid.uuid4().hex,
        "role": "ROLE_AGENT",
        "taskId": task_id,
        "contextId": context_id,
        "parts": [{"text": text, "mediaType": "text/plain"}],
    }


# ---- Input parsing ------------------------------------------------------------------------------------------------


def _maybe_json(text: str):
    text = (text or "").strip()
    if not text or text[0] not in "[{":
        return None
    try:
        return json.loads(text)
    except ValueError:
        return None


_COUNT_PATTERNS = (
    re.compile(
        r"\b(?:top|first|latest|last|limit(?:\s+to)?|max(?:imum)?(?:\s+(?:results?|datasets?|records?|rows?|items?|entries?|matches?))?(?:\s+of)?|maxResults)"
        r"\s*[:=]?\s*(\d{1,4})\b",
        re.IGNORECASE,
    ),
    re.compile(
        r"\b(\d{1,4})\s+(?:recent\s+|latest\s+|newest\s+|top\s+|first\s+|matching\s+|related\s+)?"
        r"(?:datasets?|records?|rows?|items?|entries?|matches?|results?|layers?)\b",
        re.IGNORECASE,
    ),
)

_SUMMARY_TAIL = (
    r"(?:(?:the\s+)?(?:arcgis\s+hub\s+|arcgis\s+|gis\s+|open\s+)?"
    r"(?:datasets?|records?|rows?|items?|results?|data|catalog(?:ue)?)\s*)?"
    r"(?:for|of|about|matching|on)?\s*"
)

_LEAD_PATTERNS = (
    re.compile(r"^(?:please\s+)?(?:(?:could|can)\s+you\s+)?", re.IGNORECASE),
    re.compile(
        r"^(?:show|give|return|list|get|find|fetch|search(?:\s+(?:the\s+)?(?:arcgis(?:\s+hub)?|gis|open\s+data)\s+for)?|search(?:\s+for)?|look\s*up|display|collect|export)\s+"
        r"(?:me\s+)?(?:the\s+)?(?:(?:arcgis(?:\s+hub)?|open\s+gis|open\s+data|gis|top|first|latest|newest)\s+)*",
        re.IGNORECASE,
    ),
    re.compile(
        r"^(?:what\s+(?:is|are)\s+)?(?:the\s+)?(?:arcgis\s+hub(?:\s+(?:datasets?|data|records?|items?|catalog(?:ue)?))?|arcgis|gis|open\s+data|datasets?|data|records?|catalog(?:ue)?(?:\s+data)?)"
        r"\s+(?:datasets?\s+|data\s+|records?\s+|rows?\s+|items?\s+)?(?:for|of|about|matching|on)\s+",
        re.IGNORECASE,
    ),
    re.compile(
        r"^(?:arcgis\s+hub|arcgis|gis|open\s+(?:gis\s+)?data)\s+(?:(?:datasets?|data|records?|rows?|items?|catalog(?:ue)?)\s+)?(?:for|of|about|matching|on)\s+",
        re.IGNORECASE,
    ),
    re.compile(
        r"^(?:the\s+)?(?:datasets?|records?|rows?|items?|results?|data|layers?)\s+(?:for|of|about|matching|on)\s+",
        re.IGNORECASE,
    ),
    re.compile(r"^(?:for|about|on|matching)\s+", re.IGNORECASE),
    re.compile(r"^(?:that\s+)?(?:are\s+)?(?:matching|named|for|of|about)\s+", re.IGNORECASE),
    re.compile(r"^summari[sz]e\s+" + _SUMMARY_TAIL, re.IGNORECASE),
    re.compile(r"^(?:summary|analysis|breakdown|overview|report)\s+(?:of|for|about)\s+", re.IGNORECASE),
    re.compile(r"^analy[sz]e\s+" + _SUMMARY_TAIL, re.IGNORECASE),
    re.compile(r"^query\s*[:=]?\s*", re.IGNORECASE),
)

_TRAILING_FILLER_RE = re.compile(
    r"(?:[\s,;:]+(?:please|now|show|return|give|list|display|using\s+apify|on\s+apify|with\s+apify|datasets?|records?|rows?|items?|results?))+$",
    re.IGNORECASE,
)

_STOP_QUERIES = {
    "",
    "a",
    "an",
    "arcgis",
    "arcgis hub",
    "arcgis hub data",
    "arcgis hub datasets",
    "arcgis hub records",
    "catalog",
    "catalogue",
    "data",
    "dataset",
    "datasets",
    "gis",
    "gis data",
    "gis datasets",
    "item",
    "items",
    "layer",
    "layers",
    "list",
    "match",
    "matches",
    "me",
    "open data",
    "open gis data",
    "please",
    "query",
    "record",
    "records",
    "result",
    "results",
    "row",
    "rows",
    "search",
    "summary",
    "term",
    "terms",
    "the",
    "this",
    "that",
}


def _strip_count_phrases(text: str) -> str:
    cleaned = text
    for pattern in _COUNT_PATTERNS:
        cleaned = pattern.sub(" ", cleaned)
    return " ".join(cleaned.split())


def _parse_text(text: str) -> dict:
    """Deterministically extract the Actor input from a plain-text request."""
    out: dict = {}
    best_pos: int | None = None
    for pattern in _COUNT_PATTERNS:
        for match in pattern.finditer(text or ""):
            if best_pos is None or match.start() < best_pos:
                best_pos = match.start()
                out["maxResults"] = int(match.group(1))
            break

    work = _strip_count_phrases(text or "").strip()
    quoted = re.search(r"[\"']([^\"']{1,300})[\"']", work)
    if quoted:
        candidate = quoted.group(1)
    else:
        candidate = work
        if _wants_summary(text or ""):
            lowered = candidate.lower()
            best_idx = -1
            best_len = 0
            for marker in (" for ", " of ", " in ", " about ", " matching "):
                idx = lowered.rfind(marker)
                if idx + len(marker) > best_idx + best_len:
                    best_idx = idx
                    best_len = len(marker)
            if best_idx != -1:
                candidate = candidate[best_idx + best_len:]
        for _ in range(5):
            stripped = candidate
            for pattern in _LEAD_PATTERNS:
                stripped = pattern.sub("", stripped, count=1).strip()
            if stripped == candidate:
                break
            candidate = stripped
        while True:
            reduced = candidate.strip(" \t\r\n,;:?.")
            reduced = _TRAILING_FILLER_RE.sub("", reduced).strip()
            if reduced == candidate:
                break
            candidate = reduced
        candidate = candidate.strip("\"'").strip()
    if candidate and candidate.lower() not in _STOP_QUERIES:
        out["query"] = candidate
    return out


def _wants_summary(text: str) -> bool:
    low = (text or "").lower()
    keywords = (
        "summary",
        "summarize",
        "summarise",
        "statistics",
        "stats",
        "breakdown",
        "analysis",
        "analyze",
        "analyse",
        "report",
        "overview",
        "distribution",
        "average",
        "median",
        "date range",
        "earliest",
        "latest date",
        "created range",
        "modified range",
        "freshness",
        "completeness",
        "coverage",
        "missing",
        "how many",
        "top owners",
        "top organizations",
        "top tags",
        "item types",
        "type distribution",
        "access distribution",
        "license distribution",
        "license breakdown",
        "license",
        "licenses",
        "unique",
    )
    return any(k in low for k in keywords)


def parse_intent(message: dict) -> tuple[str, dict]:
    """Return (skill_id, raw_input) from an A2A Message."""
    data: dict = {}
    texts: list[str] = []
    for part in message.get("parts") or []:
        if not isinstance(part, dict):
            continue
        if isinstance(part.get("data"), dict):
            data.update(part["data"])
        elif isinstance(part.get("text"), str):
            texts.append(part["text"])
    text = " ".join(texts).strip()

    skill = data.pop("skill", None) or data.pop("skillId", None)
    if isinstance(data.get("arguments"), dict):
        args = dict(data.pop("arguments"))
        args.pop("skill", None)
        args.update({k: v for k, v in data.items() if k != "arguments"})
        data = args
    elif isinstance(data.get("input"), dict):
        args = dict(data.pop("input"))
        args.pop("skill", None)
        args.update({k: v for k, v in data.items() if k != "input"})
        data = args

    if text:
        parsed = _maybe_json(text)
        if isinstance(parsed, dict):
            if isinstance(parsed.get("skill"), str) and not skill:
                skill = parsed.pop("skill")
            merged = dict(parsed)
            merged.update(data)
            data = merged
        else:
            for key, value in _parse_text(text).items():
                data.setdefault(key, value)

    if skill is None:
        skill = SKILL_SUMMARY if (text and _wants_summary(text)) else SKILL_CATALOG
    if not isinstance(skill, str) or skill not in SKILL_IDS:
        raise InvalidParams(
            f"unknown skill: {skill!r}; supported skills: {', '.join(SKILL_IDS)}",
            {"skill": str(skill)},
        )
    return skill, data


def _coerce_int(value, field: str) -> int:
    if isinstance(value, bool):
        raise InvalidParams(f"{field} must be an integer", {"field": field})
    if isinstance(value, int):
        return value
    if isinstance(value, str) and re.fullmatch(r"[+-]?\d+", value.strip()):
        return int(value.strip())
    raise InvalidParams(f"{field} must be an integer", {"field": field})


def build_actor_input(raw: dict) -> dict:
    if not isinstance(raw, dict):
        raise InvalidParams("input must be a JSON object")
    unknown = [k for k in raw if k not in ALLOWED_INPUT_KEYS]
    if unknown:
        raise InvalidParams(
            f"unknown input field(s): {', '.join(sorted(map(str, unknown)))}",
            {"allowed": list(ALLOWED_INPUT_KEYS)},
        )

    raw_query = raw.get("query")
    if raw_query is None:
        query = DEFAULT_QUERY
    elif not isinstance(raw_query, str):
        raise InvalidParams("query must be a string", {"field": "query"})
    else:
        query = " ".join(raw_query.split())
        if len(query) < MIN_QUERY_LENGTH:
            raise InvalidParams("query must not be empty", {"field": "query"})
        if len(query) > MAX_QUERY_LENGTH:
            raise InvalidParams(
                f"query must be at most {MAX_QUERY_LENGTH} characters",
                {"field": "query", "max": MAX_QUERY_LENGTH},
            )

    raw_value = raw.get("maxResults")
    if raw_value is None:
        raw_value = DEFAULT_MAX_RESULTS
    value = _coerce_int(raw_value, "maxResults")
    if value < MIN_RESULTS or value > MAX_RESULTS:
        raise InvalidParams(
            f"maxResults must be an integer from {MIN_RESULTS} to {MAX_RESULTS}",
            {"field": "maxResults", "min": MIN_RESULTS, "max": MAX_RESULTS, "value": value},
        )
    return {"query": query, "maxResults": value}


# ---- Deterministic aggregation over returned rows ------------------------------------------------------------------


def _parse_epoch(value):
    if isinstance(value, bool):
        return None
    if isinstance(value, (int, float)):
        if not math.isfinite(value):
            return None
        seconds = value / 1000.0 if abs(value) >= 1e11 else float(value)
        try:
            return datetime.fromtimestamp(seconds, tz=timezone.utc)
        except (OverflowError, OSError, ValueError):
            return None
    if isinstance(value, str):
        text = value.strip()
        if not text:
            return None
        if re.fullmatch(r"[+-]?\d+(?:\.\d+)?", text):
            return _parse_epoch(float(text))
        if text.endswith("Z"):
            text = text[:-1] + "+00:00"
        try:
            parsed = datetime.fromisoformat(text)
        except ValueError:
            return None
        if parsed.tzinfo is None:
            parsed = parsed.replace(tzinfo=timezone.utc)
        return parsed
    return None


def _date_range(values: list) -> dict:
    pairs = []
    for value in values:
        parsed = _parse_epoch(value)
        if parsed is not None:
            pairs.append((parsed, value))
    if not pairs:
        return {"count": 0, "earliest": None, "latest": None}
    earliest = min(pairs, key=lambda pair: (pair[0], str(pair[1])))
    latest = max(pairs, key=lambda pair: (pair[0], str(pair[1])))
    return {"count": len(pairs), "earliest": earliest[1], "latest": latest[1]}


CORE_DATASET_FIELDS = (
    "dataset_id",
    "name",
    "description",
    "owner",
    "source_org",
    "created_at",
    "modified_at",
    "tags",
    "item_type",
    "access",
    "license",
    "dataset_url",
    "source",
    "scraped_at",
)


def _is_missing(value) -> bool:
    if value is None:
        return True
    if isinstance(value, str):
        return not value.strip()
    if isinstance(value, (list, dict)):
        return len(value) == 0
    return False


def _label(value, lower: bool = False) -> str:
    if value is None:
        return "unknown"
    text = str(value).strip()
    if not text:
        return "unknown"
    return text.lower() if lower else text


def _distribution(counter: Counter, field: str) -> list[dict]:
    total = sum(counter.values())
    return [
        {
            field: key,
            "results": count,
            "share": round(count / total, 4) if total else None,
        }
        for key, count in sorted(
            counter.items(),
            key=lambda kv: (-kv[1], str(kv[0]).lower(), str(kv[0])),
        )
    ]


def _row_tags(value) -> set[str]:
    if isinstance(value, str):
        items = value.split(",")
    elif isinstance(value, list):
        items = value
    else:
        items = []
    out: set[str] = set()
    for item in items:
        if isinstance(item, str) and item.strip():
            out.add(item.strip().lower())
    return out


def _row_digest(row: dict) -> dict:
    return {
        "dataset_id": row.get("dataset_id"),
        "name": row.get("name"),
        "owner": row.get("owner"),
        "source_org": row.get("source_org"),
        "item_type": row.get("item_type"),
        "access": row.get("access"),
        "license": row.get("license"),
        "dataset_url": row.get("dataset_url"),
    }


def summarize_catalog(items: list) -> dict:
    rows = [r for r in items if isinstance(r, dict)]
    result_count = len(rows)

    organizations: Counter = Counter()
    owners: Counter = Counter()
    item_types: Counter = Counter()
    access_values: Counter = Counter()
    licenses: Counter = Counter()
    tag_counts: Counter = Counter()
    created_values: list = []
    modified_values: list = []
    missing: Counter = Counter()
    first_result = None

    for row in rows:
        organizations[_label(row.get("source_org"))] += 1
        owners[_label(row.get("owner"))] += 1
        item_types[_label(row.get("item_type"), lower=True)] += 1
        access_values[_label(row.get("access"), lower=True)] += 1
        licenses[_label(row.get("license"), lower=True)] += 1
        for tag in _row_tags(row.get("tags")):
            tag_counts[tag] += 1
        if row.get("created_at") is not None:
            created_values.append(row.get("created_at"))
        if row.get("modified_at") is not None:
            modified_values.append(row.get("modified_at"))
        if first_result is None:
            first_result = _row_digest(row)
        for field in CORE_DATASET_FIELDS:
            if _is_missing(row.get(field)):
                missing[field] += 1

    top_tags = [
        {"tag": tag, "results": count, "share": round(count / result_count, 4) if result_count else None}
        for tag, count in sorted(tag_counts.items(), key=lambda kv: (-kv[1], kv[0]))[:20]
    ]

    return {
        "result_count": result_count,
        "organizations": _distribution(organizations, "organization"),
        "owners": _distribution(owners, "owner"),
        "item_types": _distribution(item_types, "item_type"),
        "access_values": _distribution(access_values, "access"),
        "licenses": _distribution(licenses, "license"),
        "top_tags": top_tags,
        "created": _date_range(created_values),
        "modified": _date_range(modified_values),
        "missing_fields": {field: missing[field] for field in sorted(missing)},
        "first_result": first_result,
        "note": (
            "Computed only from the rows returned by the ArcGIS Hub Datasets Scraper run. organizations "
            "groups by source_org, owners by owner and item_types by lowercased item_type, with missing "
            "values counted as unknown; access_values and licenses use lowercased values with missing "
            "values counted as unknown; top_tags counts lowercased tags across rows and keeps the 20 most "
            "frequent; created and modified report the earliest and latest parseable values from epoch "
            "milliseconds or ISO timestamps; missing_fields counts core output fields with a null or empty "
            "value. No figure is estimated or invented."
        ),
    }


# ---- Apify API client ----------------------------------------------------------------------------------------------


class ApifyClient:
    def __init__(
        self,
        token: str | None = None,
        base_url: str | None = None,
        actor: str | None = None,
        timeout: float | None = None,
        poll_interval: float = 1.0,
    ):
        self.token = (token if token is not None else os.environ.get("APIFY_TOKEN", "")).strip()
        self.base_url = (base_url or os.environ.get("APIFY_BASE_URL") or DEFAULT_APIFY_BASE).rstrip("/")
        self.actor = actor or os.environ.get("A2A_ACTOR_ID") or DEFAULT_ACTOR
        if timeout is None:
            try:
                timeout = float(os.environ.get("A2A_RUN_TIMEOUT", "240"))
            except ValueError:
                timeout = 240.0
        self.timeout = timeout
        self.poll_interval = poll_interval

    def _request(self, method: str, path: str, payload: dict | None = None) -> dict:
        if not self.token:
            raise ConfigError(
                "APIFY_TOKEN is not set on the server; add it to the environment and restart so the agent can run the Actor."
            )
        query = urlencode({"token": self.token})
        url = f"{self.base_url}{path}?{query}"
        data = json.dumps(payload).encode("utf-8") if payload is not None else None
        headers = {"Accept": "application/json", "User-Agent": "arcgis-hub-datasets-a2a/1.0"}
        if data is not None:
            headers["Content-Type"] = "application/json"
        request = Request(url, data=data, method=method, headers=headers)
        try:
            with urlopen(request, timeout=30) as response:
                body = response.read()
        except HTTPError as exc:
            detail = ""
            try:
                detail = exc.read().decode("utf-8", "replace")[:300]
            except Exception:
                pass
            raise ApifyRunError(f"Apify API returned HTTP {exc.code}: {detail or exc.reason}") from None
        except (URLError, TimeoutError, OSError) as exc:
            raise ApifyRunError(f"Apify API request failed: {exc}") from None
        try:
            return json.loads(body.decode("utf-8"))
        except ValueError:
            raise ApifyRunError("Apify API returned a non-JSON response") from None

    def start_run(self, actor_input: dict) -> dict:
        result = self._request("POST", f"/v2/acts/{quote(self.actor, safe='~')}/runs", actor_input)
        data = result.get("data") if isinstance(result, dict) else None
        if not isinstance(data, dict) or not data.get("id"):
            raise ApifyRunError("Apify API did not return a run object")
        return data

    def get_run(self, run_id: str) -> dict:
        result = self._request("GET", f"/v2/actor-runs/{quote(run_id)}")
        return result.get("data") or {}

    def abort_run(self, run_id: str) -> dict:
        result = self._request("POST", f"/v2/actor-runs/{quote(run_id)}/abort")
        return result.get("data") or {}

    def dataset_items(self, dataset_id: str, limit: int = 1000) -> list:
        query = urlencode({"token": self.token, "clean": "true", "limit": str(limit)})
        url = f"{self.base_url}/v2/datasets/{quote(dataset_id)}/items?{query}"
        request = Request(url, method="GET", headers={"Accept": "application/json", "User-Agent": "arcgis-hub-datasets-a2a/1.0"})
        try:
            with urlopen(request, timeout=60) as response:
                payload = json.loads(response.read().decode("utf-8"))
        except HTTPError as exc:
            raise ApifyRunError(f"Apify dataset request returned HTTP {exc.code}") from None
        except (URLError, TimeoutError, OSError, ValueError) as exc:
            raise ApifyRunError(f"Apify dataset request failed: {exc}") from None
        return payload if isinstance(payload, list) else []

    def run_and_collect(self, actor_input: dict, cancel_event: threading.Event | None = None, on_run=None) -> tuple[dict, list]:
        run = self.start_run(actor_input)
        run_id = run["id"]
        if on_run:
            on_run(run)
        deadline = time.time() + self.timeout
        while True:
            if cancel_event is not None and cancel_event.is_set():
                try:
                    self.abort_run(run_id)
                except Exception:
                    pass
                raise TaskCanceled(run_id)
            status = run.get("status")
            if status == "SUCCEEDED":
                break
            if status in {"FAILED", "ABORTED", "TIMED-OUT"}:
                detail = run.get("statusMessage") or status
                raise ApifyRunError(f"Actor run {run_id} ended with {status}: {detail}")
            if time.time() > deadline:
                try:
                    self.abort_run(run_id)
                except Exception:
                    pass
                raise ApifyRunError(f"Actor run {run_id} did not finish within {int(self.timeout)} seconds")
            time.sleep(self.poll_interval)
            run = self.get_run(run_id)
        dataset_id = run.get("defaultDatasetId")
        if not dataset_id:
            raise ApifyRunError(f"Actor run {run_id} succeeded without a default dataset")
        items = self.dataset_items(dataset_id, limit=MAX_RESULTS)
        return run, items


# ---- In-memory task store ------------------------------------------------------------------------------------------


class TaskStore:
    def __init__(self, max_tasks: int = MAX_TASKS):
        self._lock = threading.Lock()
        self._tasks: dict[str, dict] = {}
        self._order: list[str] = []
        self._events: dict[str, threading.Event] = {}
        self._runs: dict[str, str] = {}
        self.max_tasks = max_tasks

    def create(self, context_id: str, message: dict) -> tuple[dict, threading.Event]:
        now = _now()
        task_id = uuid.uuid4().hex
        task = {
            "id": task_id,
            "contextId": context_id,
            "status": {"state": "TASK_STATE_SUBMITTED", "timestamp": now},
            "history": [message],
            "artifacts": [],
        }
        event = threading.Event()
        with self._lock:
            self._tasks[task_id] = task
            self._order.append(task_id)
            self._events[task_id] = event
            while len(self._order) > self.max_tasks:
                old = self._order.pop(0)
                self._tasks.pop(old, None)
                self._events.pop(old, None)
                self._runs.pop(old, None)
        return self._copy(task), event

    def _copy(self, task: dict) -> dict:
        return copy.deepcopy(task)

    def get(self, task_id: str) -> dict | None:
        with self._lock:
            task = self._tasks.get(task_id)
            return self._copy(task) if task else None

    def event(self, task_id: str) -> threading.Event | None:
        with self._lock:
            return self._events.get(task_id)

    def set_run(self, task_id: str, run_id: str) -> None:
        with self._lock:
            self._runs[task_id] = run_id

    def set_state(
        self,
        task_id: str,
        state: str,
        message: dict | None = None,
        artifacts: list | None = None,
        record_history: bool = False,
    ) -> None:
        with self._lock:
            task = self._tasks.get(task_id)
            if not task:
                return
            if task["status"]["state"] in TERMINAL_STATES:
                return
            task["status"]["state"] = state
            task["status"]["timestamp"] = _now()
            if message is not None:
                task["status"]["message"] = message
                if record_history:
                    task["history"].append(message)
            if artifacts is not None:
                task["artifacts"] = artifacts

    def fail(self, task_id: str, text: str) -> None:
        with self._lock:
            task = self._tasks.get(task_id)
            if not task or task["status"]["state"] in TERMINAL_STATES:
                return
            message = _agent_message(text, task_id, task["contextId"])
            task["status"]["state"] = "TASK_STATE_FAILED"
            task["status"]["timestamp"] = _now()
            task["status"]["message"] = message
            task["history"].append(message)

    def cancel(self, task_id: str) -> tuple[dict | None, bool]:
        with self._lock:
            task = self._tasks.get(task_id)
            if not task:
                return None, False
            if task["status"]["state"] in TERMINAL_STATES:
                return self._copy(task), False
            event = self._events.get(task_id)
            if event is not None:
                event.set()
            message = _agent_message("Task canceled by the client.", task_id, task["contextId"])
            task["status"]["state"] = "TASK_STATE_CANCELED"
            task["status"]["timestamp"] = _now()
            task["status"]["message"] = message
            task["history"].append(message)
            return self._copy(task), True

    def list_tasks(self, context_id: str | None, status: str | None, page_size: int, offset: int, history_length: int | None, include_artifacts: bool) -> dict:
        with self._lock:
            tasks = [copy.deepcopy(t) for t in self._tasks.values()]
        tasks.sort(key=lambda t: t["status"].get("timestamp") or "", reverse=True)
        if context_id:
            tasks = [t for t in tasks if t.get("contextId") == context_id]
        if status:
            tasks = [t for t in tasks if t["status"].get("state") == status]
        total = len(tasks)
        page = tasks[offset : offset + page_size]
        rendered = []
        for task in page:
            if history_length is not None:
                if history_length <= 0:
                    task.pop("history", None)
                else:
                    task["history"] = (task.get("history") or [])[-history_length:]
            if not include_artifacts:
                task.pop("artifacts", None)
            rendered.append(task)
        next_offset = offset + page_size
        token = ""
        if next_offset < total:
            token = base64.urlsafe_b64encode(str(next_offset).encode()).decode().rstrip("=")
        return {"tasks": rendered, "nextPageToken": token, "pageSize": page_size, "totalSize": total}


# ---- A2A service ---------------------------------------------------------------------------------------------------


class A2AService:
    def __init__(self, card_template: dict, agents_template: list, client: ApifyClient, store: TaskStore):
        self.card_template = card_template
        self.agents_template = agents_template
        self.client = client
        self.store = store
        self.public_url = ""
        self.bearer_token = ""

    def card_for(self, origin: str) -> dict:
        card = copy.deepcopy(self.card_template)
        interfaces = card.get("supportedInterfaces") or []
        if interfaces:
            interfaces[0]["url"] = origin.rstrip("/") + "/a2a"
        if self.bearer_token:
            card["securitySchemes"] = {
                "bearerAuth": {"httpAuthSecurityScheme": {"scheme": "Bearer"}}
            }
            card["securityRequirements"] = [{"schemes": {"bearerAuth": {"list": []}}}]
        return card

    def agents_for(self, origin: str) -> list:
        clean = origin.rstrip("/")
        catalog = copy.deepcopy(self.agents_template)
        for agent in catalog:
            agent["url"] = clean + "/a2a"
            if "agent_card_url" in agent:
                agent["agent_card_url"] = clean + "/.well-known/agent-card.json"
            if self.bearer_token:
                agent["authentication"] = {"type": "bearer", "header": "Authorization", "scheme": "Bearer"}
        return catalog

    def execute(self, task_id: str, context_id: str, skill: str, actor_input: dict, event: threading.Event) -> None:
        self.store.set_state(
            task_id,
            "TASK_STATE_WORKING",
            _agent_message(
                f"Running ArcGIS Hub Datasets Scraper on Apify for {_params_text(actor_input)}.",
                task_id,
                context_id,
            ),
        )
        try:
            run, items = self.client.run_and_collect(
                actor_input, cancel_event=event, on_run=lambda r: self.store.set_run(task_id, r.get("id", ""))
            )
        except TaskCanceled:
            return
        except ConfigError as exc:
            self.store.fail(task_id, str(exc))
            return
        except ApifyRunError as exc:
            self.store.fail(task_id, f"The ArcGIS Hub Datasets Scraper run failed: {exc}")
            return
        except Exception as exc:  # keep the task machine-readable on unexpected errors
            self.store.fail(task_id, f"Unexpected server error: {exc}")
            return

        if event.is_set():
            return

        payload = {
            "skill": skill,
            "input": actor_input,
            "count": len(items),
            "items": items,
            "runId": run.get("id"),
            "datasetId": run.get("defaultDatasetId"),
            "source": PRODUCT_URL,
        }
        if skill == SKILL_SUMMARY:
            summary = summarize_catalog(items)
            payload["summary"] = summary
            text = _summary_text(summary, actor_input)
        else:
            text = _catalog_text(len(items), actor_input)
        artifact = {
            "artifactId": uuid.uuid4().hex,
            "name": "arcgis-datasets" if skill == SKILL_CATALOG else "arcgis-dataset-summary",
            "description": (
                "Dataset rows returned by the ArcGIS Hub Datasets Scraper Apify Actor."
                if skill == SKILL_CATALOG
                else "Deterministic catalog summary computed from the returned rows."
            ),
            "parts": [
                {"data": payload, "mediaType": "application/json"},
                {"text": text, "mediaType": "text/plain"},
            ],
            "metadata": {
                "provider": "benthepythondev",
                "actor": self.client.actor.replace("~", "/"),
                "product_url": PRODUCT_URL,
                "run_id": run.get("id"),
                "dataset_id": run.get("defaultDatasetId"),
            },
        }
        message = _agent_message(text, task_id, context_id)
        self.store.set_state(task_id, "TASK_STATE_COMPLETED", message, artifacts=[artifact], record_history=True)

    def handle_rpc(self, request: dict, headers: dict) -> dict | None:
        if not isinstance(request, dict):
            raise A2AError(-32600, "Request payload validation error", "INVALID_REQUEST")
        rpc_id = request.get("id")
        if request.get("jsonrpc") != "2.0":
            return _rpc_error(rpc_id, -32600, "Request payload validation error", "INVALID_REQUEST")
        method = request.get("method")
        if not isinstance(method, str) or not method:
            return _rpc_error(rpc_id, -32600, "Request payload validation error", "INVALID_REQUEST")
        params = request.get("params")
        if params is None:
            params = {}
        if not isinstance(params, dict):
            return _rpc_error(rpc_id, -32602, "Invalid parameters", "INVALID_PARAMS")

        version = (headers.get("A2A-Version") or headers.get("a2a-version") or "").strip()
        if version and version not in (A2A_VERSION, A2A_VERSION + ".0", "1"):
            return _rpc_error(
                rpc_id,
                -32009,
                f"Unsupported A2A protocol version: {version}",
                "VERSION_NOT_SUPPORTED",
                {"version": version},
            )

        try:
            result = self.dispatch(method, params)
        except A2AError as exc:
            return _rpc_error(rpc_id, exc.code, exc.message, exc.reason, exc.metadata)
        except Exception as exc:
            return _rpc_error(rpc_id, -32603, "Internal error", "INTERNAL_ERROR", {"detail": str(exc)})

        if "id" not in request:
            return None
        return {"jsonrpc": "2.0", "id": rpc_id, "result": result}

    def dispatch(self, method: str, params: dict):
        if method == "SendMessage":
            return self.send_message(params)
        if method == "GetTask":
            return self.get_task(params)
        if method == "ListTasks":
            return self.list_tasks(params)
        if method == "CancelTask":
            return self.cancel_task(params)
        if method in ("SendStreamingMessage", "SubscribeToTask", "GetExtendedAgentCard"):
            raise A2AError(-32004, f"{method} is not supported by this agent (streaming and extended cards are disabled)", "UNSUPPORTED_OPERATION")
        if method in (
            "CreateTaskPushNotificationConfig",
            "GetTaskPushNotificationConfig",
            "ListTaskPushNotificationConfigs",
            "DeleteTaskPushNotificationConfig",
        ):
            raise A2AError(-32003, "Push notifications are not supported by this agent", "PUSH_NOTIFICATION_NOT_SUPPORTED")
        raise A2AError(-32601, f"Method not found: {method}", "METHOD_NOT_FOUND")

    def send_message(self, params: dict) -> dict:
        message = params.get("message")
        if not isinstance(message, dict):
            raise InvalidParams("message is required", {"field": "message"})
        message_id = message.get("messageId")
        if not isinstance(message_id, str) or not message_id.strip():
            raise InvalidParams("message.messageId is required", {"field": "message.messageId"})
        role = message.get("role")
        if not isinstance(role, str) or role.lower() not in ("role_user", "user"):
            raise InvalidParams("message.role must be ROLE_USER", {"field": "message.role"})
        parts = message.get("parts")
        if not isinstance(parts, list) or not parts:
            raise InvalidParams("message.parts must be a non-empty array", {"field": "message.parts"})
        for idx, part in enumerate(parts):
            if not isinstance(part, dict) or not any(k in part for k in ("text", "raw", "url", "data")):
                raise InvalidParams(f"message.parts[{idx}] must contain text, raw, url or data", {"field": f"message.parts[{idx}]"})

        skill, raw_input = parse_intent(message)
        actor_input = build_actor_input(raw_input)

        context_id = message.get("contextId") or uuid.uuid4().hex
        user_message = {
            "messageId": message_id,
            "role": "ROLE_USER",
            "contextId": context_id,
            "parts": parts,
        }
        if message.get("taskId"):
            user_message["taskId"] = message["taskId"]
        task, event = self.store.create(context_id, user_message)
        configuration = params.get("configuration") or {}
        if not isinstance(configuration, dict):
            raise InvalidParams("configuration must be an object", {"field": "configuration"})
        return_immediately = bool(configuration.get("returnImmediately"))

        if return_immediately:
            thread = threading.Thread(
                target=self.execute, args=(task["id"], context_id, skill, actor_input, event), daemon=True
            )
            thread.start()
            return {"task": task}

        self.execute(task["id"], context_id, skill, actor_input, event)
        return {"task": self.store.get(task["id"]) or task}

    def get_task(self, params: dict) -> dict:
        task_id = params.get("id")
        if not isinstance(task_id, str) or not task_id:
            raise InvalidParams("id is required", {"field": "id"})
        task = self.store.get(task_id)
        if not task:
            raise A2AError(-32001, "Task not found", "TASK_NOT_FOUND", {"taskId": task_id})
        history_length = params.get("historyLength")
        if history_length is not None:
            if isinstance(history_length, bool) or not isinstance(history_length, int) or history_length < 0:
                raise InvalidParams("historyLength must be a non-negative integer", {"field": "historyLength"})
            if history_length == 0:
                task.pop("history", None)
            else:
                task["history"] = (task.get("history") or [])[-history_length:]
        return task

    def list_tasks(self, params: dict) -> dict:
        context_id = params.get("contextId")
        if context_id is not None and not isinstance(context_id, str):
            raise InvalidParams("contextId must be a string", {"field": "contextId"})
        status = params.get("status")
        if status is not None and (not isinstance(status, str) or status not in TASK_STATES):
            raise InvalidParams("status must be a valid TaskState name", {"field": "status"})
        page_size = params.get("pageSize", 20)
        if isinstance(page_size, bool) or not isinstance(page_size, int) or page_size < 1 or page_size > 100:
            raise InvalidParams("pageSize must be an integer from 1 to 100", {"field": "pageSize"})
        page_token = params.get("pageToken") or ""
        offset = 0
        if page_token:
            try:
                padded = page_token + "=" * (-len(page_token) % 4)
                offset = int(base64.urlsafe_b64decode(padded.encode()).decode())
            except Exception:
                raise InvalidParams("pageToken is invalid", {"field": "pageToken"}) from None
            if offset < 0:
                raise InvalidParams("pageToken is invalid", {"field": "pageToken"})
        history_length = params.get("historyLength")
        if history_length is not None and (
            isinstance(history_length, bool) or not isinstance(history_length, int) or history_length < 0
        ):
            raise InvalidParams("historyLength must be a non-negative integer", {"field": "historyLength"})
        include_artifacts = bool(params.get("includeArtifacts", False))
        return self.store.list_tasks(context_id, status, page_size, offset, history_length, include_artifacts)

    def cancel_task(self, params: dict) -> dict:
        task_id = params.get("id")
        if not isinstance(task_id, str) or not task_id:
            raise InvalidParams("id is required", {"field": "id"})
        task, ok = self.store.cancel(task_id)
        if task is None:
            raise A2AError(-32001, "Task not found", "TASK_NOT_FOUND", {"taskId": task_id})
        if not ok:
            raise A2AError(-32002, "Task is not cancelable", "TASK_NOT_CANCELABLE", {"taskId": task_id})
        return task


def _params_text(actor_input: dict) -> str:
    return (
        f"query={actor_input.get('query', DEFAULT_QUERY)!r} "
        f"maxResults={actor_input.get('maxResults', DEFAULT_MAX_RESULTS)}"
    )


def _catalog_text(count: int, actor_input: dict) -> str:
    if count == 0:
        return (
            f"ArcGIS Hub Datasets Scraper returned no dataset rows for {_params_text(actor_input)}. "
            f"The query may have no matching ArcGIS Hub datasets or the run returned an empty dataset; "
            f"the Actor finishes empty instead of failing. "
            f"Actor page: {PRODUCT_URL}"
        )
    return (
        f"ArcGIS Hub Datasets Scraper returned {count} dataset row(s) for {_params_text(actor_input)}. "
        f"Rows are in the task artifact as JSON. Actor page: {PRODUCT_URL}"
    )


def _summary_text(summary: dict, actor_input: dict) -> str:
    if not summary.get("result_count"):
        return (
            f"No ArcGIS Hub dataset rows were returned for {_params_text(actor_input)}, so there is nothing to summarize. "
            f"Actor page: {PRODUCT_URL}"
        )
    parts = [
        f"ArcGIS Hub dataset summary of {summary['result_count']} row(s) for {_params_text(actor_input)}."
    ]
    for label, key, key_field in (
        ("Organizations", "organizations", "organization"),
        ("Owners", "owners", "owner"),
        ("Item types", "item_types", "item_type"),
        ("Access", "access_values", "access"),
        ("Licenses", "licenses", "license"),
    ):
        values = summary.get(key) or []
        if values:
            top = ", ".join(f"{v[key_field]} ({v['results']})" for v in values[:5])
            parts.append(f"{label}: {top}.")
    tags = summary.get("top_tags") or []
    if tags:
        top_tags = ", ".join(f"{t['tag']} ({t['results']})" for t in tags[:5])
        parts.append(f"Top tags: {top_tags}.")
    created = summary.get("created") or {}
    if created.get("count"):
        parts.append(
            f"Created: {created['count']} value(s), earliest {created['earliest']}, "
            f"latest {created['latest']}."
        )
    modified = summary.get("modified") or {}
    if modified.get("count"):
        parts.append(
            f"Modified: {modified['count']} value(s), earliest {modified['earliest']}, "
            f"latest {modified['latest']}."
        )
    if summary.get("missing_fields"):
        fields = ", ".join(f"{key} x{value}" for key, value in summary["missing_fields"].items())
        parts.append(f"Missing values: {fields}.")
    parts.append(f"Actor page: {PRODUCT_URL}")
    return " ".join(parts)


# ---- HTTP layer ----------------------------------------------------------------------------------------------------


class A2AHandler(BaseHTTPRequestHandler):
    server_version = "ArcgisHubDatasetsA2AServer/1.0"
    protocol_version = "HTTP/1.1"

    def log_message(self, fmt, *args):  # never log request paths that could carry tokens
        status = args[1] if len(args) > 1 else ""
        sys.stderr.write(f"[arcgis-hub-datasets-a2a] {self.command} {status}\n")

    def _cors(self) -> None:
        self.send_header("Access-Control-Allow-Origin", "*")
        self.send_header("Access-Control-Allow-Methods", "GET, POST, OPTIONS")
        self.send_header("Access-Control-Allow-Headers", "Content-Type, Authorization, A2A-Version, A2A-Extensions")

    def _send_json(self, status: int, payload, extra_headers: dict | None = None) -> None:
        body = json.dumps(payload, ensure_ascii=False, indent=2).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self._cors()
        for key, value in (extra_headers or {}).items():
            self.send_header(key, value)
        self.end_headers()
        if self.command != "HEAD":
            self.wfile.write(body)

    def _origin(self) -> str:
        public = (self.server.a2a.public_url or "").strip() if hasattr(self.server, "a2a") else ""
        if public:
            return public.rstrip("/")
        host = self.headers.get("Host") or "127.0.0.1"
        proto = self.headers.get("X-Forwarded-Proto") or (
            "http" if host.startswith(("127.0.0.1", "localhost", "[::1]")) else "https"
        )
        return f"{proto}://{host}"

    def do_OPTIONS(self):
        self.send_response(204)
        self.send_header("Content-Length", "0")
        self._cors()
        self.end_headers()

    def do_HEAD(self):
        self.do_GET()

    def do_GET(self):
        path = urlparse(self.path).path
        service: A2AService = self.server.a2a
        if path in ("/.well-known/agent-card.json", "/agent-card.json"):
            card = service.card_for(self._origin())
            body = json.dumps(card, ensure_ascii=False, sort_keys=True).encode("utf-8")
            etag = '"' + hashlib.sha256(body).hexdigest()[:32] + '"'
            if self.headers.get("If-None-Match") == etag:
                self.send_response(304)
                self.send_header("ETag", etag)
                self.send_header("Cache-Control", "public, max-age=3600")
                self._cors()
                self.end_headers()
                return
            self._send_json(200, card, {"Cache-Control": "public, max-age=3600", "ETag": etag})
            return
        if path in ("/.well-known/agents.json", "/agents.json"):
            catalog = service.agents_for(self._origin())
            self._send_json(200, catalog, {"Cache-Control": "public, max-age=3600"})
            return
        if path == "/health":
            self._send_json(200, {"status": "healthy", "service": "arcgis-hub-datasets-a2a", "a2a_version": A2A_VERSION})
            return
        if path in ("/", ""):
            origin = self._origin()
            self._send_json(
                200,
                {
                    "name": "ArcGIS Hub Datasets Scraper A2A agent",
                    "protocol": "A2A 1.0 (JSON-RPC 2.0 binding)",
                    "agent_card": origin + "/.well-known/agent-card.json",
                    "agents_catalog": origin + "/.well-known/agents.json",
                    "rpc_endpoint": origin + "/a2a",
                    "product_url": PRODUCT_URL,
                },
            )
            return
        if path == "/a2a":
            self._send_json(405, {"error": "method_not_allowed", "detail": "POST JSON-RPC 2.0 to /a2a"})
            return
        self._send_json(404, {"error": "not_found"})

    def do_POST(self):
        path = urlparse(self.path).path
        if path not in ("/a2a", "/"):
            self._send_json(404, {"error": "not_found"})
            return
        service: A2AService = self.server.a2a
        token = service.bearer_token
        if token:
            header = self.headers.get("Authorization") or ""
            expected = "Bearer " + token
            if not hmac.compare_digest(header.encode(), expected.encode()):
                self._send_json(401, {"error": "unauthorized", "detail": "Bearer token required"}, {"WWW-Authenticate": "Bearer"})
                return
        length_header = self.headers.get("Content-Length") or "0"
        try:
            length = int(length_header)
        except ValueError:
            length = -1
        if length < 0 or length > MAX_BODY_BYTES:
            self._send_json(413 if length > MAX_BODY_BYTES else 400, {"error": "invalid_body"})
            return
        raw = self.rfile.read(length) if length else b""
        try:
            payload = json.loads(raw.decode("utf-8")) if raw else None
        except (ValueError, UnicodeDecodeError):
            self._send_json(200, _rpc_error(None, -32700, "Invalid JSON payload", "JSON_PARSE_ERROR"))
            return
        headers = {k: v for k, v in self.headers.items()}
        if isinstance(payload, list):
            if not payload:
                self._send_json(200, _rpc_error(None, -32600, "Request payload validation error", "INVALID_REQUEST"))
                return
            responses = []
            for item in payload:
                try:
                    response = service.handle_rpc(item, headers)
                except A2AError as exc:
                    response = _rpc_error(item.get("id") if isinstance(item, dict) else None, exc.code, exc.message, exc.reason, exc.metadata)
                if response is not None:
                    responses.append(response)
            if not responses:
                self.send_response(204)
                self.send_header("Content-Length", "0")
                self._cors()
                self.end_headers()
                return
            self._send_json(200, responses)
            return
        if not isinstance(payload, dict):
            self._send_json(200, _rpc_error(None, -32600, "Request payload validation error", "INVALID_REQUEST"))
            return
        response = service.handle_rpc(payload, headers)
        if response is None:
            self.send_response(204)
            self.send_header("Content-Length", "0")
            self._cors()
            self.end_headers()
            return
        self._send_json(200, response)


class A2AServer(ThreadingHTTPServer):
    daemon_threads = True
    allow_reuse_address = True

    def __init__(self, address, service: A2AService, public_url: str = ""):
        self.a2a = service
        self.a2a.public_url = public_url
        super().__init__(address, A2AHandler)


def load_json(path: pathlib.Path):
    return json.loads(path.read_text(encoding="utf-8"))


def create_server(
    host: str = "127.0.0.1",
    port: int = 8787,
    *,
    client: ApifyClient | None = None,
    store: TaskStore | None = None,
    card: dict | None = None,
    agents: list | None = None,
    public_url: str | None = None,
    bearer_token: str | None = None,
) -> A2AServer:
    card_template = card if card is not None else load_json(CARD_PATH)
    agents_template = agents if agents is not None else load_json(AGENTS_PATH)
    service = A2AService(
        card_template,
        agents_template,
        client or ApifyClient(),
        store or TaskStore(),
    )
    service.bearer_token = (bearer_token if bearer_token is not None else os.environ.get("A2A_BEARER_TOKEN", "")).strip()
    resolved_public = public_url if public_url is not None else os.environ.get("A2A_PUBLIC_URL", "")
    return A2AServer((host, port), service, public_url=resolved_public)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="A2A v1.0 server for the ArcGIS Hub Datasets Scraper Apify Actor")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=8787)
    parser.add_argument("--actor", default=None, help="Apify Actor id (default benthepythondev~arcgis-hub-datasets-scraper)")
    parser.add_argument("--apify-base", default=None, help="Apify API base URL (default https://api.apify.com)")
    parser.add_argument("--max-run-timeout", type=float, default=None, help="seconds to wait for one Actor run")
    args = parser.parse_args(argv)

    client = ApifyClient(actor=args.actor, base_url=args.apify_base, timeout=args.max_run_timeout)
    httpd = create_server(args.host, args.port, client=client)
    print(f"ArcGIS Hub Datasets Scraper A2A server on http://{args.host}:{args.port}")
    print(f"Agent Card: http://{args.host}:{args.port}/.well-known/agent-card.json")
    try:
        httpd.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        httpd.server_close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
