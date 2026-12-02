"""Self-contained HTTP fetcher & format parser driven purely by ``ApiSpec``.

Zero dependency on Oracle, SQLModel, loguru, or tenacity:
- Uses ``httpx.Client`` with ``app/certs/*.pem`` added to the trust store.
- Reads per-host pacing intervals from Neon's ``host_policy`` snapshot
  (longest-suffix match), with zero hardcoded domain tables.
- Applies single-pass ``:KEY`` substitution and restricted ``${VAR}`` secret
  resolution (blocking infrastructure env vars).
- Supports ``page``, ``cursor``, and ``token`` pagination + seam dedup, and
  all tabular/document formats (JSON, XML, CSV/delimited, ZIP delimited,
  HTML table, HTML block, XLSX, XLS).
"""

from __future__ import annotations

import atexit
import csv
import io
import json
import os
import re
import ssl
import threading
import time
import xml.etree.ElementTree as ET
import zipfile
from pathlib import Path
from typing import Any

import httpx

from app.errors import ConfigError, MappingError, ParamError, SessionExpired, SourceRefused, classify
from app.config.session_store import (
    get_session_token,
    load_http_cookies,
    save_http_cookies,
    save_session_tokens,
)
from app.config.spec import ApiSpec, OutputSpec, PagePagination

_PLACEHOLDER_RE = re.compile(r"(?<!\w):(\w+)(?!\w)")
_PAGE_MARKER_RE = re.compile(r"(?<!\w):PAGE(?!\w)")
_ENV_VAR_RE = re.compile(r"\$\{(\w+)\}")
_BLOCKED_ENV_PREFIXES = (
    "ORACLE_", "OCI_", "S3_", "NEON_", "PG", "POSTGRES_", "AWS_", "ADMIN_",
)
_BLOCKED_ENV_NAMES = frozenset({"DATABASE_URL", "SECRET_KEY", "PATH", "HOME", "USER"})
_EXTRA_CA_DIR = Path(__file__).resolve().parent.parent / "certs"

_client: httpx.Client | None = None
_client_lock = threading.Lock()
_pace_lock = threading.Lock()
_next_slot_at: dict[str, float] = {}


def _ssl_context() -> ssl.SSLContext:
    try:
        import certifi
        ctx = ssl.create_default_context(cafile=certifi.where())
    except ImportError:
        ctx = ssl.create_default_context()
    if _EXTRA_CA_DIR.exists():
        for pem in sorted(_EXTRA_CA_DIR.glob("*.pem")):
            ctx.load_verify_locations(cafile=str(pem))
    return ctx


def get_http_client() -> httpx.Client:
    global _client
    with _client_lock:
        if _client is None or _client.is_closed:
            _client = httpx.Client(timeout=30.0, follow_redirects=True, verify=_ssl_context())
            atexit.register(close_http_client)
        return _client


def close_http_client() -> None:
    global _client
    with _client_lock:
        if _client is not None and not _client.is_closed:
            _client.close()
        _client = None


def substitute_placeholders(text: str, params: dict[str, Any]) -> str:
    if not params or ":" not in text:
        return text
    return _PLACEHOLDER_RE.sub(
        lambda m: str(params[m.group(1)]) if m.group(1) in params else m.group(0),
        text,
    )


def resolve_secret_placeholders(text: str) -> str:
    def _rep(match: re.Match[str]) -> str:
        name = match.group(1)
        upper = name.upper()
        if upper in _BLOCKED_ENV_NAMES or upper.startswith(_BLOCKED_ENV_PREFIXES):
            raise PermissionError(f"restricted env var {name!r} cannot be referenced in ApiSpec")
        token = get_session_token(name)
        if token is not None:
            return token
        return os.environ.get(name, match.group(0))

    return _ENV_VAR_RE.sub(_rep, text)


def _resolve_text(text: str, params: dict[str, Any]) -> str:
    return resolve_secret_placeholders(substitute_placeholders(text, params))


def interval_for_host(
    host: str,
    host_policies: dict[str, dict[str, Any]] | None = None,
    api_min: float | None = None,
    default_interval: float = 0.15,
) -> float:
    interval = default_interval
    if host_policies:
        for suffix, policy in sorted(host_policies.items(), key=lambda kv: len(kv[0]), reverse=True):
            if host == suffix or host.endswith("." + suffix):
                interval = float(policy.get("min_interval_sec", default_interval))
                break
    if api_min is not None:
        interval = max(interval, float(api_min))
    return interval


def cooldown_for_host(
    host: str,
    host_policies: dict[str, dict[str, Any]] | None = None,
    default_cooldown: float | None = None,
) -> float:
    """Resolve refusal cooldown window (seconds) for ``host`` by longest suffix match."""
    fallback = float(
        default_cooldown
        if default_cooldown is not None
        else os.environ.get("BLOCK_COOLDOWN_SEC", "600")
    )
    if host_policies and host:
        for suffix, policy in sorted(host_policies.items(), key=lambda kv: len(kv[0]), reverse=True):
            if host == suffix or host.endswith("." + suffix):
                raw = policy.get("cooldown_sec")
                if raw is not None:
                    return max(0.0, float(raw))
                break
    return max(0.0, fallback)


def host_for_api_spec(spec: ApiSpec) -> str:
    """Best-effort target host extraction from ``spec.engine.request.url``."""
    raw_url = spec.engine.request.url or ""
    try:
        resolved = resolve_secret_placeholders(raw_url)
    except Exception:
        resolved = raw_url
    try:
        return httpx.URL(resolved).host or ""
    except Exception:
        return ""


def pace_host(
    url: str,
    host_policies: dict[str, dict[str, Any]] | None = None,
    api_min: float | None = None,
) -> None:
    host = httpx.URL(url).host or ""
    interval = interval_for_host(host, host_policies=host_policies, api_min=api_min)
    if interval <= 0:
        return
    with _pace_lock:
        now = time.monotonic()
        slot = max(now, _next_slot_at.get(host, 0.0))
        _next_slot_at[host] = slot + interval
    sleep_for = slot - time.monotonic()
    if sleep_for > 0:
        time.sleep(sleep_for)


def _extract_json_records(data: Any, selector: str) -> list[dict[str, Any]]:
    if selector == ".":
        if isinstance(data, list):
            return [r for r in data if isinstance(r, dict)]
        return [data] if isinstance(data, dict) else []
    cur = data
    for part in selector.split("."):
        if not isinstance(cur, dict):
            return []
        cur = cur.get(part)
    if cur is None:
        return []
    if isinstance(cur, dict):
        return [cur]
    if isinstance(cur, list):
        return [r for r in cur if isinstance(r, dict)]
    return []


def _extract_json_scalar(data: Any, path: str) -> Any:
    cur = data
    for part in path.split("."):
        if not isinstance(cur, dict):
            return None
        cur = cur.get(part)
    return cur


def _extract_path(data: Any, path: str) -> list[Any]:
    current: list[Any] = [data]
    for seg in path.split("."):
        explode = seg.endswith("[]")
        key = seg[:-2] if explode else seg
        nxt: list[Any] = []
        for item in current:
            if not isinstance(item, dict):
                continue
            val = item.get(key)
            if val is None:
                continue
            nxt.extend(val if explode and isinstance(val, list) else [val])
        current = nxt
    return current


def _rows_to_records(rows: list[list[str]], spec: dict[str, Any]) -> list[dict[str, Any]]:
    skip = int(spec.get("skip_rows", 0))
    if skip:
        rows = rows[skip:]
    has_header = bool(spec.get("has_header", False))
    fields = spec.get("fields")
    if has_header and rows:
        header, rows = rows[0], rows[1:]
        fields = fields or [h.strip() for h in header]
    if not fields:
        raise MappingError("parse spec needs 'fields' or 'has_header': true")
    return [{name: (v.strip() or None) for name, v in zip(fields, row)} for row in rows]


def _extract_xml_records(root: ET.Element, selector: str) -> list[dict[str, Any]]:
    path, _, preferred_attr = selector.partition("#") if "#" in selector else (selector, "", None)
    xpath = path if (path.startswith(".") or "/" in path) else f".//{path.replace('.', '/')}"

    def _child_val(el: ET.Element) -> Any:
        if list(el):
            return _group(el)
        if preferred_attr and preferred_attr in el.attrib:
            return el.get(preferred_attr)
        if "value" in el.attrib:
            return el.get("value")
        if len(el.attrib) == 1:
            return next(iter(el.attrib.values()))
        if len(el.attrib) > 1:
            return dict(el.attrib)
        return el.text.strip() if el.text and el.text.strip() else None

    def _group(el: ET.Element) -> dict[str, Any]:
        grouped: dict[str, list[Any]] = {}
        for child in el:
            grouped.setdefault(child.tag, []).append(_child_val(child))
        return {k: (v[0] if len(v) == 1 else v) for k, v in grouped.items()}

    out: list[dict[str, Any]] = []
    for el in root.findall(xpath):
        out.append(_group(el) if list(el) else dict(el.attrib))
    return out


def _decode_response_text(response: httpx.Response, encoding: str | None) -> str:
    if encoding:
        return response.content.decode(encoding, errors="replace")
    return response.text


def parse_response_for_output(
    response: httpx.Response,
    spec: ApiSpec,
    output: OutputSpec | None = None,
) -> list[dict[str, Any]]:
    """Extract records for one ``OutputSpec`` from an HTTP ``response``."""
    resp_spec = spec.engine.response
    rtype = resp_spec.response_type.lower()
    parse_cfg = resp_spec.parse or {}
    selector = output.selector if output is not None else "."
    merge_fields = output.merge_fields if output is not None else {}

    if rtype == "html_table":
        from bs4 import BeautifulSoup
        soup = BeautifulSoup(_decode_response_text(response, resp_spec.encoding), "html.parser")
        tables = soup.find_all("table")
        if not tables:
            return []
        table = tables[int(parse_cfg.get("table_index", 0))]
        rows = [[c.get_text(" ", strip=True) for c in tr.find_all(["td", "th"])] for tr in table.find_all("tr")]
        return _rows_to_records([r for r in rows if any(r)], parse_cfg)

    if rtype == "html_block":
        from bs4 import BeautifulSoup
        sel = parse_cfg.get("blocks")
        if not sel:
            raise MappingError("response.parse.blocks is required for response_type='html_block'")
        soup = BeautifulSoup(_decode_response_text(response, resp_spec.encoding), "html.parser")
        label_sel = parse_cfg.get("label")
        out: list[dict[str, Any]] = []
        for idx, el in enumerate(soup.select(sel)):
            rec: dict[str, Any] = {"block_index": idx, "html": str(el)}
            if label_sel:
                found = el.select_one(label_sel)
                rec["label"] = found.get_text(" ", strip=True) if found else None
            out.append(rec)
        return out

    if rtype in ("xlsx", "xls"):
        sheet_no = int(parse_cfg.get("sheet", 0))
        if rtype == "xlsx":
            import openpyxl
            book = openpyxl.load_workbook(io.BytesIO(response.content), read_only=True, data_only=True)
            try:
                sheet = book.worksheets[sheet_no]
                cells = [["" if c is None else str(c) for c in row] for row in sheet.iter_rows(values_only=True)]
            finally:
                book.close()
        else:
            import xlrd
            book = xlrd.open_workbook(file_contents=response.content)
            sheet = book.sheet_by_index(sheet_no)
            cells = [["" if c is None else str(c) for c in sheet.row_values(i)] for i in range(sheet.nrows)]
        return _rows_to_records([r for r in cells if any(str(x).strip() for x in r)], parse_cfg)

    if rtype in ("zip_delimited", "delimited"):
        encoding = resp_spec.encoding or parse_cfg.get("encoding", "utf-8")
        if rtype == "zip_delimited":
            with zipfile.ZipFile(io.BytesIO(response.content)) as zf:
                names = zf.namelist()
                if not names:
                    return []
                inner = parse_cfg.get("inner_file") or names[0]
                text = zf.read(inner).decode(encoding)
        else:
            text = response.content.decode(encoding)
        delimiter = parse_cfg.get("delimiter", ",")
        rows = [r for r in csv.reader(io.StringIO(text), delimiter=delimiter) if r]
        return _rows_to_records(rows, parse_cfg)

    content_type = response.headers.get("content-type", "")
    text_body = _decode_response_text(response, resp_spec.encoding)
    is_xml = rtype == "xml" or (rtype == "auto" and ("xml" in content_type or text_body.lstrip().startswith("<")))
    if is_xml:
        root = ET.fromstring(text_body)
        return _extract_xml_records(root, selector)

    data = json.loads(text_body) if resp_spec.encoding else response.json()
    records = _extract_json_records(data, selector)
    if merge_fields and records:
        injected = {target: _extract_json_scalar(data, src) for src, target in merge_fields.items()}
        for rec in records:
            rec.update(injected)
    return records


def parse_response(response: httpx.Response, spec: ApiSpec) -> list[dict[str, Any]]:
    """Extract records for the first configured output (or root ``'.'``)."""
    first = spec.engine.outputs[0] if spec.engine.outputs else None
    return parse_response_for_output(response, spec, first)


def build_http_request(spec: ApiSpec, params: dict[str, Any]) -> dict[str, Any]:
    req = spec.engine.request
    headers = {
        k: (_resolve_text(v, params) if isinstance(v, str) else v)
        for k, v in req.headers.items()
    }
    kwargs: dict[str, Any] = {
        "method": (req.method or "GET").upper(),
        "url": _resolve_text(req.url, params),
        "headers": headers,
    }
    if req.payload_type == "content":
        kwargs["content"] = _resolve_text(req.payload_xml or "", params).encode("utf-8")
    elif req.payload_type in ("data", "json"):
        merged = {**(req.payload_json or {}), **params}
        kwargs[req.payload_type] = {
            k: (resolve_secret_placeholders(v) if isinstance(v, str) else v)
            for k, v in merged.items()
        }
    elif req.payload_type is not None:
        raise ParamError(f"unsupported payload_type={req.payload_type!r}")

    if spec.engine.pacing.timeout_sec is not None:
        kwargs["timeout"] = spec.engine.pacing.timeout_sec
    return kwargs


def _check_markers(response: httpx.Response, spec: ApiSpec, api_id: str) -> None:
    sess = spec.engine.session
    if not sess.logged_out and not sess.blocked:
        return
    head = response.content[:4]
    body = "" if head[:2] == b"PK" or head == b"%PDF" else response.text[:4000]
    if sess.logged_out and sess.logged_out in body:
        raise SessionExpired(f"{api_id}: reply matched logged_out marker {sess.logged_out!r}")
    if sess.blocked and sess.blocked in body:
        raise SourceRefused(
            f"{api_id}: reply matched blocked marker {sess.blocked!r}",
            host=httpx.URL(str(response.url)).host or "",
        )


def http_state_key(api_id: str, spec: ApiSpec) -> str:
    if spec.engine.session.state:
        return str(spec.engine.session.state)
    return httpx.URL(spec.engine.request.url).host or api_id.lower()


def _load_cookies_for_spec(api_id: str, spec: ApiSpec) -> dict[str, str]:
    sess = spec.engine.session
    if not (sess.login or sess.state):
        return {}
    cookies = load_http_cookies(http_state_key(api_id, spec))
    return {str(c["name"]): str(c["value"]) for c in cookies if c.get("name")}


def _persist_env_from_response(
    resp: httpx.Response,
    spec: ApiSpec,
    *,
    strict: bool = False,
    api_id: str = "",
) -> list[str]:
    """Extract ``response.persist_env`` values from ``resp`` and save to ``session_store``."""
    persist_map = spec.engine.response.persist_env or {}
    if not persist_map:
        return []
    token_updates: dict[str, Any] = {}
    raw_json: Any = None
    try:
        raw_json = resp.json()
    except Exception:
        raw_json = None

    if isinstance(raw_json, dict):
        for field_path, env_key in persist_map.items():
            val = _extract_json_scalar(raw_json, field_path)
            if val is not None and not isinstance(val, (dict, list)):
                token_updates[env_key] = val

    if not token_updates:
        recs = parse_response_for_output(resp, spec, None)
        if recs:
            for field_name, env_key in persist_map.items():
                val = recs[0].get(field_name)
                if val is not None:
                    token_updates[env_key] = val

    if not token_updates:
        if strict:
            raise SessionExpired(f"{api_id}: auth response missing persist_env fields {list(persist_map)}")
        return []
    written = save_session_tokens(token_updates)
    return sorted(written.keys())


def run_http_auth(
    api_id: str,
    spec: ApiSpec,
    params: dict[str, Any] | None = None,
    *,
    host_policies: dict[str, dict[str, Any]] | None = None,
) -> dict[str, Any]:
    """Execute an HTTP ``output_type='AUTH'`` request (cookie login and/or ``persist_env`` OAuth token).

    Never writes Parquet files to object storage. Returns summary metadata
    (``cookie_path`` and/or ``persisted_tokens``).
    """
    kwargs = build_http_request(spec, params or {})
    pace_host(kwargs["url"], host_policies=host_policies, api_min=spec.engine.pacing.min_interval_sec)
    persisted_tokens: list[str] = []
    cookie_path: Path | None = None

    with httpx.Client(timeout=30.0, follow_redirects=True, verify=_ssl_context()) as client:
        resp = client.request(**kwargs)
        resp.raise_for_status()
        expect = spec.engine.session.expect
        if expect and expect not in resp.text:
            raise SessionExpired(f"{api_id}: auth response did not match expect marker {expect!r}")

        if spec.engine.response.persist_env:
            persisted_tokens = _persist_env_from_response(resp, spec, strict=True, api_id=api_id)

        if spec.engine.response.response_type.lower() == "session" or client.cookies.jar:
            default_domain = httpx.URL(str(resp.url)).host or ""
            serialized: list[dict[str, Any]] = []
            for c in client.cookies.jar:
                serialized.append({
                    "name": c.name,
                    "value": c.value or "",
                    "domain": c.domain or default_domain,
                    "path": c.path or "/",
                    "secure": bool(c.secure),
                    "httpOnly": False,
                })
            if serialized or spec.engine.response.response_type.lower() == "session":
                cookie_path = save_http_cookies(http_state_key(api_id, spec), serialized)

    return {
        "cookie_path": str(cookie_path) if cookie_path else None,
        "persisted_tokens": persisted_tokens,
    }


def run_http_session_login(
    api_id: str,
    spec: ApiSpec,
    params: dict[str, Any] | None = None,
    *,
    host_policies: dict[str, dict[str, Any]] | None = None,
) -> Path | None:
    """Backwards-compatible wrapper around :func:`run_http_auth`."""
    res = run_http_auth(api_id, spec, params, host_policies=host_policies)
    return Path(res["cookie_path"]) if res.get("cookie_path") else None


def fetch_http_binary(
    api_id: str,
    spec: ApiSpec,
    params: dict[str, Any],
    *,
    host_policies: dict[str, dict[str, Any]] | None = None,
) -> tuple[str, bytes]:
    """Fetch a binary HTTP download and return ``(fallback_filename, content_bytes)``."""
    resp = fetch_once(api_id, spec, params, host_policies=host_policies)
    cd = resp.headers.get("content-disposition", "")
    m = re.search(r'filename\*?=(?:UTF-8\'\')?"?([^";\r\n]+)"?', cd, flags=re.IGNORECASE)
    if m:
        fname = m.group(1).strip()
    else:
        fname = Path(httpx.URL(str(resp.url)).path).name or f"{api_id.lower()}.bin"
    return fname, resp.content


def fetch_once(
    api_id: str,
    spec: ApiSpec,
    params: dict[str, Any],
    *,
    host_policies: dict[str, dict[str, Any]] | None = None,
    max_attempts: int | None = None,
) -> httpx.Response:
    attempts = max_attempts or spec.engine.pacing.max_retries or 3
    last_exc: BaseException | None = None
    for attempt in range(1, attempts + 1):
        try:
            kwargs = build_http_request(spec, params)
            saved_cookies = _load_cookies_for_spec(api_id, spec)
            if saved_cookies:
                kwargs["cookies"] = saved_cookies
            pace_host(kwargs["url"], host_policies=host_policies, api_min=spec.engine.pacing.min_interval_sec)
            resp = get_http_client().request(**kwargs)
            _check_markers(resp, spec, api_id)
            resp.raise_for_status()
            return resp
        except Exception as exc:
            err = classify(exc)
            last_exc = err
            if not err.retryable or attempt >= attempts:
                raise err from exc
            time.sleep(min(10.0, float(2 ** (attempt - 1))))
    raise last_exc or ConfigError(f"{api_id}: fetch failed")


def _merge_page_records(
    accumulated: list[dict[str, Any]],
    seen: dict[str, int],
    page_records: list[dict[str, Any]],
    identity_field: str | None = None,
) -> None:
    for rec in page_records:
        if identity_field and identity_field in rec:
            ident = f"@{rec[identity_field]}"
        else:
            ident = json.dumps(rec, sort_keys=True, default=str)
        if ident in seen:
            accumulated[seen[ident]] = rec
        else:
            seen[ident] = len(accumulated)
            accumulated.append(rec)


def _effective_pagination(spec: ApiSpec):
    """Explicit ``engine.pagination`` wins; otherwise implicit ``:PAGE`` marker
    in url/payload means 1-based page pagination (matching v2)."""
    if spec.engine.pagination is not None:
        return spec.engine.pagination
    req = spec.engine.request
    template = (req.url or "") + (req.payload_xml or "")
    if _PAGE_MARKER_RE.search(template) or "PAGE" in (req.payload_json or {}):
        return PagePagination(mode="page", param="PAGE", start=1)
    return None


def collect_http_outputs(
    api_id: str,
    spec: ApiSpec,
    params: dict[str, Any],
    *,
    host_policies: dict[str, dict[str, Any]] | None = None,
) -> dict[str, list[dict[str, Any]]]:
    """Fetch (with optional pagination) records for every ``OutputSpec`` in ``spec.engine.outputs``.

    Returns ``{target_name: records}`` preserving the order of ``spec.engine.outputs``.
    """
    outputs = spec.engine.outputs
    if not outputs:
        return {}
    work_params = dict(params)
    accum: dict[str, list[dict[str, Any]]] = {out.target_name: [] for out in outputs}
    seen: dict[str, dict[str, int]] = {out.target_name: {} for out in outputs}

    pag = _effective_pagination(spec)
    if pag is None:
        resp = fetch_once(api_id, spec, work_params, host_policies=host_policies)
        _persist_env_from_response(resp, spec, api_id=api_id)
        for out in outputs:
            accum[out.target_name] = parse_response_for_output(resp, spec, out)
        return accum

    page_delay = spec.engine.pacing.page_delay_sec
    if page_delay is None:
        page_delay = float(os.environ.get("PAGE_DELAY_SEC", "0.3"))

    if pag.mode == "page":
        work_params[pag.param] = pag.start

    primary_out = outputs[0]
    previous: list[dict[str, Any]] | None = None
    cursor_field = pag.from_path.split(".")[-1] if pag.mode == "cursor" else None

    for _ in range(1, pag.max_pages + 1):
        resp = fetch_once(api_id, spec, work_params, host_policies=host_policies)
        primary_recs = parse_response_for_output(resp, spec, primary_out)
        if not primary_recs or primary_recs == previous:
            break
        _merge_page_records(accum[primary_out.target_name], seen[primary_out.target_name], primary_recs, cursor_field)
        for out in outputs[1:]:
            extra_recs = parse_response_for_output(resp, spec, out)
            if extra_recs:
                _merge_page_records(accum[out.target_name], seen[out.target_name], extra_recs)
        previous = primary_recs

        # Advance continuation cursor/page/token
        if pag.mode == "page":
            work_params[pag.param] = int(work_params.get(pag.param, pag.start)) + 1
        elif pag.mode == "cursor":
            if pag.min_records is not None and len(primary_recs) < pag.min_records:
                break
            try:
                body = resp.json()
            except Exception:
                body = {}
            vals = _extract_path(body, pag.from_path)
            if not vals:
                break
            nxt = min(vals) if pag.pick == "min" else max(vals)
            if work_params.get(pag.param) == nxt:
                break
            work_params[pag.param] = nxt
        elif pag.mode == "token":
            try:
                body = resp.json()
            except Exception:
                body = {}
            if pag.continue_when:
                src = pag.continue_when["source"]
                actual = resp.headers.get(src[7:]) if src.startswith("header:") else (_extract_path(body, src) or [None])[0]
                if actual not in pag.continue_when.get("in", []):
                    break
            ok = True
            for p_name, src in pag.params.items():
                val = resp.headers.get(src[7:]) if src.startswith("header:") else (_extract_path(body, src) or [None])[0]
                if val is None:
                    ok = False
                    break
                work_params[p_name] = val
            if not ok:
                break
        else:
            break

        if page_delay > 0:
            time.sleep(page_delay)

    return accum


def collect_http_records(
    api_id: str,
    spec: ApiSpec,
    params: dict[str, Any],
    *,
    host_policies: dict[str, dict[str, Any]] | None = None,
) -> list[dict[str, Any]]:
    """Fetch (with optional pagination) and parse records for the first output of one HTTP ``ApiSpec``."""
    outputs = collect_http_outputs(api_id, spec, params, host_policies=host_policies)
    if not outputs:
        return []
    return next(iter(outputs.values()))
