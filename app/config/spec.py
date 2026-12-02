"""Strict Pydantic v2 schemas for v3 ``api_mst.spec_json``, ``api_job``, ``etl_job``, and ``duckdb_view``.

``spec_json`` is split into two top-level namespaces:
- ``engine`` (strict, ``extra="forbid"``): single-input -> ``outputs[]`` array
  primitives understood by the frozen Python engine. Typos fail immediately.
- ``ext`` (free-form ``dict[str, Any]``): ignored by Python so DB/SQL operators
  can attach custom metadata without touching Python code or table DDL.
"""

from __future__ import annotations

from typing import Annotated, Any, Literal

from pydantic import AliasChoices, BaseModel, ConfigDict, Field, model_validator


class _StrictModel(BaseModel):
    model_config = ConfigDict(extra="forbid")


class RequestSpec(_StrictModel):
    method: Literal["GET", "POST"] | None = None
    url: str = Field(min_length=1)
    headers: dict[str, Any] = Field(default_factory=dict)
    payload_type: Literal["json", "data", "content"] | None = None
    payload_json: dict[str, Any] | None = None
    payload_xml: str | None = None
    behavior: list[dict[str, Any]] | None = None

    @model_validator(mode="after")
    def _validate_payload_consistency(self) -> "RequestSpec":
        if self.payload_type in ("json", "data") and self.payload_json is None:
            raise ValueError(f"payload_type={self.payload_type!r} requires payload_json")
        if self.payload_type == "content" and not self.payload_xml:
            raise ValueError("payload_type='content' requires non-empty payload_xml")
        if self.payload_type is None and (self.payload_json is not None or self.payload_xml is not None):
            raise ValueError("payload_json/payload_xml requires payload_type to be set")
        if self.behavior is not None and self.payload_type is not None:
            raise ValueError("behavior (BROWSER) cannot be combined with HTTP payload_type")
        return self


class PagePagination(_StrictModel):
    mode: Literal["page"] = "page"
    param: str = "PAGE"
    # 0-indexed pagers exist (e.g. Spring Data JPA endpoints like PLUS ETF)
    start: int = Field(default=1, ge=0)
    max_pages: int = Field(default=100, ge=1)


class CursorPagination(_StrictModel):
    mode: Literal["cursor"] = "cursor"
    param: str
    from_path: str = Field(alias="from")
    pick: Literal["min", "max"] = "min"
    min_records: int | None = Field(default=None, ge=0)
    max_pages: int = Field(default=100, ge=1)

    model_config = ConfigDict(extra="forbid", populate_by_name=True)


class TokenPagination(_StrictModel):
    mode: Literal["token"] = "token"
    params: dict[str, str]
    continue_when: dict[str, Any] | None = None
    max_pages: int = Field(default=100, ge=1)


class BrowserPagination(_StrictModel):
    mode: Literal["click", "scroll"]
    selector: str | None = None
    wait_for: str | None = None
    max_pages: int = Field(default=20, ge=1)


PaginationSpec = Annotated[
    PagePagination | CursorPagination | TokenPagination | BrowserPagination,
    Field(discriminator="mode"),
]


class ResponseSpec(_StrictModel):
    """Common response decoding & auth token persistence rules for one API call."""

    response_type: Literal[
        "auto", "json", "xml", "delimited", "zip_delimited",
        "html_table", "html_block", "xlsx", "xls", "binary",
        "dom", "xhr", "session",
    ] = "auto"
    encoding: str | None = None
    parse: dict[str, Any] = Field(default_factory=dict)
    persist_env: dict[str, str] = Field(default_factory=dict)

    @model_validator(mode="after")
    def _validate_parse_rules(self) -> "ResponseSpec":
        rt = self.response_type
        p = self.parse or {}
        if rt == "html_block" and not p.get("blocks"):
            raise ValueError("response_type='html_block' requires response.parse.blocks CSS selector")
        if rt in ("delimited", "zip_delimited") and not p.get("has_header") and not p.get("fields"):
            raise ValueError(f"response_type={rt!r} requires response.parse.fields or has_header=True")
        return self


class ExecutionSpec(_StrictModel):
    """Request-level idempotency & repeat behavior."""

    job_key_params: list[str] = Field(default_factory=list)
    is_repeated: bool = False


CleanseFilterName = Literal[
    "strip",
    "blank_to_null",
    "dash_to_null",
    "strip_comma",
    "digits_only",
    "to_float",
    "to_int",
    "to_str",
    "lower",
    "upper",
]


class CleanseSpec(_StrictModel):
    """Config-driven mechanical cleansing replacing per-vendor ORM mixins."""

    lowercase_keys: bool = True
    rename: dict[str, str] = Field(default_factory=dict)
    rules: dict[str, list[CleanseFilterName]] = Field(default_factory=dict)
    keep_columns: list[str] | None = None
    drop_columns: list[str] = Field(default_factory=list)


class ValidationSpec(_StrictModel):
    """Pre-publish data quality checks preventing silent 200-OK garbage loads."""

    empty_policy: Literal["succeed", "pending", "keep_previous", "fail"] = "succeed"
    min_rows: int = Field(default=0, ge=0)
    not_null_fields: list[str] = Field(default_factory=list)
    forbidden_values: list[str] = Field(default_factory=list)
    unique_keys: list[str] = Field(default_factory=list)


class SessionSpec(_StrictModel):
    login: str | None = None
    logged_out: str | None = None
    blocked: str | None = None
    expect: str | None = None
    state: str | None = None


class PacingSpec(_StrictModel):
    min_interval_sec: float | None = Field(default=None, ge=0)
    page_delay_sec: float | None = Field(default=None, ge=0)
    timeout_sec: float | None = Field(default=None, gt=0)
    max_retries: int | None = Field(default=None, ge=1, le=10)


class FileStagingSpec(_StrictModel):
    """File naming / unzip options for ``layer='binary'`` (``output_type='FILE'``).

    Folder name is always derived from ``OutputSpec.target_name``
    (``v3/binary/<target_name>/<filename>``).
    """

    name: str | None = None
    unzip: bool = False


class OutputSpec(_StrictModel):
    """One self-contained output pipeline inside ``engine.outputs[]``.

    Supports 0..N outputs per API call:
    - ``output_type='AUTH'``: ``outputs=[]`` (no bucket writes)
    - ``output_type='PARQUET'``: 1..N outputs (e.g. ``output1`` + ``output2``)
    - ``output_type='FILE'``: 1 output with ``layer='binary'`` + ``staging``
    """

    selector: str = "."
    target_name: str = Field(min_length=1, pattern=r"^[a-z0-9_]+$")
    layer: Literal["raw_clean", "snapshot", "daily", "monthly", "mart", "binary"] = "raw_clean"
    target_buckets: list[str] = Field(default_factory=lambda: ["oci"], min_length=1)
    merge_fields: dict[str, str] = Field(default_factory=dict)
    row_stamp: dict[str, str] = Field(default_factory=dict)
    snapshot_column: str | None = None
    cleanse: CleanseSpec = Field(default_factory=CleanseSpec)
    validation: ValidationSpec = Field(default_factory=ValidationSpec)
    staging: FileStagingSpec | None = None


class EngineSpec(_StrictModel):
    request: RequestSpec
    pagination: PaginationSpec | None = None
    response: ResponseSpec = Field(default_factory=ResponseSpec)
    execution: ExecutionSpec = Field(default_factory=ExecutionSpec)
    session: SessionSpec = Field(default_factory=SessionSpec)
    pacing: PacingSpec = Field(default_factory=PacingSpec)
    outputs: list[OutputSpec] = Field(default_factory=list)

    @model_validator(mode="after")
    def _validate_cross_fields(self) -> "EngineSpec":
        seen_targets: set[tuple[str, str]] = set()
        for out in self.outputs:
            if out.snapshot_column and not self.execution.is_repeated:
                raise ValueError(
                    f"output {out.target_name!r}: snapshot_column requires execution.is_repeated=True"
                )
            key = (out.layer, out.target_name)
            if key in seen_targets:
                raise ValueError(f"duplicate output target ({out.layer}, {out.target_name}) in engine.outputs")
            seen_targets.add(key)
        return self


class ApiSpec(_StrictModel):
    """Root schema for ``api_mst.spec_json``."""

    engine: EngineSpec
    ext: dict[str, Any] = Field(default_factory=dict)


class ScrapeJobSpec(_StrictModel):
    """Parameter & save-mode validation for ``api_job`` rows."""

    params: dict[str, Any] = Field(default_factory=dict)
    save_mode: Literal["overwrite", "append"] = "overwrite"


class EtlJobSpec(_StrictModel):
    """Row schema for ``etl_job`` (DuckDB snapshot / daily / monthly / mart ETL)."""

    job_id: str = Field(min_length=1)
    sql_text: str = Field(min_length=1, validation_alias=AliasChoices("sql_text", "sql"))
    output_layer: Literal["snapshot", "daily", "monthly", "mart"] = "daily"
    target_name: str = Field(min_length=1, pattern=r"^[a-z0-9_]+$")
    prefix: str = "v3"
    target_buckets: list[str] = Field(
        default_factory=lambda: ["oci"],
        min_length=1,
        validation_alias=AliasChoices("target_buckets", "targets"),
    )
    memory_limit: str = "1GB"
    threads: int = Field(default=2, ge=1, le=8)
    min_rows: int = Field(default=0, ge=0)

    model_config = ConfigDict(extra="forbid", populate_by_name=True)


class DuckDBViewSpec(_StrictModel):
    """Row schema for ``duckdb_view`` (declarative TEMP VIEW registry for DuckDB)."""

    view_name: str = Field(min_length=1, pattern=r"^[a-z][a-z0-9_]*$")
    sql_text: str = Field(min_length=1)
    fallback_sql: str | None = None
    is_active: bool = True
    note: str | None = None


# Backwards-compatible aliases
ContractSpec = ValidationSpec
DuckDBJobSpec = EtlJobSpec


def export_spec_json_schema() -> dict[str, Any]:
    """Generate JSON Schema for DB/API validation and admin form rendering."""
    return ApiSpec.model_json_schema()
