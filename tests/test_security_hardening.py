"""Security hardening tests for SSRF redirects, download caps, HTTP guards, config bounds, and error envelopes."""

from __future__ import annotations

import json
import socket
from pathlib import Path
from unittest.mock import patch

import httpx
import pytest
from fastmcp import FastMCP
from fastmcp.client import Client

from cityops_mcp.config import Settings
from cityops_mcp.embedder import DeterministicHashEmbedder
from cityops_mcp.etl import _stream_verified_download
from cityops_mcp.security import validate_dataset_url, verify_host_resolves_public
from cityops_mcp.server import build_http_app, create_server


def _extract_text(call_result: object) -> str:
    content = getattr(call_result, "content", call_result)
    if isinstance(content, list) and content:
        return str(getattr(content[0], "text", content[0]))
    return str(content)


@pytest.mark.parametrize(
    "blocked_url",
    [
        "https://storage.data.gov.my@evil.example/ridership.parquet",
        "https://user:pass@storage.data.gov.my/transportation/ridership.parquet",
        "https://storage.data.gov.my:8443/transportation/ridership.parquet",
        "https://storage.data.gov.my:80/transportation/ridership.parquet",
    ],
)
def test_dataset_url_validator_blocks_userinfo_and_non_443_ports(blocked_url: str) -> None:
    with pytest.raises(ValueError):
        validate_dataset_url(blocked_url)


@pytest.mark.parametrize(
    "non_public_ip",
    [
        "127.0.0.1",
        "169.254.169.254",
        "10.0.0.5",
        "192.168.1.10",
        "::1",
        "::ffff:169.254.169.254",
    ],
)
def test_verify_host_resolves_public_rejects_private_and_metadata_ips(non_public_ip: str) -> None:
    family = socket.AF_INET6 if ":" in non_public_ip else socket.AF_INET
    fake_info = [(family, socket.SOCK_STREAM, 6, "", (non_public_ip, 443))]
    with (
        patch("cityops_mcp.security.socket.getaddrinfo", return_value=fake_info),
        pytest.raises(ValueError, match="non-public address"),
    ):
        verify_host_resolves_public("storage.data.gov.my")


def test_verify_host_resolves_public_accepts_global_ipv4() -> None:
    fake_info = [(socket.AF_INET, socket.SOCK_STREAM, 6, "", ("104.21.10.5", 443))]
    with patch("cityops_mcp.security.socket.getaddrinfo", return_value=fake_info):
        verify_host_resolves_public("storage.data.gov.my")


def test_stream_download_blocks_redirect_to_untrusted_host(tmp_path: Path) -> None:
    visited_hosts: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        visited_hosts.append(request.url.host)
        return httpx.Response(302, headers={"Location": "https://evil.example/steal.parquet"})

    transport = httpx.MockTransport(handler)
    with (
        patch("cityops_mcp.etl.verify_host_resolves_public"),
        httpx.Client(transport=transport, follow_redirects=False) as client,
        pytest.raises(ValueError, match="not in allowlist"),
    ):
        _stream_verified_download(
            client=client,
            start_url="https://storage.data.gov.my/transportation/ridership_headline.parquet",
            target=tmp_path / "out.parquet",
            max_download_bytes=1024 * 1024,
        )

    assert visited_hosts == ["storage.data.gov.my"]
    assert not (tmp_path / "out.parquet").exists()


def test_stream_download_enforces_max_bytes_and_cleans_up_part_file(tmp_path: Path) -> None:
    def handler(_request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, content=b"x" * 2048)

    transport = httpx.MockTransport(handler)
    target = tmp_path / "oversized.parquet"
    with (
        patch("cityops_mcp.etl.verify_host_resolves_public"),
        httpx.Client(transport=transport, follow_redirects=False) as client,
        pytest.raises(ValueError, match="exceeds limit|exceeded maximum allowed size"),
    ):
        _stream_verified_download(
            client=client,
            start_url="https://storage.data.gov.my/transportation/ridership_headline.parquet",
            target=target,
            max_download_bytes=1024,
        )

    assert not target.exists()
    assert not target.with_suffix(".parquet.part").exists()


@pytest.mark.parametrize(
    ("env_var", "bad_value"),
    [
        ("CITYOPS_MCP_PORT", "0"),
        ("CITYOPS_MCP_PORT", "70000"),
        ("CITYOPS_EMBEDDING_DIM", "0"),
        ("CITYOPS_EMBEDDING_DIM", "9999"),
        ("CITYOPS_SEMANTIC_DEDUP_THRESHOLD", "1.5"),
        ("CITYOPS_SEMANTIC_DEDUP_THRESHOLD", "0.0"),
        ("CITYOPS_EMBEDDER", "unsupported_backend"),
        ("CITYOPS_MAX_DOWNLOAD_BYTES", "512"),
    ],
)
def test_settings_from_env_fails_closed_on_invalid_bounds(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    env_var: str,
    bad_value: str,
) -> None:
    monkeypatch.setenv(env_var, bad_value)
    with pytest.raises(ValueError):
        Settings.from_env(data_dir_override=tmp_path)


async def test_http_app_attaches_security_headers_on_health_endpoint(mcp_server: FastMCP) -> None:
    app = build_http_app(mcp_server)
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app),
        base_url="http://127.0.0.1:8000",
    ) as client:
        resp = await client.get("/health")

    assert resp.status_code == 200
    assert resp.headers["x-content-type-options"] == "nosniff"
    assert resp.headers["x-frame-options"] == "DENY"
    assert resp.headers["content-security-policy"] == "default-src 'none'"
    assert resp.headers["cache-control"] == "no-store"
    assert resp.headers["referrer-policy"] == "no-referrer"
    assert resp.headers["permissions-policy"] == "geolocation=(), microphone=(), camera=()"


async def test_http_app_rejects_untrusted_host_header_with_421(mcp_server: FastMCP) -> None:
    app = build_http_app(mcp_server)
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app),
        base_url="http://127.0.0.1:8000",
    ) as client:
        resp = await client.get("/health", headers={"Host": "evil.example:8000"})

    assert resp.status_code == 421


async def test_http_app_rejects_cross_origin_browser_request_with_403(mcp_server: FastMCP) -> None:
    app = build_http_app(mcp_server)
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app),
        base_url="http://127.0.0.1:8000",
    ) as client:
        resp = await client.get("/health", headers={"Origin": "https://evil.example"})

    assert resp.status_code == 403


async def test_http_app_accepts_docker_service_host_header(mcp_server: FastMCP) -> None:
    app = build_http_app(mcp_server)
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app),
        base_url="http://cityops-mcp:8000",
    ) as client:
        resp = await client.get("/health")

    assert resp.status_code == 200
    assert resp.json()["status"] == "ok"


async def test_mcp_tool_sanitizes_sqlite_storage_errors_without_leaking_paths(tmp_path: Path) -> None:
    data_dir = tmp_path / "corrupt_secret_dir"
    data_dir.mkdir(parents=True)
    corrupt_db = data_dir / "cityops_analytics.db"
    corrupt_db.write_bytes(b"not a valid sqlite database header")

    settings = Settings.from_env(data_dir_override=data_dir)
    server = create_server(settings=settings, embedder=DeterministicHashEmbedder(dimension=384))
    async with Client(server) as client:
        res = await client.call_tool(
            "detect_corridor_anomalies",
            {"start_date": "2026-11-24", "end_date": "2026-11-30"},
        )

    payload = json.loads(_extract_text(res))
    assert payload["code"] == "storage_error"
    assert "corrupt_secret_dir" not in payload["error"]
    assert "sqlite" not in payload["error"].lower()
