"""SSRF guard: public http(s) targets only; every redirect hop is re-validated."""
from __future__ import annotations

import asyncio
import ipaddress
import socket
from urllib.parse import urljoin, urlparse

import httpx

BLOCKED_HOSTS = {
    "localhost",
    "metadata.google.internal",
    "metadata",
    "kubernetes.default",
    "kubernetes.default.svc",
    "kubernetes.default.svc.cluster.local",
    "host.docker.internal",
    "gateway.docker.internal",
}
BLOCKED_SUFFIXES = (
    ".local",
    ".localhost",
    ".internal",
    ".lan",
    ".home",
    ".corp",
    ".localdomain",
)
NETS = [
    ipaddress.ip_network(n)
    for n in (
        "10.0.0.0/8",
        "172.16.0.0/12",
        "192.168.0.0/16",
        "100.64.0.0/10",
        "fc00::/7",
        "169.254.0.0/16",
        "0.0.0.0/8",
    )
]
MAX_BYTES = 32 * 1024 * 1024  # 32 MB per URL


class Blocked(Exception):
    pass


def bad_ip(ip) -> bool:
    if isinstance(ip, ipaddress.IPv6Address) and ip.ipv4_mapped is not None:
        ip = ip.ipv4_mapped
    if ip.is_loopback or ip.is_link_local or ip.is_unspecified or ip.is_multicast or ip.is_reserved:
        return True
    return any(ip.version == n.version and ip in n for n in NETS)


async def check_url(url: str) -> None:
    p = urlparse(url)
    if p.scheme not in ("http", "https") or not p.hostname:
        raise ValueError("only http(s) URLs are allowed")
    h = p.hostname.lower().rstrip(".").strip("[]")
    if h in BLOCKED_HOSTS or h.endswith(BLOCKED_SUFFIXES):
        raise Blocked("blocked private or internal address")
    try:
        ip = ipaddress.ip_address(h)
        if bad_ip(ip):
            raise Blocked("blocked private or internal address")
        return
    except ValueError:
        pass
    if h.isdigit():
        raise Blocked("blocked numeric host")
    loop = asyncio.get_running_loop()
    try:
        infos = await asyncio.wait_for(
            loop.getaddrinfo(h, None, type=socket.SOCK_STREAM), timeout=10
        )
    except (OSError, asyncio.TimeoutError):
        raise ValueError("DNS lookup failed")
    for info in infos:
        if bad_ip(ipaddress.ip_address(info[4][0])):
            raise Blocked("blocked private or internal address")


async def get(http: httpx.AsyncClient, url: str, hops: int = 6) -> tuple[str, int, str, bytes]:
    """Returns (final_url, status, content_type, body bytes)."""
    cur = url
    for _ in range(hops):
        await check_url(cur)
        async with http.stream("GET", cur, follow_redirects=False) as r:
            if r.status_code in (301, 302, 303, 307, 308) and r.headers.get("location"):
                cur = urljoin(cur, r.headers["location"])
                continue
            chunks: list[bytes] = []
            size = 0
            async for chunk in r.aiter_bytes():
                chunks.append(chunk)
                size += len(chunk)
                if size > MAX_BYTES:
                    raise ValueError(f"response exceeds {MAX_BYTES // (1024 * 1024)} MB limit")
            return str(r.url), r.status_code, r.headers.get("content-type", ""), b"".join(chunks)
    raise ValueError("too many redirects")


async def post_json(http: httpx.AsyncClient, url: str, payload: dict) -> tuple[int, str]:
    """SSRF-guarded JSON POST (no redirects followed)."""
    await check_url(url)
    r = await http.post(url, json=payload, follow_redirects=False)
    return r.status_code, r.text[:500]
