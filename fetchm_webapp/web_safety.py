"""Small guards for a public web page: whose request it is, how often, where it may lead, and what a page may load."""

from __future__ import annotations

import hashlib
import hmac
import ipaddress
import sqlite3
import time
from typing import Any, Mapping
from urllib.parse import urlsplit

# Charts and forms use scripts written in the page, so inline scripts stay allowed. The one other site is Cloudflare's
# visitor counter, which Cloudflare adds to the pages on their way out.
CONTENT_POLICY = "; ".join((
    "default-src 'self'", "script-src 'self' 'unsafe-inline' https://static.cloudflareinsights.com", "style-src 'self' 'unsafe-inline'", "img-src 'self' data: blob:", "font-src 'self' data:",
    "connect-src 'self' https://cloudflareinsights.com", "object-src 'none'", "base-uri 'self'", "form-action 'self'", "frame-ancestors 'self'",
))
SAFETY_HEADERS = {
    "Content-Security-Policy": CONTENT_POLICY,
    "X-Content-Type-Options": "nosniff",
    "Referrer-Policy": "strict-origin-when-cross-origin",
    "Permissions-Policy": "camera=(), microphone=(), geolocation=(), payment=(), usb=()",
}


def visitor_address(headers: Mapping[str, str], remote: str | None) -> str:
    """The visitor's own address. Every request reaches us through Cloudflare's tunnel, so the connection itself always
    has the tunnel's address, and X-Forwarded-For can hold text the visitor wrote."""
    for candidate in (headers.get("CF-Connecting-IP"), remote):
        try:
            return str(ipaddress.ip_address(str(candidate or "").strip()))
        except ValueError:
            continue
    return "unknown"


def shortened_address(address: str) -> str:
    """The network of an address, enough to recognise misuse in the log without keeping who a visitor was."""
    try:
        parsed = ipaddress.ip_address(address)
    except ValueError:
        return "unknown"
    return str(ipaddress.ip_network(f"{parsed}/{24 if parsed.version == 4 else 48}", strict=False))


def limit_group(address: str) -> str:
    """One IPv6 user owns a whole /64, so that counts as one visitor."""
    try:
        parsed = ipaddress.ip_address(address)
    except ValueError:
        return address
    return str(ipaddress.ip_network(f"{parsed}/64", strict=False)) if parsed.version == 6 else str(parsed)


def too_often(db: sqlite3.Connection, secret: str, action: str, who: str, limit: int, seconds: int, now: float | None = None) -> bool:
    """Count one attempt and say whether the visitor had used up the limit before it. All server processes share the count.

    Only a keyed digest of the visitor is stored, and it is removed when it no longer counts.
    """
    now = time.time() if now is None else now
    key = hmac.new(secret.encode(), f"{action}\0{who}".encode(), hashlib.sha256).hexdigest()[:32]
    db.execute("CREATE TABLE IF NOT EXISTS recent_attempts (key TEXT NOT NULL, at REAL NOT NULL, expires REAL NOT NULL)")
    db.execute("CREATE INDEX IF NOT EXISTS recent_attempts_key ON recent_attempts (key, at)")
    db.execute("DELETE FROM recent_attempts WHERE expires < ?", (now,))
    used = int(db.execute("SELECT count(*) FROM recent_attempts WHERE key = ? AND at > ?", (key, now - seconds)).fetchone()[0])
    if used < limit:
        db.execute("INSERT INTO recent_attempts VALUES (?, ?, ?)", (key, now, now + seconds))
    db.commit()
    return used >= limit


def own_path(target: Any) -> str:
    """A path on this site, or nothing. "//other.site", "https://…" and "/\\\\other.site" would lead a visitor away."""
    text = str(target or "")
    if not text.startswith("/") or text.startswith("//") or "\\" in text or any(ord(char) < 32 for char in text):
        return ""
    parts = urlsplit(text)
    return "" if parts.scheme or parts.netloc else text


def password_mark(password_hash: str) -> str:
    """Kept in the session, so a new password ends every older session."""
    return hashlib.sha256(password_hash.encode()).hexdigest()[:16]
