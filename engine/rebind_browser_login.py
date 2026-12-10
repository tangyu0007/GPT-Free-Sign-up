"""One-account ChatGPT web login for the email-rebind worker.

Reads credentials from stdin, writes one JSON result to stdout.  No account
password, TOTP secret, code, proxy credential, cookie or token is logged.
"""

from __future__ import annotations

import asyncio
import base64
import hashlib
import hmac
import json
import os
import sys
import time
from urllib.parse import unquote, urlsplit


class LoginFailure(Exception):
    def __init__(self, code: str):
        self.code = code
        super().__init__(code)


def proxy_options(route: str) -> dict[str, str]:
    url = urlsplit(route)
    if url.scheme not in {"http", "https", "socks5", "socks5h"} or not url.hostname or not url.port:
        raise LoginFailure("browser_proxy_invalid")
    scheme = "socks5" if url.scheme == "socks5h" else url.scheme
    result = {"server": f"{scheme}://{url.hostname}:{url.port}"}
    if url.username is not None:
        result["username"] = unquote(url.username)
        result["password"] = unquote(url.password or "")
    return result


def totp(secret: str, now: float | None = None) -> str:
    normalized = "".join(secret.split()).upper()
    try:
        key = base64.b32decode(normalized + "=" * (-len(normalized) % 8), casefold=True)
    except Exception as error:
        raise LoginFailure("browser_totp_secret_invalid") from error
    if not key:
        raise LoginFailure("browser_totp_secret_missing")
    counter = int((time.time() if now is None else now) // 30)
    digest = hmac.new(key, counter.to_bytes(8, "big"), hashlib.sha1).digest()
    offset = digest[-1] & 15
    number = int.from_bytes(digest[offset:offset + 4], "big") & 0x7FFFFFFF
    return f"{number % 1_000_000:06d}"


def token_identity(token: str) -> tuple[str, str, str]:
    try:
        payload = json.loads(base64.urlsafe_b64decode(token.split(".")[1] + "=="))
        auth = payload.get("https://api.openai.com/auth") or {}
        return (str(auth.get("chatgpt_account_id") or ""),
                str(payload.get("email") or "").lower(),
                str(payload.get("exp") or ""))
    except Exception:
        return "", "", ""


async def visible(page, selector: str) -> bool:
    try:
        return await page.locator(selector).first.is_visible(timeout=500)
    except Exception:
        return False


async def click_continue(page) -> None:
    for label in ("Continue", "Log in", "Sign in", "继续", "登录"):
        button = page.get_by_role("button", name=label, exact=True).first
        try:
            if await button.is_visible(timeout=300):
                await button.click(timeout=3000)
                return
        except Exception:
            continue
    raise LoginFailure("browser_continue_missing")


async def wait_stage(page, session_reader, timeout: float = 35.0,
                     ignore_password_for: float = 0.0) -> str:
    started = time.monotonic()
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        url = page.url.lower()
        if "/auth/error" in url or "auth.openai.com/error" in url:
            raise LoginFailure("browser_auth_rejected")
        if "email-verification" in url:
            raise LoginFailure("browser_email_otp_required")
        if "challenge" in url and "mfa" not in url:
            raise LoginFailure("browser_challenge_requires_review")
        if time.monotonic() - started >= ignore_password_for and await visible(page, 'input[type="password"]'):
            return "password"
        if await visible(page, 'input[name="code"],input[inputmode="numeric"],input[autocomplete="one-time-code"]'):
            if "mfa" not in url and "two-factor" not in url and "two_factor" not in url:
                raise LoginFailure("browser_email_otp_required")
            return "totp"
        if await session_reader(page):
            return "session"
        await asyncio.sleep(0.5)
    raise LoginFailure("browser_login_stage_timeout")


async def read_session(page):
    try:
        if not page.url.startswith("https://chatgpt.com/"):
            return None
        value = await page.evaluate("""async () => {
            const r = await fetch('/api/auth/session', {credentials:'include',cache:'no-store'});
            return r.ok ? await r.json() : null;
        }""")
        return value if isinstance(value, dict) and value.get("accessToken") else None
    except Exception:
        return None


async def web_login(data: dict, browser_factory=None, session_reader=read_session) -> dict:
    email = str(data.get("email") or "").strip().lower()
    password = str(data.get("password") or "")
    secret = str(data.get("totp_secret") or "")
    expected_id = str(data.get("account_id") or "")
    if not email or not password or not secret or not expected_id:
        raise LoginFailure("browser_credentials_incomplete")
    proxy = proxy_options(str(data.get("proxy") or ""))
    if browser_factory is None:
        from playwright.async_api import async_playwright
        browser_factory = async_playwright
    async with browser_factory() as playwright:
        executable = os.environ.get("REBIND_CHROMIUM_PATH", "/usr/bin/chromium")
        browser = await playwright.chromium.launch(
            executable_path=executable, headless=True, proxy=proxy,
            args=["--no-sandbox", "--disable-dev-shm-usage"],
        )
        try:
            context = await browser.new_context(locale="en-US")
            page = await context.new_page()
            await page.goto("https://chatgpt.com/auth/login", wait_until="domcontentloaded", timeout=30000)
            if await visible(page, 'button:has-text("Log in")') and not await visible(page, 'input[type="email"]'):
                await page.get_by_role("button", name="Log in", exact=True).first.click(timeout=3000)
            email_input = page.locator('input[type="email"],input[name="email"],input[autocomplete="username"]').first
            await email_input.wait_for(state="visible", timeout=15000)
            await email_input.fill(email)
            await click_continue(page)
            stage = await wait_stage(page, session_reader)
            if stage != "password":
                raise LoginFailure("browser_password_proof_missing")
            await page.locator('input[type="password"]').first.fill(password)
            await click_continue(page)
            stage = await wait_stage(page, session_reader, ignore_password_for=12.0)
            if stage == "password":
                raise LoginFailure("browser_password_page_stalled")
            if stage != "totp":
                raise LoginFailure("browser_totp_proof_missing")
            code = totp(secret)
            inputs = page.locator('input[name="code"],input[inputmode="numeric"],input[autocomplete="one-time-code"]')
            count = await inputs.count()
            if count == 1:
                await inputs.first.fill(code)
            elif count == 6:
                for index, digit in enumerate(code):
                    await inputs.nth(index).fill(digit)
            else:
                raise LoginFailure("browser_totp_form_unknown")
            try:
                await click_continue(page)
            except LoginFailure:
                # Some MFA forms submit automatically after the sixth digit.
                if page.url.lower().find("mfa") >= 0:
                    raise
            deadline = time.monotonic() + 40
            session = None
            while time.monotonic() < deadline:
                if page.url.startswith("https://chatgpt.com/"):
                    session = await session_reader(page)
                    if session:
                        break
                if "email-verification" in page.url.lower():
                    raise LoginFailure("browser_email_otp_required")
                await asyncio.sleep(0.6)
            if not session:
                raise LoginFailure("browser_session_missing")
            token = str(session.get("accessToken") or "")
            account_id, token_email, expires_at = token_identity(token)
            session_email = str((session.get("user") or {}).get("email") or token_email).lower()
            if not account_id or account_id != expected_id or session_email != email:
                raise LoginFailure("browser_session_identity_mismatch")
            cookies = await context.cookies("https://chatgpt.com")
            cookie = next((str(item.get("value") or "") for item in cookies
                           if item.get("name") == "__Secure-next-auth.session-token"), "")
            return {"ok": True, "email": email, "account_id": account_id,
                    "access_token": token, "session_token": cookie,
                    "expires_at": expires_at}
        finally:
            await browser.close()


def main() -> int:
    try:
        data = json.loads(sys.stdin.buffer.read(65536))
        result = asyncio.run(web_login(data))
    except LoginFailure as error:
        result = {"ok": False, "error": error.code}
    except Exception:
        result = {"ok": False, "error": "browser_runtime_failed"}
    sys.stdout.write(json.dumps(result, separators=(",", ":")) + "\n")
    return 0 if result.get("ok") else 1


if __name__ == "__main__":
    raise SystemExit(main())
