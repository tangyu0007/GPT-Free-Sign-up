"""Offline browser fixtures for the email-rebind web login worker."""

import asyncio
import base64
import importlib.util
import json
from pathlib import Path
import unittest


PATH = Path(__file__).resolve().parents[1] / "engine" / "rebind_browser_login.py"
SPEC = importlib.util.spec_from_file_location("rebind_browser_login", PATH)
login = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(login)


def jwt(account_id="account-1"):
    payload = {"email": "old@example.invalid", "exp": 2000000000,
               "https://api.openai.com/auth": {"chatgpt_account_id": account_id}}
    encoded = base64.urlsafe_b64encode(json.dumps(payload).encode()).decode().rstrip("=")
    return f"header.{encoded}.signature"


class Locator:
    def __init__(self, page, selector):
        self.page, self.selector = page, selector

    @property
    def first(self):
        return self

    def nth(self, index):
        return self

    async def is_visible(self, timeout=None):
        if self.selector.startswith("button:"):
            return self.selector != "button:Log in" and self.page.stage != "session"
        if "password" in self.selector:
            return self.page.stage == "password"
        if "code" in self.selector or "numeric" in self.selector:
            return self.page.stage == "totp"
        if "email" in self.selector or "username" in self.selector:
            return self.page.stage == "email"
        return self.page.stage == "email"

    async def wait_for(self, **kwargs):
        if not await self.is_visible():
            raise RuntimeError("not visible")

    async def fill(self, value):
        self.page.values[self.page.stage] = value

    async def count(self):
        return 1

    async def click(self, **kwargs):
        self.page.stage = {"email": "password", "password": "totp", "totp": "session"}[self.page.stage]


class Page:
    def __init__(self):
        self.stage = "email"
        self.values = {}
        self.context = self

    @property
    def url(self):
        return "https://chatgpt.com/" if self.stage == "session" else "https://auth.openai.com/mfa-challenge" if self.stage == "totp" else "https://auth.openai.com/log-in"

    async def goto(self, *args, **kwargs):
        return None

    def locator(self, selector):
        return Locator(self, selector)

    def get_by_role(self, role, name, exact=True):
        return Locator(self, f"button:{name}")

    async def cookies(self, *args):
        return [{"name": "__Secure-next-auth.session-token", "value": "fixture-cookie"}]


class Browser:
    def __init__(self, page):
        self.page = page
        self.closed = False

    async def new_context(self, **kwargs):
        return self

    async def new_page(self):
        return self.page

    async def cookies(self, *args):
        return await self.page.cookies(*args)

    async def close(self):
        self.closed = True


class Factory:
    def __init__(self, page):
        self.browser = Browser(page)
        self.chromium = self
        self.proxy = None

    def __call__(self):
        return self

    async def __aenter__(self):
        return self

    async def __aexit__(self, *args):
        return None

    async def launch(self, **kwargs):
        self.proxy = kwargs["proxy"]
        return self.browser


class WebLoginTests(unittest.IsolatedAsyncioTestCase):
    async def test_password_totp_and_session_identity(self):
        page = Page()
        factory = Factory(page)
        async def session_reader(_page):
            return {"accessToken": jwt(), "user": {"email": "old@example.invalid"}} if page.stage == "session" else None
        result = await login.web_login({
            "email": "old@example.invalid", "password": "fixture-password",
            "totp_secret": "JBSWY3DPEHPK3PXP", "account_id": "account-1",
            "proxy": "http://proxy-user:proxy-password@127.0.0.1:8080",
        }, browser_factory=factory, session_reader=session_reader)
        self.assertTrue(result["ok"])
        self.assertEqual(page.values["password"], "fixture-password")
        self.assertEqual(len(page.values["totp"]), 6)
        self.assertEqual(factory.proxy["username"], "proxy-user")
        self.assertTrue(factory.browser.closed)

    async def test_mismatched_account_never_returns_token(self):
        page = Page()
        async def session_reader(_page):
            return {"accessToken": jwt("other-account"), "user": {"email": "old@example.invalid"}} if page.stage == "session" else None
        with self.assertRaisesRegex(login.LoginFailure, "browser_session_identity_mismatch"):
            await login.web_login({
                "email": "old@example.invalid", "password": "fixture-password",
                "totp_secret": "JBSWY3DPEHPK3PXP", "account_id": "account-1",
                "proxy": "http://127.0.0.1:8080",
            }, browser_factory=Factory(page), session_reader=session_reader)

    async def test_missing_2fa_and_invalid_proxy_stop_before_browser(self):
        base = {"email": "old@example.invalid", "password": "fixture-password",
                "account_id": "account-1", "proxy": "http://127.0.0.1:8080"}
        with self.assertRaisesRegex(login.LoginFailure, "browser_credentials_incomplete"):
            await login.web_login(base)
        with self.assertRaisesRegex(login.LoginFailure, "browser_proxy_invalid"):
            await login.web_login({**base, "totp_secret": "JBSWY3DPEHPK3PXP", "proxy": "bad"})


if __name__ == "__main__":
    unittest.main()
