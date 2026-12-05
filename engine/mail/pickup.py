"""Configurable parsing of pickup responses without exposing private payloads."""
from __future__ import annotations

from email.utils import getaddresses
from html.parser import HTMLParser
import re
from typing import Any
from urllib.parse import urlsplit, urlunsplit


class PickupResponseError(ValueError):
    """Only fixed, credential-free messages may cross the provider boundary."""


FORMAT_ERROR = "取件服务响应格式不支持"
AMBIGUOUS_ERROR = "取件服务返回多个验证码，无法确定当前验证码"
_DIGITS = re.compile(r"(?<!\d)\d{6}(?!\d)")
_SEMANTIC = re.compile(
    r"验证码|校验码|动态码|一次性(?:密码|口令)|verification\s*code|security\s*code|"
    r"one[\s-]*time\s*(?:password|passcode|code)|(?:login|sign[\s-]*in)\s*code|\botp\b",
    re.I,
)
_CODE_KEYS = ("code", "otp", "verification_code", "latest_code")
_TEXT_KEYS = ("text", "body_text", "text_content", "content", "body", "preview", "html", "html_content", "body_html", "message")
_META_GROUPS = (
    ("email",), ("to", "recipients", "recipient"), ("subject", "title"),
    ("received_at", "receivedAt", "date", "timestamp", "arrived_at", "latest_arrived_at"),
    ("from", "sender"), ("id", "message_id"),
)
_RECIPIENT_KEYS = ("to", "recipients", "recipient", "email")
_DIRECT_RECIPIENT_KEYS = ("to", "recipients", "recipient", "to_addrs")
_MESSAGE_WRAPPERS = ("message", "mail", "latest")
_ADDRESS_KEYS = ("address", "email", "emailAddress", "value")
_ADDRESS = re.compile(r"[A-Za-z0-9.!#$%&'*+/=?^_`{|}~-]+@[A-Za-z0-9](?:[A-Za-z0-9.-]*[A-Za-z0-9])?\Z")


def pickup_recipient_addresses(value: Any) -> list[str]:
    """Read bounded, explicit recipient data, never display names or mail text."""
    addresses: list[str] = []
    visited: set[int] = set()
    remaining = 256

    def visit(node: Any, depth: int) -> None:
        nonlocal remaining
        if depth > 8 or remaining <= 0 or len(addresses) >= 100:
            return
        remaining -= 1
        if isinstance(node, str):
            if len(node) > 8192:
                return
            try:
                parsed = getaddresses([node])
            except (ValueError, IndexError):
                return
            for _, address in parsed[:100]:
                address = address.strip().lower()
                if len(address) > 320 or not _ADDRESS.fullmatch(address):
                    continue
                local, domain = address.rsplit("@", 1)
                if len(local) > 64 or local.startswith(".") or local.endswith(".") or ".." in local:
                    continue
                labels = domain.split(".")
                if len(domain) > 253 or len(labels) < 2 or any(
                    not label or len(label) > 63 or label.startswith("-") or label.endswith("-")
                    for label in labels
                ):
                    continue
                if address not in addresses:
                    addresses.append(address)
                if len(addresses) >= 100:
                    break
        elif isinstance(node, (dict, list)):
            identity = id(node)
            if identity in visited:
                return
            visited.add(identity)
            if isinstance(node, dict):
                fields = {key.casefold(): value for key, value in node.items() if isinstance(key, str)}
                for key in _ADDRESS_KEYS:
                    if key.casefold() in fields:
                        visit(fields[key.casefold()], depth + 1)
            else:
                for item in node[:100]:
                    visit(item, depth + 1)

    visit(value, 0)
    return addresses


def normalize_pickup_response_settings(entry: dict[str, Any]) -> dict[str, Any]:
    mode = entry.get("pickup_response_mode", "compatible")
    if mode is None:
        mode = "compatible"
    if not isinstance(mode, str) or mode.strip().lower() not in {"", "compatible", "strict"}:
        raise PickupResponseError("取件响应模式无效，请选择兼容或严格模式")
    mode = mode.strip().lower() or "compatible"
    pattern = entry.get("pickup_code_regex")
    if pattern is None:
        pattern = ""
    if not isinstance(pattern, str) or len(pattern) > 2000:
        raise PickupResponseError("取件验证码正则规则无效")
    if pattern:
        try:
            compiled = re.compile(pattern)
        except (re.error, ValueError, OverflowError, RecursionError):
            raise PickupResponseError("取件验证码正则规则无效") from None
        if compiled.groups < 1:
            raise PickupResponseError("取件验证码正则需要第一个捕获组或名为 code 的捕获组")
    paths = entry.get("pickup_code_paths")
    if paths is None:
        paths = []
    if isinstance(paths, str):
        paths = paths.splitlines()
    if not isinstance(paths, list) or len(paths) > 64:
        raise PickupResponseError("取件验证码字段路径规则无效")
    normalized = []
    for path in paths:
        if not isinstance(path, str):
            raise PickupResponseError("取件验证码字段路径规则无效")
        path = path.strip()
        if path.startswith("$."):
            path = path[2:]
        if not path:
            continue
        if len(path) > 512 or not re.fullmatch(r"[^\s.\[\]]+(?:\.[^\s.\[\]]+)*", path):
            raise PickupResponseError("取件验证码字段路径规则无效")
        if path not in normalized:
            normalized.append(path)
    return {"pickup_response_mode": mode, "pickup_code_regex": pattern, "pickup_code_paths": normalized}


class _VisibleText(HTMLParser):
    _VOID = {"area", "base", "br", "col", "embed", "hr", "img", "input", "link", "meta", "param", "source", "track", "wbr"}

    def __init__(self):
        super().__init__(convert_charrefs=True)
        self.parts: list[str] = []
        self.stack: list[tuple[str, bool]] = []

    def handle_starttag(self, tag, attrs):
        attrs = dict(attrs)
        hidden = bool(self.stack and self.stack[-1][1]) or tag in {"script", "style", "head", "template", "noscript"}
        hidden = hidden or "hidden" in attrs or str(attrs.get("aria-hidden") or "").lower() == "true"
        hidden = hidden or bool(re.search(r"(?:display\s*:\s*none|visibility\s*:\s*hidden)", attrs.get("style") or "", re.I))
        if tag not in self._VOID:
            self.stack.append((tag, hidden))
        self.parts.append(" ")

    def handle_startendtag(self, tag, attrs):
        self.parts.append(" ")

    def handle_endtag(self, tag):
        for index in range(len(self.stack) - 1, -1, -1):
            if self.stack[index][0] == tag:
                del self.stack[index:]
                break
        self.parts.append(" ")

    def handle_data(self, data):
        if not self.stack or not self.stack[-1][1]:
            self.parts.append(data)


def pickup_visible_text(value: str) -> str:
    parser = _VisibleText()
    try:
        parser.feed(value)
        parser.close()
    except Exception:
        raise PickupResponseError(FORMAT_ERROR) from None
    return " ".join(parser.parts)


def pickup_json_fallback_url(url: str, value: str) -> str:
    """Recognize a supported inbox page without following links from its HTML."""
    parts = urlsplit(url)
    if parts.scheme.lower() not in {"http", "https"} or not parts.netloc or not parts.path.startswith("/messages/"):
        return ""
    if len(value) > 300000:
        raise PickupResponseError("取件服务响应过大，无法安全解析")

    class InboxPage(_VisibleText):
        def __init__(self):
            super().__init__()
            self.has_list = False
            self.has_mail_view = False

        def handle_starttag(self, tag, attrs):
            attributes = dict(attrs)
            classes = str(attributes.get("class") or "").split()
            self.has_list |= attributes.get("id") == "list" or "list" in classes
            self.has_mail_view |= tag == "article" and "mail" in classes
            super().handle_starttag(tag, attrs)

    page = InboxPage()
    try:
        page.feed(value)
        page.close()
    except Exception:
        return ""
    visible = " ".join(page.parts)
    # Empty inboxes omit the list; other layouts omit the message viewer.
    # Neither node is mandatory when the other identifies the inbox page.
    if not (page.has_list or page.has_mail_view) or not re.search(r"/?\bmessages\b/?\s*(?:改为|替换为|→|->)\s*/?\bjson\b/?", visible, re.I):
        return ""
    return urlunsplit((parts.scheme, parts.netloc, "/json/" + parts.path[len("/messages/"):], parts.query, parts.fragment))


def _context(parent: dict[str, Any], node: dict[str, Any]) -> dict[str, Any]:
    result = dict(parent)
    for group in _META_GROUPS:
        present = {key: node[key] for key in group if node.get(key) not in (None, "", [])}
        if present:
            for key in group:
                result.pop(key, None)
            result.update(present)
    return result


def _structured_recipient(node: dict[str, Any]) -> tuple[bool, Any]:
    """Read only explicit mail recipient fields and named mail headers.

    ``body`` and arbitrary nested email values are deliberately not searched.
    To takes precedence over Delivered-To, which may describe a forwarding
    destination rather than the address appearing on the original message.
    """
    fields = {key.casefold(): value for key, value in node.items() if isinstance(key, str)}
    for key in _DIRECT_RECIPIENT_KEYS:
        value = fields.get(key)
        if value not in (None, "", []):
            return True, value
    headers = fields.get("headers")
    values: dict[str, list[Any]] = {"to": [], "delivered-to": []}
    if isinstance(headers, dict):
        for key, value in list(headers.items())[:100]:
            name = key.strip().casefold() if isinstance(key, str) else ""
            if name in values and value not in (None, "", []):
                values[name].append(value)
    elif isinstance(headers, list):
        for header in headers[:100]:
            if not isinstance(header, dict):
                continue
            entry = {key.casefold(): value for key, value in header.items() if isinstance(key, str)}
            name = str(entry.get("name") or "").strip().casefold()
            value = entry.get("value")
            if name in values and value not in (None, "", []):
                values[name].append(value)
    for name in ("to", "delivered-to"):
        if values[name]:
            return True, values[name]
    return False, None


def _recipient_context(parent: dict[str, Any], node: dict[str, Any], *, email_scope=False) -> dict[str, Any]:
    result = _context(parent, node)
    explicit, value = _structured_recipient(node)
    own_email = not email_scope and node.get("email") not in (None, "", [])
    if explicit or own_email:
        # A mail's own recipient fields take precedence over its envelope's.
        # In particular, an inherited parent.to must not hide message.email.
        for key in _RECIPIENT_KEYS[:-1]:
            result.pop(key, None)
        if explicit:
            result["to"] = pickup_recipient_addresses(value)
        else:
            value = node["email"]
            result["email"] = value
    else:
        value = next((parent[key] for key in _RECIPIENT_KEYS[:-1] if parent.get(key) not in (None, "", [])), None)
        if value is None and parent.get("_pickup_recipient_scope_only") is False:
            value = parent.get("email")
            if email_scope and node.get("email") not in (None, "", []):
                # Preserve a known ancestor mail recipient independently of a
                # deeper wrapper's mailbox identity.
                result["to"] = pickup_recipient_addresses(value)
    result["_pickup_recipient_scope_only"] = not bool(pickup_recipient_addresses(value))
    return result


def _unique(values: list[str]) -> str:
    values = list(dict.fromkeys(value for value in values if value))
    if len(values) > 1:
        raise PickupResponseError(AMBIGUOUS_ERROR)
    return values[0] if values else ""


class PickupResponseParser:
    def __init__(self, entry: dict[str, Any]):
        self.settings = normalize_pickup_response_settings(entry)
        self.mode = self.settings["pickup_response_mode"]
        pattern = self.settings["pickup_code_regex"]
        self.regex = re.compile(pattern) if pattern else None
        self.paths = self.settings["pickup_code_paths"]

    def _text_code(self, value: Any, *, json_scalar=False, explicit_only=False) -> str | None:
        if isinstance(value, bool) or not isinstance(value, (str, int)):
            return None
        text = str(value).strip()
        if len(text) > 300000:
            raise PickupResponseError("取件服务响应过大，无法安全解析")
        if not explicit_only and re.fullmatch(r"\d{6}", text):
            return text
        if explicit_only or (self.mode == "strict" and json_scalar):
            # Preserve the original JSON scalar contract; explicit rules below
            # can still opt into a different scalar format.
            plain = None
        elif not text or text.lower() == "no":
            return ""
        else:
            match = re.fullmatch(r"验证码\s*[:：]\s*(\d{6})", text)
            plain = match.group(1) if match else None
        is_html = bool(re.search(r"</?[a-z][^>]*>|<!doctype", text, re.I))
        visible = pickup_visible_text(text) if is_html else text
        if self.regex:
            try:
                matches = [match.group("code" if "code" in self.regex.groupindex else 1) for match in self.regex.finditer(visible)]
            except (re.error, IndexError, RecursionError):
                raise PickupResponseError("取件验证码正则规则无法解析响应") from None
            matches = [str(match).strip() for match in matches if match is not None and re.fullmatch(r"\d{6}", str(match).strip())]
            if matches:
                return _unique(matches)
        if explicit_only:
            return None
        if plain is not None:
            return plain
        if self.mode == "compatible" and _SEMANTIC.search(visible):
            return _unique(_DIGITS.findall(visible))
        return None

    def _node_code(self, node: dict[str, Any], *, message=False) -> str:
        if self.regex:
            explicit = [self._text_code(node.get(key), explicit_only=True) for key in _CODE_KEYS + _TEXT_KEYS]
            code = _unique([value for value in explicit if value])
            if code:
                return code
        keys = _CODE_KEYS if self.mode == "compatible" or message else ("code", "latest_code")
        values = []
        for key in keys:
            value = node.get(key)
            if isinstance(value, (str, int)) and not isinstance(value, bool):
                code = self._text_code(value, json_scalar=True)
                if code:
                    values.append(code)
        if self.mode == "compatible" or self.regex:
            for key in _TEXT_KEYS:
                value = node.get(key)
                if isinstance(value, str):
                    code = self._text_code(value)
                    if code:
                        values.append(code)
        return _unique(values)

    def _message(self, node: dict[str, Any], context: dict[str, Any], *, email_scope=False) -> dict[str, Any]:
        if node.get("ok") is False or node.get("success") is False:
            return {}
        result = dict(node)
        # An envelope's latest arrival time is not every historical mail's date.
        context = {key: value for key, value in context.items() if key not in _META_GROUPS[3]}
        # In every response layout, an inherited inbox email is mailbox scope,
        # not evidence of this mail's actual recipient.
        result.update(_recipient_context(context, node, email_scope=email_scope))
        code = self._node_code(node, message=True)
        if code:
            result["code"] = code
        return result

    def _path_value(self, raw: Any, path: str) -> tuple[Any, dict[str, Any]]:
        current: Any = raw
        context: dict[str, Any] = {}
        segments = path.split(".")
        message_node = False
        for index, segment in enumerate(segments):
            if isinstance(current, dict):
                if current.get("ok") is False or current.get("success") is False:
                    return None, context
                context = _recipient_context(context, current, email_scope=not message_node)
                if segment not in current:
                    return None, context
                current = current[segment]
                message_node = segment == "message"
            elif isinstance(current, list) and segment.isdigit() and int(segment) < len(current):
                current = current[int(segment)]
                message_node = True
            else:
                return None, context
        return current, context

    def parse(self, raw: Any, *, is_json: bool) -> dict[str, Any]:
        if isinstance(raw, list):
            explicit = []
            for path in self.paths:
                value, context = self._path_value(raw, path)
                code = self._text_code(value, json_scalar=True)
                if code:
                    explicit.append((code, context))
            code = _unique([value for value, _ in explicit])
            if code:
                return {"code": code, "messages": [dict(explicit[0][1], code=code)]}
            if self.mode == "compatible" and all(isinstance(row, dict) for row in raw):
                return {"messages": [self._message(row, {}) for row in raw[:100]]}
            raise PickupResponseError(FORMAT_ERROR)
        if not isinstance(raw, dict):
            code = self._text_code(raw, json_scalar=is_json)
            if code is None:
                raise PickupResponseError(FORMAT_ERROR)
            return {"code": code}

        result = dict(raw)
        if raw.get("ok") is False or raw.get("success") is False:
            return dict(result, ok=False, code="", latest_code="", messages=[])
        if self.mode == "compatible" and raw.get("has_message") is False:
            return dict(result, code="", latest_code="", messages=[])
        # Resolve explicit paths before inspecting any automatic code fields.
        # Each selected value keeps the metadata of its own path ancestors.
        explicit = []
        for path in self.paths:
            value, context = self._path_value(raw, path)
            code = self._text_code(value, json_scalar=True)
            if code:
                explicit.append((code, context))
        if explicit:
            code = _unique([value for value, _ in explicit])
            return dict(result, code=code, messages=[dict(context, code=value) for value, context in explicit])
        root_context = _recipient_context({}, raw, email_scope=True)
        original_messages = raw.get("messages") or []
        if not isinstance(original_messages, list):
            raise PickupResponseError("取件服务邮件列表格式不支持")
        messages = [self._message(row, root_context) for row in original_messages[:100] if isinstance(row, dict)]
        standalone: list[tuple[str, dict[str, Any]]] = []

        def walk(node: dict[str, Any], context: dict[str, Any], depth: int):
            if depth > 8:
                raise PickupResponseError("取件服务响应嵌套层级过深")
            if node.get("ok") is False or node.get("success") is False:
                result["ok"] = False
                result["retryable"] = node.get("retryable") is True
                if "wait_reason" in node:
                    result["wait_reason"] = node["wait_reason"]
                return
            parent_context = context
            context = _recipient_context(context, node, email_scope=True)
            code = self._node_code(node)
            if code:
                # This node is a response wrapper, not a message selected from
                # a mail container. Its email remains mailbox scope.
                standalone.append((code, _recipient_context(parent_context, node, email_scope=True)))
            if depth:
                rows = node.get("messages") or []
                if not isinstance(rows, list):
                    raise PickupResponseError("取件服务邮件列表格式不支持")
                messages.extend(self._message(row, context) for row in rows[:100] if isinstance(row, dict))
                for key in ("ok", "retryable", "wait_reason"):
                    if key in node and key not in result:
                        result[key] = node[key]
            if self.mode == "compatible":
                # The reference provider also accepts mail/latest containers.
                # Their email field can still identify an inbox, so require
                # explicit recipient fields/headers for these new containers.
                for key in _MESSAGE_WRAPPERS:
                    child = node.get(key)
                    children = child if isinstance(child, list) else [child]
                    for message in children[:100]:
                        if not isinstance(message, dict):
                            continue
                        messages.append(self._message(message, context, email_scope=key != "message"))
                        if not self._node_code(message, message=True) and any(
                            isinstance(message.get(wrapper), (dict, list))
                            for wrapper in (*_MESSAGE_WRAPPERS, "data", "result", "list", "messages")
                        ):
                            walk(message, context, depth + 1)
                for key in ("data", "result", "list"):
                    child = node.get(key)
                    if isinstance(child, dict):
                        walk(child, context, depth + 1)
                    elif isinstance(child, list):
                        messages.extend(self._message(row, context) for row in child[:100] if isinstance(row, dict))
                    elif child is not None:
                        code = self._text_code(child, json_scalar=True)
                        if code:
                            standalone.append((code, context))

        walk(raw, {}, 0)
        if result.get("ok") is False:
            return dict(result, code="", latest_code="", messages=[])
        code = _unique([value for value, _ in standalone])
        if code:
            result["code"] = code
            if not any(self._node_code(row, message=True) == code for row in messages):
                context = next(context for value, context in reversed(standalone) if value == code)
                messages.append(dict(context, code=code))
        result["messages"] = messages[:100]
        return result
