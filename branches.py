"""Филиалы (рестораны) и привязка терминалов к ним по MAC-адресу.

Настраивается переменной BRANCHES (JSON-список в одну строку), например:

BRANCHES=[{"code":"TCM","name":"Ресторан TCM","macs":["a4:d5:c2:11:22:33"],"thread_id":2},{"code":"Park","name":"Ресторан Park","macs":["a4:d5:c2:44:55:66"],"thread_id":3}]

code      - короткий код филиала: пишется в базу (поле branch) и в хэштег #TCM
name      - название филиала для сообщений
macs      - MAC-адреса терминалов филиала (любой формат: aa:bb:.., AA-BB-.., aabb..)
thread_id - id темы в Telegram-группе (необязательно; без него - в «General»)
chat_id   - своя группа для филиала (необязательно; по умолчанию TELEGRAM_CHAT_ID)

Если BRANCHES не задана, шлюз работает как раньше (без филиалов).
Ошибка в настройке останавливает запуск, чтобы события не уходили не туда.
"""
import json
import re
from dataclasses import dataclass

from config import BRANCHES_JSON

NOT_HEX = re.compile(r"[^0-9a-f]")
XML_MAC = re.compile(r"<macAddress>\s*([^<]+?)\s*</macAddress>", re.IGNORECASE)


@dataclass(frozen=True)
class Branch:
    code: str
    name: str
    macs: tuple[str, ...]
    thread_id: int | None = None
    chat_id: str | None = None


def normalize_mac(value: object) -> str:
    """MAC в виде 12 строчных hex-символов без разделителей, иначе пустая строка."""
    mac = NOT_HEX.sub("", str(value or "").lower())
    return mac if len(mac) == 12 else ""


def format_mac(mac: str) -> str:
    return ":".join(mac[i : i + 2] for i in range(0, len(mac), 2))


def _parse_branch(item: object) -> Branch:
    if not isinstance(item, dict):
        raise RuntimeError("BRANCHES: каждый филиал должен быть объектом {...}")
    code = str(item.get("code") or "").strip()
    if not code or len(code) > 32:
        raise RuntimeError("BRANCHES: у филиала нужен code (до 32 символов)")
    macs = tuple(normalize_mac(m) for m in item.get("macs") or [])
    if not macs or "" in macs:
        raise RuntimeError(f"BRANCHES: у филиала {code} неверные или пустые macs")
    thread_id = item.get("thread_id")
    chat_id = item.get("chat_id")
    return Branch(
        code=code,
        name=str(item.get("name") or code).strip(),
        macs=macs,
        thread_id=int(thread_id) if thread_id not in (None, "") else None,
        chat_id=str(chat_id) if chat_id not in (None, "") else None,
    )


def load_branches(raw: str) -> list[Branch]:
    if not raw.strip():
        return []
    try:
        items = json.loads(raw)
    except json.JSONDecodeError as exc:
        raise RuntimeError(f"BRANCHES: неверный JSON ({exc})") from exc
    if not isinstance(items, list):
        raise RuntimeError("BRANCHES должна быть JSON-списком [...]")
    branches = [_parse_branch(item) for item in items]
    codes = [b.code for b in branches]
    if len(set(codes)) != len(codes):
        raise RuntimeError("BRANCHES: коды филиалов повторяются")
    macs = [m for b in branches for m in b.macs]
    if len(set(macs)) != len(macs):
        raise RuntimeError("BRANCHES: один MAC указан в нескольких филиалах")
    return branches


BRANCHES: list[Branch] = load_branches(BRANCHES_JSON)
BY_CODE: dict[str, Branch] = {b.code: b for b in BRANCHES}
_BY_MAC: dict[str, Branch] = {mac: b for b in BRANCHES for mac in b.macs}


def extract_mac(payload: list) -> str:
    """MAC терминала из тела события (JSON-поле macAddress или XML-тег)."""
    for item in payload:
        if isinstance(item, dict):
            mac = normalize_mac(item.get("macAddress"))
        elif isinstance(item, str):
            match = XML_MAC.search(item)
            mac = normalize_mac(match.group(1)) if match else ""
        else:
            mac = ""
        if mac:
            return mac
    return ""


def find_branch(mac: str) -> Branch | None:
    return _BY_MAC.get(mac) if mac else None
