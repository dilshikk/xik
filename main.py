"""Приём событий Hikvision (HTTP Listening) через FastAPI с сохранением в PostgreSQL.

Настройка терминала: Configuration -> Network -> Advanced -> HTTP Listening
  Адрес: hik-getaway.mado.uz, Port: 80, Protocol: HTTP
  URL: /api/v1/getaway/hikvision?token=<GATEWAY_TOKEN>

Все терминалы всех филиалов шлют на один и тот же адрес. Филиал определяется
по MAC-адресу терминала из тела события (настройка BRANCHES, см. branches.py)
и пишется в поле branch.

Запросы без верного токена отклоняются с кодом 401. Токен принимается:
  - в заголовке X-Gateway-Token (предпочтительно),
  - или в параметре URL ?token=... (для камер, которые не умеют свои заголовки).

Сохраняется всё, что присылает камера: заголовки, сырое тело, все части
multipart (JSON/XML и файлы любого типа). Сам токен в базу не попадает.

Панель просмотра событий: /dashboard (доступ по DASHBOARD_TOKEN, см. dashboard.py).

Если задан ATTENDANCE_DATABASE_URL, каждый проход сотрудника дополнительно
пишется в базу посещаемости (см. attendance.py).

Если заданы TELEGRAM_BOT_TOKEN и TELEGRAM_CHAT_ID, каждый проход сотрудника
дополнительно отправляется в Telegram - в тему своего филиала (см. telegram_notify.py).
"""
import asyncio
import hmac
import json
import logging
import os
import uuid
from contextlib import asynccontextmanager
from pathlib import Path
from urllib.parse import urlencode

from fastapi import Depends, FastAPI, HTTPException, Request
from starlette.datastructures import UploadFile

from attendance import forward_payload as forward_attendance
from branches import BRANCHES, Branch, extract_mac, find_branch, format_mac
from config import FILES_DIR
from dashboard import router as dashboard_router
from db import init_db, save_event
from telegram_notify import forward_payload as forward_telegram, poll_callbacks

logger = logging.getLogger("hikvision")
logging.basicConfig(level=logging.INFO)

GATEWAY_TOKEN = os.environ.get("GATEWAY_TOKEN", "")
if not GATEWAY_TOKEN:
    # Без токена шлюз был бы открыт всем, поэтому не запускаемся вовсе
    raise RuntimeError("Переменная окружения GATEWAY_TOKEN обязательна")

TOKEN_HEADER = "x-gateway-token"
TOKEN_PARAM = "token"

TEXT_TYPES = ("application/json", "application/xml", "text/")

# Ссылки на фоновые задачи, иначе их может собрать сборщик мусора до завершения
BACKGROUND_TASKS: set[asyncio.Task] = set()


@asynccontextmanager
async def lifespan(_: FastAPI):
    await init_db()
    logger.info("Branches: %s", ", ".join(b.code for b in BRANCHES) or "не настроены")
    # Приём нажатий кнопки «События за день» в Telegram
    poller = asyncio.create_task(poll_callbacks())
    yield
    poller.cancel()


app = FastAPI(title="Hikvision Gateway", lifespan=lifespan)
app.include_router(dashboard_router)


def verify_token(request: Request) -> None:
    supplied = request.headers.get(TOKEN_HEADER) or request.query_params.get(TOKEN_PARAM) or ""
    # compare_digest сравнивает за постоянное время и не даёт подбирать токен по задержке
    if not hmac.compare_digest(supplied.encode(), GATEWAY_TOKEN.encode()):
        client_ip = request.client.host if request.client else None
        logger.warning("Rejected request with invalid token from %s", client_ip)
        raise HTTPException(status_code=401, detail="Invalid token")


def safe_headers(request: Request) -> dict[str, str]:
    # Токен не должен оседать в базе
    return {k: v for k, v in request.headers.items() if k.lower() != TOKEN_HEADER}


def safe_query(request: Request) -> str:
    pairs = [(k, v) for k, v in request.query_params.multi_items() if k != TOKEN_PARAM]
    return urlencode(pairs)


def decode_text(raw: bytes) -> str:
    # PostgreSQL не принимает нулевой символ в тексте
    return raw.decode("utf-8", errors="replace").replace("\x00", "").strip()


def parse_text(text: str) -> dict | list | str:
    """JSON разбираем в объект, XML и прочий текст оставляем строкой."""
    try:
        return json.loads(text)
    except json.JSONDecodeError:
        return text


def is_text_type(content_type: str) -> bool:
    return content_type.startswith(TEXT_TYPES)


def save_file(data: bytes, original_name: str) -> str:
    # basename защищает от выхода за пределы папки, uuid - от перезаписи
    filename = f"{uuid.uuid4().hex}_{Path(original_name).name}"
    (FILES_DIR / filename).write_bytes(data)
    return filename


def forward_in_background(payload: list, files: list[str], branch: Branch | None) -> None:
    """Пересылка в базу посещаемости и Telegram не должна задерживать ответ камере."""
    branch_code = branch.code if branch else None
    for coro in (forward_attendance(payload, branch_code), forward_telegram(payload, files, branch)):
        task = asyncio.create_task(coro)
        BACKGROUND_TASKS.add(task)
        task.add_done_callback(BACKGROUND_TASKS.discard)


async def read_multipart(request: Request) -> tuple[list, list, list[str]]:
    parts: list[dict] = []
    payload: list = []
    files: list[str] = []
    form = await request.form()
    for name, value in form.multi_items():
        if isinstance(value, UploadFile):
            data = await value.read()
            part_type = value.content_type or ""
            part: dict = {
                "name": name,
                "filename": value.filename,
                "content_type": part_type,
                "size": len(data),
            }
            if is_text_type(part_type):
                text = decode_text(data)
                part["text"] = text
                payload.append(parse_text(text))
            else:
                part["file"] = save_file(data, value.filename or f"{name}.bin")
                files.append(part["file"])
            parts.append(part)
        else:
            text = value.replace("\x00", "").strip()
            parts.append({"name": name, "text": text})
            payload.append(parse_text(text))
    return parts, payload, files


@app.post("/api/v1/getaway/hikvision", dependencies=[Depends(verify_token)])
async def hikvision_webhook(request: Request) -> dict:
    content_type = request.headers.get("content-type", "")
    parts: list = []
    payload: list = []
    files: list[str] = []
    raw_body: str | None = None

    try:
        if content_type.startswith("multipart/form-data"):
            parts, payload, files = await read_multipart(request)
        else:
            body = await request.body()
            if is_text_type(content_type) or not content_type:
                raw_body = decode_text(body)
                payload.append(parse_text(raw_body))
            else:
                # Бинарное тело без multipart сохраняем файлом
                files.append(save_file(body, "body.bin"))
        client_ip = request.client.host if request.client else None
        mac = extract_mac(payload)
        branch = find_branch(mac)
        if BRANCHES and not branch:
            # Подсказка для настройки: этот MAC нужно добавить в BRANCHES
            logger.warning("Event from unknown terminal mac=%s ip=%s", format_mac(mac) or "-", client_ip)
        await save_event(
            client_ip=client_ip,
            method=request.method,
            path=request.url.path,
            query=safe_query(request),
            content_type=content_type,
            headers=safe_headers(request),
            raw_body=raw_body,
            parts=parts,
            payload=payload,
            files=files,
            mac_address=format_mac(mac) or None,
            branch=branch.code if branch else None,
        )
        forward_in_background(payload, files, branch)
        logger.info(
            "Hikvision event from %s [%s]: %s | files: %s",
            client_ip,
            branch.code if branch else "-",
            payload,
            files,
        )
    except Exception:
        # Ошибка разбора или БД не должна приводить к повторной отправке события
        logger.exception("Failed to process Hikvision event")

    # Всегда 200 OK (для авторизованных запросов), иначе камера будет повторно слать событие
    return {"status": "ok"}
