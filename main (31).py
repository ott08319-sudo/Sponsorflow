from __future__ import annotations
import ast
import asyncio
import io
import json
import logging
import math
import operator
import os
from decimal import Decimal
import re
import secrets
import string
import time
import xml.etree.ElementTree as ET
from collections.abc import Awaitable, Callable
from contextlib import suppress
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from html import escape
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs, urlsplit
from weakref import WeakValueDictionary

import httpx
import qrcode
from aiogram import BaseMiddleware, Bot, Dispatcher, F, Router
from aiogram.client.default import DefaultBotProperties
from aiogram.exceptions import TelegramAPIError, TelegramBadRequest
from aiogram.filters import Command, CommandObject, CommandStart
from aiogram.fsm.context import FSMContext
from aiogram.fsm.state import State, StatesGroup
from aiogram.fsm.storage.memory import SimpleEventIsolation
from aiogram.types import (
    BufferedInputFile,
    CallbackQuery,
    InlineKeyboardButton,
    InlineKeyboardMarkup,
    KeyboardButton,
    Message,
    ReplyKeyboardMarkup,
    User as TelegramUser,
)
from dotenv import load_dotenv
from PIL import Image, ImageChops, ImageDraw, ImageFilter, ImageOps
from sqlalchemy import (
    BigInteger,
    Boolean,
    DateTime,
    Integer,
    String,
    Text,
    UniqueConstraint,
    func,
    select,
    update,
)
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.dialects.sqlite import insert as sqlite_insert
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column

load_dotenv(Path(__file__).resolve().with_name(".env"))


def ensure_ffmpeg() -> None:
    """На хостингах без root системного ffmpeg нет — берём его из imageio-ffmpeg."""
    import shutil as _shutil
    import sys as _sys

    if _shutil.which("ffmpeg"):
        return
    try:
        import imageio_ffmpeg
    except ImportError:
        return
    try:
        exe = imageio_ffmpeg.get_ffmpeg_exe()
    except Exception:  # noqa: BLE001 — нет сети или платформа, живём без ffmpeg
        return
    if not exe or not os.path.exists(exe):
        return
    folder = os.path.dirname(exe)
    path = os.environ.get("PATH", "")
    if folder not in path.split(os.pathsep):
        os.environ["PATH"] = folder + os.pathsep + path
    link = os.path.join(os.path.dirname(_sys.executable), "ffmpeg")
    if not os.path.exists(link):
        try:
            os.symlink(exe, link)
        except OSError:
            with suppress(OSError):
                _shutil.copy2(exe, link)
                os.chmod(link, 0o755)


ensure_ffmpeg()

log = logging.getLogger("sponsorflow")
BOT_TOKEN = os.getenv("BOT_TOKEN", "").strip()
ADMIN_IDS = {
    int(value)
    for value in re.split(r"[,;\s]+", os.getenv("ADMIN_IDS", "").strip())
    if value
}

DATABASE_URL = os.getenv("DATABASE_URL", "").strip() or "sqlite+aiosqlite:///sponsorflow.db"
if DATABASE_URL.startswith(("postgres://", "postgresql://")):
    DATABASE_URL = "postgresql+asyncpg://" + DATABASE_URL.split("://", 1)[1]

AUTO_INTERVAL = max(0, int(os.getenv("SPONSOR_AUTO_INTERVAL", "12")))
AUTO_WINDOW = 20 * 60
CHECK_COOLDOWN = 5
EXTERNAL_LIMIT = 3
LOCAL_LIMIT = 10
SPONSOR_REWARD = 1  # значение по умолчанию, реальное берётся из настроек в БД
MAX_IMAGE_BYTES = 20 * 1024 * 1024
MAX_PDF_BYTES = 20 * 1024 * 1024
MAX_IMAGE_PIXELS = 24_000_000
Image.MAX_IMAGE_PIXELS = MAX_IMAGE_PIXELS

PROVIDERS = {
    "tgrass": ("https://tgrass.space", "TGRASS_API_KEY"),
    "piarflow": ("https://piarflow.com/v1", "PIARFLOW_API_KEY"),
    "flowly": ("https://flowly.guru/api/v1", "FLOWLY_API_KEY"),
    "botohub": ("https://botohub.me", "BOTOHUB_API_KEY"),
}
PROVIDER_LABELS = {
    "tgrass": "TGrass",
    "piarflow": "PiarFlow",
    "flowly": "Flowly",
    "botohub": "BotoHub",
}
API_KEYS = {
    name: os.getenv(env, "").strip()
    for name, (_, env) in PROVIDERS.items()
}
PIARFLOW_WITHOUT_TOKEN = os.getenv("PIARFLOW_WITHOUT_TOKEN", "0") == "1"

TASKS = "📋 Задания"
SHOP = "🧰 Полезные инструменты"
BALANCE = "💰 Баланс"
REFERRALS = "👥 Рефералы"
ADMIN = "🛠 Админка"

SETTING_DEFAULTS = {
    "ref_required": 3,
    "ref_reward": 10,
    "sponsor_limit": 9,
    "provider_limit": 3,
    "local_limit": 10,
    "sponsor_reward": 5,
}
SETTING_LABELS = {
    "ref_required": "Подписок для реферальной награды",
    "ref_reward": "Реферальная награда, флоу",
    "sponsor_limit": "Спонсоров в списке всего",
    "provider_limit": "Спонсоров от одного сервиса",
    "local_limit": "Заданий своих каналов",
    "sponsor_reward": "Награда за одно задание, флоу",
}
SETTING_MINIMUMS = {
    "ref_required": 1,
    "ref_reward": 0,
    "sponsor_limit": 1,
    "provider_limit": 1,
    "local_limit": 0,
    "sponsor_reward": 0,
}

engine = create_async_engine(
    DATABASE_URL,
    pool_pre_ping=True,
    connect_args={"timeout": 30} if DATABASE_URL.startswith("sqlite") else {},
)
Session = async_sessionmaker(engine, expire_on_commit=False)


def utcnow() -> datetime:
    return datetime.now(timezone.utc).replace(tzinfo=None)


class Base(DeclarativeBase):
    pass


class User(Base):
    __tablename__ = "users"

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True, autoincrement=False)
    username: Mapped[str | None] = mapped_column(String(255))
    balance: Mapped[int] = mapped_column(Integer, default=0)
    referrer_id: Mapped[int | None] = mapped_column(BigInteger, index=True)
    ref_rewarded: Mapped[bool] = mapped_column(Boolean, default=False)
    banned: Mapped[bool] = mapped_column(Boolean, default=False)
    created_at: Mapped[datetime] = mapped_column(DateTime, default=utcnow)


class Task(Base):
    __tablename__ = "tasks"

    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    title: Mapped[str] = mapped_column(String(255))
    chat_id: Mapped[str] = mapped_column(String(64))
    url: Mapped[str] = mapped_column(Text)
    reward: Mapped[int] = mapped_column(Integer, default=SPONSOR_REWARD)
    active: Mapped[bool] = mapped_column(Boolean, default=True)


class Completion(Base):
    __tablename__ = "completions"
    __table_args__ = (UniqueConstraint("user_id", "provider", "offer_id"),)

    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    user_id: Mapped[int] = mapped_column(BigInteger, index=True)
    provider: Mapped[str] = mapped_column(String(32))
    offer_id: Mapped[str] = mapped_column(String(255))
    created_at: Mapped[datetime] = mapped_column(DateTime, default=utcnow)


class ExtCompletion(Base):
    __tablename__ = "ext_completions"
    __table_args__ = (UniqueConstraint("user_id", "provider", "offer_key"),)

    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    user_id: Mapped[int] = mapped_column(BigInteger, index=True)
    provider: Mapped[str] = mapped_column(String(32))
    offer_key: Mapped[str] = mapped_column(Text)
    created_at: Mapped[datetime] = mapped_column(DateTime, default=utcnow)


class Txn(Base):
    __tablename__ = "txns"

    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    user_id: Mapped[int] = mapped_column(BigInteger, index=True)
    amount: Mapped[int] = mapped_column(Integer)
    kind: Mapped[str] = mapped_column(String(32))
    note: Mapped[str | None] = mapped_column(Text)
    created_at: Mapped[datetime] = mapped_column(DateTime, default=utcnow)


class Service(Base):
    __tablename__ = "services"

    code: Mapped[str] = mapped_column(String(32), primary_key=True)
    title: Mapped[str] = mapped_column(String(255))
    price: Mapped[int] = mapped_column(Integer)
    active: Mapped[bool] = mapped_column(Boolean, default=True)


class Setting(Base):
    __tablename__ = "settings"

    key: Mapped[str] = mapped_column(String(64), primary_key=True)
    value: Mapped[str] = mapped_column(String(255))


class PanelRow(Base):
    __tablename__ = "sf_live_panels"

    user_id: Mapped[int] = mapped_column(BigInteger, primary_key=True, autoincrement=False)
    message_id: Mapped[int] = mapped_column(BigInteger)
    offers_json: Mapped[str] = mapped_column(Text)
    credited: Mapped[int] = mapped_column(Integer, default=0)
    unavailable: Mapped[int] = mapped_column(Integer, default=0)
    expires_at: Mapped[int] = mapped_column(BigInteger)
    last_check: Mapped[int] = mapped_column(BigInteger, default=0)


class Purchase(Base):
    __tablename__ = "sf_purchases"

    user_id: Mapped[int] = mapped_column(BigInteger, primary_key=True, autoincrement=False)
    message_id: Mapped[int] = mapped_column(BigInteger, primary_key=True, autoincrement=False)
    code: Mapped[str] = mapped_column(String(32))
    price: Mapped[int] = mapped_column(Integer)
    status: Mapped[str] = mapped_column(String(16), index=True)


def upsert(model: type[Base], **values: Any):
    insert = sqlite_insert if engine.dialect.name == "sqlite" else pg_insert
    return insert(model).values(**values)


async def setting_int(db: AsyncSession, key: str) -> int:
    row = await db.get(Setting, key)
    if row:
        return int(row.value)
    if key.endswith("_enabled"):
        return 1
    if key.endswith("_reward"):
        return SETTING_DEFAULTS["sponsor_reward"]
    if key.endswith("_limit"):
        return SETTING_DEFAULTS["provider_limit"]
    return SETTING_DEFAULTS.get(key, 0)


def format_flow(units: int) -> str:
    return f"{int(units)} флоу"


def parse_flow_units(text: str, *, minimum: int = 0) -> int:
    if not re.fullmatch(r"[0-9]{1,9}", text):
        raise ValueError("Введите целое количество флоу, например 5 или 100.")
    units = int(text)
    if units < minimum or units > 1_000_000_000:
        raise ValueError("Сумма вне допустимого диапазона.")
    return units


async def register(user: TelegramUser, referrer: int | None) -> None:
    async with Session.begin() as db:
        if referrer and (referrer == user.id or not await db.get(User, referrer)):
            referrer = None
        stmt = upsert(User, id=user.id, username=user.username, referrer_id=referrer)
        await db.execute(
            stmt.on_conflict_do_update(
                index_elements=["id"], set_={"username": stmt.excluded.username}
            )
        )


async def change_balance(
    db: AsyncSession,
    uid: int,
    amount: int,
    kind: str,
    note: str,
    *,
    require_active: bool = False,
) -> bool:
    stmt = update(User).where(User.id == uid)
    if amount < 0:
        stmt = stmt.where(User.balance >= -amount)
    if require_active:
        stmt = stmt.where(User.banned.is_(False))
    result = await db.execute(
        stmt.values(balance=User.balance + amount).returning(User.id)
    )
    if result.scalar_one_or_none() is None:
        return False
    db.add(Txn(user_id=uid, amount=amount, kind=kind, note=note))
    return True


async def finish_purchase(uid: int, message_id: int, *, refund: bool) -> bool:
    async with Session.begin() as db:
        result = await db.execute(
            update(Purchase)
            .where(
                Purchase.user_id == uid,
                Purchase.message_id == message_id,
                Purchase.status == "pending",
            )
            .values(status="refunded" if refund else "done")
            .returning(Purchase.price, Purchase.code)
        )
        purchase = result.one_or_none()
        if purchase is None:
            return False
        if refund and purchase.price:
            await change_balance(db, uid, purchase.price, "refund", purchase.code)
        return True


async def init_db() -> None:
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
    async with Session.begin() as db:
        for code, tool in TOOLS.items():
            stmt = upsert(Service, code=code, title=tool.title, price=tool.price, active=True)
            await db.execute(
                stmt.on_conflict_do_update(
                    index_elements=["code"], set_={"title": stmt.excluded.title}
                )
            )
        for key, value in SETTING_DEFAULTS.items():
            await db.execute(
                upsert(Setting, key=key, value=str(value)).on_conflict_do_nothing(
                    index_elements=["key"]
                )
            )
        for provider in PROVIDERS:
            key = f"provider_{provider}_enabled"
            await db.execute(
                upsert(Setting, key=key, value="1").on_conflict_do_nothing(
                    index_elements=["key"]
                )
            )

    async with Session() as db:
        unfinished = (
            await db.execute(
                select(Purchase.user_id, Purchase.message_id)
                .where(Purchase.status == "pending")
            )
        ).all()
    for uid, message_id in unfinished:
        await finish_purchase(uid, message_id, refund=True)


def inline(rows: list[list[InlineKeyboardButton]]) -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(inline_keyboard=rows)


def button(text: str, data: str) -> InlineKeyboardButton:
    return InlineKeyboardButton(text=text, callback_data=data)


def menu(uid: int) -> ReplyKeyboardMarkup:
    labels = [[TASKS, SHOP], [BALANCE, REFERRALS]]
    if uid in ADMIN_IDS:
        labels.append([ADMIN])
    return ReplyKeyboardMarkup(
        keyboard=[[KeyboardButton(text=text) for text in row] for row in labels],
        resize_keyboard=True,
    )


def valid_link(url: str) -> bool:
    if not url or len(url) > 2048 or any(ch.isspace() for ch in url):
        return False
    try:
        parsed = urlsplit(url)
        return (
            parsed.scheme in {"https", "http"}
            and bool(parsed.hostname)
            and parsed.username is None
            and parsed.password is None
        )
    except ValueError:
        return False


def rows_of_two(items: list[InlineKeyboardButton]) -> list[list[InlineKeyboardButton]]:
    return [items[i:i + 2] for i in range(0, len(items), 2)]


# ── Спонсоры ──────────────────────────────────────────────────────────────


@dataclass(frozen=True)
class Offer:
    provider: str
    key: str
    title: str
    link: str

    def pack(self) -> list[str]:
        return [self.provider, self.key, self.title, self.link]


RETRY_STATUS = {429, 500, 502, 503, 504}
RETRY_ATTEMPTS = 3


async def sponsor_post(
    client: httpx.AsyncClient, provider: str, path: str, payload: dict[str, Any]
) -> dict[str, Any]:
    """POST к провайдеру с повтором только на сетевых ошибках и 429/5xx."""
    base_url, _ = PROVIDERS[provider]
    key = API_KEYS[provider]
    headers = {"Authorization": f"Bearer {key}"} if provider == "piarflow" else {"Auth": key}
    url = base_url + path
    last_error: Exception | None = None
    for attempt in range(RETRY_ATTEMPTS):
        delay = 0.4 * (attempt + 1)
        try:
            response = await client.post(url, headers=headers, json=payload)
        except (httpx.TimeoutException, httpx.TransportError) as exc:
            last_error = exc
        else:
            if response.status_code not in RETRY_STATUS:
                response.raise_for_status()
                data = response.json()
                if not isinstance(data, dict):
                    raise ValueError("Некорректный ответ API")
                return data
            last_error = httpx.HTTPStatusError(
                f"{response.status_code}", request=response.request, response=response
            )
            if response.status_code == 429:
                retry_after = response.headers.get("Retry-After", "")
                parsed = retry_after.replace(".", "", 1).isdigit()
                delay = float(retry_after) if parsed else 1.0
        if attempt + 1 < RETRY_ATTEMPTS:
            await asyncio.sleep(min(delay, 3.0))
    assert last_error is not None
    raise last_error


async def fetch_external(
    client: httpx.AsyncClient, provider: str, user: TelegramUser, limit: int = EXTERNAL_LIMIT
) -> list[Offer]:
    if provider == "botohub":
        data = await sponsor_post(
            client, provider, "/get-tasks-extended",
            {"chat_id": user.id, "max_op": limit, "only_has_check": True},
        )
        if data.get("fake") is True:
            return []
        rows = data.get("tasks", [])
        if not isinstance(rows, list):
            raise ValueError("Некорректный ответ BotoHub")
        offers = []
        for row in rows:
            if not isinstance(row, dict):
                continue
            link = row.get("url")
            if not isinstance(link, str) or not valid_link(link):
                continue
            resource_id = row.get("resource_id")
            key = str(resource_id) if resource_id not in (None, "") else link
            host = (urlsplit(link).hostname or "спонсор").removeprefix("www.")
            title = f"BotoHub · {host}"[:255]
            offers.append(Offer("botohub", key, title, link))
        return offers

    if provider == "piarflow":
        payload = {"user_id": user.id, "chat_id": user.id, "max_sponsors": limit}
        if PIARFLOW_WITHOUT_TOKEN:
            payload.update(
                first_name=user.first_name, username=user.username,
                language_code=user.language_code, bio=None,
            )
        data = await sponsor_post(client, provider, "/sponsors", payload)
        rows = data.get("sponsors", [])
    else:
        payload = {
            "tg_user_id": user.id,
            "lang": user.language_code or "ru",
            "is_premium": bool(user.is_premium),
        }
        if provider == "tgrass":
            payload["tg_login"] = user.username
        payload["offers_limit"] = limit
        data = await sponsor_post(client, provider, "/offers", payload)
        rows = data.get("offers", [])

    if data.get("status") not in {"ok", "not_ok", "no_offers"} or not isinstance(rows, list):
        raise ValueError("Неизвестный формат списка спонсоров")

    offers = []
    for row in rows:
        if not isinstance(row, dict):
            continue
        link = row.get("link")
        if not isinstance(link, str) or not valid_link(link):
            continue
        # Пропускаем только то, что провайдер явно пометил выполненным.
        # Отсутствие флага — это «ещё не подписан», иначе выдача теряется.
        if provider == "piarflow":
            if row.get("status") in {"subscribed", "counted"}:
                continue
            key = link
        else:
            offer_id = row.get("offer_id")
            if row.get("subscribed") is True or type(offer_id) is not int:
                continue
            key = str(offer_id)
        title = str(row.get("name") or row.get("title") or "")
        offers.append(Offer(provider, key, title, link))
    return offers


async def check_botohub(
    client: httpx.AsyncClient, uid: int, offers: list[Offer]
) -> dict[Offer, str]:
    data = await sponsor_post(
        client, "botohub", "/get-tasks-extended",
        {"chat_id": uid, "max_op": max(1, len(offers)), "only_has_check": True},
    )
    if data.get("fake") is True:
        return {offer: "expired" for offer in offers}
    rows = data.get("tasks", [])
    if not isinstance(rows, list):
        raise ValueError("Некорректный ответ проверки BotoHub")
    statuses: dict[str, bool] = {}
    for row in rows:
        if not isinstance(row, dict):
            continue
        resource_id = row.get("resource_id")
        link = row.get("url")
        key = str(resource_id) if resource_id not in (None, "") else link
        if isinstance(key, str):
            statuses[key] = row.get("completed") is True
    result = {}
    for offer in offers:
        if offer.key not in statuses:
            result[offer] = "expired"
        else:
            result[offer] = "done" if statuses[offer.key] else "waiting"
    return result


async def check_piarflow(
    client: httpx.AsyncClient, uid: int, offers: list[Offer]
) -> dict[Offer, str]:
    data = await sponsor_post(
        client, "piarflow", "/sponsors/check",
        {"user_id": uid, "links": [offer.link for offer in offers]},
    )
    rows = data.get("sponsors", data.get("results"))
    # Статус в ответе проверки не обязателен: бывает только список.
    if data.get("status") not in {None, "ok"} or not isinstance(rows, list):
        raise ValueError("Некорректный ответ проверки PiarFlow")
    statuses = {
        row["link"]: row.get("status")
        for row in rows
        if isinstance(row, dict) and isinstance(row.get("link"), str)
    }
    answers = {}
    for offer in offers:
        status = statuses.get(offer.link)
        if status == "subscribed":
            answers[offer] = "done"
        elif status == "not_counted":
            answers[offer] = "expired"
        else:
            answers[offer] = "waiting"
    return answers


def chat_ref(value: str) -> int | str:
    return int(value) if re.fullmatch(r"-?[0-9]+", value) else value


def is_member(member: Any) -> bool:
    return member.status in {"creator", "administrator", "member"} or (
        member.status == "restricted" and bool(getattr(member, "is_member", False))
    )


async def check_one(
    client: httpx.AsyncClient, bot: Bot, uid: int, offer: Offer, local_tasks: dict[str, Task]
) -> dict[Offer, str]:
    provider = offer.provider
    if provider == "telegram":
        task = local_tasks.get(offer.key)
        if task is None or not task.active:
            return {offer: "expired"}
        member = await asyncio.wait_for(
            bot.get_chat_member(chat_ref(str(task.chat_id)), uid), timeout=8
        )
        return {offer: "done" if is_member(member) else "waiting"}

    data = await sponsor_post(
        client, provider, "/check", {"tg_user_id": uid, "offer_id": int(offer.key)}
    )
    status = data.get("status")
    if data.get("is_fake") is True or status in {
        "offer_expired", "offer_not_found", "offer_unavailable",
    }:
        return {offer: "expired"}
    return {offer: "done" if status == "subscribed" else "waiting"}


async def maybe_reward_referrer(db: AsyncSession, uid: int) -> None:
    user = await db.get(User, uid)
    if not user or not user.referrer_id or user.ref_rewarded:
        return

    local_count = await db.scalar(
        select(func.count()).select_from(Completion).where(Completion.user_id == uid)
    )
    ext_count = await db.scalar(
        select(func.count()).select_from(ExtCompletion).where(ExtCompletion.user_id == uid)
    )
    required = await setting_int(db, "ref_required")
    if (local_count or 0) + (ext_count or 0) < required:
        return

    reward = await setting_int(db, "ref_reward")
    claimed = await db.execute(
        update(User)
        .where(User.id == uid, User.ref_rewarded.is_(False))
        .values(ref_rewarded=True)
        .returning(User.referrer_id)
    )
    referrer = claimed.scalar_one_or_none()
    if referrer is not None and reward:
        await change_balance(db, referrer, reward, "referral", f"Приглашённый {uid}")


async def record_completion(
    db: AsyncSession, uid: int, offer: Offer, amount: int = SPONSOR_REWARD
) -> bool:
    amount = max(0, amount)
    if offer.provider == "telegram":
        stmt = upsert(Completion, user_id=uid, provider="telegram", offer_id=offer.key)
        stmt = stmt.on_conflict_do_nothing(
            index_elements=["user_id", "provider", "offer_id"]
        ).returning(Completion.id)
    else:
        stmt = upsert(ExtCompletion, user_id=uid, provider=offer.provider, offer_key=offer.key)
        stmt = stmt.on_conflict_do_nothing(
            index_elements=["user_id", "provider", "offer_key"]
        ).returning(ExtCompletion.id)
    if (await db.execute(stmt)).scalar_one_or_none() is None:
        return False
    await change_balance(db, uid, amount, "sponsor", offer.title or offer.provider)
    return True


class SponsorPanels:
    def __init__(self, bot: Bot, client: httpx.AsyncClient) -> None:
        self.bot = bot
        self.client = client
        self.locks: WeakValueDictionary[int, asyncio.Lock] = WeakValueDictionary()
        self.jobs: dict[int, asyncio.Task] = {}
        self.network_slots = asyncio.Semaphore(16)

    def lock(self, uid: int) -> asyncio.Lock:
        lock = self.locks.get(uid)
        if lock is None:
            lock = asyncio.Lock()
            self.locks[uid] = lock
        return lock

    async def limited(self, fn: Callable[..., Awaitable[Any]], *args: Any) -> Any:
        async with self.network_slots:
            return await fn(*args)

    async def collect(self, user: TelegramUser) -> tuple[list[Offer], bool]:
        async with Session() as db:
            providers = [
                provider for provider, key in API_KEYS.items()
                if key and await setting_int(db, f"provider_{provider}_enabled")
            ]
            provider_limit = max(1, await setting_int(db, "provider_limit"))
            provider_limits = {}
            for name in PROVIDERS:
                row = await db.get(Setting, f"provider_{name}_limit")
                provider_limits[name] = max(1, int(row.value)) if row else provider_limit
            total_limit = max(1, await setting_int(db, "sponsor_limit"))
            local_limit = max(0, await setting_int(db, "local_limit"))
        external = await asyncio.gather(
            *(self.limited(fetch_external, self.client, provider, user, provider_limits[provider])
              for provider in providers),
            return_exceptions=True,
        )
        async with Session() as db:
            done_local = set(
                await db.scalars(select(Completion.offer_id).where(
                    Completion.user_id == user.id, Completion.provider == "telegram",
                ))
            )
            done_ext = set(
                (await db.execute(
                    select(ExtCompletion.provider, ExtCompletion.offer_key)
                    .where(ExtCompletion.user_id == user.id)
                )).tuples().all()
            )
            tasks = list(await db.scalars(select(Task).where(Task.active.is_(True)).order_by(Task.id)))

        offers = [
            Offer("telegram", str(task.id), task.title, task.url)
            for task in tasks
            if str(task.id) not in done_local and valid_link(task.url)
        ][:local_limit]
        seen = {offer.link for offer in offers}
        failed = False
        for provider, result in zip(providers, external):
            if isinstance(result, BaseException):
                failed = True
                log.warning("Выдача %s: %s", provider, type(result).__name__)
                continue
            accepted = 0
            for offer in result:
                if len(offers) >= total_limit:
                    break
                if offer.link in seen or (provider, offer.key) in done_ext:
                    continue
                offers.append(offer)
                seen.add(offer.link)
                accepted += 1
                if accepted >= provider_limits[provider]:
                    break
        return offers[:total_limit], failed

    @staticmethod
    def render(
        offers: list[Offer], credited: int, unavailable: int, balance: int, *, partial: bool = False
    ) -> tuple[str, InlineKeyboardMarkup | None]:
        if offers:
            heading = "📋 <b>Задания спонсоров</b>\nОткройте задания и выполните условия."
        elif credited:
            heading = "🎉 <b>Проверка списка завершена</b>"
        else:
            heading = "📋 <b>Доступных заданий сейчас нет</b>"

        lines = [
            heading,
            f"Осталось: <b>{len(offers)}</b>",
            f"Начислено за этот список: <b>{format_flow(credited)}</b>",
            f"Баланс: <b>{format_flow(balance)}</b>",
        ]
        if unavailable:
            lines.append(f"Недоступных заданий: {unavailable}")
        if partial:
            lines.append("Часть источников временно недоступна. Откройте «Задания» позже.")

        markup = None
        if offers:
            buttons = [
                InlineKeyboardButton(text=(offer.title or f"🔗 Спонсор {i}")[:42], url=offer.link)
                for i, offer in enumerate(offers, 1)
            ]
            markup = inline(rows_of_two(buttons) + [[button("✅ Проверить подписки", "check")]])
        return "\n".join(lines), markup

    async def issue(self, message: Message) -> None:
        user = message.from_user
        uid = user.id
        loading = await message.answer("⏳ <b>Собираю спонсоров…</b>")
        try:
            async with self.lock(uid):
                async with Session() as db:
                    old = await db.get(PanelRow, uid)
                if old and json.loads(old.offers_json):
                    await self.check_locked(uid, old.message_id, respect_cooldown=False)

                offers, partial = await self.collect(user)
                async with Session() as db:
                    balance = await db.scalar(select(User.balance).where(User.id == uid)) or 0

                text, markup = self.render(offers, 0, 0, balance, partial=partial)
                with suppress(TelegramAPIError):
                    await loading.delete()
                sent = await message.answer(text, reply_markup=markup)

                values = {
                    "message_id": sent.message_id,
                    "offers_json": json.dumps([offer.pack() for offer in offers], ensure_ascii=False),
                    "credited": 0,
                    "unavailable": 0,
                    "expires_at": int(time.time()) + AUTO_WINDOW,
                    "last_check": 0,
                }
                try:
                    async with Session.begin() as db:
                        await db.execute(
                            upsert(PanelRow, user_id=uid, **values).on_conflict_do_update(
                                index_elements=["user_id"], set_=values
                            )
                        )
                except Exception:
                    with suppress(TelegramAPIError):
                        await sent.delete()
                    raise

                if old:
                    with suppress(TelegramAPIError):
                        await self.bot.edit_message_reply_markup(
                            chat_id=uid, message_id=old.message_id, reply_markup=None
                        )
                self.schedule(uid, sent.message_id, values["expires_at"], bool(offers))
        finally:
            with suppress(TelegramAPIError):
                await loading.delete()

    async def check_locked(
        self, uid: int, message_id: int, *, respect_cooldown: bool = True
    ) -> tuple[str, int, int]:
        now = int(time.time())
        async with Session.begin() as db:
            panel = await db.get(PanelRow, uid)
            user = await db.get(User, uid)
            if not panel or panel.message_id != message_id or not user or user.banned:
                return "stale", 0, 0
            offers = [Offer(*row) for row in json.loads(panel.offers_json)]
            if not offers:
                return "done", 0, 0
            if respect_cooldown and now - panel.last_check < CHECK_COOLDOWN:
                return "cooldown", 0, len(offers)
            panel.last_check = now
            local_ids = [int(o.key) for o in offers if o.provider == "telegram"]
            local_tasks = {}
            if local_ids:
                tasks = await db.scalars(select(Task).where(Task.id.in_(local_ids)))
                local_tasks = {str(task.id): task for task in tasks}
            rewards = {str(task.id): task.reward for task in local_tasks.values()}
            reward = await setting_int(db, "sponsor_reward")
            provider_rewards = {
                name: await setting_int(db, f"provider_{name}_reward")
                for name in PROVIDERS
            }

        piar = [o for o in offers if o.provider == "piarflow" and API_KEYS.get("piarflow")]
        botohub = [o for o in offers if o.provider == "botohub" and API_KEYS.get("botohub")]
        checks = [
            self.limited(check_one, self.client, self.bot, uid, o, local_tasks)
            for o in offers
            if o.provider == "telegram" or (
                o.provider not in {"piarflow", "botohub"} and API_KEYS.get(o.provider)
            )
        ]
        if piar:
            checks.append(self.limited(check_piarflow, self.client, uid, piar))
        if botohub:
            checks.append(self.limited(check_botohub, self.client, uid, botohub))

        statuses: dict[Offer, str] = {}
        failed = False
        for result in await asyncio.gather(*checks, return_exceptions=True):
            if isinstance(result, BaseException):
                failed = True
                log.warning("Проверка подписки: %s", type(result).__name__)
            else:
                statuses.update(result)

        async with Session.begin() as db:
            panel = await db.get(PanelRow, uid)
            if not panel or panel.message_id != message_id:
                return "stale", 0, 0
            active = await db.scalar(
                update(User).where(User.id == uid, User.banned.is_(False))
                .values(balance=User.balance).returning(User.id)
            )
            if active is None:
                return "stale", 0, 0

            credited = 0
            expired = 0
            remaining = []
            for offer in offers:
                status = statuses.get(offer)
                if status is None and offer.provider != "telegram" and not API_KEYS.get(offer.provider):
                    # Провайдер выключен в настройках — проверить задание больше нечем.
                    status = "expired"
                if status == "done":
                    amount = rewards.get(offer.key, provider_rewards.get(offer.provider, reward))
                    credited += amount if await record_completion(db, uid, offer, amount) else 0
                elif status == "expired":
                    expired += 1
                else:
                    remaining.append(offer)
            if credited:
                await maybe_reward_referrer(db, uid)

            panel.credited += credited
            panel.unavailable += expired
            panel.offers_json = json.dumps([offer.pack() for offer in remaining], ensure_ascii=False)
            balance = await db.scalar(select(User.balance).where(User.id == uid)) or 0
            text, markup = self.render(remaining, panel.credited, panel.unavailable, balance)

        if len(remaining) != len(offers):
            try:
                await self.bot.edit_message_text(
                    text, chat_id=uid, message_id=message_id, reply_markup=markup
                )
            except TelegramBadRequest as exc:
                log.debug("Редактирование панели: %s", exc.message)
            except TelegramAPIError as exc:
                log.warning("Редактирование панели: %s", type(exc).__name__)
        return ("partial" if failed else "ok"), credited, len(remaining)

    def schedule(self, uid: int, message_id: int, expires_at: int, has_offers: bool) -> None:
        previous = self.jobs.pop(uid, None)
        if previous:
            previous.cancel()
        if not AUTO_INTERVAL or not has_offers or expires_at <= time.time():
            return

        async def worker() -> None:
            try:
                while time.time() + AUTO_INTERVAL <= expires_at:
                    await asyncio.sleep(AUTO_INTERVAL)
                    async with self.lock(uid):
                        _, _, remaining = await self.check_locked(uid, message_id)
                    if not remaining:
                        break
            except asyncio.CancelledError:
                raise
            except Exception:
                log.exception("Сбой фоновой проверки")
            finally:
                if self.jobs.get(uid) is asyncio.current_task():
                    self.jobs.pop(uid, None)

        self.jobs[uid] = asyncio.create_task(worker())

    async def restore(self) -> None:
        if not AUTO_INTERVAL:
            return
        async with Session() as db:
            panels = list(await db.scalars(
                select(PanelRow).where(PanelRow.expires_at > int(time.time()))
            ))
        for panel in panels:
            self.schedule(
                panel.user_id, panel.message_id, panel.expires_at,
                bool(json.loads(panel.offers_json)),
            )

    async def close(self) -> None:
        jobs = list(self.jobs.values())
        for job in jobs:
            job.cancel()
        if jobs:
            await asyncio.gather(*jobs, return_exceptions=True)


# ── Услуги магазина ────────────────────────────────────────────────────────


class ToolError(Exception):
    pass


@dataclass(frozen=True)
class Tool:
    title: str
    price: int
    prompt: str
    validate: Callable[[Message], Any]
    run: Callable[[Message, Any], Awaitable[None]]


def text_input(
    minimum: int, maximum: int, convert: Callable[[str], Any] = str
) -> Callable[[Message], Any]:
    def validate(message: Message) -> Any:
        text = (message.text or "").strip()
        if not minimum <= len(text) <= maximum:
            raise ValueError(f"Пришлите текст длиной от {minimum} до {maximum} символов.")
        return convert(text)
    return validate


def photo_input(message: Message) -> str:
    if message.photo:
        photo = message.photo[-1]
        if photo.file_size is None or photo.file_size <= MAX_IMAGE_BYTES:
            return photo.file_id
    doc = message.document
    if doc and (doc.mime_type or "").startswith("image/"):
        if doc.file_size is not None and doc.file_size <= MAX_IMAGE_BYTES:
            return doc.file_id
    raise ValueError("Пришлите фото или изображение файлом до 20 МБ.")


LANCZOS = Image.Resampling.LANCZOS


def open_image(data: bytes) -> Image.Image:
    try:
        with Image.open(io.BytesIO(data)) as source:
            if source.width * source.height > MAX_IMAGE_PIXELS:
                raise ToolError("Изображение больше 24 мегапикселей.")
            source.load()
            return ImageOps.exif_transpose(source)
    except (OSError, Image.DecompressionBombError) as exc:
        raise ToolError("Не удалось открыть изображение. Пришлите JPEG или PNG.") from exc


def rgb(image: Image.Image) -> Image.Image:
    foreground = image.convert("RGBA")
    background = Image.new("RGB", image.size, "white")
    background.paste(foreground, mask=foreground.getchannel("A"))
    return background


def encode_image(image: Image.Image, fmt: str, **options: Any) -> bytes:
    out = io.BytesIO()
    image.save(out, fmt, **options)
    return out.getvalue()


@dataclass(frozen=True)
class ImageResult:
    data: bytes
    filename: str
    caption: str = ""
    sticker: bool = False


def transform_photo(mode: str, raw: bytes) -> ImageResult:
    image = open_image(raw)

    if mode == "sticker":
        image = image.convert("RGBA")
        factor = 512 / max(image.size)
        size = (max(1, round(image.width * factor)), max(1, round(image.height * factor)))
        image = image.resize(size, LANCZOS)
        for quality in (90, 75, 60, 40):
            data = encode_image(image, "WEBP", quality=quality)
            if len(data) <= 512 * 1024:
                return ImageResult(data, "sticker.webp", sticker=True)
        raise ToolError("Не удалось уложить стикер в допустимый размер.")

    if mode == "circle":
        image = ImageOps.fit(image.convert("RGBA"), (768, 768), LANCZOS)
        mask = Image.new("L", (1536, 1536))
        ImageDraw.Draw(mask).ellipse((0, 0, 1535, 1535), fill=255)
        mask = mask.resize(image.size, LANCZOS)
        image.putalpha(ImageChops.multiply(image.getchannel("A"), mask))
        return ImageResult(encode_image(image, "PNG"), "avatar.png")

    if mode == "palette":
        image = rgb(image)
        image.thumbnail((300, 300), LANCZOS)
        quantized = image.quantize(colors=6)
        palette = quantized.getpalette()
        colors = sorted(quantized.getcolors(), reverse=True)
        total = sum(count for count, _ in colors)
        chart = Image.new("RGB", (120 * len(colors), 120))
        draw = ImageDraw.Draw(chart)
        lines = ["🎨 Слева направо"]
        for i, (count, index) in enumerate(colors):
            color = tuple(palette[index * 3:index * 3 + 3])
            draw.rectangle((i * 120, 0, (i + 1) * 120 - 1, 119), fill=color)
            r, g, b = color
            lines.append(f"<code>#{r:02X}{g:02X}{b:02X}</code> · {count / total:.0%}")
        return ImageResult(encode_image(chart, "PNG"), "palette.png", "\n".join(lines))

    image = rgb(image)
    image.thumbnail((2560, 2560), LANCZOS)

    if mode == "pdf":
        return ImageResult(encode_image(image, "PDF", resolution=150), "photo.pdf")

    if mode == "compress":
        for quality in (78, 62, 46, 32):
            data = encode_image(image, "JPEG", quality=quality, optimize=True)
            if len(data) < len(raw):
                caption = f"Было {len(raw) / 1024:.1f} КБ → стало {len(data) / 1024:.1f} КБ."
                return ImageResult(data, "compressed.jpg", caption)
        raise ToolError("Сжать изображение без заметной потери качества не удалось.")

    if mode == "square":
        side = max(image.size)
        background = ImageOps.fit(image, (side, side), LANCZOS)
        background = background.filter(ImageFilter.GaussianBlur(max(1, side / 20)))
        background.paste(image, ((side - image.width) // 2, (side - image.height) // 2))
        image = background
    elif mode == "bw":
        image = ImageOps.grayscale(image)

    return ImageResult(encode_image(image, "JPEG", quality=90, optimize=True), f"{mode}.jpg")


IMAGE_SLOTS = asyncio.Semaphore(max(1, int(os.getenv("HEAVY_CONCURRENCY", "3"))))


def photo_tool(mode: str) -> Callable[[Message, str], Awaitable[None]]:
    async def run(message: Message, file_id: str) -> None:
        async with IMAGE_SLOTS:
            destination = io.BytesIO()
            await message.bot.download(file_id, destination=destination, timeout=45)
            raw = destination.getvalue()
            if len(raw) > MAX_IMAGE_BYTES:
                raise ToolError("Изображение больше 20 МБ.")
            result = await asyncio.to_thread(transform_photo, mode, raw)
        upload = BufferedInputFile(result.data, result.filename)
        if result.sticker:
            await message.answer_sticker(upload)
        else:
            await message.answer_document(upload, caption=result.caption or None)
    return run


def make_qr(payload: str) -> bytes:
    image = qrcode.make(payload, box_size=6, border=4)
    buffer = io.BytesIO()
    image.save(buffer, format="PNG")
    return buffer.getvalue()


def validate_qr(text: str) -> str:
    if len(text.encode("utf-8")) > 1800:
        raise ValueError("Этот текст слишком длинный для QR-кода. Сократите его.")
    return text


async def qr_tool(message: Message, payload: str) -> None:
    async with IMAGE_SLOTS:
        data = await asyncio.to_thread(make_qr, payload)
    await message.answer_document(BufferedInputFile(data, "qr.png"))


def validate_wifi(text: str) -> str:
    network, separator, password = text.partition(";")
    network, password = network.strip(), password.strip()
    if not 1 <= len(network.encode("utf-8")) <= 32:
        raise ValueError("Название сети должно занимать от 1 до 32 байт.")
    if separator and password and not 8 <= len(password) <= 63:
        raise ValueError("Введите пароль WPA длиной от 8 до 63 символов.")
    if "\n" in network or "\n" in password:
        raise ValueError("Пришлите название и пароль одной строкой.")

    def quote(value: str) -> str:
        return re.sub(r'([\\;,:"])', r"\\\1", value)

    if password:
        return f"WIFI:T:WPA;S:{quote(network)};P:{quote(password)};;"
    return f"WIFI:T:nopass;S:{quote(network)};;"


def validate_password(text: str) -> int:
    if text == "-":
        return 16
    if not re.fullmatch(r"[0-9]{1,2}", text) or not 8 <= int(text) <= 64:
        raise ValueError("Введите длину от 8 до 64 или «-» для 16 символов.")
    return int(text)


async def password_tool(message: Message, length: int) -> None:
    groups = (string.ascii_lowercase, string.ascii_uppercase, string.digits, "!@#$%^*()-_=+")
    alphabet = "".join(groups)
    while True:
        password = "".join(secrets.choice(alphabet) for _ in range(length))
        if all(any(char in group for char in password) for group in groups):
            break
    await message.answer(f"🔐 <code>{escape(password)}</code>")


CYR = re.compile(r"[а-яё]", re.I)
LAT = re.compile(r"[a-z]", re.I)
EN_KEYS = "`qwertyuiop[]asdfghjkl;'zxcvbnm,./~QWERTYUIOP{}ASDFGHJKL:\"ZXCVBNM<>?"
RU_KEYS = "ёйцукенгшщзхъфывапролджэячсмитьбю.ЁЙЦУКЕНГШЩЗХЪФЫВАПРОЛДЖЭЯЧСМИТЬБЮ,"
TO_RU = str.maketrans(EN_KEYS, RU_KEYS)
TO_EN = str.maketrans(RU_KEYS, EN_KEYS)

TRANSLIT = dict(zip(
    "абвгдеёжзийклмнопрстуфхцчшщъыьэюя",
    "a b v g d e e zh z i i k l m n o p r s t u f kh ts ch sh shch ie y _ e iu ia".split(),
))
TRANSLIT["ь"] = ""


def transliterate(text: str) -> str:
    parts = []
    for char in text:
        lower = char.lower()
        if lower in TRANSLIT:
            piece = TRANSLIT[lower]
            parts.append(piece.capitalize() if char.isupper() else piece)
        else:
            parts.append(char)
    return "".join(parts)


async def translit_tool(message: Message, text: str) -> None:
    result = transliterate(text)
    await message.answer(f"<code>{escape(result)}</code>" if result else "Результат пуст.")


async def layout_tool(message: Message, text: str) -> None:
    mapping = TO_RU if len(LAT.findall(text)) >= len(CYR.findall(text)) else TO_EN
    await message.answer(f"<code>{escape(text.translate(mapping))}</code>")


async def stats_tool(message: Message, text: str) -> None:
    words = len(re.findall(r"[\w'-]+", text))
    sentences = sum(bool(part.strip()) for part in re.split(r"[.!?…]+", text))
    lines = sum(bool(line.strip()) for line in text.splitlines())
    chars = sum(not char.isspace() for char in text)
    reading = f"≈ {math.ceil(words / 180)} мин" if words >= 180 else "меньше минуты"
    await message.answer(
        "📊 <b>Статистика текста</b>\n"
        f"Символов: {len(text)}\nБез пробельных символов: {chars}\n"
        f"Слов: {words}\nПредложений: {sentences}\nНепустых строк: {lines}\nЧтение: {reading}"
    )


def styled(text: str, upper: int, lower: int, digits: int | None = None) -> str:
    result = []
    for char in text:
        if "A" <= char <= "Z":
            result.append(chr(upper + ord(char) - ord("A")))
        elif "a" <= char <= "z":
            result.append(chr(lower + ord(char) - ord("a")))
        elif digits is not None and "0" <= char <= "9":
            result.append(chr(digits + ord(char) - ord("0")))
        else:
            result.append(char)
    return "".join(result)


async def fancy_tool(message: Message, text: str) -> None:
    variants = {
        "Жирный": styled(text, 0x1D400, 0x1D41A, 0x1D7CE),
        "Без засечек": styled(text, 0x1D5D4, 0x1D5EE, 0x1D7EC),
        "Моноширинный": styled(text, 0x1D670, 0x1D68A, 0x1D7F6),
        "В кружках": styled(text, 0x24B6, 0x24D0),
        "Зачёркнутый": "".join(c if c.isspace() else c + "\u0336" for c in text),
        "Подчёркнутый": "".join(c if c.isspace() else c + "\u0332" for c in text),
        "Вразрядку": " ".join(text),
    }
    await message.answer(
        "✨ Первые четыре варианта оформляют латиницу.\n\n"
        + "\n\n".join(f"{name}\n<code>{escape(value)}</code>" for name, value in variants.items())
    )


BIN_OPS = {
    ast.Add: operator.add, ast.Sub: operator.sub, ast.Mult: operator.mul,
    ast.Div: operator.truediv, ast.FloorDiv: operator.floordiv, ast.Mod: operator.mod,
    ast.Pow: operator.pow,
}
UNARY_OPS = {ast.UAdd: operator.pos, ast.USub: operator.neg}
CALC_FUNCTIONS = {
    "sqrt": math.sqrt, "sin": math.sin, "cos": math.cos, "tan": math.tan,
    "ln": math.log, "log": math.log10, "abs": abs, "round": round,
}
CALC_CONSTANTS = {"pi": math.pi, "пи": math.pi, "e": math.e}


def bounded_number(value: Any) -> int | float:
    if type(value) is int and value.bit_length() <= 2000:
        return value
    if type(value) is float and math.isfinite(value):
        return value
    raise ValueError("Результат слишком большой или не является вещественным числом.")


def eval_node(node: ast.AST) -> int | float:
    if isinstance(node, ast.Constant) and type(node.value) in {int, float}:
        return bounded_number(node.value)
    if isinstance(node, ast.Name) and node.id in CALC_CONSTANTS:
        return CALC_CONSTANTS[node.id]
    if isinstance(node, ast.UnaryOp) and type(node.op) in UNARY_OPS:
        return bounded_number(UNARY_OPS[type(node.op)](eval_node(node.operand)))
    if isinstance(node, ast.BinOp) and type(node.op) in BIN_OPS:
        left, right = eval_node(node.left), eval_node(node.right)
        if isinstance(node.op, ast.Pow):
            if abs(right) > 1000:
                raise ValueError("Слишком большая степень.")
            if type(left) is int and type(right) is int and right > 0:
                if abs(left) > 1 and left.bit_length() * right > 4000:
                    raise ValueError("Результат слишком большой.")
        return bounded_number(BIN_OPS[type(node.op)](left, right))

    if isinstance(node, ast.Call) and isinstance(node.func, ast.Name):
        if node.func.id in CALC_FUNCTIONS and len(node.args) == 1 and not node.keywords:
            try:
                value = CALC_FUNCTIONS[node.func.id](eval_node(node.args[0]))
            except ValueError as exc:
                raise ValueError("Недопустимое значение для функции.") from exc
            return bounded_number(value)
    raise ValueError("Выражение содержит недопустимую операцию.")


def validate_calc(text: str) -> tuple[str, str]:
    expression = text.replace("^", "**").translate(str.maketrans("×÷:,", "*//."))
    try:
        result = eval_node(ast.parse(expression, mode="eval").body)
    except ZeroDivisionError as exc:
        raise ValueError("Делить на ноль нельзя.") from exc
    except (SyntaxError, OverflowError, RecursionError) as exc:
        raise ValueError("Проверьте выражение. Пример: 2*(3+4)^2 или sqrt(144).") from exc
    return text, f"{result:.12g}" if isinstance(result, float) else str(result)


async def calc_tool(message: Message, data: tuple[str, str]) -> None:
    expression, result = data
    await message.answer(f"🧮 {escape(expression)} = <code>{escape(result)}</code>")


DATE_PATTERN = re.compile(r"([0-9]{1,2})[./-]([0-9]{1,2})[./-]([0-9]{4})")
WEEKDAYS = ["понедельник", "вторник", "среда", "четверг", "пятница", "суббота", "воскресенье"]


def validate_dates(text: str) -> list[date]:
    tokens = text.split()
    if not 1 <= len(tokens) <= 2:
        raise ValueError("Введите одну или две даты в формате ДД.ММ.ГГГГ.")
    result = []
    for token in tokens:
        match = DATE_PATTERN.fullmatch(token)
        if not match:
            raise ValueError("Используйте формат ДД.ММ.ГГГГ.")
        day, month, year = map(int, match.groups())
        try:
            result.append(date(year, month, day))
        except ValueError as exc:
            raise ValueError(f"Дата {token} не существует.") from exc
    return result


def today_msk() -> date:
    return datetime.now(timezone(timedelta(hours=3))).date()


def calendar_difference(first: date, second: date) -> tuple[int, int]:
    months = (second.year - first.year) * 12 + second.month - first.month
    months -= int(second.day < first.day)
    return divmod(months, 12)


async def dates_tool(message: Message, dates: list[date]) -> None:
    first = dates[0]
    if len(dates) == 1:
        second = today_msk()
        weekday = WEEKDAYS[first.weekday()]
        if first == second:
            await message.answer(f"📅 {first:%d.%m.%Y}, {weekday}. Это сегодня по Москве.")
            return
        if first > second:
            await message.answer(
                f"📅 {first:%d.%m.%Y}, {weekday}.\nДо даты <b>{(first - second).days} дн.</b>"
            )
            return
    else:
        first, second = sorted(dates)
    years, months = calendar_difference(first, second)
    await message.answer(
        f"📅 {first:%d.%m.%Y} → {second:%d.%m.%Y}\n"
        f"<b>{(second - first).days} дн.</b> · {years} г. {months} мес."
    )


def validate_random(text: str) -> tuple[str, Any]:
    if text == "-":
        return "coin", None
    match = re.fullmatch(r"(-?[0-9]{1,12})\s*(?:-|–|—|до|\s)\s*(-?[0-9]{1,12})", text)
    if match:
        return "range", sorted(map(int, match.groups()))
    items = [item.strip() for item in re.split(r"[,;\n]", text) if item.strip()]
    if len(items) < 2:
        raise ValueError("Введите диапазон, несколько вариантов через запятую или «-».")
    return "choice", items


async def random_tool(message: Message, data: tuple[str, Any]) -> None:
    kind, values = data
    if kind == "coin":
        result = secrets.choice(["Орёл", "Решка"])
    elif kind == "range":
        first, last = values
        result = str(first + secrets.randbelow(last - first + 1))
    else:
        result = secrets.choice(values)
    await message.answer(f"🎲 <b>{escape(result)}</b>")


NICK_ADJECTIVES = "neon silent frozen pixel lunar wild night royal mystic silver ember swift".split()
NICK_NOUNS = "wolf raven panda fox dragon lynx owl comet star cloud storm wave".split()


def validate_nick(text: str) -> str:
    if text == "-":
        return ""
    name = re.sub(r"[^a-z0-9]", "", transliterate(text).lower())
    if not 2 <= len(name) <= 20:
        raise ValueError("После транслитерации нужно от 2 до 20 букв или цифр.")
    return name


async def nick_tool(message: Message, name: str) -> None:
    result = set()
    while len(result) < 10:
        adjective = secrets.choice(NICK_ADJECTIVES)
        noun = secrets.choice(NICK_NOUNS)
        number = secrets.randbelow(900) + 100
        if name:
            result.add(secrets.choice([f"{name}_{noun}{number}", f"{adjective}_{name}{number}"]))
        else:
            result.add(f"{adjective}_{noun}{number}")
    await message.answer("🏷 Варианты\n\n" + "\n".join(f"<code>{n}</code>" for n in sorted(result)))


WEATHER_CODES = {
    0: "ясно", 1: "малооблачно", 2: "переменная облачность", 3: "пасмурно",
    45: "туман", 48: "туман", 51: "морось", 53: "морось", 55: "сильная морось",
    56: "ледяная морось", 57: "ледяная морось", 61: "небольшой дождь",
    63: "дождь", 65: "сильный дождь", 66: "ледяной дождь", 67: "ледяной дождь",
    71: "небольшой снег", 73: "снег", 75: "сильный снег", 77: "снежная крупа",
    80: "ливень", 81: "ливень", 82: "сильный ливень", 85: "снегопад",
    86: "сильный снегопад", 95: "гроза", 96: "гроза с градом", 99: "гроза с градом",
}


async def weather_tool(message: Message, city: str) -> None:
    try:
        async with httpx.AsyncClient(timeout=8) as client:
            response = await client.get(
                "https://geocoding-api.open-meteo.com/v1/search",
                params={"name": city, "count": 1, "language": "ru"},
            )
            response.raise_for_status()
            places = response.json().get("results", [])
            if not places:
                raise ToolError("Город не найден. Проверьте написание.")
            place = places[0]
            response = await client.get(
                "https://api.open-meteo.com/v1/forecast",
                params={
                    "latitude": place["latitude"], "longitude": place["longitude"],
                    "current": "temperature_2m,apparent_temperature,weather_code,wind_speed_10m",
                    "daily": "weather_code,temperature_2m_min,temperature_2m_max,precipitation_probability_max",
                    "forecast_days": 3, "timezone": "auto", "wind_speed_unit": "ms",
                },
            )
            response.raise_for_status()
        data = response.json()
        current, daily = data["current"], data["daily"]
        title = ", ".join(filter(None, [place["name"], place.get("country")]))
        current_desc = WEATHER_CODES.get(current["weather_code"], "нет описания")
        lines = [
            f"🌤 <b>{escape(title)}</b>",
            f"Сейчас {current['temperature_2m']:+.0f} °C, {current_desc}.",
            f"Ощущается как {current['apparent_temperature']:+.0f} °C.",
            f"Ветер {current['wind_speed_10m']:.1f} м/с.",
            "",
        ]
        for day, low, high, code, rain in zip(
            daily["time"], daily["temperature_2m_min"], daily["temperature_2m_max"],
            daily["weather_code"], daily["precipitation_probability_max"],
        ):
            precipitation = "" if rain is None else f", вероятность осадков {rain}%"
            lines.append(
                f"{date.fromisoformat(day):%d.%m}: {low:+.0f}…{high:+.0f} °C, "
                f"{WEATHER_CODES.get(code, 'нет описания')}{precipitation}"
            )
    except (httpx.HTTPError, KeyError, ValueError, TypeError) as exc:
        raise ToolError("Сервис погоды временно недоступен.") from exc
    await message.answer("\n".join(lines))


def validate_currency(text: str) -> tuple[Decimal, str]:
    if text == "-":
        return Decimal(1), ""
    match = re.fullmatch(r"(?:([0-9]{1,12}(?:[.,][0-9]{1,6})?)\s*)?([A-Za-z]{3})", text)
    if not match:
        raise ValueError("Введите код USD, сумму с кодом 100 EUR или «-».")
    amount = Decimal((match[1] or "1").replace(",", "."))
    if amount <= 0:
        raise ValueError("Сумма должна быть больше нуля.")
    return amount, match[2].upper()


async def currency_tool(message: Message, args: tuple[Decimal, str]) -> None:
    amount, code = args
    try:
        async with httpx.AsyncClient(timeout=8) as client:
            response = await client.get("https://www.cbr.ru/scripts/XML_daily.asp")
            response.raise_for_status()
        raw = response.content
        if b'encoding="windows-1251"' in raw[:150].lower():
            raw = raw.decode("cp1251")
        root = ET.fromstring(raw)
        rates = {row.findtext("CharCode"): row for row in root.findall("Valute")}
        if not rates:
            raise ValueError("Пустой ответ")
        lines = [f"💱 Курс Банка России · {root.attrib['Date']}"]
        for currency in ([code] if code else ["USD", "EUR", "CNY"]):
            row = rates.get(currency)
            if row is None:
                raise ToolError(f"Код {currency} отсутствует в таблице Банка России.")
            nominal = Decimal(row.findtext("Nominal", "0"))
            value = Decimal(row.findtext("Value", "0").replace(",", "."))
            rubles = amount * value / nominal
            lines.append(f"{amount:f} {currency} = {rubles:,.2f} ₽".replace(",", " "))
    except (httpx.HTTPError, ET.ParseError, KeyError, ArithmeticError, ValueError) as exc:
        raise ToolError("Сервис курсов временно недоступен.") from exc
    await message.answer("\n".join(lines), parse_mode=None)


# ── Новые услуги ──────────────────────────────────────────────────────────────

FONTS = (
    "/usr/share/fonts/truetype/dejavu/DejaVuSans-Bold.ttf",
    "/usr/share/fonts/truetype/dejavu/DejaVuSans.ttf",
    "/usr/share/fonts/TTF/DejaVuSans.ttf",
)


def load_font(size: int):
    from PIL import ImageFont

    for path in FONTS:
        if os.path.exists(path):
            try:
                return ImageFont.truetype(path, size)
            except OSError:
                continue
    return ImageFont.load_default()


def watermark_bytes(raw: bytes, text: str) -> bytes:
    image = rgb(open_image(raw))
    image.thumbnail((2560, 2560), LANCZOS)
    draw = ImageDraw.Draw(image, "RGBA")
    size = max(14, image.width // 30)
    font = load_font(size)

    box = draw.textbbox((0, 0), text, font=font)
    width, height = box[2] - box[0], box[3] - box[1]
    pad = max(6, size // 2)
    x = image.width - width - pad * 2
    y = image.height - height - pad * 2
    draw.rectangle(
        (x - pad, y - pad, image.width - 1, image.height - 1),
        fill=(0, 0, 0, 90),
    )
    draw.text((x, y - box[1]), text, font=font, fill=(255, 255, 255, 220))
    return encode_image(image, "JPEG", quality=92, optimize=True)


def strip_exif(raw: bytes) -> tuple[bytes, list[str]]:
    image = open_image(raw)
    found: list[str] = []
    try:
        tags = Image.open(io.BytesIO(raw)).getexif()
    except (OSError, ValueError):
        tags = None
    if tags:
        interesting = {
            271: "производитель", 272: "модель", 274: "ориентация",
            305: "программа", 306: "дата съёмки", 34853: "GPS",
            36867: "дата и время", 42036: "объектив",
        }
        for tag, label in interesting.items():
            value = tags.get(tag)
            if value is not None:
                found.append(label)
        if len(found) <= 2:
            found = [f"{len(tags)} полей"]
    clean = ImageOps.exif_transpose(image)
    data = encode_image(rgb(clean), "JPEG", quality=90, optimize=True)
    return data, found


def pdf_input(message: Message) -> str:
    doc = message.document
    if doc is None or not (doc.mime_type or "").endswith("pdf"):
        raise ValueError("Пришлите PDF файлом.")
    if doc.file_size is not None and doc.file_size > MAX_PDF_BYTES:
        raise ValueError("Файл больше 20 МБ.")
    return doc.file_id


async def download_bytes(message: Message, file_id: str) -> bytes:
    buffer = io.BytesIO()
    await message.bot.download(file_id, destination=buffer, timeout=60)
    data = buffer.getvalue()
    if len(data) > MAX_PDF_BYTES:
        raise ToolError("Файл больше 20 МБ.")
    return data


def pdf_lib():
    """PyMuPDF, если стоит (ставится через pip — работает без root)."""
    try:
        import pymupdf  # noqa: F401
    except ImportError:
        try:
            import fitz as pymupdf
        except ImportError:
            return None
        return pymupdf
    return pymupdf


def run_poppler(args: list[str], payload: bytes) -> bytes:
    """Вызов poppler-utils (pdftotext/pdftoppm) через временный файл."""
    import shutil
    import subprocess
    import tempfile

    binary = shutil.which(args[0])
    if binary is None:
        raise ToolError("Обработка PDF сейчас недоступна.")
    with tempfile.TemporaryDirectory() as folder:
        source = os.path.join(folder, "in.pdf")
        with open(source, "wb") as handle:
            handle.write(payload)
        command = [binary, source, *args[1:]]
        try:
            # cwd обязателен: относительное имя результата пишется в рабочую папку
            subprocess.run(command, check=True, timeout=90, capture_output=True, cwd=folder)
        except (subprocess.SubprocessError, OSError) as exc:
            raise ToolError("Не удалось прочитать PDF. Возможно, файл защищён.") from exc
        output = None
        for name in sorted(os.listdir(folder)):
            if name != "in.pdf":
                output = os.path.join(folder, name)
                break
        if output is None:
            raise ToolError("PDF пустой или без текстового слоя.")
        with open(output, "rb") as handle:
            return handle.read()


def pdf_text(payload: bytes) -> str:
    """Текст из PDF: сначала PyMuPDF, потом poppler."""
    module = pdf_lib()
    if module is not None:
        try:
            with module.open(stream=payload, filetype="pdf") as document:
                text = "\n".join(page.get_text() for page in document)
            if text.strip():
                return text.strip()
            raise ToolError("В PDF нет текстового слоя — похоже, это сканы.")
        except ToolError:
            raise
        except Exception as exc:  # noqa: BLE001 — битый файл отдаём понятной ошибкой
            raise ToolError("Не удалось прочитать PDF. Возможно, файл защищён.") from exc
    data = run_poppler(["pdftotext", "-layout", "-enc", "UTF-8", "out.txt"], payload)
    return data.decode("utf-8", "replace").strip()


def pdf_first_page(payload: bytes) -> bytes:
    module = pdf_lib()
    if module is not None:
        try:
            with module.open(stream=payload, filetype="pdf") as document:
                if document.page_count < 1:
                    raise ToolError("В PDF нет страниц.")
                return document[0].get_pixmap(dpi=150).tobytes("png")
        except ToolError:
            raise
        except Exception as exc:  # noqa: BLE001
            raise ToolError("Не удалось прочитать PDF. Возможно, файл защищён.") from exc
    data = run_poppler(["pdftoppm", "-png", "-r", "150", "-f", "1", "-l", "1", "page"], payload)
    return data


MORSE = {
    "а": ".-", "б": "-...", "в": ".--", "г": "--.", "д": "-..", "е": ".", "ё": ".",
    "ж": "...-", "з": "--..", "и": "..", "й": ".---", "к": "-.-", "л": ".-..",
    "м": "--", "н": "-.", "о": "---", "п": ".--.", "р": ".-.", "с": "...", "т": "-",
    "у": "..-", "ф": "..-.", "х": "....", "ц": "-.-.", "ч": "---.", "ш": "----",
    "щ": "--.-", "ъ": "--.--", "ы": "-.--", "ь": "-..-", "э": "..-..", "ю": "..--",
    "я": ".-.",
    "0": "-----", "1": ".----", "2": "..---", "3": "...--", "4": "....-",
    "5": ".....", "6": "-....", "7": "--...", "8": "---..", "9": "----.",
    ".": ".-.-.-", ",": "--..--", "?": "..--..", "!": "-.-.--", "/": "-..-.",
    "-": "-....-", "(": "-.--.", ")": "-.--.-", "@": ".--.-.", ":": "---...",
}
MORSE_REVERSE = {value: key for key, value in MORSE.items()}


def morse_convert(text: str) -> str:
    stripped = text.strip()
    if set(stripped) <= {".", "-", " ", "/"}:
        words = [word for word in re.split(r"\s*/\s*|\s{2,}", stripped) if word]
        decoded = []
        for word in words:
            letters = [MORSE_REVERSE.get(code, "?") for code in word.split()]
            decoded.append("".join(letters))
        return " ".join(decoded).strip() or "Не похоже на азбуку Морзе."
    result = []
    for word in stripped.lower().split():
        codes = [MORSE.get(char, "") for char in word]
        result.append(" ".join(code for code in codes if code))
    return " / ".join(part for part in result if part)


def base64_convert(text: str) -> str:
    import base64
    import binascii

    value = text.strip()
    if re.fullmatch(r"[A-Za-z0-9+/\s]*={0,2}", value) and len(re.sub(r"\s", "", value)) % 4 == 0:
        try:
            decoded = base64.b64decode(re.sub(r"\s", "", value), validate=True).decode("utf-8")
            return f"🔓 Расшифровано:\n<code>{escape(decoded)}</code>"
        except (binascii.Error, UnicodeDecodeError, ValueError):
            pass
    encoded = base64.b64encode(value.encode("utf-8")).decode()
    return f"🔒 Зашифровано:\n<code>{escape(encoded)}</code>"


def json_format(text: str) -> str:
    value = text.strip()
    try:
        parsed = json.loads(value)
    except ValueError as exc:
        raise ValueError("Это не корректный JSON. Проверьте кавычки и запятые.") from exc
    pretty = json.dumps(parsed, ensure_ascii=False, indent=2, sort_keys=False)
    if len(pretty) > 3500:
        raise ValueError("Документ слишком большой для сообщения в Telegram.")
    return f"<pre>{escape(pretty)}</pre>"


def case_convert(text: str) -> str:
    words = text.split()
    lines = [
        f"ВЕРХНИЙ · <code>{escape(text.upper())}</code>",
        f"нижний · <code>{escape(text.lower())}</code>",
        f"С Заглавных · <code>{escape(text.title())}</code>",
        f"Как в предложении · <code>{escape(text.capitalize())}</code>",
        f"кАЖДОЕ ВТОРОЕ · <code>{escape(''.join(c.upper() if i % 2 else c.lower() for i, c in enumerate(text)))}</code>",
        f"зАГЛАВНАЯ КАЖДОГО СЛОВА · <code>{escape(' '.join(w[:1].lower() + w[1:].upper() for w in words))}</code>",
    ]
    return "✨ <b>Варианты регистра</b>\n\n" + "\n".join(lines)


def slug_convert(text: str) -> str:
    value = transliterate(text).lower()
    value = re.sub(r"[^a-z0-9]+", "-", value).strip("-")
    if not value:
        raise ValueError("Не удалось собрать ссылку из этого текста.")
    return f"🔗 <code>{escape(value[:180])}</code>"


def clean_text(text: str) -> str:
    value = text.replace("\r\n", "\n").replace("\r", "\n")
    value = re.sub(r"[ \t]+", " ", value)
    value = re.sub(r" *\n *", "\n", value)
    value = re.sub(r"\n{3,}", "\n\n", value)
    value = re.sub(r"(\w)-\n(\w)", r"\1\2", value)
    value = re.sub(r"[ \t]+([.,;:!?)»])", r"\1", value)
    value = re.sub(r" {2,}", " ", value).strip()
    return f"🧽 <b>Почищено</b>\n\n<pre>{escape(value[:3400])}</pre>"


def hash_text(text: str) -> str:
    import hashlib

    raw = text.encode("utf-8")
    lines = [
        f"MD5 · <code>{hashlib.md5(raw).hexdigest()}</code>",
        f"SHA-1 · <code>{hashlib.sha1(raw).hexdigest()}</code>",
        f"SHA-256 · <code>{hashlib.sha256(raw).hexdigest()}</code>",
    ]
    return "🔑 <b>Хеши текста</b>\n\n" + "\n".join(lines)


def timestamp_convert(text: str) -> str:
    value = text.strip()
    if re.fullmatch(r"\d{9,13}", value):
        seconds = int(value[:10]) if len(value) >= 10 else int(value)
        moment = datetime.fromtimestamp(seconds, timezone.utc)
        moscow = moment.astimezone(timezone(timedelta(hours=3)))
        return (
            f"🕰 <code>{seconds}</code>\n"
            f"UTC: {moment:%d.%m.%Y %H:%M:%S}\n"
            f"Москва: {moscow:%d.%m.%Y %H:%M:%S}"
        )
    parsed = None
    for pattern in ("%d.%m.%Y %H:%M", "%d.%m.%Y", "%Y-%m-%d %H:%M", "%Y-%m-%d"):
        try:
            parsed = datetime.strptime(value, pattern)
            break
        except ValueError:
            continue
    if parsed is None:
        raise ValueError("Введите Unix-время или дату: 13.12.2026 или 13.12.2026 15:30.")
    aware = parsed.replace(tzinfo=timezone(timedelta(hours=3)))
    return (
        f"🕰 {parsed:%d.%m.%Y %H:%M} (Москва)\n"
        f"Unix: <code>{int(aware.timestamp())}</code>\n"
        f"UTC: {aware.astimezone(timezone.utc):%d.%m.%Y %H:%M:%S}"
    )


UNITS = {
    "км": ("длина", 1000.0), "м": ("длина", 1.0), "см": ("длина", 0.01),
    "мм": ("длина", 0.001), "миля": ("длина", 1609.344), "мили": ("длина", 1609.344),
    "фут": ("длина", 0.3048), "фута": ("длина", 0.3048), "футы": ("длина", 0.3048),
    "дюйм": ("длина", 0.0254), "ярд": ("длина", 0.9144),
    "кг": ("масса", 1.0), "г": ("масса", 0.001), "т": ("масса", 1000.0),
    "фунт": ("масса", 0.45359237), "фунта": ("масса", 0.45359237), "унция": ("масса", 0.028349523125),
    "л": ("объём", 1.0), "мл": ("объём", 0.001), "галлон": ("объём", 3.785411784),
    "c": ("температура", 1.0), "ц": ("температура", 1.0), "f": ("температура", 1.0),
    "ф": ("температура", 1.0), "к": ("температура", 1.0),
}


def units_convert(text: str) -> str:
    match = re.fullmatch(
        r"\s*(-?\d+(?:[.,]\d+)?)\s*([A-Za-zА-Яа-я°]+)\s*(?:в|->|→|>)?\s*([A-Za-zА-Яа-я°]+)\s*",
        text,
    )
    if not match:
        raise ValueError("Например: 10 км мили, 100 f c или 5 кг фунты.")
    amount = float(match.group(1).replace(",", "."))
    source = match.group(2).lower().replace("°", "")
    target = match.group(3).lower().replace("°", "")
    if source not in UNITS or target not in UNITS:
        raise ValueError("Не знаю такую единицу. Пример: 10 км мили.")
    kind_a, factor_a = UNITS[source]
    kind_b, factor_b = UNITS[target]
    if kind_a != kind_b:
        raise ValueError("Это разные величины, перевести нельзя.")
    if kind_a == "температура":
        def to_celsius(value: float, unit: str) -> float:
            if unit in {"c", "ц"}:
                return value
            if unit in {"f", "ф"}:
                return (value - 32) * 5 / 9
            return value - 273.15

        def from_celsius(value: float, unit: str) -> float:
            if unit in {"c", "ц"}:
                return value
            if unit in {"f", "ф"}:
                return value * 9 / 5 + 32
            return value + 273.15

        result = from_celsius(to_celsius(amount, source), target)
    else:
        result = amount * factor_a / factor_b
    return (
        f"📐 {amount:g} {escape(match.group(2))} = "
        f"<b>{result:,.4g}</b> {escape(match.group(3))}"
    ).replace(",", " ")


def percent_convert(text: str) -> str:
    value = text.strip()
    match = re.fullmatch(r"\s*(-?\d+(?:[.,]\d+)?)\s*-\s*(-?\d+(?:[.,]\d+)?)\s*", value)
    if match:
        old = float(match.group(1).replace(",", "."))
        new = float(match.group(2).replace(",", "."))
        if old == 0:
            raise ValueError("Старая сумма не может быть нулём.")
        diff = new - old
        percent = diff / abs(old) * 100
        return (
            f"📈 {old:g} → {new:g}\n"
            f"Изменение: <b>{diff:+g}</b> ({percent:+.2f}%)"
        )
    match = re.fullmatch(
        r"\s*(-?\d+(?:[.,]\d+)?)\s*%\s*(?:от|of)?\s*(-?\d+(?:[.,]\d+)?)\s*", value
    )
    if match:
        share = float(match.group(1).replace(",", "."))
        base = float(match.group(2).replace(",", "."))
        return f"🔢 {share:g}% от {base:g} = <b>{base * share / 100:,.2f}</b>".replace(",", " ")
    match = re.fullmatch(
        r"\s*(-?\d+(?:[.,]\d+)?)\s*(?:скидка|минус|-)\s*(\d+(?:[.,]\d+)?)\s*%\s*", value
    )
    if match:
        price = float(match.group(1).replace(",", "."))
        discount = float(match.group(2).replace(",", "."))
        final = price * (1 - discount / 100)
        return (
            f"🏷 {price:g} − {discount:g}% = <b>{final:,.2f}</b>\n"
            f"Экономия: {price - final:,.2f}"
        ).replace(",", " ")
    raise ValueError("Примеры: 15% от 2400, 5000 скидка 15 или 800-1000.")


def split_bill(text: str) -> str:
    match = re.fullmatch(
        r"\s*(\d+(?:[.,]\d+)?)\s*(?:на|/|,)?\s*(\d+)\s*(?:(\d+(?:[.,]\d+)?)\s*%?)?\s*", text
    )
    if not match:
        raise ValueError("Например: 3500 на 4 или 3500 на 4 10 (чаевые 10%).")
    total = float(match.group(1).replace(",", "."))
    people = int(match.group(2))
    if people < 1:
        raise ValueError("Гостей должно быть хотя бы двое.")
    tip = float((match.group(3) or "0").replace(",", "."))
    with_tip = total * (1 + tip / 100)
    return (
        f"🧾 Счёт {total:,.2f}" + (f" + {tip:g}%" if tip else "") + f" на {people}\n"
        f"Итого: <b>{with_tip:,.2f}</b>\n"
        f"С каждого: <b>{with_tip / people:,.2f}</b>"
    ).replace(",", " ")


def photo_with_caption(message: Message) -> tuple[str, str]:
    file_id = photo_input(message)
    caption = (message.caption or "").strip()
    if not caption:
        raise ValueError("Пришлите фото с подписью — подпись станет водяным знаком.")
    if len(caption) > 60:
        raise ValueError("Подпись короче 60 символов.")
    return file_id, caption


async def watermark_tool(message: Message, data: tuple[str, str]) -> None:
    file_id, text = data
    async with IMAGE_SLOTS:
        raw = await download_bytes(message, file_id)
        result = await asyncio.to_thread(watermark_bytes, raw, text)
    await message.answer_document(BufferedInputFile(result, "watermark.jpg"))


async def exif_tool(message: Message, file_id: str) -> None:
    async with IMAGE_SLOTS:
        raw = await download_bytes(message, file_id)
        data, found = await asyncio.to_thread(strip_exif, raw)
    caption = "🧼 Метаданные удалены."
    if found:
        caption = "🧼 Удалено: " + ", ".join(found[:6])
    await message.answer_document(BufferedInputFile(data, "clean.jpg"), caption=caption)


async def pdf_text_tool(message: Message, file_id: str) -> None:
    raw = await download_bytes(message, file_id)
    text = await asyncio.to_thread(pdf_text, raw)
    if not text:
        raise ToolError("В PDF нет текстового слоя — похоже, это сканы.")
    if len(text) <= 3500:
        await message.answer(f"📄 <b>Текст из PDF</b>\n\n<pre>{escape(text)}</pre>")
    else:
        await message.answer_document(
            BufferedInputFile(text.encode("utf-8"), "text.txt"),
            caption="📄 Текст из PDF (полностью в файле)",
        )


async def pdf_page_tool(message: Message, file_id: str) -> None:
    raw = await download_bytes(message, file_id)
    async with IMAGE_SLOTS:
        image = await asyncio.to_thread(pdf_first_page, raw)
    await message.answer_document(BufferedInputFile(image, "page.png"), caption="🖼 Первая страница PDF")


TOOL_CATEGORIES: dict[str, list[str]] = {
    "photo": ["pdf", "compress", "sticker", "circle", "square", "bw", "palette", "watermark", "exif", "ocr", "meme", "qrcode_scan"],
    "docs": ["pdftotext", "pdfpage", "pdflongjpg", "json"],
    "work": ["poll", "contactqr"],
    "text": ["clean", "case", "stats", "layout"],
    "media": ["tts", "ytvideo", "ytaudio", "videocircle", "gif", "videosticker", "silent", "videosmall"],
    "calc": ["calc", "percent", "bill", "units", "dates", "timestamp"],
    "life": ["qr", "wifi", "password", "weather", "currency", "percent", "bill", "units", "dates", "timestamp"],
}
CATEGORY_TITLES = {
    "photo": "🖼 Фото",
    "docs": "📄 Документы",
    "work": "💼 Для работы и учёбы",
    "text": "✍️ Текст",
    "calc": "🧮 Расчёты",
    "life": "🎒 На каждый день",
    "media": "🎧 Медиа и голос",
}


# ── Внешние инструменты: озвучка, YouTube, OCR ────────────────────────────────

TTS_VOICES = {
    "svetlana": ("ru-RU-SvetlanaNeural", "Светлана"),
    "светлана": ("ru-RU-SvetlanaNeural", "Светлана"),
    "dariya": ("ru-RU-DariyaNeural", "Дария"),
    "дария": ("ru-RU-DariyaNeural", "Дария"),
    "dmitry": ("ru-RU-DmitryNeural", "Дмитрий"),
    "дмитрий": ("ru-RU-DmitryNeural", "Дмитрий"),
    "elena": ("ru-RU-ElenaNeural", "Елена"),
    "елена": ("ru-RU-ElenaNeural", "Елена"),
}
TTS_DEFAULT = "svetlana"
TTS_LIMIT = 3000


def run_binary(command: list[str], *, timeout: int = 120, cwd: str | None = None) -> bytes:
    """Запуск внешней утилиты, возвращает stdout."""
    import shutil
    import subprocess

    binary = shutil.which(command[0])
    if binary is None:
        # В виртуальном окружении скрипты лежат рядом с интерпретатором,
        # а в PATH их может не быть.
        import sys

        candidate = os.path.join(os.path.dirname(sys.executable), command[0])
        if os.path.exists(candidate):
            binary = candidate
    if binary is None:
        raise ToolError("Функция сейчас недоступна на сервере.")
    try:
        result = subprocess.run(
            [binary, *command[1:]],
            check=True, timeout=timeout, capture_output=True, cwd=cwd,
        )
    except subprocess.TimeoutExpired as exc:
        raise ToolError("Слишком долго — попробуйте файл поменьше.") from exc
    except subprocess.CalledProcessError as exc:
        detail = (exc.stderr or b"").decode("utf-8", "replace").strip()
        raise ToolError(detail[:200] or "Утилита вернула ошибку.") from exc
    except OSError as exc:
        raise ToolError("Не удалось запустить обработку.") from exc
    return result.stdout


def voice_for(text: str) -> str:
    """Голос выбирается по первой строке вида «голос: дария»."""
    first = text.strip().splitlines()[0].strip().lower()
    match = re.fullmatch(r"(?:голос|voice)\s*[:\-]\s*([a-zа-я]+)", first)
    if match and match.group(1) in TTS_VOICES:
        alias = match.group(1)
        rest = "\n".join(text.strip().splitlines()[1:]).strip()
        return alias, rest or text
    return TTS_DEFAULT, text.strip()


def speech_file(text: str, voice: str) -> bytes:
    import tempfile

    alias, spoken = voice_for(text)
    if not spoken:
        raise ValueError("Пустой текст — нечего читать.")
    if len(spoken) > TTS_LIMIT:
        raise ValueError(f"Текст до {TTS_LIMIT} символов.")
    code = TTS_VOICES[alias][0]
    with tempfile.TemporaryDirectory() as folder:
        target = os.path.join(folder, "voice.mp3")
        run_binary(
            ["edge-tts", "--voice", code, "--text", spoken, "--write-media", target],
            timeout=120,
        )
        if not os.path.exists(target):
            raise ToolError("Синтез речи не удался.")
        with open(target, "rb") as handle:
            return handle.read()


async def speech_tool(message: Message, text: str) -> None:
    async with IMAGE_SLOTS:
        data = await asyncio.to_thread(speech_file, text, TTS_DEFAULT)
    await message.answer_voice(BufferedInputFile(data, "voice.mp3"), caption=None)


YOUTUBE_ID_RE = re.compile(r"^[A-Za-z0-9_-]{6,20}$")
YTDLP_LIMIT = 14 * 1024 * 1024


def youtube_url(text: str) -> str:
    value = text.strip()
    if not value:
        raise ValueError("Пришлите ссылку на YouTube.")
    candidate = value if "://" in value else "https://" + value
    try:
        parsed = urlsplit(candidate)
        host = (parsed.hostname or "").lower().removeprefix("www.")
        if host not in {"youtube.com", "m.youtube.com", "music.youtube.com", "youtu.be"}:
            raise ValueError
        if host == "youtu.be":
            video_id = parsed.path.strip("/").split("/")[0]
        elif parsed.path == "/watch":
            video_id = parse_qs(parsed.query).get("v", [""])[0]
        else:
            parts = [part for part in parsed.path.split("/") if part]
            video_id = parts[1] if len(parts) >= 2 and parts[0] in {"shorts", "live", "embed"} else ""
        if not YOUTUBE_ID_RE.fullmatch(video_id):
            raise ValueError
    except (ValueError, TypeError):
        raise ValueError("Пришлите корректную ссылку на YouTube.") from None
    return candidate


def is_short_video(text: str) -> bool:
    return "/shorts/" in urlsplit(text).path


def yt_dlp_command() -> list[str]:
    """Находит yt-dlp как системную команду или как установленный Python-модуль."""
    import importlib.util
    import shutil
    import sys

    if shutil.which("yt-dlp"):
        return ["yt-dlp"]
    if importlib.util.find_spec("yt_dlp") is not None:
        return [sys.executable, "-m", "yt_dlp"]
    raise ToolError("Не установлен yt-dlp. Добавьте yt-dlp в requirements.txt и перезапустите бота.")


def download_video(url: str) -> tuple[bytes, str]:
    import tempfile

    command = yt_dlp_command()
    with tempfile.TemporaryDirectory() as folder:
        template = os.path.join(folder, "v.%(ext)s")
        try:
            run_binary([
                *command, "--no-playlist", "--no-warnings", "--quiet",
                "-f", "bv*[height<=480]+ba/b[height<=480]/b",
                "--merge-output-format", "mp4",
                "--max-filesize", str(YTDLP_LIMIT),
                "-o", template, url,
            ], timeout=240)
        except ToolError as exc:
            if "larger than" in str(exc).lower():
                raise ToolError("Видео слишком большое. Попробуйте ролик покороче.") from exc
            raise ToolError("YouTube не отдал видео. Возможно, ролик закрыт или удалён.") from exc
        files = [name for name in os.listdir(folder) if not name.endswith(".part")]
        if not files:
            raise ToolError("YouTube не отдал видео. Возможно, ролик закрыт или удалён.")
        path = os.path.join(folder, files[0])
        if os.path.getsize(path) > YTDLP_LIMIT:
            raise ToolError("Видео слишком большое. Попробуйте ролик покороче.")
        with open(path, "rb") as handle:
            return handle.read(), os.path.splitext(files[0])[1] or ".mp4"


def download_audio(url: str) -> bytes:
    import shutil
    import tempfile

    command = yt_dlp_command()
    if shutil.which("ffmpeg") is None:
        raise ToolError("Для извлечения MP3 нужен ffmpeg. Проверьте imageio-ffmpeg в requirements.txt.")
    with tempfile.TemporaryDirectory() as folder:
        template = os.path.join(folder, "a.%(ext)s")
        try:
            run_binary([
                *command, "--no-playlist", "--no-warnings", "--quiet",
                "-x", "--audio-format", "mp3", "--audio-quality", "5",
                "--max-filesize", str(YTDLP_LIMIT), "-o", template, url,
            ], timeout=240)
        except ToolError as exc:
            raise ToolError("YouTube не отдал аудио. Возможно, ролик закрыт или удалён.") from exc
        path = os.path.join(folder, "a.mp3")
        if not os.path.exists(path):
            raise ToolError("YouTube не отдал аудио. Возможно, ролик закрыт или удалён.")
        with open(path, "rb") as handle:
            return handle.read()


def video_payload(url: str) -> tuple[str, str]:
    return youtube_url(url), "full" if not is_short_video(url) else "short"


async def youtube_video_tool(message: Message, data: tuple[str, str]) -> None:
    url, mode = data
    status = await message.answer("⏳ Скачиваю видео, это может занять до минуты…")
    try:
        async with IMAGE_SLOTS:
            raw, ext = await asyncio.to_thread(download_video, url)
        if mode == "short":
            await message.answer_video(BufferedInputFile(raw, f"video{ext}"))
        else:
            await message.answer_video(BufferedInputFile(raw, f"video{ext}"))
    finally:
        with suppress(Exception):
            await status.delete()


async def youtube_audio_tool(message: Message, url: str) -> None:
    status = await message.answer("⏳ Извлекаю звук, это может занять до минуты…")
    try:
        async with IMAGE_SLOTS:
            raw = await asyncio.to_thread(download_audio, url)
        await message.answer_audio(BufferedInputFile(raw, "audio.mp3"))
    finally:
        with suppress(Exception):
            await status.delete()


OCR_LANGS = {"rus+eng": "русский и английский", "rus": "русский", "eng": "английский"}
OCR_LIMIT = 10 * 1024 * 1024


def ocr_bytes(raw: bytes) -> str:
    if len(raw) > OCR_LIMIT:
        raise ToolError("Картинка больше 10 МБ.")
    image = rgb(open_image(raw))
    if image.width < 40 or image.height < 40:
        raise ToolError("Слишком мелкая картинка для распознавания.")
    if max(image.size) > 3000:
        image.thumbnail((3000, 3000), LANCZOS)
    import tempfile

    with tempfile.TemporaryDirectory() as folder:
        path = os.path.join(folder, "page.png")
        image.save(path, "PNG")
        text = run_binary(
            ["tesseract", path, "stdout", "-l", "rus+eng", "--psm", "3"],
            timeout=120,
        ).decode("utf-8", "replace")
    cleaned = "\n".join(line.rstrip() for line in text.splitlines())
    cleaned = re.sub(r"\n{3,}", "\n\n", cleaned).strip()
    if len(cleaned) < 3:
        raise ToolError("Текст не распознан. Попробуйте фото порезче и без бликов.")
    return cleaned


async def ocr_tool(message: Message, file_id: str) -> None:
    async with IMAGE_SLOTS:
        raw = await download_bytes(message, file_id)
        text = await asyncio.to_thread(ocr_bytes, raw)
    if len(text) <= 3500:
        await message.answer(f"🔍 <b>Текст с картинки</b>\n\n<pre>{escape(text)}</pre>")
    else:
        await message.answer_document(
            BufferedInputFile(text.encode("utf-8"), "text.txt"),
            caption="🔍 Распознанный текст (полностью в файле)",
        )


# ── Видео, мемы, QR, перевод ──────────────────────────────────────────────────

MAX_VIDEO_BYTES = 20 * 1024 * 1024
VIDEO_EXTS = {".mp4", ".mov", ".mkv", ".webm", ".avi", ".m4v"}


def video_input(message: Message) -> str:
    """Видео, видео-кружок, GIF или видеофайл."""
    for item in (message.video, message.video_note, message.animation):
        if item is not None:
            size = getattr(item, "file_size", None)
            if size is None or size <= MAX_VIDEO_BYTES:
                return item.file_id
            raise ValueError("Видео больше 20 МБ — Telegram не отдаёт такое боту.")
    doc = message.document
    if doc and os.path.splitext(doc.file_name or "")[1].lower() in VIDEO_EXTS:
        if doc.file_size is None or doc.file_size <= MAX_VIDEO_BYTES:
            return doc.file_id
        raise ValueError("Файл больше 20 МБ.")
    raise ValueError("Пришлите видео, GIF или видео-кружок.")


def ffmpeg_binary() -> str | None:
    """ffmpeg: системный, из venv или скачанный пакетом imageio-ffmpeg."""
    import shutil
    import sys

    found = shutil.which("ffmpeg")
    if found:
        return found
    local = os.path.join(os.path.dirname(sys.executable), "ffmpeg")
    if os.path.exists(local):
        return local
    try:
        import imageio_ffmpeg

        return imageio_ffmpeg.get_ffmpeg_exe()
    except Exception:  # noqa: BLE001 — пакета нет или бинарь не скачался
        return None


def ffmpeg_run(payload: bytes, args: list[str], out_name: str) -> bytes:
    import subprocess
    import tempfile

    binary = ffmpeg_binary()
    if binary is None:
        raise ToolError("Обработка видео сейчас недоступна.")
    with tempfile.TemporaryDirectory() as folder:
        source = os.path.join(folder, "in.bin")
        with open(source, "wb") as handle:
            handle.write(payload)
        target = os.path.join(folder, out_name)
        command = [binary, "-hide_banner", "-loglevel", "error", "-y", "-i", source,
                   *[part.replace("{out}", target) for part in args]]
        try:
            subprocess.run(command, check=True, timeout=180, capture_output=True)
        except subprocess.TimeoutExpired as exc:
            raise ToolError("Видео обрабатывается слишком долго — пришлите покороче.") from exc
        except subprocess.CalledProcessError as exc:
            raise ToolError("Не удалось обработать видео — формат не поддержан.") from exc
        if not os.path.exists(target):
            raise ToolError("Не получилось — попробуйте другое видео.")
        with open(target, "rb") as handle:
            return handle.read()


def video_to_circle(payload: bytes) -> bytes:
    return ffmpeg_run(
        payload,
        ["-t", "60", "-vf",
         "crop='min(iw,ih)':'min(iw,ih)',scale=480:480,fps=30",
         "-c:v", "libx264", "-preset", "veryfast", "-crf", "26",
         "-c:a", "aac", "-b:a", "96k", "-movflags", "+faststart", "{out}"],
        "circle.mp4",
    )


def video_to_gif(payload: bytes) -> bytes:
    return ffmpeg_run(
        payload,
        ["-t", "15", "-vf", "fps=14,scale=480:-2:flags=lanczos",
         "-an", "-c:v", "libx264", "-crf", "28", "-pix_fmt", "yuv420p",
         "-movflags", "+faststart", "{out}"],
        "loop.mp4",
    )


def video_to_sticker(payload: bytes) -> bytes:
    return ffmpeg_run(
        payload,
        ["-t", "3",
         "-vf", "scale=512:512:force_original_aspect_ratio=decrease,pad=512:512:(ow-iw)/2:(oh-ih)/2:color=0x00000000,fps=25",
         "-an", "-c:v", "libvpx-vp9", "-b:v", "350k", "-pix_fmt", "yuva420p",
         "-auto-alt-ref", "0", "{out}"],
        "sticker.webm",
    )


def video_silent(payload: bytes) -> bytes:
    return ffmpeg_run(
        payload,
        ["-an", "-c:v", "copy", "{out}"],
        "silent.mp4",
    )


def video_small(payload: bytes) -> bytes:
    return ffmpeg_run(
        payload,
        ["-vf", "scale='min(854,iw)':-2",
         "-c:v", "libx264", "-preset", "veryfast", "-crf", "32",
         "-c:a", "aac", "-b:a", "64k", "-movflags", "+faststart", "{out}"],
        "small.mp4",
    )


async def media_run(
    message: Message, file_id: str, worker: Callable[[bytes], bytes],
    filename: str, *, caption: str = "", as_video: bool = False,
) -> None:
    status = await message.answer("⏳ Обрабатываю видео…")
    try:
        async with IMAGE_SLOTS:
            raw = await download_bytes(message, file_id)
            result = await asyncio.to_thread(worker, raw)
        upload = BufferedInputFile(result, filename)
        if as_video:
            await message.answer_video(upload, caption=caption or None)
        elif filename.endswith(".webm") and caption == "sticker":
            await message.answer_sticker(upload)
        else:
            await message.answer_animation(upload, caption=caption or None)
    finally:
        with suppress(Exception):
            await status.delete()


def video_tool(worker: Callable[[bytes], bytes], filename: str, *, gif: bool = False):
    async def run(message: Message, file_id: str) -> None:
        if filename.endswith(".webm"):
            status = await message.answer("⏳ Делаю стикер…")
            try:
                async with IMAGE_SLOTS:
                    raw = await download_bytes(message, file_id)
                    result = await asyncio.to_thread(worker, raw)
                await message.answer_sticker(BufferedInputFile(result, filename))
            finally:
                with suppress(Exception):
                    await status.delete()
            return
        await media_run(
            message, file_id, worker, filename, as_video=not gif
        )
    return run


def caption_for_meme(raw: str) -> tuple[str, str]:
    """Подпись к фото: «верх|низ». Пустая часть — без текста."""
    value = raw.strip()
    if not value:
        raise ValueError("Пришлите фото с подписью: верх|низ.")
    if len(value) > 120:
        raise ValueError("Подпись до 120 символов.")
    parts = value.split("|", 1)
    top = parts[0].strip()
    bottom = parts[1].strip() if len(parts) > 1 else ""
    if not top and not bottom:
        raise ValueError("Нужен хотя бы один текст.")
    return top, bottom


def meme_input(message: Message) -> tuple[str, tuple[str, str]]:
    file_id = photo_input(message)
    return file_id, caption_for_meme(message.caption or "")


MEME_FONT = (
    "/usr/share/fonts/truetype/liberation/LiberationSans-Bold.ttf",
    "/usr/local/lib/python3.12/dist-packages/reportlab/fonts/VeraBd.ttf",
)


def meme_font(size: int):
    from PIL import ImageFont

    for path in MEME_FONT:
        if os.path.exists(path):
            try:
                return ImageFont.truetype(path, size)
            except OSError:
                continue
    return ImageFont.load_default()


def draw_caption_line(
    draw: Any, text: str, center_x: int, top_y: int, font: Any, outline: int
) -> None:
    bbox = draw.textbbox((0, 0), text, font=font, stroke_width=outline)
    width = bbox[2] - bbox[0]
    draw.text(
        (center_x - width / 2 - bbox[0], top_y - bbox[1]), text,
        font=font, fill=(255, 255, 255), stroke_width=outline, stroke_fill=(0, 0, 0),
    )


def wrap_words(text: str, font: Any, max_width: int, draw: Any) -> list[str]:
    words = text.split()
    lines: list[str] = []
    current = ""
    for word in words:
        candidate = f"{current} {word}".strip()
        box = draw.textbbox((0, 0), candidate, font=font)
        if box[2] - box[0] <= max_width or not current:
            current = candidate
        else:
            lines.append(current)
            current = word
    if current:
        lines.append(current)
    return lines


def make_meme(raw: bytes, top: str, bottom: str) -> bytes:
    image = rgb(open_image(raw))
    image.thumbnail((1600, 1600), LANCZOS)
    draw = ImageDraw.Draw(image)
    size = max(24, image.width // 12)
    font = meme_font(size)
    outline = max(2, size // 14)

    def block(text: str, at_top: bool) -> None:
        if not text:
            return
        lines = wrap_words(text.upper(), font, int(image.width * 0.92), draw)
        line_height = int(size * 1.08)
        total = line_height * len(lines)
        start_y = int(image.height * 0.02) if at_top else image.height - total - int(image.height * 0.02)
        for index, line in enumerate(lines):
            draw_caption_line(draw, line, image.width // 2, start_y + index * line_height, font, outline)

    block(top, True)
    block(bottom, False)
    return encode_image(image, "JPEG", quality=90, optimize=True)


async def meme_tool(message: Message, data: tuple[str, str]) -> None:
    file_id, (top, bottom) = data
    async with IMAGE_SLOTS:
        raw = await download_bytes(message, file_id)
        result = await asyncio.to_thread(make_meme, raw, top, bottom)
    await message.answer_photo(BufferedInputFile(result, "meme.jpg"))


async def qr_scan_tool(message: Message, file_id: str) -> None:
    async with IMAGE_SLOTS:
        raw = await download_bytes(message, file_id)
        found = await asyncio.to_thread(qr_scan, raw)
    if not found:
        raise ToolError("QR-код или штрихкод не найден. Пришлите фото ближе и без бликов.")
    lines = ["🔎 <b>Распознано</b>", ""]
    for kind, value in found:
        lines.append(f"{kind}: <code>{escape(value)}</code>")
    await message.answer("\n".join(lines), link_preview_is_disabled=True)


def qr_scan(raw: bytes) -> list[tuple[str, str]]:
    import cv2
    import numpy as np

    image = rgb(open_image(raw))
    if max(image.size) < 1600:
        ratio = 1600 / max(image.size)
        image = image.resize((int(image.width * ratio), int(image.height * ratio)), LANCZOS)
    frame = np.array(image)[:, :, ::-1].copy()
    answers: list[tuple[str, str]] = []
    detector = cv2.QRCodeDetector()
    try:
        value, _, _ = detector.detectAndDecode(frame)
        if value:
            answers.append(("QR", value))
    except cv2.error:
        pass
    if not answers:
        try:
            ok, points = detector.detectMulti(frame)
            if ok and points is not None:
                for i in range(len(points)):
                    value, _, _ = detector.detectAndDecodeMulti(frame)
        except cv2.error:
            pass
    if not answers:
        try:
            ok, values, _, _ = detector.detectAndDecodeMulti(frame)
            if ok:
                seen = set()
                for item in values:
                    if item and item not in seen:
                        seen.add(item)
                        answers.append(("QR", item))
        except cv2.error:
            pass
    return answers


def pdf_pages_zip(payload: bytes) -> bytes:
    import io as _io
    import shutil
    import subprocess
    import tempfile
    import zipfile

    module = pdf_lib()
    if module is not None:
        buffer = _io.BytesIO()
        try:
            with module.open(stream=payload, filetype="pdf") as document:
                if document.page_count < 1:
                    raise ToolError("В PDF не оказалось страниц.")
                if document.page_count > 60:
                    raise ToolError("Слишком много страниц — до 60.")
                with zipfile.ZipFile(buffer, "w", zipfile.ZIP_DEFLATED) as archive:
                    for index, page in enumerate(document, start=1):
                        archive.writestr(f"page-{index}.png", page.get_pixmap(dpi=120).tobytes("png"))
            return buffer.getvalue()
        except ToolError:
            raise
        except Exception as exc:  # noqa: BLE001
            raise ToolError("Не удалось прочитать PDF. Возможно, файл защищён.") from exc
    if shutil.which("pdftoppm") is None:
        raise ToolError("Обработка PDF сейчас недоступна.")
    with tempfile.TemporaryDirectory() as folder:
        source = os.path.join(folder, "in.pdf")
        with open(source, "wb") as handle:
            handle.write(payload)
        try:
            subprocess.run(
                ["pdftoppm", "-png", "-r", "120", source, os.path.join(folder, "p")],
                check=True, timeout=180, capture_output=True,
            )
        except (subprocess.SubprocessError, OSError) as exc:
            raise ToolError("Не удалось прочитать PDF. Возможно, файл защищён.") from exc
        pages = sorted(name for name in os.listdir(folder) if name.startswith("p"))
        if not pages:
            raise ToolError("В PDF не оказалось страниц.")
        if len(pages) > 60:
            raise ToolError("Слишком много страниц — до 60.")
        buffer = _io.BytesIO()
        with zipfile.ZipFile(buffer, "w", zipfile.ZIP_DEFLATED) as archive:
            for name in pages:
                archive.write(os.path.join(folder, name), name.replace("p-", "page-"))
        return buffer.getvalue()


async def pdf_pages_tool(message: Message, file_id: str) -> None:
    raw = await download_bytes(message, file_id)
    data = await asyncio.to_thread(pdf_pages_zip, raw)
    await message.answer_document(
        BufferedInputFile(data, "pages.zip"),
        caption="🖼 Все страницы PDF картинками",
    )


def text_reply(fn: Callable[[str], str]) -> Callable[[Message, str], Awaitable[None]]:
    async def run(message: Message, text: str) -> None:
        await message.answer(fn(text))

    return run


def validate_contact_qr(text: str) -> tuple[str, str, str, str]:
    parts = [part.strip() for part in text.split(";")]
    if not 1 <= len(parts) <= 4 or not parts[0]:
        raise ValueError("Формат: Имя;Телефон;Email;Компания. Обязательное поле — имя.")
    parts += [""] * (4 - len(parts))
    name, phone, email, company = parts[:4]
    if len(name) > 80 or len(phone) > 32 or len(email) > 100 or len(company) > 100:
        raise ValueError("Слишком длинное поле. Сократите данные контакта.")
    if email and not re.fullmatch(r"[^@\s]+@[^@\s]+\.[^@\s]+", email):
        raise ValueError("Проверьте адрес электронной почты.")
    if phone and not re.fullmatch(r"[+0-9() .-]{5,32}", phone):
        raise ValueError("Телефон содержит недопустимые символы.")
    return name, phone, email, company


async def contact_qr_tool(message: Message, data: tuple[str, str, str, str]) -> None:
    name, phone, email, company = data
    def esc(value: str) -> str:
        return value.replace("\\", "\\\\").replace(";", "\\;").replace(",", "\\,").replace("\n", "\\n")
    lines = ["BEGIN:VCARD", "VERSION:3.0", f"FN:{esc(name)}"]
    if phone:
        lines.append(f"TEL;TYPE=CELL:{esc(phone)}")
    if email:
        lines.append(f"EMAIL:{esc(email)}")
    if company:
        lines.append(f"ORG:{esc(company)}")
    lines.append("END:VCARD")
    async with IMAGE_SLOTS:
        data_bytes = await asyncio.to_thread(make_qr, "\n".join(lines))
    await message.answer_document(BufferedInputFile(data_bytes, "contact-card-qr.png"),
                                  caption="📇 QR-визитка контакта. Отсканируйте камерой телефона.")


def validate_poll(text: str) -> tuple[str, list[str]]:
    parts = [part.strip() for part in text.split("|")]
    if not 3 <= len(parts) <= 11:
        raise ValueError("Формат: Вопрос | вариант 1 | вариант 2 (до 10 вариантов).")
    question, options = parts[0], parts[1:]
    if not 1 <= len(question) <= 300 or any(not 1 <= len(option) <= 100 for option in options):
        raise ValueError("Вопрос — до 300 символов, каждый вариант — до 100.")
    if len(set(options)) != len(options):
        raise ValueError("Варианты ответа не должны повторяться.")
    return question, options


async def poll_tool(message: Message, data: tuple[str, list[str]]) -> None:
    question, options = data
    await message.answer_poll(question=question, options=options, is_anonymous=True)


TOOLS = {
    "contactqr": Tool(
        "📇 QR-визитка контакта", 2,
        "Формат: Имя;Телефон;Email;Компания. Телефон, email и компанию можно пропустить.",
        text_input(1, 320, validate_contact_qr), contact_qr_tool,
    ),
    "poll": Tool(
        "📊 Создать опрос в Telegram", 2,
        "Формат: Вопрос | вариант 1 | вариант 2 | вариант 3 (от 2 до 10 вариантов).",
        text_input(5, 1200, validate_poll), poll_tool,
    ),
    "pdf": Tool("📄 Фото в PDF", 2, "Пришлите одно фото.", photo_input, photo_tool("pdf")),
    "sticker": Tool("🖼 Фото в стикер", 2, "Пришлите фото. Можно PNG с прозрачностью.", photo_input, photo_tool("sticker")),
    "compress": Tool("🗜 Сжать фото", 2, "Пришлите фото файлом для лучшего результата.", photo_input, photo_tool("compress")),
    "bw": Tool("⚫ Чёрно-белое фото", 1, "Пришлите фото.", photo_input, photo_tool("bw")),
    "square": Tool("⬜ Фото в квадрат", 2, "Пришлите фото для квадрата с размытым фоном.", photo_input, photo_tool("square")),
    "circle": Tool("⭕ Круглая аватарка", 2, "Пришлите фото для круглого PNG.", photo_input, photo_tool("circle")),
    "palette": Tool("🎨 Цвета с фото", 1, "Пришлите фото для палитры с HEX-кодами.", photo_input, photo_tool("palette")),
    "qr": Tool("🔳 QR-код", 1, "Пришлите ссылку или текст.", text_input(1, 1000, validate_qr), qr_tool),
    "wifi": Tool("📶 QR для Wi-Fi", 1, "Формат: Название сети; пароль. Для открытой сети введите только название.", text_input(1, 150, validate_wifi), qr_tool),
    "password": Tool("🔐 Пароль", 1, "Длина от 8 до 64 или «-» для 16 символов.", text_input(1, 2, validate_password), password_tool),
    "layout": Tool("⌨️ Исправить раскладку", 1, "Пришлите текст, например ghbdtn.", text_input(1, 1800), layout_tool),
    "translit": Tool("🔤 Транслит", 1, "Пришлите русский текст или ФИО.", text_input(1, 900), translit_tool),
    "fancy": Tool("✨ Красивый шрифт", 1, "Пришлите текст до 200 символов.", text_input(1, 200), fancy_tool),
    "stats": Tool("📊 Статистика текста", 1, "Пришлите текст для подсчёта слов и символов.", text_input(1, 4096), stats_tool),
    "nick": Tool("🏷 Генератор ников", 1, "Пришлите имя или «-» для случайных ников.", text_input(1, 40, validate_nick), nick_tool),
    "calc": Tool("🧮 Калькулятор", 1, "Например: 2*(3+4)^2, sqrt(144) или 1500*0,13.", text_input(1, 200, validate_calc), calc_tool),
    "dates": Tool("📅 Калькулятор дат", 1, "Пришлите дату ДД.ММ.ГГГГ или две даты через пробел.", text_input(1, 24, validate_dates), dates_tool),
    "random": Tool("🎲 Рандомайзер", 1, "Введите 1-100, список через запятую или «-» для монетки.", text_input(1, 1500, validate_random), random_tool),
    "weather": Tool("🌤 Погода на 3 дня", 1, "Пришлите название города.", text_input(2, 100), weather_tool),
    "currency": Tool("💱 Курс валют", 1, "Введите USD, 100 EUR или «-» для основных валют.", text_input(1, 32, validate_currency), currency_tool),
    # Новые услуги
    "watermark": Tool(
        "💧 Водяной знак", 2,
        "Пришлите фото с подписью — она станет водяным знаком (до 60 символов).",
        photo_with_caption, watermark_tool,
    ),
    "exif": Tool(
        "🕵️ Удалить метаданные", 2,
        "Пришлите фото. Уберу GPS, модель камеры и дату съёмки.",
        photo_input, exif_tool,
    ),
    "pdftotext": Tool(
        "📃 Текст из PDF", 2,
        "Пришлите PDF файлом — вытащу текст.",
        pdf_input, pdf_text_tool,
    ),
    "pdfpage": Tool(
        "🖼 PDF в картинку", 2,
        "Пришлите PDF — отдам первую страницу картинкой.",
        pdf_input, pdf_page_tool,
    ),
    "morse": Tool(
        "📡 Азбука Морзе", 1,
        "Пришлите текст или код из точек и тире.",
        text_input(1, 600), text_reply(morse_convert),
    ),
    "base64": Tool(
        "🔐 Base64", 1,
        "Пришлите текст или base64-строку.",
        text_input(1, 1800), text_reply(base64_convert),
    ),
    "json": Tool(
        "🧩 Форматировать JSON", 1,
        "Пришлите JSON одной строкой.",
        text_input(2, 3000), text_reply(json_format),
    ),
    "case": Tool(
        "🔠 Регистр текста", 1,
        "Пришлите текст — покажу варианты регистра.",
        text_input(1, 500), text_reply(case_convert),
    ),
    "slug": Tool(
        "🔗 Ссылка из текста", 1,
        "Пришлите заголовок — сделаю аккуратный slug.",
        text_input(1, 300), text_reply(slug_convert),
    ),
    "clean": Tool(
        "🧽 Почистить текст", 1,
        "Пришлите текст из PDF или скопированный — уберу лишние пробелы и переносы.",
        text_input(1, 4000), text_reply(clean_text),
    ),
    "hash": Tool(
        "🔑 Хеш текста", 1,
        "Пришлите текст — посчитаю MD5, SHA-1 и SHA-256.",
        text_input(1, 2000), text_reply(hash_text),
    ),
    "timestamp": Tool(
        "🕰 Unix-время", 1,
        "Введите Unix-время или дату: 13.12.2026 15:30.",
        text_input(1, 40), text_reply(timestamp_convert),
    ),
    "units": Tool(
        "📐 Единицы", 1,
        "Например: 10 км мили, 100 f c, 5 кг фунты.",
        text_input(3, 60), text_reply(units_convert),
    ),
    "percent": Tool(
        "📈 Проценты", 1,
        "Например: 15% от 2400, 5000 скидка 15 или 800-1000.",
        text_input(1, 60), text_reply(percent_convert),
    ),
    "bill": Tool(
        "🧾 Разделить счёт", 1,
        "Например: 3500 на 4 или 3500 на 4 10 (чаевые 10%).",
        text_input(3, 40), text_reply(split_bill),
    ),
    # Озвучка, YouTube, распознавание текста
    "tts": Tool(
        "🗣 Текст в голос", 3,
        "Пришлите текст — озвучу женским голосом. Голос можно сменить первой строкой: «голос: дария», «голос: дмитрий».",
        text_input(1, 3000), speech_tool,
    ),
    "ytvideo": Tool(
        "🎬 Видео с YouTube", 4,
        "Пришлите ссылку на ролик или Shorts — скачаю видео до 480p.",
        text_input(10, 2048, video_payload), youtube_video_tool,
    ),
    "ytaudio": Tool(
        "🎧 Звук из YouTube", 3,
        "Пришлите ссылку — достану только аудио в mp3.",
        text_input(10, 2048, youtube_url), youtube_audio_tool,
    ),
    "ocr": Tool(
        "🔍 Текст с фото", 2,
        "Пришлите фото документа, скриншот или страницу — распознаю русский и английский текст.",
        photo_input, ocr_tool,
    ),
    "meme": Tool(
        "😹 Мем из фото", 2,
        "Пришлите фото с подписью «верх|низ». Пустая часть — без текста.",
        meme_input, meme_tool,
    ),
    "qrcode_scan": Tool(
        "🔎 Сканировать QR", 1,
        "Пришлите фото с QR-кодом — прочитаю содержимое.",
        photo_input, qr_scan_tool,
    ),
    "pdflongjpg": Tool(
        "🖼 PDF в картинки", 3,
        "Пришлите PDF — отдам все страницы одним архивом.",
        pdf_input, pdf_pages_tool,
    ),
    # Видео
    "videocircle": Tool(
        "⏺ Видео в кружок", 3,
        "Пришлите видео до 20 МБ — сделаю видео-кружок.",
        video_input, video_tool(video_to_circle, "circle.mp4"),
    ),
    "gif": Tool(
        "🎞 Видео в GIF", 3,
        "Пришлите видео — сделаю беззвучный короткий ролик-петлю.",
        video_input, video_tool(video_to_gif, "loop.mp4", gif=True),
    ),
    "videosticker": Tool(
        "🩵 Стикер из видео", 3,
        "Пришлите видео до 3 секунд — сделаю анимированный стикер.",
        video_input, video_tool(video_to_sticker, "sticker.webm"),
    ),
    "silent": Tool(
        "🔇 Убрать звук", 2,
        "Пришлите видео — верну его без звуковой дорожки.",
        video_input, video_tool(video_silent, "silent.mp4"),
    ),
    "videosmall": Tool(
        "📉 Сжать видео", 3,
        "Пришлите видео — уменьшу размер для отправки.",
        video_input, video_tool(video_small, "small.mp4"),
    ),
}


# ── Меню, баланс и покупки ─────────────────────────────────────────────────


class ShopState(StatesGroup):
    waiting = State()


class AdminState(StatesGroup):
    waiting = State()


class AccessMiddleware(BaseMiddleware):
    async def __call__(self, handler, event, data):
        uid = event.from_user.id
        async with Session() as db:
            banned = await db.scalar(select(User.banned).where(User.id == uid))
        if banned:
            if isinstance(event, CallbackQuery):
                await event.answer("Ваш аккаунт заблокирован.", show_alert=True)
            else:
                await event.answer("Ваш аккаунт заблокирован.")
            return None
        return await handler(event, data)


router = Router()
router.message.filter(F.chat.type == "private", F.from_user)
router.callback_query.filter(F.message.chat.type == "private")
router.message.outer_middleware(AccessMiddleware())
router.callback_query.outer_middleware(AccessMiddleware())


@router.message(CommandStart())
async def start(message: Message, command: CommandObject, state: FSMContext, panels: SponsorPanels):
    await state.clear()
    match = re.fullmatch(r"ref_([0-9]{1,19})", command.args or "")
    referrer = int(match[1]) if match else None
    if referrer is not None and not 0 < referrer <= 2**63 - 1:
        referrer = None
    await register(message.from_user, referrer)
    await message.answer(
        "Добро пожаловать в <b>SponsorFlow</b>. Выполняйте задания, получайте награды и используйте баланс для полезных инструментов.",
        reply_markup=menu(message.from_user.id),
    )
    await panels.issue(message)


@router.message(Command("tasks"))
@router.message(F.text == TASKS)
async def tasks_menu(message: Message, state: FSMContext, panels: SponsorPanels):
    await state.clear()
    await register(message.from_user, None)
    await panels.issue(message)


@router.callback_query(F.data == "check")
async def manual_check(query: CallbackQuery, panels: SponsorPanels):
    uid = query.from_user.id
    lock = panels.lock(uid)
    if lock.locked():
        await query.answer("Проверка уже идёт.")
        return
    await query.answer("Проверяю подписки…")
    async with lock:
        status, credited, remaining = await panels.check_locked(uid, query.message.message_id)
    if status == "stale":
        await query.message.answer("Откройте актуальный список через «📋 Задания».")
    elif status == "cooldown":
        await query.message.answer("Подождите несколько секунд перед следующей проверкой.")
    elif not credited and remaining:
        text = "Подтверждённых подписок пока нет."
        if status == "partial":
            text = "Часть проверок временно недоступна. Попробуйте чуть позже."
        await query.message.answer(text)


@router.message(Command("balance"))
@router.message(F.text == BALANCE)
async def balance_menu(message: Message, state: FSMContext):
    await state.clear()
    await register(message.from_user, None)
    uid = message.from_user.id
    async with Session() as db:
        user = await db.get(User, uid)
        history = list(await db.scalars(
            select(Txn).where(Txn.user_id == uid).order_by(Txn.id.desc()).limit(15)
        ))
    labels = {
        "sponsor": "Задание", "referral": "Реферал", "purchase": "Покупка",
        "refund": "Возврат", "admin": "Администратор",
    }
    lines = [f"💰 Баланс: <b>{format_flow(user.balance)}</b>", "", "<b>Последние операции</b>"]
    for txn in history:
        detail = txn.note or ""
        if txn.kind in {"purchase", "refund"} and detail in TOOLS:
            detail = TOOLS[detail].title
        label = labels.get(txn.kind, txn.kind)
        lines.append(
            f"{txn.created_at:%d.%m %H:%M} · <b>{format_flow(txn.amount) if txn.amount >= 0 else '-' + format_flow(-txn.amount)}</b> · "
            f"{escape(label)} {escape(detail[:95])}"
        )
    if not history:
        lines.append("Операций пока нет.")
    await message.answer("\n".join(lines))


@router.message(Command("referral"))
@router.message(F.text == REFERRALS)
async def referral_menu(message: Message, state: FSMContext):
    await state.clear()
    await register(message.from_user, None)
    uid = message.from_user.id
    async with Session() as db:
        invited = await db.scalar(select(func.count()).select_from(User).where(User.referrer_id == uid))
        rewarded = await db.scalar(select(func.count()).select_from(User).where(
            User.referrer_id == uid, User.ref_rewarded.is_(True)
        ))
        required = await setting_int(db, "ref_required")
        reward = await setting_int(db, "ref_reward")
    bot_user = await message.bot.me()
    url = f"https://t.me/{bot_user.username}?start=ref_{uid}"
    await message.answer(
        f"👥 Приглашено: <b>{invited}</b>\nНаград получено: <b>{rewarded}</b>\n"
        f"Награда {format_flow(reward)} после {required} выполненных заданий приглашённого.\n\n"
        f"<code>{escape(url)}</code>",
        reply_markup=inline([[InlineKeyboardButton(text="Открыть ссылку", url=url)]]),
    )


@router.callback_query(F.data == "cat:home")
async def shop_home(query: CallbackQuery, state: FSMContext):
    await query.answer()
    await state.clear()
    await shop_sections(query.message)


@router.message(Command("shop"))
@router.message(F.text == SHOP)
async def shop_menu(message: Message, state: FSMContext):
    await state.clear()
    await register(message.from_user, None)
    await shop_sections(message)


async def shop_sections(message: Message) -> None:
    async with Session() as db:
        services = {
            entry.code: entry
            for entry in await db.scalars(select(Service).where(Service.active.is_(True)))
        }
    rows = [
        [button(f"{CATEGORY_TITLES[key]}", f"cat:{key}")]
        for key, codes in TOOL_CATEGORIES.items()
        if any(code in services for code in codes)
    ]
    if not rows:
        await message.answer("Каталог пока пуст. Загляните позже.")
        return
    visible_codes = {code for codes in TOOL_CATEGORIES.values() for code in codes}
    count = sum(1 for code in visible_codes if code in services)
    await message.answer(
        f"🧰 <b>Полезные инструменты</b>\nДоступно: {count}. Выберите задачу.",
        reply_markup=inline(rows),
    )


@router.callback_query(F.data.startswith("cat:"))
async def shop_category(query: CallbackQuery, state: FSMContext):
    await state.clear()
    key = query.data.split(":", 1)[1]
    codes = TOOL_CATEGORIES.get(key)
    if not codes:
        await query.answer("Раздел не найден.", show_alert=True)
        return
    async with Session() as db:
        services = {
            entry.code: entry
            for entry in await db.scalars(select(Service).where(Service.active.is_(True)))
        }
    rows = [
        [button(f"{TOOLS[code].title} · {format_flow(services[code].price)}", f"buy:{code}")]
        for code in codes if code in services
    ]
    rows.append([button("⬅️ Разделы", "cat:home")])
    await query.answer()
    await query.message.answer(
        f"{CATEGORY_TITLES[key]}\nВыберите услугу.", reply_markup=inline(rows)
    )


@router.callback_query(F.data.startswith("buy:"))
async def choose_tool(query: CallbackQuery, state: FSMContext):
    code = query.data.split(":", 1)[1]
    tool = TOOLS.get(code)
    async with Session() as db:
        service = await db.get(Service, code) if tool else None
    if service is None or not service.active:
        await query.answer("Услуга недоступна.", show_alert=True)
        return
    await state.clear()
    await state.set_state(ShopState.waiting)
    await state.set_data({"code": code, "price": service.price})
    await query.answer()
    await query.message.answer(
        f"<b>{escape(tool.title)}</b> · {format_flow(service.price)}\n\n"
        f"{escape(tool.prompt)}\n\nОтмена: /cancel"
    )


@router.message(Command("cancel"))
async def cancel(message: Message, state: FSMContext):
    await state.clear()
    await message.answer("Отменено.", reply_markup=menu(message.from_user.id))


@router.message(ShopState.waiting)
async def buy_tool(message: Message, state: FSMContext):
    data = await state.get_data()
    code = data.get("code")
    tool = TOOLS.get(code)
    if not tool:
        await state.clear()
        await message.answer("Откройте магазин и выберите услугу.")
        return
    try:
        value = tool.validate(message)
    except ValueError as exc:
        await message.answer(escape(str(exc)))
        return

    uid, mid = message.from_user.id, message.message_id
    price = int(data["price"])
    failure = ""
    try:
        async with Session.begin() as db:
            service = await db.get(Service, code)
            if service is None or not service.active:
                failure = "Услуга временно отключена."
            elif service.price != price:
                failure = "Цена изменилась. Выберите услугу заново."
            else:
                result = await db.execute(
                    upsert(Purchase, user_id=uid, message_id=mid, code=code, price=price, status="pending")
                    .on_conflict_do_nothing(index_elements=["user_id", "message_id"])
                    .returning(Purchase.message_id)
                )
                if result.scalar_one_or_none() is None:
                    return
                if not await change_balance(db, uid, -price, "purchase", code, require_active=True):
                    raise ToolError("Недостаточно средств на балансе.")
    except ToolError as exc:
        failure = str(exc)

    await state.clear()
    if failure:
        await message.answer(escape(failure), reply_markup=menu(uid))
        return

    try:
        await tool.run(message, value)
    except asyncio.CancelledError:
        await finish_purchase(uid, mid, refund=True)
        raise
    except Exception as exc:
        if not isinstance(exc, ToolError):
            log.warning("Услуга %s завершилась ошибкой: %s", code, type(exc).__name__)
        await finish_purchase(uid, mid, refund=True)
        reason = str(exc) if isinstance(exc, ToolError) else "Не удалось выполнить услугу."
        suffix = f"\nВозвращено: {format_flow(price)}." if price else ""
        await message.answer(escape(reason + suffix))
    else:
        await finish_purchase(uid, mid, refund=False)


# ── Админ-панель ──────────────────────────────────────────────────────────


def admin_keyboard() -> InlineKeyboardMarkup:
    return inline([
        [button("📊 Статистика", "a:stats")],
        [button("🛒 Каталог и цены", "a:services")],
        [button("🌐 Спонсорские сервисы", "a:providers")],
        [button("📋 Задания", "a:tasks:0"), button("➕ Добавить канал", "a:add")],
        [button("⚙️ Лимиты", "a:settings"), button("👤 Пользователь", "a:user")],
    ])


@router.message(Command("admin"))
@router.message(F.text == ADMIN)
async def admin_menu(message: Message, state: FSMContext):
    if message.from_user.id not in ADMIN_IDS:
        await message.answer("Доступ ограничен.")
        return
    await state.clear()
    await register(message.from_user, None)
    await message.answer("🛠 <b>Админ-панель</b>", reply_markup=admin_keyboard())


async def admin_stats(message: Message) -> None:
    async with Session() as db:
        total, banned, balance = (await db.execute(select(
            func.count(User.id),
            func.count(User.id).filter(User.banned.is_(True)),
            func.coalesce(func.sum(User.balance), 0),
        ))).one()
        recent = await db.scalar(select(func.count()).select_from(User).where(
            User.created_at >= utcnow() - timedelta(hours=24)
        ))
        local = await db.scalar(select(func.count()).select_from(Completion))
        external = await db.scalar(select(func.count()).select_from(ExtCompletion))
        transactions = dict((await db.execute(
            select(Txn.kind, func.count()).where(Txn.kind.in_(["purchase", "refund"]))
            .group_by(Txn.kind)
        )).all())
    await message.answer(
        "📊 <b>Статистика</b>\n"
        f"Пользователей: {total}\nЗа 24 часа: {recent}\nВ бане: {banned}\n"
        f"Баланс пользователей: {format_flow(balance)}\nЗадания: {local} локальных, {external} внешних\n"
        f"Списаний за покупки: {transactions.get('purchase', 0)}\n"
        f"Возвратов: {transactions.get('refund', 0)}",
        reply_markup=admin_keyboard(),
    )


async def admin_services(message: Message, key: str | None = None) -> None:
    async with Session() as db:
        services = {row.code: row for row in await db.scalars(select(Service))}
    if key is None:
        rows = [
            [button(CATEGORY_TITLES[cat], f"a:scat:{cat}")]
            for cat, codes in TOOL_CATEGORIES.items()
            if any(code in services for code in codes)
        ]
        rows.append([button("⬅️ Админка", "a:home")])
        await message.answer("🛒 Выберите раздел услуг.", reply_markup=inline(rows))
        return

    rows = []
    for code in TOOL_CATEGORIES.get(key, []):
        service = services.get(code)
        if service:
            indicator = "✅" if service.active else "⏸"
            rows.append([button(
                f"{indicator} {TOOLS[code].title} · {service.price}", f"a:s:{code}"
            )])
    rows.append([button("⬅️ Разделы", "a:services")])
    await message.answer(
        f"{CATEGORY_TITLES.get(key, '🛒 Услуги')}\nВыберите услугу для настройки.",
        reply_markup=inline(rows),
    )


async def admin_service(message: Message, code: str) -> None:
    if code not in TOOLS:
        await message.answer("Услуга отсутствует в каталоге.")
        return
    async with Session() as db:
        row = await db.get(Service, code)
    if row is None:
        return
    action = "Выключить" if row.active else "Включить"
    status = "работает" if row.active else "отключена"
    category = next((cat for cat, codes in TOOL_CATEGORIES.items() if code in codes), "")
    back = f"a:scat:{category}" if category else "a:services"
    await message.answer(
        f"<b>{escape(TOOLS[code].title)}</b>\nЦена: {format_flow(row.price)}\nСтатус: {status}",
        reply_markup=inline([
            [button("💰 Изменить цену", f"a:price:{code}"), button(action, f"a:st:{code}")],
            [button("⬅️ Назад", back)],
        ]),
    )


async def admin_tasks(message: Message, page: int) -> None:
    page = max(0, page)
    page_size = 12
    async with Session() as db:
        tasks = list(await db.scalars(
            select(Task).order_by(Task.id.desc()).offset(page * page_size).limit(page_size + 1)
        ))
    rows = []
    for task in tasks[:page_size]:
        action = "Выключить" if task.active else "Включить"
        rows.append([button(f"#{task.id} · {task.title[:25]} · {action}", f"a:tt:{task.id}:{page}")])
    nav = []
    if page > 0:
        nav.append(button("⬅️", f"a:tasks:{page - 1}"))
    if len(tasks) > page_size:
        nav.append(button("➡️", f"a:tasks:{page + 1}"))
    if nav:
        rows.append(nav)
    rows.append([button("➕ Добавить канал", "a:add"), button("⬅️ Админка", "a:home")])
    await message.answer("📋 Локальные каналы. Награда задаётся при добавлении канала из общей настройки.", reply_markup=inline(rows))


async def admin_settings(message: Message) -> None:
    async with Session() as db:
        values = {key: await setting_int(db, key) for key in SETTING_DEFAULTS}
    rows = [
        [button(
            f"{SETTING_LABELS[key]} · {format_flow(values[key]) if key in {'ref_reward', 'sponsor_reward'} else values[key]}",
            f"a:setting:{key}",
        )]
        for key in SETTING_DEFAULTS
    ]
    rows.append([button("⬅️ Админка", "a:home")])
    await message.answer(
        "⚙️ <b>Настройки</b>\n\n"
        "«Спонсоров в списке всего» — общий максимум заданий на пользователя.\n"
        "«Спонсоров от одного сервиса» — базовый максимум от каждого подключённого сервиса.\n"
        "Отдельный сервис можно включить/выключить и настроить его лимит в разделе «Спонсорские сервисы».",
        reply_markup=inline(rows),
    )


async def admin_providers(message: Message, provider: str | None = None) -> None:
    async with Session() as db:
        values = {
            name: await setting_int(db, f"provider_{name}_enabled")
            for name in PROVIDERS
        }
        common_limit = await setting_int(db, "provider_limit")
    if provider is None:
        rows = []
        for name, label in PROVIDER_LABELS.items():
            configured = bool(API_KEYS.get(name))
            active = bool(values[name]) and configured
            status = "✅ ВКЛ" if active else ("🔑 НЕТ КЛЮЧА" if not configured else "⏸ ВЫКЛ")
            rows.append([button(f"{status} · {label}", f"a:provider:{name}")])
        rows.append([button("🔢 Общий лимит на сервис", "a:setting:provider_limit")])
        rows.append([button("⬅️ Админка", "a:home")])
        await message.answer(
            "🌐 <b>Спонсорские сервисы</b>\n"
            f"Лимит заданий от каждого сервиса: {common_limit}.\n"
            "Ключи API берутся из переменных окружения. Сервис без ключа включить нельзя.",
            reply_markup=inline(rows),
        )
        return

    if provider not in PROVIDERS:
        await message.answer("Сервис не найден.")
        return
    async with Session() as db:
        enabled = bool(await setting_int(db, f"provider_{provider}_enabled"))
        provider_reward = await setting_int(db, f"provider_{provider}_reward")
        provider_limit = await setting_int(db, f"provider_{provider}_limit")
    configured = bool(API_KEYS.get(provider))
    status = "включён" if enabled and configured else "выключен"
    rows = []
    if configured:
        rows.append([button("⏸ Выключить" if enabled else "✅ Включить", f"a:penable:{provider}")])
    else:
        rows.append([button("🔑 Добавьте API-ключ в .env", f"a:provider:{provider}")])
    rows.extend([
        [button(f"🔢 Лимит: {provider_limit} · изменить", f"a:plimit:{provider}")],
        [button(f"💰 Награда: {provider_reward} · изменить", f"a:preward:{provider}")],
        [button("⬅️ Все сервисы", "a:providers")],
    ])
    await message.answer(
        f"<b>{PROVIDER_LABELS[provider]}</b>\n"
        f"API-ключ: {'настроен' if configured else 'не найден'}\n"
        f"Статус: {status}\nЛимит: {provider_limit}\nНаграда за подтверждённое задание: {format_flow(provider_reward)}",
        reply_markup=inline(rows),
    )


async def admin_user(message: Message, uid: int) -> None:
    async with Session() as db:
        user = await db.get(User, uid)
    if not user:
        await message.answer("Пользователь не найден.")
        return
    username = f"@{escape(user.username)}" if user.username else "без username"
    status = "заблокирован" if user.banned else "активен"
    action = "Разбанить" if user.banned else "Забанить"
    await message.answer(
        f"👤 <code>{uid}</code> · {username}\nБаланс: <b>{format_flow(user.balance)}</b>\nСтатус: {status}",
        reply_markup=inline([
            [button("➕ Начислить", f"a:give:{uid}"), button("➖ Списать", f"a:take:{uid}")],
            [button(action, f"a:ban:{uid}"), button("⬅️ Админка", "a:home")],
        ]),
    )


async def admin_prompt(
    message: Message, state: FSMContext, action: str, target: str, prompt: str
) -> None:
    await state.set_state(AdminState.waiting)
    await state.set_data({"action": action, "target": target})
    await message.answer(prompt + "\n\nОтмена: /cancel")


@router.callback_query(F.data.startswith("a:"))
async def admin_callback(query: CallbackQuery, state: FSMContext):
    if query.from_user.id not in ADMIN_IDS:
        await query.answer("Доступ ограничен.", show_alert=True)
        return
    await query.answer()
    await state.clear()
    _, action, *parts = query.data.split(":")
    target = parts[0] if parts else ""
    message = query.message

    if action == "home":
        await message.answer("🛠 <b>Админ-панель</b>", reply_markup=admin_keyboard())
    elif action == "stats":
        await admin_stats(message)
    elif action == "services":
        await admin_services(message)
    elif action == "providers":
        await admin_providers(message)
    elif action == "provider" and target in PROVIDERS:
        await admin_providers(message, target)
    elif action == "penable" and target in PROVIDERS:
        if not API_KEYS.get(target):
            await message.answer(f"Для {PROVIDER_LABELS[target]} сначала задайте {PROVIDERS[target][1]} в .env.")
            return
        async with Session.begin() as db:
            current = await setting_int(db, f"provider_{target}_enabled")
            new_value = 0 if current else 1
            await db.execute(
                upsert(Setting, key=f"provider_{target}_enabled", value=str(new_value))
                .on_conflict_do_update(index_elements=["key"], set_={"value": str(new_value)})
            )
        await admin_providers(message, target)
    elif action == "plimit" and target in PROVIDERS:
        await admin_prompt(message, state, "plimit", target,
                           f"Лимит заданий от {PROVIDER_LABELS[target]}: введите число от 1 до 100.")
    elif action == "preward" and target in PROVIDERS:
        await admin_prompt(message, state, "preward", target,
                           f"Награда за одно подтверждённое задание {PROVIDER_LABELS[target]} в флоу, целым числом.")
    elif action == "scat" and target in TOOL_CATEGORIES:
        await admin_services(message, target)
    elif action == "s":
        await admin_service(message, target)
    elif action == "st" and target in TOOLS:
        async with Session.begin() as db:
            await db.execute(update(Service).where(Service.code == target).values(active=~Service.active))
        await admin_service(message, target)
    elif action == "price" and target in TOOLS:
        await admin_prompt(message, state, action, target, "Введите новую цену в флоу, целым числом.")
    elif action == "tasks" and target.isdigit():
        await admin_tasks(message, int(target))
    elif action == "tt" and len(parts) == 2 and all(part.isdigit() for part in parts):
        async with Session.begin() as db:
            await db.execute(update(Task).where(Task.id == int(target)).values(active=~Task.active))
        await admin_tasks(message, int(parts[1]))
    elif action == "add":
        await admin_prompt(
            message, state, action, "",
            "Пришлите @канал, его числовой ID или перешлите пост из канала.\n"
            "Можно передать готовую ссылку через пробел после ID. Бот должен быть администратором канала.",
        )
    elif action == "settings":
        await admin_settings(message)
    elif action == "setting" and target in SETTING_DEFAULTS:
        minimum = SETTING_MINIMUMS.get(target, 0)
        prompt = (
            f"{SETTING_LABELS[target]}. Введите сумму в флоу, целым числом."
            if target in {"ref_reward", "sponsor_reward"}
            else f"{SETTING_LABELS[target]}. Введите целое число от {minimum} до 1 000 000."
        )
        await admin_prompt(message, state, action, target, prompt)
    elif action == "user":
        await admin_prompt(message, state, action, "", "Пришлите Telegram ID или @username.")
    elif action in {"give", "take"} and target.isdigit():
        await admin_prompt(message, state, action, target, "Пришлите сумму в флоу, целым числом.")
    elif action == "ban" and target.isdigit():
        uid = int(target)
        if uid in ADMIN_IDS:
            await message.answer("Администратор не может быть заблокирован через панель.")
            return
        async with Session.begin() as db:
            await db.execute(update(User).where(User.id == uid).values(banned=~User.banned))
        await admin_user(message, uid)


async def add_channel(message: Message) -> int:
    text = (message.text or "").strip()
    parts = text.split(maxsplit=1)
    origin = message.forward_origin
    url = ""
    if origin is not None and getattr(origin, "chat", None):
        reference = origin.chat.id
    elif parts and re.fullmatch(r"(?:@[A-Za-z0-9_]{3,}|-?[0-9]{1,19})", parts[0]):
        reference = chat_ref(parts[0])
        url = parts[1].strip() if len(parts) == 2 else ""
    else:
        raise ValueError("Пришлите @канал, числовой ID или пересланный пост.")
    if url and (not valid_link(url) or urlsplit(url).hostname not in {"t.me", "telegram.me"}):
        raise ValueError("Пришлите пригласительную ссылку Telegram.")

    chat = await message.bot.get_chat(reference)
    if chat.type not in {"channel", "supergroup", "group"}:
        raise ValueError("Укажите канал или группу.")
    me = await message.bot.me()
    member = await message.bot.get_chat_member(chat.id, me.id)
    if member.status not in {"creator", "administrator"}:
        raise ValueError("Сначала добавьте бота в администраторы канала.")

    chat_id = str(chat.id)
    async with Session() as db:
        existing = await db.scalar(select(Task.id).where(Task.chat_id == chat_id).limit(1))
    if existing is not None:
        raise ValueError(f"Канал уже добавлен как задание #{existing}. Его можно включить в списке.")

    if not url:
        if chat.username:
            url = f"https://t.me/{chat.username}"
        else:
            created = await message.bot.create_chat_invite_link(chat.id, name="SponsorFlow")
            url = created.invite_link

    async with Session.begin() as db:
        default_reward = await setting_int(db, "sponsor_reward")
        task = Task(chat_id=chat_id, title=(chat.title or chat_id)[:255], url=url, reward=default_reward, active=True)
        db.add(task)
        await db.flush()
        return task.id


def bounded_admin_int(text: str, minimum: int) -> int:
    if not re.fullmatch(r"[0-9]{1,7}", text) or not minimum <= int(text) <= 1_000_000:
        raise ValueError(f"Введите целое число от {minimum} до 1 000 000.")
    return int(text)


@router.message(AdminState.waiting)
async def admin_input(message: Message, state: FSMContext):
    if message.from_user.id not in ADMIN_IDS:
        await state.clear()
        return

    data = await state.get_data()
    action, target = data.get("action"), data.get("target", "")
    text = (message.text or "").strip()

    try:
        if action == "add":
            task_id = await add_channel(message)
            await state.clear()
            await message.answer(f"Канал добавлен как задание #{task_id}.", reply_markup=admin_keyboard())
            return

        if action == "user":
            async with Session() as db:
                if re.fullmatch(r"[0-9]{1,19}", text) and int(text) <= 2**63 - 1:
                    uid = await db.scalar(select(User.id).where(User.id == int(text)))
                else:
                    username = text.lstrip("@").lower()
                    if not re.fullmatch(r"[a-z0-9_]{3,32}", username):
                        raise ValueError("Введите существующий ID или @username.")
                    uid = await db.scalar(select(User.id).where(
                        func.lower(User.username) == username
                    ).order_by(User.id.desc()).limit(1))
            if uid is None:
                raise ValueError("Пользователь не найден.")
            await state.clear()
            await admin_user(message, uid)
            return

        if action == "price" and target in TOOLS:
            value = parse_flow_units(text, minimum=0)
            async with Session.begin() as db:
                await db.execute(update(Service).where(Service.code == target).values(price=value))
            await state.clear()
            await admin_service(message, target)
            return

        if action == "plimit" and target in PROVIDERS:
            value = bounded_admin_int(text, 1)
            if value > 100:
                raise ValueError("Лимит сервиса должен быть от 1 до 100.")
            key = f"provider_{target}_limit"
            async with Session.begin() as db:
                await db.execute(
                    upsert(Setting, key=key, value=str(value)).on_conflict_do_update(
                        index_elements=["key"], set_={"value": str(value)}
                    )
                )
            await state.clear()
            await admin_providers(message, target)
            return

        if action == "preward" and target in PROVIDERS:
            value = parse_flow_units(text, minimum=0)
            key = f"provider_{target}_reward"
            async with Session.begin() as db:
                await db.execute(
                    upsert(Setting, key=key, value=str(value)).on_conflict_do_update(
                        index_elements=["key"], set_={"value": str(value)}
                    )
                )
            await state.clear()
            await admin_providers(message, target)
            return

        if action == "setting" and target in SETTING_DEFAULTS:
            if target in {"ref_reward", "sponsor_reward"}:
                value = parse_flow_units(text, minimum=SETTING_MINIMUMS.get(target, 0))
            else:
                value = bounded_admin_int(text, SETTING_MINIMUMS.get(target, 0))
            async with Session.begin() as db:
                await db.execute(
                    upsert(Setting, key=target, value=str(value)).on_conflict_do_update(
                        index_elements=["key"], set_={"value": str(value)}
                    )
                )
            await state.clear()
            await admin_settings(message)
            return

        if action in {"give", "take"} and target.isdigit():
            uid = int(target)
            amount = parse_flow_units(text, minimum=1)
            delta = amount if action == "give" else -amount
            async with Session.begin() as db:
                adjusted = await change_balance(
                    db, uid, delta, "admin", f"Администратор {message.from_user.id}"
                )
            if not adjusted:
                raise ValueError("Пользователь не найден или на его балансе недостаточно средств.")
            await state.clear()
            if delta > 0:
                with suppress(TelegramAPIError):
                    await message.bot.send_message(uid, f"💰 Администратор начислил {format_flow(amount)}.")
            await admin_user(message, uid)
            return

        await state.clear()
        await message.answer("Откройте панель через /admin.")
    except ValueError as exc:
        await message.answer(escape(str(exc)))
    except TelegramAPIError:
        await message.answer(
            "Telegram не разрешил операцию. Проверьте ID канала и права бота "
            "на просмотр участников и создание ссылки."
        )


@router.message()
async def fallback(message: Message):
    await message.answer("Воспользуйтесь кнопками меню или отправьте /start.")


async def main() -> None:
    if not BOT_TOKEN:
        raise RuntimeError("Укажите BOT_TOKEN в файле .env рядом с main.py.")

    await init_db()
    bot = Bot(
        token=BOT_TOKEN,
        default=DefaultBotProperties(parse_mode="HTML", link_preview_is_disabled=True),
    )
    dispatcher = Dispatcher(events_isolation=SimpleEventIsolation())
    dispatcher.include_router(router)

    try:
        async with httpx.AsyncClient(
            timeout=httpx.Timeout(8),
            limits=httpx.Limits(max_connections=24, max_keepalive_connections=12),
        ) as client:
            panels = SponsorPanels(bot, client)
            await panels.restore()
            log.info(
                "Администраторов: %d. Провайдеры: %s",
                len(ADMIN_IDS),
                ", ".join(name for name, key in API_KEYS.items() if key) or "локальные каналы",
            )
            try:
                await dispatcher.start_polling(
                    bot,
                    panels=panels,
                    allowed_updates=dispatcher.resolve_used_update_types(),
                    close_bot_session=False,
                )
            finally:
                await panels.close()
    finally:
        await bot.session.close()
        await engine.dispose()


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    logging.getLogger("httpx").setLevel(logging.WARNING)
    asyncio.run(main())
