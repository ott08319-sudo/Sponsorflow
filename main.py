from __future__ import annotations
import ast
import asyncio
import io
import json
import logging
import math
import operator
import os
import re
import secrets
import string
import time
import xml.etree.ElementTree as ET
from collections.abc import Awaitable, Callable
from contextlib import suppress
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from html import escape
from pathlib import Path
from typing import Any
from urllib.parse import urlsplit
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
SPONSOR_REWARD = 1
MAX_IMAGE_BYTES = 20 * 1024 * 1024
MAX_IMAGE_PIXELS = 24_000_000
Image.MAX_IMAGE_PIXELS = MAX_IMAGE_PIXELS

PROVIDERS = {
    "tgrass": ("https://tgrass.space", "TGRASS_API_KEY"),
    "piarflow": ("https://piarflow.com/v1", "PIARFLOW_API_KEY"),
    "flowly": ("https://flowly.guru/api/v1", "FLOWLY_API_KEY"),
}
API_KEYS = {
    name: os.getenv(env, "").strip()
    for name, (_, env) in PROVIDERS.items()
}
PIARFLOW_WITHOUT_TOKEN = os.getenv("PIARFLOW_WITHOUT_TOKEN", "0") == "1"

TASKS = "📋 Задания"
SHOP = "🛒 Магазин"
BALANCE = "💰 Баланс"
REFERRALS = "👥 Рефералы"
ADMIN = "🛠 Админка"

SETTING_DEFAULTS = {"ref_required": 3, "ref_reward": 10}
SETTING_LABELS = {
    "ref_required": "Подписок для реферальной награды",
    "ref_reward": "Реферальная награда, флоу",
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
    return int(row.value) if row else SETTING_DEFAULTS[key]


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


async def sponsor_post(
    client: httpx.AsyncClient, provider: str, path: str, payload: dict[str, Any]
) -> dict[str, Any]:
    base_url, _ = PROVIDERS[provider]
    key = API_KEYS[provider]
    headers = {"Authorization": f"Bearer {key}"} if provider == "piarflow" else {"Auth": key}
    response = await client.post(base_url + path, headers=headers, json=payload)
    response.raise_for_status()
    data = response.json()
    if not isinstance(data, dict):
        raise ValueError("Некорректный ответ API")
    return data


async def fetch_external(
    client: httpx.AsyncClient, provider: str, user: TelegramUser
) -> list[Offer]:
    if provider == "piarflow":
        payload = {"user_id": user.id, "chat_id": user.id, "max_sponsors": EXTERNAL_LIMIT}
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
        else:
            payload["offers_limit"] = EXTERNAL_LIMIT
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
        if provider == "piarflow":
            if row.get("status") not in {"unsubscribed", "not_subscribed"}:
                continue
            key = link
        else:
            offer_id = row.get("offer_id")
            if row.get("subscribed") is not False or type(offer_id) is not int:
                continue
            key = str(offer_id)
        title = str(row.get("name") or row.get("title") or "")
        offers.append(Offer(provider, key, title, link))
    return offers


async def check_piarflow(
    client: httpx.AsyncClient, uid: int, offers: list[Offer]
) -> dict[Offer, str]:
    data = await sponsor_post(
        client, "piarflow", "/sponsors/check",
        {"user_id": uid, "links": [offer.link for offer in offers]},
    )
    rows = data.get("sponsors", data.get("results"))
    if data.get("status") != "ok" or not isinstance(rows, list):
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


async def record_completion(db: AsyncSession, uid: int, offer: Offer) -> bool:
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
    await change_balance(db, uid, SPONSOR_REWARD, "sponsor", offer.title or offer.provider)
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
        providers = [provider for provider, key in API_KEYS.items() if key]
        external = await asyncio.gather(
            *(self.limited(fetch_external, self.client, provider, user) for provider in providers),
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
        ][:LOCAL_LIMIT]
        seen = {offer.link for offer in offers}
        failed = False
        for provider, result in zip(providers, external):
            if isinstance(result, BaseException):
                failed = True
                log.warning("Выдача %s: %s", provider, type(result).__name__)
                continue
            accepted = 0
            for offer in result:
                if offer.link in seen or (provider, offer.key) in done_ext:
                    continue
                offers.append(offer)
                seen.add(offer.link)
                accepted += 1
                if accepted >= EXTERNAL_LIMIT:
                    break
        return offers, failed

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
            f"Начислено за этот список: <b>{credited} флоу</b>",
            f"Баланс: <b>{balance} флоу</b>",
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

        piar = [o for o in offers if o.provider == "piarflow" and API_KEYS["piarflow"]]
        checks = [
            self.limited(check_one, self.client, self.bot, uid, o, local_tasks)
            for o in offers
            if o.provider == "telegram" or (o.provider != "piarflow" and API_KEYS.get(o.provider))
        ]
        if piar:
            checks.append(self.limited(check_piarflow, self.client, uid, piar))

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
                if status == "done":
                    credited += SPONSOR_REWARD if await record_completion(db, uid, offer) else 0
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


TOOLS = {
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
        "Добро пожаловать в <b>SponsorFlow</b>. Выполняйте задания и тратьте флоу в магазине.",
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
    lines = [f"💰 Баланс: <b>{user.balance} флоу</b>", "", "<b>Последние операции</b>"]
    for txn in history:
        detail = txn.note or ""
        if txn.kind in {"purchase", "refund"} and detail in TOOLS:
            detail = TOOLS[detail].title
        label = labels.get(txn.kind, txn.kind)
        lines.append(
            f"{txn.created_at:%d.%m %H:%M} · <b>{txn.amount:+d}</b> · "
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
        f"Награда {reward} флоу после {required} выполненных заданий приглашённого.\n\n"
        f"<code>{escape(url)}</code>",
        reply_markup=inline([[InlineKeyboardButton(text="Открыть ссылку", url=url)]]),
    )


@router.message(Command("shop"))
@router.message(F.text == SHOP)
async def shop_menu(message: Message, state: FSMContext):
    await state.clear()
    await register(message.from_user, None)
    async with Session() as db:
        services = {
            entry.code: entry
            for entry in await db.scalars(select(Service).where(Service.active.is_(True)))
        }
    rows = [
        [button(f"{tool.title} · {services[code].price} флоу", f"buy:{code}")]
        for code, tool in TOOLS.items() if code in services
    ]
    await message.answer(
        "🛒 <b>Магазин</b>\nВыберите услугу." if rows else "Магазин пока пуст.",
        reply_markup=inline(rows) if rows else None,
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
        f"<b>{escape(tool.title)}</b> · {service.price} флоу\n\n"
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
                    raise ToolError("Недостаточно флоу для покупки.")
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
        suffix = f"\nВозвращено: {price} флоу." if price else ""
        await message.answer(escape(reason + suffix))
    else:
        await finish_purchase(uid, mid, refund=False)


# ── Админ-панель ──────────────────────────────────────────────────────────


def admin_keyboard() -> InlineKeyboardMarkup:
    return inline([
        [button("📊 Статистика", "a:stats")],
        [button("🛒 Услуги и цены", "a:services")],
        [button("📋 Задания", "a:tasks:0"), button("➕ Добавить канал", "a:add")],
        [button("⚙️ Рефералка", "a:settings"), button("👤 Пользователь", "a:user")],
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
        f"Флоу на балансах: {balance}\nЗадания: {local} локальных, {external} внешних\n"
        f"Списаний за покупки: {transactions.get('purchase', 0)}\n"
        f"Возвратов: {transactions.get('refund', 0)}",
        reply_markup=admin_keyboard(),
    )


async def admin_services(message: Message) -> None:
    async with Session() as db:
        services = {row.code: row for row in await db.scalars(select(Service))}
    rows = []
    for code, tool in TOOLS.items():
        service = services.get(code)
        if service:
            indicator = "✅" if service.active else "⏸"
            rows.append([button(f"{indicator} {tool.title} · {service.price}", f"a:s:{code}")])
    rows.append([button("⬅️ Админка", "a:home")])
    await message.answer("🛒 Выберите услугу для настройки.", reply_markup=inline(rows))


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
    await message.answer(
        f"<b>{escape(TOOLS[code].title)}</b>\nЦена: {row.price} флоу\nСтатус: {status}",
        reply_markup=inline([
            [button("💰 Изменить цену", f"a:price:{code}"), button(action, f"a:st:{code}")],
            [button("⬅️ Услуги", "a:services")],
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
    await message.answer("📋 Локальные каналы. Награда за задание: 1 флоу.", reply_markup=inline(rows))


async def admin_settings(message: Message) -> None:
    async with Session() as db:
        values = {key: await setting_int(db, key) for key in SETTING_DEFAULTS}
    rows = [[button(f"{SETTING_LABELS[key]} · {values[key]}", f"a:setting:{key}")] for key in values]
    rows.append([button("⬅️ Админка", "a:home")])
    await message.answer("⚙️ Настройки реферальной программы.", reply_markup=inline(rows))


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
        f"👤 <code>{uid}</code> · {username}\nБаланс: <b>{user.balance}</b>\nСтатус: {status}",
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
    elif action == "s":
        await admin_service(message, target)
    elif action == "st" and target in TOOLS:
        async with Session.begin() as db:
            await db.execute(update(Service).where(Service.code == target).values(active=~Service.active))
        await admin_service(message, target)
    elif action == "price" and target in TOOLS:
        await admin_prompt(message, state, action, target, "Введите новую цену от 0 до 1 000 000.")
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
        minimum = 1 if target == "ref_required" else 0
        await admin_prompt(
            message, state, action, target,
            f"{SETTING_LABELS[target]}. Введите целое число от {minimum} до 1 000 000.",
        )
    elif action == "user":
        await admin_prompt(message, state, action, "", "Пришлите Telegram ID или @username.")
    elif action in {"give", "take"} and target.isdigit():
        await admin_prompt(message, state, action, target, "Пришлите сумму от 1 до 1 000 000.")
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
        task = Task(chat_id=chat_id, title=(chat.title or chat_id)[:255], url=url, reward=1, active=True)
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
            value = bounded_admin_int(text, 0)
            async with Session.begin() as db:
                await db.execute(update(Service).where(Service.code == target).values(price=value))
            await state.clear()
            await admin_service(message, target)
            return

        if action == "setting" and target in SETTING_DEFAULTS:
            value = bounded_admin_int(text, 1 if target == "ref_required" else 0)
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
            amount = bounded_admin_int(text, 1)
            delta = amount if action == "give" else -amount
            async with Session.begin() as db:
                adjusted = await change_balance(
                    db, uid, delta, "admin", f"Администратор {message.from_user.id}"
                )
            if not adjusted:
                raise ValueError("Пользователь не найден или на его балансе недостаточно флоу.")
            await state.clear()
            if delta > 0:
                with suppress(TelegramAPIError):
                    await message.bot.send_message(uid, f"💰 Администратор начислил {amount} флоу.")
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
