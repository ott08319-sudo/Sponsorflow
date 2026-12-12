import asyncio
import io
import ipaddress
import logging
import os
import re
import secrets
import socket
import string
import tempfile
from contextlib import suppress
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Awaitable, Callable
from urllib.parse import quote, unquote, urlparse

import httpx
import qrcode
import yt_dlp
from aiogram import BaseMiddleware, Bot, Dispatcher, F, Router
from aiogram.exceptions import TelegramAPIError, TelegramBadRequest
from aiogram.filters import Command, CommandObject, CommandStart
from aiogram.fsm.context import FSMContext
from aiogram.fsm.state import State, StatesGroup
from aiogram.types import (BufferedInputFile, CallbackQuery, FSInputFile, KeyboardButton, Message,
                           ReplyKeyboardMarkup)
from aiogram.utils.keyboard import InlineKeyboardBuilder
from deep_translator import GoogleTranslator
from dotenv import load_dotenv
from gtts import gTTS
from PIL import Image, ImageOps
from playwright.async_api import Error as PlaywrightError
from playwright.async_api import async_playwright
from sqlalchemy import (BigInteger, Boolean, DateTime, Integer, String, UniqueConstraint, func, select,
                        update)
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.dialects.sqlite import insert as sqlite_insert
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column

# ───────────────────────── Конфиг ─────────────────────────
load_dotenv()
BOT_TOKEN = os.environ["BOT_TOKEN"]
ADMIN_IDS = {int(x) for x in os.getenv("ADMIN_IDS", "").split(",") if x.strip()}
DATABASE_URL = os.getenv("DATABASE_URL", "sqlite+aiosqlite:///sponsorflow.db")
MAX_MB = int(os.getenv("MAX_UPLOAD_MB", "50"))  # лимит Bot API на отправку файла
LIMIT = MAX_MB * 1024 * 1024
HEAVY = asyncio.Semaphore(int(os.getenv("HEAVY_CONCURRENCY", "3")))
UA = {"User-Agent": "SponsorFlowBot/1.0"}

logging.basicConfig(level=logging.INFO)
log = logging.getLogger("sponsorflow")

# ───────────────────────── База ─────────────────────────
engine = create_async_engine(DATABASE_URL)
Session = async_sessionmaker(engine, expire_on_commit=False)


def utcnow() -> datetime:
    return datetime.now(timezone.utc).replace(tzinfo=None)


class Base(DeclarativeBase):
    pass


class User(Base):
    __tablename__ = "users"
    id: Mapped[int] = mapped_column(BigInteger, primary_key=True)
    username: Mapped[str | None] = mapped_column(String(64))
    balance: Mapped[int] = mapped_column(Integer, default=0)
    referrer_id: Mapped[int | None] = mapped_column(BigInteger)
    ref_rewarded: Mapped[bool] = mapped_column(Boolean, default=False)
    banned: Mapped[bool] = mapped_column(Boolean, default=False)
    created_at: Mapped[datetime] = mapped_column(DateTime, default=utcnow)


class Task(Base):
    __tablename__ = "tasks"
    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    chat_id: Mapped[int] = mapped_column(BigInteger)
    title: Mapped[str] = mapped_column(String(128))
    url: Mapped[str] = mapped_column(String(256))
    reward: Mapped[int] = mapped_column(Integer)
    active: Mapped[bool] = mapped_column(Boolean, default=True)


class Completion(Base):
    __tablename__ = "completions"
    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    user_id: Mapped[int] = mapped_column(BigInteger, index=True)
    task_id: Mapped[int] = mapped_column(Integer)
    created_at: Mapped[datetime] = mapped_column(DateTime, default=utcnow)
    __table_args__ = (UniqueConstraint("user_id", "task_id"),)  # защита от двойного начисления


class Txn(Base):
    __tablename__ = "transactions"
    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    user_id: Mapped[int] = mapped_column(BigInteger, index=True)
    amount: Mapped[int] = mapped_column(Integer)
    kind: Mapped[str] = mapped_column(String(16))  # sponsor/referral/purchase/refund/admin
    note: Mapped[str] = mapped_column(String(256), default="")
    created_at: Mapped[datetime] = mapped_column(DateTime, default=utcnow)


class Service(Base):
    __tablename__ = "services"
    code: Mapped[str] = mapped_column(String(32), primary_key=True)
    price: Mapped[int] = mapped_column(Integer)
    active: Mapped[bool] = mapped_column(Boolean, default=True)


class Setting(Base):
    __tablename__ = "settings"
    key: Mapped[str] = mapped_column(String(32), primary_key=True)
    value: Mapped[int] = mapped_column(Integer)


SETTINGS = {
    "ref_required": (3, "Сколько спонсоров должен выполнить приглашённый", 1),
    "ref_reward": (10, "Награда пригласившему, флоу", 0),
}


def insert_ignore(model, **values):
    ins = pg_insert if engine.dialect.name == "postgresql" else sqlite_insert
    return ins(model).values(**values).on_conflict_do_nothing()


async def get_setting(s: AsyncSession, key: str) -> int:
    row = await s.get(Setting, key)
    return row.value if row else SETTINGS[key][0]


async def credit(s: AsyncSession, uid: int, amount: int, kind: str, note: str = "") -> None:
    await s.execute(update(User).where(User.id == uid).values(balance=User.balance + amount))
    s.add(Txn(user_id=uid, amount=amount, kind=kind, note=note[:256]))


async def try_debit(s: AsyncSession, uid: int, amount: int, kind: str, note: str = "") -> bool:
    res = await s.execute(update(User).where(User.id == uid, User.balance >= amount)
                          .values(balance=User.balance - amount))
    if res.rowcount != 1:
        return False
    s.add(Txn(user_id=uid, amount=-amount, kind=kind, note=note[:256]))
    return True


# ───────────────────────── Услуги: общее ─────────────────────────
class ToolError(Exception):
    """Ошибка с текстом для пользователя. Флоу возвращаются."""


@dataclass(frozen=True)
class Tool:
    title: str
    price: int
    prompt: str
    validate: Callable[[Message], Any]  # ValueError: попросить ввести заново, флоу не списываются
    run: Callable[[Message, Any], Awaitable[None]]
    heavy: bool = False


CYR = re.compile("[а-яА-ЯёЁ]")


def text_input(fn: Callable[[str], Any]) -> Callable[[Message], Any]:
    def v(msg: Message):
        if not msg.text:
            raise ValueError("Нужен текст")
        return fn(msg.text)
    return v


def length(lo: int, hi: int) -> Callable[[str], str]:
    def v(text: str) -> str:
        t = text.strip()
        if not lo <= len(t) <= hi:
            raise ValueError(f"Длина текста: от {lo} до {hi} символов")
        return t
    return v


def parse_url(text: str) -> str:
    url = text.strip()
    u = urlparse(url)
    if u.scheme not in ("http", "https") or not u.hostname or len(url) > 2000:
        raise ValueError("Нужна ссылка вида https://…")
    return url


async def ensure_public(url: str) -> None:
    """Защита от SSRF: не пускать бота в localhost и внутреннюю сеть сервера."""
    host = urlparse(url).hostname
    if not host:
        raise ToolError("Некорректная ссылка")
    try:
        infos = await asyncio.get_running_loop().getaddrinfo(host, None)
    except socket.gaierror:
        raise ToolError("Не удалось найти хост")
    for *_, sockaddr in infos:
        if not ipaddress.ip_address(sockaddr[0].split("%")[0]).is_global:
            raise ToolError("Адреса внутренних сетей запрещены")


def photo_input(msg: Message) -> str:
    if msg.photo:
        return msg.photo[-1].file_id
    d = msg.document
    if d and (d.mime_type or "").startswith("image/") and (d.file_size or 0) <= 20 * 1024 * 1024:
        return d.file_id
    raise ValueError("Пришлите фото (картинкой или файлом до 20 МБ)")


async def load_image(msg: Message, file_id: str) -> bytes:
    return (await msg.bot.download(file_id)).getvalue()


# ───────────────────────── Услуги: реализация ─────────────────────────
def _ytdl(target: str, outdir: str, opts: dict) -> Path:
    base = {"outtmpl": f"{outdir}/%(title).80s.%(ext)s", "noplaylist": True, "quiet": True,
            "no_warnings": True, "max_filesize": LIMIT, "socket_timeout": 30}
    with yt_dlp.YoutubeDL(base | opts) as ydl:
        ydl.extract_info(target, download=True)
    files = [p for p in Path(outdir).iterdir() if p.is_file() and not p.name.endswith((".part", ".ytdl"))]
    if not files:
        raise ToolError(f"Файл больше {MAX_MB} МБ или недоступен")
    path = max(files, key=lambda p: p.stat().st_size)
    if path.stat().st_size > LIMIT:
        raise ToolError(f"Файл больше {MAX_MB} МБ")
    return path


async def ytdl(target: str, outdir: str, opts: dict) -> Path:
    try:
        return await asyncio.to_thread(_ytdl, target, outdir, opts)
    except yt_dlp.utils.DownloadError as e:
        raise ToolError(f"Не удалось скачать: {str(e)[:300]}") from e


async def t_video(msg: Message, url: str) -> None:
    await ensure_public(url)
    with tempfile.TemporaryDirectory() as d:
        path = await ytdl(url, d, {
            "format": "bv*[height<=720][ext=mp4]+ba[ext=m4a]/b[height<=720][ext=mp4]/b[height<=720]/b",
            "merge_output_format": "mp4",
        })
        if path.suffix == ".mp4":
            await msg.answer_video(FSInputFile(path), caption=path.stem[:1000], supports_streaming=True)
        else:
            await msg.answer_document(FSInputFile(path), caption=path.stem[:1000])


def v_music(text: str) -> str:
    t = text.strip()
    if t.startswith(("http://", "https://")):
        return parse_url(t)
    if not 2 <= len(t) <= 200:
        raise ValueError("Название трека: от 2 до 200 символов")
    return f"ytsearch1:{t}"


async def t_music(msg: Message, target: str) -> None:
    if not target.startswith("ytsearch1:"):
        await ensure_public(target)
    with tempfile.TemporaryDirectory() as d:
        path = await ytdl(target, d, {
            "format": "bestaudio/best",
            "postprocessors": [{"key": "FFmpegExtractAudio", "preferredcodec": "mp3", "preferredquality": "192"}],
        })
        await msg.answer_audio(FSInputFile(path), title=path.stem[:64])


async def t_file(msg: Message, url: str) -> None:
    too_big = ToolError(f"Файл больше {MAX_MB} МБ")
    with tempfile.TemporaryDirectory() as d:
        path = Path(d) / "download"
        # Редиректы обрабатываются вручную, чтобы проверить каждый адрес.
        async with httpx.AsyncClient(timeout=30, follow_redirects=False, headers=UA) as c:
            for _ in range(5):
                await ensure_public(url)
                async with c.stream("GET", url) as r:
                    if r.is_redirect:
                        url = str(r.url.join(r.headers["location"]))
                        continue
                    if r.status_code != 200:
                        raise ToolError(f"Сервер ответил {r.status_code}")
                    if int(r.headers.get("content-length") or 0) > LIMIT:
                        raise too_big
                    size = 0
                    with open(path, "wb") as f:
                        async for chunk in r.aiter_bytes(65536):
                            size += len(chunk)
                            if size > LIMIT:
                                raise too_big
                            f.write(chunk)
                    break
            else:
                raise ToolError("Слишком много перенаправлений")
        name = re.sub(r"[^\w.\-]+", "_", unquote(Path(urlparse(url).path).name))[:100] or "file"
        await msg.answer_document(FSInputFile(path, filename=name))


async def t_screenshot(msg: Message, url: str) -> None:
    await ensure_public(url)

    async def guard(route):
        if urlparse(route.request.url).scheme in ("http", "https"):
            try:
                await ensure_public(route.request.url)
            except ToolError:
                return await route.abort()
        await route.continue_()

    async with async_playwright() as p:
        browser = await p.chromium.launch()
        try:
            page = await browser.new_page(viewport={"width": 1280, "height": 800})
            await page.route("**/*", guard)
            await page.goto(url, wait_until="load", timeout=30_000)
            png = await page.screenshot()
        except PlaywrightError as e:
            raise ToolError(f"Не удалось открыть страницу: {str(e)[:200]}") from e
        finally:
            await browser.close()
    await msg.answer_photo(BufferedInputFile(png, "screenshot.png"))


async def t_tts(msg: Message, text: str) -> None:
    lang = "ru" if CYR.search(text) else "en"

    def make() -> bytes:
        buf = io.BytesIO()
        gTTS(text, lang=lang).write_to_fp(buf)
        return buf.getvalue()

    await msg.answer_audio(BufferedInputFile(await asyncio.to_thread(make), "speech.mp3"), title="Озвучка")


async def t_translate(msg: Message, text: str) -> None:
    target = "en" if CYR.search(text) else "ru"
    res = await asyncio.to_thread(GoogleTranslator(source="auto", target=target).translate, text)
    if not res:
        raise ToolError("Переводчик вернул пустой ответ")
    await msg.answer(res[:4000])


async def t_weather(msg: Message, city: str) -> None:
    fmt = "%l: %c %t, ощущается как %f\nВетер: %w, влажность: %h, давление: %P"
    async with httpx.AsyncClient(timeout=15, headers=UA) as c:
        r = await c.get(f"https://wttr.in/{quote(city, safe='')}?m&lang=ru&format={quote(fmt, safe='')}")
    if r.status_code != 200 or "Unknown location" in r.text:
        raise ToolError("Город не найден")
    await msg.answer(r.text.strip()[:1000])


CUR_RE = re.compile(r"^(?:(\d+(?:[.,]\d+)?)\s*)?([A-Za-z]{3})?$")


def v_currency(text: str) -> tuple[float, str]:
    t = text.strip()
    m = CUR_RE.match("" if t == "-" else t)
    if not m:
        raise ValueError("Формат: «USD», «100 EUR» или «-» для основных валют")
    amount = float((m.group(1) or "1").replace(",", "."))
    if not 0 < amount <= 1e12:
        raise ValueError("Сумма должна быть больше нуля")
    return amount, (m.group(2) or "").upper()


def money(x: float) -> str:
    return f"{x:,.2f}".replace(",", " ")


async def t_currency(msg: Message, arg: tuple[float, str]) -> None:
    amount, code = arg
    async with httpx.AsyncClient(timeout=15, headers=UA) as c:
        r = await c.get("https://www.cbr-xml-daily.ru/daily_json.js")
    if r.status_code != 200:
        raise ToolError("Сервис курсов недоступен")
    data = r.json()
    lines = [f"Курс ЦБ РФ на {data['Date'][:10]}"]
    for cur in [code] if code else ["USD", "EUR", "CNY"]:
        v = data["Valute"].get(cur)
        if not v:
            raise ToolError(f"Валюта {cur} не найдена")
        lines.append(f"{money(amount)} {cur} = {money(amount * v['Value'] / v['Nominal'])} ₽ ({v['Name']})")
    await msg.answer("\n".join(lines))


async def t_wiki(msg: Message, q: str) -> None:
    async with httpx.AsyncClient(timeout=15, headers=UA) as c:
        r = await c.get("https://ru.wikipedia.org/w/api.php", params={
            "action": "opensearch", "search": q, "limit": 1, "namespace": 0, "format": "json"})
        titles = r.json()[1] if r.status_code == 200 else []
        if not titles:
            raise ToolError("Статья не найдена")
        r = await c.get("https://ru.wikipedia.org/api/rest_v1/page/summary/"
                        + quote(titles[0].replace(" ", "_"), safe=""))
    if r.status_code != 200:
        raise ToolError("Не удалось получить статью")
    d = r.json()
    url = d.get("content_urls", {}).get("desktop", {}).get("page", "")
    await msg.answer(f"{d.get('title', titles[0])}\n\n{d.get('extract', '')[:3500]}\n\n{url}")


def v_host(text: str) -> str:
    t = text.strip().lower()
    if t.startswith(("http://", "https://")):
        t = urlparse(t).hostname or ""
    with suppress(ValueError):
        ipaddress.ip_address(t)
        return t
    if not re.fullmatch(r"(?=.{1,253}$)([a-z0-9-]{1,63}\.)+[a-z]{2,63}", t):
        raise ValueError("Пришлите IP-адрес или домен")
    return t


async def t_ipinfo(msg: Message, host: str) -> None:
    try:
        infos = await asyncio.get_running_loop().getaddrinfo(host, None)
    except socket.gaierror:
        raise ToolError("Домен не найден")
    ip = infos[0][4][0].split("%")[0]
    if not ipaddress.ip_address(ip).is_global:
        raise ToolError("Это не публичный адрес")
    async with httpx.AsyncClient(timeout=15, headers=UA) as c:
        d = (await c.get(f"https://ipwho.is/{ip}")).json()
    if not d.get("success"):
        raise ToolError(d.get("message", "нет данных"))
    conn = d.get("connection") or {}
    lines = [f"Домен: {host}"] if host != ip else []
    lines += [
        f"IP: {ip}",
        f"Страна: {d.get('country', '?')} {(d.get('flag') or {}).get('emoji', '')}",
        f"Регион: {d.get('region', '?')}, город: {d.get('city', '?')}",
        f"Провайдер: {conn.get('isp', '?')}",
        f"Организация: {conn.get('org', '?')}, ASN: {conn.get('asn', '?')}",
        f"Часовой пояс: {(d.get('timezone') or {}).get('id', '?')}",
    ]
    await msg.answer("\n".join(lines))


def _open_image(data: bytes) -> Image.Image:
    try:
        return ImageOps.exif_transpose(Image.open(io.BytesIO(data)))
    except Exception as e:
        raise ToolError("Не удалось открыть изображение") from e


async def t_pdf(msg: Message, file_id: str) -> None:
    data = await load_image(msg, file_id)

    def convert() -> bytes:
        out = io.BytesIO()
        _open_image(data).convert("RGB").save(out, "PDF")
        return out.getvalue()

    await msg.answer_document(BufferedInputFile(await asyncio.to_thread(convert), "image.pdf"))


async def t_sticker(msg: Message, file_id: str) -> None:
    data = await load_image(msg, file_id)

    def convert() -> bytes:
        img = _open_image(data).convert("RGBA")
        k = 512 / max(img.size)  # у стикера одна сторона ровно 512 px
        img = img.resize((max(1, round(img.width * k)), max(1, round(img.height * k))), Image.LANCZOS)
        out = io.BytesIO()
        img.save(out, "WEBP")
        return out.getvalue()

    await msg.answer_sticker(BufferedInputFile(await asyncio.to_thread(convert), "sticker.webp"))


async def t_qr(msg: Message, text: str) -> None:
    buf = io.BytesIO()
    qrcode.make(text).save(buf)
    await msg.answer_photo(BufferedInputFile(buf.getvalue(), "qr.png"))


async def t_shorten(msg: Message, url: str) -> None:
    async with httpx.AsyncClient(timeout=15, headers=UA) as c:
        r = await c.get("https://is.gd/create.php", params={"format": "simple", "url": url})
    short = r.text.strip()
    if r.status_code != 200 or not short.startswith("https://"):
        raise ToolError(f"Сервис сокращения отказал: {short[:200]}")
    await msg.answer(short)


PW_SYMBOLS = "!@#$%^*()-_=+"
PW_ALPHABET = string.ascii_letters + string.digits + PW_SYMBOLS


def v_password(text: str) -> int:
    t = text.strip()
    if t in ("-", ""):
        return 16
    if not t.isdigit() or not 8 <= int(t) <= 64:
        raise ValueError("Введите число от 8 до 64 или «-» для 16 символов")
    return int(t)


async def t_password(msg: Message, n: int) -> None:
    while True:
        pw = "".join(secrets.choice(PW_ALPHABET) for _ in range(n))
        if (any(c.islower() for c in pw) and any(c.isupper() for c in pw)
                and any(c.isdigit() for c in pw) and any(c in PW_SYMBOLS for c in pw)):
            break
    # В алфавите нет <, >, &, поэтому HTML безопасен.
    await msg.answer(f"<code>{pw}</code>", parse_mode="HTML")


TOOLS: dict[str, Tool] = {
    "video": Tool("🎬 Скачать видео", 5, "Пришлите ссылку на видео (YouTube, TikTok, VK и др.)",
                  text_input(parse_url), t_video, heavy=True),
    "music": Tool("🎵 Скачать музыку", 4, "Пришлите ссылку на трек или его название",
                  text_input(v_music), t_music, heavy=True),
    "file": Tool("📦 Скачать файл", 3, "Пришлите прямую ссылку на файл",
                 text_input(parse_url), t_file, heavy=True),
    "screenshot": Tool("🖥 Скриншот сайта", 3, "Пришлите адрес сайта",
                       text_input(parse_url), t_screenshot, heavy=True),
    "tts": Tool("🗣 Озвучить текст", 2, "Пришлите текст (до 500 символов)",
                text_input(length(1, 500)), t_tts),
    "pdf": Tool("📄 Фото в PDF", 2, "Пришлите фото", photo_input, t_pdf),
    "sticker": Tool("🖼 Фото в стикер", 2, "Пришлите фото", photo_input, t_sticker),
    "translate": Tool("🌐 Перевод", 1, "Пришлите текст: русский переведу на английский, остальное на русский",
                      text_input(length(1, 3000)), t_translate),
    "weather": Tool("🌤 Погода", 1, "Пришлите название города", text_input(length(2, 100)), t_weather),
    "currency": Tool("💱 Курс валют", 1, "Пришлите код валюты (USD), сумму с кодом (100 EUR) или «-»",
                     text_input(v_currency), t_currency),
    "wiki": Tool("📚 Википедия", 1, "Что найти?", text_input(length(2, 200)), t_wiki),
    "ipinfo": Tool("🔎 IP / домен", 1, "Пришлите IP-адрес или домен", text_input(v_host), t_ipinfo),
    "qr": Tool("🔳 QR-код", 1, "Пришлите текст или ссылку", text_input(length(1, 1000)), t_qr),
    "shorten": Tool("🔗 Сократить ссылку", 1, "Пришлите ссылку", text_input(parse_url), t_shorten),
    "password": Tool("🔐 Пароль", 1, "Длина пароля (8–64) или «-» для 16 символов",
                     text_input(v_password), t_password),
}


async def init_db() -> None:
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
    async with Session() as s:
        for code, tool in TOOLS.items():
            await s.execute(insert_ignore(Service, code=code, price=tool.price, active=True))
        for key, (default, *_) in SETTINGS.items():
            await s.execute(insert_ignore(Setting, key=key, value=default))
        await s.commit()


# ───────────────────────── Клавиатуры, middleware ─────────────────────────
BTN_TASKS, BTN_SHOP, BTN_BALANCE, BTN_REF, BTN_ADMIN = "📋 Задания", "🛒 Магазин", "💰 Баланс", "👥 Рефералы", "🛠 Админка"


def main_kb(uid: int) -> ReplyKeyboardMarkup:
    rows = [[KeyboardButton(text=BTN_TASKS), KeyboardButton(text=BTN_SHOP)],
            [KeyboardButton(text=BTN_BALANCE), KeyboardButton(text=BTN_REF)]]
    if uid in ADMIN_IDS:
        rows.append([KeyboardButton(text=BTN_ADMIN)])
    return ReplyKeyboardMarkup(keyboard=rows, resize_keyboard=True)


class BanMiddleware(BaseMiddleware):
    async def __call__(self, handler, event, data):
        u = data.get("event_from_user")
        if u and u.id not in ADMIN_IDS:
            async with Session() as s:
                user = await s.get(User, u.id)
            if user and user.banned:
                if isinstance(event, CallbackQuery):
                    with suppress(TelegramAPIError):
                        await event.answer("Вы заблокированы", show_alert=True)
                return None
        return await handler(event, data)


# ───────────────────────── Пользовательская часть ─────────────────────────
main_router = Router()
SUBSCRIBED = {"member", "administrator", "creator"}


async def pending_tasks(uid: int) -> list[Task]:
    done = select(Completion.task_id).where(Completion.user_id == uid)
    async with Session() as s:
        return list((await s.scalars(
            select(Task).where(Task.active.is_(True), Task.id.not_in(done)).order_by(Task.id))).all())


def tasks_text(tasks: list[Task]) -> str:
    return "Подпишитесь на спонсоров и нажмите «Проверить»:\n" + "\n".join(
        f"• {t.title}: +{t.reward} флоу" for t in tasks)


def tasks_kb(tasks: list[Task]):
    b = InlineKeyboardBuilder()
    for t in tasks:
        b.button(text=t.title, url=t.url)
    b.button(text="✅ Проверить подписку", callback_data="check")
    b.adjust(1)
    return b.as_markup()


async def send_tasks(msg: Message, uid: int) -> None:
    tasks = await pending_tasks(uid)
    if not tasks:
        await msg.answer("Новых заданий пока нет. Загляните позже.")
        return
    await msg.answer(tasks_text(tasks), reply_markup=tasks_kb(tasks))


async def is_member(bot: Bot, chat_id: int, uid: int) -> bool:
    try:
        m = await bot.get_chat_member(chat_id, uid)
    except TelegramAPIError:
        log.warning("getChatMember failed for %s: бот админ в канале?", chat_id)
        return False
    return m.status in SUBSCRIBED or (m.status == "restricted" and getattr(m, "is_member", False))


async def maybe_reward_referrer(s: AsyncSession, uid: int) -> tuple[int, int] | None:
    user = await s.get(User, uid)
    if not user or not user.referrer_id or user.ref_rewarded:
        return None
    n = await s.scalar(select(func.count()).select_from(Completion).where(Completion.user_id == uid))
    if n < await get_setting(s, "ref_required"):
        return None
    res = await s.execute(update(User).where(User.id == uid, User.ref_rewarded.is_(False))
                          .values(ref_rewarded=True))
    if res.rowcount != 1:
        return None
    reward = await get_setting(s, "ref_reward")
    await credit(s, user.referrer_id, reward, "referral", f"реферал {uid}")
    return user.referrer_id, reward


@main_router.message(CommandStart())
async def start(msg: Message, command: CommandObject, state: FSMContext):
    await state.clear()
    uid = msg.from_user.id
    ref = None
    if command.args and command.args.startswith("ref_") and command.args[4:].isdigit():
        ref = int(command.args[4:])
    async with Session() as s:
        user = await s.get(User, uid)
        if user is None:
            if ref == uid or (ref and await s.get(User, ref) is None):
                ref = None
            s.add(User(id=uid, username=msg.from_user.username, referrer_id=ref))
        else:
            user.username = msg.from_user.username
        await s.commit()
    await msg.answer("Это SponsorFlow. Подписывайтесь на спонсоров, получайте флоу "
                     "и тратьте их на услуги в магазине.", reply_markup=main_kb(uid))
    await send_tasks(msg, uid)


@main_router.message(Command("cancel"))
async def cancel(msg: Message, state: FSMContext):
    await state.clear()
    await msg.answer("Отменено.", reply_markup=main_kb(msg.from_user.id))


@main_router.message(F.text == BTN_TASKS)
async def tasks_menu(msg: Message, state: FSMContext):
    await state.clear()
    await send_tasks(msg, msg.from_user.id)


@main_router.callback_query(F.data == "check")
async def check(cb: CallbackQuery, bot: Bot):
    uid = cb.from_user.id
    tasks = await pending_tasks(uid)
    done: set[int] = set()
    earned = 0
    async with Session() as s:
        if await s.get(User, uid) is None:
            await cb.answer("Сначала нажмите /start", show_alert=True)
            return
        for t in tasks:
            if not await is_member(bot, t.chat_id, uid):
                continue
            res = await s.execute(insert_ignore(Completion, user_id=uid, task_id=t.id))
            if res.rowcount == 1:  # 0 означает, что уже начисляли
                await credit(s, uid, t.reward, "sponsor", t.title)
                earned += t.reward
            done.add(t.id)
        ref = await maybe_reward_referrer(s, uid)
        await s.commit()

    left = [t for t in tasks if t.id not in done]
    if earned:
        await cb.answer(f"Начислено +{earned} флоу", show_alert=True)
    elif left:
        await cb.answer("Подписка не найдена. Подпишитесь и проверьте снова.", show_alert=True)
    else:
        await cb.answer()
    with suppress(TelegramBadRequest):
        if left:
            await cb.message.edit_text(tasks_text(left), reply_markup=tasks_kb(left))
        else:
            await cb.message.edit_text("Все задания выполнены. Новые появятся позже.")
    if ref:
        with suppress(TelegramAPIError):
            await bot.send_message(ref[0], f"Ваш реферал выполнил условие: +{ref[1]} флоу")


@main_router.message(F.text == BTN_BALANCE)
@main_router.message(Command("balance"))
async def balance(msg: Message, state: FSMContext):
    await state.clear()
    uid = msg.from_user.id
    kinds = {"sponsor": "спонсор", "referral": "реферал", "purchase": "покупка",
             "refund": "возврат", "admin": "админ"}
    async with Session() as s:
        user = await s.get(User, uid)
        if not user:
            await msg.answer("Сначала нажмите /start")
            return
        txns = (await s.scalars(select(Txn).where(Txn.user_id == uid).order_by(Txn.id.desc()).limit(15))).all()
    lines = [f"Баланс: {user.balance} флоу", "", "Последние операции (UTC):"]
    lines += [f"{t.created_at:%d.%m %H:%M}  {t.amount:+d}  {kinds.get(t.kind, t.kind)}  {t.note}"
              for t in txns] or ["пока нет"]
    await msg.answer("\n".join(lines))


@main_router.message(F.text == BTN_REF)
async def referral(msg: Message, bot: Bot, state: FSMContext):
    await state.clear()
    uid = msg.from_user.id
    me = await bot.me()
    async with Session() as s:
        invited = await s.scalar(select(func.count()).select_from(User).where(User.referrer_id == uid))
        rewarded = await s.scalar(select(func.count()).select_from(User).where(
            User.referrer_id == uid, User.ref_rewarded.is_(True)))
        need, reward = await get_setting(s, "ref_required"), await get_setting(s, "ref_reward")
    await msg.answer(f"Ваша ссылка: https://t.me/{me.username}?start=ref_{uid}\n\n"
                     f"Вы получаете {reward} флоу, когда приглашённый подпишется на {need} спонсоров.\n"
                     f"Приглашено: {invited}, выполнили условие: {rewarded}")


class Shop(StatesGroup):
    waiting_input = State()


@main_router.message(F.text == BTN_SHOP)
async def shop(msg: Message, state: FSMContext):
    await state.clear()
    async with Session() as s:
        user = await s.get(User, msg.from_user.id)
        svcs = {r.code: r for r in (await s.scalars(select(Service).where(Service.active.is_(True)))).all()}
    b = InlineKeyboardBuilder()
    for code, tool in TOOLS.items():
        if code in svcs:
            b.button(text=f"{tool.title}: {svcs[code].price} флоу", callback_data=f"svc:{code}")
    b.adjust(1)
    await msg.answer(f"Ваш баланс: {user.balance if user else 0} флоу\nВыберите услугу:", reply_markup=b.as_markup())


@main_router.callback_query(F.data.startswith("svc:"))
async def choose_service(cb: CallbackQuery, state: FSMContext):
    code = cb.data.split(":", 1)[1]
    async with Session() as s:
        svc = await s.get(Service, code)
    if not svc or not svc.active or code not in TOOLS:
        await cb.answer("Услуга недоступна", show_alert=True)
        return
    await state.set_state(Shop.waiting_input)
    await state.update_data(code=code)
    await cb.message.answer(f"{TOOLS[code].title}: {svc.price} флоу\n{TOOLS[code].prompt}\n\n/cancel для отмены")
    await cb.answer()


# Отдельный роутер подключается последним: он принимает любое сообщение в состоянии ввода.
input_router = Router()


@input_router.message(Shop.waiting_input)
async def run_service(msg: Message, state: FSMContext):
    code = (await state.get_data()).get("code")
    tool = TOOLS.get(code)
    if not tool:
        await state.clear()
        return
    try:
        arg = tool.validate(msg)
    except ValueError as e:
        await msg.answer(f"{e}\n/cancel для отмены")
        return
    await state.clear()

    uid = msg.from_user.id
    async with Session() as s:
        svc = await s.get(Service, code)
        if not svc or not svc.active:
            await msg.answer("Услуга недоступна.")
            return
        price = svc.price
        if not await try_debit(s, uid, price, "purchase", tool.title):
            await msg.answer(f"Недостаточно флоу: нужно {price}. Выполняйте задания в «{BTN_TASKS}».")
            return
        await s.commit()

    status = await msg.answer("Выполняю…")
    try:
        if tool.heavy:
            async with HEAVY:
                await tool.run(msg, arg)
        else:
            await tool.run(msg, arg)
    except Exception as e:
        if not isinstance(e, ToolError):
            log.exception("tool %s failed", code)
        if price:
            async with Session() as s:
                await credit(s, uid, price, "refund", tool.title)
                await s.commit()
        reason = str(e) if isinstance(e, ToolError) else "внутренняя ошибка"
        await msg.answer(f"Не получилось: {reason}." + (f" {price} флоу возвращены." if price else ""))
    finally:
        with suppress(TelegramAPIError):
            await status.delete()


# ───────────────────────── Админ-панель ─────────────────────────
admin_router = Router()
admin_router.message.filter(F.from_user.id.in_(ADMIN_IDS))
admin_router.callback_query.filter(F.from_user.id.in_(ADMIN_IDS))


class Adm(StatesGroup):
    price = State()
    setting = State()
    task_chat = State()
    task_reward = State()
    task_edit = State()
    user_find = State()
    amount = State()


def parse_int(text: str | None, lo: int, hi: int) -> int | None:
    t = (text or "").strip()
    return int(t) if t.isdigit() and lo <= int(t) <= hi else None


async def show(event: Message | CallbackQuery, text: str, kb) -> None:
    if isinstance(event, CallbackQuery):
        with suppress(TelegramBadRequest):
            await event.message.edit_text(text, reply_markup=kb)
        await event.answer()
    else:
        await event.answer(text, reply_markup=kb)


def menu_view():
    b = InlineKeyboardBuilder()
    for text, cd in [("📊 Статистика", "a:stats"), ("🛒 Услуги и цены", "a:svcs"),
                     ("📋 Задания", "a:tasks"), ("👥 Рефералка", "a:ref"), ("👤 Пользователь", "a:user")]:
        b.button(text=text, callback_data=cd)
    b.adjust(2)
    return "🛠 Админ-панель", b.as_markup()


def back_kb(to: str = "a:menu"):
    b = InlineKeyboardBuilder()
    b.button(text="« Назад", callback_data=to)
    return b.as_markup()


@admin_router.message(Command("admin"))
@admin_router.message(F.text == BTN_ADMIN)
async def a_open(msg: Message, state: FSMContext):
    await state.clear()
    await show(msg, *menu_view())


@admin_router.callback_query(F.data == "a:menu")
async def a_menu(cb: CallbackQuery, state: FSMContext):
    await state.clear()
    await show(cb, *menu_view())


@admin_router.callback_query(F.data == "a:stats")
async def a_stats(cb: CallbackQuery):
    async with Session() as s:
        cnt = lambda m, *w: s.scalar(select(func.count()).select_from(m).where(*w))
        users = await cnt(User)
        new24 = await cnt(User, User.created_at >= utcnow() - timedelta(days=1))
        banned = await cnt(User, User.banned.is_(True))
        comps = await cnt(Completion)
        purchases = await cnt(Txn, Txn.kind == "purchase")
        refunds = await cnt(Txn, Txn.kind == "refund")
        circ = await s.scalar(select(func.coalesce(func.sum(User.balance), 0)))
        top = (await s.execute(select(Txn.note, func.count()).where(Txn.kind == "purchase")
                               .group_by(Txn.note).order_by(func.count().desc()).limit(5))).all()
    text = (f"Пользователей: {users} (за 24 ч: {new24}, в бане: {banned})\n"
            f"Выполнено заданий: {comps}\nФлоу на балансах: {circ}\n"
            f"Покупок: {purchases}, возвратов: {refunds}\n\nТоп услуг:\n"
            + ("\n".join(f"{n}: {c}" for n, c in top) or "пока нет"))
    await show(cb, text, back_kb())


# Услуги
async def svcs_view():
    async with Session() as s:
        rows = {r.code: r for r in (await s.scalars(select(Service))).all()}
    b = InlineKeyboardBuilder()
    for code, tool in TOOLS.items():
        if code in rows:
            b.button(text=f"{'🟢' if rows[code].active else '⚪'} {tool.title}: {rows[code].price}",
                     callback_data=f"a:svc:{code}")
    b.button(text="« Назад", callback_data="a:menu")
    b.adjust(1)
    return "Услуги. Нажмите, чтобы изменить цену или выключить:", b.as_markup()


async def svc_view(code: str):
    async with Session() as s:
        svc = await s.get(Service, code)
    b = InlineKeyboardBuilder()
    b.button(text="✏️ Изменить цену", callback_data=f"a:price:{code}")
    b.button(text="⚪ Выключить" if svc.active else "🟢 Включить", callback_data=f"a:tog:{code}")
    b.button(text="« К услугам", callback_data="a:svcs")
    b.adjust(1)
    return (f"{TOOLS[code].title}\nЦена: {svc.price} флоу\n"
            f"Статус: {'включена' if svc.active else 'выключена'}"), b.as_markup()


@admin_router.callback_query(F.data == "a:svcs")
async def a_svcs(cb: CallbackQuery, state: FSMContext):
    await state.clear()
    await show(cb, *await svcs_view())


@admin_router.callback_query(F.data.startswith("a:svc:"))
async def a_svc(cb: CallbackQuery):
    code = cb.data.split(":")[2]
    if code in TOOLS:
        await show(cb, *await svc_view(code))


@admin_router.callback_query(F.data.startswith("a:tog:"))
async def a_toggle(cb: CallbackQuery):
    code = cb.data.split(":")[2]
    if code not in TOOLS:
        return
    async with Session() as s:
        await s.execute(update(Service).where(Service.code == code).values(active=~Service.active))
        await s.commit()
    await show(cb, *await svc_view(code))


@admin_router.callback_query(F.data.startswith("a:price:"))
async def a_price(cb: CallbackQuery, state: FSMContext):
    code = cb.data.split(":")[2]
    if code not in TOOLS:
        return
    await state.set_state(Adm.price)
    await state.update_data(code=code)
    await cb.message.answer(f"Новая цена для «{TOOLS[code].title}» (0 = бесплатно). /cancel для отмены")
    await cb.answer()


@admin_router.message(Adm.price)
async def a_price_set(msg: Message, state: FSMContext):
    v = parse_int(msg.text, 0, 1_000_000)
    if v is None:
        await msg.answer("Введите целое число от 0 до 1000000 или /cancel")
        return
    code = (await state.get_data())["code"]
    await state.clear()
    async with Session() as s:
        await s.execute(update(Service).where(Service.code == code).values(price=v))
        await s.commit()
    await show(msg, *await svc_view(code))


# Задания
async def tasks_view():
    async with Session() as s:
        rows = (await s.scalars(select(Task).order_by(Task.id))).all()
    b = InlineKeyboardBuilder()
    for t in rows:
        b.button(text=f"{'🟢' if t.active else '⚪'} {t.title}: +{t.reward}", callback_data=f"a:task:{t.id}")
    b.button(text="➕ Добавить канал", callback_data="a:addtask")
    b.button(text="« Назад", callback_data="a:menu")
    b.adjust(1)
    return "Задания (каналы спонсоров):", b.as_markup()


async def task_view(tid: int):
    async with Session() as s:
        t = await s.get(Task, tid)
        if not t:
            return "Задание не найдено", back_kb("a:tasks")
        n = await s.scalar(select(func.count()).select_from(Completion).where(Completion.task_id == tid))
    b = InlineKeyboardBuilder()
    b.button(text="✏️ Изменить награду", callback_data=f"a:trew:{tid}")
    b.button(text="⚪ Выключить" if t.active else "🟢 Включить", callback_data=f"a:ttog:{tid}")
    b.button(text="« К заданиям", callback_data="a:tasks")
    b.adjust(1)
    return (f"#{t.id} {t.title}\nКанал: {t.chat_id}\nСсылка: {t.url}\nНаграда: {t.reward} флоу\n"
            f"Выполнили: {n}\nСтатус: {'активно' if t.active else 'выключено'}"), b.as_markup()


@admin_router.callback_query(F.data == "a:tasks")
async def a_tasks(cb: CallbackQuery, state: FSMContext):
    await state.clear()
    await show(cb, *await tasks_view())


@admin_router.callback_query(F.data.startswith("a:task:"))
async def a_task(cb: CallbackQuery):
    await show(cb, *await task_view(int(cb.data.split(":")[2])))


@admin_router.callback_query(F.data.startswith("a:ttog:"))
async def a_task_toggle(cb: CallbackQuery):
    tid = int(cb.data.split(":")[2])
    async with Session() as s:
        await s.execute(update(Task).where(Task.id == tid).values(active=~Task.active))
        await s.commit()
    await show(cb, *await task_view(tid))


@admin_router.callback_query(F.data.startswith("a:trew:"))
async def a_task_reward(cb: CallbackQuery, state: FSMContext):
    await state.set_state(Adm.task_edit)
    await state.update_data(tid=int(cb.data.split(":")[2]))
    await cb.message.answer("Новая награда в флоу. /cancel для отмены")
    await cb.answer()


@admin_router.message(Adm.task_edit)
async def a_task_reward_set(msg: Message, state: FSMContext):
    v = parse_int(msg.text, 0, 1_000_000)
    if v is None:
        await msg.answer("Введите целое число от 0 до 1000000 или /cancel")
        return
    tid = (await state.get_data())["tid"]
    await state.clear()
    async with Session() as s:
        await s.execute(update(Task).where(Task.id == tid).values(reward=v))
        await s.commit()
    await show(msg, *await task_view(tid))


@admin_router.callback_query(F.data == "a:addtask")
async def a_addtask(cb: CallbackQuery, state: FSMContext):
    await state.set_state(Adm.task_chat)
    await cb.message.answer("Сначала сделайте бота админом канала.\n"
                            "Потом пришлите @username канала, его ID или перешлите любой пост из канала.\n"
                            "/cancel для отмены")
    await cb.answer()


@admin_router.message(Adm.task_chat)
async def a_addtask_chat(msg: Message, state: FSMContext, bot: Bot):
    ref: int | str | None = None
    origin = msg.forward_origin
    if origin is not None and getattr(origin, "chat", None):
        ref = origin.chat.id
    elif msg.text:
        t = msg.text.strip().removeprefix("https://").removeprefix("t.me/")
        if t.lstrip("-").isdigit():
            ref = int(t)
        elif t:
            ref = "@" + t.lstrip("@").split("/")[0]
    if ref is None:
        await msg.answer("Не понял. Пришлите @username, ID или пересланный пост. /cancel для отмены")
        return
    try:
        chat = await bot.get_chat(ref)
        me = await bot.get_chat_member(chat.id, bot.id)
    except TelegramAPIError as e:
        await msg.answer(f"Не удалось получить канал: {e.message}")
        return
    if me.status != "administrator":
        await msg.answer("Бот не админ в этом канале. Без этого проверка подписки не работает.")
        return
    if chat.username:
        url = f"https://t.me/{chat.username}"
    else:
        try:
            url = (await bot.create_chat_invite_link(chat.id, name="SponsorFlow")).invite_link
        except TelegramAPIError:
            await msg.answer("Канал приватный. Дайте боту право приглашать пользователей и повторите.")
            return
    await state.update_data(chat_id=chat.id, title=(chat.title or str(chat.id))[:128], url=url)
    await state.set_state(Adm.task_reward)
    await msg.answer(f"Канал: {chat.title}\nСколько флоу давать за подписку?")


@admin_router.message(Adm.task_reward)
async def a_addtask_reward(msg: Message, state: FSMContext):
    v = parse_int(msg.text, 0, 1_000_000)
    if v is None:
        await msg.answer("Введите целое число от 0 до 1000000 или /cancel")
        return
    d = await state.get_data()
    await state.clear()
    async with Session() as s:
        task = Task(chat_id=d["chat_id"], title=d["title"], url=d["url"], reward=v)
        s.add(task)
        await s.commit()
    await show(msg, *await task_view(task.id))


# Рефералка
async def ref_view():
    async with Session() as s:
        vals = {k: await get_setting(s, k) for k in SETTINGS}
    b = InlineKeyboardBuilder()
    for key, (_, title, _) in SETTINGS.items():
        b.button(text=f"✏️ {title}: {vals[key]}", callback_data=f"a:set:{key}")
    b.button(text="« Назад", callback_data="a:menu")
    b.adjust(1)
    return "Настройки реферальной программы:", b.as_markup()


@admin_router.callback_query(F.data == "a:ref")
async def a_ref(cb: CallbackQuery, state: FSMContext):
    await state.clear()
    await show(cb, *await ref_view())


@admin_router.callback_query(F.data.startswith("a:set:"))
async def a_set(cb: CallbackQuery, state: FSMContext):
    key = cb.data.split(":")[2]
    if key not in SETTINGS:
        return
    await state.set_state(Adm.setting)
    await state.update_data(key=key)
    await cb.message.answer(f"{SETTINGS[key][1]}: новое значение? /cancel для отмены")
    await cb.answer()


@admin_router.message(Adm.setting)
async def a_set_value(msg: Message, state: FSMContext):
    key = (await state.get_data())["key"]
    lo = SETTINGS[key][2]
    v = parse_int(msg.text, lo, 1_000_000)
    if v is None:
        await msg.answer(f"Введите целое число от {lo} до 1000000 или /cancel")
        return
    await state.clear()
    async with Session() as s:
        await s.merge(Setting(key=key, value=v))
        await s.commit()
    await show(msg, *await ref_view())


# Пользователи
async def user_view(uid: int):
    async with Session() as s:
        u = await s.get(User, uid)
        if not u:
            return None
        done = await s.scalar(select(func.count()).select_from(Completion).where(Completion.user_id == uid))
        invited = await s.scalar(select(func.count()).select_from(User).where(User.referrer_id == uid))
    b = InlineKeyboardBuilder()
    b.button(text="✅ Разбанить" if u.banned else "🚫 Забанить", callback_data=f"a:ban:{uid}")
    b.button(text="➕ Начислить", callback_data=f"a:give:{uid}")
    b.button(text="➖ Списать", callback_data=f"a:take:{uid}")
    b.button(text="« Назад", callback_data="a:menu")
    b.adjust(1, 2, 1)
    text = (f"ID: {u.id}\nUsername: {'@' + u.username if u.username else 'нет'}\n"
            f"Баланс: {u.balance} флоу\nЗаданий выполнено: {done}\nПриглашено: {invited}\n"
            f"Пригласил: {u.referrer_id or 'никто'}\nРегистрация: {u.created_at:%d.%m.%Y}\n"
            f"Статус: {'🚫 забанен' if u.banned else 'активен'}")
    return text, b.as_markup()


@admin_router.callback_query(F.data == "a:user")
async def a_user(cb: CallbackQuery, state: FSMContext):
    await state.set_state(Adm.user_find)
    await cb.message.answer("Пришлите ID или @username пользователя. /cancel для отмены")
    await cb.answer()


@admin_router.message(Adm.user_find)
async def a_user_find(msg: Message, state: FSMContext):
    t = (msg.text or "").strip()
    uid = int(t) if t.isdigit() else None
    if uid is None and t:
        async with Session() as s:
            uid = await s.scalar(select(User.id).where(User.username == t.lstrip("@")))
    view = await user_view(uid) if uid else None
    if not view:
        await msg.answer("Пользователь не найден. Попробуйте ещё раз или /cancel")
        return
    await state.clear()
    await show(msg, *view)


@admin_router.callback_query(F.data.startswith("a:ban:"))
async def a_ban(cb: CallbackQuery):
    uid = int(cb.data.split(":")[2])
    async with Session() as s:
        await s.execute(update(User).where(User.id == uid).values(banned=~User.banned))
        await s.commit()
    view = await user_view(uid)
    if view:
        await show(cb, *view)


@admin_router.callback_query(F.data.startswith(("a:give:", "a:take:")))
async def a_amount(cb: CallbackQuery, state: FSMContext):
    _, action, uid = cb.data.split(":")
    await state.set_state(Adm.amount)
    await state.update_data(uid=int(uid), give=action == "give")
    await cb.message.answer(f"Сколько флоу {'начислить' if action == 'give' else 'списать'}? /cancel для отмены")
    await cb.answer()


@admin_router.message(Adm.amount)
async def a_amount_set(msg: Message, state: FSMContext, bot: Bot):
    v = parse_int(msg.text, 1, 1_000_000_000)
    if v is None:
        await msg.answer("Введите целое число больше нуля или /cancel")
        return
    d = await state.get_data()
    await state.clear()
    async with Session() as s:
        if d["give"]:
            await credit(s, d["uid"], v, "admin", "начисление администратором")
        elif not await try_debit(s, d["uid"], v, "admin", "списание администратором"):
            await msg.answer("У пользователя недостаточно флоу")
            return
        await s.commit()
    if d["give"]:
        with suppress(TelegramAPIError):
            await bot.send_message(d["uid"], f"Вам начислено +{v} флоу")
    view = await user_view(d["uid"])
    if view:
        await show(msg, *view)


# ───────────────────────── Запуск ─────────────────────────
async def main() -> None:
    await init_db()
    bot = Bot(BOT_TOKEN)
    dp = Dispatcher()
    dp.message.middleware(BanMiddleware())
    dp.callback_query.middleware(BanMiddleware())
    # Порядок важен: кнопки меню и /cancel сбрасывают ввод, поэтому main_router первым.
    dp.include_routers(main_router, admin_router, input_router)
    await dp.start_polling(bot)


if __name__ == "__main__":
    asyncio.run(main())
