# main.py
import os
import html
import hashlib
import io
import asyncpg
import urllib.request
from urllib.parse import urljoin
import asyncio
import uvloop
import logging
import uuid
import random
import aiohttp
import re
import base64
import json
import codecs
import email
import time
from email import policy
from datetime import datetime
from bs4 import BeautifulSoup
from playwright.async_api import async_playwright
from aiogram.filters import Command, StateFilter
from aiogram import Bot, Dispatcher, F, Router
from aiogram.types import Message, FSInputFile, InlineKeyboardMarkup, InlineKeyboardButton, CallbackQuery, InputMediaPhoto, BufferedInputFile
from aiogram.fsm.context import FSMContext
from aiogram.fsm.state import State, StatesGroup
from aiogram.exceptions import TelegramBadRequest
from core import Database, get_engine_pool
from harvesters import vk_worker, ok_worker, vk_active_event, ok_active_event, GLOBAL_STATS, DOWNLOAD_SEM, FACE_SEM, _ok_call, _vk_call, vk_token_cycle, VK_TOKENS_LIST
from dotenv import load_dotenv
from telethon import TelegramClient
from telethon.sessions import StringSession
from telethon.errors import SessionPasswordNeededError
import psutil  # ДЛЯ МОНИТОРИНГА
import gc      # ДЛЯ ОЧИСТКИ ПАМЯТИ
import web_server


# Устанавливаем uvloop как основной event loop
asyncio.set_event_loop_policy(uvloop.EventLoopPolicy())

# Глобальные скомпилированные регулярки
RE_FB_CDN = re.compile(r'(https?:[\\/]+scontent[^\s"\'<>\[\]\{\}\\]+)', re.I)
RE_IG_CDN = re.compile(r'(https?:[\\/]+[^"\'<>\[\]\{\}\\]*?cdninstagram[^\s"\'<>\[\]\{\}\\]+)', re.I)
RE_GENERAL = re.compile(r'(https?:[\\/]+[^\s"\'<>\[\]\{\}\\]+?\.(?:jpg|jpeg|png|webp)[^\s"\'<>\[\]\{\}\\]*)', re.I)

load_dotenv()
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(name)s - %(levelname)s - %(message)s')

KASM_CONTAINER_ID = "16dd5b4d11da"
KASM_CDP_PORT     = 9222   # CDP внутри Kasm-контейнера
KASM_SOCAT_PORT   = 9223   # socat наружу
SOURCE_CHROME_DIR = "/config/chrome_debug"
WORKER_DATA_DIR = "/config/.config/chrome-ig-worker"

# Кэш для размера директории кропов (TTL: 30 минут)
_CROPS_SIZE_CACHE = {
    "size": 0,
    "last_updated": 0.0,
    "is_updating": False
}


# Створюємо файл для запису ВСІХ помилок (рівень ERROR та CRITICAL)
error_handler = logging.FileHandler('errors_log.txt', encoding='utf-8')
error_handler.setLevel(logging.ERROR)
error_handler.setFormatter(logging.Formatter('%(asctime)s - %(name)s - %(levelname)s - %(message)s'))
logging.getLogger().addHandler(error_handler)

API_TOKEN = os.getenv("TELEGRAM_BOT_TOKEN")

ADMIN_IDS = [5103931254, 350342991]
ALLOWED_IDS = [626804759, 5103931254, 350342991, 1123146886]

RE_GENERAL_NEW = re.compile(r'(https?:[\\/]+[^\s"\'<>\[\]{}]+?\.(?:jpg|jpeg|png|webp|avif)[^\s"\'<>\[\]{}]*)', re.I)
B64_PATTERN_NEW = re.compile(r'data:image[\\/]+(?:jpeg|png|webp|jpg|avif)[^;]*;base64,([A-Za-z0-9+/=\\]+)', re.I)

try:
    TG_API_ID = int(os.getenv("TG_API_ID", "0"))
except ValueError:
    TG_API_ID = 0
TG_API_HASH = os.getenv("TG_API_HASH", "")

tg_client_lock = asyncio.Lock()
tg_auth_flows = {}

# --- ІВЕНТИ ДЛЯ КЕРУВАННЯ ВОРКЕРАМИ ---
fbig_noproxy_active_event = asyncio.Event()
local_folder_active_event = asyncio.Event()
web_fast_active_event = asyncio.Event()
web_deep_active_event = asyncio.Event()
tg_active_event = asyncio.Event()
tg_night_mode_event = asyncio.Event()

bot = Bot(token=API_TOKEN)
dp = Dispatcher()
router = Router()
router.message.filter(F.from_user.id.in_(ALLOWED_IDS))
router.callback_query.filter(F.from_user.id.in_(ALLOWED_IDS))
dp.include_router(router)

db = Database()
SEARCH_SEM = asyncio.Semaphore(1)

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
SEARCH_DIR = os.path.join(BASE_DIR, "search_requests")
REPORTS_DIR = os.path.join(BASE_DIR, "reports")
CROPS_DIR = os.path.join(BASE_DIR, "database_crops")
OFFLINE_HTML_DIR = os.path.join(BASE_DIR, "offline_html_queue")

HTTP_SESSION: aiohttp.ClientSession = None

os.makedirs(SEARCH_DIR, exist_ok=True)
os.makedirs(REPORTS_DIR, exist_ok=True)
os.makedirs(OFFLINE_HTML_DIR, exist_ok=True)
os.makedirs(CROPS_DIR, exist_ok=True)

ARCHIVE_SEM = asyncio.Semaphore(1)

class ManageStates(StatesGroup):
    waiting_for_vk_id = State()
    waiting_for_ok_id = State()
    waiting_for_web_url_fast = State()
    waiting_for_web_url_deep = State()
    waiting_for_singlefile_html = State()
    waiting_for_fbig_noproxy = State()
    waiting_for_fbig_noproxy_mode = State()
    waiting_for_fbig_noproxy_check = State()
    waiting_for_fbig_noproxy_top = State()
    waiting_for_fbig_noproxy_batch = State()
    waiting_for_fbig_batch_check = State()
    waiting_for_delete_link = State()
    tg_auth_phone = State()
    tg_auth_code = State()
    tg_auth_password = State()
    tg_add_monitor = State()
    tg_add_monitor_top = State()
    tg_remove_monitor = State()
    tg_one_time = State()
    web_task_test_url = State()
    web_task_text_ids = State()
    web_task_photo_ids = State()
    web_task_target_urls = State()
    web_add_ip = State()
    web_remove_ip = State()

class AnalyzeStates(StatesGroup):
    waiting_for_action = State()
    waiting_for_contact_photo = State()
    waiting_for_mutual_photo_1 = State()
    waiting_for_mutual_photo_2 = State()

class SearchFlow(StatesGroup):
    choosing_action = State()
    search_data = State()
    viewing_results = State()

def get_search_choice_kb():
    return InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(text="📱 Перегляд онлайн", callback_data="search_online")],
        [InlineKeyboardButton(text="📄 Сформувати звіт", callback_data="search_report")]
    ])

def get_pagination_kb(current_idx: int, total: int):
    buttons = []
    if current_idx > 0:
        buttons.append(InlineKeyboardButton(text="⬅️ Попередня", callback_data=f"page_{current_idx - 1}"))
    if current_idx < total - 1:
        buttons.append(InlineKeyboardButton(text="Наступна ➡️", callback_data=f"page_{current_idx + 1}"))
    
    return InlineKeyboardMarkup(inline_keyboard=[
        buttons,
        [InlineKeyboardButton(text="❌ Закрити", callback_data="close_search")]
    ])

def generate_result_caption(row: dict, idx: int, total: int) -> str:
    source = str(row.get('source', 'unknown')).upper()
    db_id = row.get('vk_id', 'N/A')
    page_url = row.get('page_url', '')
    photo_url = row.get('photo_url', '')
    info = row.get('universal_info') or "Дані відсутні"
    
    parsed_at_raw = row.get('parsed_at')
    if hasattr(parsed_at_raw, 'strftime'):
        parsed_at_str = parsed_at_raw.strftime('%Y-%m-%d %H:%M')
    else:
        parsed_at_str = str(parsed_at_raw)[:16] if parsed_at_raw else "Невідомо"

    text = f"👤 <b>Результат {idx + 1} з {total}</b>\n\n"
    text += f"<b>📌 Джерело:</b> {source}\n"
    text += f"<b>🆔 ID в системі:</b> <code>{db_id}</code>\n"
    text += f"<b>📝 Інфо:</b> <i>{html.escape(str(info))}</i>\n"
    text += f"<b>📅 Дата збору:</b> {parsed_at_str}\n\n"
    
    if page_url and page_url.startswith('http'):
        text += f"🔗 <a href='{page_url}'>Перейти на сторінку</a>\n"
    else:
        text += f"📁 <b>Шлях:</b> <code>{page_url}</code>\n"
        
    if photo_url and photo_url.startswith('http'):
        text += f"🖼 <a href='{photo_url}'>Оригінальне фото</a>\n"
        
    return text

def get_media_for_row(row: dict, caption: str):
    photo_url = row.get('photo_url')
    crop_path = row.get('crop_path')
    
    if crop_path and os.path.exists(crop_path):
        return InputMediaPhoto(media=FSInputFile(crop_path), caption=caption, parse_mode="HTML")
    
    if photo_url and photo_url.startswith('http') and 't.me/c/' not in photo_url:
        try:
            req = urllib.request.Request(photo_url, headers={'User-Agent': 'Mozilla/5.0'})
            with urllib.request.urlopen(req, timeout=5) as response:
                img_bytes = response.read()
                return InputMediaPhoto(
                    media=BufferedInputFile(img_bytes, filename="photo.jpg"), 
                    caption=caption, 
                    parse_mode="HTML"
                )
        except Exception:
            pass 
            
    return InputMediaPhoto(
        media=FSInputFile(os.path.join(BASE_DIR, "data", "images", "mask_white.jpg")), 
        caption=f"⚠️ (Оригінал видалено з бази та недоступний по URL)\n{caption}", 
        parse_mode="HTML"
    )


def get_crops_dir_size() -> int:
    """Синхронный вызов du -sb для реального подсчета размера папки на диске"""
    import subprocess
    try:
        result = subprocess.run(['du', '-sb', CROPS_DIR], capture_output=True, text=True, check=False)
        if result.stdout:
            return int(result.stdout.split()[0])
        return 0
    except Exception as e:
        logging.error(f"Помилка підрахунку розміру папки через du: {e}")
        return 0
    

async def get_crops_dir_size_cached(max_age_seconds: int = 1800) -> int:
    """Асинхронное получение размера папки кропов с 30-минутным TTL-кэшем"""
    global _CROPS_SIZE_CACHE
    now = time.monotonic()

    # Если кэш уже прогрет и прошло меньше 30 минут — отдаем мгновенно
    if _CROPS_SIZE_CACHE["last_updated"] > 0 and (now - _CROPS_SIZE_CACHE["last_updated"] < max_age_seconds):
        return _CROPS_SIZE_CACHE["size"]

    # Если пересчет уже запущен другим запросом — отдаем старое значение, не вешая поток
    if _CROPS_SIZE_CACHE["is_updating"]:
        return _CROPS_SIZE_CACHE["size"]

    _CROPS_SIZE_CACHE["is_updating"] = True
    try:
        size = await asyncio.to_thread(get_crops_dir_size)
        _CROPS_SIZE_CACHE["size"] = size
        _CROPS_SIZE_CACHE["last_updated"] = time.monotonic()
        return size
    except Exception as e:
        logging.error(f"Помилка оновлення кэшу розміру папки: {e}")
        return _CROPS_SIZE_CACHE["size"]
    finally:
        _CROPS_SIZE_CACHE["is_updating"] = False


def sanitize_cookies(cookies):
    valid_cookies = []
    for c in cookies:
        clean_cookie = {
            "name": str(c["name"]), "value": str(c["value"]),
            "domain": str(c["domain"]), "path": str(c.get("path", "/"))
        }
        if "secure" in c: clean_cookie["secure"] = bool(c["secure"])
        if "httpOnly" in c: clean_cookie["httpOnly"] = bool(c["httpOnly"])
        if "expirationDate" in c: clean_cookie["expires"] = float(c["expirationDate"])
        elif "expires" in c: clean_cookie["expires"] = float(c["expires"])
        if "sameSite" in c:
            val = str(c["sameSite"]).lower()
            if val in ["lax", "strict"]: clean_cookie["sameSite"] = val.capitalize()
            else: clean_cookie["sameSite"] = "None"
        valid_cookies.append(clean_cookie)
    return valid_cookies

def download_image_to_memory(url_or_path: str):
    if not url_or_path:
        return None

    if url_or_path.startswith("http"):
        try:
            clean_url = url_or_path.replace('&amp;', '&')
            headers = {
                'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36',
                'Accept': 'image/avif,image/webp,image/apng,image/*,*/*;q=0.8',
                'Referer': 'https://www.instagram.com/'
            }
            req = urllib.request.Request(clean_url, headers=headers)
            with urllib.request.urlopen(req, timeout=10) as response:
                return io.BytesIO(response.read())
        except Exception:
            return None
    else:
        abs_path = url_or_path if os.path.isabs(url_or_path) else os.path.join(BASE_DIR, url_or_path)
        if os.path.exists(abs_path):
            with open(abs_path, 'rb') as f:
                return io.BytesIO(f.read())
        return None

def extract_all_image_urls(text_content):
    raw_urls = set()
    fb_cdn = RE_FB_CDN.findall(text_content)
    ig_cdn = RE_IG_CDN.findall(text_content)
    general = RE_GENERAL.findall(text_content)
    
    for u in fb_cdn + ig_cdn + general:
        clean_u = u.replace('\\/', '/').replace('&amp;', '&').replace('\\u0026', '&')
        clean_u = re.sub(r'["\',;]+$', '', clean_u)
        if "svg" not in clean_u.lower() and "rsrc.php" not in clean_u.lower() and "emoji" not in clean_u.lower():
            raw_urls.add(clean_u)
    return list(raw_urls)

# --- МЕНЮ ТА КЛАВІАТУРИ ---
def get_manage_keyboard():
    return InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(text="📊 Статистика бази", callback_data="stats_menu")],
        [InlineKeyboardButton(text="⚙️ Керування воркерами (On/Off)", callback_data="workers_menu")],
        [InlineKeyboardButton(text="📥 Додати завдання / Моніторинг", callback_data="tasks_menu")],
        [InlineKeyboardButton(text="💾 Експорт / 🧹 Очищення", callback_data="data_management_menu")],
        [InlineKeyboardButton(text="🌐 Веб-Дашборд", callback_data="web_panel_menu")],  # <--- ВОТ ЭТА КНОПКА
        [InlineKeyboardButton(text="❌ Закрити", callback_data="close_search")]
    ])

def get_tg_keyboard():
    return InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(text="🔑 Додати сесію (Авторизація)", callback_data="tg_auth_start")],
        [InlineKeyboardButton(text="📡 Додати канал", callback_data="tg_monitor_start"),
         InlineKeyboardButton(text="🚀 Канал в ТОП", callback_data="tg_monitor_top")],
        [
            InlineKeyboardButton(text="📋 Список каналів", callback_data="tg_list_channels"),
            InlineKeyboardButton(text="🗑 Видалити канал", callback_data="tg_remove_start")
        ],
        [InlineKeyboardButton(text="⚡ Разовий парсинг (Пост/Канал)", callback_data="tg_onetime_start")],
        [InlineKeyboardButton(text="🔙 Назад", callback_data="manage_menu")]
    ])

def get_stats_keyboard():
    return InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(text="👥 Соцсети (VK/OK/FB/IG)", callback_data="stats_social")],
        [InlineKeyboardButton(text="🌐 Web и Telegram", callback_data="stats_web_tg")],
        [InlineKeyboardButton(text="📈 Общая статистика", callback_data="stats_general")],
        [InlineKeyboardButton(text="🖥 Система и производительность", callback_data="stats_system")],  # НОВАЯ КНОПКА
        [InlineKeyboardButton(text="🔙 Назад", callback_data="manage_menu")]
    ])

def get_workers_keyboard():
    vk = "🟢 VK" if vk_active_event.is_set() else "🔴 VK"
    ok = "🟢 OK" if ok_active_event.is_set() else "🔴 OK"
    tg = "🟢 TG" if tg_active_event.is_set() else "🔴 TG"
    wf = "🟢 Fast Web" if web_fast_active_event.is_set() else "🔴 Fast Web"
    wd = "🟢 Deep Web" if web_deep_active_event.is_set() else "🔴 Deep Web"
    loc = "🟢 Offline" if local_folder_active_event.is_set() else "🔴 Offline"
    fbig = "🟢 FB/IG" if fbig_noproxy_active_event.is_set() else "🔴 FB/IG"
    
    return InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(text=vk, callback_data="toggle_vk"), InlineKeyboardButton(text=ok, callback_data="toggle_ok")],
        [InlineKeyboardButton(text=tg, callback_data="toggle_tg"), InlineKeyboardButton(text=loc, callback_data="toggle_local_folder")],
        [InlineKeyboardButton(text=wf, callback_data="toggle_web_fast"), InlineKeyboardButton(text=wd, callback_data="toggle_web_deep")],
        [InlineKeyboardButton(text=fbig, callback_data="toggle_fbig_noproxy")],
        [InlineKeyboardButton(text="🔙 Назад", callback_data="manage_menu")]
    ])

def get_data_mgmt_keyboard():
    return InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(text="💾 Експорт в TXT", callback_data="export_menu")],
        [InlineKeyboardButton(text="🗑 Видалити по посиланню", callback_data="delete_by_link_start")],
        [InlineKeyboardButton(text="🧹 Очистити чергу Web Fast", callback_data="clear_q_fast")],
        [InlineKeyboardButton(text="🧹 Очистити чергу Web Deep", callback_data="clear_q_deep")],
        [InlineKeyboardButton(text="✨ Глобальне прибирання дублів", callback_data="cleanup_menu")],
        [InlineKeyboardButton(text="🔙 Назад", callback_data="manage_menu")]
    ])

def get_tasks_keyboard():
    return InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(text="🔵 Додати VK", callback_data="add_vk_top"), InlineKeyboardButton(text="🟠 Додати OK", callback_data="add_ok_top")],
        [InlineKeyboardButton(text="🟣 Додати FB/IG", callback_data="parse_fbig_noproxy"), InlineKeyboardButton(text="📁 Додати FB/IG (.txt)", callback_data="add_fbig_noproxy_batch")],
        [InlineKeyboardButton(text="📡 Налаштування TG", callback_data="tg_menu")],
        [InlineKeyboardButton(text="🌐 Нове WEB завдання", callback_data="web_task_start")],
        [InlineKeyboardButton(text="📸 Парсинг з архіву (HTML)", callback_data="parse_singlefile_html")],
        [InlineKeyboardButton(text="🔙 Назад", callback_data="manage_menu")]
    ])

def get_export_keyboard():
    return InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(text="🔵 Вивантажити VK", callback_data="export_vk")],
        [InlineKeyboardButton(text="🟠 Вивантажити OK", callback_data="export_ok")],
        [InlineKeyboardButton(text="🟣 Вивантажити FB/IG", callback_data="export_fbig")],
        [InlineKeyboardButton(text="🌐 Вивантажити WEB", callback_data="export_web")],
        [InlineKeyboardButton(text="🔙 Назад до меню", callback_data="data_management_menu")]
    ])

def get_cleanup_keyboard():
    return InlineKeyboardMarkup(inline_keyboard=[
        [
            InlineKeyboardButton(text="1 день", callback_data="run_cleanup_1"),
            InlineKeyboardButton(text="3 дні", callback_data="run_cleanup_3")
        ],
        [
            InlineKeyboardButton(text="1 тиждень", callback_data="run_cleanup_7"),
            InlineKeyboardButton(text="1 місяць", callback_data="run_cleanup_30")
        ],
        [InlineKeyboardButton(text="🔙 Повернутися назад", callback_data="data_management_menu")]
    ])

# ==========================================
# ДОПОМІЖНІ ФУНКЦІЇ FACEBOOK
# ==========================================

def get_fb_identifier(url: str) -> str:
    """Витягує унікальний ідентифікатор профілю Facebook (числовий ID або username)."""
    if not url:
        return ""
    clean = url.strip()
    
    # 1. Якщо це посилання з числовим id в query (profile.php?id=... або ?id=...)
    m = re.search(r'[?&]id=(\d+)', clean)
    if m:
        return m.group(1)
        
    # 2. Якщо це посилання з username або числовим ID прямо у шляху
    clean_path = clean.split('?')[0].rstrip('/')
    parts = clean_path.split('/')
    if parts:
        last = parts[-1].lower()
        if last in ["photos", "photos_by", "photos_all", "about", "friends"]:
            return parts[-2].lower() if len(parts) > 1 else ""
        return last
    return ""


def is_same_fb_target(target_url: str, current_url: str) -> bool:
    """
    Перевіряє, чи активна сторінка належить саме цільовому профілю Facebook,
    блокуючи редиректи на власну сторінку, /me або новинну стрічку.
    """
    target_id = get_fb_identifier(target_url)
    if not target_id:
        return False

    curr_lower = current_url.lower()
    clean_curr = curr_lower.split('?')[0].rstrip('/')

    # Редирект на стрічку, вхід або загальний домен
    if clean_curr in [
        "https://www.facebook.com", "https://facebook.com",
        "https://m.facebook.com", "https://web.facebook.com",
        "http://www.facebook.com", "http://facebook.com"
    ] or "home.php" in clean_curr or "/me" in clean_curr or "login.php" in clean_curr:
        return False

    # Якщо шукаємо по числовому ID
    if target_id.isdigit():
        return f"id={target_id}" in curr_lower or f"/{target_id}" in clean_curr

    # Якщо шукаємо по username
    stripped = clean_curr.replace("https://", "").replace("http://", "")
    for prefix in ["www.", "web.", "m."]:
        if stripped.startswith(prefix):
            stripped = stripped[len(prefix):]

    if stripped.startswith("facebook.com/"):
        stripped = stripped[len("facebook.com/"):]
    elif stripped.startswith("fb.com/"):
        stripped = stripped[len("fb.com/"):]

    path_parts = [p for p in stripped.split('/') if p]
    if not path_parts:
        return False

    return path_parts[0].lower() == target_id.lower()


def fb_upscale_cdn_url(url: str) -> str:
    """
    Точкова та безпечна зміна розміру CDN-посилань Facebook без руйнування підпису (oh/oe/_nc).
    Якщо присутній cstp=mx{W}x{H}, замінює ctp=s{w}x{h} на максимальний розмір оригінального фото.
    """
    if not url or "fbcdn.net" not in url:
        return url

    # 1. Знаходимо максимальні габарити оригінального кропу (наприклад, cstp=mx1673x1673)
    cstp_match = re.search(r'cstp=mx(\d+)x(\d+)', url)
    if cstp_match:
        max_w, max_h = cstp_match.group(1), cstp_match.group(2)
        # Замінюємо стиснуту мініатюру ctp=s100x100 на повний розмір
        url = re.sub(r'ctp=s\d+x\d+', f'ctp=s{max_w}x{max_h}', url)
    else:
        # Якщо cstp немає, пробуємо запросити великий розмір замість мініатюри 100x100
        url = re.sub(r'ctp=s(?:100|160|200|320)x(?:100|160|200|320)', 'ctp=s960x960', url)

    # 2. Якщо в stp є примусовий ресайз виду p100x100 / s100x100 — прибираємо тільки підстроку розміру
    url = re.sub(r'([_/-])p\d+x\d+([_/-])', r'\1p960x960\2', url)
    url = re.sub(r'([_/-])s\d+x\d+([_/-])', r'\1s960x960\2', url)

    return url

async def fb_extract_profile_meta(page, target_url: str) -> dict:
    """Збір імені, опису, аватарки та фонового фото (обкладинки) по всьому документу з апскейлом CDN."""
    res_empty = {
        "full_name": "", "username": "", "bio": "",
        "avatar_url": "", "cover_url": "", "raw_info": ""
    }

    if not is_same_fb_target(target_url, page.url):
        logging.warning(f"🛑 [FB Meta] Редирект із {target_url} на {page.url}. Збір скасовано.")
        return res_empty

    body_text = await page.inner_text("body") if await page.query_selector("body") else ""
    if "Цей вміст зараз недоступний" in body_text or "This content isn't available" in body_text:
        logging.warning(f"🛑 [FB Meta] Профіль {target_url} недоступний або видалений.")
        return res_empty

    meta_raw = await page.evaluate(r'''() => {
        const res = {
            full_name: "",
            username: "",
            bio: "",
            avatar_url: "",
            cover_url: "",
            raw_info: ""
        };

        // 1. Фонове фото (обкладинка / cover photo)
        const coverImg = document.querySelector('img[data-imgperflogname="profileCoverPhoto"]');
        if (coverImg) {
            const rawSrc = coverImg.currentSrc || coverImg.src || coverImg.getAttribute('src') || '';
            if (rawSrc && !rawSrc.includes('rsrc.php')) {
                res.cover_url = rawSrc;
            }
        }

        if (!res.cover_url) {
            const allImgs = Array.from(document.querySelectorAll('img'));
            for (const img of allImgs) {
                const pLog = (img.getAttribute('data-imgperflogname') || '').toLowerCase();
                const altText = (img.getAttribute('alt') || '').toLowerCase();
                if (pLog.includes('cover') || altText.includes('cover') || altText.includes('обкладин')) {
                    const s = img.currentSrc || img.src || '';
                    if (s && !s.includes('rsrc.php')) {
                        res.cover_url = s;
                        break;
                    }
                }
            }
        }

        if (!res.cover_url) {
            const bgNodes = Array.from(document.querySelectorAll('div[style*="background-image"], a[style*="background-image"]'));
            for (const node of bgNodes) {
                const style = node.getAttribute('style') || '';
                const m = style.match(/url\(["']?(https?:[^\)"']+)["']?\)/i);
                if (m && m[1] && !m[1].includes('rsrc.php') && !m[1].includes('emoji')) {
                    res.cover_url = m[1].replace(/&amp;/g, '&');
                    break;
                }
            }
        }

        const main = document.querySelector('div[role="main"]') || document.body;

        // 2. Ім'я (H1)
        const h1 = document.querySelector('h1');
        if (h1 && h1.innerText) {
            res.full_name = h1.innerText.trim();
        }

        // 3. Опис (Intro / Bio)
        const introSpans = Array.from(main.querySelectorAll('div[dir="auto"], span[dir="auto"]'));
        const bioParts = [];
        for (const el of introSpans) {
            const txt = el.innerText ? el.innerText.trim() : '';
            if (txt.length > 5 && txt !== res.full_name && !el.closest('ul') && !el.closest('nav') && !el.closest('button')) {
                if (!bioParts.includes(txt) && !txt.includes('Friends') && !txt.includes('Photos') && !txt.includes('Друзі')) {
                    bioParts.push(txt);
                    if (bioParts.length >= 3) break;
                }
            }
        }
        res.bio = bioParts.join(' | ');

        // 4. Аватарка (SVG або тег img)
        const avatarSvgImg = document.querySelector('svg image, image');
        if (avatarSvgImg) {
            res.avatar_url = avatarSvgImg.getAttribute('xlink:href') || avatarSvgImg.getAttribute('href') || '';
        }
        if (!res.avatar_url) {
            const avatarImg = document.querySelector('img[alt*="profile picture" i], img[alt*="Світлина профілю" i], img[data-imgperflogname="profileAvatarPhoto"]');
            if (avatarImg && avatarImg.src) {
                res.avatar_url = avatarImg.currentSrc || avatarImg.src;
            }
        }

        const parts = [];
        if (res.full_name) parts.push(res.full_name);
        if (res.bio) parts.push(res.bio);
        parts.push("Facebook");
        res.raw_info = parts.join(" | ");

        return res;
    }''')

    if meta_raw.get("avatar_url"):
        meta_raw["avatar_url"] = fb_upscale_cdn_url(meta_raw["avatar_url"])
    if meta_raw.get("cover_url"):
        meta_raw["cover_url"] = fb_upscale_cdn_url(meta_raw["cover_url"])

    return meta_raw


async def fb_collect_photos(page, target_url: str, max_target: int = 50) -> list:
    """
    Високошвидкісний збір фотокарток з адаптивним підбором URL галереї (&sk=photos або /photos).
    Швидко скролить сітку, витягує прямі CDN-посилання високої якості (scontent).
    """
    target_id = get_fb_identifier(target_url)
    if not target_id:
        logging.warning(f"⚠️ [FB Photos] Не вдалося визначити ID профілю для {target_url}")
        return []

    # Формуємо список кандидатів на відкриття фотогалереї
    candidates = []
    if target_id.isdigit():
        candidates.append(f"https://www.facebook.com/profile.php?id={target_id}&sk=photos")
        candidates.append(f"https://www.facebook.com/{target_id}/photos")
        candidates.append(f"https://www.facebook.com/{target_id}?sk=photos")
    else:
        clean_base = target_url.split('?')[0].rstrip('/')
        candidates.append(f"{clean_base}/photos")
        candidates.append(f"{clean_base}?sk=photos")
        candidates.append(f"{clean_base}/photos_by")
        candidates.append(f"{clean_base}/photos_all")

    valid_navigation = False
    for photos_url in candidates:
        logging.info(f"📂 [FB Photos Fast] Спроба відкрити галерею: {photos_url}")
        try:
            await page.goto(photos_url, wait_until="domcontentloaded", timeout=25000)
            await page.wait_for_timeout(2000)
        except Exception as e:
            logging.warning(f"⚠️ [FB Photos Fast] Помилка завантаження {photos_url}: {e}")
            continue

        if not is_same_fb_target(target_url, page.url):
            logging.warning(f"🛑 [FB Photos Fast] Редирект із {photos_url} на {page.url}. Пробуємо інший варіант...")
            continue

        body_text = await page.inner_text("body") if await page.query_selector("body") else ""
        if "Цей вміст зараз недоступний" in body_text or "This content isn't available" in body_text:
            logging.warning(f"🛑 [FB Photos Fast] Контент недоступний на {photos_url}.")
            continue

        valid_navigation = True
        break

    if not valid_navigation:
        logging.warning(f"🛑 [FB Photos Fast] Усі варіанти посилань на фото не спрацювали для {target_url}.")
        return []

    collected_photos = []
    seen_img_urls = set()
    stuck_counter = 0

    # Швидкий скрол сітки (10-15 ітерацій займають ~5-8 секунд)
    for scroll_attempt in range(18):
        batch = await page.evaluate(r'''() => {
            const items = [];
            const main = document.querySelector('div[role="main"]') || document.body;

            const links = Array.from(main.querySelectorAll('a[href*="/photo"], a[href*="fbid="]'));
            for (const a of links) {
                const img = a.querySelector('img');
                if (!img) continue;

                let src = img.currentSrc || img.src || '';
                if (!src || src.includes('rsrc.php') || src.includes('emoji') || src.includes('static')) continue;

                const srcset = img.getAttribute('srcset');
                if (srcset) {
                    const parts = srcset.split(',').map(s => s.trim().split(' '));
                    parts.sort((x, y) => (parseInt(y[1]) || 0) - (parseInt(x[1]) || 0));
                    if (parts.length > 0 && parts[0][0] && parts[0][0].startsWith('http')) {
                        src = parts[0][0];
                    }
                }

                let href = a.getAttribute('href') || '';
                if (href.startsWith('/')) {
                    href = window.location.origin + href;
                }

                items.push({
                    photo_url: href,
                    img_url: src
                });
            }
            return items;
        }''')

        prev_count = len(collected_photos)
        for item in batch:
            clean_cdn = item["img_url"].split('?')[0]
            if clean_cdn not in seen_img_urls:
                seen_img_urls.add(clean_cdn)
                collected_photos.append(item)
                if len(collected_photos) >= max_target:
                    break

        if len(collected_photos) >= max_target:
            break

        if len(collected_photos) == prev_count:
            stuck_counter += 1
            if stuck_counter >= 3:
                break
        else:
            stuck_counter = 0

        await page.mouse.wheel(0, 1600)
        await page.wait_for_timeout(600)

    logging.info(f"⚡ [FB Photos Fast] Зібрано {len(collected_photos)} CDN-посилань. Передаємо на багатопотокове скачування.")
    return collected_photos[:max_target]


async def fb_collect_reactions_users(page, target_url: str, max_photos: int = 100) -> set:
    """
    Збирає користувачів, які ставили реакції на фотографії профілю Facebook,
    використовуючи гарантований скрол до блоку реакцій (навіть під довгим текстом),
    точний клік та підтримку як модального вікна, так і плаваючого тултипу/списку.
    """
    photos = await fb_collect_photos(page, target_url, max_target=max_photos)
    if not photos:
        return set()

    users_network = set()
    logging.info(f"🔎 [FB Reactions] Відкрито та оброблено {len(photos)} фотографій. Починаю збір авторів реакцій...")

    for i, p_info in enumerate(photos, 1):
        target_photo_url = p_info["photo_url"]
        try:
            await page.goto(target_photo_url, wait_until="domcontentloaded", timeout=20000)
            await page.wait_for_timeout(2000)

            # 1. Знаходимо елемент блоку реакцій (навіть якщо він далеко під текстом) та скролимо його у видиму зону
            found_and_scrolled = await page.evaluate(r'''() => {
                // Пріоритетні селектори кнопки/лічильника реакцій Facebook
                const selectors = [
                    'div[aria-label*="See who reacted" i]',
                    'div[aria-label*="Переглянути, хто відреагував" i]',
                    'div[aria-label*="Посмотреть, кто отреагировал" i]',
                    'span[role="toolbar"] ~ * [role="button"]',
                    'div[role="button"]:has(span[aria-label*="реакц" i])',
                    'div[role="button"]:has(span[aria-label*="reactions" i])',
                    'span[aria-label*="реакц" i][role="button"]',
                    'div[aria-label*="реакц" i][role="button"]'
                ];

                let targetEl = null;
                for (const s of selectors) {
                    const el = document.querySelector(s);
                    if (el) {
                        targetEl = el;
                        break;
                    }
                }

                // Якщо за селекторами не знайдено — шукаємо картинку-смайлик реакцій усередині кнопки
                if (!targetEl) {
                    const imgs = Array.from(document.querySelectorAll('img[role="presentation"], svg[aria-label*="Like" i], svg[aria-label*="Подобається" i]'));
                    for (const img of imgs) {
                        const btn = img.closest('div[role="button"], span[role="button"]');
                        if (btn) {
                            const aria = (btn.getAttribute('aria-label') || '').toLowerCase();
                            if (aria === 'подобається' || aria === 'like' || aria === 'нравится') {
                                continue;
                            }
                            targetEl = btn;
                            break;
                        }
                    }
                }

                // Шукаємо блок із цифрою біля іконок (наприклад, рядок де написано "21" поруч зі значком лайка)
                if (!targetEl) {
                    const allButtons = Array.from(document.querySelectorAll('div[role="button"], span[role="button"]'));
                    for (const btn of allButtons) {
                        const aria = (btn.getAttribute('aria-label') || '').toLowerCase();
                        if (aria === 'подобається' || aria === 'like' || aria === 'нравится') continue;
                        if (aria.includes('реакц') || aria.includes('reacted') || aria.includes('відреагував') || aria.includes('отреагировал')) {
                            targetEl = btn;
                            break;
                        }
                    }
                }

                if (targetEl) {
                    // Примусовий скрол знайденого блоку реакцій у центр екрана (вирішує проблему тексту будь-якої довжини)
                    targetEl.scrollIntoView({ block: 'center', inline: 'center', behavior: 'instant' });
                    return true;
                }
                return false;
            }''')

            if not found_and_scrolled:
                logging.debug(f"ℹ️ [FB Reactions] На фото {target_photo_url} не знайдено реакцій.")
                continue

            await page.wait_for_timeout(600)

            # 2. Отримуємо свіжі координати вже проскроленого елемента
            reaction_box = await page.evaluate(r'''() => {
                const selectors = [
                    'div[aria-label*="See who reacted" i]',
                    'div[aria-label*="Переглянути, хто відреагував" i]',
                    'div[aria-label*="Посмотреть, кто отреагировал" i]',
                    'span[role="toolbar"] ~ * [role="button"]',
                    'div[role="button"]:has(span[aria-label*="реакц" i])',
                    'div[role="button"]:has(span[aria-label*="reactions" i])',
                    'span[aria-label*="реакц" i][role="button"]',
                    'div[aria-label*="реакц" i][role="button"]'
                ];

                let targetEl = null;
                for (const s of selectors) {
                    const el = document.querySelector(s);
                    if (el) {
                        targetEl = el;
                        break;
                    }
                }

                if (!targetEl) {
                    const imgs = Array.from(document.querySelectorAll('img[role="presentation"], svg[aria-label*="Like" i], svg[aria-label*="Подобається" i]'));
                    for (const img of imgs) {
                        const btn = img.closest('div[role="button"], span[role="button"]');
                        if (btn) {
                            const aria = (btn.getAttribute('aria-label') || '').toLowerCase();
                            if (aria === 'подобається' || aria === 'like' || aria === 'нравится') continue;
                            targetEl = btn;
                            break;
                        }
                    }
                }

                if (targetEl) {
                    const rect = targetEl.getBoundingClientRect();
                    if (rect.width > 0 && rect.height > 0) {
                        return { x: rect.x + rect.width / 2, y: rect.y + rect.height / 2 };
                    }
                }
                return null;
            }''')

            if not reaction_box:
                continue

            # Емулюємо рух миші та фізичний клік
            await page.mouse.move(reaction_box["x"], reaction_box["y"])
            await page.wait_for_timeout(200)
            await page.mouse.click(reaction_box["x"], reaction_box["y"])
            await page.wait_for_timeout(1500)

            # Перевіряємо, чи відкрилося повноцінне модальне вікно (div[role="dialog"])
            has_dialog = await page.locator('div[role="dialog"]').count() > 0

            if has_dialog:
                dialog = page.locator('div[role="dialog"]').first
                # Клікаємо вкладку "Усі"
                await page.evaluate(r'''() => {
                    const d = document.querySelector('div[role="dialog"]');
                    if (!d) return;
                    const tabs = Array.from(d.querySelectorAll('div[role="tab"]'));
                    if (tabs.length > 0) tabs[0].click();
                }''')
                await page.wait_for_timeout(500)

                box = await dialog.bounding_box()
                if box:
                    await page.mouse.move(box["x"] + box["width"] / 2, box["y"] + box["height"] / 2)

                stuck = 0
                for _ in range(40):
                    new_users = await page.evaluate(r'''() => {
                        const list = [];
                        const d = document.querySelector('div[role="dialog"]');
                        if (!d) return list;

                        const scrollable = Array.from(d.querySelectorAll('div')).find(
                            el => el.scrollHeight > el.clientHeight && 
                            (window.getComputedStyle(el).overflowY === 'auto' || window.getComputedStyle(el).overflowY === 'scroll')
                        );
                        if (scrollable) {
                            scrollable.scrollTop = scrollable.scrollHeight;
                        }

                        const links = Array.from(d.querySelectorAll('a[role="link"]'));
                        for (const a of links) {
                            let href = a.getAttribute('href') || '';
                            if (!href || href.includes('/help/') || href.includes('/settings/') || href.includes('support')) continue;
                            if (href.startsWith('/')) href = window.location.origin + href;

                            const clean = href.split('?')[0].split('&')[0];
                            if (clean.includes('facebook.com/')) {
                                list.push(clean);
                            }
                        }
                        return list;
                    }''')

                    prev_count = len(users_network)
                    for u in new_users:
                        users_network.add(u)

                    if len(users_network) == prev_count:
                        stuck += 1
                        if stuck >= 3:
                            break
                    else:
                        stuck = 0

                    if box:
                        await page.mouse.wheel(0, 1200)
                    await page.wait_for_timeout(600)

                await page.keyboard.press("Escape")
                await page.wait_for_timeout(300)

            else:
                # Обробка випадаючого списку (поповера/тултипу на чорному фоні)
                popup_users = await page.evaluate(r'''() => {
                    const list = [];
                    // Шукаємо посилання у всіх спливаючих контейнерах або списку списку реакцій
                    const containers = document.querySelectorAll('div[data-pagelet*="Reaction" i], div[role="tooltip"], div[style*="z-index"]');
                    for (const cont of containers) {
                        const links = Array.from(cont.querySelectorAll('a'));
                        for (const a of links) {
                            let href = a.getAttribute('href') || '';
                            if (!href || href.includes('/help/') || href.includes('/settings/')) continue;
                            if (href.startsWith('/')) href = window.location.origin + href;

                            const clean = href.split('?')[0].split('&')[0];
                            if (clean.includes('facebook.com/') && !clean.endsWith('/photos') && !clean.endsWith('/photo.php')) {
                                list.push(clean);
                            }
                        }
                    }
                    return list;
                }''')
                for u in popup_users:
                    users_network.add(u)

                await page.keyboard.press("Escape")
                await page.wait_for_timeout(300)

        except Exception as e:
            logging.debug(f"Помилка збору реакцій для {target_photo_url}: {e}")

    return users_network


@router.callback_query(F.data == "add_fbig_noproxy_batch")
async def request_fbig_noproxy_batch(callback: CallbackQuery, state: FSMContext):
    if callback.from_user.id not in ADMIN_IDS:
        return
    await state.set_state(ManageStates.waiting_for_fbig_noproxy_batch)
    await callback.message.answer(
        "📁 <b>ДОДАТИ СПИСОК (FB / IG) У ЧЕРГУ</b>\n\n"
        "Надішліть <b>.txt файл</b> або список посилань текстом у повідомленні.\n"
        "<i>Підтримуються посилання як на Instagram, так і на Facebook.</i>",
        parse_mode="HTML"
    )
    await callback.answer()


@router.message(ManageStates.waiting_for_fbig_noproxy_batch)
@router.message(ManageStates.waiting_for_fbig_noproxy_top)
async def process_fbig_noproxy_batch(message: Message, state: FSMContext):
    raw_urls = await _extract_urls_from_message(message)
    if not raw_urls:
        await message.answer("❌ Не знайдено валідних посилань. Надішліть .txt файл або текст із посиланнями.")
        return

    normalized_urls = []
    forbidden = {"p", "stories", "reels", "explore", "direct", "accounts", "help", "settings"}

    for u in raw_urls:
        clean = u.strip()
        if "instagram.com" in clean:
            clean_ig = clean.split('?')[0].rstrip('/') + '/'
            m = re.search(r'instagram\.com/([^/?#&]+)', clean_ig)
            if m and m.group(1).lower() not in forbidden:
                normalized_urls.append(f"https://www.instagram.com/{m.group(1)}/")
        elif "facebook.com" in clean or "fb.com" in clean:
            fb_id_m = re.search(r'[?&]id=(\d+)', clean)
            if fb_id_m:
                normalized_urls.append(f"https://www.facebook.com/profile.php?id={fb_id_m.group(1)}")
            else:
                clean_fb = clean.split('?')[0].rstrip('/') + '/'
                normalized_urls.append(clean_fb)

    normalized_urls = list(dict.fromkeys(normalized_urls))
    if not normalized_urls:
        await message.answer("❌ У надісланих даних не знайдено коректних посилань на профілі.")
        return

    await state.update_data(batch_urls=normalized_urls)
    await state.set_state(ManageStates.waiting_for_fbig_batch_check)

    kb = InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(text="✅ Так (додати всі)", callback_data="ig_batch_check_yes")],
        [InlineKeyboardButton(text="❌ Ні (тільки нові)", callback_data="ig_batch_check_no")],
        [InlineKeyboardButton(text="🔙 Скасувати", callback_data="manage_menu")]
    ])

    await message.answer(
        f"❓ <b>Додавати вже перевірені профілі?</b>\n\n"
        f"Знайдено <b>{len(normalized_urls)}</b> унікальних посилань (FB/IG).\n\n"
        f"Додати всі посилання чи відсіяти ті, що вже є в базі облич (faces)?",
        reply_markup=kb,
        parse_mode="HTML"
    )


@router.callback_query(ManageStates.waiting_for_fbig_batch_check, F.data.startswith("ig_batch_check_"))
async def process_fbig_batch_check(callback: CallbackQuery, state: FSMContext):
    data = await state.get_data()
    batch_urls = data.get("batch_urls", [])
    choice = callback.data.replace("ig_batch_check_", "")

    if not batch_urls:
        await callback.message.edit_text("❌ Список посилань порожній або застарів. Спробуйте надіслати файл ще раз.")
        await state.clear()
        return

    await state.clear()

    if choice == "yes":
        await db.add_fbig_noproxy_urls(batch_urls, priority=0)
        await callback.message.edit_text(
            f"✅ <b>Успішно додано всі посилання!</b>\n\n"
            f"📥 Загалом поставлено в чергу: <b>{len(batch_urls)}</b> завдань.",
            parse_mode="HTML"
        )
    else:
        await callback.message.edit_text("⏳ Перевіряю посилання по базі даних облич (faces)...", parse_mode="HTML")
        async with db.pool.acquire() as conn:
            rows = await conn.fetch(
                "SELECT DISTINCT page_url FROM faces WHERE page_url = ANY($1::text[]);",
                batch_urls
            )
            existing_urls = {r['page_url'] for r in rows}

        new_urls = [u for u in batch_urls if u not in existing_urls]

        if new_urls:
            await db.add_fbig_noproxy_urls(new_urls, priority=0)

        await callback.message.edit_text(
            f"✅ <b>Чергу Instagram оновлено!</b>\n\n"
            f"📥 Додано нових завдань: <b>{len(new_urls)}</b>\n"
            f"⏭ Пропущено (вже опрацьовані раніше): <b>{len(existing_urls)}</b>\n"
            f"📊 Всього у файлі було: <b>{len(batch_urls)}</b>",
            parse_mode="HTML"
        )


@router.message(Command("start"))
async def cmd_start(message: Message):
    await message.answer("🕵️‍♂️ Надішліть фото людини для пошуку в базі даних.")

@router.message(Command("manage"))
async def cmd_manage(message: Message):
    if message.from_user.id not in ADMIN_IDS: return
    await message.answer("🛠 <b>Панель управління:</b>", reply_markup=get_manage_keyboard(), parse_mode="HTML")

@router.callback_query(F.data == "manage_menu")
async def show_manage_menu(callback: CallbackQuery):
    if callback.from_user.id not in ADMIN_IDS: return
    await callback.message.edit_text("🛠 <b>Панель управління:</b>", reply_markup=get_manage_keyboard(), parse_mode="HTML")


@router.callback_query(F.data == "stats_general")
async def stats_general(callback: CallbackQuery):
    try:
        # Витягуємо дані з БД
        db_stats = await db.get_general_stats()
        
        # Миттєво отримуємо розмір з TTL-кэшу (не фризить Telegram і не навантажує диск)
        folder_size_bytes = await get_crops_dir_size_cached(max_age_seconds=1800)
        
        # Форматуємо розміри
        def format_size(bytes_size):
            mb = bytes_size / (1024 * 1024)
            gb = bytes_size / (1024 * 1024 * 1024)
            if gb >= 1:
                return f"{gb:.2f} ГБ"
            return f"{mb:.2f} МБ"
            
        db_size_str = format_size(db_stats['db_size_bytes'])
        folder_size_str = format_size(folder_size_bytes)
        
        text = (
            f"📈 <b>ЗАГАЛЬНА СТАТИСТИКА:</b>\n\n"
            f"👤 <b>Всього облич у базі:</b> {db_stats['faces_count']:,}\n"
            f"🔗 <b>Унікальних сторінок/постів:</b> {db_stats['pages_count']:,}\n\n"
            f"💾 <b>Розмір БД (PostgreSQL):</b> {db_size_str}\n"
            f"📁 <b>Розмір кропів на диску:</b> {folder_size_str}"
        ).replace(',', ' ')
        
        try:
            await callback.message.edit_text(text, reply_markup=get_stats_keyboard(), parse_mode="HTML")
        except TelegramBadRequest:
            pass
        
    except Exception as e:
        logging.error(f"Помилка генерації загальної статистики: {e}")
        try:
            await callback.message.edit_text("⚠️ Помилка збору статистики.", reply_markup=get_stats_keyboard())
        except TelegramBadRequest:
            pass
        

# --- ОБРОБКА КНОПОК НАВІГАЦІЇ ---
@router.callback_query(F.data == "stats_menu")
async def show_stats_menu(callback: CallbackQuery):
    await callback.message.edit_text("📊 <b>Оберіть розділ статистики:</b>", reply_markup=get_stats_keyboard(), parse_mode="HTML")

@router.callback_query(F.data == "workers_menu")
async def show_workers_menu(callback: CallbackQuery):
    await callback.message.edit_text("⚙️ <b>Керування потоками:</b>\nНатисніть на кнопку, щоб змінити статус.", reply_markup=get_workers_keyboard(), parse_mode="HTML")

@router.callback_query(F.data == "tasks_menu")
async def show_tasks_menu(callback: CallbackQuery):
    await callback.message.edit_text("📥 <b>Додавання нових цілей:</b>", reply_markup=get_tasks_keyboard(), parse_mode="HTML")

@router.callback_query(F.data == "data_management_menu")
async def show_data_mgmt_menu(callback: CallbackQuery):
    await callback.message.edit_text("💾 <b>Робота з базою та чергами:</b>", reply_markup=get_data_mgmt_keyboard(), parse_mode="HTML")


# --- СТАТИСТИКА ---
@router.callback_query(F.data == "stats_social")
async def stats_social(callback: CallbackQuery):
    async with db.pool.acquire() as conn:
        res = await conn.fetchrow("""
            SELECT 
                COUNT(CASE WHEN source='vk' THEN 1 END) as vk_f, 
                COUNT(CASE WHEN source='ok' THEN 1 END) as ok_f,
                COUNT(CASE WHEN source='facebook' THEN 1 END) as fb_f,
                COUNT(CASE WHEN source='instagram' THEN 1 END) as ig_f,
                COUNT(DISTINCT CASE WHEN source='facebook' THEN page_url END) as fb_p,
                COUNT(DISTINCT CASE WHEN source='instagram' THEN page_url END) as ig_p
            FROM faces;
        """)
        vk_u = await conn.fetchval("SELECT COUNT(*) FROM vk_users WHERE photos_processed=TRUE") or 0
        ok_u = await conn.fetchval("SELECT COUNT(*) FROM ok_users WHERE photos_processed=TRUE") or 0
        vk_q = await conn.fetchval("SELECT COUNT(*) FROM vk_users WHERE photos_processed=FALSE") or 0
        ok_q = await conn.fetchval("SELECT COUNT(*) FROM ok_users WHERE photos_processed=FALSE") or 0
        fb_q = await conn.fetchval("SELECT COUNT(*) FROM fbig_noproxy_queue WHERE status='pending'") or 0

    text = (
        f"<b>👥 Соціальні мережі:</b>\n\n"
        f"🔵 <b>VKontakte:</b>\n"
        f"├ Облич: {res['vk_f']:,}\n"
        f"├ Оброблено сторінок: {vk_u:,}\n"
        f"└ В черзі: {vk_q:,}\n\n"
        f"🟠 <b>Odnoklassniki:</b>\n"
        f"├ Облич: {res['ok_f']:,}\n"
        f"├ Оброблено сторінок: {ok_u:,}\n"
        f"└ В черзі: {ok_q:,}\n\n"
        f"🟣 <b>Facebook/Instagram:</b>\n"
        f"├ Облич FB: {res['fb_f']:,} (Сторінок: {res['fb_p']:,})\n"
        f"├ Облич IG: {res['ig_f']:,} (Сторінок: {res['ig_p']:,})\n"
        f"└ В черзі: {fb_q:,}"
    ).replace(',', ' ')
    try:
        await callback.message.edit_text(text, reply_markup=get_stats_keyboard(), parse_mode="HTML")
    except TelegramBadRequest:
        pass


@router.callback_query(F.data == "stats_web_tg")
async def stats_web_tg(callback: CallbackQuery):
    async with db.pool.acquire() as conn:
        res = await conn.fetchrow("""
            SELECT 
                COUNT(CASE WHEN source='web' THEN 1 END) as web_f,
                COUNT(CASE WHEN source='telegram' THEN 1 END) as tg_f,
                COUNT(DISTINCT CASE WHEN source='web' THEN page_url END) as web_p,
                COUNT(DISTINCT CASE WHEN source='telegram' THEN photo_url END) as tg_p
            FROM faces;
        """)
        wf_q = await conn.fetchval("SELECT COUNT(*) FROM web_fast_queue WHERE status='pending'") or 0
        wd_q = await conn.fetchval("SELECT COUNT(*) FROM web_queue WHERE status='pending'") or 0
        tg_m = await conn.fetchval("SELECT COUNT(*) FROM tg_channels WHERE is_initial_done=TRUE") or 0
        tg_q = await conn.fetchval("SELECT COUNT(*) FROM tg_channels WHERE is_initial_done=FALSE") or 0
        
    offline_files = len([f for f in os.listdir(OFFLINE_HTML_DIR) if f.endswith(('.mhtml', '.html'))])

    text = (
        f"<b>🌐 Web та Telegram:</b>\n\n"
        f"🤖 <b>Telegram:</b>\n"
        f"├ Облич: {res['tg_f']:,}\n"
        f"├ Оброблено постів: {res['tg_p']:,}\n"
        f"├ На моніторингу: {tg_m}\n"
        f"└ Нових у зборі: {tg_q}\n\n"
        f"🌍 <b>Web Сайти:</b>\n"
        f"├ Облич: {res['web_f']:,}\n"
        f"├ Оброблено сторінок: {res['web_p']:,}\n"
        f"├ Черга Fast: {wf_q:,}\n"
        f"└ Черга Deep: {wd_q:,}\n\n"
        f"📁 <b>Локальний архів:</b>\n"
        f"└ Файлів в черзі обробки: {offline_files}"
    ).replace(',', ' ')
    try:
        await callback.message.edit_text(text, reply_markup=get_stats_keyboard(), parse_mode="HTML")
    except TelegramBadRequest:
        pass


# --- КЕРУВАННЯ ВОРКЕРАМИ (ЄДИНИЙ ОБРОБНИК) ---
@router.callback_query(F.data.startswith("toggle_"))
async def process_toggle(callback: CallbackQuery):
    if callback.from_user.id not in ADMIN_IDS: 
        return
        
    event_map = {
        "toggle_vk": vk_active_event,
        "toggle_ok": ok_active_event,
        "toggle_tg": tg_active_event,
        "toggle_web_fast": web_fast_active_event,
        "toggle_web_deep": web_deep_active_event,
        "toggle_local_folder": local_folder_active_event,
        "toggle_fbig_noproxy": fbig_noproxy_active_event
    }

    target_event = event_map.get(callback.data)

    if target_event:
        if target_event.is_set():
            target_event.clear()
        else:
            target_event.set()

    try:
        await callback.message.edit_reply_markup(reply_markup=get_workers_keyboard())
    except Exception:
        pass

    await callback.answer()


# --- ОЧИЩЕННЯ ЧЕРГ ---
@router.callback_query(F.data.in_(["clear_q_fast", "clear_q_deep"]))
async def process_clear_queues(callback: CallbackQuery):
    q_type = "fast" if callback.data == "clear_q_fast" else "deep"
    deleted = await db.clear_web_queues(q_type)
    await callback.answer(f"✅ Видалено необроблених завдань: {deleted}", show_alert=True)


# --- ЕКСПОРТ ДАНИХ ---
@router.callback_query(F.data == "export_menu")
async def show_export_menu(callback: CallbackQuery):
    if callback.from_user.id not in ADMIN_IDS: return
    await callback.message.edit_text(
        "💾 <b>Експорт оброблених посилань:</b>\nОберіть платформу, щоб отримати <code>.txt</code> файл з посиланнями на всі повністю спарсені сторінки:", 
        reply_markup=get_export_keyboard(), 
        parse_mode="HTML"
    )

@router.callback_query(F.data.startswith("export_"))
async def process_export(callback: CallbackQuery):
    if callback.from_user.id not in ADMIN_IDS: return
    action = callback.data.replace("export_", "")
    if action == "menu": return
    
    await callback.message.edit_text("⏳ Формую файл. Це може зайняти кілька секунд...", parse_mode="HTML")
    
    urls = []
    filename = f"exported_{action}_{int(time.time())}.txt"
    
    async with db.pool.acquire() as conn:
        if action == "vk":
            rows = await conn.fetch("SELECT vk_id FROM vk_users WHERE photos_processed = TRUE;")
            urls = [f"https://vk.com/id{row['vk_id']}" for row in rows]
            
        elif action == "ok":
            rows = await conn.fetch("SELECT ok_id FROM ok_users WHERE photos_processed = TRUE;")
            urls = [f"https://ok.ru/profile/{row['ok_id']}" for row in rows]
            
        elif action == "fbig":
            # Збираємо тільки з NoProxy, так як Proxy видалено
            r1 = await conn.fetch("SELECT url FROM fbig_noproxy_queue WHERE status = 'completed';")
            urls = list(set([r['url'] for r in r1]))
            
        elif action == "web":
            r1 = await conn.fetch("SELECT url FROM web_queue WHERE status = 'completed';")
            r2 = await conn.fetch("SELECT url FROM web_fast_queue WHERE status = 'completed';")
            urls = list(set([r['url'] for r in r1 + r2]))

    if not urls:
        await callback.message.edit_text(
            f"🤷 База порожня для цього запиту ({action}). Немає оброблених посилань.", 
            reply_markup=get_export_keyboard()
        )
        return
        
    file_bytes = "\n".join(urls).encode('utf-8')
    doc = BufferedInputFile(file_bytes, filename=filename)
    
    await bot.send_document(
        callback.message.chat.id, 
        document=doc, 
        caption=f"✅ <b>Вивантаження успішне!</b>\nЗнайдено оброблених посилань: <b>{len(urls)}</b>", 
        parse_mode="HTML"
    )
    await callback.message.delete()


# --- ВИДАЛЕННЯ ПО ЛІНКУ ---
@router.callback_query(F.data == "delete_by_link_start")
async def delete_by_link_start(callback: CallbackQuery, state: FSMContext):
    if callback.from_user.id not in ADMIN_IDS: return
    await state.set_state(ManageStates.waiting_for_delete_link)
    text = (
        "🗑 <b>ВИДАЛЕННЯ З БАЗИ</b>\n\n"
        "Надішліть посилання з PDF-звіту (це може бути <b>Profile</b>, <b>Photo</b> або <b>Website</b>).\n"
        "<i>Я знайду всі обличчя, пов'язані з цим посиланням, і назавжди видалю їх із бази та диска.</i>"
    )
    await callback.message.answer(text, parse_mode="HTML")
    await callback.answer()

@router.message(ManageStates.waiting_for_delete_link)
async def process_delete_by_link(message: Message, state: FSMContext):
    input_str = message.text.strip()
    await state.clear()
    msg = await message.answer("⏳ Шукаю та видаляю записи...")
    
    deleted_count = await db.delete_faces_mixed(input_str)
    
    if deleted_count > 0:
        await msg.edit_text(
            f"✅ <b>Успішно видалено!</b>\n"
            f"Знищено записів та кропів: <b>{deleted_count}</b>\n\n"
            f"За запитом:\n<code>{input_str}</code>", 
            parse_mode="HTML"
        )
    else:
        await msg.edit_text(
            f"🤷 За цим запитом нічого не знайдено в базі.\n\n"
            f"<code>{input_str}</code>", 
            parse_mode="HTML"
        )


# --- ГЛОБАЛЬНА ОЧИСТКА ДУБЛІВ ---
@router.callback_query(F.data == "cleanup_menu")
async def show_cleanup_menu(callback: CallbackQuery):
    if callback.from_user.id not in ADMIN_IDS: return
    await callback.message.edit_text("Оберіть, за який період просканувати базу на абсолютні дублікати:", reply_markup=get_cleanup_keyboard(), parse_mode="HTML")

@router.callback_query(F.data.startswith("run_cleanup_"))
async def run_manual_cleanup(callback: CallbackQuery):
    if callback.from_user.id not in ADMIN_IDS: return
    days = int(callback.data.split("_")[-1])
    
    await callback.message.edit_text(f"⏳ <b>Зупиняю всі потоки та запускаю очищення за {days} дн...</b>", parse_mode="HTML")
    
    states = {
        "vk": vk_active_event.is_set(),
        "ok": ok_active_event.is_set(),
        "fb_np": fbig_noproxy_active_event.is_set(),
        "wf": web_fast_active_event.is_set(),
        "wd": web_deep_active_event.is_set(),
        "tg": tg_active_event.is_set(),
        "loc": local_folder_active_event.is_set()
    }
    
    vk_active_event.clear()
    ok_active_event.clear()
    fbig_noproxy_active_event.clear()
    web_fast_active_event.clear()
    web_deep_active_event.clear()
    tg_active_event.clear()
    local_folder_active_event.clear()
    
    await asyncio.sleep(15) 
    
    try:
        deleted = await db.run_daily_cleanup(days=days)
        text = f"✅ <b>Очищення за {days} дн. завершено!</b>\nВидалено {deleted} абсолютних дублікатів."
    except Exception as e:
        text = f"⚠️ <b>Помилка при очищенні:</b> {e}"
        logging.error(f"Manual cleanup error: {e}")
        
    if states["vk"]: vk_active_event.set()
    if states["ok"]: ok_active_event.set()
    if states["fb_np"]: fbig_noproxy_active_event.set()
    if states["wf"]: web_fast_active_event.set()
    if states["wd"]: web_deep_active_event.set()
    if states["tg"]: tg_active_event.set()
    if states["loc"]: local_folder_active_event.set()
    
    await callback.message.edit_text(text, parse_mode="HTML", reply_markup=get_manage_keyboard())

def get_kasm_container_id() -> str:
    """Динамічно знаходить актуальний ID контейнера Kasm/Kali або повертає дефолтний."""
    import subprocess
    try:
        # Шукаємо контейнер kali або kasm
        cmd = "docker ps -q --filter 'name=kali' | head -n 1"
        res = subprocess.run(cmd, shell=True, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
        cid = res.stdout.strip()
        if cid:
            return cid

        cmd_backup = "docker ps -q --filter 'ancestor=kali:my-backup' | head -n 1"
        res_backup = subprocess.run(cmd_backup, shell=True, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
        cid_b = res_backup.stdout.strip()
        if cid_b:
            return cid_b
    except Exception as e:
        logging.error(f"Помилка визначення container ID: {e}")

    return KASM_CONTAINER_ID


def _get_container_ip() -> str:
    import subprocess
    cid = get_kasm_container_id()
    cmd = (f"docker inspect -f "
           f"'{{{{range .NetworkSettings.Networks}}}}{{{{.IPAddress}}}}{{{{end}}}}' "
           f"{cid}")
    res = subprocess.run(cmd, shell=True, stdout=subprocess.PIPE,
                         stderr=subprocess.PIPE, text=True)
    return res.stdout.strip() or "172.17.0.2"


def get_kasm_cdp_url() -> str:
    """CDP-URL боевого Chrome Kasm через socat. Доступен с хоста."""
    return f"http://{_get_container_ip()}:{KASM_SOCAT_PORT}"


def _ensure_kasm_cdp_bridge_sync() -> bool:
    """
    Синхронная проверка CDP-моста (вызывается через asyncio.to_thread, чтобы не вешать event loop).
    Проверяет не только /json/version, но и /json/list (отзывчивость вкладок).
    """
    import subprocess
    import time
    import urllib.request

    cid = get_kasm_container_id()
    cdp_base = get_kasm_cdp_url()

    # 1) Проверяем, отвечает ли внешний socat-мост и список вкладок
    try:
        r1 = urllib.request.urlopen(f"{cdp_base}/json/version", timeout=3)
        r2 = urllib.request.urlopen(f"{cdp_base}/json/list", timeout=3)
        if r1.status == 200 and r2.status == 200:
            return True
    except Exception:
        pass

    # 2) Проверяем Chrome внутри контейнера с жёстким timeout
    try:
        r = subprocess.run(
            f"timeout 5 docker exec {cid} "
            f"curl -s -m 3 http://127.0.0.1:{KASM_CDP_PORT}/json/version",
            shell=True, stdout=subprocess.PIPE, stderr=subprocess.PIPE, timeout=7
        )
        if b"webSocketDebuggerUrl" not in (r.stdout or b""):
            logging.error("❌ Kasm Chrome НЕ отвечает по CDP. Открой Хром внутри сессии Kasm.")
            return False
    except Exception as e:
        logging.error(f"❌ Не могу проверить Kasm Chrome: {e}")
        return False

    # 3) Перезапускаем socat с keepalive
    subprocess.run(
        f"timeout 5 docker exec {cid} bash -c "
        f"'pkill -9 -f \"socat TCP-LISTEN:{KASM_SOCAT_PORT}\" || true'",
        shell=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, timeout=7
    )
    time.sleep(0.5)
    subprocess.run(
        f"timeout 5 docker exec -d {cid} "
        f"socat TCP-LISTEN:{KASM_SOCAT_PORT},fork,reuseaddr,keepalive "
        f"TCP:127.0.0.1:{KASM_CDP_PORT},keepalive",
        shell=True, timeout=7
    )
    time.sleep(1.5)

    try:
        r = urllib.request.urlopen(f"{cdp_base}/json/list", timeout=3)
        return r.status == 200
    except Exception:
        return False
        
def ensure_kasm_cdp_bridge() -> bool:
    return _ensure_kasm_cdp_bridge_sync()


async def ensure_kasm_cdp_bridge_async() -> bool:
    return await asyncio.to_thread(_ensure_kasm_cdp_bridge_sync)


async def recover_frozen_kasm_chrome():
    """
    Лечит зависший рендерер Chrome внутри Kasm без перезагрузки VDS и без потери авторизации:
    убивает только зависшие дочерние процессы --type=renderer (главный процесс Chrome и профиль остаются живы).
    """
    def _kill_renderers():
        import subprocess
        cid = get_kasm_container_id()
        logging.warning("🩺 [Kasm Chrome] Обнаружено зависание рендерера! Сбрасываем зависшие вкладки (--type=renderer)...")
        subprocess.run(
            f"timeout 6 docker exec {cid} bash -c "
            f"'pkill -9 -f \"chrome.*--type=renderer\" || true'",
            shell=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, timeout=8
        )

    try:
        await asyncio.to_thread(_kill_renderers)
        await asyncio.sleep(3)
    except Exception as e:
        logging.error(f"❌ [Kasm Chrome] Ошибка сброса рендереров: {e}")


# --- ДОДАВАННЯ ЗАВДАНЬ INSTAGRAM / FB NOPROXY ---
@router.callback_query(F.data == "parse_fbig_noproxy")
async def request_fbig_noproxy(callback: CallbackQuery, state: FSMContext):
    if callback.from_user.id not in ADMIN_IDS:
        return
    await state.set_state(ManageStates.waiting_for_fbig_noproxy)
    await callback.message.answer(
        "📸 <b>ДОДАТИ ЗАВДАННЯ (FACEBOOK / INSTAGRAM)</b>\n\n"
        "Надішліть посилання на профіль Facebook або Instagram:\n"
        "<i>• Для Instagram: буде витягнуто підписників/підписки.\n"
        "• Для Facebook: буде пройдено до 100 фото та зібрано всіх людей, що ставили реакції.</i>",
        parse_mode="HTML"
    )
    await callback.answer()


async def clean_instagram_cookies(context):
    """
    Заглушка для зворотної сумісності.
    Примусове видалення куків скасовано, оскільки воно руйнувало сесію Instagram (ig_did, rur тощо).
    """
    pass


@router.message(ManageStates.waiting_for_fbig_noproxy)
async def process_fbig_noproxy(message: Message, state: FSMContext):
    raw_text = message.text.strip() if message.text else ""
    is_ig = "instagram.com" in raw_text.lower()
    is_fb = "facebook.com" in raw_text.lower() or "fb.com" in raw_text.lower()

    if not is_ig and not is_fb:
        await message.answer("❌ Будь ласка, надішліть коректне посилання на профіль Instagram або Facebook.")
        return

    # Безпечна нормалізація цільової адреси
    if is_fb:
        fb_id_m = re.search(r'[?&]id=(\d+)', raw_text)
        if fb_id_m:
            clean_target_url = f"https://www.facebook.com/profile.php?id={fb_id_m.group(1)}"
        else:
            clean_target_url = raw_text.split('?')[0].rstrip('/') + '/'
    else:
        clean_target_url = raw_text.split('?')[0].rstrip('/') + '/'

    platform_name = "Instagram" if is_ig else "Facebook"

    await state.update_data(target_url=clean_target_url, is_ig=is_ig, is_fb=is_fb)

    if is_ig:
        match = re.search(r'instagram\.com/([^/?#&]+)', raw_text)
        username = match.group(1).strip() if match else "profile"
        await state.update_data(username=username)
        await state.set_state(ManageStates.waiting_for_fbig_noproxy_mode)

        kb = InlineKeyboardMarkup(inline_keyboard=[
            [InlineKeyboardButton(text="👥 Підписники", callback_data="ig_mode_followers")],
            [InlineKeyboardButton(text="👤 Підписки", callback_data="ig_mode_following")],
            [InlineKeyboardButton(text="🌐 Всі (Підписники + Підписки)", callback_data="ig_mode_all")],
            [InlineKeyboardButton(text="❌ Скасувати", callback_data="manage_menu")]
        ])
        await message.answer(
            f"👤 Instagram: <b>@{username}</b>\n\nОберіть, кого саме збирати для черги:",
            reply_markup=kb,
            parse_mode="HTML"
        )
    else:
        # Для Facebook одразу переходимо до перевірки дублікатів
        await state.set_state(ManageStates.waiting_for_fbig_noproxy_check)
        kb = InlineKeyboardMarkup(inline_keyboard=[
            [InlineKeyboardButton(text="✅ Так (додати всі знайдені)", callback_data="fbig_check_yes")],
            [InlineKeyboardButton(text="❌ Ні (тільки нові профілі)", callback_data="fbig_check_no")],
            [InlineKeyboardButton(text="🔙 Скасувати", callback_data="manage_menu")]
        ])
        await message.answer(
            f"👤 Facebook профіль: <code>{clean_target_url}</code>\n\n"
            f"Бот перевірить до 100 фотографій та збере всіх авторів реакцій.\n\n"
            f"<b>Додавати вже перевірені профілі</b> чи пропустити ті, що вже є в базі облич (faces)?",
            reply_markup=kb,
            parse_mode="HTML"
        )

@router.callback_query(ManageStates.waiting_for_fbig_noproxy_mode, F.data.startswith("ig_mode_"))
async def process_fbig_noproxy_mode(callback: CallbackQuery, state: FSMContext):
    mode = callback.data.replace("ig_mode_", "")
    await state.update_data(ig_mode=mode)
    await state.set_state(ManageStates.waiting_for_fbig_noproxy_check)

    kb = InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(text="✅ Так (додати всіх)", callback_data="fbig_check_yes")],
        [InlineKeyboardButton(text="❌ Ні (тільки нові профілі)", callback_data="fbig_check_no")],
        [InlineKeyboardButton(text="🔙 Скасувати", callback_data="manage_menu")]
    ])

    await callback.message.edit_text(
        "❓ <b>Додавати вже перевірені профілі?</b>\n\n"
        "Бажаєте додати до черги абсолютно всіх знайдених користувачів чи пропустити сторінки, які вже є в базі облич (faces)?",
        reply_markup=kb,
        parse_mode="HTML"
    )


@router.callback_query(ManageStates.waiting_for_fbig_noproxy_check, F.data.startswith("fbig_check_"))
async def process_fbig_single_check(callback: CallbackQuery, state: FSMContext):
    data = await state.get_data()
    target_url = data.get("target_url")
    is_ig = data.get("is_ig", False)
    username = data.get("username", "profile")
    mode = data.get("ig_mode", "all")
    check_duplicates = (callback.data == "fbig_check_no")

    await state.clear()
    msg_ui = await callback.message.edit_text(
        f"⏳ <b>Відкриваю {target_url}...</b>\nФормую перелік зв'язків для черги...",
        parse_mode="HTML"
    )

    try:
        if not ensure_kasm_cdp_bridge():
            await msg_ui.edit_text("❌ Chrome Kasm недоступний по CDP. Відкрий Kasm-сесію в браузері.")
            return

        cdp_url = get_kasm_cdp_url()

        async with async_playwright() as p:
            browser = await p.chromium.connect_over_cdp(cdp_url)
            context = browser.contexts[0]
            page = await context.new_page()

            collected_network = set()

            try:
                if is_ig:
                    await page.goto(target_url, wait_until="domcontentloaded", timeout=35000)
                    await page.wait_for_timeout(2500)

                    if "accounts/login" in page.url:
                        await msg_ui.edit_text("❌ Сесія Instagram не знайдена. Перевірте авторизацію в Kasm.")
                        return

                    body_text = await page.inner_text("body") if await page.query_selector("body") else ""
                    is_private = "private" in body_text.lower() or "приватний" in body_text.lower()

                    if not is_private:
                        if mode in ("followers", "all"):
                            f_set = await ig_scroll_all_users_modal(page, "follower")
                            collected_network.update([f"https://www.instagram.com/{u}/" for u in f_set if u != username])
                        if mode in ("following", "all"):
                            fol_set = await ig_scroll_all_users_modal(page, "following")
                            collected_network.update([f"https://www.instagram.com/{u}/" for u in fol_set if u != username])
                else:
                    await page.goto(target_url, wait_until="domcontentloaded", timeout=35000)
                    await page.wait_for_timeout(3000)

                    body_text = await page.inner_text("body") if await page.query_selector("body") else ""
                    is_login_page = (
                        "login.php" in page.url or
                        ("facebook.com/login" in page.url) or
                        ("Увійти на Facebook" in body_text and "Забули пароль" in body_text) or
                        ("Log Into Facebook" in body_text and "Forgot password" in body_text)
                    )

                    if is_login_page:
                        await msg_ui.edit_text("❌ Сесія Facebook не розпізнана (відкрилась сторінка входу).")
                        return

                    if not is_same_fb_target(target_url, page.url):
                        logging.warning(f"⚠️ [FB Target Check] Ціль {target_url} перенаправлена на {page.url}. Додаю в чергу як одиничне завдання.")
                        await db.add_fbig_noproxy_urls([target_url], priority=200)
                        await msg_ui.edit_text(
                            f"⚠️ <b>Профіль має обмеження або перенаправлення.</b>\n\n"
                            f"Світлини та реакції недоступні публічно. "
                            f"Цільовий профіль <code>{target_url}</code> додано в чергу (пріоритет: ТОП).",
                            parse_mode="HTML"
                        )
                        return

                    collected_network = await fb_collect_reactions_users(page, target_url, max_photos=100)
            finally:
                try:
                    await page.close()
                except Exception:
                    pass

        final_network = list(collected_network)
        skipped_count = 0
        if check_duplicates and final_network:
            async with db.pool.acquire() as conn:
                existing = await conn.fetch(
                    "SELECT DISTINCT page_url FROM faces WHERE page_url = ANY($1::text[]);",
                    final_network
                )
                existing_set = {r['page_url'] for r in existing}
                skipped_count = len(existing_set)
                final_network = [u for u in final_network if u not in existing_set]

        all_tasks = [target_url] + final_network
        await db.add_fbig_noproxy_urls([target_url], priority=200)
        if final_network:
            await db.add_fbig_noproxy_urls(final_network, priority=0)

        await msg_ui.edit_text(
            f"✅ <b>Завдання успішно сформовано!</b>\n\n"
            f"👤 Цільовий профіль: <code>{target_url}</code> (пріоритет: ТОП)\n"
            f"👥 Зібрано зв'язків (реакції): <b>{len(final_network)}</b> нових профілів\n"
            f"⏭ Пропущено (вже були в базі): <b>{skipped_count}</b>\n"
            f"📥 Загалом додано в чергу: <b>{len(all_tasks)}</b> завдань.",
            parse_mode="HTML"
        )

    except Exception as e:
        logging.error(f"Помилка формування завдання для {target_url}: {e}", exc_info=True)
        await msg_ui.edit_text(f"❌ Помилка обробки сторінки: {e}")


@router.callback_query(F.data == "add_fbig_noproxy_top")
async def request_fbig_noproxy_top(callback: CallbackQuery, state: FSMContext):
    if callback.from_user.id not in ADMIN_IDS: return
    await state.set_state(ManageStates.waiting_for_fbig_noproxy_top)
    await callback.message.answer(
        "🚀 <b>В ТОП ЧЕРГИ INSTAGRAM</b>\n\n"
        "Надішліть посилання на профіль АБО .txt файл.\n"
        "Вони отримають найвищий пріоритет (200) і будуть взяті в обробку першими.",
        parse_mode="HTML"
    )
    await callback.answer()

@router.message(ManageStates.waiting_for_fbig_noproxy_top)
async def process_fbig_noproxy_top(message: Message, state: FSMContext):
    raw_urls = await _extract_urls_from_message(message)
    if not raw_urls:
        await message.answer("❌ Не знайдено валідних посилань.")
        return

    normalized_urls = []
    for u in raw_urls:
        clean = u.strip()
        match = re.search(r'instagram\.com/([^/?#&]+)', clean)
        if match:
            uname = match.group(1).strip()
            normalized_urls.append(f"https://www.instagram.com/{uname}/")
        else:
            normalized_urls.append(clean)

    normalized_urls = list(dict.fromkeys(normalized_urls))

    await state.clear()
    await db.add_fbig_noproxy_urls(normalized_urls, priority=200)

    await message.answer(
        f"🚀 <b>Додано В ТОП черги Instagram:</b> {len(normalized_urls)} посилань.\n\n"
        f"<i>Ці профілі почнуть оброблятися негайно.</i>",
        parse_mode="HTML"
    )


@router.message(StateFilter(None), F.text & ~F.text.startswith('/'))
async def handle_text_search(message: Message, state: FSMContext):
    # Очищення попереднього результату
    data = await state.get_data()
    old_msg_id = data.get('active_search_msg_id')
    if old_msg_id:
        try: await bot.delete_message(message.chat.id, old_msg_id)
        except: pass
        
    await state.clear() # Примусово скидаємо будь-які завислі стани
    await state.update_data(search_type='text', query=message.text)
    await state.set_state(SearchFlow.choosing_action)
    msg = await message.answer(
        f"🔍 <b>Текстовий пошук:</b> <code>{message.text}</code>\nОберіть формат видачі результатів:", 
        reply_markup=get_search_choice_kb(),
        parse_mode="HTML"
    )
    await state.update_data(active_search_msg_id=msg.message_id)


@router.message(StateFilter(None), F.photo | F.document)
async def handle_photo_search(message: Message, state: FSMContext):
    if message.document:
        mime = message.document.mime_type
        if not mime or not mime.startswith('image/'):
            await message.answer("📄 Это не изображение. Отправьте фото для поиска по лицу.")
            return  # ← теперь return после answer, aiogram увидит что апдейт обработан
        file_id = message.document.file_id
    elif message.photo:
        file_id = message.photo[-1].file_id
    else:
        return

    # Очищення попереднього результату
    data = await state.get_data()
    old_msg_id = data.get('active_search_msg_id')
    if old_msg_id:
        try: await bot.delete_message(message.chat.id, old_msg_id)
        except: pass
        
    await state.clear() # Примусово скидаємо будь-які завислі стани
    await state.update_data(search_type='photo', file_id=file_id)
    await state.set_state(SearchFlow.choosing_action)
    msg = await message.answer(
        "📸 <b>Пошук по обличчю:</b> Фото прийнято.\nОберіть формат видачі результатів:", 
        reply_markup=get_search_choice_kb(),
        parse_mode="HTML"
    )
    await state.update_data(active_search_msg_id=msg.message_id)


async def fetch_tg_media_for_report(urls: set, db: Database) -> dict:
    """
    Авторизується через збережену сесію Telegram, витягує медіа з постів 
    і повертає словник {url: base64_string} для вшивання у HTML звіт.
    """
    if not urls:
        return {}
        
    session_str = await db.get_tg_session()
    if not session_str:
        logging.warning("⚠️ Немає збереженої сесії Telegram. Фото з ТГ не будуть завантажені у звіт.")
        return {}
        
    cache = {}
    client = TelegramClient(StringSession(session_str), TG_API_ID, TG_API_HASH)
    
    try:
        await client.connect()
        
        for url in urls:
            try:
                parts = url.rstrip('/').split('/')
                msg_id = int(parts[-1])
                
                # Визначаємо ID сутності залежно від того, чи це приватний канал (t.me/c/...) чи публічний
                if '/c/' in url:
                    entity_id = int('-100' + parts[-2])
                else:
                    entity_id = parts[-2]
                    
                entity = await client.get_entity(entity_id)
                msg = await client.get_messages(entity, ids=msg_id)
                
                if msg and msg.media:
                    file_bytes = await client.download_media(msg.media, file=bytes)
                    if file_bytes:
                        cache[url] = base64.b64encode(file_bytes).decode('utf-8')
            except Exception as e:
                logging.error(f"❌ [TG Report Fetch] Помилка завантаження медіа для {url}: {e}")
                
    except Exception as e:
        logging.error(f"❌ [TG Report Fetch] Глобальна помилка клієнта Telethon: {e}")
    finally:
        if client.is_connected():
            await client.disconnect()
            
    return cache


@router.callback_query(SearchFlow.choosing_action, F.data.in_(["search_online", "search_report"]))
async def process_search_choice(call: CallbackQuery, state: FSMContext):
    data = await state.get_data()
    search_type = data.get('search_type')
    pool = get_engine_pool()
    
    await call.message.edit_text("⏳ Виконую глибокий пошук у базі даних...")
    
    results = []
    ref_crop = None
    
    if search_type == 'text':
        query = data.get('query')
        results = await db.search_by_text(query, limit=100)
        
    elif search_type == 'photo':
        file_id = data.get('file_id')
        uid = uuid.uuid4().hex[:8]
        local_path = os.path.join(SEARCH_DIR, f"search_{call.from_user.id}_{uid}.jpg")
        try:
            file = await bot.get_file(file_id)
            await bot.download_file(file.file_path, local_path)
            async with SEARCH_SEM:
                best_face = await pool.extract_search_face(local_path, SEARCH_DIR, f"s_{call.from_user.id}_{uid}")
            if os.path.exists(local_path): 
                os.remove(local_path)
            
            if not best_face:
                await call.message.edit_text("❌ Обличчя не розпізнано. Спробуйте інше фото.")
                await state.clear()
                return
                
            ref_crop = best_face['crop_path']
            results = await db.search_similar_faces(best_face['embedding'], limit=100)
        except Exception as e:
            logging.error(f"Search error: {e}")
            await call.message.edit_text("⚠️ Помилка обробки фото.")
            await state.clear()
            return

    if not results:
        await call.message.edit_text("🤷 Збігів не знайдено.")
        await state.clear()
        if ref_crop and os.path.exists(ref_crop): 
            os.remove(ref_crop)
        return

    if call.data == "search_online":
        await call.message.delete()
        
        await state.update_data(search_results=results, ref_crop=ref_crop)
        await state.set_state(SearchFlow.viewing_results)
        
        first_row = results[0]
        caption = generate_result_caption(first_row, 0, len(results))
        media = get_media_for_row(first_row, caption)
        
        msg = await bot.send_photo(
            call.message.chat.id, 
            photo=media.media, 
            caption=media.caption, 
            parse_mode="HTML", 
            reply_markup=get_pagination_kb(0, len(results))
        )
        await state.update_data(active_search_msg_id=msg.message_id)

    else:
        await call.message.edit_text("⏳ Формую інтерактивний HTML звіт...\n<i>Завантажую оригінали фотографій (включаючи закриті Telegram-пости)...</i>", parse_mode="HTML")
        
        try:
            tg_urls = set()
            for r in results:
                if r.get('source') == 'telegram' and r.get('photo_url'):
                    tg_urls.add(r['photo_url'])
                    
            tg_b64_cache = await fetch_tg_media_for_report(tg_urls, db)
            
            html_path = await asyncio.to_thread(create_search_html_report, ref_crop, results, call.from_user.id, tg_b64_cache)
            await call.message.answer_document(
                FSInputFile(html_path), 
                caption=f"📊 <b>OSINT Звіт (HTML)</b>\nВсього знайдено облич: {len(results)}\n\n<i>Відкрийте файл у будь-якому браузері (ПК або телефон).</i>", 
                parse_mode="HTML"
            )
            await call.message.delete()
        except Exception as e:
            logging.error(f"HTML Report error: {e}")
            await call.message.answer("❌ Помилка генерації звіту.")
        finally:
            if ref_crop and os.path.exists(ref_crop): 
                os.remove(ref_crop)
            await state.clear()


def create_search_html_report(ref_crop_path: str, matches: list, user_id: int, tg_b64_cache: dict = None) -> str:
    import base64
    import html
    import os
    import uuid
    import codecs
    from datetime import datetime

    if tg_b64_cache is None:
        tg_b64_cache = {}

    report_path = os.path.join(REPORTS_DIR, f"search_report_{user_id}_{uuid.uuid4().hex[:8]}.html")

    groups = {}
    for match in matches:
        p_url = match.get('page_url', 'Невідоме джерело')
        if p_url not in groups:
            groups[p_url] = {
                'source': match.get('source', 'unknown'),
                'id_val': match.get('vk_id', match.get('ok_id', 'N/A')),
                'info': match.get('universal_info') or "Дані відсутні",
                'parsed_at': match.get('parsed_at'),
                'best_sim': match.get('similarity', 0),
                'faces': [],
                'photos': set()
            }

        groups[p_url]['faces'].append({
            'crop': match.get('crop_path'),
            'sim': match.get('similarity', 0),
            'db_id': match.get('id')
        })

        if match.get('photo_url'):
            groups[p_url]['photos'].add(match.get('photo_url'))

        if match.get('similarity', 0) > groups[p_url]['best_sim']:
            groups[p_url]['best_sim'] = match.get('similarity', 0)

    sorted_groups = sorted(groups.items(), key=lambda x: x[1]['best_sim'], reverse=True)[:50]

    def get_b64_image(filepath):
        if filepath and os.path.exists(filepath):
            with open(filepath, "rb") as img_file:
                return f"data:image/jpeg;base64,{base64.b64encode(img_file.read()).decode('utf-8')}"
        return ""

    ref_img_b64 = get_b64_image(ref_crop_path)

    html_parts = [f"""<!DOCTYPE html>
<html lang="uk">
<head>
    <meta charset="UTF-8">
    <meta name="viewport" content="width=device-width, initial-scale=1.0">
    <title>OSINT: Звіт пошуку по обличчю</title>
    <style>
        body {{ font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, Helvetica, Arial, sans-serif; background-color: #f4f7f6; color: #333; max-width: 900px; margin: 0 auto; padding: 15px; line-height: 1.5; }}
        h1 {{ color: #2c3e50; border-bottom: 2px solid #3498db; padding-bottom: 10px; font-size: 22px; text-align: center; }}
        .header-info {{ background: #fff; padding: 15px; border-radius: 8px; box-shadow: 0 2px 4px rgba(0,0,0,0.1); margin-bottom: 20px; display: flex; align-items: center; justify-content: space-between; flex-wrap: wrap; gap: 15px; }}
        .target-card {{ text-align: center; }}
        .target-card img {{ width: 100px; height: 100px; border-radius: 8px; object-fit: cover; border: 3px solid #e74c3c; }}
        .result-card {{ background: #fff; padding: 15px; border-radius: 8px; box-shadow: 0 2px 5px rgba(0,0,0,0.05); margin-bottom: 20px; border-left: 5px solid #2ecc71; }}
        .result-header {{ margin-bottom: 10px; }}
        .result-header h2 {{ margin: 0 0 5px 0; font-size: 16px; color: #2980b9; word-break: break-all; }}
        .info-text {{ font-size: 13px; color: #555; background: #f9fbfb; padding: 10px; border-radius: 6px; border: 1px solid #e1e8ed; margin-bottom: 15px; word-break: break-word; }}
        .faces-row {{ display: flex; gap: 10px; overflow-x: auto; padding-bottom: 10px; margin-bottom: 10px; }}
        .face-item {{ display: flex; flex-direction: column; align-items: center; min-width: 80px; }}
        .face-item img {{ width: 80px; height: 80px; border-radius: 6px; object-fit: cover; border: 1px solid #ddd; }}
        .face-sim {{ font-size: 11px; font-weight: bold; background: #2ecc71; color: white; padding: 2px 6px; border-radius: 10px; margin-top: -10px; z-index: 1; box-shadow: 0 1px 2px rgba(0,0,0,0.2); }}
        .face-id {{ font-size: 10px; color: #7f8c8d; margin-top: 3px; }}
        details {{ margin-top: 10px; background: #e8f4f8; border-radius: 6px; border: 1px solid #bde0ec; }}
        summary {{ padding: 10px; font-weight: bold; cursor: pointer; color: #2980b9; user-select: none; outline: none; border-radius: 6px; font-size: 14px; transition: background 0.2s; }}
        summary:hover {{ background: #d4ebf2; }}
        .details-content {{ padding: 15px; border-top: 1px solid #bde0ec; background: #fff; border-bottom-left-radius: 6px; border-bottom-right-radius: 6px; font-size: 13px; }}
        .photo-links ul {{ margin: 0; padding-left: 20px; word-break: break-all; }}
        .photo-links li {{ margin-bottom: 5px; }}
        .originals-grid {{ display: grid; grid-template-columns: repeat(auto-fill, minmax(150px, 1fr)); gap: 10px; }}
        .originals-grid img {{ width: 100%; height: auto; border-radius: 6px; border: 1px solid #eee; object-fit: cover; }}
        .badge {{ display: inline-block; padding: 3px 8px; background: #34495e; color: #fff; border-radius: 4px; font-size: 11px; font-weight: bold; margin-right: 5px; margin-bottom: 5px; }}
        a {{ color: #3498db; text-decoration: none; }}
        a:hover {{ text-decoration: underline; }}
    </style>
</head>
<body>
    <h1>🔍 OSINT Звіт: Пошук по обличчю</h1>
    <div class="header-info">
        <div>
            <p style="margin: 0 0 5px 0;"><strong>Дата генерації:</strong> {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}</p>
            <p style="margin: 0;"><strong>Показано ТОП-{len(sorted_groups)} згрупованих профілів/сторінок.</strong></p>
        </div>
        <div class="target-card">
            <img src="{ref_img_b64}" alt="Еталон">
            <div style="font-size: 12px; font-weight: bold; margin-top: 5px;">Запит</div>
        </div>
    </div>
"""]

    for idx, (p_url, data) in enumerate(sorted_groups, 1):
        source = data['source'].upper()
        id_val = data['id_val']
        info = html.escape(str(data['info']))

        if source == 'TELEGRAM':
            parts = str(data['info']).split(' | ')
            if len(parts) >= 3:
                tg_text = " | ".join(parts[2:-1]) if len(parts) > 3 else parts[2]
                info = f"<b>Канал:</b> {parts[0]}<br><b>Дата:</b> {parts[1]}<br><div style='background: #eef2f5; padding: 10px; border-radius: 6px; margin-top: 5px; white-space: pre-wrap; font-family: monospace; font-size: 12px;'>{html.escape(tg_text)}</div>"

        if p_url.startswith('http'):
            title_html = f"<a href='{p_url}' target='_blank'>🔗 {p_url}</a>"
        else:
            title_html = f"<span>📁 {p_url}</span>"

        parsed_at_raw = data['parsed_at']
        if hasattr(parsed_at_raw, 'strftime'):
            parsed_at_str = parsed_at_raw.strftime('%Y-%m-%d %H:%M')
        else:
            parsed_at_str = str(parsed_at_raw)[:16] if parsed_at_raw else "Невідомо"

        faces_html = ""
        sorted_faces = sorted(data['faces'], key=lambda x: x['sim'], reverse=True)
        for face in sorted_faces:
            sim_pct = max(0, min(100, int(face['sim'] * 100))) if face['sim'] else 100
            color = "#2ecc71" if sim_pct >= 80 else ("#f39c12" if sim_pct >= 60 else "#e74c3c")
            crop_b64 = get_b64_image(face['crop'])
            faces_html += f"""
            <div class="face-item">
                <img src="{crop_b64}" alt="face" loading="lazy">
                <div class="face-sim" style="background: {color};">{sim_pct}%</div>
                <div class="face-id">ID: {face['db_id']}</div>
            </div>
            """

        links_html = "<ul>"
        photos_html = ""
        valid_photo_count = 0
        total_links_count = 0

        for photo in data['photos']:
            total_links_count += 1
            if photo in tg_b64_cache:
                b64_img = tg_b64_cache[photo]
                photos_html += f"<img src='data:image/jpeg;base64,{b64_img}' loading='lazy' alt='original'>"
                short_ph = photo[:70] + '...' if len(photo) > 70 else photo
                links_html += f"<li><a href='{photo}' target='_blank'>[Telegram] {short_ph}</a></li>"
                valid_photo_count += 1
            elif photo.startswith('http') and 't.me/' not in photo:
                img_data = download_image_to_memory(photo)
                short_ph = photo[:70] + '...' if len(photo) > 70 else photo
                links_html += f"<li><a href='{photo}' target='_blank'>{short_ph}</a></li>"
                if img_data:
                    try:
                        img_data.seek(0)
                        b64_img = base64.b64encode(img_data.read()).decode('utf-8')
                        photos_html += f"<img src='data:image/jpeg;base64,{b64_img}' loading='lazy' alt='original'>"
                        valid_photo_count += 1
                    except:
                        pass
            else:
                links_html += f"<li><span style='color: #7f8c8d;'>[Приватний/Локальний файл] {photo}</span></li>"
        links_html += "</ul>"

        originals_block = ""
        if valid_photo_count > 0:
            originals_block = f"""
            <details>
                <summary>🖼 Оригінали фотографій ({valid_photo_count})</summary>
                <div class="details-content originals-grid">
                    {photos_html}
                </div>
            </details>
            """

        links_block = ""
        if total_links_count > 0:
            links_block = f"""
            <details>
                <summary>🔗 Посилання на фото ({total_links_count})</summary>
                <div class="details-content photo-links">
                    {links_html}
                </div>
            </details>
            """

        html_parts.append(f"""
        <div class="result-card">
            <div class="result-header">
                <h2>{idx}. {title_html}</h2>
                <span class="badge">{source}</span>
                <span class="badge" style="background: #7f8c8d;">ID/User: {id_val}</span>
                <span class="badge" style="background: #95a5a6;">📅 {parsed_at_str}</span>
            </div>

            <div class="info-text">
                <strong>Інфо:</strong> {info}
            </div>

            <div class="faces-row">
                {faces_html}
            </div>

            {links_block}
            {originals_block}
        </div>
        """)

    html_parts.append("</body></html>")

    with codecs.open(report_path, "w", "utf-8") as f:
        f.write("".join(html_parts))

    return report_path


@router.callback_query(SearchFlow.viewing_results, F.data.startswith("page_"))
async def process_pagination(call: CallbackQuery, state: FSMContext):
    data = await state.get_data()
    results = data.get('search_results', [])
    
    if not results:
        await call.answer("Помилка: дані пошуку втрачено.", show_alert=True)
        return
        
    new_idx = int(call.data.split("_")[1])
    
    if new_idx < 0 or new_idx >= len(results):
        await call.answer()
        return
        
    row = results[new_idx]
    caption = generate_result_caption(row, new_idx, len(results))
    media = get_media_for_row(row, caption)
    
    try:
        await call.message.edit_media(
            media=media,
            reply_markup=get_pagination_kb(new_idx, len(results))
        )
    except Exception as e:
        logging.error(f"Pagination edit error: {e}")
        fallback_media = InputMediaPhoto(media=FSInputFile(row['crop_path']), caption=f"⚠️ (Помилка завантаження оригіналу)\n{caption}", parse_mode="HTML")
        try:
            await call.message.edit_media(media=fallback_media, reply_markup=get_pagination_kb(new_idx, len(results)))
        except:
            await call.answer("Не вдалося завантажити це фото.", show_alert=True)
            
    await call.answer()

@router.callback_query(F.data == "close_search")
async def close_search(call: CallbackQuery, state: FSMContext):
    await state.clear()
    try:
        await call.message.delete()
    except Exception as e:
        logging.warning(f"Не вдалося видалити повідомлення (можливо воно застаріле): {e}")
    try:
        await call.answer()
    except:
        pass


def ensure_kasm_chrome():
    """Поднимает ровно один постоянный полноэкранный процесс Chrome под воркер в Kasm."""
    import subprocess
    import time

    # Проверяем, жив ли уже порт CDP
    check_cmd = f"docker exec {KASM_CONTAINER_ID} curl -s -m 2 http://127.0.0.1:9222/json/version"
    res = subprocess.run(check_cmd, shell=True, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
    if res.returncode == 0 and b"webSocketDebuggerUrl" in res.stdout:
        return

    logging.info("🌐 [Kasm] Запуск выделенного постоянного окна Chrome с CDP под пользователем abc...")

    # Снимаем блокировки профиля на случай прошлого падения
    subprocess.run(
        f"docker exec -u abc {KASM_CONTAINER_ID} rm -f {WORKER_DATA_DIR}/Singleton*",
        shell=True,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL
    )

    # Запуск от пользователя abc в развернутом виде (--start-maximized --window-size=1920,1080)
    launch_cmd = (
        f"docker exec -d -u abc {KASM_CONTAINER_ID} "
        f"env HOME=/config DISPLAY=:1 /usr/bin/google-chrome "
        f"--remote-debugging-port=9222 --remote-debugging-address=0.0.0.0 "
        f"--user-data-dir={WORKER_DATA_DIR} "
        f"--start-maximized --window-position=0,0 --window-size=1920,1080 "
        f"--no-first-run --no-default-browser-check "
        f"--disable-session-crashed-bubble --hide-crash-restore-bubble "
        f"--disable-features=InfiniteSessionRestore "
        f"--disable-blink-features=AutomationControlled "
        f"--password-store=basic"
    )
    subprocess.run(launch_cmd, shell=True)
    time.sleep(4)


async def smart_human_scroll(page, steps: int = 8):
    """
    Полноценный активный скролл страницы в выделенном окне Deep Web:
    1. Разворачивает собственное окно контекста через CDP.
    2. Пробуждает все lazy-load изображения (data-src, data-lazy, loading='lazy').
    3. Крутит колесо мыши (mouse.wheel), жмет PageDown и скроллит внутренние контейнеры.
    """
    import random
    import asyncio

    try:
        await page.bring_to_front()
    except Exception:
        pass

    # Принудительно разворачиваем окно этого контекста на весь экран 1920x1080 через CDP
    try:
        cdp = await page.context.new_cdp_session(page)
        win_info = await cdp.send("Browser.getWindowForTarget")
        win_id = win_info.get("windowId")
        if win_id:
            await cdp.send("Browser.setWindowBounds", {
                "windowId": win_id,
                "bounds": {"left": 0, "top": 0, "width": 1920, "height": 1080, "windowState": "normal"}
            })
            try:
                await cdp.send("Browser.setWindowBounds", {
                    "windowId": win_id,
                    "bounds": {"windowState": "maximized"}
                })
            except Exception:
                pass
        await cdp.detach()
    except Exception:
        pass

    try:
        await page.mouse.move(960, 540)
    except Exception:
        pass

    stuck_count = 0
    last_pos = -1

    for step in range(steps):
        delta = random.randint(750, 1150)

        try:
            await page.mouse.wheel(0, delta)
        except Exception:
            pass

        state = await page.evaluate("""(delta) => {
            const lazyAttrs = ['data-src', 'data-lazy-src', 'data-original', 'data-lazy', 'data-url', 'data-hi-res-src'];
            document.querySelectorAll('img, source').forEach(el => {
                if (el.getAttribute('loading') === 'lazy') {
                    el.setAttribute('loading', 'eager');
                }
                for (const attr of lazyAttrs) {
                    const val = el.getAttribute(attr);
                    if (val && val.startsWith('http') && (!el.src || el.src.startsWith('data:') || el.src.includes('placeholder') || el.src.includes('blank'))) {
                        el.src = val;
                        break;
                    }
                }
            });

            window.scrollBy({ top: delta, left: 0, behavior: 'smooth' });

            let innerScrolled = false;
            const candidates = document.querySelectorAll('main, [role="main"], .content, .scroll-container, div, section');
            for (const el of candidates) {
                if (el.scrollHeight > el.clientHeight + 150) {
                    const style = window.getComputedStyle(el);
                    if (style.overflowY === 'auto' || style.overflowY === 'scroll' || style.overflow === 'auto' || style.overflow === 'scroll') {
                        const prev = el.scrollTop;
                        el.scrollTop += delta;
                        if (el.scrollTop !== prev) innerScrolled = true;
                    }
                }
            }

            const doc = document.scrollingElement || document.documentElement || document.body;
            const currentPos = window.scrollY || doc.scrollTop || 0;
            const maxPos = (doc.scrollHeight || 0) - window.innerHeight;
            return {
                pos: Math.round(currentPos),
                max: Math.round(maxPos),
                innerScrolled: innerScrolled
            };
        }""", delta)

        if state and state.get("pos", 0) == last_pos and not state.get("innerScrolled"):
            try:
                await page.keyboard.press("PageDown")
            except Exception:
                pass

        await asyncio.sleep(random.uniform(0.55, 0.85))

        if state:
            cur_pos = state.get("pos", 0)
            max_pos = state.get("max", 0)
            if cur_pos == last_pos and not state.get("innerScrolled"):
                stuck_count += 1
                if stuck_count >= 2:
                    break
            elif max_pos > 0 and cur_pos >= max_pos - 20 and step >= 2:
                try:
                    await page.mouse.wheel(0, -300)
                    await asyncio.sleep(0.25)
                    await page.mouse.wheel(0, 500)
                    await asyncio.sleep(0.4)
                except Exception:
                    pass
                break
            else:
                stuck_count = 0
            last_pos = cur_pos

    try:
        await page.evaluate("window.scrollTo({ top: 0, behavior: 'instant' });")
        await asyncio.sleep(0.2)
    except Exception:
        pass


async def ig_fetch_image_bytes(page, img_url: str) -> bytes:
    """Скачивание картинки через контекст вкладки с жёстким таймаутом AbortController + asyncio.wait_for."""
    b64_data = await asyncio.wait_for(
        page.evaluate('''async (url) => {
            const controller = new AbortController();
            const timer = setTimeout(() => controller.abort(), 12000);
            try {
                const response = await fetch(url, { signal: controller.signal });
                if (!response.ok) throw new Error(`Fetch failed: ${response.status}`);
                const blob = await response.blob();
                return await new Promise((resolve, reject) => {
                    const reader = new FileReader();
                    reader.onloadend = () => resolve(reader.result.split(',')[1]);
                    reader.onerror = reject;
                    reader.readAsDataURL(blob);
                });
            } finally {
                clearTimeout(timer);
            }
        }''', img_url),
        timeout=15.0
    )
    return base64.b64decode(b64_data)


async def ig_extract_profile_meta(page) -> dict:
    """Точний збір метаданих профілю Instagram: коректно розділяє відображуване ім'я та опис (Bio)."""
    return await page.evaluate(r'''() => {
        const res = {
            username: "",
            full_name: "",
            bio: "",
            external_url: "",
            avatar_url: "",
            posts_count_num: 0,
            raw_info: ""
        };

        // 1. Username
        const cleanPath = window.location.pathname.replace(/^\/+|\/+$/g, '');
        const pathParts = cleanPath.split('/');
        if (pathParts.length > 0 && !['p', 'stories', 'reels', 'explore', 'direct', 'accounts'].includes(pathParts[0].toLowerCase())) {
            res.username = pathParts[0];
        }
        const h2 = document.querySelector('header h2, main h2');
        if (h2 && h2.innerText) res.username = h2.innerText.trim();

        const header = document.querySelector('header') || document.querySelector('main');

        // 2. Аватар
        if (header) {
            const img = header.querySelector('img');
            if (img && img.src) res.avatar_url = img.src;
        }

        // 3. Кількість постів
        const statElements = Array.from(document.querySelectorAll('header ul li, header a, header span, main ul li'));
        for (const el of statElements) {
            const txt = el.innerText ? el.innerText.trim() : '';
            if (/\bposts?\b|\bдопис|\bпубликац/i.test(txt)) {
                const match = txt.match(/([\d,.\s]+)/);
                if (match) {
                    res.posts_count_num = parseInt(match[1].replace(/[\s,.]/g, '')) || 0;
                    break;
                }
            }
        }

        // 4. Роздільний збір Імені та Опису (Bio)
        if (header) {
            const ul = header.querySelector('ul');
            let infoContainer = null;
            if (ul && ul.parentElement) {
                infoContainer = ul.nextElementSibling || ul.parentElement.querySelector('div:not(:has(ul))') || ul.parentElement;
            }
            if (!infoContainer) infoContainer = header;

            const extLink = infoContainer.querySelector('a[target="_blank"][rel*="nofollow"], a[href*="l.instagram.com"], a[href*="threads.net"]');
            if (extLink) {
                res.external_url = extLink.innerText.trim() || extLink.href;
            }

            const candidateElements = Array.from(infoContainer.querySelectorAll('span, h1, div[dir="auto"]')).filter(el => {
                if (el.closest('ul') || el.closest('button') || el.closest('nav') || el.querySelector('img') || el.querySelector('svg')) return false;
                const txt = el.innerText ? el.innerText.trim() : '';
                if (!txt || txt.length < 2) return false;
                if (txt === res.username) return false;
                if (/^\d+\s*(posts?|followers?|following|підпис|допис)/i.test(txt)) return false;
                const low = txt.toLowerCase();
                if (['follow', 'following', 'message', 'edit profile', 'share profile', 'підписатися', 'стежити', 'повідомлення'].includes(low)) return false;
                return true;
            });

            const distinctTexts = [];
            for (const el of candidateElements) {
                const t = el.innerText.trim();
                if (!distinctTexts.some(prev => prev.includes(t) || t.includes(prev))) {
                    distinctTexts.push(t);
                }
            }

            if (distinctTexts.length > 0) {
                res.full_name = distinctTexts[0];
            }
            if (distinctTexts.length > 1) {
                const bioParts = distinctTexts.slice(1).filter(t => t !== res.external_url && !t.startsWith('http'));
                if (bioParts.length > 0) {
                    res.bio = bioParts.join(' | ');
                }
            }
        }

        // Fallback через OpenGraph
        if (!res.full_name) {
            const ogTitle = document.querySelector('meta[property="og:title"]')?.getAttribute('content') || document.title || '';
            const m = ogTitle.match(/^(.*?)\s*(?:\(|•|-)\s*@?([A-Za-z0-9_.-]+)/);
            if (m && !m[1].toLowerCase().includes('instagram')) {
                res.full_name = m[1].trim();
            }
        }

        // Fallback для Bio через JSON-LD
        if (!res.bio) {
            const ldScripts = Array.from(document.querySelectorAll('script[type="application/ld+json"]'));
            for (const script of ldScripts) {
                try {
                    const data = JSON.parse(script.innerText);
                    const target = Array.isArray(data) ? data[0] : data;
                    if (target && target.description) {
                        res.bio = target.description.trim();
                        break;
                    }
                } catch(e) {}
            }
        }

        const parts = [];
        if (res.full_name) parts.push(res.full_name);
        if (res.username) parts.push("@" + res.username);
        if (res.bio) parts.push(res.bio);
        if (res.external_url) parts.push(res.external_url);
        parts.push("Instagram");
        res.raw_info = parts.join(" | ");

        return res;
    }''')


async def ig_collect_posts(page, max_target: int = 50) -> list:
    """Сбор фото-постов из сетки профиля (до 50 штук, игнорируя Reels)."""
    collected = []
    seen = set()
    attempts = 0
    stuck_counter = 0

    while len(collected) < max_target and attempts < 35:
        batch = await page.evaluate('''() => {
            const items = [];
            const links = Array.from(document.querySelectorAll('main a[href*="/p/"]'));
            for (const a of links) {
                const href = a.getAttribute('href');
                if (!href) continue;
                const match = href.match(/\\/p\\/([^\\/]+)/);
                const shortcode = match ? match[1] : null;
                if (!shortcode) continue;

                const isVideo = a.querySelector('svg[aria-label*="Clip"], svg[aria-label*="Video"], svg[aria-label*="Reels"]');
                const img = a.querySelector('img');
                if (!img || !img.src) continue;

                let bestSrc = img.src;
                const srcset = img.getAttribute('srcset');
                if (srcset) {
                    const parts = srcset.split(',').map(s => s.trim().split(' '));
                    parts.sort((x, y) => (parseInt(y[1]) || 0) - (parseInt(x[1]) || 0));
                    if (parts.length > 0 && parts[0][0]) bestSrc = parts[0][0];
                }

                items.push({
                    shortcode: shortcode,
                    post_url: 'https://www.instagram.com/p/' + shortcode + '/',
                    img_url: bestSrc,
                    is_video: !!isVideo
                });
            }
            return items;
        }''')

        prev_len = len(collected)
        for item in batch:
            if item["shortcode"] not in seen and not item.get("is_video"):
                seen.add(item["shortcode"])
                collected.append(item)
                if len(collected) >= max_target:
                    break

        if len(collected) == prev_len:
            stuck_counter += 1
            if stuck_counter >= 3:
                break
        else:
            stuck_counter = 0

        await page.mouse.wheel(0, 1600)
        await page.wait_for_timeout(1000)
        attempts += 1

    return collected[:max_target]


async def ig_scroll_all_users_modal(page, keyword: str) -> set:
    """Вивантаження всіх користувачів із модального вікна з прямим скролом внутрішнього контейнера."""
    await page.evaluate("window.scrollTo(0, 0);")
    await page.wait_for_timeout(800)

    # Клікаємо на посилання followers або following (незалежно від мови)
    clicked = await page.evaluate('''(kw) => {
        const header = document.querySelector('header');
        if (!header) return false;
        const links = Array.from(header.querySelectorAll('a'));
        for (const a of links) {
            const href = (a.getAttribute('href') || '').toLowerCase();
            const text = (a.innerText || '').toLowerCase();
            if (href.includes('/' + kw) || text.includes(kw)) {
                a.click();
                return true;
            }
        }
        return false;
    }''', keyword)

    if not clicked:
        return set()

    try:
        dialog = page.locator('div[role="dialog"]')
        await dialog.wait_for(state="visible", timeout=7000)
    except Exception:
        return set()

    await page.wait_for_timeout(1500)

    # Фокусуємо курсор всередині модального вікна
    box = await dialog.bounding_box()
    if box:
        await page.mouse.move(box["x"] + box["width"] / 2, box["y"] + box["height"] / 2)

    users_found = set()
    stuck_counter = 0

    for scroll_step in range(600):
        # 1. Знаходимо внутрішній контейнер, скролимо його до дна і збираємо поточні лінки
        res = await page.evaluate('''() => {
            const dialog = document.querySelector('div[role="dialog"]');
            if (!dialog) return { users: [], scrolled: false };

            // Пошук внутрішнього скрол-контейнера Instagram
            let scrollable = null;
            const divs = Array.from(dialog.querySelectorAll('div'));
            for (const d of divs) {
                const style = window.getComputedStyle(d);
                if ((style.overflowY === 'auto' || style.overflowY === 'scroll') && d.scrollHeight > d.clientHeight) {
                    scrollable = d;
                    break;
                }
            }
            if (!scrollable) {
                scrollable = divs.find(d => d.scrollHeight > d.clientHeight);
            }

            // Прямий скрол внутрішнього блоку до кінця
            if (scrollable) {
                scrollable.scrollTop = scrollable.scrollHeight;
            }

            // Примусово прокручуємо останній елемент у видиму зону
            const links = Array.from(dialog.querySelectorAll('a[role="link"]'));
            if (links.length > 0) {
                links[links.length - 1].scrollIntoView({ block: 'end', behavior: 'instant' });
            }

            const users = [];
            for (const a of links) {
                const u = a.innerText.trim();
                if (u && !u.includes('\\n') && !u.includes(' ') && u.length <= 30) {
                    users.push(u);
                }
            }

            return { users: users, scrolled: !!scrollable };
        }''')

        batch = res.get("users", [])
        prev_count = len(users_found)
        for u in batch:
            users_found.add(u)

        # 2. Додатковий фізичний скрол через колесо миші по центру діалогу
        if box:
            await page.mouse.wheel(0, 1200)

        # 3. Перевірка застрягання на місці
        if len(users_found) == prev_count:
            stuck_counter += 1

            # Якщо список завмер — робимо підсмикування вгору і назад вниз для спрацьовування тригера завантаження
            if stuck_counter in [2, 4]:
                await page.evaluate('''() => {
                    const dialog = document.querySelector('div[role="dialog"]');
                    if (!dialog) return;
                    const divs = dialog.querySelectorAll('div');
                    for (const d of divs) {
                        if (d.scrollHeight > d.clientHeight) {
                            d.scrollTop -= 350;
                            setTimeout(() => { d.scrollTop = d.scrollHeight; }, 150);
                            break;
                        }
                    }
                }''')
                await page.wait_for_timeout(600)

            if stuck_counter >= 6:
                break
        else:
            stuck_counter = 0

        # Пауза для запиту до API Instagram та підвантаження нових рядків
        await page.wait_for_timeout(1000)

    # Закриваємо модалку після повного збору
    await page.keyboard.press("Escape")
    await page.wait_for_timeout(600)
    return users_found


def ig_filter_best_angles(faces_list: list, sim_threshold: float = 0.48, max_per_cluster: int = 3) -> list:
    """
    Кластеризує обличчя профілю за персонами (поріг 0.48 для AdaFace).
    Для кожної людини залишає щонайбільше max_per_cluster найякісніших ракурсів.
    Усі дублікати та відкинуті кропи негайно видаляє з диска.
    """
    if not faces_list:
        return []
    import numpy as np

    # Сортуємо від найвищої якості до найнижчої
    faces_list.sort(key=lambda x: x.get("quality", 0), reverse=True)

    clusters = []
    unselected = []

    for candidate in faces_list:
        cand_emb = np.array(candidate["embedding"], dtype=np.float32)
        matched_cluster = None

        for cluster in clusters:
            center_emb = np.array(cluster[0]["embedding"], dtype=np.float32)
            sim = float(np.dot(cand_emb, center_emb))
            if sim >= sim_threshold:
                matched_cluster = cluster
                break

        if matched_cluster is not None:
            if len(matched_cluster) < max_per_cluster:
                # Відсікаємо практично ідентичні фото (наприклад, серійна зйомка або різний ресайз)
                is_duplicate_angle = False
                for existing in matched_cluster:
                    ex_emb = np.array(existing["embedding"], dtype=np.float32)
                    if float(np.dot(cand_emb, ex_emb)) >= 0.75:
                        is_duplicate_angle = True
                        break
                if not is_duplicate_angle:
                    matched_cluster.append(candidate)
                else:
                    unselected.append(candidate)
            else:
                unselected.append(candidate)
        else:
            clusters.append([candidate])

    selected = []
    for cluster in clusters:
        selected.extend(cluster)

    # Видаляємо з диска кропи, які не пройшли відбір
    for dropped in unselected:
        cpath = dropped.get("crop_path")
        if cpath and os.path.exists(cpath):
            try:
                os.remove(cpath)
            except OSError:
                pass

    return selected


async def fbig_noproxy_worker():
    """FB/IG воркер через CDP — с жёсткими таймаутами на каждый шаг и авто-восстановлением зависшего Chrome."""
    from core import get_engine_pool
    import numpy as np
    import aiohttp
    import uuid
    import os
    import time

    logging.info("🚀 FB/IG воркер (CDP mode) запущено.")
    img_headers = {
        'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 '
                      '(KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36',
        'Accept': 'image/avif,image/webp,image/apng,image/*,*/*;q=0.8'
    }

    def _to_numpy_vector(raw_vec) -> np.ndarray:
        if hasattr(raw_vec, 'to_numpy'):
            return raw_vec.to_numpy().astype(np.float32)
        elif hasattr(raw_vec, '__iter__'):
            return np.asarray(list(raw_vec), dtype=np.float32)
        return np.asarray(raw_vec, dtype=np.float32)

    current_mode = "ALL"
    mode_start_time = time.time()
    consecutive_cdp_hangs = 0

    while True:
        await fbig_noproxy_active_event.wait()

        if not await ensure_kasm_cdp_bridge_async():
            logging.error("❌ Kasm CDP недоступний. Ждём 15 сек...")
            await asyncio.sleep(15)
            continue

        cdp_url = get_kasm_cdp_url()
        logging.info(f"✅ Підключаємося до бойового Chrome Kasm: {cdp_url}")

        try:
            async with async_playwright() as p:
                browser = await asyncio.wait_for(p.chromium.connect_over_cdp(cdp_url), timeout=20.0)
                context = browser.contexts[0]
                pool = get_engine_pool()

                # Закрываем зависшие лишние вкладки от предыдущих циклов (не трогая первую основную вкладку пользователя)
                try:
                    existing_pages = context.pages
                    if len(existing_pages) > 1:
                        logging.info(f"🧹 [FB/IG Worker] Закрываем {len(existing_pages) - 1} лишних вкладок в Chrome...")
                        for stale_page in existing_pages[1:]:
                            try:
                                await asyncio.wait_for(stale_page.close(), timeout=5.0)
                            except Exception:
                                pass
                except Exception:
                    pass

                async with aiohttp.ClientSession(headers=img_headers) as http_session:
                    while fbig_noproxy_active_event.is_set():
                        elapsed = time.time() - mode_start_time
                        if current_mode == "ALL" and elapsed >= 3600:
                            current_mode = "IG_ONLY"
                            mode_start_time = time.time()
                            logging.info("🔄 [FB/IG Worker] Таймер: Перехід в режим ТІЛЬКИ INSTAGRAM (на 2 години). Facebook пропускається.")
                        elif current_mode == "IG_ONLY" and elapsed >= 7200:
                            current_mode = "ALL"
                            mode_start_time = time.time()
                            logging.info("🔄 [FB/IG Worker] Таймер: Перехід в режим ALL (на 1 годину). Обробляються FB та IG.")

                        if not await ensure_kasm_cdp_bridge_async():
                            break

                        tasks = await db.get_fbig_noproxy_batch(1, ig_only=(current_mode == "IG_ONLY"))
                        if not tasks:
                            await db.balance_fbig_queues()
                            await asyncio.sleep(5)
                            continue

                        current_url = tasks[0]
                        is_facebook = ("facebook.com" in current_url.lower()
                                       or "fb.com" in current_url.lower())
                        platform_tag = "facebook" if is_facebook else "instagram"

                        logging.info(f"▶️ [{platform_tag.upper()}] Взято в работу: {current_url}")
                        page = None

                        async def _process_one_profile():
                            nonlocal page
                            page = await asyncio.wait_for(context.new_page(), timeout=15.0)
                            page.set_default_timeout(20000)
                            page.set_default_navigation_timeout(35000)

                            await page.goto(current_url, wait_until="domcontentloaded", timeout=35000)
                            await page.wait_for_timeout(2500)

                            if "accounts/login" in page.url or "login.php" in page.url:
                                logging.warning(f"⚠️ Сесія злетіла: {current_url}")
                                await db.update_fbig_noproxy_status(current_url, 'error')
                                return

                            if is_facebook and not is_same_fb_target(current_url, page.url):
                                logging.warning(f"🛑 FB redirect {current_url} → {page.url}")
                                await db.update_fbig_noproxy_status(current_url, 'completed')
                                return

                            body_text = await asyncio.wait_for(page.inner_text("body"), timeout=10.0) if await page.query_selector("body") else ""
                            if is_facebook and ("Цей вміст зараз недоступний" in body_text
                                                or "This content isn't available" in body_text):
                                await db.update_fbig_noproxy_status(current_url, 'completed')
                                return

                            photo_targets = []
                            meta = {}

                            if is_facebook:
                                meta = await asyncio.wait_for(fb_extract_profile_meta(page, current_url), timeout=20.0)
                                uname_display = meta.get("full_name") or "FB_User"
                                if meta.get("avatar_url"):
                                    photo_targets.append({"url": meta["avatar_url"],
                                                          "prefix": f"fb_{uuid.uuid4().hex[:6]}_av"})
                                if meta.get("cover_url"):
                                    photo_targets.append({"url": meta["cover_url"],
                                                          "prefix": f"fb_{uuid.uuid4().hex[:6]}_cv"})
                                fb_photos = await asyncio.wait_for(fb_collect_photos(page, current_url, max_target=50), timeout=45.0)
                                for idx, fp in enumerate(fb_photos, 1):
                                    photo_targets.append({"url": fp["img_url"],
                                                          "prefix": f"fb_{uuid.uuid4().hex[:6]}_p{idx}"})
                            else:
                                meta = await asyncio.wait_for(ig_extract_profile_meta(page), timeout=20.0)
                                username = meta.get("username")
                                if not username or username.lower() in ["accounts", "login"]:
                                    await db.update_fbig_noproxy_status(current_url, 'error')
                                    return
                                uname_display = f"@{username}"
                                if meta.get("avatar_url"):
                                    photo_targets.append({"url": meta["avatar_url"],
                                                          "prefix": f"ig_{username}_av"})
                                target_posts = min(meta.get("posts_count_num") or 50, 50)
                                posts = await asyncio.wait_for(ig_collect_posts(page, max_target=target_posts), timeout=50.0)
                                for idx, post in enumerate(posts, 1):
                                    photo_targets.append({
                                        "url": post["img_url"],
                                        "prefix": f"ig_{username}_p{idx}_{post['shortcode']}"
                                    })

                            logging.info(f"📸 [{platform_tag.upper()}] {uname_display}: знайдено {len(photo_targets)} фото. Починаємо обробку...")

                            raw_faces = []
                            proc_sem = asyncio.Semaphore(6)

                            async def dl_and_extract(ti):
                                img_url = ti["url"]
                                prefix = ti["prefix"]
                                img_bytes = None
                                async with proc_sem:
                                    try:
                                        async with http_session.get(img_url, timeout=aiohttp.ClientTimeout(total=12, connect=4)) as resp:
                                            if resp.status == 200:
                                                b = await resp.read()
                                                if len(b) > 800:
                                                    img_bytes = b
                                    except Exception as ex_net:
                                        logging.debug(f"Network error для {img_url[:60]}: {ex_net}")

                                    if not img_bytes:
                                        try:
                                            img_bytes = await ig_fetch_image_bytes(page, img_url)
                                        except Exception as ex_fetch:
                                            logging.debug(f"Browser fetch error для {img_url[:60]}: {ex_fetch}")

                                    if not img_bytes:
                                        return

                                    try:
                                        faces = await pool.extract_faces(img_bytes, CROPS_DIR, prefix, timeout=30.0)
                                        for f in faces:
                                            f["photo_url"] = img_url
                                            raw_faces.append(f)
                                    except Exception as ex:
                                        logging.error(f"❌ infer {prefix}: {ex}")

                            if photo_targets:
                                await asyncio.wait_for(
                                    asyncio.gather(*[dl_and_extract(t) for t in photo_targets], return_exceptions=True),
                                    timeout=90.0
                                )

                            unique_faces = ig_filter_best_angles(raw_faces, sim_threshold=0.48, max_per_cluster=3)

                            async with db.pool.acquire() as conn:
                                existing_db_faces = await conn.fetch(
                                    "SELECT id, embedding, quality_score, crop_path "
                                    "FROM faces WHERE page_url = $1;", current_url)
                            db_records = [dict(r) for r in existing_db_faces]
                            saved_count = 0
                            updated_count = 0

                            for face in unique_faces:
                                cand_emb = _to_numpy_vector(face["embedding"])
                                matched = None
                                for ex in db_records:
                                    ex_emb = _to_numpy_vector(ex["embedding"])
                                    if float(np.dot(cand_emb, ex_emb)) >= 0.48:
                                        matched = ex
                                        break
                                if matched:
                                    if face["quality"] > matched["quality_score"]:
                                        old_crop = matched["crop_path"]
                                        async with db.pool.acquire() as conn:
                                            await conn.execute(
                                                "UPDATE faces SET embedding=$1, quality_score=$2, crop_path=$3, "
                                                "photo_url=$4, universal_info=$5, parsed_at=NOW() WHERE id=$6;",
                                                face["embedding"], face["quality"], face["crop_path"],
                                                face["photo_url"], meta.get("raw_info", ""), matched["id"])
                                        if old_crop != face["crop_path"] and os.path.exists(old_crop):
                                            try:
                                                os.remove(old_crop)
                                            except OSError:
                                                pass
                                        matched["quality_score"] = face["quality"]
                                        matched["crop_path"] = face["crop_path"]
                                        matched["embedding"] = face["embedding"]
                                        updated_count += 1
                                    else:
                                        if face.get("crop_path") and os.path.exists(face["crop_path"]):
                                            try:
                                                os.remove(face["crop_path"])
                                            except OSError:
                                                pass
                                else:
                                    await db.process_face(
                                        source_id=None, source=platform_tag, face_data=face,
                                        photo_url=face["photo_url"], page_url=current_url,
                                        universal_info=meta.get("raw_info", ""))
                                    db_records.append({"embedding": face["embedding"],
                                                       "quality_score": face["quality"],
                                                       "crop_path": face["crop_path"],
                                                       "id": None})
                                    saved_count += 1

                            logging.info(
                                f"✅ [{platform_tag.upper()}] {uname_display} | "
                                f"Оброблено фото: {len(photo_targets)} | "
                                f"Знайдено облич: {len(raw_faces)} (унікальних ракурсів: {len(unique_faces)}) | "
                                f"ДОДАНО В БД: +{saved_count} нових | "
                                f"Оновлено: ~{updated_count}"
                            )
                            await db.update_fbig_noproxy_status(current_url, 'completed')

                        try:
                            # Жёсткий общий лимит 180 секунд на один профиль
                            await asyncio.wait_for(_process_one_profile(), timeout=180.0)
                            consecutive_cdp_hangs = 0
                        except asyncio.TimeoutError:
                            consecutive_cdp_hangs += 1
                            logging.error(
                                f"⏰ [{platform_tag.upper()}] ТАЙМАУТ 180с на {current_url} "
                                f"(зависаний подряд: {consecutive_cdp_hangs}). Возвращаем в очередь и сбрасываем CDP..."
                            )
                            await db.update_fbig_noproxy_status(current_url, 'pending')
                            if consecutive_cdp_hangs >= 2:
                                await recover_frozen_kasm_chrome()
                                consecutive_cdp_hangs = 0
                            break  # Переподключаем connect_over_cdp заново
                        except Exception as page_ex:
                            logging.error(f"❌ [{platform_tag.upper()}] {current_url}: {page_ex}", exc_info=True)
                            await db.update_fbig_noproxy_status(current_url, 'error')
                            if "Target closed" in str(page_ex) or "Browser closed" in str(page_ex) or "Session closed" in str(page_ex):
                                break
                        finally:
                            if page is not None:
                                try:
                                    await asyncio.wait_for(page.close(), timeout=8.0)
                                except Exception:
                                    pass

                        await asyncio.sleep(2)

        except Exception as e:
            logging.error(f"⚠️ [FB/IG Worker CDP]: {e}", exc_info=True)
            consecutive_cdp_hangs += 1
            if consecutive_cdp_hangs >= 2:
                await recover_frozen_kasm_chrome()
                consecutive_cdp_hangs = 0
            await asyncio.sleep(5)


# --- ТЕЛЕГРАМ: ПЕРЕГЛЯД ТА ВИДАЛЕННЯ КАНАЛІВ ---
@router.callback_query(F.data == "tg_list_channels")
async def tg_list_channels(callback: CallbackQuery):
    if callback.from_user.id not in ADMIN_IDS: return
    
    channels = await db.get_all_tg_channels()
    if not channels:
        await callback.message.answer("🤷 Жодного каналу не додано на моніторинг.")
        await callback.answer()
        return
    
    text = "📋 <b>Канали на моніторингу:</b>\n\n"
    messages_to_send = []
    
    for i, record in enumerate(channels, 1):
        link = record['channel_link']
        last_id = record['last_msg_id']
        is_done = record['is_initial_done']
        
        if not is_done:
            if last_id == 0:
                status = "🔄 <i>Чекає старту первинного збору...</i>"
            else:
                status = f"⏳ <b>В ПРОЦЕСІ ЗБОРУ</b> <i>(Дійшов до ID: {last_id}...)</i>"
        else:
            status = f"✅ <b>ЗБІР ЗАВЕРШЕНО.</b> <i>На нічному моніторингу (Останній ID: {last_id})</i>"
            
        record_text = f"<b>{i}.</b> {link}\n{status}\n\n"
        
        # Если добавление новой записи превысит лимит, сохраняем текущий кусок и начинаем новый
        if len(text) + len(record_text) > 4000:
            messages_to_send.append(text)
            text = "" # Сбрасываем для следующего сообщения
            
        text += record_text
        
    # Добавляем остаток текста
    if text:
        messages_to_send.append(text)
        
    # Отправляем все собранные куски (в них HTML теги точно не разорваны)
    for msg_chunk in messages_to_send:
        await callback.message.answer(msg_chunk, parse_mode="HTML", disable_web_page_preview=True)
        
    await callback.answer()

@router.callback_query(F.data == "tg_remove_start")
async def tg_remove_start(callback: CallbackQuery, state: FSMContext):
    if callback.from_user.id not in ADMIN_IDS: return
    await state.set_state(ManageStates.tg_remove_monitor)
    await callback.message.answer("🗑 <b>Видалення каналу</b>\nНадішліть точне посилання на канал, який потрібно видалити з бази моніторингу:", parse_mode="HTML")
    await callback.answer()

@router.message(ManageStates.tg_remove_monitor)
async def process_tg_remove(message: Message, state: FSMContext):
    link = message.text.strip()
    
    success = await db.remove_tg_channel(link)
    
    if success:
        await message.answer(f"✅ Канал <b>{link}</b> успішно видалено з моніторингу.", parse_mode="HTML", disable_web_page_preview=True)
    else:
        await message.answer(f"❌ Канал <b>{link}</b> не знайдено в базі. Перевірте правильність посилання.", parse_mode="HTML", disable_web_page_preview=True)
        
    await state.clear()


@router.callback_query(F.data == "tg_menu")
async def show_tg_menu(callback: CallbackQuery):
    if callback.from_user.id not in ADMIN_IDS: return
    await callback.message.edit_text("📱 <b>Telegram Харвестер</b>\n\nОберіть потрібну дію:", reply_markup=get_tg_keyboard(), parse_mode="HTML")

# --- ТЕЛЕГРАМ: АВТОРИЗАЦІЯ ---
@router.callback_query(F.data == "tg_auth_start")
async def tg_auth_start(callback: CallbackQuery, state: FSMContext):
    if callback.from_user.id not in ADMIN_IDS: return
    await state.set_state(ManageStates.tg_auth_phone)
    await callback.message.answer("Введіть номер телефону для авторизації сесії (у форматі +380...):")
    await callback.answer()

@router.message(ManageStates.tg_auth_phone)
async def process_tg_phone(message: Message, state: FSMContext):
    phone = message.text.strip()
    
    if not TG_API_ID or not TG_API_HASH:
        await message.answer("❌ Помилка: В .env не налаштовано TG_API_ID та TG_API_HASH.")
        await state.clear()
        return

    client = TelegramClient(StringSession(), int(TG_API_ID), str(TG_API_HASH))
    await client.connect()
    
    try:
        send_code_info = await client.send_code_request(phone)
        tg_auth_flows[message.from_user.id] = {
            "client": client,
            "phone": phone,
            "phone_code_hash": send_code_info.phone_code_hash
        }
        await state.set_state(ManageStates.tg_auth_code)
        await message.answer("Код відправлено у ваш Telegram! Будь ласка, введіть його:")
    except Exception as e:
        await message.answer(f"❌ Помилка відправки коду: {e}")
        await client.disconnect()
        if message.from_user.id in tg_auth_flows:
            del tg_auth_flows[message.from_user.id]
        await state.clear()

@router.message(ManageStates.tg_auth_code)
async def process_tg_code(message: Message, state: FSMContext):
    code = message.text.strip()
    user_id = message.from_user.id
    if user_id not in tg_auth_flows:
        await message.answer("❌ Сесію не знайдено або вона перервалася. Спробуйте ще раз.")
        await state.clear()
        return
        
    flow = tg_auth_flows[user_id]
    client = flow["client"]
    phone = flow["phone"]
    
    try:
        await client.sign_in(phone=phone, code=code, phone_code_hash=flow["phone_code_hash"])
        session_str = client.session.save()
        await db.save_tg_session(phone, session_str)
        await message.answer("✅ Авторизація успішна! Сесію збережено назавжди.")
        await state.clear()
    except SessionPasswordNeededError:
        await state.set_state(ManageStates.tg_auth_password)
        await message.answer("🔐 У вас встановлено двофакторну автентифікацію (2FA).\nВведіть ваш хмарний пароль:")
        return
    except Exception as e:
        await message.answer(f"❌ Помилка при вводі коду: {e}")
        await state.clear()
    
    await client.disconnect()
    if user_id in tg_auth_flows:
        del tg_auth_flows[user_id]

@router.message(ManageStates.tg_auth_password)
async def process_tg_password(message: Message, state: FSMContext):
    password = message.text.strip()
    user_id = message.from_user.id
    
    if user_id not in tg_auth_flows:
        await message.answer("❌ З'єднання було втрачено. Спробуйте почати спочатку.")
        await state.clear()
        return
        
    flow = tg_auth_flows[user_id]
    client = flow["client"]
    phone = flow["phone"]
    
    try:
        await client.sign_in(password=password)
        session_str = client.session.save()
        await db.save_tg_session(phone, session_str)
        await message.answer("✅ Авторизація 2FA успішна! Сесію збережено назавжди.")
    except Exception as e:
        await message.answer(f"❌ Помилка паролю 2FA: {e}")
    finally:
        await client.disconnect()
        if user_id in tg_auth_flows:
            del tg_auth_flows[user_id]
        await state.clear()

# --- ТЕЛЕГРАМ: ДОДАВАННЯ НА МОНІТОРИНГ ---
@router.callback_query(F.data == "tg_monitor_start")
async def tg_monitor_start(callback: CallbackQuery, state: FSMContext):
    if callback.from_user.id not in ADMIN_IDS: return
    await state.set_state(ManageStates.tg_add_monitor)
    await callback.message.answer("Надішліть посилання на Telegram-канал для моніторингу (наприклад: https://t.me/novyna):")
    await callback.answer()

@router.message(ManageStates.tg_add_monitor)
async def process_tg_monitor(message: Message, state: FSMContext):
    link = message.text.strip()
    if not link.startswith("http"):
        await message.answer("❌ Введіть валідне посилання.")
        return
        
    await db.add_tg_channel(link)
    await message.answer("✅ Канал додано! Перший повний парсинг почнеться у фоні найближчим часом. Далі він буде моніторитись щоночі о 24:00.")
    await state.clear()

# --- ТЕЛЕГРАМ: РАЗОВИЙ ПАРСИНГ ---
@router.callback_query(F.data == "tg_onetime_start")
async def tg_onetime_start(callback: CallbackQuery, state: FSMContext):
    if callback.from_user.id not in ADMIN_IDS: return
    await state.set_state(ManageStates.tg_one_time)
    await callback.message.answer("Надішліть посилання на пост (https://t.me/channel/123) АБО на весь канал (https://t.me/channel) для разового збору:")
    await callback.answer()

@router.message(ManageStates.tg_one_time)
async def process_tg_onetime(message: Message, state: FSMContext):
    link = message.text.strip()
    await state.clear()
    
    session_str = await db.get_tg_session()
    if not session_str:
        await message.answer("❌ Немає жодної авторизованої сесії Telegram. Додайте її спочатку.")
        return
        
    msg_ui = await message.answer("⏳ Запускаю разовий парсинг Telegram...")
    
    asyncio.create_task(run_tg_parser(session_str, link, is_onetime=True, message_obj=msg_ui))


async def run_tg_parser(session_str: str, entity_link: str, min_id: int = 0, is_onetime: bool = False, is_initial_scan: bool = False, message_obj: Message = None):
    from core import get_engine_pool
    import asyncio
    
    pool = get_engine_pool()

    async with tg_client_lock:
        channel_title = entity_link
        client = TelegramClient(StringSession(session_str), TG_API_ID, TG_API_HASH)
        faces_saved = 0
        highest_id = min_id
        processed_msgs = 0
        total_messages = 0
        
        try:
            await client.connect()
            is_single_post = bool(re.search(r'/\d+$', entity_link))
            
            entity = None
            if is_single_post:
                parts = entity_link.rstrip('/').split('/')
                channel_name = parts[-2]
                post_id = int(parts[-1])
                entity = await client.get_entity(channel_name)
                single_msg = await client.get_messages(entity, ids=post_id)
                
                async def single_msg_gen():
                    if single_msg:
                        yield single_msg
                        
                messages = single_msg_gen()
                total_messages = 1 if single_msg else 0
            else:
                entity = await client.get_entity(entity_link)
                history = await client.get_messages(entity, limit=0)
                total_messages = history.total
                messages = client.iter_messages(entity, min_id=min_id, reverse=True)

            if hasattr(entity, 'title'):
                channel_title = entity.title

            logging.info(f"▶️ [TG] Початок парсингу {channel_title} ({entity_link}). Всього повідомлень: {total_messages}, Min ID: {min_id}")
            is_public = bool(getattr(entity, 'username', None))
            
            # --- СТВОРЮЄМО ОЧЕРЕД ТА ВОРКЕРИ ---
            queue = asyncio.Queue(maxsize=15)
            
            async def photo_consumer():
                nonlocal faces_saved
                while True:
                    msg = await queue.get()
                    if msg is None:  # Сигнал зупинки
                        queue.task_done()
                        break
                        
                    try:
                        if is_public:
                            post_link = f"https://t.me/{entity.username}/{msg.id}"
                        else:
                            post_link = f"https://t.me/c/{entity.id}/{msg.id}"
                        
                        if await db.is_photo_processed(post_link):
                            continue
                            
                        post_date = msg.date.strftime('%Y-%m-%d %H:%M') if msg.date else "Unknown Date"
                        raw_text = (msg.text or "").replace('\n', ' ')
                        post_text = raw_text[:400] + ("..." if len(raw_text) > 400 else "")
                        universal_info = f"{channel_title} | {post_date} | {post_text} | Telegram"

                        file_bytes = await client.download_media(msg.photo, file=bytes)
                        if not file_bytes or len(file_bytes) < 8000:
                            continue

                        prefix = f"tg_{entity.id}_{msg.id}"
                        faces = await pool.extract_faces(file_bytes, CROPS_DIR, prefix, timeout=30.0)
                        for face in faces:
                            await db.process_face(None, 'telegram', face, post_link, entity_link, universal_info)
                            faces_saved += 1
                            
                    except Exception as e:
                        logging.error(f"❌ [TG Consumer] Помилка обробки фото {msg.id}: {e}")
                    finally:
                        queue.task_done()

            # Запускаємо 3 паралельних воркери для скачування та інференсу
            workers = [asyncio.create_task(photo_consumer()) for _ in range(3)]
            
            # --- PRODUCER (швидко читає повідомлення) ---
            async for msg in messages:
                if not tg_active_event.is_set() and not is_onetime:
                    logging.info(f"⏸ [TG] Парсинг {channel_title} призупинено користувачем на ID {highest_id}")
                    break
                    
                if not is_onetime and is_initial_scan and tg_night_mode_event.is_set():
                    logging.info(f"⏸ [TG] Первинний парсинг {channel_title} призупинено для виконання нічного моніторингу на ID {highest_id}")
                    break

                processed_msgs += 1
                if msg and hasattr(msg, 'id'):
                    highest_id = max(highest_id, msg.id)
                
                if processed_msgs % 50 == 0:
                    logging.info(f"⏳ [TG Прогрес] {channel_title}: перевірено {processed_msgs} повідомлень (Current ID: {highest_id})... Знайдено нових облич: {faces_saved}")
                    
                    if message_obj and is_onetime:
                        try:
                            await message_obj.edit_text(f"⏳ <b>Парсинг {channel_title}</b>\nОброблено: {processed_msgs} / ~{total_messages} повідомлень...\nЗнайдено облич: {faces_saved}", parse_mode="HTML")
                        except Exception:
                            pass
                    
                    if not is_onetime and highest_id > min_id:
                        await db.update_tg_channel_offset(entity_link, highest_id, is_initial_done=False)

                if not msg or not msg.photo:
                    continue
                    
                # Закидаємо повідомлення в чергу (блокується, якщо черга переповнена - захист оперативної пам'яті)
                await queue.put(msg)

            # Чекаємо, поки воркери дооброблять всі фото в черзі
            await queue.join()
            
            # Зупиняємо воркерів
            for _ in range(len(workers)):
                await queue.put(None)
            await asyncio.gather(*workers)

            if not is_onetime and is_initial_scan and tg_active_event.is_set() and not tg_night_mode_event.is_set():
                await db.update_tg_channel_offset(entity_link, highest_id, is_initial_done=True)
                logging.info(f"✅ [TG] Первинний збір повністю завершено для {entity_link}. Канал переведено в нічний моніторинг.")

        except Exception as e:
            logging.error(f"❌ [TG] Помилка парсингу {entity_link}: {e}")
            if message_obj:
                try:
                    await message_obj.edit_text(f"❌ Помилка парсингу Telegram:\n{e}")
                except Exception:
                    pass
        finally:
            await client.disconnect()

        if message_obj:
            try:
                await message_obj.edit_text(f"✅ Разовий парсинг Telegram завершено!\nКанал: <b>{channel_title}</b>\nОброблено повідомлень: {processed_msgs}\nДодано нових облич: {faces_saved}", parse_mode="HTML")
            except Exception:
                pass
            
        return highest_id

async def tg_initial_worker():
    logging.info("🚀 Фоновий воркер TG (Первинний збір) запущено.")
    while True:
        await tg_active_event.wait()
        
        if tg_night_mode_event.is_set():
            await asyncio.sleep(10)
            continue
            
        try:
            session_str = await db.get_tg_session()
            if not session_str:
                await asyncio.sleep(60)
                continue

            initial_channels = await db.get_initial_tg_channels()
            if not initial_channels:
                await asyncio.sleep(60)
                continue

            for record in initial_channels:
                if not tg_active_event.is_set() or tg_night_mode_event.is_set():
                    break
                    
                link = record['channel_link']
                last_id = record['last_msg_id']
                
                logging.info(f"▶️ [TG Первинний] Збір каналу: {link} (Старт з ID {last_id})")
                await run_tg_parser(session_str, link, min_id=last_id, is_initial_scan=True)
                
        except Exception as e:
            logging.error(f"⚠️ [TG Initial Worker] Глобальна помилка: {e}")
            
        await asyncio.sleep(30)

async def tg_daily_worker():
    logging.info("🚀 Фоновий воркер TG (Нічний моніторинг) запущено.")
    last_daily_run = None
    
    while True:
        await tg_active_event.wait()
        try:
            now = datetime.now()
            if now.hour == 0 and (last_daily_run is None or last_daily_run.date() != now.date()):
                last_daily_run = now
                
                session_str = await db.get_tg_session()
                if not session_str:
                    continue
                    
                daily_channels = await db.get_daily_tg_channels()
                if daily_channels:
                    tg_night_mode_event.set()
                    logging.info("🌙 [TG] Увімкнено нічний режим. Первинний збір призупинено.")
                    
                    logging.info(f"🕛 [TG] Запуск нічного моніторингу для {len(daily_channels)} готових каналів...")
                    for record in daily_channels:
                        if not tg_active_event.is_set():
                            logging.info("⏸ [TG Нічний] Моніторинг призупинено глобальною паузою.")
                            break
                            
                        link = record['channel_link']
                        last_id = record['last_msg_id']
                        
                        logging.info(f"▶️ [TG Нічний] Оновлення: {link} (перевірка після ID {last_id})")
                        new_last_id = await run_tg_parser(session_str, link, min_id=last_id, is_initial_scan=False)
                        
                        if new_last_id > last_id:
                            await db.update_tg_channel_offset(link, new_last_id, is_initial_done=True)
                            
                    tg_night_mode_event.clear()
                    logging.info("☀️ [TG] Нічний моніторинг завершено. Первинний збір відновлено.")

        except Exception as e:
            logging.error(f"⚠️ [TG Daily Worker] Глобальна помилка: {e}")
            tg_night_mode_event.clear()
            
        await asyncio.sleep(60)

async def generate_debug_report(failures: list, report_type: str, user_id: int = 0) -> str:
    import os
    import uuid
    import html
    import base64
    import aiohttp
    import asyncio

    report_path = os.path.join(REPORTS_DIR, f"debug_{report_type.lower()}_{uuid.uuid4().hex[:6]}.html")
    
    html_parts = [f"""<!DOCTYPE html>
    <html lang="uk">
    <head>
        <meta charset="UTF-8">
        <meta name="viewport" content="width=device-width, initial-scale=1.0">
        <title>Debug Report ({report_type})</title>
        <style>
            body {{ font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, sans-serif; background: #f4f7f6; padding: 10px; margin: 0; color: #333; }}
            .card {{ background: #fff; padding: 15px; margin-bottom: 20px; border-radius: 8px; box-shadow: 0 2px 4px rgba(0,0,0,0.1); border-left: 5px solid #e74c3c; }}
            h2 {{ font-size: 15px; word-break: break-all; color: #2c3e50; margin-top: 0; padding-bottom: 10px; border-bottom: 1px solid #eee; }}
            .status {{ font-weight: bold; color: #c0392b; font-size: 14px; margin: 5px 0; }}
            .error-log {{ background: #fff3f3; padding: 8px; border-radius: 4px; font-size: 13px; color: #c0392b; margin: 5px 0; font-family: monospace; word-break: break-word; }}
            .info-block {{ background: #fdfefe; border: 1px solid #e1e8ed; padding: 10px; border-radius: 4px; margin-top: 10px; font-size: 13px; }}
            .info-block h4 {{ margin: 0 0 5px 0; color: #2980b9; font-size: 14px; }}
            .gallery {{ display: flex; flex-wrap: wrap; gap: 10px; margin-top: 10px; }}
            .img-wrapper {{ display: flex; flex-direction: column; align-items: center; background: #f9fbfb; border: 1px solid #eee; padding: 5px; border-radius: 6px; text-align: center; justify-content: center; min-width: 80px; min-height: 80px; }}
            .page-img {{ max-width: 140px; max-height: 140px; object-fit: cover; border-radius: 4px; }}
            .face-crop {{ max-width: 100px; max-height: 100px; margin: 5px; display: inline-block; border: 2px solid #27ae60; object-fit: cover; border-radius: 4px; }}
            .broken-link {{ font-size: 11px; color: #e74c3c; font-weight: bold; padding: 5px; word-break: break-word; }}
            details {{ margin-top: 10px; background: #f8f9fa; padding: 10px; border-radius: 4px; border: 1px solid #eee; }}
            summary {{ cursor: pointer; font-weight: bold; color: #34495e; outline: none; font-size: 13px; }}
            pre {{ white-space: pre-wrap; font-size: 11px; background: #2c3e50; color: #ecf0f1; padding: 10px; border-radius: 4px; max-height: 400px; overflow-y: auto; word-break: break-all; }}
            .badge {{ display: inline-block; padding: 4px 8px; background: #34495e; color: white; border-radius: 4px; font-size: 11px; font-weight: bold; margin-bottom: 10px; }}
            .badge.green {{ background: #27ae60; }}
        </style>
    </head>
    <body>
        <h1 style="font-size: 18px; text-align: center; color: #2c3e50;">🚨 Звіт про помилки ({report_type})</h1>
    """]
    
    async def fetch_b64(session, url):
        if not url.startswith('http'):
            return None
        try:
            async with session.get(url, timeout=5) as resp:
                if resp.status == 200:
                    img_bytes = await resp.read()
                    if len(img_bytes) > 500:
                        return base64.b64encode(img_bytes).decode('utf-8')
        except Exception:
            pass
        return None

    async with aiohttp.ClientSession(headers={'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64)'}) as session:
        
        async def render_data_blocks(entry, prefix=""):
            res = ""
            text_opts = entry.get(f"{prefix}text_opts", {})
            photo_opts = entry.get(f"{prefix}photo_opts", {})
            crops = entry.get(f"{prefix}cropped_faces_b64", [])
            
            if text_opts:
                res += "<div class='info-block'><h4>📝 Знайдені текстові блоки</h4><ul>"
                for k, v in text_opts.items():
                    res += f"<li><b>{k}:</b> {html.escape(str(v))}</li>"
                res += "</ul></div>"
                
            if photo_opts:
                res += "<div class='info-block'><h4>🖼 Знайдені фотографії (ВШИТІ ОФЛАЙН В БАЗУ)</h4><ul>"
                for k, urls in photo_opts.items():
                    res += f"<li><b>{k}:</b> {len(urls)} шт.</li>"
                res += "</ul>"
                
                res += "<details open><summary>📸 Переглянути вшиті фотографії (До 15 шт. кожного типу)</summary><div class='gallery'>"
                
                # Массово и параллельно загружаем картинки
                tasks = []
                for k, urls in photo_opts.items():
                    if k != "base64":
                        for u in urls[:15]:
                            tasks.append(fetch_b64(session, u))
                
                downloaded_b64 = await asyncio.gather(*tasks) if tasks else []
                b64_index = 0
                
                for k, urls in photo_opts.items():
                    if k == "base64":
                        for b64 in urls[:15]:
                            res += f"<div class='img-wrapper'><img class='page-img' src='data:image/jpeg;base64,{b64}' loading='lazy' /></div>"
                    else:
                        for u in urls[:15]:
                            b64 = downloaded_b64[b64_index]
                            b64_index += 1
                            if b64:
                                res += f"<div class='img-wrapper'><img class='page-img' src='data:image/jpeg;base64,{b64}' loading='lazy' /></div>"
                            else:
                                res += f"<div class='img-wrapper'><span class='broken-link'>❌ Помилка скачування</span></div>"
                res += "</div></details></div>"
                
            if crops:
                res += "<div class='info-block'><h4>🤖 Розпізнані обличчя (Кропи)</h4>"
                for b64 in crops:
                    res += f"<img class='face-crop' src='data:image/jpeg;base64,{b64}' loading='lazy' />"
                res += "</div>"
            return res

        for i, f in enumerate(failures, 1):
            html_parts.append(f"<div class='card'><h2>{i}. {f['url']}</h2>")
            
            if report_type == "FAST_AND_DEEP":
                html_parts.append("<div class='badge'>ШВИДКИЙ ПАРСЕР (Aiohttp)</div>")
                html_parts.append(f"<div class='status'>Статус: {f.get('fast_status', 'N/A')}</div>")
                html_parts.append(f"<div class='error-log'>{f.get('fast_error', 'Помилок немає')}</div>")
                
                html_parts.append(await render_data_blocks(f, prefix="fast_"))
                
                safe_html = html.escape(f.get('fast_html', ''))
                if safe_html:
                    html_parts.append(f"<details><summary>📄 Показати сирий HTML (Fast)</summary><pre><code>{safe_html}</code></pre></details>")
                
                html_parts.append("<hr style='border:0; border-top:2px dashed #eee; margin: 15px 0;'>")
                html_parts.append("<div class='badge green'>ГЛИБОКИЙ ПАРСЕР (Playwright)</div>")
                html_parts.append(f"<div class='error-log'>{f.get('deep_error', 'Помилок немає')}</div>")
                
                html_parts.append(await render_data_blocks(f, prefix="deep_"))
                
                if f.get('deep_screenshot_b64'):
                    html_parts.append(f"<details open><summary>📸 Скриншот сторінки</summary><img style='max-width:100%; border-radius:4px;' src='data:image/jpeg;base64,{f['deep_screenshot_b64']}' loading='lazy' /></details>")
                    
                safe_deep_html = html.escape(f.get('deep_html', ''))
                if safe_deep_html:
                    html_parts.append(f"<details><summary>📄 Показати сирий HTML (Deep)</summary><pre><code>{safe_deep_html}</code></pre></details>")
            
            else:
                html_parts.append("<div class='badge green'>ГЛИБОКИЙ ПАРСЕР (Playwright)</div>")
                html_parts.append(f"<div class='status'>Статус: {f.get('status', 'N/A')}</div>")
                html_parts.append(f"<div class='error-log'>{f.get('error', 'Помилок немає')}</div>")
                
                html_parts.append(await render_data_blocks(f))
                
                if f.get('screenshot_b64'):
                    html_parts.append(f"<details open><summary>📸 Скриншот сторінки</summary><img style='max-width:100%; border-radius:4px;' src='data:image/jpeg;base64,{f['screenshot_b64']}' loading='lazy' /></details>")
                    
                safe_html = html.escape(f.get('html', ''))
                if safe_html:
                    html_parts.append(f"<details><summary>📄 Показати сирий HTML</summary><pre><code>{safe_html}</code></pre></details>")
            
            html_parts.append("</div>")
        
    html_parts.append("</body></html>")
    
    with open(report_path, "w", encoding="utf-8") as file:
        file.write("".join(html_parts))
    
    return report_path


async def web_worker():
    import traceback
    import random
    import asyncio
    import os
    import base64
    import uuid
    import aiohttp
    from urllib.parse import urlparse
    from bs4 import BeautifulSoup
    from playwright.async_api import async_playwright

    logging.info("🚀 Фоновий воркер WEB (Deep Playwright CDP, Isolated Fullscreen Window) запущено.")
    failure_cache = []
    processed_pages = 0
    total_faces_session = 0
    pool = get_engine_pool()

    WEB_CONCURRENT_TABS = 2  # Кількість вкладок в окремому вікні Deep Web

    CF_TITLES = [
        "just a moment", "attention required", "please wait",
        "checking your browser", "access denied",
        "трохи зачекайте", "одну секунду", "зачекайте",
        "подождите", "проверка", "cloudflare"
    ]

    def is_cf_title(t_str: str) -> bool:
        t = (t_str or "").lower()
        return any(s in t for s in CF_TITLES)

    def is_cf_body(b_str: str) -> bool:
        b = (b_str or "").lower()
        return any(s in b for s in [
            "verify you are human",
            "checking if the site connection is secure",
            "cf-browser-verification",
            "challenge-platform",
            "cf-turnstile",
        ])

    img_headers = {
        'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36',
        'Accept': 'image/avif,image/webp,image/apng,image/*,*/*;q=0.8'
    }

    while True:
        await web_deep_active_event.wait()

        if not ensure_kasm_cdp_bridge():
            logging.error("❌ [WEB DEEP] Kasm CDP недоступний. Чекаємо 15 сек...")
            await asyncio.sleep(15)
            continue

        try:
            cdp_url = get_kasm_cdp_url()

            async with async_playwright() as p:
                browser = await p.chromium.connect_over_cdp(cdp_url)

                # СТВОРЮЄМО ОКРЕМЕ ПОВНОЕКРАННЕ ВІКНО (no_viewport=True) СПЕЦІАЛЬНО ПІД DEEP WEB!
                # Це гарантує, що основне вікно browser.contexts[0] (де працює FB/IG) НІКОЛИ не втрачає фокус вкладки,
                # а саме вікно Deep Web розгортається на весь екран 1920x1080 через CDP і живе постійно, зберігаючи cf_clearance.
                web_context = await browser.new_context(
                    no_viewport=True,
                    locale="uk-UA",
                    timezone_id="Europe/Kyiv"
                )
                await web_context.add_init_script("""
                    Object.defineProperty(navigator, 'webdriver', { get: () => undefined });
                    window.chrome = { runtime: {} };
                """)

                ui_focus_lock = asyncio.Lock()

                try:
                    async with aiohttp.ClientSession(headers=img_headers) as http_session:
                        while web_deep_active_event.is_set():
                            if not ensure_kasm_cdp_bridge():
                                break

                            tasks = await db.get_web_batch(WEB_CONCURRENT_TABS)
                            if not tasks:
                                await asyncio.sleep(5)
                                continue

                            async def process_single_web_task(task_obj):
                                nonlocal processed_pages, total_faces_session
                                current_url = task_obj['url']
                                config = task_obj.get('config', {})
                                faces_saved = 0
                                status_flag = "success"
                                error_detail = "Успішно"

                                html_content = ""
                                screenshot_b64 = ""
                                text_opts = {}
                                photo_opts = {}
                                cropped_faces_b64 = []

                                logging.info(f"▶️ [WEB DEEP] Відкриваю вкладку в окремому вікні: {current_url}")
                                page = await web_context.new_page()

                                try:
                                    await page.goto(current_url, wait_until="domcontentloaded", timeout=45000)
                                    await asyncio.sleep(1.5)

                                    for attempt in range(6):
                                        title = (await page.title()).lower()
                                        try:
                                            body_sample = (await page.locator("body").inner_text(timeout=2000))[:2000]
                                        except Exception:
                                            body_sample = ""

                                        still_cf_title = is_cf_title(title)
                                        still_cf_body = is_cf_body(body_sample)

                                        cf_iframes = await page.locator("iframe[src*='cloudflare'], iframe[src*='turnstile']").all()
                                        has_cf_iframe = False
                                        for fr in cf_iframes:
                                            try:
                                                box = await fr.bounding_box()
                                                if box and box["width"] > 10 and box["height"] > 10:
                                                    has_cf_iframe = True
                                                    break
                                            except Exception:
                                                pass

                                        if not still_cf_title and not still_cf_body and not has_cf_iframe:
                                            break

                                        logging.info(f"🛡️ [WEB DEEP CF] Виявлено захист на {current_url} (спроба {attempt+1}/6)...")
                                        async with ui_focus_lock:
                                            try:
                                                await page.bring_to_front()
                                            except Exception:
                                                pass
                                            for fr in cf_iframes:
                                                try:
                                                    box = await fr.bounding_box()
                                                    if not box or box["width"] < 10 or box["height"] < 10:
                                                        continue
                                                    cx = box["x"] + 28
                                                    cy = box["y"] + box["height"] / 2
                                                    await page.mouse.move(cx + random.uniform(80, 180), cy + random.uniform(-40, 40), steps=10)
                                                    await asyncio.sleep(random.uniform(0.2, 0.4))
                                                    await page.mouse.move(cx, cy, steps=8)
                                                    await asyncio.sleep(random.uniform(0.15, 0.3))
                                                    await page.mouse.click(cx, cy, delay=random.randint(80, 150))
                                                    logging.info(f"🖱 [WEB DEEP CF] Клік по Turnstile виконано на {current_url}")
                                                    break
                                                except Exception:
                                                    pass
                                        await asyncio.sleep(3.0)

                                    final_title = (await page.title()).lower()
                                    if is_cf_title(final_title) or (await page.locator("iframe[src*='challenges.cloudflare.com']").count() > 0):
                                        status_flag = "blocked"
                                        error_detail = "Не вдалося обійти Cloudflare (JS Challenge / IP Blocked)"
                                        shot = await page.screenshot(type='jpeg', quality=60)
                                        screenshot_b64 = base64.b64encode(shot).decode('utf-8')
                                        html_content = await page.content()
                                    else:
                                        async with ui_focus_lock:
                                            await smart_human_scroll(page, steps=8)

                                        html_content = await page.content()
                                        soup = BeautifulSoup(html_content, 'html.parser')

                                        struct_info = extract_structured_info(soup)
                                        text_opts = {k: v for k, v in struct_info.items() if k in config.get('text', list(struct_info.keys()))}

                                        struct_urls = extract_structured_urls(html_content, soup, current_url)
                                        photo_opts = {k: v for k, v in struct_urls.items() if k in config.get('photos', list(struct_urls.keys()))}

                                        info_parts = list(text_opts.values())
                                        final_info = " | ".join(info_parts)[:800] if info_parts else "Невідомий профіль"

                                        target_urls = set()
                                        for k, urls in photo_opts.items():
                                            if k != "base64":
                                                target_urls.update(urls)

                                        if "base64" in photo_opts:
                                            for b64 in photo_opts["base64"]:
                                                try:
                                                    img_bytes = base64.b64decode(b64)
                                                    if len(img_bytes) > 800:
                                                        prefix = f"wd_{uuid.uuid4().hex[:6]}_b64"
                                                        faces = await pool.extract_faces(img_bytes, CROPS_DIR, prefix, timeout=30.0)
                                                        if faces:
                                                            for face in faces:
                                                                try:
                                                                    with open(face['crop_path'], "rb") as crop_f:
                                                                        cropped_faces_b64.append(base64.b64encode(crop_f.read()).decode('utf-8'))
                                                                except Exception:
                                                                    pass
                                                            await db.process_faces_batch(faces, 'web', current_url, current_url, final_info)
                                                            faces_saved += len(faces)
                                                except Exception:
                                                    pass

                                        dl_sem = asyncio.Semaphore(8)

                                        async def fetch_and_process_deep(img_url, idx):
                                            nonlocal faces_saved
                                            img_bytes = None
                                            async with dl_sem:
                                                try:
                                                    async with http_session.get(img_url, headers={'Referer': current_url}, timeout=aiohttp.ClientTimeout(total=10, connect=4)) as resp:
                                                        if resp.status == 200:
                                                            b = await resp.read()
                                                            if len(b) > 800:
                                                                img_bytes = b
                                                except Exception:
                                                    pass

                                                if not img_bytes:
                                                    try:
                                                        img_bytes = await get_image_as_base64_from_page(page, img_url)
                                                    except Exception:
                                                        pass
                                                if not img_bytes:
                                                    try:
                                                        resp = await page.request.get(img_url, timeout=8000)
                                                        if resp.ok:
                                                            img_bytes = await resp.body()
                                                    except Exception:
                                                        pass

                                                if img_bytes and len(img_bytes) > 800:
                                                    prefix = f"wd_{uuid.uuid4().hex[:6]}_{idx}"
                                                    faces = await pool.extract_faces(img_bytes, CROPS_DIR, prefix, timeout=30.0)
                                                    if faces:
                                                        for face in faces:
                                                            try:
                                                                with open(face['crop_path'], "rb") as crop_f:
                                                                    cropped_faces_b64.append(base64.b64encode(crop_f.read()).decode('utf-8'))
                                                            except Exception:
                                                                pass
                                                        await db.process_faces_batch(faces, 'web', current_url, img_url, final_info)
                                                        faces_saved += len(faces)

                                        tasks_to_run = [fetch_and_process_deep(u, i) for i, u in enumerate(list(target_urls)[:60])]
                                        if tasks_to_run:
                                            await asyncio.gather(*tasks_to_run, return_exceptions=True)

                                        if faces_saved == 0:
                                            status_flag = "empty"
                                            error_detail = "Нейромережа не знайшла жодного обличчя на сторінці."
                                            shot = await page.screenshot(type='jpeg', quality=60)
                                            screenshot_b64 = base64.b64encode(shot).decode('utf-8')

                                except Exception as ex:
                                    error_detail = str(ex).split('\n')[0][:150]
                                    status_flag = "error"
                                    try:
                                        html_content = await page.content()
                                        shot = await page.screenshot(type='jpeg', quality=60)
                                        screenshot_b64 = base64.b64encode(shot).decode('utf-8')
                                    except Exception:
                                        pass
                                finally:
                                    try:
                                        await page.close()
                                    except Exception:
                                        pass

                                logging.info(f"🏁 [WEB DEEP] Завершено {current_url}. Статус: {status_flag}. Додано облич: {faces_saved}")
                                await db.update_web_status(current_url, 'completed' if status_flag == "success" else status_flag)

                                processed_pages += 1
                                total_faces_session += faces_saved

                                return {
                                    "url": current_url,
                                    "status": status_flag,
                                    "error": error_detail,
                                    "html": html_content,
                                    "screenshot_b64": screenshot_b64,
                                    "text_opts": text_opts,
                                    "photo_opts": photo_opts,
                                    "cropped_faces_b64": cropped_faces_b64
                                }

                            batch_results = await asyncio.gather(*[process_single_web_task(t) for t in tasks], return_exceptions=True)

                            for res_item in batch_results:
                                if not isinstance(res_item, dict):
                                    continue
                                st = res_item["status"]
                                c_url = res_item["url"]

                                if st in ["blocked", "empty", "error"]:
                                    failure_cache.append(res_item)

                                    hard_fails = sum(1 for f in failure_cache if f['status'] in ["blocked", "error"])
                                    total_fails = len(failure_cache)

                                    if hard_fails >= 5 or total_fails >= 15:
                                        report_path = await generate_debug_report(failure_cache, "DEEP")

                                        if hard_fails >= 5:
                                            reason_title = "🛑 <b>[АЛАРМ] Глибокий WEB-парсер виявив проблеми! (5 критичних помилок)</b>"
                                        else:
                                            reason_title = "🛑 <b>[АЛАРМ] Глибокий WEB-парсер виявив проблеми! (15 сторінок без облич)</b>"

                                        domain = urlparse(c_url).netloc
                                        deferred_count = await db.defer_domain(domain, queue_type="deep")
                                        active_domains = await db.count_active_domains(queue_type="deep")

                                        msg_text = f"{reason_title}\n\n"
                                        msg_text += f"🌐 Домен <b>{domain}</b> ({deferred_count} сторінок) відкладено на 1 годину.\n"
                                        msg_text += f"🔄 Залишилось активних доменів у черзі: <b>{active_domains}</b>\n\nОстанні події:\n"

                                        for i, f in enumerate(failure_cache[-5:], 1):
                                            msg_text += f"{i}. {f['status']} | <code>{f['error'][:50]}...</code>\n"

                                        if total_fails > 5:
                                            msg_text += f"<i>... та ще {total_fails - 5} помилок (всі деталі у звіті)</i>\n"

                                        try:
                                            for admin_id in ADMIN_IDS:
                                                await bot.send_document(admin_id, document=FSInputFile(report_path), caption=msg_text, parse_mode="HTML")
                                        except Exception:
                                            pass

                                        if os.path.exists(report_path):
                                            os.remove(report_path)
                                        failure_cache.clear()

                                        if active_domains == 0:
                                            logging.warning("🛑 [WEB DEEP] Більше немає доступних доменів (всі в кулдауні). Зупинка воркера.")
                                            web_deep_active_event.clear()
                                            break
                                        else:
                                            logging.info("▶️ [WEB DEEP] Переходимо до обробки наступного доступного домену.")
                                else:
                                    failure_cache.clear()
                finally:
                    try:
                        await web_context.close()
                    except Exception:
                        pass

        except Exception as e:
            logging.error(f"❌ [WEB DEEP] Глобальна помилка: {e}")
            logging.error(traceback.format_exc())
            await asyncio.sleep(5)

async def process_offline_file(file_bytes: bytes, filename: str, forced_url: str = None):
    import tempfile
    import shutil
    import gc
    import os
    import hashlib
    import email
    import base64
    import re
    from bs4 import BeautifulSoup
    from email import policy
    from core import get_engine_pool
    
    pool = get_engine_pool()
    page_url = forced_url
    html_content = ""
    unique_images_map = {}
    
    temp_dir = tempfile.mkdtemp(prefix="offline_parse_")
    
    try:
        if filename.endswith(('.mhtml', '.mht')):
            msg = email.message_from_bytes(file_bytes, policy=policy.default)
            if not page_url:
                page_url = msg.get('Snapshot-Content-Location') or msg.get('Snapshot-Location') or msg.get('Content-Location')
                page_url = str(page_url).strip() if page_url else ""
            
            for part in msg.walk():
                content_type = part.get_content_type()
                if content_type == 'text/html' and not html_content:
                    try: 
                        html_content = part.get_payload(decode=True).decode(part.get_content_charset() or 'utf-8', errors='ignore')
                    except Exception:
                        pass
                elif content_type.startswith('image/'):
                    img_data = part.get_payload(decode=True)
                    if img_data:
                        img_hash = hashlib.md5(img_data).hexdigest()
                        img_url = part.get('Content-Location')
                        img_url = str(img_url).strip() if img_url else f"offline_b64_{img_hash}.jpg"
                        
                        if img_hash not in unique_images_map:
                            unique_images_map[img_hash] = img_url
                            with open(os.path.join(temp_dir, f"{img_hash}.img"), "wb") as f:
                                f.write(img_data)
                    del img_data 
            del msg
            
        else:
            html_content = file_bytes.decode('utf-8', errors='ignore')
            if not page_url:
                url_match = re.search(r'url:\s*(https?://[^\s\n\r"\'<>]+)', html_content[:5000])
                if url_match:
                    page_url = url_match.group(1).strip()
        
        del file_bytes
        gc.collect()

        b64_pattern = re.compile(r'data:image/(jpeg|png|webp);base64,([A-Za-z0-9+/=]+)')
        for img in b64_pattern.finditer(html_content):
            try: 
                img_data = base64.b64decode(img.group(2))
                img_hash = hashlib.md5(img_data).hexdigest()
                if img_hash not in unique_images_map:
                    unique_images_map[img_hash] = f"offline_b64_{img_hash}.jpg"
                    with open(os.path.join(temp_dir, f"{img_hash}.img"), "wb") as f:
                        f.write(img_data)
                del img_data
            except Exception:
                pass

        soup = BeautifulSoup(html_content, 'html.parser')
        if not page_url:
            canonical = soup.find('link', rel='canonical')
            og_url = soup.find('meta', property='og:url')
            if canonical and canonical.get('href'):
                page_url = canonical['href']
            elif og_url and og_url.get('content'):
                page_url = og_url['content']

        if not page_url:
            page_url = "Offline_File"
        
        name, username, platform, universal_info = extract_meta_info(soup, page_url, html_content)
        extra_urls = extract_all_image_urls(html_content)
        
        del html_content
        del soup
        gc.collect()

        if extra_urls:
            import aiohttp
            
            async def fallback_fetch_to_disk(sess, url):
                try:
                    async with sess.get(url, timeout=5) as r:
                        if r.status == 200:
                            img_data = await r.read()
                            img_hash = hashlib.md5(img_data).hexdigest()
                            if img_hash not in unique_images_map:
                                unique_images_map[img_hash] = url
                                with open(os.path.join(temp_dir, f"{img_hash}.img"), "wb") as f:
                                    f.write(img_data)
                            del img_data
                except Exception:
                    pass

            async with aiohttp.ClientSession() as fetch_session:
                tasks = [fallback_fetch_to_disk(fetch_session, u) for u in extra_urls]
                await asyncio.gather(*tasks)
                
            gc.collect()

        faces_saved = 0
        imgs_count = len(unique_images_map)
        
        for idx, (img_hash, img_url) in enumerate(unique_images_map.items()):
            file_path = os.path.join(temp_dir, f"{img_hash}.img")
            if not os.path.exists(file_path): 
                continue
            
            try:
                with open(file_path, "rb") as f:
                    img_bytes = f.read()
                    
                prefix = f"off_{uuid.uuid4().hex[:6]}_{idx}"
                faces = await pool.extract_faces(img_bytes, CROPS_DIR, prefix, timeout=30.0)
                
                del img_bytes
                
                for face in faces:
                    await db.process_face(
                        source_id=None, source=platform, face_data=face,
                        photo_url=img_url, page_url=page_url, universal_info=universal_info
                    )
                    faces_saved += 1
            except Exception as e: 
                import logging
                logging.debug(f"Offline face process error: {e}")
            
            try:
                os.remove(file_path)
            except Exception:
                pass

        return faces_saved, name, platform, imgs_count

    finally:
        shutil.rmtree(temp_dir, ignore_errors=True)
        gc.collect()

@router.message(ManageStates.waiting_for_singlefile_html, F.document)
async def process_single_html_doc(message: Message, state: FSMContext):
    if not message.document.file_name.endswith(('.html', '.mhtml', '.mht')):
        await message.answer("❌ Будь ласка, надішліть файл з розширенням .html або .mhtml")
        return

    msg_ui = await message.answer("⏳ Розпаковую архів...")
    
    try:
        file = await bot.get_file(message.document.file_id)
        file_bytes = io.BytesIO()
        await bot.download_file(file.file_path, file_bytes)
        
        forced_url = message.caption if message.caption and message.caption.startswith("http") else None
        
        faces_saved, name, platform, imgs_count = await process_offline_file(file_bytes.getvalue(), message.document.file_name, forced_url)
        
        file_bytes.close()
        del file_bytes
        
        await msg_ui.edit_text(f"✅ <b>Парсинг {platform.upper()} завершено!</b>\nПрофіль: <b>{name}</b>\nЗнайдено фото: {imgs_count}\nДодано нових облич: {faces_saved}", parse_mode="HTML")
        await state.clear()

    except Exception as e:
        logging.error(f"Archive parsing error: {e}")
        await msg_ui.edit_text("⚠️ Виникла помилка під час обробки файлу.")

@router.message(ManageStates.waiting_for_singlefile_html)
async def process_single_html_text(message: Message, state: FSMContext):
    await message.answer("❌ Це текст. Надішліть збережений файл формату .mhtml або .html (як документ).")

@router.message(ManageStates.waiting_for_vk_id)
async def process_vk_id(message: Message, state: FSMContext):
    raw_items = []
    
    if message.document:
        if message.document.file_name and message.document.file_name.endswith('.txt'):
            file = await bot.get_file(message.document.file_id)
            file_bytes = io.BytesIO()
            await bot.download_file(file.file_path, file_bytes)
            content = file_bytes.getvalue().decode('utf-8', errors='ignore')
            raw_items = content.replace(',', ' ').split()
        else:
            await message.answer("❌ Будь ласка, надішліть файл формату .txt або текст.")
            return
    elif message.text:
        raw_items = message.text.replace(',', ' ').split()
        
    if not raw_items:
        await message.answer("❌ Не знайдено валідних даних.")
        return
        
    await state.clear()
    msg_ui = await message.answer(f"⏳ Прийнято список з {len(raw_items)} елементів. Розшифрування та додавання до БД запущено у фоні...")
    
    asyncio.create_task(_bg_process_vk_id(raw_items, msg_ui))

async def _bg_process_vk_id(raw_items: list, msg_ui: Message):
    numeric_ids = []
    screen_names = []
    
    for item in raw_items:
        item = item.strip().strip('/')
        if not item: 
            continue
            
        if 'vk.com/' in item or 'vk.ru/' in item:
            item = item.split('/')[-1]
            
        if item.startswith('id') and item[2:].isdigit():
            numeric_ids.append(int(item[2:]))
        elif item.isdigit():
            numeric_ids.append(int(item))
        else:
            screen_names.append(item)
            
    resolved_ids = []
    failed_resolves = 0

    if screen_names:
        total_chunks = (len(screen_names) + 299) // 300
        async with aiohttp.ClientSession() as session:
            for i in range(0, len(screen_names), 300):
                chunk = screen_names[i:i+300]
                current_chunk = (i // 300) + 1
                try:
                    await msg_ui.edit_text(f"⏳ Розшифрування текстових посилань VK [{current_chunk}/{total_chunks}]...")
                except Exception:
                    pass

                res = None
                attempts = 0
                max_attempts = len(VK_TOKENS_LIST)

                while attempts < max_attempts:
                    token_obj = next(vk_token_cycle)
                    if getattr(token_obj, 'is_dead', False):
                        attempts += 1
                        continue

                    res = await _vk_call(session, token_obj, "users.get", weight=1.0, user_ids=",".join(chunk))
                    if res is None:
                        logging.error(f"❌ [VK Resolve] Помилка розшифрування. Токен #{token_obj.idx} відмовив.")
                        token_obj.is_dead = True
                        attempts += 1
                    else:
                        break

                if res is None:
                    failed_resolves += len(chunk)
                    logging.error(f"❌ [VK Resolve] Усі токени відмовили для чанку з {len(chunk)} посилань.")
                elif isinstance(res, list):
                    for user in res:
                        if 'id' in user:
                            resolved_ids.append(user['id'])
                            
                await asyncio.sleep(1.0)
            
    final_ids = list(set(numeric_ids + resolved_ids))
    
    if not final_ids:
        try:
            await msg_ui.edit_text("❌ Жодного валідного VK ID або профілю не знайдено (або всі токени мертві).")
        except Exception:
            pass
        return
        
    for i in range(0, len(final_ids), 5000):
        chunk = final_ids[i:i+5000]
        await db.add_users_to_queue_batch(chunk, priority=100, force_reset=True)
        try:
            current_saved = min(i + 5000, len(final_ids))
            await msg_ui.edit_text(f"⏳ Збереження до БД: {current_saved} з {len(final_ids)}...")
        except Exception:
            pass
        await asyncio.sleep(0.5)
    
    fail_text = f"\n⚠️ Не вдалося розшифрувати посилань: <b>{failed_resolves}</b>" if failed_resolves > 0 else ""

    try:
        await msg_ui.edit_text(
            f"✅ <b>Додано в топ черги VK:</b>\n"
            f"👤 Загалом профілів: <b>{len(final_ids)}</b>\n"
            f"🔗 З них розпізнано з текстових лінків: {len(resolved_ids)}{fail_text}\n\n"
            f"<i>Бот більше не витягує друзів автоматично для безпеки акаунту.</i>",
            parse_mode="HTML"
        )
    except Exception:
        pass

@router.message(ManageStates.waiting_for_ok_id)
async def process_ok_id(message: Message, state: FSMContext):
    ids = []
    
    if message.document:
        if message.document.file_name and message.document.file_name.endswith('.txt'):
            file = await bot.get_file(message.document.file_id)
            file_bytes = io.BytesIO()
            await bot.download_file(file.file_path, file_bytes)
            content = file_bytes.getvalue().decode('utf-8', errors='ignore')
            for line in content.splitlines():
                line = line.strip()
                if line.isdigit(): ids.append(int(line))
        else:
            await message.answer("❌ Будь ласка, надішліть файл формату .txt або текст.")
            return
    elif message.text:
        for part in message.text.replace(',', ' ').split():
            if part.isdigit(): ids.append(int(part))
            
    if not ids:
        await message.answer("❌ Не знайдено валідних ID.")
        return
        
    await state.clear()
    msg_ui = await message.answer(f"⏳ Прийнято список з {len(ids)} OK ID. Запущено фонове витягування друзів...")
    
    asyncio.create_task(_bg_process_ok_id(ids, msg_ui))

async def _bg_process_ok_id(ids: list, msg_ui: Message):
    for i in range(0, len(ids), 5000):
        await db.add_ok_users_to_queue_batch(ids[i:i+5000], priority=100, force_reset=True)

    total_friends = 0
    async with aiohttp.ClientSession() as session:
        for idx, oid in enumerate(ids, 1):
            if idx % 10 == 0 or idx == len(ids):
                try: await msg_ui.edit_text(f"⏳ Обробка OK [{idx}/{len(ids)}]\nВитягнуто друзів: {total_friends}")
                except: pass
                
            data = await _ok_call(session, "friends.get", weight=2.0, fid=str(oid))
            if isinstance(data, list):
                fids = list(set([int(i) for i in data])) 
                if fids:
                    for k in range(0, len(fids), 5000):
                        await db.add_ok_users_to_queue_batch(fids[k:k+5000], priority=99, force_reset=False)
                    total_friends += len(fids)
                    
            if idx < len(ids): await asyncio.sleep(1.0)
            
    try:
        await msg_ui.edit_text(f"✅ Додано в топ черги OK:\n👤 Профілів: {len(ids)}\n👥 Нових друзів: {total_friends}")
    except: pass

async def _extract_urls_from_message(message: Message):
    urls = []
    if message.document and message.document.file_name.endswith('.txt'):
        file = await bot.get_file(message.document.file_id)
        file_bytes = io.BytesIO()
        await bot.download_file(file.file_path, file_bytes)
        content = file_bytes.getvalue().decode('utf-8', errors='ignore')
        urls = [line.strip() for line in content.splitlines() if line.strip().startswith('http')]
    elif message.text and message.text.strip().startswith("http"):
        urls = [message.text.strip()]
    return urls

async def save_to_archive(target_url):
    try:
        timeout = aiohttp.ClientTimeout(total=45)
        
        async with ARCHIVE_SEM:
            async with aiohttp.ClientSession(timeout=timeout) as arc_session:
                headers = {
                    'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/122.0.0.0 Safari/537.36',
                    'Connection': 'close'
                }
                async with arc_session.get(f"https://web.archive.org/save/{target_url}", headers=headers) as resp:
                    if resp.status == 429:
                        logging.warning(f"⚠️ Web Archive: Ліміт запитів (429) для {target_url}. IP тимчасово заблоковано.")
                    elif resp.status != 200:
                        logging.warning(f"⚠️ Web Archive: Помилка {resp.status} для {target_url}")
                    await resp.read()
            
            await asyncio.sleep(5)
            
    except asyncio.TimeoutError:
        logging.warning(f"⚠️ Web Archive: Таймаут (Архів не встиг зберегти за 45 сек) для {target_url}")
    except Exception as e: 
        logging.warning(f"⚠️ Не вдалося зберегти {target_url} в Web Archive: {repr(e)}")


@router.message(ManageStates.waiting_for_web_url_fast)
async def process_web_url_fast_handler(message: Message, state: FSMContext):
    urls = await _extract_urls_from_message(message)
    if not urls:
        await message.answer("❌ Не знайдено валідних посилань.")
        return
    
    await db.add_web_fast_urls(urls)
    await state.clear()
    await message.answer(f"✅ Додано в чергу Швидкого парсингу: {len(urls)} посилань.\nСлідкуйте за прогресом у статистиці.")

@router.message(ManageStates.waiting_for_web_url_deep)
async def process_web_url_deep(message: Message, state: FSMContext):
    urls = await _extract_urls_from_message(message)
    if not urls:
        await message.answer("❌ Не знайдено валідних посилань.")
        return
    await state.clear()
    
    await db.add_web_urls(urls)
    
    await message.answer(
        f"✅ <b>Додано в чергу WEB (Глибокий парсинг):</b> {len(urls)} посилань.\n\n"
        f"<i>Харвестер працює у фоні. Прогрес можна переглянути в статистиці, а деталі в консолі.</i>", 
        parse_mode="HTML"
    )


@router.message(Command("analyze"))
async def cmd_analyze(message: Message, state: FSMContext):
    keyboard = InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(text="👥 Знайти контакти (1 фото)", callback_data="analyze_contacts")],
        [InlineKeyboardButton(text="🔗 Знайти спільні зв'язки (2 фото)", callback_data="analyze_mutual")]
    ])
    await message.answer("🧠 <b>Аналітичний модуль OSINT</b>\nОберіть режим роботи:", reply_markup=keyboard, parse_mode="HTML")
    await state.set_state(AnalyzeStates.waiting_for_action)

@router.callback_query(F.data == "analyze_contacts", AnalyzeStates.waiting_for_action)
async def ask_contact_photo(callback: CallbackQuery, state: FSMContext):
    await callback.message.edit_text("👥 <b>Пошук контактів</b>\nНадішліть фото людини (еталон). Бот знайде всі спільні фотографії та виведе список людей, які були помічені поруч.", parse_mode="HTML")
    await state.set_state(AnalyzeStates.waiting_for_contact_photo)

@router.message(AnalyzeStates.waiting_for_contact_photo, F.photo | F.document)
async def process_analyze_contacts(message: Message, state: FSMContext):
    uid = uuid.uuid4().hex[:8]
    fid = message.document.file_id if message.document else message.photo[-1].file_id
    local_path = os.path.join(SEARCH_DIR, f"contact_{uid}.jpg")
    pool = get_engine_pool()
    
    msg = await message.answer("⏳ Завантажую фото та аналізую еталон...")
    try:
        file = await bot.get_file(fid)
        await bot.download_file(file.file_path, local_path)
        
        async with SEARCH_SEM:
            best_face = await pool.extract_search_face(local_path, SEARCH_DIR, f"c_{uid}")
            
        if not best_face:
            await msg.edit_text("❌ Обличчя на вхідному фото не знайдено.")
            return
            
        await msg.edit_text("🔍 Шукаю еталон в базі (жорсткий пошук) та витягую сусідів...")
        
        clusters = await db.get_grouped_contacts(best_face['embedding'], target_threshold=0.45, cluster_threshold=0.29)
        
        if not clusters:
            await msg.edit_text("🤷 Контактів не знайдено. Ця людина наявна в базі лише на одиночних фотографіях (або поруч немає облич).")
            return
            
        await msg.edit_text(f"✅ Знайдено {len(clusters)} унікальних людей (контактів).\n⚙️ Формуємо інтерактивний HTML-звіт...")
        
        html_path = await asyncio.to_thread(create_contacts_html, best_face['crop_path'], clusters, message.from_user.id)
        
        await message.answer_document(FSInputFile(html_path), caption=f"👥 <b>Звіт по контактах (HTML)</b>\nЗнайдено унікальних людей: {len(clusters)}\n\n<i>Відкрийте файл у будь-якому браузері.</i>", parse_mode="HTML")
        await msg.delete()
        
    except Exception as e:
        logging.error(f"Analyze contacts error: {e}")
        await msg.edit_text("⚠️ Помилка під час аналізу контактів. Перевірте логи.")
    finally:
        await state.clear()
        if os.path.exists(local_path): 
            os.remove(local_path)

@router.callback_query(F.data == "analyze_mutual", AnalyzeStates.waiting_for_action)
async def ask_mutual_photo_1(callback: CallbackQuery, state: FSMContext):
    await callback.message.edit_text("🔗 <b>Пошук спільних зв'язків</b>\nНадішліть фото <b>ПЕРШОЇ</b> людини:", parse_mode="HTML")
    await state.set_state(AnalyzeStates.waiting_for_mutual_photo_1)

@router.message(AnalyzeStates.waiting_for_mutual_photo_1, F.photo | F.document)
async def process_mutual_photo_1(message: Message, state: FSMContext):
    uid = uuid.uuid4().hex[:8]
    fid = message.document.file_id if message.document else message.photo[-1].file_id
    local_path = os.path.join(SEARCH_DIR, f"mut1_{uid}.jpg")
    pool = get_engine_pool()
    
    msg = await message.answer("⏳ Обробка першого обличчя...")
    try:
        file = await bot.get_file(fid)
        await bot.download_file(file.file_path, local_path)
        
        async with SEARCH_SEM:
            face1 = await pool.extract_search_face(local_path, SEARCH_DIR, f"m1_{uid}")
            
        if not face1:
            await msg.edit_text("❌ Обличчя не знайдено. Спробуйте ще раз, надіславши фото першої людини.")
            return
            
        await state.update_data(emb_1=face1['embedding'], crop_1=face1['crop_path'])
        await msg.edit_text("✅ Перше фото прийнято.\nТепер надішліть фото <b>ДРУГОЇ</b> людини:")
        await state.set_state(AnalyzeStates.waiting_for_mutual_photo_2)
        
    finally:
        if os.path.exists(local_path): 
            os.remove(local_path)

@router.message(AnalyzeStates.waiting_for_mutual_photo_2, F.photo | F.document)
async def process_mutual_photo_2(message: Message, state: FSMContext):
    data = await state.get_data()
    emb_1 = data.get('emb_1')
    pool = get_engine_pool()
    
    uid = uuid.uuid4().hex[:8]
    fid = message.document.file_id if message.document else message.photo[-1].file_id
    local_path = os.path.join(SEARCH_DIR, f"mut2_{uid}.jpg")
    
    msg = await message.answer("⏳ Обробка другого обличчя...")
    try:
        file = await bot.get_file(fid)
        await bot.download_file(file.file_path, local_path)
        
        async with SEARCH_SEM:
            face2 = await pool.extract_search_face(local_path, SEARCH_DIR, f"m2_{uid}")
            
        if not face2:
            await msg.edit_text("❌ Обличчя на другому фото не знайдено.")
            return
            
        await msg.edit_text("🧠 Витягую графи зв'язків для обох осіб та шукаю перетини...")
        
        mutual_connections = await db.find_mutual_connections(emb_1, face2['embedding'], target_threshold=0.45, cluster_threshold=0.29)
        
        if not mutual_connections:
            await msg.edit_text("🤷 Спільних контактів між цими двома людьми не знайдено.")
            return
            
        await msg.edit_text(f"✅ Знайдено {len(mutual_connections)} спільних знайомих!\n⚙️ Формую інтерактивний HTML-звіт...")
        
        html_path = await asyncio.to_thread(create_mutual_html, data['crop_1'], face2['crop_path'], mutual_connections, message.from_user.id)
        
        await message.answer_document(FSInputFile(html_path), caption=f"🔗 <b>Звіт по спільних зв'язках (HTML)</b>\nЗнайдено спільних знайомих: {len(mutual_connections)}\n\n<i>Відкрийте файл у будь-якому браузері.</i>", parse_mode="HTML")
        await msg.delete()
        
    except Exception as e:
        logging.error(f"Analyze mutual error: {e}")
        await msg.edit_text("⚠️ Помилка під час аналізу зв'язків. Перевірте логи.")
    finally:
        await state.clear()
        if os.path.exists(local_path): 
            os.remove(local_path)


@router.callback_query(F.data == "tg_monitor_top")
async def tg_monitor_top(callback: CallbackQuery, state: FSMContext):
    if callback.from_user.id not in ADMIN_IDS: return
    await state.set_state(ManageStates.tg_add_monitor_top)
    await callback.message.answer("🚀 Надішліть посилання на Telegram-канал. Він буде доданий В ТОП черги і оброблений найпершим:")
    await callback.answer()


@router.message(ManageStates.tg_add_monitor_top)
async def process_tg_monitor_top(message: Message, state: FSMContext):
    link = message.text.strip()
    if not link.startswith("http"):
        await message.answer("❌ Введіть валідне посилання.")
        return
        
    await db.add_tg_channel(link, priority=100)
    await message.answer("✅ Канал додано В ТОП черги! Збір розпочнеться найближчим часом.")
    await state.clear()


def create_contacts_html(ref_crop_path: str, clusters: list, user_id: int) -> str:
    report_path = os.path.join(REPORTS_DIR, f"contacts_report_{user_id}_{uuid.uuid4().hex[:8]}.html")
    
    clusters.sort(key=lambda c: (
        len(set([f.get('page_url') for f in c if f.get('page_url')])),
        len(c)
    ), reverse=True)

    total_found = len(clusters)
    MAX_RECORDS = 550
    warning_text = ""
    if total_found > MAX_RECORDS:
        clusters = clusters[:MAX_RECORDS]
        warning_text = f" <span style='color: #e74c3c; font-weight: bold;'>(Показано ТОП-{MAX_RECORDS} через обмеження розміру)</span>"

    def get_b64_image(filepath):
        if filepath and os.path.exists(filepath):
            with open(filepath, "rb") as img_file:
                return f"data:image/jpeg;base64,{base64.b64encode(img_file.read()).decode('utf-8')}"
        return ""

    ref_img_b64 = get_b64_image(ref_crop_path)

    html_content = [f"""<!DOCTYPE html>
<html lang="uk">
<head>
    <meta charset="UTF-8">
    <meta name="viewport" content="width=device-width, initial-scale=1.0">
    <meta name="referrer" content="no-referrer">
    <title>OSINT: Аналіз контактів</title>
    <style>
        body {{ font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, Helvetica, Arial, sans-serif; background-color: #f4f7f6; color: #333; max-width: 1000px; margin: 0 auto; padding: 20px; line-height: 1.6; }}
        h1 {{ color: #2c3e50; border-bottom: 2px solid #3498db; padding-bottom: 10px; }}
        .header-info {{ background: #fff; padding: 15px; border-radius: 8px; box-shadow: 0 2px 4px rgba(0,0,0,0.1); margin-bottom: 25px; display: flex; align-items: center; justify-content: space-between; }}
        .target-card {{ text-align: center; }}
        .target-card img {{ width: 100px; height: 100px; border-radius: 8px; object-fit: cover; border: 3px solid #e74c3c; }}
        .contact-card {{ background: #fff; padding: 20px; border-radius: 8px; box-shadow: 0 2px 5px rgba(0,0,0,0.05); margin-bottom: 20px; border-left: 5px solid #3498db; }}
        .faces-row {{ display: flex; gap: 10px; margin-bottom: 15px; overflow-x: auto; padding-bottom: 5px; }}
        .faces-row img {{ width: 80px; height: 80px; border-radius: 6px; object-fit: cover; border: 1px solid #ddd; }}
        .full-photo-container {{ text-align: center; margin-top: 15px; margin-bottom: 15px; background: #fdfdfd; padding: 10px; border-radius: 8px; border: 1px dashed #e1e8ed; }}
        .full-photo-container img {{ max-width: 100%; max-height: 500px; border-radius: 8px; box-shadow: 0 2px 4px rgba(0,0,0,0.1); }}
        .links-section {{ background: #f9fbfb; padding: 15px; border-radius: 6px; border: 1px solid #e1e8ed; }}
        h3 {{ margin-top: 0; color: #2c3e50; font-size: 16px; margin-bottom: 10px; }}
        ul {{ margin: 0; padding-left: 20px; font-size: 14px; word-break: break-all; list-style-type: none; padding: 0; }}
        li {{ margin-bottom: 8px; }}
        a {{ color: #3498db; text-decoration: none; font-weight: 500; }}
        a:hover {{ text-decoration: underline; }}
        details {{ margin-top: 10px; background: #e8f4f8; border-radius: 6px; border: 1px solid #bde0ec; }}
        summary {{ padding: 10px; font-weight: bold; cursor: pointer; color: #2980b9; user-select: none; outline: none; border-radius: 6px; }}
        summary:hover {{ background: #d4ebf2; }}
        .details-content {{ padding: 15px; border-top: 1px solid #bde0ec; background: #fff; border-bottom-left-radius: 6px; border-bottom-right-radius: 6px; }}
        hr.divider {{ border: 0; border-top: 1px solid #ecf0f1; margin: 10px 0; }}
    </style>
</head>
<body>
    <h1>OSINT: Аналіз контактів</h1>
    
    <div class="header-info">
        <div>
            <p><strong>Дата генерації:</strong> {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}</p>
            <p><strong>Унікальних людей знайдено:</strong> {total_found}{warning_text}</p>
        </div>
        <div class="target-card">
            <img src="{ref_img_b64}" alt="Еталон">
            <div><strong>TARGET (ЕТАЛОН)</strong></div>
        </div>
    </div>
"""]

    for i, cluster in enumerate(clusters):
        faces_html = "".join([f'<img src="{get_b64_image(f["crop_path"])}" alt="face">' for f in cluster[:5]])
        
        full_photo_html = ""
        for f in cluster:
            url = f.get('photo_url', '')
            if url.startswith('http') and 't.me/c/' not in url:
                img_data = download_image_to_memory(url)
                if img_data:
                    try:
                        img_data.seek(0)
                        b64_img = base64.b64encode(img_data.read()).decode('utf-8')
                        full_photo_html = f'<div class="full-photo-container"><strong>Оригінал спільного фото:</strong><br><img src="data:image/jpeg;base64,{b64_img}" loading="lazy"></div>'
                        break
                    except:
                        pass
        
        pages = {}
        for f in cluster:
            p_url = f.get('page_url', 'Невідома сторінка')
            if p_url not in pages:
                pages[p_url] = {'info': f.get('universal_info', '') or "Немає даних", 'photos': set()}
            ph_url = f.get('photo_url')
            if ph_url: pages[p_url]['photos'].add(ph_url)

        links_html = f'<div class="links-section"><h3>Дані по знайдених сторінках:</h3>'
        
        links_html += f"<details><summary>📄 Показати сторінки ({len(pages)})</summary><div class='details-content'><ul>"
        for p_url, p_data in pages.items():
            if p_url.startswith('http'):
                short_url = p_url[:60] + '...' if len(p_url) > 60 else p_url
                p_link = f"<a href='{p_url}' target='_blank'>☞ {short_url}</a>"
            else:
                p_link = f"<span style='color: #7f8c8d;'>[Локальний файл] {p_url}</span>"
            
            links_html += f"<li>{p_link}<br><span style='font-size: 12.5px; color: #555; display: inline-block; margin-top: 4px;'>{p_data['info']}</span></li><hr class='divider'>"
        links_html += "</ul></div></details>"
        
        all_photos = set()
        for p_data in pages.values():
            all_photos.update(p_data['photos'])
            
        if all_photos:
            links_html += f"<details><summary>📷 Посилання на фото ({len(all_photos)})</summary><div class='details-content'><ul>"
            for ph_url in all_photos:
                if ph_url.startswith('http'):
                    short_ph = ph_url[:60] + '...' if len(ph_url) > 60 else ph_url
                    ph_link = f"🖼 <a href='{ph_url}' target='_blank'>{short_ph}</a>"
                else:
                    ph_link = f"<span style='color: #95a5a6;'>📁 [Локальний файл] {ph_url}</span>"
                links_html += f"<li>{ph_link}</li>"
            links_html += "</ul></div></details>"
            
        links_html += "</div>"

        html_content.append(f"""
        <div class="contact-card">
            <h2 style="margin-top: 0; font-size: 18px; color: #2980b9;">Контакт #{i + 1} (Знайдено спільних фото: {len(cluster)})</h2>
            <div class="faces-row">
                {faces_html}
            </div>
            {full_photo_html}
            {links_html}
        </div>
        """)

    html_content.append("</body></html>")

    with codecs.open(report_path, "w", "utf-8") as f:
        f.write("".join(html_content))
        
    return report_path


def create_mutual_html(crop_1: str, crop_2: str, mutual_connections: list, user_id: int) -> str:
    report_path = os.path.join(REPORTS_DIR, f"mutual_report_{user_id}_{uuid.uuid4().hex[:8]}.html")
    
    mutual_connections.sort(key=lambda x: (
        len(set([f.get('page_url') for f in x['cluster_a'] if f.get('page_url')])) + 
        len(set([f.get('page_url') for f in x['cluster_b'] if f.get('page_url')])),
        len(x['contact_faces'])
    ), reverse=True)

    total_found = len(mutual_connections)
    MAX_RECORDS = 550
    warning_text = ""
    if total_found > MAX_RECORDS:
        mutual_connections = mutual_connections[:MAX_RECORDS]
        warning_text = f" <span style='color: #e74c3c; font-weight: bold;'>(Показано ТОП-{MAX_RECORDS} через обмеження розміру файлу)</span>"

    def get_b64_image(filepath):
        if filepath and os.path.exists(filepath):
            with open(filepath, "rb") as img_file:
                return f"data:image/jpeg;base64,{base64.b64encode(img_file.read()).decode('utf-8')}"
        return ""

    img1_b64 = get_b64_image(crop_1)
    img2_b64 = get_b64_image(crop_2)

    html_content = [f"""<!DOCTYPE html>
<html lang="uk">
<head>
    <meta charset="UTF-8">
    <meta name="viewport" content="width=device-width, initial-scale=1.0">
    <title>OSINT: Спільні зв'язки</title>
    <style>
        body {{ font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, Helvetica, Arial, sans-serif; background-color: #f4f7f6; color: #333; max-width: 1000px; margin: 0 auto; padding: 20px; line-height: 1.6; }}
        h1 {{ color: #2c3e50; border-bottom: 2px solid #3498db; padding-bottom: 10px; }}
        .header-info {{ background: #fff; padding: 15px; border-radius: 8px; box-shadow: 0 2px 4px rgba(0,0,0,0.1); margin-bottom: 25px; display: flex; align-items: center; justify-content: space-between; }}
        .targets {{ display: flex; gap: 20px; }}
        .target-card {{ text-align: center; }}
        .target-card img {{ width: 100px; height: 100px; border-radius: 8px; object-fit: cover; border: 3px solid #34495e; }}
        .contact-card {{ background: #fff; padding: 20px; border-radius: 8px; box-shadow: 0 2px 5px rgba(0,0,0,0.05); margin-bottom: 20px; border-left: 5px solid #2ecc71; }}
        .faces-row {{ display: flex; gap: 10px; margin-bottom: 15px; overflow-x: auto; padding-bottom: 5px; }}
        .faces-row img {{ width: 80px; height: 80px; border-radius: 6px; object-fit: cover; border: 1px solid #ddd; }}
        .full-photo-container {{ text-align: center; margin-top: 15px; margin-bottom: 15px; background: #fdfdfd; padding: 10px; border-radius: 8px; border: 1px dashed #e1e8ed; }}
        .full-photo-container img {{ max-width: 100%; max-height: 500px; border-radius: 8px; box-shadow: 0 2px 4px rgba(0,0,0,0.1); }}
        .links-section {{ display: flex; flex-wrap: wrap; gap: 20px; }}
        .links-column {{ flex: 1; min-width: 300px; background: #f9fbfb; padding: 15px; border-radius: 6px; border: 1px solid #e1e8ed; }}
        h3 {{ margin-top: 0; color: #2c3e50; font-size: 16px; margin-bottom: 10px; }}
        ul {{ margin: 0; padding-left: 20px; font-size: 14px; word-break: break-all; list-style-type: none; padding: 0; }}
        li {{ margin-bottom: 8px; }}
        a {{ color: #3498db; text-decoration: none; font-weight: 500; }}
        a:hover {{ text-decoration: underline; }}
        details {{ margin-top: 10px; background: #e8f4f8; border-radius: 6px; border: 1px solid #bde0ec; }}
        summary {{ padding: 10px; font-weight: bold; cursor: pointer; color: #2980b9; user-select: none; outline: none; border-radius: 6px; }}
        summary:hover {{ background: #d4ebf2; }}
        .details-content {{ padding: 15px; border-top: 1px solid #bde0ec; background: #fff; border-bottom-left-radius: 6px; border-bottom-right-radius: 6px; }}
        hr.divider {{ border: 0; border-top: 1px solid #ecf0f1; margin: 10px 0; }}
    </style>
</head>
<body>
    <h1>OSINT: Аналіз спільних зв'язків</h1>
    
    <div class="header-info">
        <div>
            <p><strong>Дата генерації:</strong> {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}</p>
            <p><strong>Знайдено спільних знайомих:</strong> {total_found}{warning_text}</p>
        </div>
        <div class="targets">
            <div class="target-card">
                <img src="{img1_b64}" alt="Особа 1">
                <div><strong>Особа 1</strong></div>
            </div>
            <div class="target-card">
                <img src="{img2_b64}" alt="Особа 2">
                <div><strong>Особа 2</strong></div>
            </div>
        </div>
    </div>
"""]

    for i, mutual in enumerate(mutual_connections):
        faces = mutual['contact_faces']
        faces_html = "".join([f'<img src="{get_b64_image(f["crop_path"])}" alt="face">' for f in faces[:5]])
        
        full_photo_html = ""
        for f in faces:
            url = f.get('photo_url', '')
            if url.startswith('http') and 't.me/c/' not in url:
                img_data = download_image_to_memory(url)
                if img_data:
                    try:
                        img_data.seek(0)
                        b64_img = base64.b64encode(img_data.read()).decode('utf-8')
                        full_photo_html = f'<div class="full-photo-container"><strong>Оригінал спільного фото:</strong><br><img src="data:image/jpeg;base64,{b64_img}" loading="lazy"></div>'
                        break
                    except:
                        pass

        def build_side(title, cluster):
            pages = {}
            for f in cluster:
                p_url = f.get('page_url', 'Невідома сторінка')
                if p_url not in pages:
                    pages[p_url] = {'info': f.get('universal_info', '') or "Немає даних", 'photos': set()}
                ph_url = f.get('photo_url')
                if ph_url: pages[p_url]['photos'].add(ph_url)
            
            html = f'<div class="links-column"><h3>{title}</h3>'
            
            html += f"<details><summary>📄 Показати сторінки ({len(pages)})</summary><div class='details-content'><ul>"
            for p_url, p_data in pages.items():
                if p_url.startswith('http'):
                    short_url = p_url[:60] + '...' if len(p_url) > 60 else p_url
                    p_link = f"<a href='{p_url}' target='_blank'>☞ {short_url}</a>"
                else:
                    p_link = f"<span style='color: #7f8c8d;'>[Локальний файл] {p_url}</span>"
                
                html += f"<li>{p_link}<br><span style='font-size: 12.5px; color: #555; display: inline-block; margin-top: 4px;'>{p_data['info']}</span></li><hr class='divider'>"
            html += "</ul></div></details>"
            
            all_photos = set()
            for p_data in pages.values():
                all_photos.update(p_data['photos'])
                
            if all_photos:
                html += f"<details><summary>📷 Посилання на фото ({len(all_photos)})</summary><div class='details-content'><ul>"
                for ph_url in all_photos:
                    if ph_url.startswith('http'):
                        short_ph = ph_url[:60] + '...' if len(ph_url) > 60 else ph_url
                        ph_link = f"🖼 <a href='{ph_url}' target='_blank'>{short_ph}</a>"
                    else:
                        ph_link = f"<span style='color: #95a5a6;'>📁 [Локальний файл] {ph_url}</span>"
                    html += f"<li>{ph_link}</li>"
                html += "</ul></div></details>"
            
            html += "</div>"
            return html

        col_a = build_side("Зв'язки з Особою 1", mutual['cluster_a'])
        col_b = build_side("Зв'язки з Особою 2", mutual['cluster_b'])

        html_content.append(f"""
        <div class="contact-card">
            <h2 style="margin-top: 0; font-size: 18px; color: #27ae60;">Спільний контакт #{i + 1}</h2>
            <div class="faces-row">
                {faces_html}
            </div>
            {full_photo_html}
            <div class="links-section">
                {col_a}
                {col_b}
            </div>
        </div>
        """)

    html_content.append("</body></html>")

    with codecs.open(report_path, "w", "utf-8") as f:
        f.write("".join(html_content))
        
    return report_path


@router.callback_query(F.data == "add_vk_top")
async def add_vk_top(callback: CallbackQuery, state: FSMContext):
    if callback.from_user.id not in ADMIN_IDS: return
    await state.set_state(ManageStates.waiting_for_vk_id)
    await callback.message.answer("Надішліть цифровий ID (або список) ВКонтакте АБО .txt файл з ID:")
    await callback.answer()

@router.callback_query(F.data == "add_ok_top")
async def add_ok_top(callback: CallbackQuery, state: FSMContext):
    if callback.from_user.id not in ADMIN_IDS: return
    await state.set_state(ManageStates.waiting_for_ok_id)
    await callback.message.answer("Надішліть цифровий ID (або список) Однокласників АБО .txt файл з ID:")
    await callback.answer()

@router.callback_query(F.data == "parse_singlefile_html")
async def request_singlefile_html(callback: CallbackQuery, state: FSMContext):
    if callback.from_user.id not in ADMIN_IDS: return
    await state.set_state(ManageStates.waiting_for_singlefile_html)
    text = (
        "📸 <b>ХАРВЕСТ FB/IG (Офлайн файли)</b>\n\n"
        "Надішліть сюди збережену сторінку (формат <b>.mhtml</b> або <b>.html</b>).\n"
        "<i>Бот розпакує архів (чи HTML від SingleFile) і витягне всі фото, імена та міста.</i>"
    )
    await callback.message.answer(text, parse_mode="HTML")
    await callback.answer()


async def daily_cleaner_task():
    while True:
        await asyncio.sleep(86400) 
        logging.info("🧹 Запуск автоматичного нічного очищення дублікатів...")
        
        states = {
            "vk": vk_active_event.is_set(),
            "ok": ok_active_event.is_set(),
            "fb_np": fbig_noproxy_active_event.is_set(),
            "wf": web_fast_active_event.is_set(),
            "wd": web_deep_active_event.is_set(),
            "tg": tg_active_event.is_set(),
            "loc": local_folder_active_event.is_set()
        }
        
        vk_active_event.clear()
        ok_active_event.clear()
        fbig_noproxy_active_event.clear()
        web_fast_active_event.clear()
        web_deep_active_event.clear()
        tg_active_event.clear()
        local_folder_active_event.clear()
        
        await asyncio.sleep(30)
        
        try:
            deleted = await db.run_daily_cleanup(days=1)
            logging.info(f"✅ Авто-очищення завершено. Видалено абсолютних дублікатів: {deleted}")
        except Exception as e:
            logging.error(f"Помилка при авто-очищенні: {e}")
        finally:
            if states["vk"]: vk_active_event.set()
            if states["ok"]: ok_active_event.set()
            if states["fb_np"]: fbig_noproxy_active_event.set()
            if states["wf"]: web_fast_active_event.set()
            if states["wd"]: web_deep_active_event.set()
            if states["tg"]: tg_active_event.set()
            if states["loc"]: local_folder_active_event.set()


async def local_folder_worker_loop():
    logging.info("🚀 Фоновий воркер локальної папки (Offline HTML) запущено.")
    
    while True:
        await local_folder_active_event.wait()
        
        try:
            files = [f for f in os.listdir(OFFLINE_HTML_DIR) if f.endswith(('.mhtml', '.html'))]
            if not files:
                await asyncio.sleep(10)
                continue
                
            for filename in files:
                if not local_folder_active_event.is_set():
                    break
                    
                file_path = os.path.join(OFFLINE_HTML_DIR, filename)
                try:
                    logging.info(f"📁 [Local Folder] Початок обробки: {filename}")
                    
                    with open(file_path, 'rb') as f:
                        file_bytes = f.read()
                        
                    await process_offline_file(file_bytes, filename)
                    
                    if os.path.exists(file_path):
                        os.remove(file_path)
                        logging.info(f"🗑 [Local Folder] Файл {filename} успішно оброблено та НАЗАВЖДИ ВИДАЛЕНО з диска.")
                        
                except Exception as e:
                    logging.error(f"❌ [Local Folder] Помилка обробки файлу {filename}: {e}")
                    await asyncio.sleep(2)
                    
        except Exception as global_e:
            logging.error(f"⚠️ [Local Folder] Глобальна помилка: {global_e}")
            
        await asyncio.sleep(5)


@router.callback_query(F.data == "web_task_start")
async def web_task_start(callback: CallbackQuery, state: FSMContext):
    if callback.from_user.id not in ADMIN_IDS: return
    kb = InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(text="⚡ Швидкий (AIOHTTP)", callback_data="web_parser_fast")],
        [InlineKeyboardButton(text="🤖 Глибокий (Playwright)", callback_data="web_parser_deep")]
    ])
    await state.set_state(ManageStates.web_task_test_url)
    await callback.message.answer("Оберіть движок парсера для тестування сайту:", reply_markup=kb)
    await callback.answer()

@router.callback_query(ManageStates.web_task_test_url, F.data.in_(["web_parser_fast", "web_parser_deep"]))
async def process_web_parser_type(callback: CallbackQuery, state: FSMContext):
    p_type = "fast" if callback.data == "web_parser_fast" else "deep"
    await state.update_data(parser_type=p_type)
    await callback.message.edit_text(f"Парсер обрано: <b>{p_type.upper()}</b>.\nНадішліть ОДНЕ тестове посилання (типову сторінку майстра/профілю):", parse_mode="HTML")

@router.message(ManageStates.web_task_test_url, F.text.startswith("http"))
async def process_web_test_url(message: Message, state: FSMContext):
    url = message.text.strip()
    data = await state.get_data()
    p_type = data['parser_type']

    msg = await message.answer("⏳ Виконую тестовий парсинг та аналіз сторінки... Це може зайняти хвилину.")
    
    report_path, text_opts, photo_opts = await run_web_test(url, p_type, message.from_user.id)

    await state.update_data(text_opts=text_opts, photo_opts=photo_opts)
    await state.set_state(ManageStates.web_task_text_ids)

    await message.answer_document(FSInputFile(report_path), caption="📊 <b>Тестовий звіт (HTML)</b>\nВідкрийте файл у браузері, щоб побачити знайдені блоки.\n\nВведіть <b>ID Текстових блоків</b>, які потрібно зберегти (наприклад: 1, 3).\n<i>Введіть 0, щоб зберегти усі можливі тексти.</i>", parse_mode="HTML")
    await msg.delete()

@router.message(ManageStates.web_task_text_ids)
async def process_text_ids(message: Message, state: FSMContext):
    ids = [i.strip() for i in message.text.replace('.', ',').split(',')]
    data = await state.get_data()
    text_opts = data['text_opts']
    
    selected_text_keys = []
    keys_list = list(text_opts.keys())

    if "0" in ids:
        selected_text_keys = keys_list
    else:
        for i in ids:
            if i.isdigit() and 1 <= int(i) <= len(keys_list):
                selected_text_keys.append(keys_list[int(i)-1])

    await state.update_data(selected_text_keys=selected_text_keys)
    await state.set_state(ManageStates.web_task_photo_ids)
    await message.answer("✅ Текст налаштовано.\n\nТепер введіть <b>ID Блоків з Фото</b>, які потрібно обробити нейромережею (наприклад: 1, 4).\n<i>Введіть 0, щоб обробляти всі знайдені фото.</i>", parse_mode="HTML")

@router.message(ManageStates.web_task_photo_ids)
async def process_photo_ids(message: Message, state: FSMContext):
    ids = [i.strip() for i in message.text.replace('.', ',').split(',')]
    data = await state.get_data()
    photo_opts = data['photo_opts']
    
    selected_photo_keys = []
    keys_list = list(photo_opts.keys())

    if "0" in ids:
        selected_photo_keys = keys_list
    else:
        for i in ids:
            if i.isdigit() and 1 <= int(i) <= len(keys_list):
                selected_photo_keys.append(keys_list[int(i)-1])

    await state.update_data(selected_photo_keys=selected_photo_keys)
    await state.set_state(ManageStates.web_task_target_urls)
    await message.answer("✅ Фото налаштовано.\n\nНадішліть фінальний <b>список посилань</b> (текстом або .txt файлом) для масового запуску за цими правилами:")

@router.message(ManageStates.web_task_target_urls)
async def process_web_urls_final(message: Message, state: FSMContext):
    urls = await _extract_urls_from_message(message)
    if not urls:
        await message.answer("❌ Не знайдено валідних посилань (http...).")
        return

    data = await state.get_data()
    config = {
        "text": data['selected_text_keys'],
        "photos": data['selected_photo_keys']
    }
    p_type = data['parser_type']

    if p_type == "fast":
        await db.add_web_fast_urls(urls, config=config)
        q_name = "ШВИДКОГО"
    else:
        await db.add_web_urls(urls, priority=0, config=config)
        q_name = "ГЛИБОКОГО"

    await state.clear()
    await message.answer(f"✅ Додано <b>{len(urls)}</b> завдань до черги <b>{q_name}</b> парсера.\nВоркер використовує ваші індивідуальні налаштування збору.", parse_mode="HTML")


def extract_structured_info(soup):
    result = {}
    h1 = soup.find('h1')
    if h1 and h1.text.strip(): result['H1 (Головний заголовок)'] = h1.get_text(separator=" ", strip=True)

    title = soup.find('title')
    if title and title.text.strip(): result['Title (Заголовок вкладки)'] = title.get_text(separator=" ", strip=True)

    desc = soup.find('meta', attrs={'name': 'description'}) or soup.find('meta', attrs={'property': 'og:description'})
    if desc and desc.get('content', '').strip(): result['Meta Description (Опис)'] = desc.get('content').strip()

    schema_names = []
    for ip in soup.find_all(attrs={"itemprop": "name"}):
        t = ip.get_text(separator=" ", strip=True)
        if t and len(t) > 2: schema_names.append(t)
    if schema_names: result['Schema.org (Мікророзмітка)'] = " | ".join(set(schema_names))

    class_names = []
    for selector in ['.name', '.profession', '.master-name', '.profile-name', '.user-name', '.title']:
        for el in soup.select(selector):
            t = el.get_text(separator=" ", strip=True)
            if t and len(t) > 2: class_names.append(t)
    if class_names: result['CSS Classes (Імена з верстки)'] = " | ".join(set(class_names))
    return result

def extract_structured_urls(html_content, soup, base_url):
    result = {'og_image': set(), 'img_src': set(), 'bg_image': set(), 'base64': set(), 'regex': set()}

    for u in RE_GENERAL_NEW.findall(html_content):
        result['regex'].add(u)

    if soup:
        og_img = soup.find('meta', property='og:image')
        if og_img and og_img.get('content'): result['og_image'].add(og_img.get('content'))

        for tag in soup.find_all(['img', 'div', 'span', 'a']):
            for attr in ['src', 'data-src', 'data-original', 'data-lazy-src', 'href']:
                val = tag.get(attr)
                if val and isinstance(val, str) and ('.jpg' in val.lower() or '.png' in val.lower() or '.webp' in val.lower()):
                    result['img_src'].add(val)
            srcset = tag.get('srcset')
            if srcset and isinstance(srcset, str):
                for part in srcset.split(','):
                    clean_src = part.strip().split(' ')[0]
                    if clean_src: result['img_src'].add(clean_src)

            style = tag.get('style', '')
            if 'background-image' in style.lower():
                match = re.search(r'url\([\'"]?(.*?)[\'"]?\)', style)
                if match: result['bg_image'].add(match.group(1))

    for b in B64_PATTERN_NEW.findall(html_content):
        result['base64'].add(b.replace('\\/', '/'))

    for key in ['og_image', 'img_src', 'bg_image', 'regex']:
        cleaned = set()
        for u in result[key]:
            u = u.replace('\\/', '/')
            full_url = urljoin(base_url, u)
            clean_u = full_url.replace('&amp;', '&').replace('\\u0026', '&')
            clean_u = re.sub(r'["\',;)]+$', '', clean_u)
            if "svg" not in clean_u.lower() and "emoji" not in clean_u.lower() and clean_u.startswith('http'):
                cleaned.add(clean_u)
        result[key] = list(cleaned)

    result['base64'] = list(result['base64'])
    return {k: v for k, v in result.items() if v}


def extract_meta_info(soup, page_url, html_content=""):
    og_title_tag = soup.find('meta', property='og:title')
    raw_title = og_title_tag.get('content') if og_title_tag else (soup.title.string if soup.title else "")
    raw_title = str(raw_title).strip() if raw_title else ""

    name = ""
    username = ""
    platform = "web"
    page_url_lower = page_url.lower()

    forbidden_names = [
        "home", "головна", "главная", "search", "пошук", "поиск", "explore", "цікаве", "интересное", 
        "reels", "messages", "повідомлення", "сообщения", "notifications", "сповіщення", "уведомления", 
        "create", "створити", "создать", "profile", "профіль", "профиль", "instagram", "unknown user", 
        "more", "більше", "еще", "options", "опції", "опции", "log in", "увійти", "войти", "facebook"
    ]

    if "instagram.com" in page_url_lower or raw_title.lower() == "instagram" or "instagram" in html_content[:2000].lower():
        platform = "instagram"
        
        url_m = re.search(r'instagram\.com/([^/?#]+)', page_url_lower)
        if url_m and url_m.group(1).lower() not in forbidden_names:
            username = url_m.group(1).strip()

        if raw_title and raw_title.lower() != "instagram":
            match = re.search(r'^(.*?)\s*(?:\(|•|-)\s*@?([A-Za-z0-9_.-]+)', raw_title)
            if match:
                n = match.group(1).strip()
                if not re.search(r'\d+\s*(допис|post|follower|підпис|читач)', n.lower()) and n.lower() not in forbidden_names:
                    name = n
                if not username:
                    username = match.group(2).strip()

        if not username or not name:
            for h2 in soup.find_all('h2', attrs={'dir': 'auto'}):
                text = h2.get_text(strip=True)
                if text and text.lower() not in forbidden_names and not re.search(r'\s', text):
                    if not username: username = text
                    break
            
            for span in soup.find_all('span', attrs={'dir': 'auto'}):
                txt = span.get_text(strip=True)
                if txt and txt != username and len(txt) > 1:
                    if not re.search(r'\d+\s*(допис|post|follower|following|підпис|читач)', txt.lower()):
                        if txt.lower() not in forbidden_names:
                            if not name: name = txt
                            break

        if not username: username = "Profile"
        if not name: name = "Instagram User"
        universal_info = f"{name} (@{username}) | Instagram"

    elif "facebook.com" in page_url_lower or raw_title.lower() == "facebook" or "facebook" in html_content[:2000].lower():
        platform = "facebook"
        h1 = soup.find('h1')
        if h1: name = h1.get_text(separator=' ', strip=True)
        elif raw_title and raw_title.lower() != "facebook": name = raw_title.split('|')[0].strip()
        else: name = "Facebook Profile"
        
        intro_parts = []
        list_items = soup.find_all(attrs={"role": "listitem"})
        for item in list_items:
            txt = item.get_text(" ", strip=True)
            if txt and 4 < len(txt) < 150 and txt not in intro_parts:
                intro_parts.append(txt)
        parts = [name]
        if intro_parts: parts.extend(intro_parts[:4])
        universal_info = " | ".join(parts) + " | Facebook"
    else:
        universal_info = f"{raw_title} | Website" if raw_title else "Website"

    return name, username, platform, universal_info


async def get_image_as_base64_from_page(page, url):
    try:
        b64_data = await page.evaluate("""(url) => {
            return new Promise((resolve) => {
                const img = Array.from(document.querySelectorAll('img')).find(el => el.src === url || el.src.includes(url.split('/').pop()));
                if (!img || !img.complete || img.naturalWidth === 0) { resolve(null); return; }
                try {
                    const canvas = document.createElement('canvas');
                    canvas.width = img.naturalWidth;
                    canvas.height = img.naturalHeight;
                    canvas.getContext('2d').drawImage(img, 0, 0);
                    resolve(canvas.toDataURL('image/jpeg', 0.9).split(',')[1]);
                } catch (e) { resolve(null); }
            });
        }""", url)
        if b64_data: return base64.b64decode(b64_data)
    except: pass
    return None

async def run_web_test(url: str, p_type: str, user_id: int):
    import random
    import asyncio
    import os
    import re
    import uuid
    import base64
    import aiohttp
    import logging
    from bs4 import BeautifulSoup
    from playwright.async_api import async_playwright

    html_content, soup, screenshot_path = "", None, ""
    REPORTS_DIR = os.path.join(BASE_DIR, "reports")
    
    text_opts = {}
    photo_opts = {}
    previews_b64 = {} 
    cropped_faces_b64 = [] 
    pool = get_engine_pool()

    if p_type == "fast":
        async with aiohttp.ClientSession() as session:
            headers = {'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64)', 'Upgrade-Insecure-Requests': '1'}
            async with session.get(url, headers=headers, timeout=15) as resp:
                html_content = await resp.text()
        soup = BeautifulSoup(html_content, 'html.parser')
        
        text_opts = extract_structured_info(soup)
        photo_opts = extract_structured_urls(html_content, soup, url)
        
        async with aiohttp.ClientSession() as fetch_session:
            for k, urls in photo_opts.items():
                previews_b64[k] = []
                if k == "base64":
                    for b64 in urls[:15]:
                        previews_b64[k].append(b64)
                        try:
                            img_bytes = base64.b64decode(b64)
                            faces = await pool.extract_faces(img_bytes, CROPS_DIR, f"test_b64_{uuid.uuid4().hex[:4]}", timeout=30.0)
                            for f in faces:
                                with open(f['crop_path'], "rb") as crop_f:
                                    cropped_faces_b64.append(base64.b64encode(crop_f.read()).decode('utf-8'))
                                os.remove(f['crop_path'])
                        except Exception:
                            pass
                    continue

                for u in urls[:5]:
                    try:
                        async with fetch_session.get(u, headers=headers, timeout=5) as r:
                            if r.status == 200:
                                img_bytes = await r.read()
                                b64 = base64.b64encode(img_bytes).decode('utf-8')
                                previews_b64[k].append(b64)
                                
                                faces = await pool.extract_faces(img_bytes, CROPS_DIR, f"test_url_{uuid.uuid4().hex[:4]}", timeout=30.0)
                                for f in faces:
                                    with open(f['crop_path'], "rb") as crop_f:
                                        cropped_faces_b64.append(base64.b64encode(crop_f.read()).decode('utf-8'))
                                    os.remove(f['crop_path'])
                    except Exception:
                        pass

    else:
        safe_name = re.sub(r'[^a-zA-Z0-9]', '_', url.split('//')[-1])[:30]
        screenshot_path = os.path.join(REPORTS_DIR, f"test_{safe_name}.png")
        
        cdp_url = get_kasm_cdp_url()
        if not ensure_kasm_cdp_bridge():
            logging.error("❌ Kasm CDP недоступний для тесту.")
            return "", {}, {}
            
        async with async_playwright() as p:
            browser = await p.chromium.connect_over_cdp(cdp_url)
            # Окреме повноекранне вікно для тесту, щоб не чіпати вікно FB/IG
            context = await browser.new_context(
                no_viewport=True,
                locale="uk-UA",
                timezone_id="Europe/Kyiv"
            )
            await context.add_init_script("""
                Object.defineProperty(navigator, 'webdriver', { get: () => undefined });
                window.chrome = { runtime: {} };
            """)
            page = await context.new_page()
            
            try:
                await page.goto(url, wait_until="domcontentloaded", timeout=45000)
                await asyncio.sleep(1.5)
                
                CF_TITLES = [
                    "just a moment", "attention required", "please wait",
                    "checking your browser", "access denied",
                    "трохи зачекайте", "одну секунду", "зачекайте",
                    "подождите", "проверка", "cloudflare"
                ]

                def is_cf_title(t_str: str) -> bool:
                    t = (t_str or "").lower()
                    return any(s in t for s in CF_TITLES)

                def is_cf_body(b_str: str) -> bool:
                    b = (b_str or "").lower()
                    return any(s in b for s in [
                        "verify you are human",
                        "checking if the site connection is secure",
                        "cf-browser-verification",
                        "challenge-platform",
                        "cf-turnstile",
                    ])

                for attempt in range(6):
                    title = (await page.title()).lower()
                    try:
                        body = (await page.locator("body").inner_text(timeout=2000))[:2000]
                    except Exception:
                        body = ""

                    still_cf_title = is_cf_title(title)
                    still_cf_body = is_cf_body(body)

                    cf_iframes = await page.locator("iframe[src*='cloudflare'], iframe[src*='turnstile']").all()
                    has_cf_iframe = False
                    for fr in cf_iframes:
                        try:
                            box = await fr.bounding_box()
                            if box and box["width"] > 10 and box["height"] > 10:
                                has_cf_iframe = True
                                break
                        except Exception:
                            pass

                    if not still_cf_title and not still_cf_body and not has_cf_iframe:
                        break

                    for i, fr in enumerate(cf_iframes):
                        try:
                            box = await fr.bounding_box()
                            if not box or box["width"] < 10 or box["height"] < 10:
                                continue
                            cx = box["x"] + 25
                            cy = box["y"] + box["height"] / 2
                            await page.mouse.move(cx + random.uniform(80, 180), cy + random.uniform(-40, 40), steps=10)
                            await asyncio.sleep(random.uniform(0.2, 0.4))
                            await page.mouse.move(cx, cy, steps=8)
                            await asyncio.sleep(random.uniform(0.15, 0.3))
                            await page.mouse.click(cx, cy, delay=random.randint(90, 180))
                            break
                        except Exception:
                            pass

                    await asyncio.sleep(3.0)

                await smart_human_scroll(page, steps=8)
                    
                html_content = await page.content()
                soup = BeautifulSoup(html_content, 'html.parser')
                await page.screenshot(path=screenshot_path, full_page=True)
                
                text_opts = extract_structured_info(soup)
                photo_opts = extract_structured_urls(html_content, soup, url)
                
                for k, urls in photo_opts.items():
                    previews_b64[k] = []
                    if k == "base64":
                        for b64 in urls[:15]:
                            previews_b64[k].append(b64)
                            try:
                                img_bytes = base64.b64decode(b64)
                                faces = await pool.extract_faces(img_bytes, CROPS_DIR, f"test_b64_{uuid.uuid4().hex[:4]}", timeout=30.0)
                                for f in faces:
                                    with open(f['crop_path'], "rb") as crop_f:
                                        cropped_faces_b64.append(base64.b64encode(crop_f.read()).decode('utf-8'))
                                    os.remove(f['crop_path'])
                            except Exception:
                                pass
                        continue

                    for u in urls[:5]:
                        try:
                            img_bytes = await get_image_as_base64_from_page(page, u)
                            if not img_bytes:
                                r = await page.request.get(u, timeout=5000)
                                if r.ok: 
                                    img_bytes = await r.body()
                            
                            if img_bytes:
                                b64 = base64.b64encode(img_bytes).decode('utf-8')
                                previews_b64[k].append(b64)
                                
                                faces = await pool.extract_faces(img_bytes, CROPS_DIR, f"test_url_{uuid.uuid4().hex[:4]}", timeout=30.0)
                                for f in faces:
                                    with open(f['crop_path'], "rb") as crop_f:
                                        cropped_faces_b64.append(base64.b64encode(crop_f.read()).decode('utf-8'))
                                    os.remove(f['crop_path'])
                        except Exception:
                            pass
            except Exception as e:
                logging.error(f"Test parse error: {e}")
            finally:
                try:
                    await context.close()
                except Exception:
                    pass

    report_path = os.path.join(REPORTS_DIR, f"test_report_{user_id}_{uuid.uuid4().hex[:6]}.html")
    
    html_str = f"<html><head><meta charset='utf-8'><meta name='referrer' content='no-referrer'><style>body{{font-family:Arial; padding:20px; background:#f4f7f6;}} .block{{background:#fff; border-left:4px solid #3498db; padding:15px; margin-bottom:15px; border-radius:5px; box-shadow:0 1px 3px rgba(0,0,0,0.1);}} .faces-container{{border-left:4px solid #2ecc71 !important;}} img{{max-width:150px; max-height:150px; margin:5px; border-radius:5px; object-fit:cover;}}</style></head><body>"
    html_str += f"<h1>Тестовий звіт парсингу ({p_type.upper()})</h1><p><b>URL:</b> <a href='{url}'>{url}</a></p>"

    html_str += "<h2>📝 Текстові блоки</h2>"
    for idx, (k, v) in enumerate(text_opts.items(), 1):
        html_str += f"<div class='block'><h3>ID: {idx} (Джерело: {k})</h3><p><i>{v}</i></p></div>"

    html_str += "<h2>🤖 Розпізнані обличчя (Кропи для БД)</h2>"
    if cropped_faces_b64:
        html_str += "<div class='block faces-container'>"
        for b64 in cropped_faces_b64:
            html_str += f"<img src='data:image/jpeg;base64,{b64}'>"
        html_str += "</div>"
    else:
        html_str += "<div class='block faces-container'><p>Нейромережа не змогла знайти обличчя на цій сторінці.</p></div>"

    html_str += "<h2>🖼 Знайдені блоки фотографій</h2>"
    for idx, (k, urls) in enumerate(photo_opts.items(), 1):
        html_str += f"<div class='block'><h3>ID: {idx} (Тип: {k}) - Знайдено фото: {len(urls)}</h3>"
        previews = previews_b64.get(k, [])
        if previews:
            for b64 in previews: 
                html_str += f"<img src='data:image/jpeg;base64,{b64}' loading='lazy'>"
        elif urls:
            html_str += "<p><i>Оригінальні посилання:</i></p>"
            for u in urls[:5]: 
                html_str += f"<img src='{u}' loading='lazy'>"
        else:
            html_str += "<p>Фотографій не знайдено.</p>"
        html_str += "</div>"

    if screenshot_path and os.path.exists(screenshot_path):
        with open(screenshot_path, "rb") as sf:
            s_b64 = base64.b64encode(sf.read()).decode('utf-8')
        html_str += f"<h2>Скриншот сторінки</h2><img style='max-width:100%; max-height:none;' src='data:image/png;base64,{s_b64}'>"
        os.remove(screenshot_path)

    html_str += "</body></html>"
    with open(report_path, "w", encoding="utf-8") as f:
        f.write(html_str)

    return report_path, text_opts, photo_opts

async def web_fast_worker_loop():
    import traceback
    import base64
    import asyncio
    import os
    import uuid
    import aiohttp
    import logging
    from bs4 import BeautifulSoup
    from urllib.parse import urlparse
    from playwright.async_api import async_playwright
    
    logging.info("🚀 Фоновий воркер WEB (Fast) запущено.")
    consecutive_failures = 0
    failure_cache = []
    processed_pages = 0
    total_faces_session = 0
    pool = get_engine_pool()
    
    while True:
        await web_fast_active_event.wait()
        try:
            tasks = await db.get_web_fast_batch(1)
            if not tasks:
                await asyncio.sleep(10)
                continue

            task = tasks[0]
            current_url = task['url']
            config = task.get('config', {})
            faces_saved = 0
            status_flag = "success"
            error_detail = "Успішно"
            html_content = ""
            
            fast_text_opts = {}
            fast_photo_opts = {}
            fast_cropped_faces_b64 = []

            logging.info(f"▶️ [WEB FAST] Початок обробки: {current_url}")

            async with aiohttp.ClientSession() as session:
                headers = {'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64)'}
                try:
                    async with session.get(current_url, headers=headers, timeout=15) as resp:
                        html_content = await resp.text()
                        soup = BeautifulSoup(html_content, 'html.parser')
                        title_text = soup.find('title').text.strip().lower() if soup.find('title') else ""
                        
                        struct_info = extract_structured_info(soup)
                        fast_text_opts = {k: v for k, v in struct_info.items() if k in config.get('text', list(struct_info.keys()))}
                        
                        struct_urls = extract_structured_urls(html_content, soup, current_url)
                        fast_photo_opts = {k: v for k, v in struct_urls.items() if k in config.get('photos', list(struct_urls.keys()))}
                        
                        if resp.status in [403, 503] or any(x in title_text for x in ["just a moment", "attention required"]):
                            status_flag = "blocked"
                            error_detail = f"Блокування доступу (Статус {resp.status} / Cloudflare)"
                        else:
                            info_parts = list(fast_text_opts.values())
                            final_info = " | ".join(info_parts)[:800] if info_parts else "Невідомий профіль"

                            target_urls = set()
                            for k, urls in fast_photo_opts.items():
                                if k != "base64": 
                                    target_urls.update(urls)

                            if "base64" in fast_photo_opts:
                                for b64 in fast_photo_opts["base64"]:
                                    try:
                                        img_bytes = base64.b64decode(b64)
                                        if len(img_bytes) > 800:
                                            prefix = f"wf_{uuid.uuid4().hex[:6]}_b64"
                                            faces = await pool.extract_faces(img_bytes, CROPS_DIR, prefix, timeout=30.0)
                                            if faces:
                                                for face in faces:
                                                    try:
                                                        with open(face['crop_path'], "rb") as crop_f:
                                                            fast_cropped_faces_b64.append(base64.b64encode(crop_f.read()).decode('utf-8'))
                                                    except Exception:
                                                        pass
                                                await db.process_faces_batch(faces, 'web', current_url, current_url, final_info)
                                                faces_saved += len(faces)
                                    except Exception:
                                        pass

                            async def fetch_and_process(img_url, idx):
                                nonlocal faces_saved
                                try:
                                    img_bytes = await download_image_bytes(session, img_url)
                                    if img_bytes and len(img_bytes) > 800:
                                        prefix = f"wf_{uuid.uuid4().hex[:6]}_{idx}"
                                        faces = await pool.extract_faces(img_bytes, CROPS_DIR, prefix, timeout=30.0)
                                        if faces:
                                            for face in faces:
                                                try:
                                                    with open(face['crop_path'], "rb") as crop_f:
                                                        fast_cropped_faces_b64.append(base64.b64encode(crop_f.read()).decode('utf-8'))
                                                except Exception:
                                                    pass
                                            await db.process_faces_batch(faces, 'web', current_url, img_url, final_info)
                                            faces_saved += len(faces)
                                except Exception:
                                    pass

                            tasks_to_run = [fetch_and_process(u, i) for i, u in enumerate(list(target_urls)[:50])]
                            if tasks_to_run:
                                await asyncio.gather(*tasks_to_run)
                                
                            if faces_saved == 0: 
                                status_flag = "empty"
                                error_detail = "Не знайдено жодного обличчя через HTTP-запит."

                except Exception as req_ex:
                    error_detail = str(req_ex).split('\n')[0][:150]
                    status_flag = "error"

            logging.info(f"🏁 [WEB FAST] Завершено {current_url}. Статус: {status_flag}. Виявлено та додано облич: {faces_saved}")
            await db.update_web_fast_status(current_url, 'completed' if status_flag == "success" else status_flag)
            processed_pages += 1

            if status_flag in ["blocked", "empty", "error"]:
                consecutive_failures += 1
                failure_cache.append({
                    "url": current_url,
                    "fast_status": status_flag,
                    "fast_error": error_detail,
                    "fast_html": html_content,
                    "fast_text_opts": fast_text_opts,
                    "fast_photo_opts": fast_photo_opts,
                    "fast_cropped_faces_b64": fast_cropped_faces_b64
                })
            else:
                consecutive_failures = 0
                failure_cache.clear()
                
            if consecutive_failures >= 5:
                consecutive_failures = 0
                logging.info("🛑 [WEB FAST] 5 помилок поспіль. Запуск фонового тесту через Playwright CDP...")
                
                try:
                    cdp_url = get_kasm_cdp_url()
                    if not ensure_kasm_cdp_bridge():
                        raise Exception("Kasm CDP недоступний для фонового тесту.")
                        
                    async with async_playwright() as p:
                        browser = await p.chromium.connect_over_cdp(cdp_url)
                        
                        # ІНКОГНІТО-КОНТЕКСТ для фонового тесту
                        context = await browser.new_context(
                            viewport={"width": 1920, "height": 1080},
                            locale="uk-UA",
                            timezone_id="Europe/Kyiv"
                        )
                        page = await context.new_page()
                        
                        for entry in failure_cache:
                            target = entry['url']
                            try:
                                await page.goto(target, wait_until="domcontentloaded", timeout=30000)
                                await asyncio.sleep(5)
                                
                                deep_html = await page.content()
                                soup_deep = BeautifulSoup(deep_html, 'html.parser')
                                
                                entry['deep_html'] = deep_html
                                entry['deep_text_opts'] = extract_structured_info(soup_deep)
                                entry['deep_photo_opts'] = extract_structured_urls(deep_html, soup_deep, target)
                                
                                shot = await page.screenshot(type='jpeg', quality=60)
                                entry['deep_screenshot_b64'] = base64.b64encode(shot).decode('utf-8')
                                entry['deep_error'] = "Пройдено успішно (Тексти та фото зібрані)"
                            except Exception as deep_e:
                                entry['deep_error'] = f"Playwright CDP впав: {str(deep_e)[:100]}"
                                
                        await context.close()
                except Exception as cdp_err:
                    for entry in failure_cache:
                        if 'deep_error' not in entry: 
                            entry['deep_error'] = f"Playwright Engine недоступний: {str(cdp_err)[:50]}"

                report_path = await generate_debug_report(failure_cache, "FAST_AND_DEEP")
                
                domain = urlparse(current_url).netloc
                deferred_count = await db.defer_domain(domain, queue_type="fast")
                active_domains = await db.count_active_domains(queue_type="fast")
                
                msg_text = "🛑 <b>[АЛАРМ] Швидкий WEB-парсер виявив проблеми! (5 помилок)</b>\n"
                msg_text += "Автоматично проскановано Глибоким парсером.\n\n"
                msg_text += f"🌐 Домен <b>{domain}</b> ({deferred_count} сторінок) відкладено на 1 годину.\n"
                msg_text += f"🔄 Залишилось активних доменів у черзі: <b>{active_domains}</b>\n\n"
                
                for i, f in enumerate(failure_cache, 1):
                    msg_text += f"{i}. Fast: <b>{f['fast_status']}</b> | Deep: <i>{f['deep_error'][:30]}...</i>\n"
                msg_text += "\nЗнайдені тексти, фото та скриншоти у файлі ⬇️"
                
                try:
                    from main import bot, ADMIN_IDS
                    from aiogram.types import FSInputFile
                    for admin_id in ADMIN_IDS:
                        await bot.send_document(admin_id, document=FSInputFile(report_path), caption=msg_text, parse_mode="HTML")
                except Exception:
                    pass
                
                if os.path.exists(report_path): 
                    os.remove(report_path)
                failure_cache.clear()
                
                if active_domains == 0:
                    logging.warning("🛑 [WEB FAST] Всі домени в кулдауні. Зупиняємо швидкий воркер.")
                    web_fast_active_event.clear()
                else:
                    logging.info("▶️ [WEB FAST] Переходимо до обробки наступного доступного домену.")
                    
            await asyncio.sleep(2)

        except Exception as e:
            logging.error(f"❌ [WEB FAST] Глобальна помилка: {e}")
            logging.error(traceback.format_exc())
            await asyncio.sleep(10)


async def download_image_bytes(session, url):
    """Допоміжна функція для скачування картинок у WEB-воркерах"""
    try:
        async with session.get(url, timeout=15) as resp:
            if resp.status == 200:
                img_bytes = await resp.read()
                # Перевіряємо, чи картинка більша за 800 байт (щоб відсіяти мікро-іконки)
                if len(img_bytes) > 800: 
                    return img_bytes
    except: 
        pass
    return None


async def weekly_maintenance_worker():
    import asyncio
    import logging
    from datetime import datetime
    import asyncpg
    import traceback

    logging.info("🚀 Воркер обслуговування БД (Maintenance + Rotation) запущено.")
    while True:
        try:
            now = datetime.now()
            
            # Перевірка ротації партиції — щодня о 02:00
            if now.hour == 2 and now.minute < 5:
                logging.info("[Maintenance] Перевірка ротації активної партиції...")
                result = await db.rotate_active_partition()
                
                if result.get("rotated"):
                    for admin_id in ADMIN_IDS:
                        try:
                            await bot.send_message(
                                admin_id,
                                f"🔄 <b>Ротація партиції завершена!</b>\n\n{result['message']}",
                                parse_mode="HTML"
                            )
                        except: pass
                
                await asyncio.sleep(360) # Не перевіряємо повторно 6 хвилин
                
            # Легка чистка щосуботи о 01:00 ночі
            elif now.weekday() == 5 and now.hour == 1 and now.minute < 5:

                for admin_id in ADMIN_IDS:
                    try:
                        await bot.send_message(
                            admin_id,
                            "🔧 <b>Maintenance розпочато.</b>\nВиконую VACUUM ANALYZE всіх партицій...",
                            parse_mode="HTML"
                        )
                    except: pass

                try:
                    async with db.pool.acquire() as conn:
                        # Отримуємо всі партиції
                        partitions = await conn.fetch("""
                            SELECT child.relname AS pname
                            FROM pg_inherits
                            JOIN pg_class parent ON pg_inherits.inhparent = parent.oid
                            JOIN pg_class child  ON pg_inherits.inhrelid  = child.oid
                            WHERE parent.relname = 'faces'
                            ORDER BY child.relname;
                        """)
                        
                        # VACUUM ANALYZE для кожної партиції окремо
                        for row in partitions:
                            pname = row['pname']
                            await conn.execute(f"VACUUM ANALYZE {pname};")
                            logging.info(f"[Maintenance] VACUUM ANALYZE {pname} виконано.")
                            
                        await conn.execute("VACUUM ANALYZE vk_users;")
                        await conn.execute("VACUUM ANALYZE ok_users;")
                        await conn.execute("VACUUM ANALYZE fbig_noproxy_queue;")
                        await conn.execute("VACUUM ANALYZE web_fast_queue;")
                        await conn.execute("VACUUM ANALYZE web_queue;")
                    
                    result_msg = "✅ Оптимізацію та збір статистики (VACUUM ANALYZE) успішно завершено для всіх таблиць та партицій."
                except Exception as db_e:
                    logging.error(f"❌ [Maintenance DB Error]: {db_e}")
                    result_msg = f"❌ <b>Помилка maintenance:</b>\n<code>{str(db_e)[:300]}</code>"

                for admin_id in ADMIN_IDS:
                    try:
                        await bot.send_message(
                            admin_id,
                            f"🛠 <b>Maintenance завершено</b>\n\n{result_msg}",
                            parse_mode="HTML"
                        )
                    except: pass

                await asyncio.sleep(86400) # Спимо добу
            else:
                await asyncio.sleep(120)

        except Exception as e:
            logging.error(f"⚠️ [Maintenance Worker] Глобальна помилка: {e}")
            logging.error(traceback.format_exc())
            await asyncio.sleep(120)


# ГЛОБАЛЬНЕ СХОВИЩЕ ТАСОК (Захист від Garbage Collector)
background_tasks = set()

async def run_with_restart(coro_factory, name: str):
    import logging
    import asyncio
    import traceback
    
    while True:
        try:
            logging.info(f"🚀 Запуск воркера: {name}")
            await coro_factory()
        except asyncio.CancelledError:
            logging.info(f"🛑 Воркер {name} зупинено (Cancelled).")
            break
        except Exception as e:
            logging.error(f"💥 КРИТИЧНА ПОМИЛКА у воркері {name}: {e}\n{traceback.format_exc()}")
            logging.info(f"🔄 Перезапуск {name} через 10 секунд...")
            await asyncio.sleep(10)


async def monitor_performance():
    """Мониторинг производительности системы с предупреждениями без самовольной остановки очередей"""
    import psutil
    import logging
    import gc
    import asyncio

    logging.info("📊 Мониторинг производительности запущен")

    while True:
        try:
            cpu_percent = psutil.cpu_percent(interval=2, percpu=True)
            cpu_avg = sum(cpu_percent) / len(cpu_percent) if cpu_percent else 0
            cpu_max = max(cpu_percent) if cpu_percent else 0

            memory = psutil.virtual_memory()
            disk = psutil.disk_usage('/')

            active_tasks = len([t for t in asyncio.all_tasks() if not t.done()])

            log_level = logging.INFO
            if cpu_avg > 80 or memory.percent > 85:
                log_level = logging.WARNING

            logging.log(
                log_level,
                f"📊 [МОНИТОРИНГ] CPU: {cpu_avg:.1f}% (max: {cpu_max:.1f}%) | "
                f"RAM: {memory.percent}% ({memory.used//1024**3}GB/{memory.total//1024**3}GB) | "
                f"DISK: {disk.percent}% | "
                f"Задач: {active_tasks}"
            )

            if memory.percent > 90.0:
                logging.warning(f"⚠️ Высокое потребление памяти: {memory.percent}%. Принудительный сбор мусора...")
                gc.collect()

            if disk.percent > 92:
                logging.error(f"⚠️ КРИТИЧЕСКОЕ ЗАПОЛНЕНИЕ ДИСКА: {disk.percent}%")
                try:
                    for admin_id in ADMIN_IDS:
                        await bot.send_message(
                            admin_id,
                            f"⚠️ <b>КРИТИЧЕСКОЕ ЗАПОЛНЕНИЕ ДИСКА!</b>\n"
                            f"Использовано: {disk.percent}%\n"
                            f"Свободно: {disk.free//1024**3} ГБ\n\n"
                            f"Рекомендуется очистить старые файлы или логи.",
                            parse_mode="HTML"
                        )
                except Exception:
                    pass

        except Exception as e:
            logging.error(f"❌ Ошибка в мониторинге: {e}", exc_info=True)

        await asyncio.sleep(30)


async def _resume_after_delay(event, delay):
    """Возобновляет работу воркера после задержки"""
    await asyncio.sleep(delay)
    event.set()
    logging.info(f"▶️ Воркер возобновлен после паузы в {delay} секунд")

async def start_background_tasks():
    global HTTP_SESSION
    import asyncio
    import aiohttp
    import logging
    
    async with db.pool.acquire() as conn:
        f_stats = await conn.fetchrow(
            "SELECT COUNT(CASE WHEN source='vk' THEN 1 END) as vk, "
            "COUNT(CASE WHEN source='ok' THEN 1 END) as ok FROM faces;"
        )
        GLOBAL_STATS["vk_faces"] = f_stats['vk'] or 0
        GLOBAL_STATS["ok_faces"] = f_stats['ok'] or 0
        GLOBAL_STATS["vk_users"] = await conn.fetchval('SELECT COUNT(*) FROM vk_users WHERE photos_processed=TRUE;') or 0
        GLOBAL_STATS["ok_users"] = await conn.fetchval('SELECT COUNT(*) FROM ok_users WHERE photos_processed=TRUE;') or 0

    sem = asyncio.Semaphore(DOWNLOAD_SEM)
    
    # Пул соединений с включенным HTTP Keep-Alive (существенная экономия CPU на TLS)
    connector = aiohttp.TCPConnector(
        limit=DOWNLOAD_SEM * 2,
        limit_per_host=20,
        ttl_dns_cache=300,
        enable_cleanup_closed=True,
        force_close=False
    )
    HTTP_SESSION = aiohttp.ClientSession(
        connector=connector,
        timeout=aiohttp.ClientTimeout(total=30, connect=5)
    )
    
    coroutines = [
        (lambda: vk_worker(HTTP_SESSION, sem, db), "VK Worker"),
        (lambda: ok_worker(HTTP_SESSION, sem, db), "OK Worker"),
        (lambda: fbig_noproxy_worker(), "FB/IG NoProxy Worker"),
        (lambda: web_worker(), "Web Deep Worker"),
        (lambda: tg_initial_worker(), "TG Initial Worker"),
        (lambda: tg_daily_worker(), "TG Daily Worker"),
        (lambda: daily_cleaner_task(), "Daily Cleaner"),
        (lambda: weekly_maintenance_worker(), "Maintenance Worker"),
        (lambda: local_folder_worker_loop(), "Local Folder Worker"),
        (lambda: web_fast_worker_loop(), "Web Fast Worker"),
        (lambda: monitor_performance(), "Monitor Performance")
    ]
    
    for factory, name in coroutines:
        task = asyncio.create_task(run_with_restart(factory, name))
        background_tasks.add(task)
        logging.info(f"✅ Задача '{name}' добавлена в фоновый пул")
    events_dict = {
        "vk": vk_active_event,
        "ok": ok_active_event,
        "tg": tg_active_event,
        "web_fast": web_fast_active_event,
        "web_deep": web_deep_active_event,
        "fbig": fbig_noproxy_active_event,
        "local": local_folder_active_event
    }
    
    # Сервер запускається у фоні і не блокує Telegram бота
    asyncio.create_task(web_server.start_web_server(db_instance=db, events_dict=events_dict, port=8080))
    logging.info(f"🚀 Все фоновые задачи запущены. Всего: {len(coroutines)}")
    


@router.callback_query(F.data == "stats_system")
async def stats_system(callback: CallbackQuery):
    """Расширенная статистика системы"""
    import psutil
    import asyncio
    import multiprocessing
    from harvesters import FACE_SEM as current_face_sem
    
    # Системная информация
    cpu_percent = psutil.cpu_percent(interval=1, percpu=True)
    cpu_avg = sum(cpu_percent) / len(cpu_percent)
    cpu_max = max(cpu_percent)
    
    memory = psutil.virtual_memory()
    swap = psutil.swap_memory()
    disk = psutil.disk_usage('/')
    
    tasks = asyncio.all_tasks()
    active_tasks = len([t for t in tasks if not t.done()])
    total_tasks = len(tasks)
    
    workers_status = {
        "VK": "🟢" if vk_active_event.is_set() else "🔴",
        "OK": "🟢" if ok_active_event.is_set() else "🔴",
        "TG": "🟢" if tg_active_event.is_set() else "🔴",
        "WEB Fast": "🟢" if web_fast_active_event.is_set() else "🔴",
        "WEB Deep": "🟢" if web_deep_active_event.is_set() else "🔴",
        "FB/IG": "🟢" if fbig_noproxy_active_event.is_set() else "🔴",
        "Local": "🟢" if local_folder_active_event.is_set() else "🔴"
    }
    
    text = (
        f"🖥 <b>СИСТЕМНАЯ СТАТИСТИКА</b>\n\n"
        f"<b>CPU:</b>\n"
        f"├ Средняя: {cpu_avg:.1f}%\n"
        f"├ Максимальная: {cpu_max:.1f}%\n"
        f"└ Ядер: {len(cpu_percent)}\n\n"
        f"<b>Память:</b>\n"
        f"├ Использовано: {memory.used//1024**3} ГБ\n"
        f"├ Всего: {memory.total//1024**3} ГБ\n"
        f"├ Процент: {memory.percent}%\n"
        f"└ Swap: {swap.used//1024**3} ГБ / {swap.total//1024**3} ГБ\n\n"
        f"<b>Диск:</b>\n"
        f"├ Использовано: {disk.used//1024**3} ГБ\n"
        f"├ Свободно: {disk.free//1024**3} ГБ\n"
        f"└ Процент: {disk.percent}%\n\n"
        f"<b>Задачи:</b>\n"
        f"├ Активных: {active_tasks}\n"
        f"└ Всего: {total_tasks}\n\n"
        f"<b>Настройки:</b>\n"
        f"├ FACE_SEM: {current_face_sem._value}\n"
        f"├ DOWNLOAD_SEM: {DOWNLOAD_SEM}\n"
        f"└ CPU_CORES: {multiprocessing.cpu_count()}\n\n"
        f"<b>Статус воркеров:</b>\n"
    )
    
    for name, status in workers_status.items():
        text += f"├ {status} {name}\n"
    
    text += f"\n<i>Обновляется автоматически каждые 30 секунд</i>"
    
    await callback.message.edit_text(
        text,
        reply_markup=get_stats_keyboard(),
        parse_mode="HTML"
    )

async def on_shutdown(bot: Bot):
    global HTTP_SESSION
    logging.info("🛑 Отримано сигнал зупинки. Закриваємо з'єднання...")
    if HTTP_SESSION and not HTTP_SESSION.closed:
        await HTTP_SESSION.close()
        logging.info("✅ Сесія aiohttp успішно закрита.")
    if db.pool:
        await db.pool.close()
        logging.info("✅ Пул БД успішно закрито.")


# --- УПРАВЛІННЯ ВЕБ-ПАНЕЛЛЮ ---
@router.callback_query(F.data == "web_panel_menu")
async def show_web_panel_menu(callback: CallbackQuery, state: FSMContext = None):
    if callback.from_user.id not in ADMIN_IDS:
        return
    if state:
        await state.clear()

    state_text = "🟢 УВІМКНЕНО" if web_server.WEB_PANEL_ENABLED else "🔴 ВИМКНЕНО (Доступ заблоковано)"
    ips_list = sorted(list(web_server.load_allowed_ips()))
    if ips_list:
        ips_formatted = "\n".join([f"├ <code>{ip}</code>" for ip in ips_list])
    else:
        ips_formatted = "⚠️ <i>Список порожній (УСІ підключення заблоковано!)</i>"

    text = (
        f"🌐 <b>Веб-Дашборд та IP-Фільтр</b>\n\n"
        f"<b>Статус сайту:</b> {state_text}\n\n"
        f"🛡 <b>Білий список IP ({len(ips_list)}):</b>\n"
        f"{ips_formatted}\n\n"
        f"<i>Примітка: з будь-яких інших IP-адрес з'єднання миттєво скидається без відповіді.</i>"
    )
    
    kb = InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(text="🔄 Увімкнути / Вимкнути сайт", callback_data="switch_web_panel")],
        [
            InlineKeyboardButton(text="➕ Додати IP", callback_data="web_ip_add_start"),
            InlineKeyboardButton(text="➖ Видалити IP", callback_data="web_ip_remove_start")
        ],
        [InlineKeyboardButton(text="🔑 Показати ключі доступу", callback_data="show_web_keys")],
        [InlineKeyboardButton(text="🔙 Назад", callback_data="manage_menu")]
    ])
    try:
        await callback.message.edit_text(text, reply_markup=kb, parse_mode="HTML")
    except TelegramBadRequest:
        pass
    await callback.answer()

@router.callback_query(F.data == "switch_web_panel")
async def switch_web_panel_handler(callback: CallbackQuery):
    if callback.from_user.id not in ADMIN_IDS:
        return
    
    web_server.WEB_PANEL_ENABLED = not web_server.WEB_PANEL_ENABLED
    
    if not web_server.WEB_PANEL_ENABLED:
        web_server.ACTIVE_SESSIONS.clear()
        
    await show_web_panel_menu(callback)


@router.callback_query(F.data == "web_ip_add_start")
async def web_ip_add_start_handler(callback: CallbackQuery, state: FSMContext):
    if callback.from_user.id not in ADMIN_IDS:
        return
    await state.set_state(ManageStates.web_add_ip)
    kb = InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(text="🔙 Скасувати", callback_data="web_panel_menu")]
    ])
    await callback.message.edit_text(
        "➕ <b>ДОДАВАННЯ IP У БІЛИЙ СПИСОК</b>\n\n"
        "Надішліть один або декілька IP-адрес (чи підмереж CIDR) через пробіл або з нового рядка.\n"
        "Приклад: <code>93.170.12.34</code> або <code>93.170.12.0/24</code>",
        reply_markup=kb,
        parse_mode="HTML"
    )
    await callback.answer()


@router.message(ManageStates.web_add_ip)
async def process_web_ip_add(message: Message, state: FSMContext):
    if message.from_user.id not in ADMIN_IDS:
        return
    raw_tokens = (message.text or "").replace(",", " ").split()
    added = []
    errors = []
    for tok in raw_tokens:
        ok, res = web_server.add_allowed_ip(tok)
        if ok:
            added.append(res)
        else:
            errors.append(f"{tok}: {res}")

    await state.clear()
    msg_lines = []
    if added:
        msg_lines.append(f"✅ <b>Додано до білого списку ({len(added)}):</b>\n" + "\n".join([f"• <code>{a}</code>" for a in added]))
    if errors:
        msg_lines.append(f"❌ <b>Помилки:</b>\n" + "\n".join(errors))

    kb = InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(text="🌐 До меню Веб-Дашборду", callback_data="web_panel_menu")]
    ])
    await message.answer("\n\n".join(msg_lines) or "❌ Нічого не додано.", reply_markup=kb, parse_mode="HTML")


@router.callback_query(F.data == "web_ip_remove_start")
async def web_ip_remove_start_handler(callback: CallbackQuery, state: FSMContext):
    if callback.from_user.id not in ADMIN_IDS:
        return
    ips_list = sorted(list(web_server.load_allowed_ips()))
    if not ips_list:
        await callback.answer("Білий список IP порожній!", show_alert=True)
        return

    buttons = []
    for ip_str in ips_list:
        buttons.append([InlineKeyboardButton(text=f"🗑 Видалити {ip_str}", callback_data=f"del_web_ip:{ip_str}")])
    buttons.append([InlineKeyboardButton(text="🔙 Назад", callback_data="web_panel_menu")])

    await callback.message.edit_text(
        "➖ <b>ВИДАЛЕННЯ IP З БІЛОГО СПИСКУ</b>\n\nНатисніть на IP-адресу, щоб миттєво закрити їй доступ:",
        reply_markup=InlineKeyboardMarkup(inline_keyboard=buttons),
        parse_mode="HTML"
    )
    await callback.answer()


@router.callback_query(F.data.startswith("del_web_ip:"))
async def process_web_ip_remove_btn(callback: CallbackQuery):
    if callback.from_user.id not in ADMIN_IDS:
        return
    ip_to_del = callback.data.split("del_web_ip:", 1)[1]
    web_server.remove_allowed_ip(ip_to_del)
    await callback.answer(f"Видалено: {ip_to_del}")
    await show_web_panel_menu(callback)


@router.callback_query(F.data == "show_web_keys")
async def show_web_keys(callback: CallbackQuery):
    if callback.from_user.id not in ADMIN_IDS:
        return
    
    domain = "dash.tvoy-domen.com" 
    
    await callback.message.answer(
        f"🖥 <b>Посилання на сайт:</b>\n"
        f"<code>https://{domain}</code>\n\n"
        f"🔑 <b>Ключ АДМІНІСТРАТОРА (Повний доступ):</b>\n"
        f"<code>{web_server.ADMIN_KEY}</code>\n\n"
        f"👤 <b>Ключ КОРИСТУВАЧА (Тільки пошук/аналіз/порівняння):</b>\n"
        f"<code>{web_server.USER_KEY}</code>\n\n"
        f"<i>⚠️ Нікому не передавай Admin-ключ!</i>",
        parse_mode="HTML"
    )
    await callback.answer()

async def main():
    import concurrent.futures
    import multiprocessing
    
    loop = asyncio.get_running_loop()

    # Увеличиваем количество потоков для CPU-bound задач
    optimal_workers = max(20, multiprocessing.cpu_count() * 2)
    executor = concurrent.futures.ThreadPoolExecutor(
        max_workers=optimal_workers,
        thread_name_prefix="bot_worker"
    )
    loop.set_default_executor(executor)

    dp.shutdown.register(on_shutdown) 
    await db.connect()
    await start_background_tasks()
    await dp.start_polling(bot)

if __name__ == "__main__":
    try: 
        asyncio.run(main())
    except KeyboardInterrupt: 
        pass
