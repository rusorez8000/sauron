#harvesters.py
import asyncio
import logging
import os
import multiprocessing
import hashlib
import time
import aiohttp
import vk_api
import itertools
import random
from core import Database
from dotenv import load_dotenv

load_dotenv()

# --- МУЛЬТИ-ТОКЕНЫ VK ---
VK_TOKENS_RAW = [os.getenv("VK_TOKEN"), os.getenv("VK_TOKEN_2"), os.getenv("VK_TOKEN_3"), os.getenv("VK_TOKEN_4")]
VK_TOKENS = [t for t in VK_TOKENS_RAW if t]
if not VK_TOKENS:
    logging.warning("⚠️ Нет ни одного VK_TOKEN в .env!")
    VK_TOKENS = ["dummy_token"]

async def check_vk_token_health(token_obj, session: aiohttp.ClientSession = None) -> bool:
    """Диагностическая проверка валидности токена VK через асинхронный aiohttp"""
    if not token_obj.token or token_obj.token == "dummy_token":
        logging.error(f"❌ [VK Auth] Токен #{token_obj.idx} отсутствует или задан как dummy_token!")
        token_obj.is_dead = True
        return False

    url = "https://api.vk.com/method/users.get"
    params = {
        "access_token": token_obj.token,
        "v": "5.131"
    }

    try:
        close_session = False
        if session is None:
            session = aiohttp.ClientSession()
            close_session = True

        async with session.get(url, params=params, timeout=aiohttp.ClientTimeout(total=10)) as resp:
            data = await resp.json()

        if close_session:
            await session.close()

        if "error" in data:
            err = data["error"]
            logging.error(f"❌ [VK Auth] Токен #{token_obj.idx} ({token_obj.masked}) НЕ РАБОТАЕТ! Ошибка API {err.get('error_code')}: {err.get('error_msg')}")
            token_obj.is_dead = True
            return False
        elif "response" in data and len(data["response"]) > 0:
            user = data["response"][0]
            logging.info(f"✅ [VK Auth] Токен #{token_obj.idx} ({token_obj.masked}) активен! Владелец: {user.get('first_name')} {user.get('last_name')} (id: {user.get('id')})")
            token_obj.is_dead = False
            return True
        else:
            logging.warning(f"⚠️ [VK Auth] Токен #{token_obj.idx} ({token_obj.masked}) вернул неожиданный ответ: {data}")
            return False
    except Exception as e:
        logging.error(f"💥 [VK Auth] Ошибка соединения при проверке токена #{token_obj.idx} ({token_obj.masked}): {e}")
        return False

async def check_ok_tokens_health(session: aiohttp.ClientSession) -> bool:
    """Диагностическая проверка ключей и токена OK API"""
    if not OK_ACCESS_TOKEN or not OK_APPLICATION_KEY or not OK_SECRET_KEY:
        logging.error(f"❌ [OK Auth] Отсутствуют обязательные переменные в .env: "
                      f"OK_ACCESS_TOKEN={'ПРИСУТСТВУЕТ' if OK_ACCESS_TOKEN else 'НЕТ'}, "
                      f"OK_APPLICATION_KEY={'ПРИСУТСТВУЕТ' if OK_APPLICATION_KEY else 'НЕТ'}, "
                      f"OK_SECRET_KEY={'ПРИСУТСТВУЕТ' if OK_SECRET_KEY else 'НЕТ'}")
        return False

    masked = f"{OK_ACCESS_TOKEN[:5]}...{OK_ACCESS_TOKEN[-4:]}" if len(OK_ACCESS_TOKEN) > 10 else "invalid"
    params = {
        "application_key": OK_APPLICATION_KEY,
        "format": "json",
        "method": "users.getCurrentUser"
    }
    params["sig"] = _sign_request(params)
    params["access_token"] = OK_ACCESS_TOKEN

    try:
        async with session.get("https://api.ok.ru/fb.do", params=params, timeout=12) as resp:
            data = await resp.json()
            if "error_code" in data:
                logging.error(f"❌ [OK Auth] Ключи OK не работают! Ошибка API {data.get('error_code')}: {data.get('error_msg')}")
                return False
            elif "uid" in data:
                logging.info(f"✅ [OK Auth] Токен OK ({masked}) активен! Владелец: {data.get('name', 'ID')} (uid: {data.get('uid')})")
                return True
            else:
                logging.warning(f"⚠️ [OK Auth] Неизвестный ответ API OK: {data}")
                return False
    except Exception as e:
        logging.error(f"💥 [OK Auth] Ошибка соединения при проверке OK: {e}", exc_info=True)
        return False

class VKTokenObj:
    def __init__(self, idx, token):
        self.idx = idx + 1
        self.token = token
        self.masked = f"{token[:5]}...{token[-4:]}" if token and len(token) > 10 else "invalid"
        self.api = vk_api.VkApi(token=token).get_api()
        self.zeros = 0
        self.last_urls = []
        self.is_dead = False
        self.last_request_time = 0

VK_TOKENS_LIST = [VKTokenObj(i, t) for i, t in enumerate(VK_TOKENS)]
vk_token_cycle = itertools.cycle(VK_TOKENS_LIST)

OK_ACCESS_TOKEN = os.getenv("OK_ACCESS_TOKEN")
OK_APPLICATION_KEY = os.getenv("OK_APPLICATION_KEY")
OK_SECRET_KEY = os.getenv("OK_SECRET_KEY")

CPU_CORES = multiprocessing.cpu_count()

# ОПТИМИЗИРОВАННЫЕ РАЗМЕРЫ ПАКЕТОВ
OK_PHOTO_BATCH = 5
PHOTO_BATCH = 3
FRIENDS_BATCH = 5
PHOTO_TO_FRIENDS_RATIO = 3
DOWNLOAD_SEM = 45

vk_active_event = asyncio.Event()
ok_active_event = asyncio.Event()

# Семафор параллелизма инференса под 4 движка
FACE_SEM = asyncio.Semaphore(4)
BASE_DIR = os.path.dirname(os.path.abspath(__file__))
CROPS_DIR = os.path.join(BASE_DIR, "database_crops")
os.makedirs(CROPS_DIR, exist_ok=True)

GLOBAL_STATS = {"vk_faces": 0, "vk_users": 0, "ok_faces": 0, "ok_users": 0}

SKIP_PLACES = set()
_skip_path = os.path.join(BASE_DIR, "skip_places.txt")
if os.path.exists(_skip_path):
    with open(_skip_path, "r", encoding="utf-8") as f:
        SKIP_PLACES = {line.strip().lower() for line in f if line.strip()}

class WeightedRateLimiter:
    def __init__(self, rate_per_sec: float, min_gap: float = 2.0):
        self.rate_per_sec = rate_per_sec
        self.lock = asyncio.Lock()
        self.next_call = time.monotonic()
        self.min_gap = min_gap

    async def acquire(self, weight: float = 1.0):
        async with self.lock:
            now = time.monotonic()
            cost_in_seconds = max(weight / self.rate_per_sec, self.min_gap)
            if now >= self.next_call:
                self.next_call = now + cost_in_seconds
                return
            wait_time = self.next_call - now
            self.next_call += cost_in_seconds
        await asyncio.sleep(wait_time)

# Строгие паузы между вызовами API соцсетей: 4 сек для VK, 2 сек для OK
_vk_limiter = WeightedRateLimiter(1.0, min_gap=4.0)
_ok_limiter = WeightedRateLimiter(2.0, min_gap=2.0)


async def download_image_bytes(session: aiohttp.ClientSession, url: str, sem: asyncio.Semaphore) -> bytes:
    """Асинхронное скачивание изображения с оптимизацией"""
    async with sem:
        try:
            # Используем более короткий таймаут для быстрых запросов
            async with session.get(url, timeout=aiohttp.ClientTimeout(total=10, connect=3)) as resp:
                if resp.status == 200:
                    return await resp.read()
        except Exception as e:
            logging.debug(f"Download error for {url[:50]}: {e}")
    return None

# --- VK ---
async def _vk_call(session: aiohttp.ClientSession, token_obj, method_name: str, weight=1.0, **kwargs):
    """Асинхронный вызов VK API через aiohttp с таймаутом 15 сек и информативным логированием"""
    if getattr(token_obj, 'is_dead', False):
        return None

    url = f"https://api.vk.com/method/{method_name}"
    payload = {
        "access_token": token_obj.token,
        "v": "5.131",
        **kwargs
    }

    max_retries = 3
    for attempt in range(max_retries):
        await _vk_limiter.acquire(weight=weight)

        try:
            async with session.post(url, data=payload, timeout=aiohttp.ClientTimeout(total=15)) as resp:
                if resp.status != 200:
                    logging.error(f"❌ [VK HTTP {resp.status}] Метод {method_name} на токене #{token_obj.idx}")
                    await asyncio.sleep(2.0 * (attempt + 1))
                    continue

                data = await resp.json()

            if "error" in data:
                err = data["error"]
                code = err.get("error_code")
                msg = err.get("error_msg", "Без описания")
                logging.error(f"❌ [VK API Error] Токен #{token_obj.idx} ({token_obj.masked}), метод {method_name}: Код {code} - {msg}")

                # Ошибка 5: токен недействителен / отозван
                if code == 5:
                    token_obj.is_dead = True
                    logging.critical(f"🛑 [VK] Токен #{token_obj.idx} ({token_obj.masked}) НЕВАЛИДЕН (Код 5). Исключен из ротации.")
                    try:
                        from main import bot, ADMIN_IDS
                        for admin_id in ADMIN_IDS:
                            await bot.send_message(
                                admin_id,
                                f"🛑 <b>VK Токен #{token_obj.idx} УМЕР!</b>\n"
                                f"Токен: <code>{token_obj.masked}</code>\n"
                                f"Причина: Код 5 ({msg})\n"
                                f"Токен автоматически исключен из работы.",
                                parse_mode="HTML"
                            )
                    except Exception:
                        pass
                    return None

                # Ошибки 6, 9, 29: флуд / лимиты запросов
                if code in (6, 9, 29):
                    wait = 6.0 * (attempt + 1)
                    logging.warning(f"⚠️ [VK Rate-Limit] Код {code} для токена #{token_obj.idx}. Пауза {wait:.1f} сек...")
                    if attempt == max_retries - 1:
                        logging.error(f"🛑 [VK] Токен #{token_obj.idx} исчерпал лимиты. Переходим к следующему токену.")
                        return None
                    await asyncio.sleep(wait)
                elif code in (15, 18, 30):
                    # Закрытый профиль или удаленная страница
                    return {}
                else:
                    return None
            else:
                return data.get("response")

        except asyncio.TimeoutError:
            logging.warning(f"⚠️ [VK Timeout] Таймаут 15 сек при вызове {method_name} на токене #{token_obj.idx}. Попытка {attempt+1}/{max_retries}...")
            await asyncio.sleep(2.0 * (attempt + 1))
        except Exception as e:
            logging.error(f"💥 [VK Exception] Сбой вызова {method_name} на токене #{token_obj.idx}: {e}", exc_info=True)
            await asyncio.sleep(2.0 * (attempt + 1))

    return None

async def extract_faces_safe(engine, img_bytes: bytes, save_dir: str, prefix: str, timeout: float = 30.0) -> list:
    """Параллельное извлечение лиц через пул независимых движков"""
    from core import get_engine_pool
    pool = get_engine_pool()
    return await pool.extract_faces(img_bytes, save_dir, prefix, timeout=timeout)

async def process_vk_user(vk_id: int, items: list, universal_info: str, session: aiohttp.ClientSession, sem: asyncio.Semaphore, db: Database) -> int:
    """Обработка пользователя VK с пакетным сохранением всех найденных лиц"""
    if not items:
        return 0
    page_url = f"https://vk.com/id{vk_id}"

    all_photo_urls = []
    photo_map = {}
    for photo in items:
        sizes = photo.get("sizes", [])
        if not sizes:
            continue
        best = max(sizes, key=lambda x: x.get("width", 0))
        url = best["url"]
        all_photo_urls.append(url)
        photo_map[url] = str(photo["id"])

    new_photo_urls = await db.filter_unprocessed_photos(all_photo_urls)
    if not new_photo_urls:
        return 0

    total_saved = 0

    async def download_and_process(photo_url: str, photo_id: str) -> int:
        nonlocal total_saved
        img_bytes = await download_image_bytes(session, photo_url, sem)
        if not img_bytes:
            return 0
        prefix = f"vk_{vk_id}_{photo_id}"
        faces_count = 0
        try:
            faces = await extract_faces_safe(None, img_bytes, CROPS_DIR, prefix, timeout=30.0)
            if faces:
                faces_count = len(faces)
                total_saved += faces_count
                GLOBAL_STATS["vk_faces"] += faces_count
                await db.process_faces_batch(
                    faces_data=faces,
                    source='vk',
                    page_url=page_url,
                    photo_url=photo_url,
                    universal_info=universal_info,
                    source_id=vk_id
                )
        except Exception as e:
            logging.error(f"❌ [VK Face Error] Ошибка обработки фото id={photo_id} (user={vk_id}): {e}", exc_info=True)
        return faces_count

    tasks = [download_and_process(url, photo_map[url]) for url in new_photo_urls]
    await asyncio.gather(*tasks, return_exceptions=True)

    return total_saved

async def run_vk_photo_cycle(session: aiohttp.ClientSession, sem: asyncio.Semaphore, db: Database) -> tuple:
    """Один цикл обработки VK фото (3 пользователя за раз)"""
    user_ids = await db.get_batch_for_photos(PHOTO_BATCH)
    if not user_ids:
        return 0, 0, 0, 0, None, []

    # Подбираем первый доступный живой токен
    token_obj = None
    for _ in range(len(VK_TOKENS_LIST)):
        candidate = next(vk_token_cycle)
        if not getattr(candidate, 'is_dead', False):
            token_obj = candidate
            break

    if token_obj is None:
        logging.critical("🛑 [VK] Все доступные токены VK помечены как мертвые! Возвращаем ID в очередь.")
        async with db.pool.acquire() as conn:
            await conn.execute('UPDATE vk_users SET photos_processed = FALSE WHERE vk_id = ANY($1::bigint[]);', user_ids)
        vk_active_event.clear()
        return 0, 0, 0, 0, None, []

    page_urls = [f"https://vk.com/id{uid}" for uid in user_ids]
    ids_str = ",".join(map(str, user_ids))

    info_result = await _vk_call(session, token_obj, "users.get", weight=1.0, user_ids=ids_str, fields="screen_name,bdate,city,photo_max_orig,is_closed")
    code = f"var ids = [{ids_str}]; var res = []; var i = 0; while (i < ids.length) {{ res.push(API.photos.getAll({{\"owner_id\": ids[i], \"count\": 50, \"extended\": 0}})); i = i + 1; }} return res;"
    photos_result = await _vk_call(session, token_obj, "execute", weight=3.0, code=code)

    if info_result is None or photos_result is None:
        logging.warning(f"⚠️ [VK] Сбой запроса API для профилей {ids_str[:30]}... (Токен #{token_obj.idx}). Возвращаем ID в очередь.")
        async with db.pool.acquire() as conn:
            await conn.execute('UPDATE vk_users SET photos_processed = FALSE WHERE vk_id = ANY($1::bigint[]);', user_ids)
        return 0, 0, 0, 0, token_obj, page_urls

    info_map = {}
    open_profiles_count = 0

    for user in info_result:
        uid = user.get("id")
        is_closed = user.get("is_closed", False)
        can_access = user.get("can_access_closed", True)
        if not is_closed or can_access:
            open_profiles_count += 1

        parts = []
        name = f"{user.get('first_name', '')} {user.get('last_name', '')}".strip()
        if name:
            parts.append(name)
        bdate = user.get("bdate")
        if bdate:
            parts.append(f"ДР: {bdate}")
        if "city" in user and user["city"].get("title"):
            parts.append(f"Город: {user['city']['title']}")
        avatar = user.get("photo_max_orig")
        if avatar and "camera" in avatar:
            avatar = None
        info_map[uid] = {"info": "[VK] " + " | ".join(parts), "avatar": avatar}

    photos_map = {}
    api_photos_fetched = 0

    for i, uid in enumerate(user_ids):
        items = photos_result[i].get("items", []) if photos_result[i] and isinstance(photos_result[i], dict) else []
        api_photos_fetched += len(items)
        photos_map[uid] = items

    total_faces = 0
    for uid in user_ids:
        user_data = info_map.get(uid, {})
        items = photos_map.get(uid, [])
        if user_data.get("avatar"):
            items.append({"id": "avatar", "sizes": [{"url": user_data["avatar"], "width": 9999}]})
        total_faces += await process_vk_user(uid, items, user_data.get("info", ""), session, sem, db)

    GLOBAL_STATS["vk_users"] += len(user_ids)
    logging.info(f"📸 [VK] Цикл: {len(user_ids)} юз, {api_photos_fetched} фот скачано, {total_faces} лиц сохранено (Токен #{token_obj.idx})")
    return len(user_ids), total_faces, api_photos_fetched, open_profiles_count, token_obj, page_urls

async def vk_worker(session: aiohttp.ClientSession, sem: asyncio.Semaphore, db: Database):
    """VK воркер: безопасные интервалы, ротация токенов, наглядное логирование"""
    logging.info("🚀 Фоновый воркер VK зарегистрирован и ожидает запуска.")
    has_checked_tokens = False

    while True:
        await vk_active_event.wait()

        if not has_checked_tokens:
            logging.info(f"🔍 [VK Worker] Воркер включен! Проверяем наличие и валидность {len(VK_TOKENS_LIST)} токенов VK...")
            alive_count = 0
            for t_obj in VK_TOKENS_LIST:
                is_ok = await check_vk_token_health(t_obj, session=session)
                if is_ok:
                    alive_count += 1
            if alive_count == 0:
                logging.critical("🛑 [VK Worker] Ни один токен VK не прошел проверку! Воркер остановлен. Проверьте .env")
                vk_active_event.clear()
                await asyncio.sleep(5)
                continue
            has_checked_tokens = True

        processed_users, faces_found, api_photos, open_profiles, token_obj, urls = await run_vk_photo_cycle(session, sem, db)

        if processed_users > 0 and token_obj is not None:
            if open_profiles > 0 and api_photos == 0:
                token_obj.zeros += 1
                token_obj.last_urls.extend(urls)

                if token_obj.zeros >= 5:
                    logging.warning(f"🛑 [VK] Токен #{token_obj.idx} - 5 циклов подряд 0 фото! Автопауза.")
                    vk_active_event.clear()
                    try:
                        from main import bot, ADMIN_IDS
                        bad_urls = "\n".join(token_obj.last_urls[-5:])
                        for admin_id in ADMIN_IDS:
                            await bot.send_message(
                                admin_id,
                                f"⚠️ <b>АЛАРМ: VK ХАРВЕСТЕР!</b>\nТокен #{token_obj.idx} (<code>{token_obj.masked}</code>) 5 раз подряд вернул 0 фото с <b>ОТКРЫТЫХ</b> профилей.\nВозможно, ключ потерял права `photos`.\n\n<b>Проверьте эти страницы:</b>\n{bad_urls}\n\nВоркер <b>автоматически поставлен на паузу ⏸</b>.",
                                parse_mode="HTML",
                                disable_web_page_preview=True
                            )
                    except Exception:
                        pass
                    token_obj.zeros = 0
                    token_obj.last_urls.clear()
            elif api_photos > 0:
                token_obj.zeros = 0
                token_obj.last_urls.clear()
        else:
            await asyncio.sleep(5)

# --- OK ---
def _sign_request(params: dict) -> str:
    """Подпись запроса OK"""
    sorted_params = "".join(f"{k}={v}" for k, v in sorted(params.items()) if k != "access_token")
    return hashlib.md5((sorted_params + OK_SECRET_KEY).encode("utf-8")).hexdigest()

async def _ok_call(session: aiohttp.ClientSession, method: str, weight=1.0, **kwargs):
    """Вызов OK API с логированием ошибок и сетевых сбоев"""
    if not OK_ACCESS_TOKEN or not OK_APPLICATION_KEY or not OK_SECRET_KEY:
        logging.error("❌ [OK API] Вызов отменен: в .env не заданы OK_ACCESS_TOKEN, OK_APPLICATION_KEY или OK_SECRET_KEY!")
        return None

    await _ok_limiter.acquire(weight=weight)
    params = {"application_key": OK_APPLICATION_KEY, "format": "json", "method": method, **kwargs}
    params["sig"] = _sign_request(params)
    params["access_token"] = OK_ACCESS_TOKEN

    for attempt in range(3):
        try:
            async with session.get("https://api.ok.ru/fb.do", params=params, timeout=15) as resp:
                if resp.status != 200:
                    logging.error(f"❌ [OK HTTP {resp.status}] Ошибка сети при вызове {method}")
                    await asyncio.sleep(2.0 * (2 ** attempt))
                    continue

                data = await resp.json()
                if "error_code" in data:
                    c = data["error_code"]
                    msg = data.get("error_msg", "Без описания")

                    # Приватность и закрытые профили - штатная ситуация, не засоряем errors_log.txt
                    if c in (15, 403, 104, 300, 455):
                        logging.info(f"ℹ️ [OK API Privacy] Метод {method}: Код {c} ({msg}) — доступ ограничен настройками приватности.")
                        return {}
                    elif c in (10, 11, 454):  # Временные лимиты
                        logging.warning(f"⚠️ [OK API Rate-Limit] Метод {method}: Код {c} ({msg}). Пауза...")
                        await asyncio.sleep(5.0 * (2 ** attempt))
                    else:
                        logging.error(f"❌ [OK API Ошибка] Метод {method}: Код {c} ({msg})")
                        return None
                else:
                    return data
        except Exception as e:
            logging.error(f"💥 [OK Exception] Сбой вызова {method}: {e}", exc_info=True)
            await asyncio.sleep(2.0 * (2 ** attempt))
    return None

async def process_ok_user(ok_id: int, universal_info: str, avatar_url: str, session: aiohttp.ClientSession, sem: asyncio.Semaphore, db: Database) -> int:
    """Обработка пользователя OK с пакетным сохранением всех найденных лиц"""
    photos_data = await _ok_call(session, "photos.getPhotos", weight=2.0, fid=str(ok_id), count="50")
    items = []
    if photos_data and "photos" in photos_data:
        for p in photos_data["photos"]:
            pic = p.get("pic_max") or p.get("pic640x480")
            if pic:
                items.append({"id": p["id"], "url": pic})
    if avatar_url:
        items.append({"id": "avatar", "url": avatar_url})
    if not items:
        return 0

    page_url = f"https://ok.ru/profile/{ok_id}"

    all_photo_urls = [item["url"] for item in items]
    new_photo_urls = await db.filter_unprocessed_photos(all_photo_urls)
    if not new_photo_urls:
        return 0

    url_to_id = {item["url"]: item["id"] for item in items}
    total_saved = 0

    async def download_and_process(photo_url: str, photo_id: str) -> int:
        nonlocal total_saved
        img_bytes = await download_image_bytes(session, photo_url, sem)
        if not img_bytes:
            return 0
        prefix = f"ok_{ok_id}_{photo_id}"
        faces_count = 0
        try:
            faces = await extract_faces_safe(None, img_bytes, CROPS_DIR, prefix, timeout=30.0)
            if faces:
                faces_count = len(faces)
                total_saved += faces_count
                GLOBAL_STATS["ok_faces"] += faces_count
                await db.process_faces_batch(
                    faces_data=faces,
                    source='ok',
                    page_url=page_url,
                    photo_url=photo_url,
                    universal_info=universal_info,
                    source_id=ok_id
                )
        except Exception as e:
            logging.error(f"❌ [OK Face Error] Ошибка обработки фото id={photo_id} (ok_id={ok_id}): {e}", exc_info=True)
        return faces_count

    tasks = [download_and_process(url, url_to_id[url]) for url in new_photo_urls]
    await asyncio.gather(*tasks, return_exceptions=True)

    return total_saved

async def run_ok_photo_cycle(session: aiohttp.ClientSession, sem: asyncio.Semaphore, db: Database) -> int:
    """Один цикл обработки OK фото (5 пользователей за раз)"""
    ok_ids = await db.get_ok_batch_for_photos(OK_PHOTO_BATCH)
    if not ok_ids:
        return 0

    info_res = await _ok_call(session, "users.getInfo", weight=1.0, uids=",".join(map(str, ok_ids)), fields="FIRST_NAME,LAST_NAME,AGE,BIRTHDAY,LOCATION,PIC_MAX")
    if info_res is None or not isinstance(info_res, list):
        logging.warning(f"⚠️ [OK] Не удалось получить данные профилей OK ({len(ok_ids)} шт). Возвращаем в очередь.")
        async with db.pool.acquire() as conn:
            await conn.execute('UPDATE ok_users SET photos_processed = FALSE WHERE ok_id = ANY($1::bigint[]);', ok_ids)
        return 0

    total_faces = 0
    valid_ids = []

    for user in info_res:
        uid = int(user.get("uid"))
        city = user.get("location", {}).get("city", "").strip().lower()
        if city and city in SKIP_PLACES:
            logging.info(f"🛑 [OK] ID {uid} из '{city}' — пропуск.")
            continue

        valid_ids.append(uid)
        parts = []
        name = f"{user.get('first_name', '')} {user.get('last_name', '')}".strip()
        if name:
            parts.append(name)
        birthday = user.get("birthday")
        age = user.get("age")
        if birthday:
            parts.append(f"ДР: {birthday}")
        elif age:
            parts.append(f"Возраст: {age}")
        if city:
            parts.append(f"Город: {user.get('location', {}).get('city')}")
        avatar = user.get("pic_max")
        if avatar and "stub" in avatar:
            avatar = None
        info = " [OK] " + " | ".join(parts)
        total_faces += await process_ok_user(uid, info, avatar, session, sem, db)

    skipped_ids = set(ok_ids) - set(valid_ids)
    if skipped_ids:
        async with db.pool.acquire() as conn:
            await conn.execute('UPDATE ok_users SET friends_processed = TRUE WHERE ok_id = ANY($1::bigint[]);', list(skipped_ids))

    GLOBAL_STATS["ok_users"] += len(ok_ids)
    logging.info(f"📸 [OK] Цикл: {len(ok_ids)} юзеров проверено, {total_faces} лиц сохранено")
    return len(ok_ids)

async def run_ok_friends_cycle(session: aiohttp.ClientSession, db: Database) -> int:
    """Обработка друзей OK (5 пользователей за раз)"""
    ok_ids = await db.get_ok_batch_for_friends(FRIENDS_BATCH)
    if not ok_ids:
        return 0
    all_friends, failed_ids = [], []
    for ok_id in ok_ids:
        data = await _ok_call(session, "friends.get", weight=2.0, fid=str(ok_id))
        if data is None:
            failed_ids.append(ok_id)
        elif isinstance(data, list):
            all_friends.extend([int(i) for i in data])

    if all_friends:
        all_friends = list(set(all_friends))
        await db.add_ok_users_to_queue_batch(all_friends)

    if failed_ids:
        async with db.pool.acquire() as conn:
            await conn.execute('UPDATE ok_users SET friends_processed = FALSE WHERE ok_id = ANY($1::bigint[]);', failed_ids)
    return len(ok_ids)

async def ok_worker(session: aiohttp.ClientSession, sem: asyncio.Semaphore, db: Database):
    """OK воркер: стабильная скорость без флуда"""
    logging.info("🚀 Фоновый воркер OK зарегистрирован и ожидает запуска.")
    has_checked_credentials = False
    cycle_count = 0

    while True:
        await ok_active_event.wait()

        if not has_checked_credentials:
            logging.info("🔍 [OK Worker] Воркер включен! Проверяем валидность ключей OK API...")
            is_valid = await check_ok_tokens_health(session)
            if not is_valid:
                logging.critical("🛑 [OK Worker] Ключи OK не прошли проверку! Воркер остановлен. Проверьте .env")
                ok_active_event.clear()
                await asyncio.sleep(5)
                continue
            has_checked_credentials = True

        processed = await run_ok_photo_cycle(session, sem, db)
        if processed > 0:
            cycle_count += 1

        if cycle_count >= PHOTO_TO_FRIENDS_RATIO:
            await run_ok_friends_cycle(session, db)
            cycle_count = 0

        if processed == 0:
            friends_processed = await run_ok_friends_cycle(session, db)
            if friends_processed == 0:
                await asyncio.sleep(10)
            cycle_count = 0
            
async def _extract_urls_from_message(message):
    """Извлечение URL из сообщения или файла"""
    from aiogram.types import Message
    import io
    
    urls = []
    if message.document and message.document.file_name and message.document.file_name.endswith('.txt'):
        try:
            from main import bot
            file = await bot.get_file(message.document.file_id)
            file_bytes = io.BytesIO()
            await bot.download_file(file.file_path, file_bytes)
            content = file_bytes.getvalue().decode('utf-8', errors='ignore')
            urls = [line.strip() for line in content.splitlines() if line.strip().startswith('http')]
        except Exception as e:
            logging.error(f"Error extracting URLs from file: {e}")
    elif message.text and message.text.strip().startswith("http"):
        urls = [message.text.strip()]
    return urls