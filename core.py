#core.py
import os
import math
import logging
import threading
import concurrent.futures
import multiprocessing
import asyncio
import hashlib
import time

# Оптимизация для CPU
os.environ["OMP_NUM_THREADS"] = "4"
os.environ["MKL_NUM_THREADS"] = "4"
os.environ["OPENBLAS_NUM_THREADS"] = "4"
os.environ["VECLIB_MAXIMUM_THREADS"] = "4"
os.environ["NUMEXPR_NUM_THREADS"] = "4"

# Глушим логи
os.environ["OPENCV_LOG_LEVEL"] = "SILENT"
os.environ["OPENCV_OPENCL_RUNTIME"] = ""
os.environ["OPENCV_OPENCL_DEVICE"] = "disabled"

import cv2
import numpy as np
import asyncpg
from pgvector.asyncpg import register_vector
import warnings
from insightface.app import FaceAnalysis
from insightface.app.common import Face
from insightface.utils import face_align
from numpy.linalg import norm
from dotenv import load_dotenv
from collections import defaultdict
from datetime import datetime, timedelta
import onnxruntime as ort

# Отключаем потоки OpenCV
cv2.setNumThreads(0)
load_dotenv()

# Оптимизируем пул процессов - оставляем только для тяжелых CPU операций
# Кластеризация и пересечение кластеров - это единственное, что требует процессов
MATH_POOL = concurrent.futures.ProcessPoolExecutor(max_workers=2)

# --- СЕМАФОРЫ ДЛЯ ОПТИМАЛЬНОГО РАСПРЕДЕЛЕНИЯ ---
_cpu_analysis_sem = asyncio.Semaphore(4)  # Для кластеризации

# --- КОНСТАНТЫ НАСТРОЕК ---
FACE_MIN_SIZE = 28
FACE_MIN_BLUR = 35.0
FACE_MATCH_THRESHOLD = 0.4
# --------------------------

DB_USER = os.getenv("DB_USER", "bot_user")
DB_PASS = os.getenv("DB_PASS", "strong_password_123")
DB_HOST = os.getenv("DB_HOST", "localhost")
DB_NAME = os.getenv("DB_NAME", "faces_db")

class FaceEngine:
    def __init__(self):
        warnings.filterwarnings("ignore", category=FutureWarning, module="insightface")
        print("⏳ Инициализация FaceEngine (Detection: SCRFD, Recognition: AdaFace ONNX)...")
        
        # Мьютекс для защиты внутренних C++ структур InsightFace и ONNX от гонок потоков
        self._lock = threading.Lock()
        
        # --- ОПТИМИЗАЦИЯ ONNX ДЛЯ МНОГОПОТОЧНОСТИ ---
        sess_options = ort.SessionOptions()
        sess_options.intra_op_num_threads = 2
        sess_options.inter_op_num_threads = 1
        sess_options.execution_mode = ort.ExecutionMode.ORT_SEQUENTIAL
        sess_options.enable_cpu_mem_arena = False
        sess_options.graph_optimization_level = ort.GraphOptimizationLevel.ORT_ENABLE_ALL
        # --------------------------------
        
        self.detector = FaceAnalysis(
            name='buffalo_l', 
            providers=['CPUExecutionProvider'],
            allowed_modules=['detection', 'genderage']
        )
        self.detector.prepare(ctx_id=0, det_size=(320, 320), det_thresh=0.6)
        
        adaface_path = "adaface.onnx"
        if not os.path.exists(adaface_path):
            raise FileNotFoundError(f"❌ Файл {adaface_path} не найден! Убедись, что он лежит рядом с core.py")
            
        self.adaface_session = ort.InferenceSession(
            adaface_path, 
            sess_options=sess_options, 
            providers=['CPUExecutionProvider']
        )
        self.input_name = self.adaface_session.get_inputs()[0].name
        self.output_name = self.adaface_session.get_outputs()[0].name

    def _get_adaface_embedding(self, face_img_112):
        """Получение эмбеддинга через AdaFace с оптимизацией"""
        aligned_rgb = cv2.cvtColor(face_img_112, cv2.COLOR_BGR2RGB)
        blob = np.transpose(aligned_rgb, (2, 0, 1)).astype(np.float32)
        blob = np.expand_dims(blob, axis=0)
        blob = (blob / 127.5) - 1.0
        
        net_out = self.adaface_session.run([self.output_name], {self.input_name: blob})[0]
        embedding = net_out[0]
        # Нормализация с защитой от деления на ноль
        emb_norm = norm(embedding)
        if emb_norm > 0:
            return embedding / emb_norm
        return embedding

    def get_faces_from_bytes(self, img_bytes: bytes, save_dir: str, prefix: str):
        """Извлечение лиц из байтов изображения с оптимизацией и input_size=(320, 320)"""
        import hashlib
        import os
        import cv2
        import numpy as np
        import math
        import logging
        from insightface.app.common import Face
        from insightface.utils import face_align

        if not img_bytes:
            return []
        
        # Быстрая проверка на GIF и HTML
        if img_bytes.startswith(b'GIF') or img_bytes.startswith(b'<') or b'html' in img_bytes[:20].lower():
            return []

        np_arr = np.frombuffer(img_bytes, np.uint8)
        img = cv2.imdecode(np_arr, cv2.IMREAD_COLOR)
        if img is None:
            return []

        # Сжимаем гигантские фото (4K/8K со смартфонов), чтобы не перегружать память
        h, w = img.shape[:2]
        max_dim = max(h, w)
        if max_dim > 1280:
            scale = 1280.0 / max_dim
            img = cv2.resize(img, (int(w * scale), int(h * scale)), interpolation=cv2.INTER_AREA)

        results = []

        with self._lock:
            # КРИТИЧЕСКИ ВАЖНО: input_size=(320, 320) заставляет SCRFD работать за 15 мс вместо 25 секунд
            bboxes, kpss = self.detector.models['detection'].detect(
                img, 
                input_size=(320, 320), 
                max_num=0, 
                metric='default'
            )
            if bboxes is None or bboxes.shape[0] == 0:
                return []

            # Предварительная фильтрация по размеру
            valid_indices = []
            for i in range(bboxes.shape[0]):
                bbox = bboxes[i, 0:4]
                width = bbox[2] - bbox[0]
                height = bbox[3] - bbox[1]
                if width >= FACE_MIN_SIZE and height >= FACE_MIN_SIZE:
                    valid_indices.append(i)

            if not valid_indices:
                return []

            # Пакетная обработка лиц
            for i in valid_indices:
                bbox = bboxes[i, 0:4]
                det_score = bboxes[i, 4]
                kps = kpss[i] if kpss is not None else None
                
                face = Face(bbox=bbox, kps=kps, det_score=det_score)
                face_img_high_res = face_align.norm_crop(img, landmark=face.kps, image_size=224)
                face_img_small = cv2.resize(face_img_high_res, (112, 112))
                
                # Проверка на размытие
                blur_score = cv2.Laplacian(face_img_small, cv2.CV_64F).var()
                if blur_score < FACE_MIN_BLUR:
                    continue
                
                capped_blur = min(blur_score, FACE_MIN_BLUR * 10.0)

                # Получение эмбеддинга
                embedding = self._get_adaface_embedding(face_img_small)
                quality = (width * height) * face.det_score * capped_blur
                
                crop_filename = f"{prefix}_face_{i}.jpg"
                
                # Шардинг директории
                name_hash = hashlib.md5(crop_filename.encode('utf-8')).hexdigest()
                shard_dir = os.path.join(save_dir, name_hash[:2], name_hash[2:4])
                os.makedirs(shard_dir, exist_ok=True)
                crop_path = os.path.join(shard_dir, crop_filename)
                
                # Сохранение с высоким качеством
                success = cv2.imwrite(crop_path, face_img_high_res, [int(cv2.IMWRITE_JPEG_QUALITY), 95])
                if not success:
                    logging.error(f"❌ Ошибка сохранения кропа: {crop_path}")
                    continue

                results.append({
                    "embedding": embedding.tolist(),
                    "quality": float(quality),
                    "crop_path": crop_path
                })
        
        return results

    def extract_search_face(self, image_path, save_dir, prefix):
        """Извлечение лица для поиска с оптимизацией"""
        import hashlib
        import os
        import cv2
        import logging
        from insightface.utils import face_align

        img = cv2.imread(image_path)
        if img is None:
            return None
        
        # Пробуем улучшить качество для темных фото
        faces = self.detector.get(img)
        if not faces:
            try:
                lab = cv2.cvtColor(img, cv2.COLOR_BGR2LAB)
                l, a, b = cv2.split(lab)
                clahe = cv2.createCLAHE(clipLimit=3.0, tileGridSize=(8, 8))
                cl = clahe.apply(l)
                limg = cv2.merge((cl, a, b))
                img_clahe = cv2.cvtColor(limg, cv2.COLOR_LAB2BGR)
                faces = self.detector.get(img_clahe)
                if faces:
                    img = img_clahe
            except:
                pass
        
        if not faces:
            return None

        # Берем самое большое лицо
        largest_face = max(faces, key=lambda f: (f.bbox[2] - f.bbox[0]) * (f.bbox[3] - f.bbox[1]))
        
        face_img_high_res = face_align.norm_crop(img, landmark=largest_face.kps, image_size=224)
        face_img_small = cv2.resize(face_img_high_res, (112, 112))
        
        embedding = self._get_adaface_embedding(face_img_small)
        
        crop_filename = f"{prefix}_search_crop.jpg"
        
        # Шардинг директории
        name_hash = hashlib.md5(crop_filename.encode('utf-8')).hexdigest()
        shard_dir = os.path.join(save_dir, name_hash[:2], name_hash[2:4])
        os.makedirs(shard_dir, exist_ok=True)
        crop_path = os.path.join(shard_dir, crop_filename)
        
        success = cv2.imwrite(crop_path, face_img_high_res, [int(cv2.IMWRITE_JPEG_QUALITY), 95])
        if not success:
            logging.error(f"❌ Ошибка сохранения эталона поиска: {crop_path}")
            return None

        return {"embedding": embedding.tolist(), "crop_path": crop_path}


class Database:
    def __init__(self):
        self.pool = None
        self._insert_cache = {}  # Кэш для быстрых вставок
        self._batch_size = 50  # Размер пакета для массовых вставок

    async def connect(self):
        """Подключение к БД с оптимизированными параметрами"""
        retries = 5
        for i in range(retries):
            try:
                conn = await asyncpg.connect(
                    user=DB_USER, 
                    password=DB_PASS, 
                    database=DB_NAME, 
                    host=DB_HOST,
                    command_timeout=60,
                    server_settings={
                        'tcp_keepalives_idle': '60',
                        'tcp_keepalives_interval': '10',
                        'tcp_keepalives_count': '6'
                    }
                )
                try:
                    await conn.execute('CREATE EXTENSION IF NOT EXISTS vector;')
                    await conn.execute('CREATE EXTENSION IF NOT EXISTS pg_trgm;')
                finally:
                    await conn.close()

                async def init_conn(connection):
                    await register_vector(connection)

                # ОПТИМИЗИРОВАННЫЙ ПУЛ СОЕДИНЕНИЙ
                self.pool = await asyncpg.create_pool(
                    user=DB_USER, 
                    password=DB_PASS, 
                    database=DB_NAME, 
                    host=DB_HOST,
                    init=init_conn,
                    min_size=10,           # Минимальный размер пула
                    max_size=50,           # Максимальный размер пула
                    max_queries=5000,      # Запросов на соединение
                    max_inactive_connection_lifetime=600,
                    command_timeout=60,
                    server_settings={
                        'tcp_keepalives_idle': '60',
                        'tcp_keepalives_interval': '10',
                        'tcp_keepalives_count': '6'
                    }
                )
                logging.info("✅ Успешное подключение к базе данных.")
                break
            except Exception as e:
                logging.error(f"❌ Ошибка подключения к БД: {e}. Попытка {i+1} из {retries}...")
                await asyncio.sleep(5)
        else:
            raise ConnectionError("Не удалось подключиться к PostgreSQL после 5 попыток.")

        # Создание таблиц
        async with self.pool.acquire() as conn:
            await self._create_tables(conn)
            
        # Запускаем построение индексов в фоне
        asyncio.create_task(self._ensure_indexes())

    async def _create_tables(self, conn):
        """Создание всех необходимых таблиц"""
        await conn.execute('''
            CREATE TABLE IF NOT EXISTS vk_users (
                vk_id BIGINT PRIMARY KEY,
                photos_processed BOOLEAN DEFAULT FALSE,
                friends_processed BOOLEAN DEFAULT FALSE,
                priority INT DEFAULT 0
            );
        ''')
        await conn.execute('''
            CREATE TABLE IF NOT EXISTS ok_users (
                ok_id BIGINT PRIMARY KEY,
                photos_processed BOOLEAN DEFAULT FALSE,
                friends_processed BOOLEAN DEFAULT FALSE,
                priority INT DEFAULT 0
            );
        ''')
        await conn.execute('''
            CREATE TABLE IF NOT EXISTS fbig_queue (
                url TEXT PRIMARY KEY,
                status VARCHAR(20) DEFAULT 'pending',
                priority INT DEFAULT 0,
                updated_at TIMESTAMP DEFAULT NOW()
            );
        ''')
        await conn.execute('''
            CREATE TABLE IF NOT EXISTS fbig_noproxy_queue (
                url TEXT PRIMARY KEY,
                status VARCHAR(20) DEFAULT 'pending',
                priority INT DEFAULT 0,
                updated_at TIMESTAMP DEFAULT NOW()
            );
        ''')
        await conn.execute('''
            CREATE TABLE IF NOT EXISTS web_queue (
                url TEXT PRIMARY KEY,
                status VARCHAR(20) DEFAULT 'pending',
                priority INT DEFAULT 0,
                updated_at TIMESTAMP DEFAULT NOW()
            );
        ''')
        await conn.execute('''
            CREATE TABLE IF NOT EXISTS web_fast_queue (
                url TEXT PRIMARY KEY,
                status VARCHAR(20) DEFAULT 'pending',
                updated_at TIMESTAMP DEFAULT NOW()
            );
        ''')
        try:
            await conn.execute("ALTER TABLE web_queue ADD COLUMN IF NOT EXISTS config JSONB DEFAULT '{}'::jsonb;")
            await conn.execute("ALTER TABLE web_fast_queue ADD COLUMN IF NOT EXISTS config JSONB DEFAULT '{}'::jsonb;")
        except Exception as e:
            pass
        await conn.execute('''
            CREATE TABLE IF NOT EXISTS tg_sessions (
                phone VARCHAR(20) PRIMARY KEY,
                session_string TEXT NOT NULL
            );
        ''')
        await conn.execute('''
            CREATE TABLE IF NOT EXISTS tg_channels (
                channel_link TEXT PRIMARY KEY,
                last_msg_id INT DEFAULT 0,
                added_at TIMESTAMP DEFAULT NOW()
            );
        ''')
        try:
            await conn.execute('ALTER TABLE tg_channels ADD COLUMN is_initial_done BOOLEAN DEFAULT FALSE;')
        except asyncpg.exceptions.DuplicateColumnError:
            pass
        try:
            await conn.execute('ALTER TABLE tg_channels ADD COLUMN IF NOT EXISTS priority INT DEFAULT 0;')
        except Exception:
            pass
        await conn.execute('''
            CREATE TABLE IF NOT EXISTS faces (
                id BIGSERIAL PRIMARY KEY,
                vk_id BIGINT REFERENCES vk_users(vk_id) ON DELETE CASCADE,
                embedding vector(512) NOT NULL,
                photo_url TEXT NOT NULL,
                page_url TEXT NOT NULL,
                crop_path TEXT NOT NULL,
                quality_score FLOAT NOT NULL,
                universal_info TEXT DEFAULT '',
                parsed_at TIMESTAMP DEFAULT NOW(),
                ok_id BIGINT REFERENCES ok_users(ok_id) ON DELETE CASCADE,
                source VARCHAR(10) DEFAULT 'vk'
            );
        ''')

        # Синхронизация счетчика
        try:
            await conn.execute('''
                DO $$
                DECLARE
                    seq_name TEXT;
                    max_id BIGINT;
                BEGIN
                    SELECT pg_get_serial_sequence('faces', 'id') INTO seq_name;
                    IF seq_name IS NULL THEN
                        seq_name := 'faces_new_id_seq';
                    END IF;
                    SELECT MAX(id) INTO max_id FROM faces;
                    IF max_id IS NULL THEN
                        max_id := 1;
                    END IF;
                    EXECUTE format('SELECT setval(%L, %s)', seq_name, max_id);
                EXCEPTION WHEN OTHERS THEN
                END $$;
            ''')
            logging.info("✅ Последовательность ID для таблицы faces синхронизирована.")
        except Exception as e:
            logging.error(f"⚠️ Ошибка синхронизации последовательности: {e}")

    async def _ensure_indexes(self):
        """Создание индексов с оптимизацией и отключенным таймаутом для тяжелых партиций"""
        import logging
        import asyncio
        import asyncpg

        logging.info("⏳ Проверка индексов партиционированной таблицы...")
        try:
            async with self.pool.acquire() as conn:
                # Убиваем зависшие процессы с блокировками
                try:
                    await conn.execute("""
                        SELECT pg_terminate_backend(pid)
                        FROM pg_stat_activity
                        WHERE datname = current_database()
                          AND pid <> pg_backend_pid()
                          AND state IN ('active', 'idle in transaction')
                          AND (query ILIKE '%CREATE INDEX%faces%' OR query ILIKE '%VACUUM%');
                    """)
                    await asyncio.sleep(1)
                except Exception as term_ex:
                    logging.debug(f"Пропуск завершения процессов: {term_ex}")

                # Получаем список партиций
                partitions = await conn.fetch("""
                    SELECT
                        child.relname AS partition_name
                    FROM pg_inherits
                    JOIN pg_class parent ON pg_inherits.inhparent = parent.oid
                    JOIN pg_class child  ON pg_inherits.inhrelid  = child.oid
                    WHERE parent.relname = 'faces'
                    ORDER BY child.relname;
                """)

                safe_maintenance_mem = "4GB"
                parallel_workers = 4

                if not partitions:
                    logging.warning("⚠️ Партиции таблицы faces не найдены.")
                    idx_exists = await conn.fetchval(
                        "SELECT 1 FROM pg_indexes WHERE indexname = 'faces_embedding_idx';"
                    )
                    if not idx_exists:
                        logging.info("🏗 Строим глобальный HNSW индекс...")
                        # Отдельный коннект без таймаута для длительного построения
                        build_conn = await asyncpg.connect(
                            user=DB_USER,
                            password=DB_PASS,
                            database=DB_NAME,
                            host=DB_HOST,
                            command_timeout=None
                        )
                        try:
                            await build_conn.execute("SET statement_timeout = 0;")
                            await build_conn.execute(f"SET maintenance_work_mem = '{safe_maintenance_mem}';")
                            await build_conn.execute(f"SET max_parallel_maintenance_workers = {parallel_workers};")
                            await build_conn.execute("""
                                CREATE INDEX IF NOT EXISTS faces_embedding_idx
                                ON faces USING hnsw (embedding vector_cosine_ops)
                                WITH (m = 16, ef_construction = 128);
                            """)
                        finally:
                            await build_conn.close()
                    return

                partition_names = [r['partition_name'] for r in partitions]
                active_partition = partition_names[-1]

                for pname in partition_names:
                    idx_name = f"{pname}_emb_idx"
                    idx_exists = await conn.fetchval(
                        "SELECT 1 FROM pg_indexes WHERE indexname = $1;",
                        idx_name
                    )

                    if not idx_exists:
                        is_active = (pname == active_partition)
                        ef = 64 if is_active else 128
                        logging.info(f"🏗 Строим HNSW для {pname} (ef_construction={ef}, без таймаута)...")

                        build_conn = None
                        try:
                            # КРИТИЧНО: подключаемся с command_timeout=None, чтобы asyncpg не сбрасывал соединение через 60 сек
                            build_conn = await asyncpg.connect(
                                user=DB_USER,
                                password=DB_PASS,
                                database=DB_NAME,
                                host=DB_HOST,
                                command_timeout=None
                            )
                            await build_conn.execute("SET statement_timeout = 0;")
                            await build_conn.execute(f"SET maintenance_work_mem = '{safe_maintenance_mem}';")
                            await build_conn.execute(f"SET max_parallel_maintenance_workers = {parallel_workers};")
                            await build_conn.execute(f"""
                                CREATE INDEX IF NOT EXISTS {idx_name}
                                ON {pname} USING hnsw (embedding vector_cosine_ops)
                                WITH (m = 16, ef_construction = {ef});
                            """)
                            logging.info(f"✅ Индекс {idx_name} успешно построен.")
                        except Exception as build_err:
                            logging.error(f"⚠️ Не удалось построить индекс {idx_name}: {build_err}", exc_info=True)
                        finally:
                            if build_conn and not build_conn.is_closed():
                                await build_conn.close()
                    else:
                        logging.info(f"✅ {pname}: индекс существует.")

                # Вспомогательные индексы
                await conn.execute('CREATE INDEX IF NOT EXISTS faces_photo_url_idx ON faces(photo_url);')
                await conn.execute('CREATE INDEX IF NOT EXISTS faces_page_url_idx ON faces(page_url);')
                await conn.execute(
                    'CREATE INDEX IF NOT EXISTS faces_universal_info_trgm_idx '
                    'ON faces USING gin (universal_info gin_trgm_ops);'
                )
                await conn.execute(
                    'CREATE INDEX IF NOT EXISTS faces_page_url_trgm_idx '
                    'ON faces USING gin (page_url gin_trgm_ops);'
                )

            logging.info("✅ Все индексы партиций проверены.")
        except Exception as e:
            logging.error(f"❌ Ошибка проверки индексов: {e}", exc_info=True)

    @staticmethod
    def _cluster_contacts_cpu(companions: list, cluster_threshold: float):
        """Векторизованная кластеризация контактов (NumPy BLAS)"""
        import numpy as np
        if not companions:
            return []

        # Если передан порог дистанции (например, 0.29), переводим в порог косинусного сходства для AdaFace (>= 0.45)
        min_sim = (1.0 - cluster_threshold) if cluster_threshold < 0.40 else cluster_threshold
        min_sim = max(0.45, min(0.75, min_sim))

        embeddings = []
        valid_companions = []
        for c in companions:
            raw_emb = c.get('embedding')
            if raw_emb is None:
                continue
            if hasattr(raw_emb, 'to_numpy'):
                vec = raw_emb.to_numpy().astype(np.float32)
            else:
                vec = np.asarray(raw_emb, dtype=np.float32)
            norm_val = np.linalg.norm(vec)
            if norm_val > 0:
                vec = vec / norm_val
            embeddings.append(vec)
            c_copy = dict(c)
            c_copy['embedding_np'] = vec
            valid_companions.append(c_copy)

        if not valid_companions:
            return []

        emb_matrix = np.vstack(embeddings)
        clusters_indices = []
        cluster_centers = []

        for idx, emb in enumerate(emb_matrix):
            if not cluster_centers:
                clusters_indices.append([idx])
                cluster_centers.append(emb)
                continue

            centers_matrix = np.vstack(cluster_centers)
            sims = np.dot(centers_matrix, emb)
            best_cluster_idx = int(np.argmax(sims))

            if sims[best_cluster_idx] >= min_sim:
                clusters_indices[best_cluster_idx].append(idx)
            else:
                clusters_indices.append([idx])
                cluster_centers.append(emb)

        clusters = []
        for c_idx in clusters_indices:
            cluster_items = []
            seen_photos = set()
            for i in c_idx:
                item = valid_companions[i]
                # Убираем сырой вектор из словаря, оставляя только компактный список для пересечений
                item['embedding'] = item.pop('embedding_np').tolist()
                cluster_items.append(item)
            clusters.append(cluster_items)

        clusters.sort(key=lambda c: (len(set(f.get('page_url') for f in c)), len(c)), reverse=True)
        return clusters

    @staticmethod
    def _intersect_clusters_cpu(clusters_a: list, clusters_b: list, threshold: float):
        """Векторизованное пересечение кластеров через матричное умножение (M, 512) @ (512, N)"""
        import numpy as np
        if not clusters_a or not clusters_b:
            return []

        min_sim = (1.0 - threshold) if threshold < 0.40 else threshold
        min_sim = max(0.45, min(0.75, min_sim))

        centers_a = np.array([c[0]['embedding'] for c in clusters_a], dtype=np.float32)
        centers_b = np.array([c[0]['embedding'] for c in clusters_b], dtype=np.float32)

        sim_matrix = np.dot(centers_a, centers_b.T)

        mutual_clusters = []
        used_b = set()

        for idx_a in range(len(clusters_a)):
            best_idx_b = int(np.argmax(sim_matrix[idx_a]))
            best_sim = float(sim_matrix[idx_a, best_idx_b])

            if best_sim < min_sim or best_idx_b in used_b:
                continue

            used_b.add(best_idx_b)
            cluster_a = clusters_a[idx_a]
            cluster_b = clusters_b[best_idx_b]

            combined_cluster = cluster_a + cluster_b
            seen_ids = set()
            unique_cluster = []
            for face in combined_cluster:
                if face['id'] not in seen_ids:
                    unique_cluster.append(face)
                    seen_ids.add(face['id'])

            mutual_clusters.append({
                "contact_faces": unique_cluster,
                "cluster_a": cluster_a,
                "cluster_b": cluster_b,
                "similarity": round(best_sim * 100, 1)
            })

        return mutual_clusters

    # --- ОПТИМИЗИРОВАННЫЕ МЕТОДЫ ДЛЯ РАБОТЫ С БД ---

    async def clear_web_queues(self, queue_type: str) -> int:
        """Очистка очередей"""
        table = "web_fast_queue" if queue_type == "fast" else "web_queue"
        async with self.pool.acquire() as conn:
            result = await conn.execute(f"DELETE FROM {table} WHERE status = 'pending';")
            if result.startswith('DELETE'):
                return int(result.split()[1])
        return 0

    async def insert_local_face_fast(self, face_data: dict, photo_hash: str, filename: str):
        """Быстрая вставка локальных фото"""
        async with self.pool.acquire() as conn:
            await conn.execute('''
                INSERT INTO faces (source, embedding, photo_url, page_url, crop_path, quality_score, universal_info, parsed_at)
                VALUES ('local', $1, $2, 'local_import', $3, $4, $5, NOW());
            ''', face_data['embedding'], photo_hash, face_data['crop_path'], face_data['quality'], filename)

    async def search_by_text(self, text_query: str, limit: int = 100) -> list:
        """Поиск по тексту с оптимизацией GIN триграммных индексов"""
        tokens = text_query.strip().split()
        if not tokens:
            return []

        conditions = []
        params = []

        for i, token in enumerate(tokens):
            sql_like = token.replace('*', '%').replace('?', '_')
            if '%' not in sql_like and '_' not in sql_like:
                sql_like = f"%{sql_like}%"
            params.append(sql_like)
            conditions.append(f"(universal_info ILIKE ${i+1} OR page_url ILIKE ${i+1})")

        where_clause = " AND ".join(conditions)

        query = f"""
            SELECT 
                id, 
                COALESCE(vk_id, ok_id) AS vk_id, 
                source, 
                photo_url, 
                page_url, 
                crop_path, 
                universal_info, 
                quality_score, 
                parsed_at
            FROM faces
            WHERE {where_clause}
            ORDER BY parsed_at DESC
            LIMIT {limit};
        """

        async with self.pool.acquire() as conn:
            async with conn.transaction():
                await conn.execute('SET LOCAL pg_trgm.similarity_threshold = 0.3;')
                rows = await conn.fetch(query, *params)
                return [dict(r) for r in rows]

    async def get_grouped_contacts(self, target_embedding: list, target_threshold: float = 0.45, cluster_threshold: float = 0.29):
        """Получение сгруппированных контактов с использованием HNSW индекса"""
        import asyncio
        import logging
        
        async with self.pool.acquire() as conn:
            target_distance = 1.0 - target_threshold
            
            logging.info(f"🔍 [DB] Поиск общих фотографий для эталона (дистанция <= {target_distance:.2f})...")
            
            # КРИТИЧЕСКИ ВАЖНО: ORDER BY embedding <=> $1 ASC LIMIT 500 заставляет PostgreSQL использовать HNSW-индекс!
            async with conn.transaction():
                await conn.execute('SET LOCAL hnsw.ef_search = 400;')
                await conn.execute('SET LOCAL enable_seqscan = off;')
                target_rows = await conn.fetch('''
                    SELECT id, photo_url 
                    FROM faces 
                    WHERE embedding <=> $1 <= $2
                    ORDER BY embedding <=> $1 ASC
                    LIMIT 500;
                ''', target_embedding, target_distance)
            
            if not target_rows:
                logging.info("🤷 [DB] Эталон не найден.")
                return []
                
            target_ids = [r['id'] for r in target_rows]
            raw_photo_urls = list(set([r['photo_url'] for r in target_rows if r['photo_url']]))
            
            invalid_urls = {"Offline_Archive_Image", "Offline_File", "local_import", "", "None"}
            target_photo_urls = [
                u for u in raw_photo_urls
                if u not in invalid_urls and not u.startswith("data:image") and not u.startswith("offline_b64_")
            ]
            
            if not target_photo_urls:
                logging.info("🤷 [DB] У эталона нет групповых фото с валидными URL.")
                return []
                
            logging.info(f"🔍 [DB] Найдено {len(target_photo_urls)} уникальных фото. Извлекаем соседей...")
            
            companions = await conn.fetch('''
                SELECT id, COALESCE(vk_id, ok_id) AS vk_id, embedding, crop_path, photo_url, page_url, universal_info, source, parsed_at
                FROM faces 
                WHERE photo_url = ANY($1::text[]) AND id != ALL($2::bigint[])
                LIMIT 3000;
            ''', target_photo_urls, target_ids)
            
            if not companions:
                logging.info("🤷 [DB] Лиц-соседей на этих фото не обнаружено.")
                return []
                
            logging.info(f"🔍 [DB] Извлечено {len(companions)} лиц-соседей. Передаем на кластеризацию...")
            
            loop = asyncio.get_running_loop()
            async with _cpu_analysis_sem:
                # Выполняем в ThreadPoolExecutor (None), чтобы не сериализовать тысячи векторов через pickle в отдельный процесс
                clusters = await loop.run_in_executor(
                    None, 
                    self._cluster_contacts_cpu, 
                    [dict(c) for c in companions], 
                    cluster_threshold
                )
            logging.info(f"✅ [DB] Кластеризация завершена: получено {len(clusters)} уникальных контактов.")
            return clusters

    async def find_mutual_connections(self, emb_a: list, emb_b: list, target_threshold: float = 0.45, cluster_threshold: float = 0.29):
        """Поиск общих связей с параллельной выборкой из БД"""
        import asyncio
        import logging
        
        logging.info("🔗 [Анализ] Запуск параллельного поиска контактов для Особы 1 и Особы 2...")
        clusters_a, clusters_b = await asyncio.gather(
            self.get_grouped_contacts(emb_a, target_threshold=target_threshold, cluster_threshold=cluster_threshold),
            self.get_grouped_contacts(emb_b, target_threshold=target_threshold, cluster_threshold=cluster_threshold)
        )
        
        if not clusters_a or not clusters_b:
            logging.info("🤷 [Анализ] У одной из особ нет контактов.")
            return []
            
        logging.info(f"🧠 [Анализ] Передаем {len(clusters_a)} и {len(clusters_b)} кластеров на пересечение...")
        loop = asyncio.get_running_loop()
        async with _cpu_analysis_sem:
            mutual_clusters = await loop.run_in_executor(
                None, 
                self._intersect_clusters_cpu, 
                clusters_a, 
                clusters_b, 
                cluster_threshold
            )
        logging.info(f"✅ [Анализ] Найдено общих связей: {len(mutual_clusters)}")
        return mutual_clusters

    # --- МЕТОДЫ ДЛЯ РАБОТЫ С ОЧЕРЕДЯМИ ---

    async def add_web_fast_urls(self, urls: list, config: dict = None):
        if not urls:
            return
        import json
        cfg_str = json.dumps(config or {})
        async with self.pool.acquire() as conn:
            await conn.executemany('''
                INSERT INTO web_fast_queue (url, status, config) VALUES ($1, 'pending', $2::jsonb)
                ON CONFLICT (url) DO UPDATE SET status = 'pending', config = EXCLUDED.config, updated_at = NOW();
            ''', [(u, cfg_str) for u in urls])

    async def get_web_fast_batch(self, batch_size: int = 1):
        import json
        async with self.pool.acquire() as conn:
            rows = await conn.fetch('''
                UPDATE web_fast_queue SET status = 'processing', updated_at = NOW()
                WHERE url IN (
                    SELECT url FROM web_fast_queue 
                    WHERE status = 'pending' AND updated_at <= NOW()
                    ORDER BY updated_at ASC LIMIT $1 
                    FOR UPDATE SKIP LOCKED
                ) RETURNING url, config;
            ''', batch_size)
            return [{"url": r['url'], "config": json.loads(r['config']) if isinstance(r['config'], str) else r['config']} for r in rows]

    async def defer_domain(self, domain: str, queue_type: str, hours: int = 1) -> int:
        """Откладывает все ссылки домена"""
        table = "web_fast_queue" if queue_type == "fast" else "web_queue"
        clean_domain = domain.replace("www.", "")
        async with self.pool.acquire() as conn:
            result = await conn.execute(f'''
                UPDATE {table} 
                SET updated_at = NOW() + INTERVAL '{hours} hour' 
                WHERE url ~* ('^https?://(?:[a-zA-Z0-9-]+\.)?' || $1 || '(/|$)') 
                AND status = 'pending';
            ''', clean_domain)
            if result.startswith('UPDATE'):
                return int(result.split()[1])
        return 0

    async def count_active_domains(self, queue_type: str) -> int:
        """Считает активные домены"""
        table = "web_fast_queue" if queue_type == "fast" else "web_queue"
        async with self.pool.acquire() as conn:
            count = await conn.fetchval(f'''
                SELECT COUNT(DISTINCT substring(url from '^https?://([^/]+)')) 
                FROM {table} 
                WHERE status = 'pending' AND updated_at <= NOW();
            ''')
            return count or 0

    async def update_web_fast_status(self, url: str, status: str):
        async with self.pool.acquire() as conn:
            await conn.execute("UPDATE web_fast_queue SET status = $1, updated_at = NOW() WHERE url = $2;", status, url)

    async def delete_faces_mixed(self, input_str: str) -> int:
        """Удаление лиц по смешанному вводу с пакетной проверкой освободившихся кропов"""
        import os

        items = [x.strip() for x in input_str.split(',') if x.strip()]
        ids = [int(x) for x in items if x.isdigit()]
        urls = [x for x in items if x.startswith('http')]

        deleted_count = 0
        paths_to_check = []

        async with self.pool.acquire() as conn:
            async with conn.transaction():
                if ids:
                    rows = await conn.fetch('SELECT crop_path FROM faces WHERE id = ANY($1::bigint[]);', ids)
                    paths_to_check.extend([r['crop_path'] for r in rows])
                    res = await conn.execute('DELETE FROM faces WHERE id = ANY($1::bigint[]);', ids)
                    if res.startswith('DELETE'):
                        deleted_count += int(res.split()[1])

                if urls:
                    rows = await conn.fetch('SELECT crop_path FROM faces WHERE page_url = ANY($1::text[]) OR photo_url = ANY($1::text[]);', urls)
                    paths_to_check.extend([r['crop_path'] for r in rows])
                    res = await conn.execute('DELETE FROM faces WHERE page_url = ANY($1::text[]) OR photo_url = ANY($1::text[]);', urls)
                    if res.startswith('DELETE'):
                        deleted_count += int(res.split()[1])

            # Пакетная проверка: находим все файлы, на которые больше нет ссылок в БД, за 1 запрос
            unique_paths = set(paths_to_check)
            if unique_paths:
                still_used_rows = await conn.fetch(
                    'SELECT DISTINCT crop_path FROM faces WHERE crop_path = ANY($1::text[]);',
                    list(unique_paths)
                )
                still_used = {r['crop_path'] for r in still_used_rows}

                for path in unique_paths:
                    if path not in still_used and os.path.exists(path):
                        try:
                            os.remove(path)
                        except OSError:
                            pass

        return deleted_count

    async def get_general_stats(self) -> dict:
        """Получение общей статистики"""
        async with self.pool.acquire() as conn:
            faces_count = await conn.fetchval("SELECT COUNT(*) FROM faces;")
            pages_count = await conn.fetchval("SELECT COUNT(DISTINCT page_url) FROM faces;")
            db_size_bytes = await conn.fetchval("SELECT pg_database_size(current_database());")
            
            return {
                "faces_count": faces_count or 0,
                "pages_count": pages_count or 0,
                "db_size_bytes": db_size_bytes or 0
            }

    async def run_maintenance(self) -> dict:
        """Запуск обслуживания БД"""
        import shutil
        import os
        import logging
        import asyncpg

        result = {"status": False, "type": "error", "message": "Неизвестная ошибка"}
        try:
            conn = await asyncpg.connect(
                user=DB_USER, password=DB_PASS, database=DB_NAME, host=DB_HOST,
                command_timeout=None,
                server_settings={
                    'tcp_keepalives_idle': '60',
                    'tcp_keepalives_interval': '10',
                    'tcp_keepalives_count': '6'
                }
            )
            try:
                free_bytes = shutil.disk_usage('/').free
                table_bytes = await conn.fetchval("SELECT pg_total_relation_size('faces');") or 0
                total_ram_bytes = os.sysconf('SC_PAGE_SIZE') * os.sysconf('SC_PHYS_PAGES')

                free_gb = free_bytes / (1024**3)
                table_gb = table_bytes / (1024**3)
                total_ram_gb = total_ram_bytes / (1024**3)

                maintenance_mem_gb = 4

                logging.info(f"💾 [Manual Maintenance] RAM: {total_ram_gb:.0f}ГБ, Таблица: {table_gb:.1f}ГБ.")

                if free_bytes < table_bytes * 1.2:
                    logging.warning(f"⚠️ [Manual Maintenance] Мало места на диске ({free_gb:.1f} ГБ). Пропускаем VACUUM FULL.")

                    await conn.execute("VACUUM ANALYZE faces;")
                    await conn.execute(f"SET maintenance_work_mem = '{maintenance_mem_gb}GB';")
                    await conn.execute("SET max_parallel_maintenance_workers = 4;")
                    await conn.execute("DROP INDEX IF EXISTS faces_embedding_idx;")
                    await conn.execute("""
                        CREATE INDEX faces_embedding_idx
                        ON faces USING hnsw (embedding vector_cosine_ops)
                        WITH (m = 16, ef_construction = 64);
                    """)

                    result = {
                        "status": True,
                        "type": "partial",
                        "message": f"⚠️ <b>МАЛО МЕСТА для полной дефрагментации!</b>\nСвободно: {free_gb:.1f} ГБ\n\n<i>Выполнена очистка и построение HNSW графа с нуля.</i>"
                    }
                else:
                    await conn.execute("DROP INDEX IF EXISTS faces_embedding_idx;")
                    await conn.execute("VACUUM FULL faces;")

                    free_gb_after = shutil.disk_usage('/').free / (1024**3)

                    await conn.execute(f"SET maintenance_work_mem = '{maintenance_mem_gb}GB';")
                    await conn.execute("SET max_parallel_maintenance_workers = 4;")
                    await conn.execute("""
                        CREATE INDEX faces_embedding_idx
                        ON faces USING hnsw (embedding vector_cosine_ops)
                        WITH (m = 16, ef_construction = 64);
                    """)

                    new_table_gb = (await conn.fetchval("SELECT pg_total_relation_size('faces');") or 0) / (1024**3)

                    result = {
                        "status": True,
                        "type": "full",
                        "message": f"Таблица дефрагментирована, HNSW индекс идеально сбалансирован.\n\n📦 БД до: {table_gb:.2f} ГБ\n📦 БД после: {new_table_gb:.2f} ГБ\n💾 Свободно на диске: <b>{free_gb_after:.1f} ГБ</b>."
                    }

            except Exception as db_e:
                logging.error(f"❌ [Manual Maintenance DB Error]: {db_e}", exc_info=True)
                result["message"] = str(db_e)
            finally:
                if 'conn' in locals() and not conn.is_closed():
                    await conn.close()
            return result
        except Exception as e:
            logging.error(f"❌ [Manual Maintenance] Ошибка: {e}", exc_info=True)
            result["message"] = str(e)
            return result

    async def get_active_partition_name(self) -> str:
        """Получение активной партиции"""
        async with self.pool.acquire() as conn:
            result = await conn.fetchval("""
                SELECT child.relname
                FROM pg_inherits
                JOIN pg_class parent ON pg_inherits.inhparent = parent.oid
                JOIN pg_class child  ON pg_inherits.inhrelid  = child.oid
                WHERE parent.relname = 'faces'
                ORDER BY child.relname DESC
                LIMIT 1;
            """)
            return result or "faces_p4"

    async def rotate_active_partition(self) -> dict:
        """Ротация активной партиции"""
        import logging
        import re

        PARTITION_SOFT_LIMIT = 4_500_000

        try:
            active_name = await self.get_active_partition_name()

            async with self.pool.acquire() as conn:
                count = await conn.fetchval(f"SELECT COUNT(*) FROM {active_name};")

            logging.info(f"🔄 [Ротация] Активная партиция {active_name}: {count:,} строк (лимит {PARTITION_SOFT_LIMIT:,})")

            if count < PARTITION_SOFT_LIMIT:
                return {
                    "rotated": False,
                    "message": f"Ротация не нужна ({count:,} < {PARTITION_SOFT_LIMIT:,})"
                }

            match = re.search(r'faces_p(\d+)$', active_name)
            if not match:
                return {"rotated": False, "message": f"Не удалось распарсить номер из {active_name}"}

            current_num = int(match.group(1))
            next_num = current_num + 1
            new_name = f"faces_p{next_num}"

            async with self.pool.acquire() as conn:
                max_id = await conn.fetchval(f"SELECT COALESCE(MAX(id), 0) FROM {active_name};")
                min_id = await conn.fetchval(f"SELECT COALESCE(MIN(id), 1) FROM {active_name};")

            if max_id == 0:
                return {"rotated": False, "message": "Активная партиция пуста"}

            new_start = max_id + 1

            logging.info(f"🧱 [Ротация] Начинаем заморозку {active_name} и создание {new_name} (с ID={new_start})...")

            async with self.pool.acquire() as conn:
                async with conn.transaction():
                    await conn.execute(f"ALTER TABLE faces DETACH PARTITION {active_name};")
                    await conn.execute(f"""
                        ALTER TABLE faces ATTACH PARTITION {active_name}
                        FOR VALUES FROM ({min_id}) TO ({new_start});
                    """)
                    await conn.execute(f"""
                        CREATE TABLE {new_name} PARTITION OF faces
                        FOR VALUES FROM ({new_start}) TO (MAXVALUE);
                    """)
            
            logging.info(f"🧱 [Ротация] Структура изменена. Строим индексы...")

            async with self.pool.acquire() as conn:
                await conn.execute("SET maintenance_work_mem = '14GB';")
                await conn.execute("SET max_parallel_maintenance_workers = 4;")
                await conn.execute(f"""
                    CREATE INDEX IF NOT EXISTS {new_name}_emb_idx
                    ON {new_name} USING hnsw (embedding vector_cosine_ops)
                    WITH (m = 16, ef_construction = 128);
                """)
                old_idx = f"{active_name}_emb_idx"
                await conn.execute(f"DROP INDEX IF EXISTS {old_idx};")
                await conn.execute(f"""
                    CREATE INDEX {old_idx}
                    ON {active_name} USING hnsw (embedding vector_cosine_ops)
                    WITH (m = 16, ef_construction = 128);
                """)

            logging.info(f"✅ [Ротация] Успешно! Новая активная партиция: {new_name}.")

            return {
                "rotated": True,
                "message": f"Партиция <b>{active_name}</b> заморожена (ef=128, {count:,} строк). Создана новая: <b>{new_name}</b>."
            }

        except Exception as e:
            logging.error(f"❌ [Rotation] Ошибка: {e}")
            return {"rotated": False, "message": str(e)}

    async def remove_tg_channel(self, link: str) -> bool:
        """Удаление канала из мониторинга"""
        async with self.pool.acquire() as conn:
            result = await conn.execute('DELETE FROM tg_channels WHERE channel_link = $1;', link)
            return result == "DELETE 1"

    async def save_tg_session(self, phone: str, session_string: str):
        async with self.pool.acquire() as conn:
            await conn.execute('''
                INSERT INTO tg_sessions (phone, session_string) VALUES ($1, $2)
                ON CONFLICT (phone) DO UPDATE SET session_string = EXCLUDED.session_string;
            ''', phone, session_string)

    async def get_tg_session(self) -> str:
        async with self.pool.acquire() as conn:
            return await conn.fetchval('SELECT session_string FROM tg_sessions LIMIT 1;')

    async def add_tg_channel(self, link: str, priority: int = 0):
        async with self.pool.acquire() as conn:
            await conn.execute('''
                INSERT INTO tg_channels (channel_link, last_msg_id, is_initial_done, priority) VALUES ($1, 0, FALSE, $2)
                ON CONFLICT DO NOTHING;
            ''', link, priority)

    async def get_new_tg_channels(self):
        async with self.pool.acquire() as conn:
            rows = await conn.fetch('SELECT channel_link FROM tg_channels WHERE last_msg_id = 0;')
            return [r['channel_link'] for r in rows]

    async def get_all_tg_channels(self):
        async with self.pool.acquire() as conn:
            rows = await conn.fetch('SELECT channel_link, last_msg_id, is_initial_done FROM tg_channels ORDER BY added_at DESC;')
            return rows

    async def get_initial_tg_channels(self):
        async with self.pool.acquire() as conn:
            rows = await conn.fetch('SELECT channel_link, last_msg_id FROM tg_channels WHERE is_initial_done = FALSE ORDER BY priority DESC, added_at ASC;')
            return rows

    async def get_daily_tg_channels(self):
        async with self.pool.acquire() as conn:
            rows = await conn.fetch('SELECT channel_link, last_msg_id FROM tg_channels WHERE is_initial_done = TRUE;')
            return rows

    async def update_tg_channel_offset(self, link: str, last_msg_id: int, is_initial_done: bool = False):
        async with self.pool.acquire() as conn:
            if is_initial_done:
                await conn.execute('UPDATE tg_channels SET last_msg_id = $1, is_initial_done = TRUE WHERE channel_link = $2;', last_msg_id, link)
            else:
                await conn.execute('UPDATE tg_channels SET last_msg_id = $1 WHERE channel_link = $2;', last_msg_id, link)

    async def is_photo_processed(self, photo_url: str) -> bool:
        async with self.pool.acquire() as conn:
            res = await conn.fetchval('SELECT 1 FROM faces WHERE photo_url = $1 LIMIT 1', photo_url)
            return bool(res)

    async def filter_unprocessed_photos(self, photo_urls: list) -> list:
        """Эффективная фильтрация непроцессированных фото"""
        if not photo_urls:
            return []
        async with self.pool.acquire() as conn:
            rows = await conn.fetch('SELECT photo_url FROM faces WHERE photo_url = ANY($1::text[])', photo_urls)
            processed_urls = {r['photo_url'] for r in rows}
            return [url for url in photo_urls if url not in processed_urls]

    async def should_parse_page(self, page_url: str) -> bool:
        """Всегда возвращает True для принудительного парсинга"""
        return True

    async def add_fbig_noproxy_urls(self, urls: list, priority: int = 0):
        if not urls:
            return
        from datetime import datetime, timedelta

        async with self.pool.acquire() as conn:
            if priority >= 200:
                min_ts = await conn.fetchval(
                    "SELECT MIN(updated_at) FROM fbig_noproxy_queue WHERE status = 'pending';"
                )
                now_utc = datetime.utcnow()
                anchor = min(min_ts, now_utc) if min_ts is not None else now_utc
                base_ts = anchor - timedelta(seconds=max(10, len(urls) + 5))

                records = [
                    (u, priority, base_ts + timedelta(milliseconds=idx))
                    for idx, u in enumerate(urls)
                ]
                await conn.executemany('''
                    INSERT INTO fbig_noproxy_queue (url, priority, status, updated_at)
                    VALUES ($1, $2, 'pending', $3)
                    ON CONFLICT (url) DO UPDATE SET
                        status = 'pending',
                        priority = EXCLUDED.priority,
                        updated_at = EXCLUDED.updated_at;
                ''', records)
            else:
                await conn.executemany('''
                    INSERT INTO fbig_noproxy_queue (url, priority, status, updated_at)
                    VALUES ($1, $2, 'pending', NOW())
                    ON CONFLICT (url) DO UPDATE SET
                        status = 'pending',
                        priority = EXCLUDED.priority,
                        updated_at = NOW();
                ''', [(u, priority) for u in urls])

    async def get_fbig_noproxy_batch(self, batch_size: int = 1, ig_only: bool = False):
        async with self.pool.acquire() as conn:
            condition = "AND url NOT ILIKE '%facebook.com%' AND url NOT ILIKE '%fb.com%'" if ig_only else ""
            rows = await conn.fetch(f'''
                UPDATE fbig_noproxy_queue SET status = 'processing', updated_at = NOW()
                WHERE url IN (
                    SELECT url FROM fbig_noproxy_queue 
                    WHERE status = 'pending' {condition}
                    ORDER BY priority DESC, updated_at ASC LIMIT $1 
                    FOR UPDATE SKIP LOCKED
                ) RETURNING url;
            ''', batch_size)
            return [r['url'] for r in rows]

    async def update_fbig_noproxy_status(self, url: str, status: str):
        async with self.pool.acquire() as conn:
            await conn.execute("UPDATE fbig_noproxy_queue SET status = $1, updated_at = NOW() WHERE url = $2;", status, url)

    async def balance_fbig_queues(self) -> int:
        """Балансировка очередей FB/IG"""
        async with self.pool.acquire() as conn:
            async with conn.transaction():
                noproxy_pending = await conn.fetchval("SELECT COUNT(*) FROM fbig_noproxy_queue WHERE status = 'pending';")
                if noproxy_pending == 0:
                    proxy_pending = await conn.fetchval("SELECT COUNT(*) FROM fbig_queue WHERE status = 'pending';")
                    if proxy_pending > 0:
                        move_count = max(1, proxy_pending // 2)
                        rows = await conn.fetch('''
                            SELECT url, priority FROM fbig_queue 
                            WHERE status = 'pending' 
                            LIMIT $1 FOR UPDATE SKIP LOCKED;
                        ''', move_count)
                        if rows:
                            await conn.executemany('''
                                INSERT INTO fbig_noproxy_queue (url, priority, status) 
                                VALUES ($1, $2, 'pending') 
                                ON CONFLICT (url) DO UPDATE SET status = 'pending';
                            ''', [(r['url'], r['priority']) for r in rows])
                            await conn.execute('''
                                DELETE FROM fbig_queue WHERE url = ANY($1::text[]);
                            ''', [r['url'] for r in rows])
                            return len(rows)
        return 0

    async def add_web_urls(self, urls: list, priority: int = 0, config: dict = None):
        if not urls:
            return
        import json
        cfg_str = json.dumps(config or {})
        async with self.pool.acquire() as conn:
            await conn.executemany('''
                INSERT INTO web_queue (url, priority, status, config) VALUES ($1, $2, 'pending', $3::jsonb)
                ON CONFLICT (url) DO UPDATE SET status = 'pending', priority = EXCLUDED.priority, config = EXCLUDED.config, updated_at = NOW();
            ''', [(u, priority, cfg_str) for u in urls])

    async def get_web_batch(self, batch_size: int = 1):
        import json
        async with self.pool.acquire() as conn:
            rows = await conn.fetch('''
                UPDATE web_queue SET status = 'processing', updated_at = NOW()
                WHERE url IN (
                    SELECT url FROM web_queue 
                    WHERE status = 'pending' AND updated_at <= NOW()
                    ORDER BY priority DESC, updated_at ASC LIMIT $1 
                    FOR UPDATE SKIP LOCKED
                ) RETURNING url, config;
            ''', batch_size)
            return [{"url": r['url'], "config": json.loads(r['config']) if isinstance(r['config'], str) else r['config']} for r in rows]

    async def update_web_status(self, url: str, status: str):
        async with self.pool.acquire() as conn:
            await conn.execute("UPDATE web_queue SET status = $1, updated_at = NOW() WHERE url = $2;", status, url)

    async def add_fbig_urls(self, urls: list, priority: int = 0):
        if not urls:
            return
        async with self.pool.acquire() as conn:
            await conn.executemany('''
                INSERT INTO fbig_queue (url, priority, status) VALUES ($1, $2, 'pending')
                ON CONFLICT (url) DO UPDATE SET status = 'pending', priority = EXCLUDED.priority, updated_at = NOW();
            ''', [(u, priority) for u in urls])

    async def get_fbig_batch(self, batch_size: int = 1):
        async with self.pool.acquire() as conn:
            rows = await conn.fetch('''
                UPDATE fbig_queue SET status = 'processing', updated_at = NOW()
                WHERE url IN (
                    SELECT url FROM fbig_queue 
                    WHERE status = 'pending' 
                    ORDER BY priority DESC, updated_at ASC LIMIT $1 
                    FOR UPDATE SKIP LOCKED
                ) RETURNING url;
            ''', batch_size)
            return [r['url'] for r in rows]

    async def update_fbig_status(self, url: str, status: str):
        async with self.pool.acquire() as conn:
            await conn.execute("UPDATE fbig_queue SET status = $1, updated_at = NOW() WHERE url = $2;", status, url)

    async def add_users_to_queue_batch(self, vk_ids: list, priority: int = 0, force_reset: bool = False):
        if not vk_ids:
            return
        async with self.pool.acquire() as conn:
            if force_reset:
                await conn.executemany('''
                    INSERT INTO vk_users (vk_id, priority) VALUES ($1, $2)
                    ON CONFLICT (vk_id) DO UPDATE SET priority = EXCLUDED.priority, photos_processed = FALSE, friends_processed = FALSE;
                ''', [(i, priority) for i in vk_ids])
            else:
                await conn.executemany('''
                    INSERT INTO vk_users (vk_id, priority) VALUES ($1, $2)
                    ON CONFLICT (vk_id) DO NOTHING;
                ''', [(i, priority) for i in vk_ids])

    async def add_user_to_queue(self, vk_id: int, priority: int = 0):
        async with self.pool.acquire() as conn:
            await conn.execute('''
                INSERT INTO vk_users (vk_id, priority) VALUES ($1, $2) 
                ON CONFLICT (vk_id) DO UPDATE SET priority = EXCLUDED.priority, photos_processed = FALSE, friends_processed = FALSE;
            ''', vk_id, priority)

    async def get_batch_for_photos(self, batch_size: int = 10):
        import logging
        async with self.pool.acquire() as conn:
            unprocessed_count = await conn.fetchval("SELECT COUNT(*) FROM vk_users WHERE photos_processed = FALSE;")
            if unprocessed_count == 0:
                return []

            rows = await conn.fetch('''
                UPDATE vk_users SET photos_processed = TRUE
                WHERE vk_id IN (
                    SELECT vk_id FROM vk_users 
                    WHERE photos_processed = FALSE 
                    ORDER BY priority DESC LIMIT $1 
                    FOR UPDATE SKIP LOCKED
                ) RETURNING vk_id;
            ''', batch_size)
            result = [r['vk_id'] for r in rows]
            logging.info(f"📥 [VK DB] Взято из очереди {len(result)} пользователей (Осталось в очереди: {unprocessed_count - len(result)})")
            return result

    async def get_batch_for_friends(self, batch_size: int = 25):
        async with self.pool.acquire() as conn:
            rows = await conn.fetch('''
                UPDATE vk_users SET friends_processed = TRUE
                WHERE vk_id IN (SELECT vk_id FROM vk_users WHERE friends_processed = FALSE ORDER BY priority DESC LIMIT $1 FOR UPDATE SKIP LOCKED) RETURNING vk_id;
            ''', batch_size)
            return [r['vk_id'] for r in rows]

    async def add_ok_users_to_queue_batch(self, ok_ids: list, priority: int = 0, force_reset: bool = False):
        if not ok_ids:
            return
        async with self.pool.acquire() as conn:
            if force_reset:
                await conn.executemany('''
                    INSERT INTO ok_users (ok_id, priority) VALUES ($1, $2)
                    ON CONFLICT (ok_id) DO UPDATE SET priority = EXCLUDED.priority, photos_processed = FALSE, friends_processed = FALSE;
                ''', [(i, priority) for i in ok_ids])
            else:
                await conn.executemany('''
                    INSERT INTO ok_users (ok_id, priority) VALUES ($1, $2)
                    ON CONFLICT (ok_id) DO NOTHING;
                ''', [(i, priority) for i in ok_ids])

    async def add_ok_user_to_queue(self, ok_id: int, priority: int = 0):
        async with self.pool.acquire() as conn:
            await conn.execute('''
                INSERT INTO ok_users (ok_id, priority) VALUES ($1, $2) 
                ON CONFLICT (ok_id) DO UPDATE SET priority = EXCLUDED.priority, photos_processed = FALSE, friends_processed = FALSE;
            ''', ok_id, priority)

    async def get_ok_batch_for_photos(self, batch_size: int = 10):
        import logging
        async with self.pool.acquire() as conn:
            unprocessed_count = await conn.fetchval("SELECT COUNT(*) FROM ok_users WHERE photos_processed = FALSE;")
            if unprocessed_count == 0:
                logging.debug("💤 [OK DB] В таблице ok_users нет пользователей с photos_processed = FALSE.")
                return []

            rows = await conn.fetch('''
                UPDATE ok_users SET photos_processed = TRUE
                WHERE ok_id IN (
                    SELECT ok_id FROM ok_users 
                    WHERE photos_processed = FALSE 
                    ORDER BY priority DESC LIMIT $1 
                    FOR UPDATE SKIP LOCKED
                ) RETURNING ok_id;
            ''', batch_size)
            result = [r['ok_id'] for r in rows]
            logging.info(f"📥 [OK DB] Взято из очереди {len(result)} пользователей (Осталось в очереди: {unprocessed_count - len(result)})")
            return result

    async def get_ok_batch_for_friends(self, batch_size: int = 25):
        async with self.pool.acquire() as conn:
            rows = await conn.fetch('''
                UPDATE ok_users SET friends_processed = TRUE
                WHERE ok_id IN (SELECT ok_id FROM ok_users WHERE friends_processed = FALSE ORDER BY priority DESC LIMIT $1 FOR UPDATE SKIP LOCKED) RETURNING ok_id;
            ''', batch_size)
            return [r['ok_id'] for r in rows]

    async def process_face(self, source_id, source: str, face_data: dict, photo_url: str, page_url: str, universal_info: str = ''):
        """Обработка одного лица с оптимизацией транзакций и advisory lock"""
        import os
        import hashlib

        vk_id = source_id if source == 'vk' else None
        ok_id = source_id if source == 'ok' else None
        threshold = FACE_MATCH_THRESHOLD

        lock_hex = hashlib.md5(photo_url.encode('utf-8')).hexdigest()[:15]
        lock_key = int(lock_hex, 16)
        file_to_delete = None

        async with self.pool.acquire() as conn:
            async with conn.transaction():
                await conn.execute('SELECT pg_advisory_xact_lock($1);', lock_key)

                query = '''
                    SELECT id, quality_score, crop_path, universal_info 
                    FROM faces 
                    WHERE photo_url = $1 AND embedding <=> $2 < $3 
                    ORDER BY embedding <=> $2 ASC 
                    LIMIT 1;
                '''
                row = await conn.fetchrow(query, photo_url, face_data['embedding'], threshold)

                if row:
                    old_info = row['universal_info'] or ""
                    merged_info = old_info

                    if universal_info and universal_info not in old_info:
                        if old_info:
                            merged_info = f"{old_info} ---> [ОБНОВЛЕНО]: {universal_info}"
                        else:
                            merged_info = universal_info
                        await conn.execute('UPDATE faces SET universal_info = $1 WHERE id = $2;', merged_info, row['id'])

                    if face_data['quality'] > row['quality_score']:
                        old_crop = row['crop_path']
                        await conn.execute('''
                            UPDATE faces SET embedding = $1, quality_score = $2, crop_path = $3,
                            parsed_at = NOW() WHERE id = $4;
                        ''', face_data['embedding'], face_data['quality'], face_data['crop_path'], row['id'])

                        if old_crop != face_data['crop_path']:
                            file_to_delete = old_crop
                    else:
                        if face_data['crop_path'] != row['crop_path']:
                            file_to_delete = face_data['crop_path']
                else:
                    await conn.execute('''
                        INSERT INTO faces (vk_id, ok_id, source, embedding, photo_url, page_url, crop_path, quality_score, universal_info, parsed_at)
                        VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, NOW());
                    ''', vk_id, ok_id, source, face_data['embedding'], photo_url, page_url, face_data['crop_path'], face_data['quality'], universal_info)

            if file_to_delete:
                usage = await conn.fetchval('SELECT COUNT(*) FROM faces WHERE crop_path = $1;', file_to_delete)
                if usage == 0 and os.path.exists(file_to_delete):
                    try:
                        os.remove(file_to_delete)
                    except OSError:
                        pass

    async def run_daily_cleanup(self, days: int = 1) -> int:
        """Ежедневная очистка дубликатов с пакетной верификацией кропов"""
        import numpy as np
        import os
        import logging
        from datetime import datetime, timedelta

        deleted_count = 0
        threshold_date = datetime.now() - timedelta(days=days)

        async with self.pool.acquire() as conn:
            photo_urls = await conn.fetch('''
                SELECT DISTINCT photo_url 
                FROM faces 
                WHERE CAST(parsed_at AS timestamp) >= $1::timestamp;
            ''', threshold_date)

            for photo_row in photo_urls:
                photo_url = photo_row['photo_url']

                faces_on_photo = await conn.fetch(
                    'SELECT id, embedding, quality_score, crop_path FROM faces WHERE photo_url = $1',
                    photo_url
                )

                to_delete = set()
                paths_to_delete = set()

                for f in faces_on_photo:
                    if f['id'] in to_delete:
                        continue

                    f_emb = np.asarray(f['embedding'], dtype=np.float32)

                    async with conn.transaction():
                        await conn.execute('SET LOCAL hnsw.ef_search = 100;')
                        duplicates = await conn.fetch('''
                            SELECT id, quality_score, crop_path, embedding 
                            FROM faces 
                            WHERE photo_url = $1 AND id != $2
                            ORDER BY embedding <=> $3 ASC 
                            LIMIT 50;
                        ''', photo_url, f['id'], f['embedding'])

                    for dup in duplicates:
                        dup_emb = np.asarray(dup['embedding'], dtype=np.float32)
                        dist = 1.0 - float(np.dot(f_emb, dup_emb))
                        if dist < 0.05:
                            if f['quality_score'] >= dup['quality_score']:
                                to_delete.add(dup['id'])
                                paths_to_delete.add(dup['crop_path'])
                            else:
                                to_delete.add(f['id'])
                                paths_to_delete.add(f['crop_path'])
                                break

                if to_delete:
                    async with conn.transaction():
                        await conn.execute('DELETE FROM faces WHERE id = ANY($1::bigint[]);', list(to_delete))

                    # Пакетная проверка оставшихся ссылок на файлы
                    if paths_to_delete:
                        still_used_rows = await conn.fetch(
                            'SELECT DISTINCT crop_path FROM faces WHERE crop_path = ANY($1::text[]);',
                            list(paths_to_delete)
                        )
                        still_used = {r['crop_path'] for r in still_used_rows}

                        for path in paths_to_delete:
                            if path not in still_used and os.path.exists(path):
                                try:
                                    os.remove(path)
                                except OSError:
                                    pass

                    deleted_count += len(to_delete)

            try:
                await conn.execute('VACUUM faces;')
            except Exception as e:
                logging.error(f"VACUUM error: {e}")

        return deleted_count

    async def search_similar_faces(self, embedding: list, limit: int = 200):
        """Поиск похожих лиц с оптимизацией"""
        async with self.pool.acquire() as conn:
            await conn.execute("SET hnsw.ef_search = 500;")
            await conn.execute("SET enable_seqscan = off;")

            rows = await conn.fetch('''
                SELECT
                    id,
                    COALESCE(vk_id, ok_id) AS vk_id,
                    source,
                    photo_url,
                    page_url,
                    crop_path,
                    universal_info,
                    parsed_at,
                    1 - (embedding <=> $1) AS similarity
                FROM faces
                WHERE embedding <=> $1 < 0.59
                ORDER BY embedding <=> $1 ASC
                LIMIT $2;
            ''', embedding, limit)

            await conn.execute("SET enable_seqscan = on;")
            return rows

    # --- НОВЫЙ МЕТОД ДЛЯ ПАКЕТНОЙ ОБРАБОТКИ ЛИЦ ---
    async def process_faces_batch(self, faces_data: list, source: str, page_url: str, photo_url: str, universal_info: str = '', source_id: int = None):
        """Высокоскоростное пакетное сохранение всех лиц с одного фото в одной транзакции"""
        if not faces_data:
            return

        import os
        import hashlib

        vk_id = source_id if source == 'vk' else None
        ok_id = source_id if source == 'ok' else None
        threshold = FACE_MATCH_THRESHOLD

        lock_hex = hashlib.md5(photo_url.encode('utf-8')).hexdigest()[:15]
        lock_key = int(lock_hex, 16)
        files_to_delete = []

        async with self.pool.acquire() as conn:
            async with conn.transaction():
                await conn.execute('SELECT pg_advisory_xact_lock($1);', lock_key)

                for face_data in faces_data:
                    query = '''
                        SELECT id, quality_score, crop_path, universal_info 
                        FROM faces 
                        WHERE photo_url = $1 AND embedding <=> $2 < $3 
                        ORDER BY embedding <=> $2 ASC 
                        LIMIT 1;
                    '''
                    row = await conn.fetchrow(query, photo_url, face_data['embedding'], threshold)

                    if row:
                        old_info = row['universal_info'] or ""
                        merged_info = old_info

                        if universal_info and universal_info not in old_info:
                            merged_info = f"{old_info} ---> [ОБНОВЛЕНО]: {universal_info}" if old_info else universal_info
                            await conn.execute('UPDATE faces SET universal_info = $1 WHERE id = $2;', merged_info, row['id'])

                        if face_data['quality'] > row['quality_score']:
                            old_crop = row['crop_path']
                            await conn.execute('''
                                UPDATE faces SET embedding = $1, quality_score = $2, crop_path = $3,
                                parsed_at = NOW() WHERE id = $4;
                            ''', face_data['embedding'], face_data['quality'], face_data['crop_path'], row['id'])

                            if old_crop != face_data['crop_path']:
                                files_to_delete.append(old_crop)
                        else:
                            if face_data['crop_path'] != row['crop_path']:
                                files_to_delete.append(face_data['crop_path'])
                    else:
                        await conn.execute('''
                            INSERT INTO faces (vk_id, ok_id, source, embedding, photo_url, page_url, crop_path, quality_score, universal_info, parsed_at)
                            VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, NOW());
                        ''', vk_id, ok_id, source, face_data['embedding'], photo_url, page_url, face_data['crop_path'], face_data['quality'], universal_info)

            for file_path in set(files_to_delete):
                usage = await conn.fetchval('SELECT COUNT(*) FROM faces WHERE crop_path = $1;', file_path)
                if usage == 0 and os.path.exists(file_path):
                    try:
                        os.remove(file_path)
                    except OSError:
                        pass


class FaceEnginePool:
    def __init__(self, pool_size: int = 4):
        self.pool_size = pool_size
        self._queue = None
        self._initialized = False
        self._init_lock = asyncio.Lock()

    async def _lazy_init(self):
        async with self._init_lock:
            if self._initialized:
                return
            loop = asyncio.get_running_loop()
            self._queue = asyncio.Queue()
            import logging
            logging.info(f"⏳ [EnginePool] Инициализация пула из {self.pool_size} движков под i9-9900K...")
            for i in range(self.pool_size):
                engine = await loop.run_in_executor(None, FaceEngine)
                await self._queue.put(engine)
                logging.info(f"✅ [EnginePool] Движок #{i+1}/{self.pool_size} загружен в память.")
            self._initialized = True

    async def extract_faces(self, img_bytes: bytes, save_dir: str, prefix: str, timeout: float = 30.0) -> list:
        if not self._initialized:
            await self._lazy_init()

        engine = await self._queue.get()
        import logging
        loop = asyncio.get_running_loop()
        try:
            return await asyncio.wait_for(
                loop.run_in_executor(None, engine.get_faces_from_bytes, img_bytes, save_dir, prefix),
                timeout=timeout
            )
        except asyncio.TimeoutError:
            logging.warning(f"⚠️ [EnginePool Timeout] Обработка фото {prefix} превысила {timeout} сек. Пропуск.")
            return []
        except Exception as e:
            logging.error(f"❌ [EnginePool Error] Сбой обработки {prefix}: {e}", exc_info=True)
            return []
        finally:
            self._queue.put_nowait(engine)

    async def extract_search_face(self, image_path: str, save_dir: str, prefix: str, timeout: float = 30.0) -> dict:
        if not self._initialized:
            await self._lazy_init()

        engine = await self._queue.get()
        import logging
        loop = asyncio.get_running_loop()
        try:
            return await asyncio.wait_for(
                loop.run_in_executor(None, engine.extract_search_face, image_path, save_dir, prefix),
                timeout=timeout
            )
        except asyncio.TimeoutError:
            logging.warning(f"⚠️ [EnginePool Timeout] Поиск эталона {prefix} превысил {timeout} сек. Пропуск.")
            return None
        except Exception as e:
            logging.error(f"❌ [EnginePool Error] Сбой поиска эталона {prefix}: {e}", exc_info=True)
            return None
        finally:
            self._queue.put_nowait(engine)

    async def compare_two_faces(self, image_path_1: str, image_path_2: str, save_dir: str, prefix: str, timeout: float = 30.0) -> dict:
        """Сравнение двух лиц 1-на-1 с возвратом кропов, косинусного сходства и вердикта"""
        import numpy as np
        face1 = await self.extract_search_face(image_path_1, save_dir, f"{prefix}_1", timeout=timeout)
        face2 = await self.extract_search_face(image_path_2, save_dir, f"{prefix}_2", timeout=timeout)

        if not face1 or not face2:
            return {
                "status": "error",
                "face1": face1,
                "face2": face2,
                "error": "Обличчя не знайдено на Фото 1" if not face1 else "Обличчя не знайдено на Фото 2"
            }

        emb1 = np.asarray(face1["embedding"], dtype=np.float32)
        emb2 = np.asarray(face2["embedding"], dtype=np.float32)
        raw_cosine = float(np.dot(emb1, emb2))
        cosine_distance = 1.0 - raw_cosine

        # Для AdaFace (512d) порог совпадения одного человека начинается от ~0.40-0.45 косинусного сходства
        # Переводим raw_cosine в понятную шкалу вероятности + отдаем чистый косинус
        raw_pct = round(max(0.0, min(100.0, raw_cosine * 100.0)), 2)

        if raw_cosine >= 0.55:
            verdict = "Висока ймовірність: це ОДНА І ТА САМА людина"
            level = "high"
        elif raw_cosine >= 0.40:
            verdict = "Ймовірний збіг: обличчя дуже схожі (можливо, одна людина в різних ракурсах/віці)"
            level = "medium"
        elif raw_cosine >= 0.28:
            verdict = "Слабка схожість: є спільні риси, але швидше за все це різні люди"
            level = "low"
        else:
            verdict = "Різні люди: збігів не виявлено"
            level = "none"

        return {
            "status": "success",
            "face1": face1,
            "face2": face2,
            "raw_cosine": round(raw_cosine, 4),
            "cosine_distance": round(cosine_distance, 4),
            "similarity_percent": raw_pct,
            "verdict": verdict,
            "level": level
        }


_GLOBAL_ENGINE_POOL = None

def get_engine_pool() -> FaceEnginePool:
    global _GLOBAL_ENGINE_POOL
    if _GLOBAL_ENGINE_POOL is None:
        _GLOBAL_ENGINE_POOL = FaceEnginePool(pool_size=4)
    return _GLOBAL_ENGINE_POOL
