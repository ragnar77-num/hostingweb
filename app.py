import os
import re
import sys
import json
import time
import shutil
import sqlite3
import zipfile
import threading
import subprocess
from http.server import ThreadingHTTPServer, BaseHTTPRequestHandler
from urllib.parse import urlparse

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
BOTS_DIR = os.path.join(BASE_DIR, "hosted_bots")
DATA_DIR = os.path.join(BASE_DIR, "persistent_data")
REGISTRY_FILE = os.path.join(BASE_DIR, "ragnarinhosting_registry.json")

os.makedirs(BOTS_DIR, exist_ok=True)
os.makedirs(DATA_DIR, exist_ok=True)

# Aktif bot süreçleri ve logları tutan bellek içi yapı
RUNNING_PROCESSES = {}  # bot_id -> subprocess.Popen
BOT_LOGS = {}           # bot_id -> list of strings
LOCK = threading.Lock()


def load_registry():
    if not os.path.exists(REGISTRY_FILE):
        return {}
    try:
        with open(REGISTRY_FILE, "r", encoding="utf-8") as f:
            return json.load(f)
    except Exception:
        return {}


def save_registry(data):
    with open(REGISTRY_FILE, "w", encoding="utf-8") as f:
        json.dump(data, f, ensure_ascii=False, indent=2)


def append_log(bot_id, line):
    with LOCK:
        if bot_id not in BOT_LOGS:
            BOT_LOGS[bot_id] = []
        timestamp = time.strftime("%H:%M:%S")
        BOT_LOGS[bot_id].append(f"[{timestamp}] {line.rstrip()}")
        if len(BOT_LOGS[bot_id]) > 250:
            BOT_LOGS[bot_id] = BOT_LOGS[bot_id][-250:]


def ensure_bot_persistence(bot_name, work_dir):
    """
    Yüklenen botun adıyla ({dosyaismi}.db ve {dosyaismi}.json) kalıcı veri dosyaları oluşturur.
    Kod güncellense bile persistent_data klasöründeki veriler silinmez, bot klasörüne bağlanır.
    """
    db_filename = f"{bot_name}.db"
    json_filename = f"{bot_name}.json"

    persistent_db = os.path.join(DATA_DIR, db_filename)
    persistent_json = os.path.join(DATA_DIR, json_filename)

    if not os.path.exists(persistent_db):
        conn = sqlite3.connect(persistent_db)
        conn.execute(
            "CREATE TABLE IF NOT EXISTS bot_storage (key TEXT PRIMARY KEY, value TEXT)"
        )
        conn.commit()
        conn.close()

    if not os.path.exists(persistent_json):
        with open(persistent_json, "w", encoding="utf-8") as f:
            json.dump(
                {
                    "bot_name": bot_name,
                    "created_at": time.strftime("%Y-%m-%d %H:%M:%S"),
                    "balances": {},
                    "users": {}
                },
                f,
                ensure_ascii=False,
                indent=2,
            )

    # Botun çalıştığı klasörde bu dosyalara doğrudan erişebilmesi için symlink/kopya senkronu
    target_db = os.path.join(work_dir, db_filename)
    target_json = os.path.join(work_dir, json_filename)

    for src, dst in [(persistent_db, target_db), (persistent_json, target_json)]:
        if os.path.lexists(dst):
            if not os.path.islink(dst):
                os.remove(dst)
        if not os.path.exists(dst):
            try:
                os.symlink(src, dst)
            except OSError:
                shutil.copy2(src, dst)

    return db_filename, json_filename


def stream_reader(bot_id, pipe):
    try:
        for line in iter(pipe.readline, ""):
            if not line:
                break
            append_log(bot_id, line)
    except Exception as e:
        append_log(bot_id, f"[LOG OKUMA HATASI] {e}")
    finally:
        pipe.close()


def start_bot_process(bot_id):
    registry = load_registry()
    if bot_id not in registry:
        return False, "Bot bulunamadı."

    with LOCK:
        proc = RUNNING_PROCESSES.get(bot_id)
        if proc and proc.poll() is None:
            return False, "Bot zaten çalışıyor."

    info = registry[bot_id]
    work_dir = info["work_dir"]
    entry_file = info["entry_file"]
    entry_path = os.path.join(work_dir, entry_file)

    if not os.path.exists(entry_path):
        return False, f"Çalıştırılacak dosya eksik: {entry_file}"

    db_name, json_name = ensure_bot_persistence(bot_id, work_dir)
    append_log(bot_id, f"--- {info['original_name']} başlatılıyor ({db_name} & {json_name} bağlandı) ---")

    env = os.environ.copy()
    env["PYTHONUNBUFFERED"] = "1"
    env["BOT_DB_FILE"] = db_name
    env["BOT_JSON_FILE"] = json_name

    try:
        proc = subprocess.Popen(
            [sys.executable, "-u", entry_file],
            cwd=work_dir,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
            bufsize=1,
            env=env,
        )
        with LOCK:
            RUNNING_PROCESSES[bot_id] = proc

        t = threading.Thread(target=stream_reader, args=(bot_id, proc.stdout), daemon=True)
        t.start()
        return True, "Bot başarıyla başlatıldı."
    except Exception as e:
        append_log(bot_id, f"[BAŞLATMA HATASI] {e}")
        return False, str(e)


def stop_bot_process(bot_id):
    with LOCK:
        proc = RUNNING_PROCESSES.get(bot_id)
        if not proc or proc.poll() is not None:
            RUNNING_PROCESSES.pop(bot_id, None)
            return True, "Bot zaten durdurulmuş."

    append_log(bot_id, "--- Bot durduruluyor... ---")
    try:
        proc.terminate()
        try:
            proc.wait(timeout=5)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait()
    except Exception as e:
        append_log(bot_id, f"[DURDURMA HATASI] {e}")
    finally:
        with LOCK:
            RUNNING_PROCESSES.pop(bot_id, None)
        append_log(bot_id, "--- Bot durduruldu ---")
    return True, "Bot durduruldu."


def parse_multipart(headers, body):
    content_type = headers.get("Content-Type", "")
    match = re.search(r"boundary=(.+)", content_type)
    if not match:
        return None, None
    boundary = match.group(1).strip().strip('"').encode("utf-8")
    parts = body.split(b"--" + boundary)
    for part in parts:
        if b"Content-Disposition" in part and b'filename="' in part:
            header_end = part.find(b"\r\n\r\n")
            if header_end == -1:
                continue
            header_blob = part[:header_end].decode("utf-8", errors="replace")
            file_data = part[header_end + 4:]
            if file_data.endswith(b"\r\n"):
                file_data = file_data[:-2]
            fn_match = re.search(r'filename="([^"]+)"', header_blob)
            if fn_match:
                return os.path.basename(fn_match.group(1)), file_data
    return None, None


class RagnarHostingHandler(BaseHTTPRequestHandler):
    def log_message(self, format, *args):
        # Konsol kirliliğini önle
        pass

    def send_json(self, payload, status=200):
        raw = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(raw)))
        self.end_headers()
        self.wfile.write(raw)

    def serve_index(self):
        index_path = os.path.join(BASE_DIR, "index.html")
        if not os.path.exists(index_path):
            self.send_response(404)
            self.end_headers()
            self.wfile.write(b"index.html bulunamadi.")
            return
        with open(index_path, "rb") as f:
            content = f.read()
        self.send_response(200)
        self.send_header("Content-Type", "text/html; charset=utf-8")
        self.send_header("Content-Length", str(len(content)))
        self.end_headers()
        self.wfile.write(content)

    def do_GET(self):
        parsed = urlparse(self.path)
        path = parsed.path

        # Kök dizine girince otomatik /dashboard yönlendirmesi
        if path == "/":
            self.send_response(302)
            self.send_header("Location", "/dashboard")
            self.end_headers()
            return

        # Frontend SPA rotaları
        if path in ("/dashboard", "/Addbot", "/bots", "/installpip"):
            self.serve_index()
            return

        # API: Bot listesi ve durumları
        if path == "/api/bots":
            registry = load_registry()
            bots_list = []
            for bot_id, info in registry.items():
                proc = RUNNING_PROCESSES.get(bot_id)
                is_running = proc is not None and proc.poll() is None
                if not is_running and bot_id in RUNNING_PROCESSES:
                    RUNNING_PROCESSES.pop(bot_id, None)
                bots_list.append({
                    "id": bot_id,
                    "original_name": info["original_name"],
                    "entry_file": info["entry_file"],
                    "db_file": f"{bot_id}.db",
                    "json_file": f"{bot_id}.json",
                    "uploaded_at": info.get("uploaded_at", ""),
                    "running": is_running,
                    "logs": BOT_LOGS.get(bot_id, ["Henüz log kaydı yok. Botu başlatın."]),
                })
            self.send_json({"ok": True, "bots": bots_list})
            return

        self.send_response(404)
        self.end_headers()

    def do_POST(self):
        parsed = urlparse(self.path)
        path = parsed.path
        content_length = int(self.headers.get("Content-Length", 0))
        body = self.rfile.read(content_length) if content_length > 0 else b""

        # API: Bot Yükle (.py veya .zip)
        if path == "/api/upload":
            filename, file_bytes = parse_multipart(self.headers, body)
            if not filename or not file_bytes:
                self.send_json({"ok": False, "error": "Dosya alınamadı."}, 400)
                return

            lower_name = filename.lower()
            if not (lower_name.endswith(".py") or lower_name.endswith(".zip")):
                self.send_json({"ok": False, "error": "Sadece .py veya .zip dosyası yükleyebilirsiniz."}, 400)
                return

            raw_stem = os.path.splitext(filename)[0]
            bot_id = re.sub(r"[^a-zA-Z0-9_-]", "_", raw_stem)
            work_dir = os.path.join(BOTS_DIR, bot_id)

            # Eğer aynı isimde bot varsa önce durdur, kod klasörünü güncelle ama persistent_data'ya dokunma
            stop_bot_process(bot_id)
            if os.path.exists(work_dir):
                shutil.rmtree(work_dir)
            os.makedirs(work_dir, exist_ok=True)

            entry_file = None
            if lower_name.endswith(".py"):
                entry_file = filename
                with open(os.path.join(work_dir, entry_file), "wb") as f:
                    f.write(file_bytes)
            else:
                zip_path = os.path.join(work_dir, filename)
                with open(zip_path, "wb") as f:
                    f.write(file_bytes)
                with zipfile.ZipFile(zip_path, "r") as zf:
                    zf.extractall(work_dir)
                os.remove(zip_path)

                # Zip içindeki ana .py dosyasını bul
                py_files = []
                for root, _, files in os.walk(work_dir):
                    for fn in files:
                        if fn.endswith(".py"):
                            rel = os.path.relpath(os.path.join(root, fn), work_dir)
                            py_files.append(rel)

                if not py_files:
                    shutil.rmtree(work_dir)
                    self.send_json({"ok": False, "error": "ZIP arşivinde çalıştırılabilir .py dosyası bulunamadı."}, 400)
                    return

                preferred = ["main.py", "bot.py", "app.py", f"{bot_id}.py"]
                for p in preferred:
                    if p in py_files:
                        entry_file = p
                        break
                if not entry_file:
                    entry_file = sorted(py_files, key=lambda x: x.count(os.sep))[0]

            # Otomatik {dosyaismi}.db ve {dosyaismi}.json yarat ve bağla
            db_name, json_name = ensure_bot_persistence(bot_id, work_dir)

            # Eğer kod içinde sqlite3.connect veya open json yoksa başlangıçta bilgilendirici bağlantı ekle
            entry_full_path = os.path.join(work_dir, entry_file)
            try:
                with open(entry_full_path, "r", encoding="utf-8", errors="ignore") as f:
                    code_text = f.read()
                marker = "# --- RAGNAR HOSTING AUTO PERSISTENCE ---"
                if marker not in code_text:
                    inject_header = (
                        f"{marker}\n"
                        f"import os as _r_os, sqlite3 as _r_sql, json as _r_json\n"
                        f"RAGNAR_DB_PATH = _r_os.path.join(_r_os.path.dirname(__file__), '{db_name}')\n"
                        f"RAGNAR_JSON_PATH = _r_os.path.join(_r_os.path.dirname(__file__), '{json_name}')\n"
                        f"# ---------------------------------------\n\n"
                    )
                    with open(entry_full_path, "w", encoding="utf-8") as f:
                        f.write(inject_header + code_text)
            except Exception:
                pass

            registry = load_registry()
            registry[bot_id] = {
                "original_name": filename,
                "entry_file": entry_file,
                "work_dir": work_dir,
                "db_file": db_name,
                "json_file": json_name,
                "uploaded_at": time.strftime("%d.%m.%Y %H:%M"),
            }
            save_registry(registry)

            append_log(bot_id, f"Sisteme eklendi: {filename} | Otomatik oluşturuldu: {db_name}, {json_name}")
            ok, msg = start_bot_process(bot_id)
            self.send_json({
                "ok": True,
                "bot_id": bot_id,
                "db_file": db_name,
                "json_file": json_name,
                "message": f"{filename} eklendi, {db_name} & {json_name} oluşturuldu ve başlatıldı."
            })
            return

        # API: Bot Kontrol (Başlat / Durdur / Yeniden Başlat / Sil)
        if path == "/api/bot/action":
            try:
                data = json.loads(body.decode("utf-8"))
                bot_id = data.get("bot_id")
                action = data.get("action")
            except Exception:
                self.send_json({"ok": False, "error": "Geçersiz istek."}, 400)
                return

            if action == "start":
                ok, msg = start_bot_process(bot_id)
                self.send_json({"ok": ok, "message": msg})
                return

            if action == "stop":
                ok, msg = stop_bot_process(bot_id)
                self.send_json({"ok": ok, "message": msg})
                return

            if action == "restart":
                stop_bot_process(bot_id)
                time.sleep(0.4)
                ok, msg = start_bot_process(bot_id)
                self.send_json({"ok": ok, "message": "Bot yeniden başlatıldı." if ok else msg})
                return

            if action == "delete":
                stop_bot_process(bot_id)
                registry = load_registry()
                info = registry.pop(bot_id, None)
                save_registry(registry)
                BOT_LOGS.pop(bot_id, None)
                if info and os.path.exists(info["work_dir"]):
                    shutil.rmtree(info["work_dir"], ignore_errors=True)
                self.send_json({"ok": True, "message": "Bot sistemden silindi."})
                return

        # API: Modül Yükle (sadece paket adı yazılır: örn. requests)
        if path == "/api/installpip":
            try:
                data = json.loads(body.decode("utf-8"))
                pkg = data.get("package", "").strip()
            except Exception:
                self.send_json({"ok": False, "error": "Geçersiz veri."}, 400)
                return

            # Kullanıcı yanlışlıkla "pip install requests" yazarsa bile temizle
            pkg = re.sub(r"^(python\s+-m\s+)?pip\s+install\s+", "", pkg, flags=re.IGNORECASE).strip()
            if not pkg or not re.match(r"^[a-zA-Z0-9._\-\[\]<>=!,]+$", pkg):
                self.send_json({"ok": False, "error": "Geçerli bir modül adı girin (örnek: requests)."}, 400)
                return

            try:
                res = subprocess.run(
                    [sys.executable, "-m", "pip", "install", pkg],
                    capture_output=True,
                    text=True,
                    timeout=180,
                )
                output = (res.stdout + "\n" + res.stderr).strip()
                self.send_json({
                    "ok": res.returncode == 0,
                    "output": output[-3000:] if output else "Kurulum tamamlandı."
                })
            except Exception as e:
                self.send_json({"ok": False, "error": str(e)}, 500)
            return

        self.send_response(404)
        self.end_headers()


if __name__ == "__main__":
    port = int(os.environ.get("PORT", 10000))
    server = ThreadingHTTPServer(("0.0.0.0", port), RagnarHostingHandler)
    print(f"Ragnar Hosting aktif: http://0.0.0.0:{port}/dashboard")
    server.serve_forever()
