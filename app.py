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
import urllib.request
from flask import Flask, request, jsonify, send_from_directory, redirect

app = Flask(__name__)

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
STORAGE_ROOT = "/data" if os.path.isdir("/data") and os.access("/data", os.W_OK) else BASE_DIR

BOTS_DIR = os.path.join(STORAGE_ROOT, "hosted_bots")
DATA_DIR = os.path.join(STORAGE_ROOT, "persistent_data")
REGISTRY_FILE = os.path.join(DATA_DIR, "bots_registry.json")
GLOBAL_DB = os.path.join(DATA_DIR, "ragnarinhosting.db")
GLOBAL_JSON = os.path.join(DATA_DIR, "ragnarinhosting.json")

os.makedirs(BOTS_DIR, exist_ok=True)
os.makedirs(DATA_DIR, exist_ok=True)

RUNNING_PROCESSES = {}  # bot_id -> subprocess.Popen
BOT_LOGS = {}           # bot_id -> list[str]
LOCK = threading.Lock()


def init_global_storage():
    if not os.path.exists(GLOBAL_DB):
        conn = sqlite3.connect(GLOBAL_DB)
        conn.execute("CREATE TABLE IF NOT EXISTS system_kv (k TEXT PRIMARY KEY, v TEXT)")
        conn.commit()
        conn.close()

    if not os.path.exists(GLOBAL_JSON):
        with open(GLOBAL_JSON, "w", encoding="utf-8") as f:
            json.dump(
                {"platform": "ragnarhosting.onrender.com", "created_at": time.strftime("%Y-%m-%d %H:%M:%S")},
                f,
                ensure_ascii=False,
                indent=2,
            )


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
        ts = time.strftime("%H:%M:%S")
        BOT_LOGS[bot_id].append(f"[{ts}] {line.rstrip()}")
        if len(BOT_LOGS[bot_id]) > 250:
            BOT_LOGS[bot_id] = BOT_LOGS[bot_id][-250:]


def ensure_bot_files(bot_id, work_dir):
    db_file = f"{bot_id}.db"
    json_file = f"{bot_id}.json"

    p_db = os.path.join(DATA_DIR, db_file)
    p_json = os.path.join(DATA_DIR, json_file)

    if not os.path.exists(p_db):
        conn = sqlite3.connect(p_db)
        conn.execute(
            "CREATE TABLE IF NOT EXISTS bot_data (id INTEGER PRIMARY KEY AUTOINCREMENT, key TEXT UNIQUE, value TEXT)"
        )
        conn.commit()
        conn.close()

    if not os.path.exists(p_json):
        with open(p_json, "w", encoding="utf-8") as f:
            json.dump(
                {
                    "bot": bot_id,
                    "created_at": time.strftime("%Y-%m-%d %H:%M:%S"),
                    "balances": {},
                    "data": {},
                },
                f,
                ensure_ascii=False,
                indent=2,
            )

    for src, dst in [(p_db, os.path.join(work_dir, db_file)), (p_json, os.path.join(work_dir, json_file))]:
        if os.path.lexists(dst):
            if not os.path.islink(dst):
                os.remove(dst)
        if not os.path.exists(dst):
            try:
                os.symlink(src, dst)
            except OSError:
                shutil.copy2(src, dst)

    return db_file, json_file


def read_pipe(bot_id, pipe):
    try:
        for line in iter(pipe.readline, ""):
            if not line:
                break
            append_log(bot_id, line)
    except Exception as e:
        append_log(bot_id, f"[LOG HATASI] {e}")
    finally:
        pipe.close()


def start_bot(bot_id, manual=False):
    reg = load_registry()
    if bot_id not in reg:
        return False, "Bot bulunamadı."

    with LOCK:
        proc = RUNNING_PROCESSES.get(bot_id)
        if proc and proc.poll() is None:
            return True, f"{reg[bot_id]['original_name']} zaten çalışıyor."

    if manual:
        reg[bot_id]["stopped_by_user"] = False
        save_registry(reg)

    info = reg[bot_id]
    work_dir = info["work_dir"]
    entry_file = info["entry_file"]
    entry_path = os.path.join(work_dir, entry_file)

    if not os.path.exists(entry_path):
        return False, f"Dosya bulunamadı: {entry_file}"

    db_file, json_file = ensure_bot_files(bot_id, work_dir)
    env = os.environ.copy()
    env["PYTHONUNBUFFERED"] = "1"
    env["BOT_DB"] = db_file
    env["BOT_JSON"] = json_file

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
        threading.Thread(target=read_pipe, args=(bot_id, proc.stdout), daemon=True).start()
        append_log(bot_id, f"Başlatıldı -> {entry_file} ({db_file}, {json_file})")
        return True, f"{info['original_name']} başlatıldı."
    except Exception as e:
        append_log(bot_id, f"[BAŞLATMA HATASI] {e}")
        return False, str(e)


def stop_bot(bot_id, manual=False):
    if manual:
        reg = load_registry()
        if bot_id in reg:
            reg[bot_id]["stopped_by_user"] = True
            save_registry(reg)

    with LOCK:
        proc = RUNNING_PROCESSES.get(bot_id)
        if not proc or proc.poll() is not None:
            RUNNING_PROCESSES.pop(bot_id, None)
            return True, "Bot zaten durdurulmuş."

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
        append_log(bot_id, "Bot durduruldu.")
    return True, "Bot durduruldu."


def find_bot_by_target(target_name):
    """
    botname.py, botname.zip veya botname şeklindeki ismi registry ve klasörlerde arar.
    """
    clean = os.path.basename(target_name.strip())
    stem = os.path.splitext(clean)[0]
    safe_id = re.sub(r"[^a-zA-Z0-9_-]", "_", stem)

    reg = load_registry()
    if safe_id in reg:
        return safe_id, reg[safe_id]

    for bid, info in reg.items():
        if info.get("original_name", "").lower() == clean.lower() or info.get("entry_file", "").lower() == clean.lower():
            return bid, info

    # Registry'de yoksa bile hosted_bots altında dosya varsa otomatik kaydet
    candidate_dir = os.path.join(BOTS_DIR, safe_id)
    if os.path.isdir(candidate_dir):
        entry = clean if os.path.exists(os.path.join(candidate_dir, clean)) else None
        if not entry:
            for fn in os.listdir(candidate_dir):
                if fn.endswith(".py"):
                    entry = fn
                    break
        if entry:
            db_file, json_file = ensure_bot_files(safe_id, candidate_dir)
            reg[safe_id] = {
                "original_name": entry,
                "entry_file": entry,
                "work_dir": candidate_dir,
                "db_file": db_file,
                "json_file": json_file,
                "stopped_by_user": False,
            }
            save_registry(reg)
            return safe_id, reg[safe_id]

    return None, None


def keep_alive_10min_loop():
    """
    15 dakikada uykuya geçmemesi için her 10 dakikada bir (600 saniye)
    Flask üzerinden dış HTTP isteği atar ve duran botları ayağa kaldırır.
    """
    public_url = os.environ.get("RENDER_EXTERNAL_URL", "https://ragnarhosting.onrender.com").rstrip("/")
    health_endpoint = f"{public_url}/health"
    port = int(os.environ.get("PORT", 10000))
    local_health = f"http://127.0.0.1:{port}/health"

    time.sleep(3)
    for bot_id, info in list(load_registry().items()):
        if not info.get("stopped_by_user", False):
            start_bot(bot_id, manual=False)

    while True:
        # 10 dakikada bir HTTP isteği gönder
        for url in (health_endpoint, local_health):
            try:
                req = urllib.request.Request(
                    url,
                    headers={"User-Agent": "RagnarHosting-FlaskKeepAlive/1.0"}
                )
                with urllib.request.urlopen(req, timeout=15) as resp:
                    _ = resp.read()
            except Exception:
                pass

        # Watchdog: durmuş bot varsa yeniden başlat
        reg = load_registry()
        for bot_id, info in list(reg.items()):
            if info.get("stopped_by_user", False):
                continue
            with LOCK:
                proc = RUNNING_PROCESSES.get(bot_id)
                alive = proc is not None and proc.poll() is None
            if not alive:
                append_log(bot_id, "Watchdog: Bot yeniden başlatılıyor...")
                start_bot(bot_id, manual=False)

        time.sleep(600)  # 10 dakika = 600 saniye


@app.route("/health")
def health():
    return jsonify({
        "ok": True,
        "service": "ragnarhosting.onrender.com",
        "interval": "10m",
        "timestamp": int(time.time())
    })


@app.route("/")
def index_root():
    return redirect("/dashboard", code=302)


@app.route("/dashboard")
@app.route("/addbot")
@app.route("/bots")
@app.route("/installpip")
def spa_routes():
    return send_from_directory(BASE_DIR, "index.html")


# /api/v1=botname.py  |  /api/v1?bot=botname.py  |  /api/v1/botname.py
@app.route("/api/v1", methods=["GET", "POST"])
@app.route("/api/v1=<path:target_eq>", methods=["GET", "POST"])
@app.route("/api/v1/<path:target_slash>", methods=["GET", "POST"])
def api_v1_runner(target_eq=None, target_slash=None):
    target = target_eq or target_slash or request.args.get("bot") or request.args.get("file")

    if not target and request.is_json:
        body = request.get_json(silent=True) or {}
        target = body.get("bot") or body.get("file")

    if not target:
        return jsonify({
            "ok": False,
            "error": "Bot adı belirtilmedi. Örnek kullanım: /api/v1=botname.py"
        }), 400

    bot_id, info = find_bot_by_target(target)
    if not bot_id or not info:
        return jsonify({
            "ok": False,
            "bot": target,
            "error": f"{target} sistemde bulunamadı. Önce /addbot üzerinden yükleyin."
        }), 404

    ok, msg = start_bot(bot_id, manual=True)
    return jsonify({
        "ok": ok,
        "bot": info["original_name"],
        "bot_id": bot_id,
        "db_file": f"{bot_id}.db",
        "json_file": f"{bot_id}.json",
        "status": "running" if ok else "error",
        "message": f"{info['original_name']} başlatıldı" if ok else msg
    }), (200 if ok else 500)


@app.route("/api/bots")
def api_bots():
    reg = load_registry()
    items = []
    for bot_id, info in reg.items():
        with LOCK:
            proc = RUNNING_PROCESSES.get(bot_id)
            running = proc is not None and proc.poll() is None
            if not running and bot_id in RUNNING_PROCESSES:
                RUNNING_PROCESSES.pop(bot_id, None)
        items.append({
            "id": bot_id,
            "original_name": info["original_name"],
            "db_file": f"{bot_id}.db",
            "json_file": f"{bot_id}.json",
            "running": running,
            "logs": BOT_LOGS.get(bot_id, ["Henüz log yok."]),
        })
    return jsonify({"ok": True, "bots": items})


@app.route("/api/upload", methods=["POST"])
def api_upload():
    file = request.files.get("file")
    if not file or not file.filename:
        return jsonify({"ok": False, "error": "Dosya seçilmedi."}), 400

    filename = os.path.basename(file.filename)
    lower = filename.lower()
    if not (lower.endswith(".py") or lower.endswith(".zip")):
        return jsonify({"ok": False, "error": "Sadece .py veya .zip yükleyin."}), 400

    stem = os.path.splitext(filename)[0]
    bot_id = re.sub(r"[^a-zA-Z0-9_-]", "_", stem)
    work_dir = os.path.join(BOTS_DIR, bot_id)

    stop_bot(bot_id, manual=False)
    if os.path.exists(work_dir):
        shutil.rmtree(work_dir)
    os.makedirs(work_dir, exist_ok=True)

    entry_file = None
    if lower.endswith(".py"):
        entry_file = filename
        file.save(os.path.join(work_dir, entry_file))
    else:
        zip_path = os.path.join(work_dir, filename)
        file.save(zip_path)
        with zipfile.ZipFile(zip_path, "r") as zf:
            zf.extractall(work_dir)
        os.remove(zip_path)

        py_files = []
        for root, _, files in os.walk(work_dir):
            for fn in files:
                if fn.endswith(".py"):
                    py_files.append(os.path.relpath(os.path.join(root, fn), work_dir))

        if not py_files:
            shutil.rmtree(work_dir)
            return jsonify({"ok": False, "error": "ZIP içinde .py dosyası bulunamadı."}), 400

        for cand in ["main.py", "bot.py", "app.py", f"{bot_id}.py"]:
            if cand in py_files:
                entry_file = cand
                break
        if not entry_file:
            entry_file = sorted(py_files, key=lambda x: x.count(os.sep))[0]

    db_file, json_file = ensure_bot_files(bot_id, work_dir)

    entry_full = os.path.join(work_dir, entry_file)
    try:
        with open(entry_full, "r", encoding="utf-8", errors="ignore") as f:
            src_code = f.read()
        marker = "# --- RAGNAR HOSTING AUTO DB/JSON ---"
        if marker not in src_code:
            header = (
                f"{marker}\n"
                f"import os as _rh_os, sqlite3 as _rh_sql, json as _rh_json\n"
                f"BOT_DB_PATH = _rh_os.path.join(_rh_dir := _rh_os.path.dirname(__file__), '{db_file}')\n"
                f"BOT_JSON_PATH = _rh_os.path.join(_rh_dir, '{json_file}')\n"
                f"# ------------------------------------\n\n"
            )
            with open(entry_full, "w", encoding="utf-8") as f:
                f.write(header + src_code)
    except Exception:
        pass

    reg = load_registry()
    reg[bot_id] = {
        "original_name": filename,
        "entry_file": entry_file,
        "work_dir": work_dir,
        "db_file": db_file,
        "json_file": json_file,
        "stopped_by_user": False,
    }
    save_registry(reg)

    start_bot(bot_id, manual=True)
    return jsonify({
        "ok": True,
        "message": f"{filename} yüklendi; {db_file} ve {json_file} oluşturuldu ve başlatıldı."
    })


@app.route("/api/bot/action", methods=["POST"])
def api_bot_action():
    data = request.get_json(silent=True) or {}
    bot_id = data.get("bot_id")
    action = data.get("action")

    if action == "start":
        ok, msg = start_bot(bot_id, manual=True)
        return jsonify({"ok": ok, "message": msg})
    if action == "stop":
        ok, msg = stop_bot(bot_id, manual=True)
        return jsonify({"ok": ok, "message": msg})
    if action == "restart":
        stop_bot(bot_id, manual=False)
        time.sleep(0.4)
        ok, msg = start_bot(bot_id, manual=True)
        return jsonify({"ok": ok, "message": "Yeniden başlatıldı." if ok else msg})
    if action == "delete":
        stop_bot(bot_id, manual=True)
        reg = load_registry()
        info = reg.pop(bot_id, None)
        save_registry(reg)
        BOT_LOGS.pop(bot_id, None)
        if info and os.path.exists(info["work_dir"]):
            shutil.rmtree(info["work_dir"], ignore_errors=True)
        return jsonify({"ok": True, "message": "Bot silindi."})

    return jsonify({"ok": False, "error": "Geçersiz işlem."}), 400


@app.route("/api/installpip", methods=["POST"])
def api_installpip():
    data = request.get_json(silent=True) or {}
    pkg = (data.get("package") or "").strip()
    pkg = re.sub(r"^(python\s+-m\s+)?pip\s+install\s+", "", pkg, flags=re.IGNORECASE).strip()

    if not pkg or not re.match(r"^[a-zA-Z0-9._\-\[\]<>=!,]+$", pkg):
        return jsonify({"ok": False, "error": "Geçerli bir modül adı yazın (örn: requests)."}), 400

    try:
        res = subprocess.run(
            [sys.executable, "-m", "pip", "install", pkg],
            capture_output=True,
            text=True,
            timeout=180,
        )
        out = (res.stdout + "\n" + res.stderr).strip()
        return jsonify({"ok": res.returncode == 0, "output": out[-3000:] or "Tamamlandı."})
    except Exception as e:
        return jsonify({"ok": False, "error": str(e)}), 500


init_global_storage()
threading.Thread(target=keep_alive_10min_loop, daemon=True).start()

if __name__ == "__main__":
    port = int(os.environ.get("PORT", 10000))
    app.run(host="0.0.0.0", port=port, threaded=True)
