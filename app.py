import os
import re
import sys
import json
import time
import uuid
import shutil
import sqlite3
import zipfile
import threading
import subprocess
import urllib.request
from flask import Flask, request, jsonify, send_from_directory, redirect, make_response

app = Flask(__name__)

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
STORAGE_ROOT = "/data" if os.path.isdir("/data") and os.access("/data", os.W_OK) else BASE_DIR

USERS_ROOT = os.path.join(STORAGE_ROOT, "users_isolated")
SITE_DATA_DIR = os.path.join(STORAGE_ROOT, "site_storage")
SITE_DB = os.path.join(SITE_DATA_DIR, "ragnarhosting.db")
SITE_JSON = os.path.join(SITE_DATA_DIR, "ragnarhosting.json")

os.makedirs(USERS_ROOT, exist_ok=True)
os.makedirs(SITE_DATA_DIR, exist_ok=True)

# (user_id, bot_id) -> subprocess.Popen
RUNNING_PROCESSES = {}
# (user_id, bot_id) -> list[str]
BOT_LOGS = {}
LOCK = threading.Lock()


def ensure_site_db_and_json():
    """Sitenin kendi ragnarhosting.db ve ragnarhosting.json dosyalarını yoksa üretir, varsa dokunmaz."""
    if not os.path.exists(SITE_DB):
        conn = sqlite3.connect(SITE_DB)
        conn.execute(
            "CREATE TABLE IF NOT EXISTS site_meta (k TEXT PRIMARY KEY, v TEXT)"
        )
        conn.execute(
            "INSERT OR IGNORE INTO site_meta (k, v) VALUES (?, ?)",
            ("created_at", time.strftime("%Y-%m-%d %H:%M:%S")),
        )
        conn.commit()
        conn.close()

    if not os.path.exists(SITE_JSON):
        with open(SITE_JSON, "w", encoding="utf-8") as f:
            json.dump(
                {
                    "site": "ragnarhosting.onrender.com",
                    "created_at": time.strftime("%Y-%m-%d %H:%M:%S"),
                    "ping_interval_sec": 300,
                },
                f,
                ensure_ascii=False,
                indent=2,
            )


def get_user_paths(user_id):
    safe_uid = re.sub(r"[^a-zA-Z0-9_-]", "", str(user_id)) or "default_user"
    u_dir = os.path.join(USERS_ROOT, safe_uid)
    bots_dir = os.path.join(u_dir, "bots")
    data_dir = os.path.join(u_dir, "data")
    reg_file = os.path.join(data_dir, "registry.json")
    u_db = os.path.join(data_dir, f"user_{safe_uid}.db")
    u_json = os.path.join(data_dir, f"user_{safe_uid}.json")

    os.makedirs(bots_dir, exist_ok=True)
    os.makedirs(data_dir, exist_ok=True)

    if not os.path.exists(u_db):
        conn = sqlite3.connect(u_db)
        conn.execute("CREATE TABLE IF NOT EXISTS user_kv (k TEXT PRIMARY KEY, v TEXT)")
        conn.commit()
        conn.close()

    if not os.path.exists(u_json):
        with open(u_json, "w", encoding="utf-8") as f:
            json.dump({"user_id": safe_uid, "created_at": time.strftime("%Y-%m-%d %H:%M:%S")}, f, indent=2)

    return {
        "user_id": safe_uid,
        "u_dir": u_dir,
        "bots_dir": bots_dir,
        "data_dir": data_dir,
        "reg_file": reg_file,
    }


def load_user_registry(u_paths):
    if not os.path.exists(u_paths["reg_file"]):
        return {}
    try:
        with open(u_paths["reg_file"], "r", encoding="utf-8") as f:
            return json.load(f)
    except Exception:
        return {}


def save_user_registry(u_paths, reg):
    with open(u_paths["reg_file"], "w", encoding="utf-8") as f:
        json.dump(reg, f, ensure_ascii=False, indent=2)


def append_log(user_id, bot_id, line):
    key = (user_id, bot_id)
    with LOCK:
        if key not in BOT_LOGS:
            BOT_LOGS[key] = []
        ts = time.strftime("%H:%M:%S")
        BOT_LOGS[key].append(f"[{ts}] {line.rstrip()}")
        if len(BOT_LOGS[key]) > 250:
            BOT_LOGS[key] = BOT_LOGS[key][-250:]


def ensure_bot_db_and_json(u_paths, bot_stem, work_dir):
    """
    {dosyaismi}.db ve {dosyaismi}.json dosyalarını kontrol eder.
    Varsa yeniden üretmez; yoksa oluşturur ve bot dizinine bağlar.
    """
    db_name = f"{bot_stem}.db"
    json_name = f"{bot_stem}.json"

    p_db = os.path.join(u_paths["data_dir"], db_name)
    p_json = os.path.join(u_paths["data_dir"], json_name)

    if not os.path.exists(p_db):
        conn = sqlite3.connect(p_db)
        conn.execute(
            "CREATE TABLE IF NOT EXISTS bot_records (id INTEGER PRIMARY KEY AUTOINCREMENT, k TEXT UNIQUE, v TEXT)"
        )
        conn.commit()
        conn.close()

    if not os.path.exists(p_json):
        with open(p_json, "w", encoding="utf-8") as f:
            json.dump(
                {
                    "bot": bot_stem,
                    "created_at": time.strftime("%Y-%m-%d %H:%M:%S"),
                    "balances": {},
                    "state": {},
                },
                f,
                ensure_ascii=False,
                indent=2,
            )

    for src, dst in [(p_db, os.path.join(work_dir, db_name)), (p_json, os.path.join(work_dir, json_name))]:
        if os.path.lexists(dst) and not os.path.islink(dst):
            os.remove(dst)
        if not os.path.exists(dst):
            try:
                os.symlink(src, dst)
            except OSError:
                shutil.copy2(src, dst)

    return db_name, json_name


def inject_db_json_after_imports(py_path, db_name, json_name):
    """
    Python dosyasındaki import satırlarından hemen sonra {dosyaismi}.db ve {dosyaismi}.json
    bağlantı değişkenlerini ve otomatik tablo/json hazırlığını ekler.
    """
    try:
        with open(py_path, "r", encoding="utf-8", errors="ignore") as f:
            content = f.read()
    except Exception:
        return

    marker = "# --- RAGNAR HOSTING AUTO DB & JSON ---"
    if marker in content:
        return

    snippet = (
        f"\n{marker}\n"
        f"import os as _rh_os, sqlite3 as _rh_sqlite3, json as _rh_json\n"
        f"_RH_BASE = _rh_os.path.dirname(_rh_os.path.abspath(__file__))\n"
        f'DB_FILE = _rh_os.path.join(_RH_BASE, "{db_name}")\n'
        f'JSON_FILE = _rh_os.path.join(_RH_BASE, "{json_name}")\n'
        f"if not _rh_os.path.exists(DB_FILE):\n"
        f"    _c = _rh_sqlite3.connect(DB_FILE)\n"
        f'    _c.execute("CREATE TABLE IF NOT EXISTS bot_records (id INTEGER PRIMARY KEY AUTOINCREMENT, k TEXT UNIQUE, v TEXT)")\n'
        f"    _c.commit()\n"
        f"    _c.close()\n"
        f"if not _rh_os.path.exists(JSON_FILE):\n"
        f'    with open(JSON_FILE, "w", encoding="utf-8") as _jf:\n'
        f'        _rh_json.dump({{"balances": {{}}, "state": {{}}}}, _jf, ensure_ascii=False, indent=2)\n'
        f"# ----------------------------------------\n"
    )

    lines = content.splitlines(keepends=True)
    insert_idx = 0
    in_multiline_import = False

    for i, line in enumerate(lines):
        stripped = line.strip()
        if in_multiline_import:
            if ")" in stripped:
                in_multiline_import = False
                insert_idx = i + 1
            continue

        if stripped.startswith("import ") or stripped.startswith("from "):
            if "(" in stripped and ")" not in stripped:
                in_multiline_import = True
            else:
                insert_idx = i + 1
        elif stripped == "" or stripped.startswith("#"):
            if insert_idx == i:
                insert_idx = i + 1
        else:
            break

    lines.insert(insert_idx, snippet)
    with open(py_path, "w", encoding="utf-8") as f:
        f.writelines(lines)


def read_pipe(user_id, bot_id, pipe):
    try:
        for line in iter(pipe.readline, ""):
            if not line:
                break
            append_log(user_id, bot_id, line)
    except Exception as e:
        append_log(user_id, bot_id, f"[LOG HATASI] {e}")
    finally:
        pipe.close()


def start_bot(user_id, bot_id, manual=False):
    u_paths = get_user_paths(user_id)
    reg = load_user_registry(u_paths)
    if bot_id not in reg:
        return False, "Bot bulunamadı."

    key = (user_id, bot_id)
    with LOCK:
        proc = RUNNING_PROCESSES.get(key)
        if proc and proc.poll() is None:
            return True, f"{reg[bot_id]['original_name']} zaten çalışıyor."

    if manual:
        reg[bot_id]["stopped_by_user"] = False
        save_user_registry(u_paths, reg)

    info = reg[bot_id]
    work_dir = info["work_dir"]
    entry_file = info["entry_file"]
    entry_path = os.path.join(work_dir, entry_file)

    if not os.path.exists(entry_path):
        return False, f"Dosya bulunamadı: {entry_file}"

    db_name, json_name = ensure_bot_db_and_json(u_paths, bot_id, work_dir)
    env = os.environ.copy()
    env["PYTHONUNBUFFERED"] = "1"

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
            RUNNING_PROCESSES[key] = proc
        threading.Thread(target=read_pipe, args=(user_id, bot_id, proc.stdout), daemon=True).start()
        append_log(user_id, bot_id, f"Başlatıldı -> {entry_file} ({db_name}, {json_name})")
        return True, f"{info['original_name']} başlatıldı"
    except Exception as e:
        append_log(user_id, bot_id, f"[BAŞLATMA HATASI] {e}")
        return False, str(e)


def stop_bot(user_id, bot_id, manual=False):
    u_paths = get_user_paths(user_id)
    if manual:
        reg = load_user_registry(u_paths)
        if bot_id in reg:
            reg[bot_id]["stopped_by_user"] = True
            save_user_registry(u_paths, reg)

    key = (user_id, bot_id)
    with LOCK:
        proc = RUNNING_PROCESSES.get(key)
        if not proc or proc.poll() is not None:
            RUNNING_PROCESSES.pop(key, None)
            return True, "Bot zaten durdurulmuş."

    try:
        proc.terminate()
        try:
            proc.wait(timeout=5)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait()
    except Exception as e:
        append_log(user_id, bot_id, f"[DURDURMA HATASI] {e}")
    finally:
        with LOCK:
            RUNNING_PROCESSES.pop(key, None)
        append_log(user_id, bot_id, "Bot durduruldu.")
    return True, "Bot durduruldu."


def find_bot_across_users(preferred_user_id, target_name):
    clean = os.path.basename(target_name.strip())
    stem = os.path.splitext(clean)[0]
    safe_id = re.sub(r"[^a-zA-Z0-9_-]", "_", stem)

    search_order = []
    if preferred_user_id:
        search_order.append(preferred_user_id)

    if os.path.isdir(USERS_ROOT):
        for uid in os.listdir(USERS_ROOT):
            if uid not in search_order:
                search_order.append(uid)

    for uid in search_order:
        u_paths = get_user_paths(uid)
        reg = load_user_registry(u_paths)
        if safe_id in reg:
            return uid, safe_id, reg[safe_id]
        for bid, info in reg.items():
            if info.get("original_name", "").lower() == clean.lower() or info.get("entry_file", "").lower() == clean.lower():
                return uid, bid, info

    return None, None, None


def http_ping_5min_loop():
    """Her 5 dakikada (300 saniye) bir HTTP isteği atar ve duran botları kontrol eder."""
    public_url = os.environ.get("RENDER_EXTERNAL_URL", "https://ragnarhosting.onrender.com").rstrip("/")
    health_url = f"{public_url}/health"
    port = int(os.environ.get("PORT", 10000))
    local_health = f"http://127.0.0.1:{port}/health"

    time.sleep(3)
    if os.path.isdir(USERS_ROOT):
        for uid in os.listdir(USERS_ROOT):
            u_paths = get_user_paths(uid)
            for bid, info in list(load_user_registry(u_paths).items()):
                if not info.get("stopped_by_user", False):
                    start_bot(uid, bid, manual=False)

    while True:
        for url in (health_url, local_health):
            try:
                req = urllib.request.Request(url, headers={"User-Agent": "RagnarHosting-5MinPing/1.0"})
                with urllib.request.urlopen(req, timeout=15) as resp:
                    _ = resp.read()
            except Exception:
                pass

        if os.path.isdir(USERS_ROOT):
            for uid in os.listdir(USERS_ROOT):
                u_paths = get_user_paths(uid)
                for bid, info in list(load_user_registry(u_paths).items()):
                    if info.get("stopped_by_user", False):
                        continue
                    with LOCK:
                        proc = RUNNING_PROCESSES.get((uid, bid))
                        alive = proc is not None and proc.poll() is None
                    if not alive:
                        append_log(uid, bid, "5dk kontrol: Bot yeniden başlatılıyor...")
                        start_bot(uid, bid, manual=False)

        time.sleep(300)  # 5 dakika = 300 saniye


def resolve_user_id():
    uid = request.cookies.get("rh_session_id")
    if not uid:
        uid = uuid.uuid4().hex[:16]
    return re.sub(r"[^a-zA-Z0-9_-]", "", uid) or uuid.uuid4().hex[:16]


def render_spa_with_cookie():
    uid = resolve_user_id()
    get_user_paths(uid)
    resp = make_response(send_from_directory(BASE_DIR, "index.html"))
    resp.set_cookie("rh_session_id", uid, max_age=60 * 60 * 24 * 365, httponly=True, samesite="Lax")
    return resp


@app.route("/health")
@app.route("/ping")
def health():
    ensure_site_db_and_json()
    return jsonify({
        "ok": True,
        "service": "ragnarhosting.onrender.com",
        "ping_interval": "5m",
        "ts": int(time.time()),
    })


@app.route("/")
def index_root():
    return redirect("/dashboard", code=302)


@app.route("/dashboard")
@app.route("/addbot")
@app.route("/panel-bots")
@app.route("/installpip")
def spa_routes():
    return render_spa_with_cookie()


@app.route("/api/v1", methods=["GET", "POST"])
@app.route("/api/v1=<path:target_eq>", methods=["GET", "POST"])
@app.route("/api/v1/<path:target_slash>", methods=["GET", "POST"])
def api_v1(target_eq=None, target_slash=None):
    target = target_eq or target_slash or request.args.get("bot") or request.args.get("file")
    if not target and request.is_json:
        body = request.get_json(silent=True) or {}
        target = body.get("bot") or body.get("file")

    if not target:
        return jsonify({"ok": False, "error": "Örnek: /api/v1=botname.py"}), 400

    preferred_uid = request.cookies.get("rh_session_id")
    owner_uid, bot_id, info = find_bot_across_users(preferred_uid, target)

    if not bot_id or not info:
        return jsonify({"ok": False, "bot": target, "error": f"{target} bulunamadı."}), 404

    ok, msg = start_bot(owner_uid, bot_id, manual=True)
    return jsonify({
        "ok": ok,
        "bot": info["original_name"],
        "db_file": f"{bot_id}.db",
        "json_file": f"{bot_id}.json",
        "message": f"{info['original_name']} başlatıldı" if ok else msg,
    }), (200 if ok else 500)


@app.route("/api/status")
def api_status():
    uid = resolve_user_id()
    u_paths = get_user_paths(uid)
    reg = load_user_registry(u_paths)
    running_count = 0
    for bid in reg:
        with LOCK:
            proc = RUNNING_PROCESSES.get((uid, bid))
            if proc and proc.poll() is None:
                running_count += 1
    return jsonify({
        "ok": True,
        "workspace": uid,
        "total_bots": len(reg),
        "running_bots": running_count,
        "ping_seconds": 300,
    })


@app.route("/api/bots")
def api_bots():
    uid = resolve_user_id()
    u_paths = get_user_paths(uid)
    reg = load_user_registry(u_paths)
    items = []
    for bot_id, info in reg.items():
        key = (uid, bot_id)
        with LOCK:
            proc = RUNNING_PROCESSES.get(key)
            running = proc is not None and proc.poll() is None
            if not running and key in RUNNING_PROCESSES:
                RUNNING_PROCESSES.pop(key, None)
        items.append({
            "id": bot_id,
            "original_name": info["original_name"],
            "db_file": f"{bot_id}.db",
            "json_file": f"{bot_id}.json",
            "running": running,
            "logs": BOT_LOGS.get(key, ["Henüz log kaydı yok."]),
        })
    return jsonify({"ok": True, "bots": items})


@app.route("/api/upload", methods=["POST"])
def api_upload():
    uid = resolve_user_id()
    u_paths = get_user_paths(uid)

    file = request.files.get("file")
    if not file or not file.filename:
        return jsonify({"ok": False, "error": "Dosya seçilmedi."}), 400

    filename = os.path.basename(file.filename)
    lower = filename.lower()
    if not (lower.endswith(".py") or lower.endswith(".zip")):
        return jsonify({"ok": False, "error": "Sadece .py veya .zip yükleyin."}), 400

    stem = os.path.splitext(filename)[0]
    bot_id = re.sub(r"[^a-zA-Z0-9_-]", "_", stem)
    work_dir = os.path.join(u_paths["bots_dir"], bot_id)

    stop_bot(uid, bot_id, manual=False)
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

    db_name, json_name = ensure_bot_db_and_json(u_paths, bot_id, work_dir)
    inject_db_json_after_imports(os.path.join(work_dir, entry_file), db_name, json_name)

    reg = load_user_registry(u_paths)
    reg[bot_id] = {
        "original_name": filename,
        "entry_file": entry_file,
        "work_dir": work_dir,
        "db_file": db_name,
        "json_file": json_name,
        "stopped_by_user": False,
    }
    save_user_registry(u_paths, reg)

    start_bot(uid, bot_id, manual=True)
    resp = make_response(jsonify({
        "ok": True,
        "message": f"{filename} size özel alanda açıldı; {db_name} ve {json_name} bağlandı."
    }))
    resp.set_cookie("rh_session_id", uid, max_age=60 * 60 * 24 * 365, httponly=True, samesite="Lax")
    return resp


@app.route("/api/bot/action", methods=["POST"])
def api_bot_action():
    uid = resolve_user_id()
    u_paths = get_user_paths(uid)

    data = request.get_json(silent=True) or {}
    bot_id = data.get("bot_id")
    action = data.get("action")

    if action == "start":
        ok, msg = start_bot(uid, bot_id, manual=True)
        return jsonify({"ok": ok, "message": msg})
    if action == "stop":
        ok, msg = stop_bot(uid, bot_id, manual=True)
        return jsonify({"ok": ok, "message": msg})
    if action == "restart":
        stop_bot(uid, bot_id, manual=False)
        time.sleep(0.4)
        ok, msg = start_bot(uid, bot_id, manual=True)
        return jsonify({"ok": ok, "message": "Yeniden başlatıldı." if ok else msg})
    if action == "delete":
        stop_bot(uid, bot_id, manual=True)
        reg = load_user_registry(u_paths)
        info = reg.pop(bot_id, None)
        save_user_registry(u_paths, reg)
        BOT_LOGS.pop((uid, bot_id), None)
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
        return jsonify({"ok": False, "error": "Geçerli bir modül adı girin (örnek: requests)."}), 400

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


ensure_site_db_and_json()
threading.Thread(target=http_ping_5min_loop, daemon=True).start()

if __name__ == "__main__":
    port = int(os.environ.get("PORT", 10000))
    app.run(host="0.0.0.0", port=port, threaded=True)
