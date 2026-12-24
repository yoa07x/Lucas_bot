import asyncio
import copy
import json
import os
import threading
from datetime import datetime, timedelta
from http.server import BaseHTTPRequestHandler, HTTPServer
from zoneinfo import ZoneInfo

from telethon import TelegramClient
from telethon.sessions import StringSession
from telegram import Update
from telegram.ext import Application, CommandHandler, MessageHandler, ContextTypes, filters

# ========== SERVIDOR HTTP DE HEALTH (para PaaS como Infrlo) ==========
class HealthHandler(BaseHTTPRequestHandler):
    def do_GET(self):
        self.send_response(200)
        self.send_header("Content-Type", "text/plain")
        self.end_headers()
        self.wfile.write(b"OK")

def run_health_server():
    port = int(os.environ.get("PORT", "5000"))
    server = HTTPServer(("0.0.0.0", port), HealthHandler)
    server.serve_forever()

# ========== CONFIGURACIÓN DESDE VARIABLES DE ENTORNO ==========
API_ID = int(os.environ["TG_API_ID"])
API_HASH = os.environ["TG_API_HASH"]
BOT_TOKEN = os.environ["BOT_TOKEN"]
MY_CHAT_ID = int(os.environ["MY_CHAT_ID"])
PHONE = os.environ.get("PHONE", "")

SESSION_STRING = os.environ.get("TG_SESSION", "").strip()
SESSION_PATH = os.environ.get("SESSION_PATH", "/data/user_session")
CONFIG_FILE = os.environ.get("CONFIG_FILE", "/data/bot_config.json")
SESSION_DIR = os.environ.get("SESSION_DIR", "/data/user_sessions")
CUBA_TZ = ZoneInfo("America/Havana")

DEFAULT_CONFIG = {
    "auto_reply_text": (
        "Hola! Soy Lucas, el bot al servicio de manejo de esta cuenta, "
        "esto es una respuesta automática, el usuario no te puede responder "
        "por el momento, pero será notificado de tus mensajes, gracias."
    ),
    "keywords": [],
    "reply_enabled": True,
    "replied_chats": {},
}

# Config por usuario
def default_config():
    return copy.deepcopy(DEFAULT_CONFIG)

def _normalize_user_config(cfg):
    base = default_config()
    if isinstance(cfg, dict):
        for key, value in cfg.items():
            base[key] = copy.deepcopy(value)
    if not isinstance(base.get("keywords"), list):
        base["keywords"] = []
    if not isinstance(base.get("replied_chats"), dict):
        base["replied_chats"] = {}
    return base

def _load_users():
    try:
        with open(CONFIG_FILE, "r", encoding="utf-8") as f:
            data = json.load(f)
    except (FileNotFoundError, json.JSONDecodeError):
        data = {}
    if isinstance(data, dict) and isinstance(data.get("users"), dict):
        users = data["users"]
    elif isinstance(data, dict) and data:
        # Formato antiguo de un solo usuario: migrarlo al dueño.
        users = {str(MY_CHAT_ID): data}
    else:
        users = {}
    return {
        str(uid): _normalize_user_config(cfg)
        for uid, cfg in users.items()
        if isinstance(cfg, dict)
    }

def _save_users(users):
    directory = os.path.dirname(CONFIG_FILE)
    if directory:
        os.makedirs(directory, exist_ok=True)
    tmp = CONFIG_FILE + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump({"users": users}, f, ensure_ascii=False, indent=2)
    os.replace(tmp, CONFIG_FILE)

def get_user_config(user_id):
    users = _load_users()
    uid = str(user_id)
    if uid not in users:
        users[uid] = default_config()
        _save_users(users)
    return users[uid]

def save_config(cfg, user_id=MY_CHAT_ID):
    users = _load_users()
    users[str(user_id)] = _normalize_user_config(cfg)
    _save_users(users)

def load_config(user_id=MY_CHAT_ID):
    return get_user_config(user_id)

def update_user_config(user_id, mutate):
    cfg = get_user_config(user_id)
    mutate(cfg)
    save_config(cfg, user_id)
    return cfg

def get_private_user_id(update: Update):
    chat = update.effective_chat
    if chat is None or chat.type != "private":
        return None
    return chat.id

# ---------- Gestión de clientes por usuario ----------
client = None
clients = {}
login_states = {}
login_pending = {}

def session_file_for(user_id):
    return os.path.join(SESSION_DIR, f"{user_id}.session")

def load_user_session(user_id):
    path = session_file_for(user_id)
    if not os.path.isfile(path):
        return ""
    with open(path, "r", encoding="utf-8") as f:
        return f.read().strip()

async def get_user_client(user_id):
    if user_id in clients:
        return clients[user_id]
    if user_id == MY_CHAT_ID and client is not None:
        return client
    session = load_user_session(user_id)
    if not session:
        return None
    tg = TelegramClient(StringSession(session), API_ID, API_HASH)
    clients[user_id] = tg
    return tg

async def _start_login(user_id, phone):
    tg = TelegramClient(StringSession(), API_ID, API_HASH)
    await tg.connect()
    sent = await tg.send_code_request(phone)
    login_pending[user_id] = {
        "phone": phone,
        "client": tg,
        "phone_code_hash": sent.phone_code_hash,
    }
    login_states[user_id] = "code"

# Cliente principal (dueño)
if SESSION_STRING:
    client = TelegramClient(StringSession(SESSION_STRING), API_ID, API_HASH)
else:
    client = TelegramClient(SESSION_PATH, API_ID, API_HASH)
clients[MY_CHAT_ID] = client

bot_app = Application.builder().token(BOT_TOKEN).build()
waiting_for_keywords = set()
waiting_for_reply = set()

# ---------- 08:00: responder privados (por usuario) ----------
async def daily_private_task(user_id):
    cfg = load_config(user_id)
    now = datetime.now(CUBA_TZ)
    cutoff = now - timedelta(days=5)
    reply_text = cfg["auto_reply_text"]
    replied_map = cfg.setdefault("replied_chats", {})
    added = {}
    replied = 0
    tg = await get_user_client(user_id)
    if tg is None:
        return
    async for dialog in tg.iter_dialogs():
        if not dialog.is_user or dialog.unread_count == 0:
            continue
        msgs = await tg.get_messages(dialog.entity, limit=dialog.unread_count)
        if not msgs:
            continue
        oldest = msgs[-1]
        if oldest.out:
            continue
        if oldest.date > cutoff:
            continue

        chat_id = str(dialog.entity.id)
        if chat_id in replied_map:
            latest = await tg.get_messages(dialog.entity, limit=1)
            if not latest or latest[0].out:
                continue

        try:
            await tg.send_message(dialog.entity, reply_text)
            added[chat_id] = now.isoformat()
            replied_map[chat_id] = added[chat_id]
            replied += 1
        except Exception as e:
            print(f"Fallo al responder {dialog.name}: {e}")

    if added:
        def _save_replied(current):
            current.setdefault("replied_chats", {}).update(added)
        update_user_config(user_id, _save_replied)
    await bot_app.bot.send_message(chat_id=user_id, text=f"✅ Respondidos {replied} chats.")

# ---------- 00:00: buscar parámetros en el día anterior (por usuario) ----------
async def keyword_daily_scan(user_id):
    cfg = load_config(user_id)
    kws = cfg.get("keywords", [])
    if not kws:
        return
    now = datetime.now(CUBA_TZ)
    start = (now - timedelta(days=1)).replace(hour=0, minute=0, second=0, microsecond=0)
    end = now.replace(hour=0, minute=0, second=0, microsecond=0)

    results = {k: [] for k in kws}
    tg = await get_user_client(user_id)
    if tg is None:
        return

    async for dialog in tg.iter_dialogs():
        if dialog.is_user:
            continue
        async for msg in tg.iter_messages(dialog.entity, offset_date=end, reverse=True):
            if msg.date < start:
                break
            if not msg.text:
                continue
            text = msg.text.lower()
            for kw in kws:
                if kw.lower() in text:
                    link = (
                        f"https://t.me/{dialog.entity.username}/{msg.id}"
                        if dialog.entity.username
                        else f"https://t.me/c/{dialog.entity.id}/{msg.id}"
                    )
                    results[kw].append(link)

    bloques = []
    for kw in kws:
        if results[kw]:
            bloques.append(f'Resultados para "{kw}":\n' + "\n".join(results[kw][:10]))

    if bloques:
        await bot_app.bot.send_message(chat_id=user_id, text="\n\n".join(bloques))

# ---------- Comandos ----------
async def cmd_start(update: Update, context: ContextTypes.DEFAULT_TYPE):
    user_id = get_private_user_id(update)
    if user_id is None:
        return
    get_user_config(user_id)
    texto = (
        "👋 Hola. Ya tienes tu propio apartado de configuración, separado del resto de usuarios.\n\n"
        "Comandos disponibles:\n"
        "/config - ver tu configuración\n"
        "/setreply - cambiar la respuesta automática\n"
        "/setkw - configurar palabras clave\n"
        "/cancelar - cancelar lo que estés configurando"
    )
    texto += "\n/top10 - ver chats privados sin leer (requiere cuenta conectada)"
    await update.message.reply_text(texto)

async def cmd_top10(update: Update, context: ContextTypes.DEFAULT_TYPE):
    user_id = get_private_user_id(update)
    if user_id is None:
        return
    now = datetime.now(CUBA_TZ)
    cutoff = now - timedelta(days=30)
    unread = []
    tg = await get_user_client(user_id)
    if tg is None:
        await update.message.reply_text("❌ Debes conectar tu cuenta primero. Usa /login.")
        return
    async for dialog in tg.iter_dialogs():
        if not dialog.is_user or dialog.unread_count == 0:
            continue
        msgs = await tg.get_messages(dialog.entity, limit=dialog.unread_count)
        if not msgs or msgs[-1].out:
            continue
        oldest = msgs[-1]
        if oldest.date < cutoff:
            continue
        unread.append((oldest.date, dialog.name))
    unread.sort(key=lambda x: x[0])
    if not unread:
        await update.message.reply_text("No hay chats privados sin leer (<30 días).")
        return
    lines = ["📋 Top 10 (más antiguo primero):"]
    for dt, name in unread[:10]:
        lines.append(f"- {name}: {dt.strftime('%Y-%m-%d %H:%M')}")
    await update.message.reply_text("\n".join(lines))

async def cmd_setkw(update: Update, context: ContextTypes.DEFAULT_TYPE):
    user_id = get_private_user_id(update)
    if user_id is None:
        return
    get_user_config(user_id)
    waiting_for_reply.discard(user_id)
    waiting_for_keywords.add(user_id)
    await update.message.reply_text(
        "Envía la lista de parámetros separados por coma.\n"
        "- Máximo 5 parámetros.\n"
        "- Ejemplo: pizza, arroz blanco\n"
        "- Envía /cancelar para salir."
    )

async def cmd_cancelar(update: Update, context: ContextTypes.DEFAULT_TYPE):
    user_id = get_private_user_id(update)
    if user_id is None:
        return
    if user_id in waiting_for_keywords or user_id in waiting_for_reply:
        waiting_for_keywords.discard(user_id)
        waiting_for_reply.discard(user_id)
        await update.message.reply_text("❌ Operación cancelada.")
    else:
        await update.message.reply_text("No hay nada que cancelar.")

async def handle_keywords_message(update: Update, context: ContextTypes.DEFAULT_TYPE):
    user_id = get_private_user_id(update)
    if user_id is None:
        return
    # Login por código
    if user_id in login_states:
        if login_states[user_id] == "phone":
            phone = update.message.text.strip()
            if not phone:
                await update.message.reply_text("❌ El teléfono no puede estar vacío.")
                return
            login_states[user_id] = "code"
            await _start_login(user_id, phone)
            await update.message.reply_text(f"Te enviamos un código a {phone}. Envía el código que recibiste en Telegram.")
            return
        else:
            pending = login_pending.get(user_id)
            if not pending:
                await update.message.reply_text("No hay un login en curso.")
                return
            code = update.message.text.strip()
            try:
                await pending["client"].sign_in(phone=pending["phone"], code=code, phone_code_hash=pending["phone_code_hash"])
            except Exception as e:
                await update.message.reply_text(f"❌ Código incorrecto: {e}")
                return
            session_str = pending["client"].session.save()
            if not session_str:
                await update.message.reply_text("❌ No se pudo guardar la sesión.")
                return
            os.makedirs(SESSION_DIR, exist_ok=True)
            with open(session_file_for(user_id), "w", encoding="utf-8") as f:
                f.write(session_str)
            tg = TelegramClient(StringSession(session_str), API_ID, API_HASH)
            clients[user_id] = tg
            login_states.pop(user_id, None)
            login_pending.pop(user_id, None)
            await update.message.reply_text("✅ Conectado. Ya tienes tu propia cuenta. Usa /config para ver tu configuración.")
            return
    if user_id in waiting_for_reply:
        new_text = update.message.text.strip()
        if not new_text:
            await update.message.reply_text("❌ El texto no puede estar vacío. Intenta de nuevo o /cancelar.")
            return
        cfg = load_config(user_id)
        cfg["auto_reply_text"] = new_text
        save_config(cfg, user_id)
        waiting_for_reply.discard(user_id)
        await update.message.reply_text("✅ Respuesta actualizada.")
        return
    if user_id not in waiting_for_keywords:
        return
    if update.message.text.startswith("/"):
        return
    raw = update.message.text
    parts = [p.strip() for p in raw.split(",") if p.strip()]
    if len(parts) > 5:
        await update.message.reply_text("❌ Máximo 5 parámetros. Intenta de nuevo o /cancelar.")
        return
    if not parts:
        await update.message.reply_text("❌ No hay parámetros válidos. Intenta de nuevo o /cancelar.")
        return
    cfg = load_config(user_id)
    cfg["keywords"] = parts
    save_config(cfg, user_id)
    waiting_for_keywords.discard(user_id)
    await update.message.reply_text("✅ Parámetros actualizados:\n" + "\n".join(f"- {p}" for p in parts))

async def cmd_setreply(update: Update, context: ContextTypes.DEFAULT_TYPE):
    user_id = get_private_user_id(update)
    if user_id is None:
        return
    get_user_config(user_id)
    if context.args:
        waiting_for_reply.discard(user_id)
        waiting_for_keywords.discard(user_id)
        cfg = load_config(user_id)
        cfg["auto_reply_text"] = " ".join(context.args)
        save_config(cfg, user_id)
        await update.message.reply_text("✅ Respuesta actualizada.")
        return
    waiting_for_keywords.discard(user_id)
    waiting_for_reply.add(user_id)
    await update.message.reply_text(
        "Envía el nuevo texto de la respuesta automática.\n"
        "- Envía /cancelar para salir."
    )

async def cmd_config(update: Update, context: ContextTypes.DEFAULT_TYPE):
    user_id = get_private_user_id(update)
    if user_id is None:
        return
    cfg = load_config(user_id)
    await update.message.reply_text(json.dumps(cfg, ensure_ascii=False, indent=2))

async def cmd_login(update: Update, context: ContextTypes.DEFAULT_TYPE):
    user_id = get_private_user_id(update)
    if user_id is None or user_id == MY_CHAT_ID:
        return
    login_states[user_id] = "phone"
    await update.message.reply_text("Envía tu número de teléfono con el código del país (ej. +53 5551234567).")

bot_app.add_handler(CommandHandler("start", cmd_start))
bot_app.add_handler(CommandHandler("top10", cmd_top10))
bot_app.add_handler(CommandHandler("setkw", cmd_setkw))
bot_app.add_handler(CommandHandler("cancelar", cmd_cancelar))
bot_app.add_handler(CommandHandler("setreply", cmd_setreply))
bot_app.add_handler(CommandHandler("config", cmd_config))
bot_app.add_handler(CommandHandler("login", cmd_login))
bot_app.add_handler(MessageHandler(filters.TEXT & ~filters.COMMAND, handle_keywords_message))

# ---------- Programador ----------
async def scheduler():
    while True:
        now = datetime.now(CUBA_TZ)
        next_8 = now.replace(hour=8, minute=0, second=0, microsecond=0)
        if next_8 <= now:
            next_8 += timedelta(days=1)
        next_0 = now.replace(hour=0, minute=0, second=0, microsecond=0)
        if next_0 <= now:
            next_0 += timedelta(days=1)
        target = min(next_8, next_0)
        await asyncio.sleep((target - now).total_seconds())
        for uid in list(clients.keys()):
            if target == next_8:
                await daily_private_task(uid)
            elif target == next_0:
                await keyword_daily_scan(uid)

async def main():
    threading.Thread(target=run_health_server, daemon=True).start()
    if SESSION_STRING:
        await client.connect()
        if not await client.is_user_authorized():
            raise RuntimeError("La sesión de Telegram (TG_SESSION) no es válida o expiró.")
    else:
        await client.start(phone=PHONE)
    print("Telethon conectado.")
    cfg = load_config(MY_CHAT_ID)
    kw_txt = cfg.get("keywords", [])
    await bot_app.initialize()
    await bot_app.start()
    await bot_app.updater.start_polling()
    await bot_app.bot.send_message(
        chat_id=MY_CHAT_ID,
        text=(
            f"🟢 Bot activo.\n"
            f"Arrancó: {datetime.now(CUBA_TZ).strftime('%Y-%m-%d %H:%M')} (America/Havana)\n"
            f"Parámetros: {kw_txt}\n"
            f"Respuesta automática: {'activada' if cfg.get('reply_enabled', True) else 'desactivada'}\n"
            f"Texto: {cfg['auto_reply_text'][:80]}..."
        ),
    )
    await scheduler()

if __name__ == "__main__":
    asyncio.run(main())
