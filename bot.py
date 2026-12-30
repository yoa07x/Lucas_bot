import asyncio
import copy
import io
import json
import os
import threading
from datetime import datetime, timedelta, timezone
from http.server import BaseHTTPRequestHandler, HTTPServer
from zoneinfo import ZoneInfo

import qrcode
from telethon import TelegramClient, events
from telethon.errors import SessionPasswordNeededError
from telethon.sessions import StringSession
from telegram import InlineKeyboardButton, InlineKeyboardMarkup, InputMediaPhoto, Update
from telegram.ext import Application, CallbackQueryHandler, CommandHandler, MessageHandler, ContextTypes, filters

# redeploy trigger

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

def to_cuba_tz(dt):
    if dt is None:
        return None
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(CUBA_TZ)

def _is_service_message(msg):
    # Avisos de servicio de Telegram (uniones a grupos, "se unió a Telegram",
    # cambios de nombre/foto, etc.). No son mensajes escritos por personas.
    return getattr(msg, "action", None) is not None

DEFAULT_CONFIG = {
    "auto_reply_text": (
        "Hola! Soy Lucas, el bot al servicio de manejo de esta cuenta, "
        "esto es una respuesta automática, el usuario no te puede responder "
        "por el momento, pero será notificado de tus mensajes, gracias."
    ),
    "keywords": [],
    "reply_enabled": True,
    "replied_chats": {},
    "initial_test_done": False,
    "custom_answers": [],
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
    answers = base.get("custom_answers")
    if not isinstance(answers, list):
        answers = []
    clean_answers = []
    for item in answers:
        if not isinstance(item, dict):
            continue
        trigger = item.get("trigger")
        response = item.get("response")
        if not isinstance(trigger, str) or not isinstance(response, str):
            continue
        trigger = trigger.strip()
        response = response.strip()
        if trigger and response:
            clean_answers.append({"trigger": trigger, "response": response})
    base["custom_answers"] = clean_answers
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

# IDs de mensajes vistos en el chat privado de cada usuario (para vaciarlo al cancelar QR)
chat_message_ids = {}

def _track_chat_message(user_id, message_id):
    if user_id is None or message_id is None:
        return
    ids = chat_message_ids.setdefault(user_id, [])
    if message_id not in ids:
        ids.append(message_id)

def _untrack_chat_message(user_id, message_id):
    ids = chat_message_ids.get(user_id)
    if not ids:
        return
    if message_id in ids:
        ids.remove(message_id)
    if not ids:
        chat_message_ids.pop(user_id, None)

def get_private_user_id(update: Update):
    chat = update.effective_chat
    if chat is None or chat.type != "private":
        return None
    msg = getattr(update, "message", None)
    mid = getattr(msg, "message_id", None) if msg is not None else None
    _track_chat_message(chat.id, mid)
    return chat.id

# ---------- Gestión de clientes por usuario ----------
client = None
clients = {}
custom_answer_listener_clients = {}

def _ensure_custom_answer_handler(user_id, tg):
    if custom_answer_listener_clients.get(user_id) is tg:
        return
    add_handler = getattr(tg, "add_event_handler", None)
    if not callable(add_handler):
        return
    async def _handler(event):
        await _handle_custom_answer_event(user_id, tg, event)
    try:
        add_handler(_handler, events.NewMessage(incoming=True))
    except Exception as e:
        print(f"Fallo al activar respuestas personalizadas de {user_id}: {e}")
        return
    custom_answer_listener_clients[user_id] = tg

def session_file_for(user_id):
    return os.path.join(SESSION_DIR, f"{user_id}.session")

def load_user_session(user_id):
    path = session_file_for(user_id)
    if not os.path.isfile(path):
        return ""
    with open(path, "r", encoding="utf-8") as f:
        return f.read().strip()

def save_user_session(user_id, session_str):
    # No sobrescribir una sesión ya guardada (evita duplicados).
    if load_user_session(user_id):
        return False
    os.makedirs(SESSION_DIR, exist_ok=True)
    path = session_file_for(user_id)
    tmp = path + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        f.write(session_str)
    os.replace(tmp, path)
    return True

async def get_user_client(user_id):
    if user_id in clients:
        tg = clients[user_id]
        try:
            if hasattr(tg, "is_connected") and not tg.is_connected():
                await tg.connect()
        except Exception:
            pass
        _ensure_custom_answer_handler(user_id, tg)
        return tg
    if user_id == MY_CHAT_ID and client is not None:
        clients[MY_CHAT_ID] = client
        _ensure_custom_answer_handler(MY_CHAT_ID, client)
        return client
    session = load_user_session(user_id)
    if not session:
        return None
    tg = TelegramClient(StringSession(session), API_ID, API_HASH)
    try:
        await tg.connect()
        if not await tg.is_user_authorized():
            await tg.disconnect()
            return None
    except Exception as e:
        print(f"Fallo al conectar la sesión de {user_id}: {e}")
        try:
            await tg.disconnect()
        except Exception:
            pass
        return None
    clients[user_id] = tg
    _ensure_custom_answer_handler(user_id, tg)
    return tg

# Cliente principal (dueño)
if SESSION_STRING:
    client = TelegramClient(StringSession(SESSION_STRING), API_ID, API_HASH)
else:
    client = TelegramClient(SESSION_PATH, API_ID, API_HASH)
clients[MY_CHAT_ID] = client

bot_app = Application.builder().token(BOT_TOKEN).build()
waiting_for_keywords = set()
waiting_for_reply = set()
waiting_for_admin_message = set()
ADMIN_MESSAGE_DELAY = 0.3
custom_answer_states = {}
instruction_messages = {}
task_command_messages = {}
initial_test_running = set()
CUSTOM_ANSWER_DELAY = 2

# ---------- Conexión de cuentas de otros usuarios por QR / enlace ----------
QR_LOGIN_TIMEOUT = 300
TELEGRAM_WEB_URL = "https://web.telegram.org/"
qr_login_tasks = {}
# Mensajes del flujo QR (/start, bienvenida, etc.) que se borran al cancelar.
qr_command_messages = {}

def _qr_remember(user_id, message_id):
    if message_id is None:
        return
    ids = qr_command_messages.setdefault(user_id, [])
    if message_id not in ids:
        ids.append(message_id)

def make_qr_png(url):
    img = qrcode.make(url)
    buf = io.BytesIO()
    img.save(buf, format="PNG")
    return buf.getvalue()

async def _send_tracked(user_id, text, reply_markup=None):
    kwargs = {"chat_id": user_id, "text": text}
    if reply_markup is not None:
        kwargs["reply_markup"] = reply_markup
    sent = await bot_app.bot.send_message(**kwargs)
    _track_chat_message(user_id, getattr(sent, "message_id", None))
    return sent

async def _finish_qr_message(user_id, login_message, text, info_message=None):
    bot = bot_app.bot
    for msg in (info_message, login_message):
        if msg is not None:
            await _delete_chat_message(user_id, msg.message_id)
    if text:
        try:
            await _send_tracked(user_id, text)
        except Exception as e:
            print(f"Fallo al notificar a {user_id}: {e}")

async def qr_login_flow(user_id):
    bot = bot_app.bot
    tg = TelegramClient(StringSession(), API_ID, API_HASH)
    login_message = None
    info_message = None
    keep_client = False
    final_text = None
    try:
        await tg.connect()
        qr = await tg.qr_login()
        loop = asyncio.get_running_loop()
        deadline = loop.time() + QR_LOGIN_TIMEOUT
        info_text = (
            "💻 Si tienes una PC u otro teléfono con Telegram ya iniciado, abre este enlace:\n"
            f"{TELEGRAM_WEB_URL}\n\n"
            "Busca este chat del bot y verás el código QR. Luego, desde tu teléfono principal, "
            "ve primero a Ajustes → Dispositivos → Vincular dispositivo y escanea el código.\n\n"
            "📱 Si no tienes otro dispositivo, abre este chat en otra pantalla y escanea el QR de abajo."
        )
        info_message = await bot.send_message(chat_id=user_id, text=info_text)
        _track_chat_message(user_id, info_message.message_id)
        while True:
            remaining = deadline - loop.time()
            if remaining <= 0:
                raise asyncio.TimeoutError
            texto = (
                "🔐 Conecta tu cuenta de Telegram para activar la respuesta automática "
                "y el escaneo de palabras clave.\n\n"
                "1. Abre este chat en otra pantalla (Telegram Web o Telegram Desktop en una PC) "
                f"o entra a {TELEGRAM_WEB_URL}\n"
                "2. En tu teléfono principal ve a Ajustes → Dispositivos → Vincular dispositivo.\n"
                "3. Escanea este código QR.\n\n"
                "El código se renueva solo si caduca. Envía /cancelar para cancelar."
            )
            png = make_qr_png(qr.url)
            if login_message is None:
                login_message = await bot.send_photo(chat_id=user_id, photo=png, caption=texto)
                _track_chat_message(user_id, login_message.message_id)
            else:
                try:
                    await bot.edit_message_media(
                        chat_id=user_id,
                        message_id=login_message.message_id,
                        media=InputMediaPhoto(media=png, caption=texto),
                    )
                except Exception:
                    await _delete_chat_message(user_id, login_message.message_id)
                    login_message = await bot.send_photo(chat_id=user_id, photo=png, caption=texto)
                    _track_chat_message(user_id, login_message.message_id)
            expires = qr.expires
            if expires.tzinfo is None:
                expires = expires.replace(tzinfo=timezone.utc)
            expires_in = (expires - datetime.now(timezone.utc)).total_seconds()
            wait_timeout = max(1.0, min(remaining, expires_in))
            try:
                user = await qr.wait(timeout=wait_timeout)
                break
            except asyncio.TimeoutError:
                if loop.time() >= deadline:
                    raise
                await qr.recreate()

        if user is None or int(user.id) != int(user_id):
            final_text = (
                "❌ La cuenta confirmada no coincide con tu cuenta de Telegram. "
                "No se guardó ninguna sesión."
            )
            try:
                await tg.log_out()
            except Exception:
                pass
        else:
            session_str = tg.session.save()
            if not save_user_session(user_id, session_str):
                final_text = "ℹ️ Ya tenías una cuenta conectada. No se guardaron datos duplicados."
                try:
                    await tg.log_out()
                except Exception:
                    pass
            else:
                clients[user_id] = tg
                keep_client = True
                _ensure_custom_answer_handler(user_id, tg)
                final_text = (
                    "✅ Cuenta conectada correctamente. Ya puedes usar la respuesta automática "
                    "y el escaneo de palabras clave."
                )
    except asyncio.CancelledError:
        raise
    except SessionPasswordNeededError:
        final_text = (
            "❌ Tu cuenta tiene verificación en dos pasos (2FA). "
            "No se puede completar la conexión automática."
        )
    except asyncio.TimeoutError:
        final_text = "⌛ El tiempo para conectar la cuenta expiró. Envía /start para intentarlo de nuevo."
    except Exception as e:
        print(f"Fallo en el login QR de {user_id}: {e}")
        final_text = "❌ No se pudo conectar la cuenta. Intenta de nuevo con /start."
    finally:
        if not keep_client:
            try:
                await tg.disconnect()
            except Exception:
                pass
        await _finish_qr_message(user_id, login_message, final_text, info_message)
        qr_login_tasks.pop(user_id, None)
        qr_command_messages.pop(user_id, None)
        if keep_client and user_id != MY_CHAT_ID:
            asyncio.create_task(run_initial_test(user_id))

# ---------- 08:00: responder privados (por usuario) ----------
async def daily_private_task(user_id):
    cfg = load_config(user_id)
    if not cfg.get("reply_enabled", True):
        return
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
        entity = dialog.entity
        # No responder a bots, a mensajes guardados ni a cuentas de servicio.
        if getattr(entity, "bot", False) or getattr(entity, "is_self", False):
            continue
        try:
            msgs = await tg.get_messages(entity, limit=dialog.unread_count)
            real_msgs = [m for m in msgs if not _is_service_message(m)]
            if not real_msgs:
                continue
            oldest = real_msgs[-1]
            if oldest.out:
                continue
            if to_cuba_tz(oldest.date) > cutoff:
                continue

            chat_id = str(entity.id)
            if chat_id in replied_map:
                latest = await tg.get_messages(entity, limit=1)
                if not latest or _is_service_message(latest[0]) or latest[0].out:
                    continue

            await tg.send_message(entity, reply_text)
            added[chat_id] = now.isoformat()
            replied_map[chat_id] = added[chat_id]
            replied += 1
        except Exception as e:
            print(f"Fallo al responder {dialog.name}: {e}")

    if added:
        def _save_replied(current):
            current.setdefault("replied_chats", {}).update(added)
        update_user_config(user_id, _save_replied)
    try:
        await _send_tracked(user_id, f"✅ Respondidos {replied} chats.")
    except Exception as e:
        print(f"Fallo al notificar a {user_id}: {e}")

# ---------- 00:00: buscar parámetros en el día anterior (por usuario) ----------
async def keyword_daily_scan(user_id, end=None):
    cfg = load_config(user_id)
    kws = cfg.get("keywords", [])
    if not kws:
        return
    now = datetime.now(CUBA_TZ)
    if end is None:
        # Tarea programada (00:00): solo el día anterior completo.
        start = (now - timedelta(days=1)).replace(hour=0, minute=0, second=0, microsecond=0)
        end = now.replace(hour=0, minute=0, second=0, microsecond=0)
    else:
        # Prueba manual/automática: desde las 00:00 de hoy hasta la hora de ejecución.
        start = now.replace(hour=0, minute=0, second=0, microsecond=0)

    results = {k: [] for k in kws}
    tg = await get_user_client(user_id)
    if tg is None:
        return

    async for dialog in tg.iter_dialogs():
        if dialog.is_user:
            continue
        try:
            entity = dialog.entity
            username = getattr(entity, "username", None)
            # offset_date=end sin reverse: mensajes anteriores a las 00:00 de hoy,
            # del más reciente al más antiguo; se corta al llegar al inicio de ayer.
            async for msg in tg.iter_messages(entity, offset_date=end):
                if to_cuba_tz(msg.date) < start:
                    break
                if getattr(msg, "out", False):
                    continue
                if _is_service_message(msg):
                    continue
                if not msg.text:
                    continue
                text = msg.text.casefold()
                for kw in kws:
                    if str(kw).casefold() in text:
                        if username:
                            link = f"https://t.me/{username}/{msg.id}"
                        elif hasattr(entity, "megagroup") or hasattr(entity, "broadcast"):
                            link = f"https://t.me/c/{entity.id}/{msg.id}"
                        else:
                            # Grupos básicos: Telegram no permite enlaces a mensajes.
                            snippet = " ".join(msg.text.split())
                            if len(snippet) > 60:
                                snippet = snippet[:57] + "..."
                            link = f'{dialog.name} (mensaje {msg.id}): {snippet}'
                        results[kw].append(link)
        except Exception as e:
            print(f"Fallo al escanear {dialog.name}: {e}")

    bloques = []
    for kw in kws:
        if results[kw]:
            bloques.append((f'Resultados para "{kw}":', results[kw]))

    if not bloques:
        return

    completo = "\n\n".join(header + "\n" + "\n".join(links) for header, links in bloques)
    if len(completo) <= 4000:
        await _send_tracked(user_id, completo)
        return

    # Si hay muchísimos resultados, enviar por partes para no superar el límite de Telegram.
    for header, links in bloques:
        parte = header
        for link in links:
            if len(parte) + 1 + len(link) > 4000:
                await _send_tracked(user_id, parte)
                parte = header + " (continuación)"
            parte += "\n" + link
        await _send_tracked(user_id, parte)

# ---------- Prueba automática inicial (una vez por usuario no-admin) ----------
async def run_initial_test(user_id):
    if user_id == MY_CHAT_ID or user_id in initial_test_running:
        return
    cfg = load_config(user_id)
    if cfg.get("initial_test_done", False):
        return
    if not load_user_session(user_id) and user_id not in clients:
        return
    initial_test_running.add(user_id)
    try:
        tg = await get_user_client(user_id)
        if tg is None:
            return

        def _mark_done(current):
            current["initial_test_done"] = True

        update_user_config(user_id, _mark_done)
        run_at = datetime.now(CUBA_TZ)
        try:
            await daily_private_task(user_id)
            await keyword_daily_scan(user_id, end=run_at)
        except Exception as e:
            print(f"Fallo en la prueba inicial de {user_id}: {e}")
    finally:
        initial_test_running.discard(user_id)

# ---------- Respuestas automáticas personalizadas (/custom_answers) ----------
def _custom_answers_menu_text():
    return (
        "🗂️ Respuestas automáticas personalizadas por palabra clave (chat privado)\n\n"
        "Esto no es la respuesta automática por inactividad de las 08:00; "
        "esa se configura con /setreply.\n\n"
        "¿Qué quieres hacer?\n\n"
        "Selecciona una opción con los botones de abajo. /cancelar para salir."
    )

def _custom_answer_button_label(text, limit=55):
    label = " ".join(str(text).split()) or "(sin parámetro)"
    if len(label) > limit:
        label = label[: limit - 3] + "..."
    return label

def _custom_answers_menu_markup():
    return InlineKeyboardMarkup([
        [InlineKeyboardButton("➕ Añadir respuesta personalizada", callback_data="ca:add")],
        [InlineKeyboardButton("✏️ Editar respuesta personalizada", callback_data="ca:edit")],
        [InlineKeyboardButton("🗑️ Eliminar respuesta personalizada", callback_data="ca:delete")],
    ])

def _custom_answers_select_markup(action, answers):
    rows = []
    for idx, item in enumerate(answers):
        label = _custom_answer_button_label(item.get("trigger", ""))
        rows.append([InlineKeyboardButton(label, callback_data=f"ca:{action}:{idx}")])
    return InlineKeyboardMarkup(rows)

async def _edit_custom_guide(user_id, text, reply_markup=None):
    markup = reply_markup if reply_markup is not None else InlineKeyboardMarkup([])
    guide = instruction_messages.get(user_id)
    if guide is not None:
        bot = getattr(bot_app, "bot", None)
        edit = getattr(bot, "edit_message_text", None)
        if callable(edit):
            try:
                await edit(
                    chat_id=user_id,
                    message_id=guide.message_id,
                    text=text,
                    reply_markup=markup,
                )
                return guide
            except Exception as e:
                print(f"No se pudo actualizar el mensaje guía de {user_id}: {e}")
    sent = await _send_tracked(user_id, text, reply_markup=markup)
    instruction_messages[user_id] = sent
    return sent

def _format_custom_answers_index(answers):
    return "\n".join(
        f"{i}. {item.get('trigger', '')}" for i, item in enumerate(answers, 1)
    )

def _format_custom_answers_config(answers):
    if not answers:
        return "ninguna"
    lineas = []
    for item in answers[:20]:
        trigger = " ".join(str(item.get("trigger", "")).split())
        response = " ".join(str(item.get("response", "")).split())
        if len(trigger) > 80:
            trigger = trigger[:77] + "..."
        if len(response) > 80:
            response = response[:77] + "..."
        lineas.append(f"- {trigger} -> {response}")
    if len(answers) > 20:
        lineas.append(f"... y {len(answers) - 20} más")
    return "\n".join(lineas)

async def _ensure_custom_listeners_for_saved_users():
    uids = {MY_CHAT_ID}
    try:
        for uid in _load_users().keys():
            if str(uid).lstrip("-").isdigit():
                uids.add(int(uid))
    except Exception:
        pass
    try:
        for name in os.listdir(SESSION_DIR):
            if name.endswith(".session"):
                base = name[:-len(".session")]
                if base.lstrip("-").isdigit():
                    uids.add(int(base))
    except Exception:
        pass
    for uid in sorted(uids):
        try:
            tg = await get_user_client(uid)
            if tg is not None:
                _ensure_custom_answer_handler(uid, tg)
        except Exception as e:
            print(f"Fallo al iniciar respuestas personalizadas de {uid}: {e}")

async def _handle_custom_answer_event(user_id, tg, event):
    try:
        msg = getattr(event, "message", event)
        if getattr(msg, "out", False):
            return
        if _is_service_message(msg):
            return
        is_private = getattr(event, "is_private", None)
        if is_private is None:
            is_private = getattr(msg, "is_private", False)
        if not is_private:
            return

        chat = None
        get_chat = getattr(event, "get_chat", None)
        if callable(get_chat):
            try:
                chat = await get_chat()
            except Exception:
                chat = None
        if chat is None:
            chat = getattr(event, "chat", None)
        if chat is None:
            chat = getattr(msg, "chat", None)
        if chat is not None and (
            getattr(chat, "bot", False) or getattr(chat, "is_self", False)
        ):
            return
        sender = None
        get_sender = getattr(event, "get_sender", None)
        if callable(get_sender):
            try:
                sender = await get_sender()
            except Exception:
                sender = None
        if sender is None:
            sender = getattr(event, "sender", None) or getattr(msg, "sender", None)
        if sender is not None and (
            getattr(sender, "bot", False) or getattr(sender, "is_self", False)
        ):
            return
        if getattr(msg, "bot", False) or getattr(msg, "is_self", False):
            return

        text = (
            getattr(msg, "text", None)
            or getattr(msg, "message", None)
            or getattr(msg, "raw_text", None)
        )
        if not text:
            return

        cfg = load_config(user_id)
        answers = cfg.get("custom_answers", [])
        if not isinstance(answers, list) or not answers:
            return
        folded = str(text).casefold()
        response = None
        for item in answers:
            if not isinstance(item, dict):
                continue
            trigger = str(item.get("trigger", "")).strip()
            candidate = item.get("response", "")
            if trigger and candidate and trigger.casefold() in folded:
                response = candidate
                break
        if not response:
            return

        # Esperar 2 segundos antes de responder.
        await asyncio.sleep(CUSTOM_ANSWER_DELAY)

        chat_id = getattr(event, "chat_id", None)
        if chat_id is None and chat is not None:
            chat_id = getattr(chat, "id", None)
        if chat_id is None:
            chat_id = getattr(msg, "chat_id", None)
        if chat_id is None:
            return
        try:
            await tg.send_message(chat_id, response)
        except Exception as e:
            print(f"Fallo al enviar respuesta personalizada de {user_id}: {e}")
            return

        # Evitar que la respuesta genérica de las 08:00 duplique la respuesta.
        try:
            chat_key = str(chat_id)

            def _mark_replied(current):
                current.setdefault("replied_chats", {})[chat_key] = (
                    datetime.now(CUBA_TZ).isoformat()
                )

            update_user_config(user_id, _mark_replied)
        except Exception as e:
            print(f"Fallo al guardar respuesta personalizada de {user_id}: {e}")
    except Exception as e:
        print(f"Fallo en respuesta personalizada de {user_id}: {e}")

# ---------- Comandos ----------
async def _reply(update, text):
    msg = await update.message.reply_text(text)
    chat = getattr(update, "effective_chat", None)
    if chat is not None and getattr(chat, "type", None) == "private" and msg is not None:
        _track_chat_message(chat.id, getattr(msg, "message_id", None))
    return msg

async def _pending_login_guard(update, user_id):
    tarea = qr_login_tasks.get(user_id)
    if tarea is not None and not tarea.done():
        await _reply(update,
            "⏳ Primero completa la conexión de tu cuenta escaneando el código QR "
            "o envía /cancelar."
        )
        return True
    return False

async def _require_connected_guard(update, user_id):
    if user_id == MY_CHAT_ID:
        return False
    if load_user_session(user_id) or user_id in clients:
        return False
    await _reply(
        update,
        "❌ Debes conectar tu cuenta primero. Envía /start para conectar tu cuenta de Telegram.",
    )
    return True

async def _delete_chat_message(chat_id, message_id):
    if message_id is None:
        return False
    _untrack_chat_message(chat_id, message_id)
    bot = getattr(bot_app, "bot", None)
    if bot is None:
        return False
    try:
        await bot.delete_message(chat_id=chat_id, message_id=message_id)
        return True
    except Exception as e:
        print(f"No se pudo borrar el mensaje {message_id} del chat {chat_id}: {e}")
        return False

async def _delete_all_tracked_messages(user_id):
    ids = list(chat_message_ids.get(user_id, []))
    for mid in ids:
        await _delete_chat_message(user_id, mid)
    chat_message_ids.pop(user_id, None)

async def _delete_instruction_message(user_id):
    msg = instruction_messages.pop(user_id, None)
    if msg is None:
        return
    await _delete_chat_message(user_id, msg.message_id)

async def _set_instruction(update, user_id, text):
    await _delete_instruction_message(user_id)
    msg = await _reply(update, text)
    instruction_messages[user_id] = msg
    return msg

# ---------- Comandos solo para admin ----------
async def _connected_user_ids():
    connected = set()
    try:
        names = os.listdir(SESSION_DIR)
    except Exception:
        names = []
    for name in names:
        if not name.endswith(".session"):
            continue
        base = name[:-len(".session")]
        if not base.isdigit():
            continue
        uid = int(base)
        if uid == MY_CHAT_ID:
            continue
        if not load_user_session(uid):
            continue
        try:
            tg = await get_user_client(uid)
        except Exception as e:
            print(f"Fallo al comprobar la sesión de {uid}: {e}")
            continue
        if tg is None:
            continue
        check = getattr(tg, "is_user_authorized", None)
        if callable(check):
            try:
                if not await check():
                    continue
            except Exception as e:
                print(f"Fallo al verificar la autorización de {uid}: {e}")
                continue
        connected.add(uid)
    return sorted(connected)

def _admin_message_prompt(warning=None):
    lineas = ["📣 Enviar mensaje del admin", ""]
    if warning:
        lineas.extend([warning, ""])
    lineas.extend([
        "Envía el mensaje que se enviará a todos los usuarios conectados.",
        "- Puedes escribir varias líneas.",
        "- Envía /cancelar para salir.",
    ])
    return "\n".join(lineas)

async def _cancel_admin_message_flow(user_id):
    if user_id not in waiting_for_admin_message:
        return
    waiting_for_admin_message.discard(user_id)
    await _delete_instruction_message(user_id)
    await _delete_chat_message(user_id, task_command_messages.pop(user_id, None))

async def _handle_admin_message(update, user_id):
    await _delete_chat_message(user_id, getattr(update.message, "message_id", None))
    message_text = (getattr(update.message, "text", "") or "").strip()
    if not message_text:
        await _edit_custom_guide(
            user_id,
            _admin_message_prompt(
                "❌ El mensaje no puede estar vacío. Intenta de nuevo o /cancelar."
            ),
        )
        return
    waiting_for_admin_message.discard(user_id)
    recipients = await _connected_user_ids()
    outgoing = f"Mensaje del admin:\n{message_text}"
    total = len(recipients)
    for i, uid in enumerate(recipients):
        try:
            await bot_app.bot.send_message(chat_id=uid, text=outgoing)
        except Exception as e:
            print(f"Fallo al enviar el mensaje del admin a {uid}: {e}")
        if i < total - 1:
            await asyncio.sleep(ADMIN_MESSAGE_DELAY)
    await _delete_instruction_message(user_id)
    await _delete_chat_message(user_id, task_command_messages.pop(user_id, None))
    await _send_tracked(user_id, "✅ Envío completado.")

async def cmd_stats(update: Update, context: ContextTypes.DEFAULT_TYPE):
    user_id = get_private_user_id(update)
    if user_id is None:
        return
    await _cancel_admin_message_flow(user_id)
    if user_id != MY_CHAT_ID:
        await _reply(update, "❌ Solo el admin tiene acceso a este comando.")
        return
    uids = await _connected_user_ids()
    await _reply(update, f"👥 Usuarios conectados: {len(uids)}")

async def cmd_mensaje(update: Update, context: ContextTypes.DEFAULT_TYPE):
    user_id = get_private_user_id(update)
    if user_id is None:
        return
    await _cancel_admin_message_flow(user_id)
    if user_id != MY_CHAT_ID:
        await _reply(update, "❌ Solo el admin tiene acceso a este comando.")
        return
    waiting_for_keywords.discard(user_id)
    waiting_for_reply.discard(user_id)
    custom_answer_states.pop(user_id, None)
    await _delete_instruction_message(user_id)
    await _delete_chat_message(user_id, task_command_messages.pop(user_id, None))
    waiting_for_admin_message.add(user_id)
    msg = await _reply(update, _admin_message_prompt())
    instruction_messages[user_id] = msg
    task_command_messages[user_id] = getattr(update.message, "message_id", None)

async def cmd_test(update: Update, context: ContextTypes.DEFAULT_TYPE):
    user_id = get_private_user_id(update)
    if user_id is None:
        return
    await _cancel_admin_message_flow(user_id)
    if user_id != MY_CHAT_ID:
        await _reply(update, "❌ Solo el admin tiene acceso a este comando.")
        return
    await _reply(update, "🧪 Ejecutando prueba de todas las funciones...")
    run_at = datetime.now(CUBA_TZ)
    try:
        await daily_private_task(MY_CHAT_ID)
        await keyword_daily_scan(MY_CHAT_ID, end=run_at)
    except Exception as e:
        print(f"Fallo en la prueba manual del admin: {e}")
        await _reply(update, "❌ La prueba no se pudo completar del todo. Revisa los registros.")
        return
    await _reply(update, "✅ Prueba completada.")

async def cmd_start(update: Update, context: ContextTypes.DEFAULT_TYPE):
    user_id = get_private_user_id(update)
    if user_id is None:
        return
    await _cancel_admin_message_flow(user_id)
    get_user_config(user_id)
    comandos = [
        "/config - Ver tu configuración",
        "/setreply - Cambiar la respuesta automática por inactividad (08:00)",
        "/custom_answers - Configurar respuestas automáticas personalizadas por palabra clave (chat privado)",
        "/setkw - Configurar parámetros para notificación diaria",
        "/top10 - Ver top 10 chats privados sin leer",
        "/help - Ver un resumen de los comandos",
        "/cancelar - Cancelar lo que estés configurando",
    ]
    if user_id == MY_CHAT_ID:
        comandos.append("/test - Probar ahora todas las funciones")
        comandos.append("/stats - Ver cuántos usuarios tienen su cuenta conectada")
        comandos.append("/mensaje - Enviar un mensaje a todos los usuarios conectados")
    texto = (
        "Bienvenido a Lucas-bot\n\n"
        "Comandos disponibles:\n"
        + "\n".join(comandos)
    )
    start_msg_id = getattr(update.message, "message_id", None)
    welcome_msg = await _reply(update, texto)
    welcome_msg_id = getattr(welcome_msg, "message_id", None)
    if user_id == MY_CHAT_ID:
        return
    # Si ya tiene sesión guardada, no se inicia otro login ni se duplican datos.
    if load_user_session(user_id) or user_id in clients:
        asyncio.create_task(run_initial_test(user_id))
        return
    tarea = qr_login_tasks.get(user_id)
    if tarea is not None and not tarea.done():
        pending_msg = await _reply(update, 
            "⏳ Ya hay una conexión en curso en este chat. Revisa el mensaje anterior o envía /cancelar."
        )
        _qr_remember(user_id, start_msg_id)
        _qr_remember(user_id, welcome_msg_id)
        _qr_remember(user_id, getattr(pending_msg, "message_id", None))
        return
    waiting_for_keywords.discard(user_id)
    waiting_for_reply.discard(user_id)
    custom_answer_states.pop(user_id, None)
    await _delete_instruction_message(user_id)
    task_command_messages.pop(user_id, None)
    # Guardar explícitamente el /start y la bienvenida para borrarlos al cancelar el QR.
    qr_command_messages[user_id] = []
    _qr_remember(user_id, start_msg_id)
    _qr_remember(user_id, welcome_msg_id)
    qr_login_tasks[user_id] = asyncio.create_task(qr_login_flow(user_id))

async def cmd_top10(update: Update, context: ContextTypes.DEFAULT_TYPE):
    user_id = get_private_user_id(update)
    if user_id is None:
        return
    await _cancel_admin_message_flow(user_id)
    if await _pending_login_guard(update, user_id):
        return
    if await _require_connected_guard(update, user_id):
        return
    now = datetime.now(CUBA_TZ)
    cutoff = now - timedelta(days=30)
    unread = []
    tg = await get_user_client(user_id)
    if tg is None:
        await _reply(update, 
            "❌ Debes conectar tu cuenta primero. Envía /start para conectar tu cuenta de Telegram."
        )
        return
    async for dialog in tg.iter_dialogs():
        if not dialog.is_user or dialog.unread_count == 0:
            continue
        entity = dialog.entity
        if getattr(entity, "bot", False) or getattr(entity, "is_self", False):
            continue
        try:
            msgs = await tg.get_messages(entity, limit=dialog.unread_count)
            if not msgs or msgs[-1].out:
                continue
            oldest = msgs[-1]
            oldest_dt = to_cuba_tz(oldest.date)
            if oldest_dt < cutoff:
                continue
            unread.append((oldest_dt, dialog.name))
        except Exception as e:
            print(f"Fallo al revisar {dialog.name}: {e}")
    unread.sort(key=lambda x: x[0])
    if not unread:
        await _reply(update, "No hay chats privados sin leer (<30 días).")
        return
    lines = ["📋 Top 10 (más antiguo primero):"]
    for dt, name in unread[:10]:
        lines.append(f"- {name}: {dt.strftime('%Y-%m-%d %H:%M')}")
    await _reply(update, "\n".join(lines))

async def cmd_setkw(update: Update, context: ContextTypes.DEFAULT_TYPE):
    user_id = get_private_user_id(update)
    if user_id is None:
        return
    await _cancel_admin_message_flow(user_id)
    if await _pending_login_guard(update, user_id):
        return
    if await _require_connected_guard(update, user_id):
        return
    get_user_config(user_id)
    waiting_for_reply.discard(user_id)
    custom_answer_states.pop(user_id, None)
    waiting_for_keywords.add(user_id)
    await _delete_instruction_message(user_id)
    msg = await _reply(update, 
        "Envía la lista de parámetros separados por coma.\n"
        "- Máximo 5 parámetros.\n"
        "- Ejemplo: pizza, arroz blanco\n"
        "- Envía /cancelar para salir."
    )
    instruction_messages[user_id] = msg
    task_command_messages[user_id] = getattr(update.message, "message_id", None)

async def cmd_custom_answers(update: Update, context: ContextTypes.DEFAULT_TYPE):
    user_id = get_private_user_id(update)
    if user_id is None:
        return
    await _cancel_admin_message_flow(user_id)
    if await _pending_login_guard(update, user_id):
        return
    if await _require_connected_guard(update, user_id):
        return
    get_user_config(user_id)
    waiting_for_keywords.discard(user_id)
    waiting_for_reply.discard(user_id)
    await _delete_instruction_message(user_id)
    await _delete_chat_message(user_id, task_command_messages.pop(user_id, None))
    custom_answer_states[user_id] = {"step": "menu"}
    guide = await _send_tracked(
        user_id,
        _custom_answers_menu_text(),
        reply_markup=_custom_answers_menu_markup(),
    )
    instruction_messages[user_id] = guide
    task_command_messages[user_id] = getattr(update.message, "message_id", None)

def _find_custom_answer(answers, trigger):
    target = str(trigger).strip().casefold()
    for i, item in enumerate(answers):
        if not isinstance(item, dict):
            continue
        if str(item.get("trigger", "")).strip().casefold() == target:
            return i
    return None

def _custom_add_response_prompt(trigger):
    return (
        "➕ Añadir respuesta personalizada\n\n"
        f"Parámetro: {trigger}\n\n"
        "Envía la respuesta automática que se enviará cuando un mensaje privado contenga ese parámetro.\n"
        "- Envía /cancelar para salir."
    )

def _custom_edit_response_prompt(trigger, response):
    preview = " ".join(str(response).split())
    if len(preview) > 200:
        preview = preview[:197] + "..."
    return (
        "✏️ Editar respuesta personalizada\n\n"
        f"Parámetro: {trigger}\n"
        f"Respuesta actual: {preview}\n\n"
        "Envía la nueva respuesta. /cancelar para salir."
    )

async def _finish_custom_flow(user_id, confirmation):
    custom_answer_states.pop(user_id, None)
    await _delete_instruction_message(user_id)
    await _delete_chat_message(user_id, task_command_messages.pop(user_id, None))
    await _send_tracked(user_id, confirmation)

async def _answer_callback(query, text=None, show_alert=False):
    try:
        if text is None:
            await query.answer()
        else:
            await query.answer(text, show_alert=show_alert)
    except Exception:
        pass

async def _handle_custom_answer_message(update, user_id):
    state = custom_answer_states.get(user_id)
    if state is None:
        return
    # El mensaje del usuario se borra siempre; la interfaz solo conserva el mensaje guía.
    await _delete_chat_message(user_id, getattr(update.message, "message_id", None))
    raw = getattr(update.message, "text", "") or ""
    text = raw.strip()
    step = state.get("step")
    if not text:
        return
    # En los menús con botones, el texto escrito por el usuario no avanza el flujo.
    if step in ("menu", "edit_select", "delete_select"):
        return

    if step == "add_trigger":
        trigger = text
        if len(trigger) > 200:
            await _edit_custom_guide(
                user_id,
                "➕ Añadir respuesta personalizada\n\n"
                "❌ El parámetro es demasiado largo (máximo 200 caracteres). "
                "Intenta de nuevo o /cancelar.",
            )
            return
        answers = load_config(user_id).get("custom_answers", [])
        if _find_custom_answer(answers, trigger) is not None:
            await _edit_custom_guide(
                user_id,
                "➕ Añadir respuesta personalizada\n\n"
                f'❌ Ya existe una respuesta personalizada para "{trigger}".\n'
                "Usa la opción Editar (envía /custom_answers y elige ✏️ Editar) "
                "o envía otro parámetro.\n"
                "- Envía /cancelar para salir.",
            )
            return
        state["trigger"] = trigger
        state["step"] = "add_response"
        await _edit_custom_guide(user_id, _custom_add_response_prompt(trigger))
        return

    if step == "add_response":
        response = text
        trigger = str(state.get("trigger", "")).strip()
        if not trigger:
            await _finish_custom_flow(
                user_id,
                "❌ Se perdió el parámetro. Envía /custom_answers para empezar de nuevo.",
            )
            return
        if len(response) > 4000:
            await _edit_custom_guide(
                user_id,
                "➕ Añadir respuesta personalizada\n\n"
                f"Parámetro: {trigger}\n\n"
                "❌ La respuesta es demasiado larga (máximo 4000 caracteres). "
                "Intenta de nuevo o /cancelar.",
            )
            return

        def _add(current):
            current.setdefault("custom_answers", []).append(
                {"trigger": trigger, "response": response}
            )

        update_user_config(user_id, _add)
        await _finish_custom_flow(
            user_id, f'✅ Respuesta personalizada añadida para "{trigger}".'
        )
        return

    if step == "edit_response":
        response = text
        trigger = str(state.get("trigger", ""))
        if len(response) > 4000:
            await _edit_custom_guide(
                user_id,
                "✏️ Editar respuesta personalizada\n\n"
                f"Parámetro: {trigger}\n\n"
                "❌ La respuesta es demasiado larga (máximo 4000 caracteres). "
                "Intenta de nuevo o /cancelar.",
            )
            return
        cfg = load_config(user_id)
        answers = cfg.get("custom_answers", [])
        idx = _find_custom_answer(answers, trigger)
        if idx is None:
            await _finish_custom_flow(
                user_id,
                "❌ Ese parámetro ya no existe. Envía /custom_answers para empezar de nuevo.",
            )
            return
        answers[idx]["response"] = response
        cfg["custom_answers"] = answers
        save_config(cfg, user_id)
        await _finish_custom_flow(
            user_id, f'✅ Respuesta actualizada para "{trigger}".'
        )
        return

    await _finish_custom_flow(
        user_id,
        "❌ Ocurrió un error en la configuración. Envía /custom_answers para empezar de nuevo.",
    )

async def handle_custom_answer_callback(update: Update, context: ContextTypes.DEFAULT_TYPE):
    query = getattr(update, "callback_query", None)
    if query is None:
        return
    from_user = getattr(query, "from_user", None)
    user_id = getattr(from_user, "id", None)
    if user_id is None:
        await _answer_callback(query)
        return
    msg = getattr(query, "message", None)
    chat = getattr(msg, "chat", None)
    if (
        chat is None
        or getattr(chat, "type", None) != "private"
        or getattr(chat, "id", None) != user_id
    ):
        await _answer_callback(query)
        return

    data = getattr(query, "data", "") or ""
    state = custom_answer_states.get(user_id)
    guide = instruction_messages.get(user_id)
    if (
        not data.startswith("ca:")
        or state is None
        or guide is None
        or getattr(msg, "message_id", None) != getattr(guide, "message_id", None)
    ):
        await _answer_callback(query, "Esta opción ya no está disponible.", show_alert=True)
        return

    parts = data.split(":")
    action = parts[1] if len(parts) > 1 else ""
    arg = parts[2] if len(parts) > 2 else None
    step = state.get("step")
    cfg = load_config(user_id)
    answers = cfg.get("custom_answers", [])
    if not isinstance(answers, list):
        answers = []

    if action == "add" and arg is None and step == "menu":
        await _answer_callback(query)
        state["step"] = "add_trigger"
        state.pop("trigger", None)
        await _edit_custom_guide(
            user_id,
            "➕ Añadir respuesta personalizada\n\n"
            "Envía el parámetro: la cadena de texto que se buscará en los mensajes privados entrantes.\n"
            "- Envía /cancelar para salir.",
        )
        return

    if action == "edit" and arg is None and step == "menu":
        if not answers:
            await _answer_callback(query, "No hay respuestas personalizadas para editar.", show_alert=True)
            return
        await _answer_callback(query)
        state["step"] = "edit_select"
        state.pop("trigger", None)
        await _edit_custom_guide(
            user_id,
            "✏️ Editar respuesta personalizada\n\n"
            "Selecciona el parámetro que quieres editar con los botones de abajo. "
            "/cancelar para salir.",
            _custom_answers_select_markup("edit", answers),
        )
        return

    if action == "delete" and arg is None and step == "menu":
        if not answers:
            await _answer_callback(query, "No hay respuestas personalizadas para eliminar.", show_alert=True)
            return
        await _answer_callback(query)
        state["step"] = "delete_select"
        state.pop("trigger", None)
        await _edit_custom_guide(
            user_id,
            "🗑️ Eliminar respuesta personalizada\n\n"
            "Selecciona el parámetro que quieres eliminar con los botones de abajo. "
            "/cancelar para salir.",
            _custom_answers_select_markup("delete", answers),
        )
        return

    if action in ("edit", "delete") and arg is not None and step == f"{action}_select":
        if not arg.isdigit():
            await _answer_callback(query, "Esta opción ya no está disponible.", show_alert=True)
            return
        idx = int(arg)
        if idx < 0 or idx >= len(answers):
            await _answer_callback(query, "Ese parámetro ya no existe.", show_alert=True)
            state["step"] = "menu"
            state.pop("trigger", None)
            await _edit_custom_guide(
                user_id, _custom_answers_menu_text(), _custom_answers_menu_markup()
            )
            return
        if action == "edit":
            await _answer_callback(query)
            item = answers[idx]
            trigger = str(item.get("trigger", ""))
            state["trigger"] = trigger
            state["step"] = "edit_response"
            await _edit_custom_guide(
                user_id,
                _custom_edit_response_prompt(trigger, item.get("response", "")),
            )
            return
        removed = answers.pop(idx)
        cfg["custom_answers"] = answers
        save_config(cfg, user_id)
        await _answer_callback(query)
        await _finish_custom_flow(
            user_id, f'🗑️ Respuesta eliminada para "{removed.get("trigger", "")}".'
        )
        return

    await _answer_callback(query, "Esta opción ya no está disponible.", show_alert=True)

async def cmd_cancelar(update: Update, context: ContextTypes.DEFAULT_TYPE):
    user_id = get_private_user_id(update)
    if user_id is None:
        return
    await _delete_chat_message(user_id, getattr(update.message, "message_id", None))
    tarea = qr_login_tasks.get(user_id)
    qr_pending = tarea is not None and not tarea.done()
    if (
        user_id in waiting_for_keywords
        or user_id in waiting_for_reply
        or user_id in waiting_for_admin_message
        or user_id in custom_answer_states
        or qr_pending
    ):
        waiting_for_keywords.discard(user_id)
        waiting_for_reply.discard(user_id)
        waiting_for_admin_message.discard(user_id)
        custom_answer_states.pop(user_id, None)
        if qr_pending:
            # Cancelar el login QR vacía todo el chat.
            task_command_messages.pop(user_id, None)
            qr_cleanup_ids = list(qr_command_messages.get(user_id, []))
            qr_command_messages.pop(user_id, None)
            tarea.cancel()
            try:
                await tarea
            except asyncio.CancelledError:
                pass
            except Exception:
                pass
            # Borrar explícitamente /start y la bienvenida aunque no estén en el rastreo general.
            for mid in qr_cleanup_ids:
                await _delete_chat_message(user_id, mid)
            await _delete_all_tracked_messages(user_id)
        else:
            await _delete_instruction_message(user_id)
            await _delete_chat_message(user_id, task_command_messages.pop(user_id, None))

async def handle_keywords_message(update: Update, context: ContextTypes.DEFAULT_TYPE):
    user_id = get_private_user_id(update)
    if user_id is None:
        return
    if await _pending_login_guard(update, user_id):
        return
    if user_id in waiting_for_admin_message:
        await _handle_admin_message(update, user_id)
        return
    if user_id in custom_answer_states:
        await _handle_custom_answer_message(update, user_id)
        return
    if user_id in waiting_for_reply:
        new_text = update.message.text.strip()
        if not new_text:
            await _reply(update, "❌ El texto no puede estar vacío. Intenta de nuevo o /cancelar.")
            return
        cfg = load_config(user_id)
        cfg["auto_reply_text"] = new_text
        save_config(cfg, user_id)
        waiting_for_reply.discard(user_id)
        instruction_messages.pop(user_id, None)
        task_command_messages.pop(user_id, None)
        await _reply(update, "✅ Respuesta actualizada.")
        return
    if user_id not in waiting_for_keywords:
        return
    if update.message.text.startswith("/"):
        return
    raw = update.message.text
    parts = [p.strip() for p in raw.split(",") if p.strip()]
    if len(parts) > 5:
        await _reply(update, "❌ Máximo 5 parámetros. Intenta de nuevo o /cancelar.")
        return
    if not parts:
        await _reply(update, "❌ No hay parámetros válidos. Intenta de nuevo o /cancelar.")
        return
    cfg = load_config(user_id)
    cfg["keywords"] = parts
    save_config(cfg, user_id)
    waiting_for_keywords.discard(user_id)
    instruction_messages.pop(user_id, None)
    task_command_messages.pop(user_id, None)
    await _reply(update, "✅ Parámetros actualizados:\n" + "\n".join(f"- {p}" for p in parts))

async def cmd_setreply(update: Update, context: ContextTypes.DEFAULT_TYPE):
    user_id = get_private_user_id(update)
    if user_id is None:
        return
    await _cancel_admin_message_flow(user_id)
    if await _pending_login_guard(update, user_id):
        return
    if await _require_connected_guard(update, user_id):
        return
    get_user_config(user_id)
    custom_answer_states.pop(user_id, None)
    if context.args:
        waiting_for_reply.discard(user_id)
        waiting_for_keywords.discard(user_id)
        await _delete_instruction_message(user_id)
        task_command_messages.pop(user_id, None)
        cfg = load_config(user_id)
        cfg["auto_reply_text"] = " ".join(context.args)
        save_config(cfg, user_id)
        await _reply(update, "✅ Respuesta actualizada.")
        return
    waiting_for_keywords.discard(user_id)
    waiting_for_reply.add(user_id)
    await _delete_instruction_message(user_id)
    msg = await _reply(update, 
        "Envía el nuevo texto de la respuesta automática.\n"
        "- Envía /cancelar para salir."
    )
    instruction_messages[user_id] = msg
    task_command_messages[user_id] = getattr(update.message, "message_id", None)

async def cmd_config(update: Update, context: ContextTypes.DEFAULT_TYPE):
    user_id = get_private_user_id(update)
    if user_id is None:
        return
    await _cancel_admin_message_flow(user_id)
    if await _pending_login_guard(update, user_id):
        return
    if await _require_connected_guard(update, user_id):
        return
    cfg = load_config(user_id)
    kws = cfg.get("keywords", [])
    kw_txt = "\n".join(f"- {k}" for k in kws) if kws else "ninguno"
    answers = cfg.get("custom_answers", [])
    answers_txt = _format_custom_answers_config(answers)
    texto = (
        "⚙️ Tu configuración\n\n"
        f"Respuesta automática por inactividad (08:00):\n{cfg.get('auto_reply_text', '')}\n\n"
        "Respuestas automáticas personalizadas por palabra clave (chat privado):\n"
        f"{answers_txt}\n\n"
        f"Parámetros de búsqueda:\n{kw_txt}"
    )
    await _reply(update, texto)

def _help_text(user_id):
    lineas = [
        "📖 Ayuda de Lucas-bot",
        "",
        "/start - Iniciar el bot y conectar tu cuenta de Telegram.",
        "/help - Mostrar este resumen de los comandos.",
        "/config - Ver tu configuración actual.",
        "/setreply - Cambiar la respuesta automática por inactividad (08:00) que se envía a chats privados con mensajes sin leer de 5 días o más.",
        "/custom_answers - Añadir, editar o eliminar respuestas automáticas personalizadas por palabra clave en chats privados.",
        "/setkw - Configurar los parámetros que se buscarán en grupos y canales para la notificación diaria (máximo 5).",
        "/top10 - Ver los 10 chats privados con mensajes sin leer más antiguos (de los últimos 30 días).",
        "/cancelar - Cancelar la configuración actual.",
    ]
    if user_id == MY_CHAT_ID:
        lineas.append("/test - Probar ahora todas las funciones.")
        lineas.append("/stats - Ver cuántos usuarios tienen su cuenta conectada.")
        lineas.append("/mensaje - Enviar un mensaje a todos los usuarios conectados.")
    return "\n".join(lineas)

async def cmd_help(update: Update, context: ContextTypes.DEFAULT_TYPE):
    user_id = get_private_user_id(update)
    if user_id is None:
        return
    await _cancel_admin_message_flow(user_id)
    if await _pending_login_guard(update, user_id):
        return
    if await _require_connected_guard(update, user_id):
        return
    await _reply(update, _help_text(user_id))

bot_app.add_handler(CommandHandler("start", cmd_start))
bot_app.add_handler(CommandHandler("top10", cmd_top10))
bot_app.add_handler(CommandHandler("setkw", cmd_setkw))
bot_app.add_handler(CommandHandler("custom_answers", cmd_custom_answers))
bot_app.add_handler(CommandHandler("cancelar", cmd_cancelar))
bot_app.add_handler(CommandHandler("setreply", cmd_setreply))
bot_app.add_handler(CommandHandler("config", cmd_config))
bot_app.add_handler(CommandHandler("help", cmd_help))
bot_app.add_handler(CommandHandler("test", cmd_test))
bot_app.add_handler(CommandHandler("stats", cmd_stats))
bot_app.add_handler(CommandHandler("mensaje", cmd_mensaje))
bot_app.add_handler(CallbackQueryHandler(handle_custom_answer_callback, pattern=r"^ca:"))
bot_app.add_handler(MessageHandler(filters.TEXT & ~filters.COMMAND, handle_keywords_message))

async def configure_bot_commands(bot):
    from telegram import BotCommand, BotCommandScopeChat
    comandos_base = [
        ("config", "Ver tu configuración"),
        ("setreply", "Cambiar respuesta automática por inactividad (08:00)"),
        ("custom_answers", "Configurar respuestas personalizadas por palabra clave (chat privado)"),
        ("setkw", "Configurar parámetros para notificación diaria"),
        ("top10", "Ver top 10 chats privados sin leer"),
        ("help", "Ver un resumen de los comandos"),
    ]
    default_commands = [BotCommand(c, d) for c, d in comandos_base]
    await bot.set_my_commands(default_commands)
    admin_commands = default_commands + [
        BotCommand("test", "Probar ahora todas las funciones"),
        BotCommand("stats", "Ver cuántos usuarios tienen su cuenta conectada"),
        BotCommand("mensaje", "Enviar un mensaje a todos los usuarios conectados"),
    ]
    await bot.set_my_commands(admin_commands, scope=BotCommandScopeChat(chat_id=MY_CHAT_ID))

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
        users = _load_users()
        uids = [int(u) for u in users.keys() if str(u).lstrip("-").isdigit()]
        if MY_CHAT_ID not in uids:
            uids.append(MY_CHAT_ID)
        for uid in uids:
            try:
                if target == next_8:
                    await daily_private_task(uid)
                elif target == next_0:
                    await keyword_daily_scan(uid)
            except Exception as e:
                print(f"Fallo en la tarea programada de {uid}: {e}")

async def main():
    threading.Thread(target=run_health_server, daemon=True).start()
    if SESSION_STRING:
        await client.connect()
        if not await client.is_user_authorized():
            raise RuntimeError("La sesión de Telegram (TG_SESSION) no es válida o expiró.")
    else:
        await client.start(phone=PHONE)
    print("Telethon conectado.")
    await _ensure_custom_listeners_for_saved_users()
    cfg = load_config(MY_CHAT_ID)
    kw_txt = cfg.get("keywords", [])
    await bot_app.initialize()
    await bot_app.start()
    await bot_app.updater.start_polling()
    await configure_bot_commands(bot_app.bot)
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
