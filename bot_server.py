from datetime import datetime, timedelta, timezone
import os
import re
import threading
import time
import uuid
from typing import Dict, List, Optional, Set
from fastapi import FastAPI
import requests
from tts_engine import get_api_keys, mask_key, set_runtime_api_keys

app = FastAPI(title="Telegram TTS GitHub Auto-Worker Bot")

VOICES = {
    "tiger": {
        "label": "Tiger",
        "id": os.getenv("TIGER_VOICE_ID", "1810198292874f7692000ddd3c27b9c5").strip(),
    },
    "super_yoddha": {
        "label": "Super Yoddha",
        "id": os.getenv("SUPER_YODDHA_VOICE_ID", "cc206a530ca14a33a185af9e44332853").strip(),
    },
    "tiger_2": {
        "label": "Tiger 2",
        "id": os.getenv("TIGER_2_VOICE_ID", "66103274ee4f4a03820dd86b1d536be1").strip(),
    },
    "pankaj_jeena": {
        "label": "Pankaj Jeena",
        "id": os.getenv("PANKAJ_JEENA_VOICE_ID", "c84ee5f12da745588e25f37db58c4d14").strip(),
    },
    "arpit": {
        "label": "Arpit",
        "id": os.getenv("ARPIT_VOICE_ID", "66103274ee4f4a03820dd86b1d536be1").strip(),
    },
    "doctor": {
        "label": "Doctor",
        "id": os.getenv("DOCTOR_VOICE_ID", "c4fef8edbe7d4e068aeb7b7fbdd3cdf0").strip(),
    },
}

BOT_TOKEN = os.getenv("TELEGRAM_BOT_TOKEN", "").strip()
WORKERS_PER_KEY = max(1, int(os.getenv("WORKERS_PER_KEY", "5")))
MAX_CHARS_PER_CHUNK = 480

USER_VOICE_PREFS: Dict[str, str] = {}
PREFS_LOCK = threading.Lock()

PENDING_UPLOADS: Dict[str, dict] = {}
PENDING_LOCK = threading.Lock()
PENDING_TTL_SECONDS = 1800

_RUNTIME_ALLOWED_USERS: Set[str] = set()
_ALLOWED_USERS_LOCK = threading.Lock()

STARTED_LOCK = threading.Lock()
BOT_POLLER_STARTED = False
DISPATCHER_STARTED = False
DISPATCH_LOCK = threading.Lock()


def _get_owner_id() -> str:
    return (os.getenv("OWNER_ID") or "").strip()


def _supabase_config() -> tuple[str, str]:
    url = (os.getenv("SUPABASE_URL") or "").strip().rstrip("/")
    key = (
        os.getenv("SUPABASE_SERVICE_ROLE_KEY")
        or os.getenv("SUPABASE_KEY")
        or os.getenv("SUPABASE_ANON_KEY")
        or ""
    ).strip()
    return url, key


def _supabase_headers(key: str) -> dict:
    return {
        "apikey": key,
        "Authorization": f"Bearer {key}",
        "Content-Type": "application/json",
        "Prefer": "resolution=merge-duplicates",
    }


def _estimate_chunks(script_text: str) -> int:
    clean_len = len((script_text or "").strip())
    return max(1, (clean_len + MAX_CHARS_PER_CHUNK - 1) // MAX_CHARS_PER_CHUNK)


def _get_total_worker_budget() -> int:
    keys_count = len(get_api_keys())
    return max(1, keys_count * WORKERS_PER_KEY)


def _get_active_used_workers() -> int:
    url, key = _supabase_config()
    if not url or not key:
        return 0
    cutoff = (datetime.now(timezone.utc) - timedelta(minutes=20)).isoformat()
    try:
        resp = requests.get(
            f"{url}/rest/v1/tts_jobs",
            params={
                "select": "assigned_workers",
                "status": "in.(dispatched,processing)",
                "created_at": f"gte.{cutoff}",
            },
            headers=_supabase_headers(key),
            timeout=15,
        )
        if resp.status_code == 200:
            return sum(int(row.get("assigned_workers") or 0) for row in resp.json())
    except Exception:
        pass
    return 0


def _enqueue_job(chat_id: str, filename: str, voice_key: str, script_text: str) -> tuple[str, int]:
    voice_cfg = VOICES.get(voice_key)
    if not voice_cfg or not voice_cfg["id"]:
        raise ValueError("Invalid voice selected.")

    url, key = _supabase_config()
    if not url or not key:
        raise RuntimeError("Supabase env variables missing hain.")

    total_chunks = _estimate_chunks(script_text)
    sb_resp = requests.post(
        f"{url}/rest/v1/tts_jobs",
        headers={**_supabase_headers(key), "Prefer": "return=representation"},
        json={
            "chat_id": chat_id,
            "filename": filename,
            "voice_label": voice_cfg["label"],
            "voice_id": voice_cfg["id"],
            "script_text": script_text,
            "total_chunks": total_chunks,
            "assigned_workers": 0,
            "status": "pending",
        },
        timeout=15,
    )
    sb_resp.raise_for_status()
    job_id = sb_resp.json()[0]["id"]
    return job_id, total_chunks


def _dispatch_available_jobs() -> int:
    """Free workers ko auto-calculate karke pending episodes par same time assign karein."""
    if not DISPATCH_LOCK.acquire(blocking=False):
        return 0

    dispatched_count = 0
    try:
        url, key = _supabase_config()
        gh_token = os.getenv("GITHUB_TOKEN", "").strip()
        gh_repo = os.getenv("GITHUB_REPO", "").strip()
        gh_branch = os.getenv("GITHUB_BRANCH", "main").strip()
        if not url or not key or not gh_token or not gh_repo:
            return 0

        budget = _get_total_worker_budget()
        used_workers = _get_active_used_workers()
        free_workers = max(0, budget - used_workers)
        if free_workers <= 0:
            return 0

        resp = requests.get(
            f"{url}/rest/v1/tts_jobs",
            params={
                "select": "id,total_chunks",
                "status": "eq.pending",
                "order": "created_at.asc",
                "limit": "10",
            },
            headers=_supabase_headers(key),
            timeout=15,
        )
        if resp.status_code != 200:
            return 0

        for job in resp.json():
            if free_workers <= 0:
                break
            needed = max(1, int(job.get("total_chunks") or 25))
            assign = min(needed, free_workers)
            job_id = job["id"]

            requests.patch(
                f"{url}/rest/v1/tts_jobs",
                params={"id": f"eq.{job_id}"},
                headers=_supabase_headers(key),
                json={"status": "dispatched", "assigned_workers": assign},
                timeout=15,
            )

            gh_resp = requests.post(
                f"https://api.github.com/repos/{gh_repo}/actions/workflows/tts_worker.yml/dispatches",
                headers={
                    "Authorization": f"Bearer {gh_token}",
                    "Accept": "application/vnd.github+json",
                },
                json={
                    "ref": gh_branch,
                    "inputs": {"job_id": job_id, "workers": str(assign)},
                },
                timeout=15,
            )
            if gh_resp.status_code in (200, 204):
                free_workers -= assign
                dispatched_count += 1
            else:
                requests.patch(
                    f"{url}/rest/v1/tts_jobs",
                    params={"id": f"eq.{job_id}"},
                    headers=_supabase_headers(key),
                    json={"status": "pending", "assigned_workers": 0},
                    timeout=15,
                )
    finally:
        DISPATCH_LOCK.release()

    return dispatched_count


def _record_bot_user(user_obj: dict):
    uid = str(user_obj.get("id", "")).strip()
    url, key = _supabase_config()
    if not url or not key or not uid:
        return
    payload = [
        {
            "user_id": uid,
            "first_name": str(user_obj.get("first_name", ""))[:100],
            "username": str(user_obj.get("username", ""))[:100],
        }
    ]
    try:
        requests.post(
            f"{url}/rest/v1/bot_users",
            params={"on_conflict": "user_id"},
            headers=_supabase_headers(key),
            json=payload,
            timeout=10,
        )
    except Exception:
        pass


def _fetch_all_bot_users() -> Set[str]:
    users = set(_get_allowed_user_ids())
    url, key = _supabase_config()
    if not url or not key:
        return users
    try:
        resp = requests.get(
            f"{url}/rest/v1/bot_users",
            params={"select": "user_id"},
            headers=_supabase_headers(key),
            timeout=15,
        )
        if resp.status_code == 200:
            for row in resp.json():
                uid = str(row.get("user_id", "")).strip()
                if uid:
                    users.add(uid)
    except Exception:
        pass
    return users


def _fetch_supabase_users() -> Optional[Set[str]]:
    url, key = _supabase_config()
    if not url or not key:
        return None
    try:
        resp = requests.get(
            f"{url}/rest/v1/allowed_users",
            params={"select": "user_id"},
            headers=_supabase_headers(key),
            timeout=15,
        )
        if resp.status_code == 200:
            return {
                str(row.get("user_id", "")).strip()
                for row in resp.json()
                if str(row.get("user_id", "")).strip()
            }
    except Exception:
        pass
    return None


def _upsert_supabase_users(user_ids: List[str], added_by: str) -> bool:
    url, key = _supabase_config()
    if not url or not key or not user_ids:
        return False
    payload = [{"user_id": uid, "added_by": added_by} for uid in user_ids]
    try:
        resp = requests.post(
            f"{url}/rest/v1/allowed_users",
            params={"on_conflict": "user_id"},
            headers=_supabase_headers(key),
            json=payload,
            timeout=15,
        )
        return resp.status_code in (200, 201, 204)
    except Exception:
        return False


def _delete_supabase_user(user_id: str) -> bool:
    url, key = _supabase_config()
    if not url or not key or not user_id:
        return False
    try:
        resp = requests.delete(
            f"{url}/rest/v1/allowed_users",
            params={"user_id": f"eq.{user_id}"},
            headers=_supabase_headers(key),
            timeout=15,
        )
        return resp.status_code in (200, 204)
    except Exception:
        return False


def _env_allowed_user_ids() -> Set[str]:
    allowed: Set[str] = set()
    for env_name in ("ALLOWED_USER_IDS", "OWNER_ID"):
        raw = os.getenv(env_name, "")
        for part in re.split(r"[,\n;]+", raw):
            uid = part.strip()
            if uid:
                allowed.add(uid)
    return allowed


def _parse_user_ids(raw_text: str) -> List[str]:
    ids: List[str] = []
    for part in re.split(r"[,\s;]+", (raw_text or "").strip()):
        uid = part.strip()
        if uid and uid.isdigit() and uid not in ids:
            ids.append(uid)
    return ids


def _get_allowed_user_ids() -> Set[str]:
    owner_id = _get_owner_id()
    users: Set[str] = _env_allowed_user_ids()
    sb_users = _fetch_supabase_users()
    with _ALLOWED_USERS_LOCK:
        if sb_users is not None:
            _RUNTIME_ALLOWED_USERS.clear()
            _RUNTIME_ALLOWED_USERS.update(sb_users)
        users.update(_RUNTIME_ALLOWED_USERS)
    if owner_id:
        users.add(owner_id)
    return users


def _allow_users_runtime(user_ids: List[str], added_by: str = "") -> Set[str]:
    _upsert_supabase_users(user_ids, added_by=added_by)
    with _ALLOWED_USERS_LOCK:
        for uid in user_ids:
            _RUNTIME_ALLOWED_USERS.add(uid)
    return _get_allowed_user_ids()


def _remove_user_runtime(user_id: str) -> tuple[bool, Set[str]]:
    owner_id = _get_owner_id()
    clean_uid = (user_id or "").strip()
    if not clean_uid or (owner_id and clean_uid == owner_id):
        return False, _get_allowed_user_ids()
    _delete_supabase_user(clean_uid)
    with _ALLOWED_USERS_LOCK:
        was_in_runtime = clean_uid in _RUNTIME_ALLOWED_USERS
        _RUNTIME_ALLOWED_USERS.discard(clean_uid)
    still_in_env = clean_uid in _env_allowed_user_ids()
    return (was_in_runtime or True) and not still_in_env, _get_allowed_user_ids()


def _is_user_allowed(uid: Optional[str]) -> bool:
    allowed = _get_allowed_user_ids()
    clean_uid = (uid or "").strip()
    return bool(allowed and clean_uid and clean_uid in allowed)


def _is_owner(uid: Optional[str]) -> bool:
    owner_id = _get_owner_id()
    clean_uid = (uid or "").strip()
    return bool(owner_id and clean_uid and clean_uid == owner_id)


def _get_user_voice(uid: str) -> str:
    with PREFS_LOCK:
        voice_key = USER_VOICE_PREFS.get(uid, "tiger")
    return voice_key if voice_key in VOICES else "tiger"


def _set_user_voice(uid: str, voice_key: str) -> str:
    clean = (voice_key or "").strip().lower()
    if clean not in VOICES:
        raise ValueError(
            "Choose 'tiger', 'super_yoddha', 'tiger_2', 'pankaj_jeena', 'arpit', or 'doctor'."
        )
    with PREFS_LOCK:
        USER_VOICE_PREFS[uid] = clean
    return clean


def _cleanup_pending_uploads():
    now = time.time()
    with PENDING_LOCK:
        expired = [
            token
            for token, item in PENDING_UPLOADS.items()
            if now - item.get("created_at", now) > PENDING_TTL_SECONDS
        ]
        for token in expired:
            del PENDING_UPLOADS[token]


def _send_telegram_message(chat_id: str, text: str):
    if not BOT_TOKEN or not chat_id:
        return
    try:
        requests.post(
            f"https://api.telegram.org/bot{BOT_TOKEN}/sendMessage",
            json={"chat_id": chat_id, "text": text[:4000]},
            timeout=20,
        )
    except Exception:
        pass


def _broadcast_to_all_users(text: str) -> tuple[int, int]:
    users = sorted(_fetch_all_bot_users())
    sent = 0
    failed = 0
    for target_uid in users:
        if not BOT_TOKEN or not target_uid:
            failed += 1
            continue
        try:
            resp = requests.post(
                f"https://api.telegram.org/bot{BOT_TOKEN}/sendMessage",
                json={"chat_id": target_uid, "text": text[:4000]},
                timeout=15,
            )
            if resp.status_code == 200 and resp.json().get("ok"):
                sent += 1
            else:
                failed += 1
        except Exception:
            failed += 1
        time.sleep(0.05)
    return sent, failed


def _send_voice_choice_prompt(chat_id: str, token: str, filename: str, char_count: int):
    if not BOT_TOKEN or not chat_id:
        return
    try:
        requests.post(
            f"https://api.telegram.org/bot{BOT_TOKEN}/sendMessage",
            json={
                "chat_id": chat_id,
                "text": (
                    f"File: {filename} ({char_count} chars)\n"
                    "Is episode ke liye kaun si voice chahiye?"
                ),
                "reply_markup": {
                    "inline_keyboard": [
                        [
                            {"text": "Tiger", "callback_data": f"pickvoice|{token}|tiger"},
                            {"text": "Super Yoddha", "callback_data": f"pickvoice|{token}|super_yoddha"},
                        ],
                        [
                            {"text": "Tiger 2", "callback_data": f"pickvoice|{token}|tiger_2"},
                            {"text": "Pankaj Jeena", "callback_data": f"pickvoice|{token}|pankaj_jeena"},
                        ],
                        [
                            {"text": "Arpit", "callback_data": f"pickvoice|{token}|arpit"},
                            {"text": "Doctor", "callback_data": f"pickvoice|{token}|doctor"},
                        ],
                        [
                            {"text": "Queue All Pending (Current Voice)", "callback_data": f"queueall|{token}"},
                        ],
                    ]
                },
            },
            timeout=20,
        )
    except Exception:
        pass


def _answer_callback(callback_query_id: str, text: str):
    if not BOT_TOKEN or not callback_query_id:
        return
    try:
        requests.post(
            f"https://api.telegram.org/bot{BOT_TOKEN}/answerCallbackQuery",
            json={"callback_query_id": callback_query_id, "text": text[:200]},
            timeout=15,
        )
    except Exception:
        pass


def _edit_message_text(chat_id: str, message_id: int, text: str):
    if not BOT_TOKEN or not chat_id or not message_id:
        return
    try:
        requests.post(
            f"https://api.telegram.org/bot{BOT_TOKEN}/editMessageText",
            json={"chat_id": chat_id, "message_id": message_id, "text": text[:4000]},
            timeout=20,
        )
    except Exception:
        pass


def _handle_telegram_update(update: dict):
    _cleanup_pending_uploads()

    callback = update.get("callback_query")
    if callback:
        cb_id = str(callback.get("id", ""))
        from_user = callback.get("from", {})
        uid = str(from_user.get("id", ""))
        cb_msg = callback.get("message") or {}
        chat_id = str(cb_msg.get("chat", {}).get("id", ""))
        message_id = cb_msg.get("message_id")
        data = (callback.get("data") or "").strip()

        if uid:
            _record_bot_user(from_user)
        if not _is_user_allowed(uid):
            _answer_callback(cb_id, "Unauthorized user.")
            return

        parts = data.split("|")
        if len(parts) == 3 and parts[0] == "pickvoice":
            _, token, chosen_voice = parts
            with PENDING_LOCK:
                pending = PENDING_UPLOADS.pop(token, None)
            if not pending:
                _answer_callback(cb_id, "Prompt expire ya pehle hi bheja ja chuka hai.")
                return
            if pending.get("owner_uid") != uid:
                with PENDING_LOCK:
                    PENDING_UPLOADS[token] = pending
                _answer_callback(cb_id, "Sirf jisne file bheji hai wahi choose kar sakta hai.")
                return
            try:
                _set_user_voice(uid, chosen_voice)
                _, est_chunks = _enqueue_job(
                    chat_id=chat_id,
                    filename=pending["filename"],
                    voice_key=chosen_voice,
                    script_text=pending["text"],
                )
                _dispatch_available_jobs()
                _answer_callback(cb_id, f"Queued with {VOICES[chosen_voice]['label']}")
                _edit_message_text(
                    chat_id,
                    message_id,
                    f"Queued! (Auto-Worker Pool: {_get_total_worker_budget()} workers)\n"
                    f"File: {pending['filename']} (~{est_chunks} chunks)\n"
                    f"Voice: {VOICES[chosen_voice]['label']}\n"
                    "Free workers milte hi GitHub Actions par start ho jayega.",
                )
            except Exception as exc:
                _answer_callback(cb_id, "Queue error")
                _edit_message_text(chat_id, message_id, f"Error: {exc}")
            return

        if len(parts) == 2 and parts[0] == "queueall":
            _, token = parts
            chosen_voice = _get_user_voice(uid)
            queued = []
            with PENDING_LOCK:
                if token not in PENDING_UPLOADS:
                    _answer_callback(cb_id, "Prompt expire ya pehle hi queue ho chuka hai.")
                    return
                if PENDING_UPLOADS[token].get("owner_uid") != uid:
                    _answer_callback(cb_id, "Sirf file bhejne wala user queue kar sakta hai.")
                    return
                user_tokens = [k for k, v in PENDING_UPLOADS.items() if v.get("owner_uid") == uid]
                for t in user_tokens:
                    item = PENDING_UPLOADS.pop(t)
                    try:
                        _enqueue_job(
                            chat_id=chat_id,
                            filename=item["filename"],
                            voice_key=chosen_voice,
                            script_text=item["text"],
                        )
                        queued.append(item["filename"])
                    except Exception:
                        pass
            if not queued:
                _answer_callback(cb_id, "Koi pending file queue nahi ho saki.")
                return
            dispatched_now = _dispatch_available_jobs()
            _answer_callback(cb_id, f"{len(queued)} files queued")
            summary = "\n".join(f"- {name}" for name in queued[:10])
            _edit_message_text(
                chat_id,
                message_id,
                f"Queued {len(queued)} file(s) ({VOICES[chosen_voice]['label']}) | Started now: {dispatched_now}\n"
                f"Auto-Worker Budget: {_get_total_worker_budget()} workers\n{summary}",
            )
        return

    msg = update.get("message") or update.get("edited_message")
    if not msg:
        return

    chat_id = str(msg.get("chat", {}).get("id", ""))
    from_user = msg.get("from", {})
    uid = str(from_user.get("id", ""))

    if uid:
        _record_bot_user(from_user)
    if not _is_user_allowed(uid):
        _send_telegram_message(chat_id, "Unauthorized: Your User ID is not allowed.")
        return

    text = (msg.get("text") or "").strip()
    doc = msg.get("document")

    if text.startswith("/start") or text.startswith("/status"):
        voice_now = _get_user_voice(uid)
        keys_count = len(get_api_keys())
        budget = max(1, keys_count * WORKERS_PER_KEY)
        used = _get_active_used_workers()
        _send_telegram_message(
            chat_id,
            f"Bot Ready! (GitHub Auto-Worker Pool)\n"
            f"Default Voice: {voice_now}\n"
            f"API Keys: {keys_count} | Auto Budget: {budget} workers ({WORKERS_PER_KEY}/key)\n"
            f"Active Workers: {used} | Free: {max(0, budget - used)}\n\n"
            "Send .txt files—har file par voice choose karne ka option aayega.\n\n"
            "User Commands:\n"
            "/voice tiger | super_yoddha | tiger_2 | pankaj_jeena | arpit | doctor\n"
            "/status\n\n"
            "Owner Commands:\n"
            "/allowuser <id1,id2,...>\n"
            "/removeuser <id>\n"
            "/users\n"
            "/addkeys <k1,k2,...>\n"
            "/replacekeys <k1,k2,...>\n"
            "/keys\n"
            "/broadcast <message>",
        )
        return

    if text.startswith("/voice"):
        parts = text.split(maxsplit=1)
        if len(parts) < 2:
            _send_telegram_message(chat_id, f"Current voice: {_get_user_voice(uid)}")
            return
        try:
            chosen = _set_user_voice(uid, parts[1])
            _send_telegram_message(chat_id, f"Voice set to: {chosen}")
        except ValueError as exc:
            _send_telegram_message(chat_id, str(exc))
        return

    if text.startswith("/allowuser"):
        if not _is_owner(uid):
            _send_telegram_message(chat_id, "Only Owner ID can allow users.")
            return
        _, _, raw_ids = text.partition(" ")
        new_ids = _parse_user_ids(raw_ids)
        if not new_ids:
            _send_telegram_message(chat_id, "Usage: /allowuser 123456789, 987654321")
            return
        updated_users = _allow_users_runtime(new_ids, added_by=uid)
        _send_telegram_message(chat_id, f"Allowed {len(new_ids)} user ID(s).\nTotal: {len(updated_users)}")
        return

    if text.startswith("/removeuser"):
        if not _is_owner(uid):
            _send_telegram_message(chat_id, "Only Owner ID can remove users.")
            return
        parts = text.split(maxsplit=1)
        if len(parts) < 2 or not parts[1].strip().isdigit():
            _send_telegram_message(chat_id, "Usage: /removeuser 123456789")
            return
        target_uid = parts[1].strip()
        removed, updated_users = _remove_user_runtime(target_uid)
        if not removed:
            _send_telegram_message(chat_id, "User not removed (either Owner ID or not allowed).")
            return
        _send_telegram_message(chat_id, f"Removed {target_uid}.\nTotal: {len(updated_users)}")
        return

    if text.startswith("/users"):
        if not _is_owner(uid):
            _send_telegram_message(chat_id, "Only Owner ID can view allowed users.")
            return
        users_list = sorted(_get_allowed_user_ids())
        formatted = "\n".join(f"- {u}" for u in users_list) if users_list else "None"
        _send_telegram_message(chat_id, f"Allowed Users ({len(users_list)}):\n{formatted}")
        return

    if text.startswith("/addkeys") or text.startswith("/replacekeys"):
        if not _is_owner(uid):
            _send_telegram_message(chat_id, "Only Owner ID can manage API keys.")
            return
        cmd, _, raw_keys = text.partition(" ")
        if not raw_keys.strip():
            _send_telegram_message(chat_id, "Provide one or more API keys after command.")
            return
        mode = "replace" if cmd.startswith("/replacekeys") else "add"
        keys_now = set_runtime_api_keys(raw_keys, mode=mode, added_by=uid)
        _dispatch_available_jobs()
        _send_telegram_message(
            chat_id,
            f"Keys {mode}d. Active keys: {len(keys_now)}\n"
            f"New Auto-Worker Budget: {len(keys_now) * WORKERS_PER_KEY} workers",
        )
        return

    if text.startswith("/keys"):
        if not _is_owner(uid):
            _send_telegram_message(chat_id, "Only Owner ID can view keys.")
            return
        keys_now = get_api_keys()
        masked_list = ", ".join(mask_key(k) for k in keys_now[:15])
        _send_telegram_message(
            chat_id,
            f"Total active keys: {len(keys_now)} (Budget: {len(keys_now) * WORKERS_PER_KEY} workers)\n{masked_list}",
        )
        return

    if text.startswith("/broadcast"):
        if not _is_owner(uid):
            _send_telegram_message(chat_id, "Only Owner ID can broadcast.")
            return
        _, _, broadcast_msg = text.partition(" ")
        broadcast_msg = broadcast_msg.strip()
        if not broadcast_msg:
            _send_telegram_message(chat_id, "Usage: /broadcast Your message here")
            return
        sent, failed = _broadcast_to_all_users(broadcast_msg)
        _send_telegram_message(chat_id, f"Broadcast complete!\nSent: {sent} | Failed: {failed}")
        return

    if doc:
        file_name = doc.get("file_name") or "episode.txt"
        if not file_name.lower().endswith(".txt"):
            _send_telegram_message(chat_id, "Please send a .txt file.")
            return
        try:
            file_id = doc["file_id"]
            info_resp = requests.get(
                f"https://api.telegram.org/bot{BOT_TOKEN}/getFile",
                params={"file_id": file_id},
                timeout=20,
            ).json()
            if not info_resp.get("ok"):
                raise RuntimeError("Failed to get file info from Telegram.")
            file_path = info_resp["result"]["file_path"]
            content_resp = requests.get(
                f"https://api.telegram.org/file/bot{BOT_TOKEN}/{file_path}",
                timeout=30,
            )
            script_text = content_resp.content.decode("utf-8", errors="replace").strip()
            if not script_text:
                _send_telegram_message(chat_id, f"{file_name} is empty.")
                return
            token = uuid.uuid4().hex[:12]
            with PENDING_LOCK:
                PENDING_UPLOADS[token] = {
                    "owner_uid": uid,
                    "filename": file_name,
                    "text": script_text,
                    "created_at": time.time(),
                }
            _send_voice_choice_prompt(chat_id, token, file_name, len(script_text))
        except Exception as exc:
            _send_telegram_message(chat_id, f"Error for {file_name}: {exc}")


def _clear_webhook_if_any():
    if not BOT_TOKEN:
        return
    try:
        requests.post(
            f"https://api.telegram.org/bot{BOT_TOKEN}/deleteWebhook",
            params={"drop_pending_updates": False},
            timeout=15,
        )
    except Exception:
        pass


def _telegram_poller_loop():
    if not BOT_TOKEN:
        return
    _clear_webhook_if_any()
    offset = 0
    while True:
        try:
            resp = requests.get(
                f"https://api.telegram.org/bot{BOT_TOKEN}/getUpdates",
                params={"offset": offset, "timeout": 25},
                timeout=35,
            )
            if resp.status_code == 200:
                data = resp.json()
                if data.get("ok"):
                    for upd in data.get("result", []):
                        offset = upd["update_id"] + 1
                        _handle_telegram_update(upd)
            else:
                time.sleep(3)
        except Exception:
            time.sleep(3)


def _auto_dispatcher_loop():
    while True:
        try:
            _dispatch_available_jobs()
        except Exception:
            pass
        time.sleep(15)


def _ensure_background_services():
    global BOT_POLLER_STARTED, DISPATCHER_STARTED
    with STARTED_LOCK:
        if BOT_TOKEN and not BOT_POLLER_STARTED:
            threading.Thread(target=_telegram_poller_loop, daemon=True).start()
            BOT_POLLER_STARTED = True
        if not DISPATCHER_STARTED:
            threading.Thread(target=_auto_dispatcher_loop, daemon=True).start()
            DISPATCHER_STARTED = True


@app.on_event("startup")
def on_startup():
    _ensure_background_services()


@app.get("/")
def health():
    _ensure_background_services()
    keys_count = len(get_api_keys())
    return {
        "status": "ok",
        "mode": "github-actions-auto-pool",
        "active_keys": keys_count,
        "auto_worker_budget": keys_count * WORKERS_PER_KEY,
        "active_used_workers": _get_active_used_workers(),
    }
