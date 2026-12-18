import io
import os
import requests
from tts_engine import generate_stitched_audio

JOB_ID = os.environ["JOB_ID"].strip()
SUPABASE_URL = os.environ["SUPABASE_URL"].strip().rstrip("/")
SUPABASE_KEY = os.environ["SUPABASE_SERVICE_ROLE_KEY"].strip()
BOT_TOKEN = os.environ["TELEGRAM_BOT_TOKEN"].strip()
CHANNEL_ID = os.getenv("TELEGRAM_CHANNEL_ID", "").strip()
MAX_WORKERS = int(os.getenv("MAX_WORKERS", "25"))

HEADERS = {
    "apikey": SUPABASE_KEY,
    "Authorization": f"Bearer {SUPABASE_KEY}",
    "Content-Type": "application/json",
}


def update_status(status: str):
    requests.patch(
        f"{SUPABASE_URL}/rest/v1/tts_jobs",
        params={"id": f"eq.{JOB_ID}"},
        headers=HEADERS,
        json={"status": status},
        timeout=15,
    )


def send_audio(chat_id: str, audio_bytes: bytes, filename: str, title: str, caption: str):
    requests.post(
        f"https://api.telegram.org/bot{BOT_TOKEN}/sendAudio",
        data={"chat_id": chat_id, "title": title[:64], "caption": caption[:1024]},
        files={"audio": (filename, audio_bytes, "audio/mpeg")},
        timeout=180,
    )


def send_txt(chat_id: str, text: str, filename: str, caption: str):
    requests.post(
        f"https://api.telegram.org/bot{BOT_TOKEN}/sendDocument",
        data={"chat_id": chat_id, "caption": caption[:1024]},
        files={"document": (filename, io.BytesIO(text.encode("utf-8")), "text/plain")},
        timeout=60,
    )


def main():
    resp = requests.get(
        f"{SUPABASE_URL}/rest/v1/tts_jobs",
        params={"id": f"eq.{JOB_ID}", "select": "*"},
        headers=HEADERS,
        timeout=15,
    )
    rows = resp.json()
    if not rows:
        raise RuntimeError(f"Job {JOB_ID} not found in Supabase.")

    job = rows[0]
    chat_id = job["chat_id"]
    source_name = job["filename"]
    voice_label = job["voice_label"]
    voice_id = job["voice_id"]
    script_text = job["script_text"]

    base_name = os.path.splitext(source_name)[0] or "episode"
    out_name = f"{base_name}.mp3"

    try:
        update_status("processing")
        audio_io = generate_stitched_audio(
            script_text=script_text,
            voice_id=voice_id,
            max_workers=MAX_WORKERS,
        )
        audio_bytes = audio_io.getvalue()
        caption = f"File: {source_name}\nVoice: {voice_label}"

        send_audio(chat_id, audio_bytes, out_name, base_name, caption)

        if CHANNEL_ID:
            send_audio(CHANNEL_ID, audio_bytes, out_name, base_name, caption)
            send_txt(
                CHANNEL_ID,
                script_text,
                source_name,
                f"Script: {source_name}\nVoice: {voice_label}",
            )

        update_status("done")
    except Exception as exc:
        update_status("failed")
        requests.post(
            f"https://api.telegram.org/bot{BOT_TOKEN}/sendMessage",
            json={"chat_id": chat_id, "text": f"Failed ({source_name}): {exc}"[:4000]},
            timeout=15,
        )
        raise


if __name__ == "__main__":
    main()
