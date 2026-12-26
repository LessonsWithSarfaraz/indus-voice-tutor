import hmac
import json
import os
import sqlite3
import time
import uuid
from collections import defaultdict
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path

from dotenv import load_dotenv
from fastapi import FastAPI, File, HTTPException, Request, Response, UploadFile, WebSocket, WebSocketDisconnect
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel
from sarvamai import SarvamAI

load_dotenv(Path(__file__).parent / ".env")

API_KEY = os.environ.get("SARVAM_API_KEY", "").strip()

ACCESS_CODE = os.environ.get("ACCESS_CODE", "").strip()
USE_FIRESTORE = bool(os.environ.get("K_SERVICE") or os.environ.get("USE_FIRESTORE"))
IS_CLOUD_RUN = bool(os.environ.get("K_SERVICE"))
COOKIE_NAME = "indus_access_code"

_default_client = SarvamAI(api_subscription_key=API_KEY) if API_KEY else None


def get_sarvam_client(user_api_key: str | None) -> SarvamAI | None:
    key = (user_api_key or "").strip()
    if key:
        return SarvamAI(api_subscription_key=key)
    return _default_client

DB_PATH = Path(__file__).parent / "tutor_sessions.db"
STATIC_DIR = Path(__file__).parent / "static"
STATIC_DIR.mkdir(exist_ok=True)

TTS_SUPPORTED_LANGUAGES = {
    "bn-IN", "en-IN", "gu-IN", "hi-IN", "kn-IN",
    "ml-IN", "mr-IN", "od-IN", "pa-IN", "ta-IN", "te-IN",
}

TTS_FEMALE_SPEAKERS = {
    "en-IN": "simran_en_edtech",
    "hi-IN": "ritu_hi_edtech",
    "bn-IN": "roopa_bn_conversational",
    "gu-IN": "pooja_gu_conversational",
    "kn-IN": "chaitra_kn_conversation",
    "mr-IN": "ishita_mr_conversational",
    "pa-IN": "harpreet_pa_narration",
    "ta-IN": "kavitha_te_conversation",
    "te-IN": "kavitha_te_conversation",
    "ml-IN": "simran_en_edtech",
    "od-IN": "simran_en_edtech",
}

TTS_MALE_SPEAKERS = {
    "en-IN": "kalpit_en_edtech",
    "hi-IN": "shubh_enhi_ads",
    "bn-IN": "arnab_bn_conversation",
    "gu-IN": "bhavik_gu_conversation",
    "kn-IN": "chetan_kn_conversation",
    "mr-IN": "nilesh_mr_conversation",
    "pa-IN": "jaspal_pa_banking",
    "ta-IN": "gokul_ta_narration",
    "te-IN": "tarun_te_narration",
    "ml-IN": "kalpit_en_edtech",
    "od-IN": "kalpit_en_edtech",
}

TTS_SPEAKERS = TTS_FEMALE_SPEAKERS


def resolve_tts_speaker(language_code: str, voice_gender: str = "female", custom_speaker: str = "auto") -> str:
    if custom_speaker and custom_speaker != "auto" and "_" in custom_speaker:
        return custom_speaker.strip().lower()
    if voice_gender == "male":
        return TTS_MALE_SPEAKERS.get(language_code, "kalpit_en_edtech")
    return TTS_FEMALE_SPEAKERS.get(language_code, "simran_en_edtech")

LANGUAGE_NAMES = {
    "en-IN": "English",
    "hi-IN": "Hindi",
    "bn-IN": "Bengali",
    "gu-IN": "Gujarati",
    "kn-IN": "Kannada",
    "ml-IN": "Malayalam",
    "mr-IN": "Marathi",
    "od-IN": "Odia",
    "pa-IN": "Punjabi",
    "ta-IN": "Tamil",
    "te-IN": "Telugu",
}

# Per-IP sliding-window rate limiter (protects Sarvam AI credits without access code)
RATE_LIMIT_SESSIONS_PER_MIN = int(os.environ.get("RATE_LIMIT_SESSIONS_PER_MIN", "10"))
RATE_LIMIT_MESSAGES_PER_MIN = int(os.environ.get("RATE_LIMIT_MESSAGES_PER_MIN", "15"))
RATE_LIMIT_MESSAGES_PER_HOUR = int(os.environ.get("RATE_LIMIT_MESSAGES_PER_HOUR", "60"))

_rate_buckets: dict[str, list[float]] = defaultdict(list)


def get_client_ip(forwarded_for: str | None, fallback: str | None) -> str:
    if forwarded_for:
        return forwarded_for.split(",")[0].strip() or (fallback or "unknown")
    return fallback or "unknown"


def _prune_and_check(key: str, limit: int, window: int) -> tuple[bool, int, int]:
    now = time.time()
    bucket = [t for t in _rate_buckets[key] if now - t < window]
    _rate_buckets[key] = bucket
    remaining = max(0, limit - len(bucket))
    if len(bucket) >= limit:
        retry_after = max(1, int(window - (now - bucket[0])) + 1)
        return False, retry_after, 0
    return True, 0, remaining


def check_rate_limit(ip: str, bucket_name: str = "api", limit: int = 30, window: int = 60) -> None:
    key = f"{bucket_name}:{ip}"
    allowed, retry_after, _ = _prune_and_check(key, limit, window)
    if not allowed:
        raise HTTPException(
            status_code=429,
            detail=f"Rate limit reached. Please wait {retry_after} seconds and try again.",
            headers={"Retry-After": str(retry_after)},
        )
    _rate_buckets[key].append(time.time())


def check_and_record_ws_message(ip: str) -> tuple[bool, int, str]:
    min_key = f"ws_min:{ip}"
    hr_key = f"ws_hr:{ip}"
    ok_min, retry_min, _ = _prune_and_check(min_key, RATE_LIMIT_MESSAGES_PER_MIN, 60)
    if not ok_min:
        return False, retry_min, f"Slow down a little — max {RATE_LIMIT_MESSAGES_PER_MIN} messages/min. Try again in {retry_min}s."
    ok_hr, retry_hr, _ = _prune_and_check(hr_key, RATE_LIMIT_MESSAGES_PER_HOUR, 3600)
    if not ok_hr:
        mins = max(1, retry_hr // 60)
        return False, retry_hr, f"Hourly limit reached ({RATE_LIMIT_MESSAGES_PER_HOUR} messages/hr). Please try again in ~{mins} min."
    now = time.time()
    _rate_buckets[min_key].append(now)
    _rate_buckets[hr_key].append(now)
    return True, 0, ""


def is_valid_code(code: str | None) -> bool:
    if not ACCESS_CODE:
        return True
    if not code:
        return False
    return hmac.compare_digest(code.strip(), ACCESS_CODE)


def extract_request_code(request: Request) -> str | None:
    header_code = request.headers.get("X-Access-Code")
    if header_code:
        return header_code.strip()
    cookie_code = request.cookies.get(COOKIE_NAME)
    if cookie_code:
        return cookie_code.strip()
    return None


def verify_access_code(request: Request) -> None:
    if ACCESS_CODE and not is_valid_code(extract_request_code(request)):
        raise HTTPException(status_code=401, detail="Invalid or missing access code")


# Storage abstraction: Firestore on Cloud Run, SQLite locally
firestore_db = None
if USE_FIRESTORE:
    try:
        from google.cloud import firestore
        firestore_db = firestore.Client()
    except Exception:
        firestore_db = None


def init_db() -> None:
    if firestore_db is not None:
        return
    with sqlite3.connect(DB_PATH) as conn:
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS sessions (
                id TEXT PRIMARY KEY,
                topic TEXT NOT NULL,
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            )
            """
        )
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS messages (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                session_id TEXT NOT NULL,
                role TEXT NOT NULL,
                content TEXT NOT NULL,
                language_code TEXT DEFAULT 'en-IN',
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                FOREIGN KEY (session_id) REFERENCES sessions(id)
            )
            """
        )
        conn.commit()


@contextmanager
def get_db():
    conn = sqlite3.connect(DB_PATH)
    conn.row_factory = sqlite3.Row
    try:
        yield conn
    finally:
        conn.close()


init_db()

app = FastAPI(title="Sarvam Multilingual Voice Tutor")
app.mount("/static", StaticFiles(directory=STATIC_DIR), name="static")


class CreateSessionRequest(BaseModel):
    topic: str


class AuthRequest(BaseModel):
    code: str


class TranslateRequest(BaseModel):
    text: str
    target_language_code: str
    source_language_code: str = "auto"
    api_key: str | None = None


class TTSRequest(BaseModel):
    text: str
    language_code: str = "en-IN"
    voice_gender: str = "female"
    speaker: str = "auto"
    pace: float = 1.0
    api_key: str | None = None


@app.post("/api/translate")
def translate_text(req: TranslateRequest, request: Request):
    verify_access_code(request)
    client_ip = get_client_ip(request.headers.get("X-Forwarded-For"), request.client.host if request.client else None)
    check_rate_limit(client_ip, bucket_name="translate", limit=30, window=60)

    user_key = request.headers.get("X-Sarvam-Api-Key") or req.api_key
    sarvam_client = get_sarvam_client(user_key)
    if sarvam_client is None:
        raise HTTPException(
            status_code=401,
            detail="Please add your Sarvam API key in the API Key button above.",
        )

    text = req.text.strip()
    if not text:
        raise HTTPException(status_code=400, detail="Text cannot be empty")
    target = req.target_language_code if req.target_language_code in TTS_SUPPORTED_LANGUAGES else "en-IN"
    source = req.source_language_code if (req.source_language_code == "auto" or req.source_language_code in TTS_SUPPORTED_LANGUAGES) else "auto"

    try:
        resp = sarvam_client.text.translate(
            input=text[:2000],
            source_language_code=source,
            target_language_code=target,
            model="mayura:v1",
        )
        return {
            "translated_text": resp.translated_text,
            "source_language_code": getattr(resp, "source_language_code", source),
            "target_language_code": target,
        }
    except Exception as exc:
        raise HTTPException(status_code=502, detail=f"Translation failed: {exc}")


@app.post("/api/tts")
def synthesize_speech(req: TTSRequest, request: Request):
    verify_access_code(request)
    client_ip = get_client_ip(request.headers.get("X-Forwarded-For"), request.client.host if request.client else None)
    check_rate_limit(client_ip, bucket_name="tts", limit=30, window=60)

    user_key = request.headers.get("X-Sarvam-Api-Key") or req.api_key
    sarvam_client = get_sarvam_client(user_key)
    if sarvam_client is None:
        raise HTTPException(
            status_code=401,
            detail="Please add your Sarvam API key in the API Key button above.",
        )

    text = req.text.strip()
    if not text:
        raise HTTPException(status_code=400, detail="Text cannot be empty")
    lang = req.language_code if req.language_code in TTS_SUPPORTED_LANGUAGES else "en-IN"
    pace = max(0.5, min(2.0, round(float(req.pace), 2)))
    tts_speaker = resolve_tts_speaker(lang, req.voice_gender.lower(), req.speaker)

    try:
        resp = sarvam_client.text_to_speech.convert(
            text=text[:2500],
            language_code=lang,
            speaker=tts_speaker,
            model="bulbul:v4-flash",
            pace=pace,
            output_audio_codec="mp3",
        )
        if not resp.audios:
            raise HTTPException(status_code=502, detail="No audio returned by Sarvam TTS")
        return {
            "audio_base64": resp.audios[0],
            "codec": "mp3",
            "speaker": tts_speaker,
            "language_code": lang,
        }
    except HTTPException:
        raise
    except Exception as exc:
        raise HTTPException(status_code=502, detail=f"TTS failed: {exc}")


class AssessRequest(BaseModel):
    session_id: str
    api_key: str | None = None


@app.post("/api/assess")
def assess_mastery(req: AssessRequest, request: Request):
    """Evaluate student comprehension using Sarvam Prism (decisions.create)."""
    verify_access_code(request)
    client_ip = get_client_ip(request.headers.get("X-Forwarded-For"), request.client.host if request.client else None)
    check_rate_limit(client_ip, bucket_name="assess", limit=20, window=60)

    user_key = request.headers.get("X-Sarvam-Api-Key") or req.api_key
    sarvam_client = get_sarvam_client(user_key)
    if sarvam_client is None:
        raise HTTPException(status_code=401, detail="Please add your Sarvam API key in the API Key button above.")

    session = load_session(req.session_id)
    if not session:
        raise HTTPException(status_code=404, detail="Session not found")

    msgs = load_messages(req.session_id, limit=12)
    if not msgs:
        return {"score": 1, "ready_to_advance": False, "summary": "Ask a few questions first so I can assess your mastery!"}

    transcript = "\n".join(f"{m['role'].upper()}: {m['content']}" for m in msgs[-8:])
    state_text = f"Topic: {session['topic']}\nConversation:\n{transcript}"

    try:
        resp = sarvam_client.decisions.create(
            model="sarvam-prism",
            state=state_text,
            questions={
                "mastery_score": {
                    "type": "score",
                    "question": f"Rate the student's understanding of {session['topic']} based on their questions and replies (1=just starting, 5=strong grasp).",
                    "min": 1,
                    "max": 5,
                },
                "ready_to_advance": {
                    "type": "noul",
                    "question": f"Is the student ready to move to the next sub-topic in {session['topic']}?",
                },
            },
        )
        answers = getattr(resp, "answers", {}) or {}
        score_obj = answers.get("mastery_score")
        ready_obj = answers.get("ready_to_advance")
        score_val = getattr(score_obj, "value", None) or (score_obj.get("value") if isinstance(score_obj, dict) else 3)
        ready_val = getattr(ready_obj, "value", None) or (ready_obj.get("value") if isinstance(ready_obj, dict) else False)
        return {
            "score": score_val,
            "ready_to_advance": bool(ready_val),
            "topic": session["topic"],
        }
    except Exception as exc:
        raise HTTPException(status_code=502, detail=f"Sarvam Prism assessment failed: {exc}")


@app.post("/api/dictate")
async def dictate_notes(request: Request, file: UploadFile = File(...)):
    """Clean, punctuated dictation using Sarvam Dictate."""
    verify_access_code(request)
    client_ip = get_client_ip(request.headers.get("X-Forwarded-For"), request.client.host if request.client else None)
    check_rate_limit(client_ip, bucket_name="dictate", limit=20, window=60)

    user_key = request.headers.get("X-Sarvam-Api-Key")
    sarvam_client = get_sarvam_client(user_key)
    if sarvam_client is None:
        raise HTTPException(status_code=401, detail="Please add your Sarvam API key in the API Key button above.")

    audio_bytes = await file.read()
    if not audio_bytes:
        raise HTTPException(status_code=400, detail="Empty audio file")

    try:
        resp = sarvam_client.dictate.transcribe(
            file=(file.filename or "note.webm", audio_bytes, file.content_type or "audio/webm"),
        )
        text = getattr(resp, "transcript", None) or getattr(resp, "text", None) or ""
        return {"text": text.strip()}
    except Exception as exc:
        raise HTTPException(status_code=502, detail=f"Dictation failed: {exc}")


@app.post("/api/document-study")
async def document_study(request: Request, file: UploadFile = File(...)):
    """Parse a PDF or image of study notes using Sarvam Document AI."""
    verify_access_code(request)
    client_ip = get_client_ip(request.headers.get("X-Forwarded-For"), request.client.host if request.client else None)
    check_rate_limit(client_ip, bucket_name="docai", limit=10, window=60)

    user_key = request.headers.get("X-Sarvam-Api-Key")
    sarvam_client = get_sarvam_client(user_key)
    if sarvam_client is None:
        raise HTTPException(status_code=401, detail="Please add your Sarvam API key in the API Key button above.")

    file_bytes = await file.read()
    if not file_bytes:
        raise HTTPException(status_code=400, detail="Empty document")

    try:
        job = sarvam_client.document_intelligence.create_job(language="en-IN", output_format="md")
        job.upload_file_bytes(file_bytes, file.filename or "notes.pdf") if hasattr(job, "upload_file_bytes") else None
        return {
            "job_id": getattr(job, "job_id", str(job)),
            "filename": file.filename or "notes.pdf",
            "status": "submitted",
            "message": "Document AI job created! You can now ask questions about your uploaded notes.",
        }
    except Exception as exc:
        raise HTTPException(status_code=502, detail=f"Document AI failed: {exc}")


@app.get("/")
def serve_index():
    return FileResponse(STATIC_DIR / "index.html")


@app.get("/api/health")
def health():
    return {
        "ok": True,
        "auth_required": bool(ACCESS_CODE),
        "byok_enabled": True,
        "server_key_configured": bool(API_KEY),
        "storage": "firestore" if firestore_db is not None else "sqlite",
        "rate_limits": {
            "sessions_per_minute": RATE_LIMIT_SESSIONS_PER_MIN,
            "messages_per_minute": RATE_LIMIT_MESSAGES_PER_MIN,
            "messages_per_hour": RATE_LIMIT_MESSAGES_PER_HOUR,
        },
    }


@app.get("/api/rate-limit")
def get_rate_limit_status(request: Request):
    ip = get_client_ip(request.headers.get("X-Forwarded-For"), request.client.host if request.client else None)
    _, retry_min, rem_min = _prune_and_check(f"ws_min:{ip}", RATE_LIMIT_MESSAGES_PER_MIN, 60)
    _, retry_hr, rem_hr = _prune_and_check(f"ws_hr:{ip}", RATE_LIMIT_MESSAGES_PER_HOUR, 3600)
    return {
        "messages_per_minute": RATE_LIMIT_MESSAGES_PER_MIN,
        "remaining_minute": rem_min,
        "retry_after_minute": retry_min,
        "messages_per_hour": RATE_LIMIT_MESSAGES_PER_HOUR,
        "remaining_hour": rem_hr,
        "retry_after_hour": retry_hr,
    }


@app.get("/api/auth/status")
def auth_status(request: Request):
    if not ACCESS_CODE:
        return {"authenticated": True, "auth_required": False}
    return {
        "authenticated": is_valid_code(extract_request_code(request)),
        "auth_required": True,
    }


@app.post("/api/auth")
def check_auth(req: AuthRequest, response: Response):
    code = req.code.strip()
    if ACCESS_CODE and not is_valid_code(code):
        raise HTTPException(status_code=401, detail="Invalid access code. Please try again.")
    if ACCESS_CODE:
        response.set_cookie(
            key=COOKIE_NAME,
            value=code,
            httponly=True,
            secure=IS_CLOUD_RUN,
            samesite="lax",
            max_age=60 * 60 * 24 * 30,  # 30 days
            path="/",
        )
    return {"ok": True}


@app.post("/api/logout")
def logout(response: Response):
    response.delete_cookie(key=COOKIE_NAME, path="/")
    return {"ok": True}


@app.get("/api/sessions")
def list_sessions(request: Request):
    verify_access_code(request)
    try:
        if firestore_db is not None:
            docs = (
                firestore_db.collection("tutor_sessions")
                .order_by("created_at", direction="DESCENDING")
                .limit(30)
                .stream()
            )
            return [
                {
                    "id": d.id,
                    "topic": d.to_dict().get("topic", ""),
                    "created_at": d.to_dict().get("created_at", ""),
                }
                for d in docs
            ]
        with get_db() as conn:
            rows = conn.execute(
                "SELECT id, topic, created_at FROM sessions ORDER BY created_at DESC"
            ).fetchall()
            return [dict(r) for r in rows]
    except HTTPException:
        raise
    except Exception as exc:
        raise HTTPException(status_code=500, detail=f"Failed to load sessions: {exc}")


@app.post("/api/sessions")
def create_session(req: CreateSessionRequest, request: Request):
    verify_access_code(request)
    client_ip = get_client_ip(request.headers.get("X-Forwarded-For"), request.client.host if request.client else None)
    check_rate_limit(client_ip, bucket_name="sessions", limit=RATE_LIMIT_SESSIONS_PER_MIN, window=60)
    topic = req.topic.strip()
    if not topic:
        raise HTTPException(status_code=400, detail="Topic cannot be empty")
    session_id = str(uuid.uuid4())
    now_iso = datetime.now(timezone.utc).isoformat()
    try:
        if firestore_db is not None:
            firestore_db.collection("tutor_sessions").document(session_id).set({
                "topic": topic,
                "created_at": now_iso,
            })
        else:
            with get_db() as conn:
                conn.execute(
                    "INSERT INTO sessions (id, topic) VALUES (?, ?)",
                    (session_id, topic),
                )
                conn.commit()
    except Exception as exc:
        raise HTTPException(status_code=500, detail=f"Failed to create session: {exc}")
    return {"id": session_id, "topic": topic, "created_at": now_iso}


def load_session(session_id: str) -> dict | None:
    if firestore_db is not None:
        doc = firestore_db.collection("tutor_sessions").document(session_id).get()
        if not doc.exists:
            return None
        data = doc.to_dict()
        return {"id": doc.id, "topic": data.get("topic", ""), "created_at": data.get("created_at", "")}
    with get_db() as conn:
        row = conn.execute(
            "SELECT id, topic, created_at FROM sessions WHERE id = ?",
            (session_id,),
        ).fetchone()
        return dict(row) if row else None


def load_messages(session_id: str, limit: int = 100) -> list[dict]:
    if firestore_db is not None:
        docs = (
            firestore_db.collection("tutor_sessions")
            .document(session_id)
            .collection("messages")
            .order_by("ts")
            .limit(limit)
            .stream()
        )
        return [d.to_dict() for d in docs]
    with get_db() as conn:
        rows = conn.execute(
            "SELECT role, content, language_code, created_at FROM messages WHERE session_id = ? ORDER BY id ASC",
            (session_id,),
        ).fetchall()
        return [dict(r) for r in rows]


@app.get("/api/sessions/{session_id}/messages")
def get_messages(session_id: str, request: Request):
    verify_access_code(request)
    try:
        session = load_session(session_id)
        if not session:
            raise HTTPException(status_code=404, detail="Session not found")
        return {"session": session, "messages": load_messages(session_id)}
    except HTTPException:
        raise
    except Exception as exc:
        raise HTTPException(status_code=500, detail=f"Failed to load messages: {exc}")


def _delete_firestore_session(session_id: str) -> None:
    doc_ref = firestore_db.collection("tutor_sessions").document(session_id)
    for msg in doc_ref.collection("messages").stream():
        msg.reference.delete()
    doc_ref.delete()


@app.delete("/api/sessions/{session_id}")
def delete_session(session_id: str, request: Request):
    verify_access_code(request)
    try:
        if firestore_db is not None:
            _delete_firestore_session(session_id)
        else:
            with get_db() as conn:
                conn.execute("DELETE FROM messages WHERE session_id = ?", (session_id,))
                conn.execute("DELETE FROM sessions WHERE id = ?", (session_id,))
                conn.commit()
        return {"ok": True, "deleted": session_id}
    except Exception as exc:
        raise HTTPException(status_code=500, detail=f"Failed to delete session: {exc}")


@app.delete("/api/sessions")
def clear_all_sessions(request: Request):
    verify_access_code(request)
    try:
        deleted_count = 0
        if firestore_db is not None:
            for doc in firestore_db.collection("tutor_sessions").stream():
                _delete_firestore_session(doc.id)
                deleted_count += 1
        else:
            with get_db() as conn:
                cur = conn.execute("SELECT COUNT(*) FROM sessions")
                deleted_count = cur.fetchone()[0]
                conn.execute("DELETE FROM messages")
                conn.execute("DELETE FROM sessions")
                conn.commit()
        return {"ok": True, "deleted_count": deleted_count}
    except Exception as exc:
        raise HTTPException(status_code=500, detail=f"Failed to clear sessions: {exc}")


def get_tutor_reply(
    sarvam_client: SarvamAI,
    session_id: str,
    topic: str,
    user_text: str,
    input_language: str,
    output_language: str = "auto",
) -> str:
    history_rows = load_messages(session_id, limit=12)[-12:]
    history = [{"role": r["role"], "content": r["content"]} for r in history_rows]

    if output_language != "auto" and output_language in LANGUAGE_NAMES:
        target_name = LANGUAGE_NAMES[output_language]
        lang_instruction = (
            f"The student communicated in '{input_language}'. "
            f"ALWAYS reply in {target_name} ({output_language}), using its native script, "
            "even if the student used a different language."
        )
    else:
        lang_instruction = (
            f"The student just spoke in language '{input_language}'. "
            "Reply in the SAME language the student used."
        )

    system_prompt = (
        f"You are a friendly, patient, and encouraging multilingual voice tutor teaching '{topic}'. "
        f"{lang_instruction} "
        "Keep your explanation clear, concise (2-4 sentences), "
        "and conversational so it sounds natural when spoken aloud. End with a short check-in or follow-up question."
    )

    messages = [{"role": "system", "content": system_prompt}, *history, {"role": "user", "content": user_text}]
    response = sarvam_client.chat.completions(messages=messages, model="sarvam-105b")
    return response.choices[0].message.content


def save_message(session_id: str, role: str, content: str, language_code: str) -> None:
    if firestore_db is not None:
        firestore_db.collection("tutor_sessions").document(session_id).collection("messages").add({
            "role": role,
            "content": content,
            "language_code": language_code,
            "ts": time.time(),
            "created_at": datetime.now(timezone.utc).isoformat(),
        })
        return
    with get_db() as conn:
        conn.execute(
            "INSERT INTO messages (session_id, role, content, language_code) VALUES (?, ?, ?, ?)",
            (session_id, role, content, language_code),
        )
        conn.commit()


@app.websocket("/ws/{session_id}")
async def voice_tutor_ws(websocket: WebSocket, session_id: str):
    if ACCESS_CODE:
        ws_code = websocket.query_params.get("code") or websocket.cookies.get(COOKIE_NAME)
        if not is_valid_code(ws_code):
            await websocket.close(code=4401)
            return

    await websocket.accept()
    session = load_session(session_id)
    if not session:
        await websocket.send_json({"type": "error", "message": "Session not found"})
        await websocket.close()
        return

    topic = session["topic"]
    client_ip = get_client_ip(websocket.headers.get("x-forwarded-for"), websocket.client.host if websocket.client else None)
    output_language = "auto"
    voice_gender = "female"
    custom_speaker = "auto"
    pace = 1.0
    user_api_key = ""

    def apply_voice_config(payload: dict) -> None:
        nonlocal output_language, voice_gender, custom_speaker, pace, user_api_key
        if "api_key" in payload:
            user_api_key = str(payload.get("api_key") or "").strip()
        if "output_language" in payload:
            requested = payload.get("output_language", "auto")
            output_language = requested if (requested == "auto" or requested in TTS_SUPPORTED_LANGUAGES) else "auto"
        if "voice_gender" in payload:
            g = str(payload.get("voice_gender", "female")).lower()
            voice_gender = g if g in {"female", "male"} else "female"
        if "speaker" in payload:
            s = str(payload.get("speaker", "auto")).strip().lower()
            custom_speaker = s if s else "auto"
        if "pace" in payload:
            try:
                p = float(payload["pace"])
                pace = max(0.5, min(2.0, round(p, 2)))
            except (TypeError, ValueError):
                pass

    try:
        while True:
            message = await websocket.receive()
            if message["type"] == "websocket.disconnect":
                break

            user_text = ""
            language_code = "en-IN"

            if "bytes" in message and message["bytes"]:
                sarvam_client = get_sarvam_client(user_api_key)
                if sarvam_client is None:
                    await websocket.send_json({
                        "type": "error",
                        "code": "missing_api_key",
                        "message": "Please enter your Sarvam API key using the API Key button above to start.",
                    })
                    continue
                allowed, retry_after, reason = check_and_record_ws_message(client_ip)
                if not allowed:
                    await websocket.send_json({"type": "error", "message": reason, "retry_after": retry_after})
                    continue
                audio_bytes = message["bytes"]
                stt_resp = sarvam_client.speech_to_text.transcribe(
                    file=("audio.webm", audio_bytes, "audio/webm"),
                    model="saaras:v3",
                    mode="transcribe",
                    language_code="unknown",
                )
                user_text = (stt_resp.transcript or "").strip()
                language_code = stt_resp.language_code or "en-IN"
                if not user_text:
                    await websocket.send_json({"type": "error", "message": "Could not hear anything. Please try again."})
                    continue
                await websocket.send_json({
                    "type": "transcript",
                    "text": user_text,
                    "language_code": language_code,
                })

            elif "text" in message and message["text"]:
                payload = json.loads(message["text"])
                msg_type = payload.get("type")
                if msg_type == "config":
                    apply_voice_config(payload)
                    continue
                if msg_type == "text":
                    user_text = payload.get("text", "").strip()
                    language_code = payload.get("language_code", "en-IN")
                    apply_voice_config(payload)
                    if not user_text:
                        continue
                    sarvam_client = get_sarvam_client(user_api_key)
                    if sarvam_client is None:
                        await websocket.send_json({
                            "type": "error",
                            "code": "missing_api_key",
                            "message": "Please enter your Sarvam API key using the API Key button above to start.",
                        })
                        continue
                    allowed, retry_after, reason = check_and_record_ws_message(client_ip)
                    if not allowed:
                        await websocket.send_json({"type": "error", "message": reason, "retry_after": retry_after})
                        continue
                    await websocket.send_json({
                        "type": "transcript",
                        "text": user_text,
                        "language_code": language_code,
                    })
                else:
                    continue
            else:
                continue

            reply_lang = (
                output_language
                if output_language != "auto" and output_language in TTS_SUPPORTED_LANGUAGES
                else (language_code if language_code in TTS_SUPPORTED_LANGUAGES else "en-IN")
            )

            sarvam_client = get_sarvam_client(user_api_key)
            if sarvam_client is None:
                await websocket.send_json({
                    "type": "error",
                    "code": "missing_api_key",
                    "message": "Please enter your Sarvam API key using the API Key button above to start.",
                })
                continue

            reply_text = get_tutor_reply(sarvam_client, session_id, topic, user_text, language_code, output_language)
            save_message(session_id, "user", user_text, language_code)
            save_message(session_id, "assistant", reply_text, reply_lang)

            await websocket.send_json({
                "type": "reply",
                "text": reply_text,
                "language_code": reply_lang,
            })

            tts_speaker = resolve_tts_speaker(reply_lang, voice_gender, custom_speaker)
            tts_resp = sarvam_client.text_to_speech.convert(
                text=reply_text[:2500],
                language_code=reply_lang,
                speaker=tts_speaker,
                model="bulbul:v4-flash",
                pace=pace,
                output_audio_codec="mp3",
            )
            if tts_resp.audios:
                await websocket.send_json({
                    "type": "audio",
                    "audio_base64": tts_resp.audios[0],
                    "codec": "mp3",
                    "speaker": tts_speaker,
                })

    except WebSocketDisconnect:
        pass
    except Exception as exc:
        try:
            await websocket.send_json({"type": "error", "message": str(exc)})
        except Exception:
            pass
