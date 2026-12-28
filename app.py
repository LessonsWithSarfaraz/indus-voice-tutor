import hmac
import io
import json
import os
import re
import sqlite3
import time
import urllib.request
import uuid
import zipfile
from collections import defaultdict
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path

import httpx
from dotenv import load_dotenv
from fastapi import FastAPI, File, Form, HTTPException, Request, Response, UploadFile, WebSocket, WebSocketDisconnect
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

# Full 22 scheduled Indian languages + English (supported by Sarvam Translate & Document AI)
ALL_LANGUAGE_NAMES = {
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
    "as-IN": "Assamese",
    "brx-IN": "Bodo",
    "doi-IN": "Dogri",
    "kok-IN": "Konkani",
    "ks-IN": "Kashmiri",
    "mai-IN": "Maithili",
    "mni-IN": "Manipuri",
    "ne-IN": "Nepali",
    "sa-IN": "Sanskrit",
    "sat-IN": "Santali",
    "sd-IN": "Sindhi",
    "ur-IN": "Urdu",
}

# Core 11 languages supported by Mayura / Bulbul / Voice Tutor
LANGUAGE_NAMES = {k: ALL_LANGUAGE_NAMES[k] for k in sorted(TTS_SUPPORTED_LANGUAGES)}

# Document Translation API uses "or-IN" for Odia while other APIs use "od-IN"
def to_doc_translate_lang(code: str) -> str:
    return "or-IN" if code == "od-IN" else code


def from_doc_translate_lang(code: str) -> str:
    return "od-IN" if code == "or-IN" else code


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


def chunk_text(text: str, max_len: int = 1800) -> list[str]:
    """Split long study notes along paragraph/sentence boundaries for Sarvam Translate (2,000 char limit)."""
    text = text.strip()
    if len(text) <= max_len:
        return [text]
    chunks: list[str] = []
    paragraphs = re.split(r"\n{2,}", text)
    current = ""
    for para in paragraphs:
        para = para.strip()
        if not para:
            continue
        candidate = f"{current}\n\n{para}".strip() if current else para
        if len(candidate) <= max_len:
            current = candidate
            continue
        if current:
            chunks.append(current)
            current = ""
        if len(para) <= max_len:
            current = para
        else:
            sentences = re.split(r"(?<=[.!?।])\s+", para)
            for sent in sentences:
                sent_cand = f"{current} {sent}".strip() if current else sent
                if len(sent_cand) <= max_len:
                    current = sent_cand
                else:
                    if current:
                        chunks.append(current)
                    # Hard wrap if single sentence exceeds max_len
                    while len(sent) > max_len:
                        chunks.append(sent[:max_len])
                        sent = sent[max_len:]
                    current = sent
    if current:
        chunks.append(current)
    return chunks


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


def require_sarvam_client(request: Request, body_key: str | None = None) -> SarvamAI:
    user_key = request.headers.get("X-Sarvam-Api-Key") or body_key
    sarvam_client = get_sarvam_client(user_key)
    if sarvam_client is None:
        raise HTTPException(
            status_code=401,
            detail="Please add your Sarvam API key using the API Key button above.",
        )
    return sarvam_client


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
                notes TEXT DEFAULT '',
                notes_title TEXT DEFAULT '',
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            )
            """
        )
        # Safely migrate older local SQLite DBs missing notes columns
        cols = {row[1] for row in conn.execute("PRAGMA table_info(sessions)").fetchall()}
        if "notes" not in cols:
            conn.execute("ALTER TABLE sessions ADD COLUMN notes TEXT DEFAULT ''")
        if "notes_title" not in cols:
            conn.execute("ALTER TABLE sessions ADD COLUMN notes_title TEXT DEFAULT ''")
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

app = FastAPI(title="Indus Voice Tutor — Sarvam AI Study Suite")
app.mount("/static", StaticFiles(directory=STATIC_DIR), name="static")

MAX_UPLOAD_BYTES = 20 * 1024 * 1024  # 20 MB cap for Cloud Run uploads
DOC_AI_TERMINAL = {"completed", "partially_completed", "failed", "rejected"}


class CreateSessionRequest(BaseModel):
    topic: str
    notes: str = ""
    notes_title: str = ""


class SessionContextRequest(BaseModel):
    notes: str
    notes_title: str = "Study Notes"


class AuthRequest(BaseModel):
    code: str


class TranslateRequest(BaseModel):
    text: str
    target_language_code: str
    source_language_code: str = "auto"
    model: str = "mayura:v1"
    mode: str = "formal"
    output_script: str | None = None
    numerals_format: str = "international"
    api_key: str | None = None


class TransliterateRequest(BaseModel):
    text: str
    source_language_code: str = "auto"
    target_language_code: str = "en-IN"
    numerals_format: str = "international"
    api_key: str | None = None


class IdentifyLanguageRequest(BaseModel):
    text: str
    api_key: str | None = None


class TTSRequest(BaseModel):
    text: str
    language_code: str = "en-IN"
    voice_gender: str = "female"
    speaker: str = "auto"
    pace: float = 1.0
    api_key: str | None = None


class AssessRequest(BaseModel):
    session_id: str
    api_key: str | None = None


class DigitizeNotesRequest(BaseModel):
    text: str
    mode: str = "structured_notes"  # structured_notes | summary | flashcards | quiz
    language_code: str = "en-IN"
    title: str = ""
    api_key: str | None = None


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
        "sarvam_products": [
            "sarvam-105b",
            "saaras:v4",
            "bulbul:v4-flash",
            "mayura:v1",
            "sarvam-translate:v1",
            "sarvam-prism",
            "dictate",
            "doc-ai",
            "document-translation",
        ],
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
            max_age=60 * 60 * 24 * 30,
            path="/",
        )
    return {"ok": True}


@app.post("/api/logout")
def logout(response: Response):
    response.delete_cookie(key=COOKIE_NAME, path="/")
    return {"ok": True}


# ---------------------------------------------------------------------------
# Text Translation (Mayura + Sarvam Translate, auto-chunked), Transliterate, Identify
# ---------------------------------------------------------------------------

@app.post("/api/identify-language")
def identify_language(req: IdentifyLanguageRequest, request: Request):
    verify_access_code(request)
    client_ip = get_client_ip(request.headers.get("X-Forwarded-For"), request.client.host if request.client else None)
    check_rate_limit(client_ip, bucket_name="identify", limit=30, window=60)
    sarvam_client = require_sarvam_client(request, req.api_key)

    text = req.text.strip()
    if not text:
        raise HTTPException(status_code=400, detail="Text cannot be empty")
    try:
        resp = sarvam_client.text.identify_language(input=text[:1000])
        lang_code = getattr(resp, "language_code", "en-IN")
        return {
            "language_code": lang_code,
            "language_name": ALL_LANGUAGE_NAMES.get(lang_code, lang_code),
            "script_code": getattr(resp, "script_code", ""),
        }
    except Exception as exc:
        raise HTTPException(status_code=502, detail=f"Language identification failed: {exc}")


@app.post("/api/translate")
def translate_text(req: TranslateRequest, request: Request):
    """Translate short replies or long study notes with Mayura (11 langs + style/script) or Sarvam Translate (22 langs)."""
    verify_access_code(request)
    client_ip = get_client_ip(request.headers.get("X-Forwarded-For"), request.client.host if request.client else None)
    check_rate_limit(client_ip, bucket_name="translate", limit=30, window=60)
    sarvam_client = require_sarvam_client(request, req.api_key)

    text = req.text.strip()
    if not text:
        raise HTTPException(status_code=400, detail="Text cannot be empty")

    target = req.target_language_code if req.target_language_code in ALL_LANGUAGE_NAMES else "en-IN"
    source = req.source_language_code if (req.source_language_code == "auto" or req.source_language_code in ALL_LANGUAGE_NAMES) else "auto"

    # Auto-select sarvam-translate:v1 if target/source is outside Mayura's 11-language set
    use_model = req.model if req.model in {"mayura:v1", "sarvam-translate:v1"} else "mayura:v1"
    if target not in TTS_SUPPORTED_LANGUAGES or (source != "auto" and source not in TTS_SUPPORTED_LANGUAGES):
        use_model = "sarvam-translate:v1"
    if use_model == "sarvam-translate:v1" and source == "auto":
        # sarvam-translate:v1 benefits from an explicit source language
        try:
            detected = sarvam_client.text.identify_language(input=text[:500])
            source = getattr(detected, "language_code", "en-IN") or "en-IN"
        except Exception:
            source = "en-IN"

    max_chunk = 1800 if use_model == "sarvam-translate:v1" else 1800
    chunks = chunk_text(text[:10000], max_len=max_chunk)

    try:
        translated_parts: list[str] = []
        detected_src = source
        for chunk in chunks:
            kwargs: dict = {
                "input": chunk,
                "source_language_code": source,
                "target_language_code": target,
                "model": use_model,
            }
            if req.numerals_format in {"international", "native"}:
                kwargs["numerals_format"] = req.numerals_format
            if use_model == "mayura:v1":
                if req.mode in {"formal", "modern-colloquial", "classic-colloquial", "code-mixed"}:
                    kwargs["mode"] = req.mode
                if req.output_script in {"roman", "fully-native", "spoken-form-in-native"}:
                    kwargs["output_script"] = req.output_script
            resp = sarvam_client.text.translate(**kwargs)
            translated_parts.append(resp.translated_text)
            if getattr(resp, "source_language_code", None):
                detected_src = resp.source_language_code

        return {
            "translated_text": "\n\n".join(translated_parts),
            "source_language_code": detected_src,
            "target_language_code": target,
            "model": use_model,
            "chunks": len(chunks),
        }
    except Exception as exc:
        raise HTTPException(status_code=502, detail=f"Translation failed: {exc}")


@app.post("/api/transliterate")
def transliterate_text(req: TransliterateRequest, request: Request):
    verify_access_code(request)
    client_ip = get_client_ip(request.headers.get("X-Forwarded-For"), request.client.host if request.client else None)
    check_rate_limit(client_ip, bucket_name="transliterate", limit=30, window=60)
    sarvam_client = require_sarvam_client(request, req.api_key)

    text = req.text.strip()
    if not text:
        raise HTTPException(status_code=400, detail="Text cannot be empty")
    source = req.source_language_code if (req.source_language_code == "auto" or req.source_language_code in TTS_SUPPORTED_LANGUAGES) else "auto"
    target = req.target_language_code if req.target_language_code in TTS_SUPPORTED_LANGUAGES else "en-IN"
    try:
        chunks = chunk_text(text[:6000], max_len=950)
        parts = []
        for ch in chunks:
            resp = sarvam_client.text.transliterate(
                input=ch,
                source_language_code=source,
                target_language_code=target,
                numerals_format=req.numerals_format if req.numerals_format in {"international", "native"} else "international",
            )
            parts.append(resp.transliterated_text)
        return {
            "transliterated_text": "\n\n".join(parts),
            "source_language_code": source,
            "target_language_code": target,
        }
    except Exception as exc:
        raise HTTPException(status_code=502, detail=f"Transliteration failed: {exc}")


# ---------------------------------------------------------------------------
# Bulbul v4 Flash Text-to-Speech
# ---------------------------------------------------------------------------

@app.post("/api/tts")
def synthesize_speech(req: TTSRequest, request: Request):
    verify_access_code(request)
    client_ip = get_client_ip(request.headers.get("X-Forwarded-For"), request.client.host if request.client else None)
    check_rate_limit(client_ip, bucket_name="tts", limit=30, window=60)
    sarvam_client = require_sarvam_client(request, req.api_key)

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


# ---------------------------------------------------------------------------
# Sarvam Prism (System-1 Decisions API) — Calibrated Mastery Check
# ---------------------------------------------------------------------------

@app.post("/api/assess")
def assess_mastery(req: AssessRequest, request: Request):
    """Evaluate student comprehension using Sarvam Prism (decisions.create) with calibrated probabilities."""
    verify_access_code(request)
    client_ip = get_client_ip(request.headers.get("X-Forwarded-For"), request.client.host if request.client else None)
    check_rate_limit(client_ip, bucket_name="assess", limit=20, window=60)
    sarvam_client = require_sarvam_client(request, req.api_key)

    session = load_session(req.session_id)
    if not session:
        raise HTTPException(status_code=404, detail="Session not found")

    msgs = load_messages(req.session_id, limit=12)
    if not msgs:
        return {
            "score": 1.0,
            "level_label": "Just starting",
            "confidence": 0.0,
            "ready_to_advance": False,
            "ready_probability": 0.0,
            "next_step": "review_basics",
            "next_step_label": "Review core concepts",
            "legend": {"0": "Beginner", "1": "Developing", "2": "Proficient", "3": "Strong", "4": "Mastery"},
            "probabilities": {"0": 1.0, "1": 0.0, "2": 0.0, "3": 0.0, "4": 0.0},
            "topic": session["topic"],
            "summary": "Ask a few questions first so Sarvam Prism can evaluate your understanding!",
        }

    transcript = "\n".join(f"{m['role'].upper()}: {m['content']}" for m in msgs[-10:])
    notes_hint = f"\nReference Study Notes (excerpt):\n{session.get('notes', '')[:1200]}" if session.get("notes") else ""
    state_text = f"Topic: {session['topic']}{notes_hint}\n\nConversation:\n{transcript}"

    next_step_labels = {
        "review_basics": "Review the basics with a simpler analogy",
        "practice_example": "Work through a hands-on example",
        "quiz_me": "Take a quick 3-question check",
        "advance_topic": "Move on to the next sub-topic",
    }

    try:
        resp = sarvam_client.decisions.create(
            model="sarvam-prism",
            state=state_text,
            questions={
                "mastery": {
                    "type": "score",
                    "instructions": f"Rate the student's current understanding of '{session['topic']}' from this tutoring dialogue.",
                    "criteria": ["Beginner", "Developing", "Proficient", "Strong", "Mastery"],
                },
                "ready_to_advance": {
                    "type": "noul",
                    "instructions": f"Is the student ready to advance to the next sub-topic in '{session['topic']}'?",
                    "criteria": {
                        "true": "The student demonstrates clear understanding or asks follow-ups building on the concept.",
                        "false": "The student is still asking foundational definitions or has not demonstrated grasp yet.",
                    },
                },
                "next_step": {
                    "type": "choice",
                    "instructions": "Which single study action will help the student most right now?",
                    "criteria": next_step_labels,
                },
            },
        )
        answers = resp.answers or {}
        m_ans = answers["mastery"]
        r_ans = answers["ready_to_advance"]
        n_ans = answers["next_step"]

        # Prism score is 0..4 (for 5 criteria levels); convert to friendly 1.0..5.0 display score
        raw_score = float(getattr(m_ans, "score", 0.0))
        display_score = round(raw_score + 1.0, 2)
        level_idx = str(max(0, min(4, round(raw_score))))
        legend = dict(getattr(m_ans, "legend", {}) or {})
        probs = {k: round(float(v), 4) for k, v in (getattr(m_ans, "probabilities", {}) or {}).items()}
        ready_prob = round(float(getattr(r_ans, "noul", 0.0)), 4)
        choice_id = getattr(n_ans, "choice", "practice_example")
        choice_conf = round(float(getattr(n_ans, "confidence", 0.0)), 4)

        return {
            "score": display_score,
            "level_label": legend.get(level_idx, "Developing"),
            "confidence": round(float(getattr(m_ans, "confidence", 0.0)), 4),
            "ready_to_advance": ready_prob >= 0.55,
            "ready_probability": ready_prob,
            "next_step": choice_id,
            "next_step_label": next_step_labels.get(choice_id, choice_id),
            "next_step_confidence": choice_conf,
            "legend": legend,
            "probabilities": probs,
            "topic": session["topic"],
        }
    except Exception as exc:
        raise HTTPException(status_code=502, detail=f"Sarvam Prism assessment failed: {exc}")


# ---------------------------------------------------------------------------
# Sarvam Dictate — Voice-to-Clean-Digital-Notes
# ---------------------------------------------------------------------------

@app.post("/api/dictate")
async def dictate_notes(
    request: Request,
    file: UploadFile = File(...),
    language_code: str = Form("en-IN"),
    mode: str = Form("transcribe"),
    style_rules: str = Form("Convert to clean bulleted study notes."),
):
    """Turn spoken lecture audio or voice memos into polished digital study notes using Sarvam Dictate."""
    verify_access_code(request)
    client_ip = get_client_ip(request.headers.get("X-Forwarded-For"), request.client.host if request.client else None)
    check_rate_limit(client_ip, bucket_name="dictate", limit=20, window=60)
    sarvam_client = require_sarvam_client(request)

    audio_bytes = await file.read()
    if not audio_bytes:
        raise HTTPException(status_code=400, detail="Empty audio file")
    if len(audio_bytes) > MAX_UPLOAD_BYTES:
        raise HTTPException(status_code=413, detail="Audio file too large (max 20 MB)")

    kwargs: dict = {
        "file": (file.filename or "note.webm", audio_bytes, file.content_type or "audio/webm"),
    }
    if language_code and language_code != "auto":
        kwargs["language_code"] = language_code
    if mode in {"transcribe", "codemix", "translit"}:
        kwargs["mode"] = mode
    if style_rules.strip():
        kwargs["style"] = {"rules": style_rules.strip()[:500]}

    try:
        resp = sarvam_client.dictate.transcribe(**kwargs)
        clean_text = getattr(resp, "text", None) or getattr(resp, "transcript", None) or ""
        raw_transcript = getattr(resp, "transcript", None) or ""
        return {
            "text": clean_text.strip(),
            "transcript": raw_transcript.strip(),
            "language_code": getattr(resp, "language_code", language_code),
            "model": getattr(resp, "model", "dictate"),
        }
    except Exception as exc:
        raise HTTPException(status_code=502, detail=f"Dictation failed: {exc}")


# ---------------------------------------------------------------------------
# Sarvam Document AI (Sarvam Vision) — Parse Images & PDFs to Markdown
# ---------------------------------------------------------------------------

def _extract_markdown_from_doc_ai(sarvam_client: SarvamAI, job_id: str) -> str:
    dl = sarvam_client.doc_ai.get_download_url(job_id=job_id)
    dl_url = getattr(dl, "url", None)
    if not dl_url:
        return ""
    with urllib.request.urlopen(dl_url, timeout=45) as resp:
        zip_bytes = resp.read()
    with zipfile.ZipFile(io.BytesIO(zip_bytes)) as zf:
        md_names = sorted(n for n in zf.namelist() if n.endswith(".md"))
        if md_names:
            return "\n\n---\n\n".join(zf.read(n).decode("utf-8", errors="replace").strip() for n in md_names)
        # Fallback if HTML returned
        html_names = sorted(n for n in zf.namelist() if n.endswith(".html"))
        if html_names:
            return "\n\n".join(zf.read(n).decode("utf-8", errors="replace").strip() for n in html_names)
    return ""


@app.post("/api/doc-ai/parse")
async def doc_ai_parse_submit(
    request: Request,
    file: UploadFile = File(...),
    language: str = Form("en-IN"),
    content_type_hint: str = Form("mixed"),
    output_format: str = Form("md"),
):
    """Upload a PDF or image (printed, handwritten, or mixed) to Sarvam Document AI (Sarvam Vision)."""
    verify_access_code(request)
    client_ip = get_client_ip(request.headers.get("X-Forwarded-For"), request.client.host if request.client else None)
    check_rate_limit(client_ip, bucket_name="docai", limit=12, window=60)
    sarvam_client = require_sarvam_client(request)

    file_bytes = await file.read()
    if not file_bytes:
        raise HTTPException(status_code=400, detail="Uploaded file is empty")
    if len(file_bytes) > MAX_UPLOAD_BYTES:
        raise HTTPException(status_code=413, detail="File too large (max 20 MB)")

    filename = file.filename or "study_notes.png"
    mime = file.content_type or "application/octet-stream"
    ext = Path(filename).suffix.lower()
    if mime == "application/octet-stream":
        mime = {
            ".pdf": "application/pdf",
            ".png": "image/png",
            ".jpg": "image/jpeg",
            ".jpeg": "image/jpeg",
            ".webp": "image/webp",
        }.get(ext, "application/pdf")

    lang = language if language in ALL_LANGUAGE_NAMES else "en-IN"
    ctype = content_type_hint if content_type_hint in {"printed", "handwritten", "mixed"} else "mixed"
    out_fmt = output_format if output_format in {"md", "html", "json"} else "md"

    try:
        job = sarvam_client.doc_ai.parse(
            file=[(filename, file_bytes, mime)],
            language=lang,
            output_format=out_fmt,
            content_type=ctype,
            auto_orient=True,
        )
        return {
            "job_id": job.job_id,
            "status": job.status,
            "filename": filename,
            "language": lang,
            "content_type": ctype,
        }
    except Exception as exc:
        raise HTTPException(status_code=502, detail=f"Document AI submission failed: {exc}")


@app.get("/api/doc-ai/status/{job_id}")
def doc_ai_parse_status(job_id: str, request: Request):
    """Poll a Sarvam Document AI job and return extracted Markdown once completed."""
    verify_access_code(request)
    sarvam_client = require_sarvam_client(request)
    try:
        st = sarvam_client.doc_ai.get_status(job_id=job_id)
        payload: dict = {
            "job_id": job_id,
            "status": st.status,
            "phase": getattr(st, "phase", None),
            "progress": getattr(st, "progress", None),
        }
        if st.status in {"completed", "partially_completed"}:
            payload["markdown"] = _extract_markdown_from_doc_ai(sarvam_client, job_id)
        elif st.status in {"failed", "rejected"}:
            payload["error"] = str(getattr(st, "error", "Document processing failed."))
        return payload
    except HTTPException:
        raise
    except Exception as exc:
        raise HTTPException(status_code=502, detail=f"Failed to check Document AI status: {exc}")


# Legacy alias kept for backward compatibility
@app.post("/api/document-study")
async def document_study_legacy(request: Request, file: UploadFile = File(...)):
    return await doc_ai_parse_submit(request, file=file)


# ---------------------------------------------------------------------------
# Sarvam Document Translation — Full Layout-Preserving File Translation
# ---------------------------------------------------------------------------

@app.post("/api/document-translate")
async def document_translate_submit(
    request: Request,
    file: UploadFile = File(...),
    source_language_code: str = Form("en-IN"),
    target_language_codes: str = Form("hi-IN"),
    genre: str = Form("ACADEMIC"),
    use_native_numerals: bool = Form(False),
):
    """Upload a PDF, DOCX, TXT, or MD document to Sarvam Document Translation (preserves layout)."""
    verify_access_code(request)
    client_ip = get_client_ip(request.headers.get("X-Forwarded-For"), request.client.host if request.client else None)
    check_rate_limit(client_ip, bucket_name="doctrans", limit=8, window=60)
    sarvam_client = require_sarvam_client(request)

    file_bytes = await file.read()
    if not file_bytes:
        raise HTTPException(status_code=400, detail="Uploaded file is empty")
    if len(file_bytes) > MAX_UPLOAD_BYTES:
        raise HTTPException(status_code=413, detail="File too large (max 20 MB)")

    filename = file.filename or "document.pdf"
    ext = Path(filename).suffix.lower()
    mime = file.content_type or {
        ".pdf": "application/pdf",
        ".docx": "application/vnd.openxmlformats-officedocument.wordprocessingml.document",
        ".txt": "text/plain",
        ".md": "text/markdown",
        ".html": "text/html",
        ".pptx": "application/vnd.openxmlformats-officedocument.presentationml.presentation",
        ".xlsx": "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
    }.get(ext, "application/pdf")

    src = to_doc_translate_lang(source_language_code if source_language_code in ALL_LANGUAGE_NAMES else "en-IN")
    raw_targets = [t.strip() for t in target_language_codes.split(",") if t.strip()]
    targets = [to_doc_translate_lang(t) for t in raw_targets if t in ALL_LANGUAGE_NAMES][:5]
    if not targets:
        raise HTTPException(status_code=400, detail="Select at least one target language.")
    safe_genre = genre if genre in {"ACADEMIC", "NON_FICTION", "ADULT_FICTION", "CHILDREN_FICTION", "RELIGIOUS", "LEGAL"} else "ACADEMIC"

    try:
        job = sarvam_client.document_translation.create(
            source_language_code=src,
            target_language_codes=targets,
            original_filename=filename,
            genre=safe_genre,
            use_native_numerals=use_native_numerals,
        )
        # Upload bytes directly to signed Azure Blob URL per Sarvam docs
        put_resp = httpx.put(
            job.upload_url,
            content=file_bytes,
            headers={"Content-Type": mime, "x-ms-blob-type": "BlockBlob"},
            timeout=90.0,
        )
        put_resp.raise_for_status()
        sarvam_client.document_translation.start(job_id=job.job_id)
        return {
            "job_id": job.job_id,
            "filename": filename,
            "source_language_code": source_language_code,
            "target_language_codes": [from_doc_translate_lang(t) for t in targets],
            "job_state": "Running",
        }
    except Exception as exc:
        raise HTTPException(status_code=502, detail=f"Document translation failed: {exc}")


@app.get("/api/document-translate/{job_id}/status")
def document_translate_status(job_id: str, request: Request, format: str = "pdf"):
    """Poll Sarvam Document Translation job and trigger exports automatically once complete."""
    verify_access_code(request)
    sarvam_client = require_sarvam_client(request)
    safe_fmt = format if format in {"pdf", "docx", "html", "txt", "epub", "md"} else "pdf"
    try:
        status = sarvam_client.document_translation.get_live_status(job_id=job_id)
        results = []
        for t in (status.translations or []):
            lang_code = t.target_language_code
            item: dict = {
                "language_code": from_doc_translate_lang(lang_code),
                "language_name": ALL_LANGUAGE_NAMES.get(from_doc_translate_lang(lang_code), lang_code),
                "state": t.state,
            }
            if t.state == "Completed":
                try:
                    exp = sarvam_client.document_translation.trigger_export(job_id=job_id, lang=lang_code, format=safe_fmt)
                    ex = sarvam_client.document_translation.get_export_status(job_id=job_id, export_id=exp.export_id)
                    item["export_state"] = ex.export_state
                    item["download_url"] = ex.download_url
                    item["filename"] = ex.filename
                except Exception as ex_err:
                    item["export_state"] = "Pending"
                    item["export_error"] = str(ex_err)
            results.append(item)
        return {
            "job_id": job_id,
            "job_state": status.job_state,
            "progress": getattr(status, "progress", None),
            "translations": results,
            "error_message": getattr(status, "error_message", None),
        }
    except HTTPException:
        raise
    except Exception as exc:
        raise HTTPException(status_code=502, detail=f"Failed to check translation status: {exc}")


# ---------------------------------------------------------------------------
# Digital Study Notes Conversion (Sarvam 105B)
# ---------------------------------------------------------------------------

@app.post("/api/notes/digitize")
def digitize_notes(req: DigitizeNotesRequest, request: Request):
    """Convert raw OCR text, pasted paragraphs, or dictated transcripts into structured digital study notes."""
    verify_access_code(request)
    client_ip = get_client_ip(request.headers.get("X-Forwarded-For"), request.client.host if request.client else None)
    check_rate_limit(client_ip, bucket_name="digitize", limit=20, window=60)
    sarvam_client = require_sarvam_client(request, req.api_key)

    text = req.text.strip()
    if not text:
        raise HTTPException(status_code=400, detail="Notes text cannot be empty")

    lang_code = req.language_code if req.language_code in ALL_LANGUAGE_NAMES else "en-IN"
    lang_name = ALL_LANGUAGE_NAMES[lang_code]

    mode_prompts = {
        "structured_notes": (
            "Convert these raw/scanned study notes into clean, well-structured digital Markdown notes with "
            "a clear title, section headings (##), crisp bullet points, key formulas/terms in **bold**, "
            "and a short 'Key Takeaways' box at the bottom. Fix OCR typos without inventing facts."
        ),
        "summary": (
            "Create a concise executive study summary in Markdown: a 2-sentence overview followed by "
            "5–7 essential bullet points and key definitions."
        ),
        "flashcards": (
            "Generate 6–8 high-yield study flashcards in Markdown formatted cleanly as:\n"
            "**Card 1 — Q:** ...\n**A:** ...\nFocus on definitions, cause-effect, formulas, and exam recall."
        ),
        "quiz": (
            "Create a 5-question practice quiz in Markdown from these notes (mix of MCQs and short-answer), "
            "followed by a clear **Answer Key** at the bottom."
        ),
    }
    instruction = mode_prompts.get(req.mode, mode_prompts["structured_notes"])

    system_prompt = (
        f"You are an expert educational note designer helping a student digitize study material. "
        f"Write the entire output in {lang_name} ({lang_code}) using its native script (keep math/code/formulas clear). "
        f"{instruction}"
    )

    try:
        resp = sarvam_client.chat.completions(
            model="sarvam-105b-conversations",
            max_tokens=2048,
            temperature=0.3,
            messages=[
                {"role": "system", "content": system_prompt},
                {"role": "user", "content": text[:8000]},
            ],
        )
        content = (resp.choices[0].message.content or "").strip()
        if not content:
            raise HTTPException(status_code=502, detail="Model returned empty notes; please retry.")
        return {
            "content": content,
            "mode": req.mode,
            "language_code": lang_code,
            "title": req.title or "Digital Study Notes",
        }
    except HTTPException:
        raise
    except Exception as exc:
        raise HTTPException(status_code=502, detail=f"Note conversion failed: {exc}")


# ---------------------------------------------------------------------------
# Sessions & Messages CRUD (Firestore on Cloud Run, SQLite locally)
# ---------------------------------------------------------------------------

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
                    "has_notes": bool(d.to_dict().get("notes", "")),
                    "notes_title": d.to_dict().get("notes_title", ""),
                }
                for d in docs
            ]
        with get_db() as conn:
            rows = conn.execute(
                "SELECT id, topic, created_at, notes, notes_title FROM sessions ORDER BY created_at DESC"
            ).fetchall()
            return [
                {
                    "id": r["id"],
                    "topic": r["topic"],
                    "created_at": r["created_at"],
                    "has_notes": bool(r["notes"]),
                    "notes_title": r["notes_title"] or "",
                }
                for r in rows
            ]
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
    notes = (req.notes or "").strip()[:12000]
    notes_title = (req.notes_title or "").strip()[:120]
    try:
        if firestore_db is not None:
            firestore_db.collection("tutor_sessions").document(session_id).set({
                "topic": topic,
                "notes": notes,
                "notes_title": notes_title,
                "created_at": now_iso,
            })
        else:
            with get_db() as conn:
                conn.execute(
                    "INSERT INTO sessions (id, topic, notes, notes_title) VALUES (?, ?, ?, ?)",
                    (session_id, topic, notes, notes_title),
                )
                conn.commit()
    except Exception as exc:
        raise HTTPException(status_code=500, detail=f"Failed to create session: {exc}")
    return {
        "id": session_id,
        "topic": topic,
        "created_at": now_iso,
        "has_notes": bool(notes),
        "notes_title": notes_title,
    }


@app.post("/api/sessions/{session_id}/context")
def attach_session_context(session_id: str, req: SessionContextRequest, request: Request):
    """Attach parsed/digitized study notes to an existing tutoring session so the AI tutor teaches from them."""
    verify_access_code(request)
    session = load_session(session_id)
    if not session:
        raise HTTPException(status_code=404, detail="Session not found")
    notes = req.notes.strip()[:12000]
    notes_title = (req.notes_title or "Study Notes").strip()[:120]
    try:
        if firestore_db is not None:
            firestore_db.collection("tutor_sessions").document(session_id).update({
                "notes": notes,
                "notes_title": notes_title,
            })
        else:
            with get_db() as conn:
                conn.execute(
                    "UPDATE sessions SET notes = ?, notes_title = ? WHERE id = ?",
                    (notes, notes_title, session_id),
                )
                conn.commit()
        return {"ok": True, "session_id": session_id, "notes_title": notes_title, "chars": len(notes)}
    except Exception as exc:
        raise HTTPException(status_code=500, detail=f"Failed to save study notes: {exc}")


def load_session(session_id: str) -> dict | None:
    if firestore_db is not None:
        doc = firestore_db.collection("tutor_sessions").document(session_id).get()
        if not doc.exists:
            return None
        data = doc.to_dict()
        return {
            "id": doc.id,
            "topic": data.get("topic", ""),
            "notes": data.get("notes", ""),
            "notes_title": data.get("notes_title", ""),
            "created_at": data.get("created_at", ""),
        }
    with get_db() as conn:
        row = conn.execute(
            "SELECT id, topic, notes, notes_title, created_at FROM sessions WHERE id = ?",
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
    study_notes: str = "",
) -> str:
    history_rows = load_messages(session_id, limit=12)[-12:]
    history = [{"role": r["role"], "content": r["content"]} for r in history_rows]

    if output_language != "auto" and output_language in ALL_LANGUAGE_NAMES:
        target_name = ALL_LANGUAGE_NAMES[output_language]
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

    notes_block = ""
    if study_notes.strip():
        notes_block = (
            "\n\nThe student attached these study notes to ground the lesson. "
            "Use them accurately when answering:\n---\n"
            f"{study_notes.strip()[:4500]}\n---"
        )

    system_prompt = (
        f"You are a friendly, patient, and encouraging multilingual voice tutor teaching '{topic}'. "
        f"{lang_instruction} "
        "Keep your explanation clear, concise (2-4 sentences), "
        "and conversational so it sounds natural when spoken aloud. End with a short check-in or follow-up question."
        f"{notes_block}"
    )

    messages = [{"role": "system", "content": system_prompt}, *history, {"role": "user", "content": user_text}]
    response = sarvam_client.chat.completions(
        messages=messages,
        model="sarvam-105b-conversations",
        max_tokens=800,
        temperature=0.4,
    )
    content = (response.choices[0].message.content or "").strip()
    if not content:
        raise RuntimeError("Tutor model returned an empty reply; please try again.")
    return content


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


# ---------------------------------------------------------------------------
# Real-time WebSocket Voice & Text Tutoring (Saaras v4 -> 105B -> Bulbul v4 Flash)
# ---------------------------------------------------------------------------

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
                    model="saaras:v4",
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

            # Reload session notes dynamically so freshly uploaded Study Studio notes ground replies immediately
            latest_session = load_session(session_id) or session
            study_notes = latest_session.get("notes", "")

            reply_text = get_tutor_reply(
                sarvam_client, session_id, topic, user_text, language_code, output_language, study_notes
            )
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
