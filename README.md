# Indus Voice Tutor & Study Studio — Multilingual AI Learning Companion

A real-time **multilingual voice & text AI tutor** and **Study Studio** powered by **8 Sarvam AI products** and **FastAPI**, designed with an **Indus Valley Civilization** editorial aesthetic celebrating Indian art, craft, and **22 scheduled Indian languages + English**.

- **Live App:** https://indus-voice-tutor-342484969531.us-east1.run.app/
- **GitHub Repo:** https://github.com/LessonsWithSarfaraz/indus-voice-tutor
- **Docs Reference:** https://docs.sarvam.ai/

---

## Extended Live Demo (Study Studio + Voice Tutor)

End-to-end live recording against Google Cloud Run (BYOK key masked in browser): **Sarvam Vision Doc AI OCR** → **Digital Notes (`sarvam-105b-conversations`)** → **Auto-Detect + 22-Language Translation (`sarvam-translate:v1`)** → **Roman Transliteration** → **Sarvam Dictate** → **Whole-Document Translation** → **Grounded Voice Tutor (`bulbul:v4-flash` + inline translate)** → **Sarvam Prism Mastery Check** → **Dark Kiln Theme**.

![Indus Voice Tutor & Study Studio Extended Live Demo](docs/extended-demo.gif)

- **Full-resolution recording (1280×720 MP4):** [docs/extended-demo.mp4](docs/extended-demo.mp4)
- **Original voice-tutor demo:** [docs/demo.gif](docs/demo.gif)

## Architecture & Process Flow

![Indus Voice Tutor & Study Studio Architecture](docs/process-flow.png)

*(Session-attached study notes are persisted directly per session in Cloud Firestore / SQLite and injected into tutor prompts for grounded Q&A.)*

---

## Sarvam AI Product Suite (8 Products Integrated)

| # | Sarvam Product | Model / API | Where It Is Used |
|---|---|---|---|
| 1 | **Speech-to-Text** | `saaras:v4` | Real-time WebSocket voice tutoring (`/ws/{session_id}`) |
| 2 | **LLM (Tutor & Notes)** | `sarvam-105b-conversations` | Low-latency voice replies (~0.23s Hindi) & structured notes/summaries/flashcards/quizzes (`/api/notes/digitize`) |
| 3 | **Text-to-Speech** | `bulbul:v4-flash` | Inline `<audio>` playback, Replay & MP3 download across 11 languages, Female/Male, 28+ personas, pace `0.50x–2.00x` |
| 4 | **Translation, Transliteration & Language ID** | `mayura:v1`, `sarvam-translate:v1`, `text.transliterate`, `text.identify_language` | Inline reply translation (`mayura:v1`), Study Studio 22-language translation (`sarvam-translate:v1`, auto-chunked), Roman transliteration & auto-detect |
| 5 | **Decisions & Assessment** | `sarvam-prism` (`decisions.create`) | Calibrated Mastery Check card (`/api/assess`): 1–5 score, 5-level probability distribution, readiness %, and clickable next-step prompt |
| 6 | **Voice Dictation** | `dictate` (`dictate.transcribe`) | Converts raw lecture speech/audio clips (stripping fillers & corrections) into clean bulleted digital notes + raw transcript view |
| 7 | **Document AI / Sarvam Vision** | `doc-ai` (`doc_ai.parse`) | Uploads textbook photos, handwritten notes, or PDFs → polls job → extracts clean Markdown from ZIP output |
| 8 | **Document Translation** | `document-translation` | Layout-preserving translation of full PDF, DOCX, MD, TXT, HTML, PPTX, or XLSX files across up to 5 target languages simultaneously |

---

## Key Features

### Indus Study Studio
- **Scan & Digitize Notes**: Drag-and-drop PNG, JPG, WEBP, or PDF (`printed`, `handwritten`, or `mixed`) → Sarvam Vision extracts editable Markdown → convert with `sarvam-105b-conversations` into **Clean Structured Notes**, **Executive Summary**, **Q&A Flashcards**, or a **5-Question Practice Quiz** in any of 23 languages.
- **Translate & Transliterate (22+ Indian Languages)**: Auto-detect source language, switch between **Mayura v1** (11 languages with `formal`, `modern-colloquial`, `code-mixed`, or `roman` script) and **Sarvam Translate v1** (all 22 scheduled Indian languages + English), transliterate to Roman script, listen via `bulbul:v4-flash`, download `.md`, or send directly to Tutor Chat.
- **Dictate Digital Notes**: Record live from your microphone or upload an audio clip; **Sarvam Dictate** cleans filler words and pauses into polished bulleted notes, paragraphs, English checklists, or definitions/formulas while keeping the raw transcript underneath.
- **Translate Full Document**: Upload a full PDF/DOCX/TXT/MD/HTML/PPTX/XLSX, choose genre (`ACADEMIC`, `NON_FICTION`, `CHILDREN_FICTION`, `LEGAL`) and export format (`pdf`, `docx`, `md`, `txt`, `html`), select up to 5 target languages, track live job progress, and download translated outputs.

### Grounded Voice Tutor & Craft UI
- **Notes-Grounded Tutoring**: Click **Teach From These Notes** (or **Use in Tutor Chat**) to attach digitized/translated study notes directly to the active session; replies stay grounded in your material with a detachable header pill.
- **Inline Voice & Translation**: Every tutor reply has an inline `<audio>` player, **Replay**, **Download (.mp3)**, and a per-message **Translate** bar with **Speak** and **MP3** export.
- **Sarvam Prism Mastery Card**: One-click check renders a 5-level calibrated probability chart, readiness badge, and recommended next learning step (`review_basics`, `practice_example`, `quiz_me`, or `advance_topic`).
- **22 Scheduled Indian Languages + English** in Study Studio; **11 core languages** in live voice tutoring (`en-IN`, `hi-IN`, `bn-IN`, `gu-IN`, `kn-IN`, `ml-IN`, `mr-IN`, `od-IN`, `pa-IN`, `ta-IN`, `te-IN`).
- **BYOK Security & Rate Limiting**: Bring Your Own Sarvam API Key stored solely in browser `localStorage` (`server_key_configured: false` on Cloud Run); sliding-window per-IP rate limiting protects public traffic.
- **Indus Valley Craft Aesthetic**: Handmade khadi light mode & kiln charcoal dark mode, `Fraunces` + `Plus Jakarta Sans` typography, custom pipal-leaf woodblock seal, Harappan pottery frieze, responsive mobile/tablet drawer, font scaling (`Small` / `Normal` / `Large` / `XL`), session delete/Clear All, and `.txt` / `.md` / `.json` chat export.

---

## API Endpoints

| Method & Path | Purpose |
|---|---|
| `GET /api/health` | Health status, storage backend (`firestore` / `sqlite`), BYOK mode & integrated `sarvam_products` |
| `WS /ws/{session_id}` | Real-time streaming voice (`saaras:v4` → `sarvam-105b-conversations` → `bulbul:v4-flash`) & text tutor |
| `POST /api/doc-ai/parse` & `GET /api/doc-ai/status/{job_id}` | Sarvam Vision OCR upload, polling & Markdown ZIP extraction (`/api/document-study` alias) |
| `POST /api/notes/digitize` | Convert OCR/raw text into structured notes, summary, flashcards, or quiz |
| `POST /api/translate` | Chunked translation via `mayura:v1` or `sarvam-translate:v1` (22+ Indian languages) |
| `POST /api/transliterate` | Chunked script transliteration (e.g. Devanagari → Roman) |
| `POST /api/identify-language` | Automatic Indian language & script detection |
| `POST /api/dictate` | Clean spoken audio/clips into structured digital notes (`dictate.transcribe`) |
| `POST /api/document-translate` & `GET /api/document-translate/{job_id}/status` | Layout-preserving multi-language document translation & export |
| `POST /api/tts` | On-demand `bulbul:v4-flash` synthesis |
| `POST /api/assess` | Calibrated **Sarvam Prism** mastery, readiness & next-step rubric |
| `GET/POST/DELETE /api/sessions`, `POST /api/sessions/{id}/context` | Persistent session CRUD & grounded study notes attachment |

---

## Tech Stack

| Layer | Technology |
|---|---|
| **AI Suite** | Sarvam AI (`saaras:v4`, `sarvam-105b-conversations`, `bulbul:v4-flash`, `mayura:v1`, `sarvam-translate:v1`, `sarvam-prism`, `dictate`, `doc-ai`, `document-translation`) |
| **Backend** | Python 3.12, FastAPI, Uvicorn, WebSockets, `httpx`, `python-multipart` |
| **Frontend** | Vanilla HTML, CSS, JavaScript |
| **Database** | Google Cloud Firestore (production), SQLite (local dev) |
| **Deployment** | Google Cloud Run, Cloud Buildpacks |

---

## Live Verification Summary

Tested end-to-end against revision `indus-voice-tutor-00014-xfs` on Cloud Run with Playwright:
- `/api/health` returned `ok: true`, `storage: "firestore"`, `server_key_configured: false`, and all 9 Sarvam product entries.
- Unauthenticated protected endpoints returned `HTTP 401` without a BYOK key.
- `doc_ai.parse` extracted **473 chars** of Markdown from `physics_study_notes.png`.
- `/api/notes/digitize` (`sarvam-105b-conversations`) formatted **1,325 chars** of clean structured Markdown notes *(switched from `sarvam-105b` after catching reasoning-token exhaustion returning `content: null` during live testing)*.
- `/api/identify-language` detected `en-IN`; `sarvam-translate:v1` produced **1,304 chars** of Hindi Markdown; `/api/transliterate` converted it to Roman script.
- `/api/dictate` transformed spoken audio containing filler words into **136 chars** of clean bulleted notes with the raw transcript displayed below.
- `/api/document-translate` uploaded `newton_summary.txt` and reached `Completed` state for Hindi (`hi-IN`).
- Grounded Tutor Chat received a reply + inline `bulbul:v4-flash` audio, rendered inline Hindi translation, displayed the calibrated **Sarvam Prism** Mastery Card (`1.8/5 · Developing`), toggled Dark Kiln mode cleanly, and deleted the temporary Firestore test session (`HTTP 200`).

---

## Local Setup

### 1. Clone & install dependencies
```bash
git clone https://github.com/LessonsWithSarfaraz/indus-voice-tutor.git
cd indus-voice-tutor
pip install -r requirements.txt
```

### 2. Configure environment (optional for BYOK)
Create a `.env` file if you want a default server-side key for local development:
```env
SARVAM_API_KEY=your_sarvam_api_key_here
```
*(In BYOK mode, you can leave `.env` empty and enter your key directly in the web UI.)*

### 3. Run locally
```bash
python -m uvicorn app:app --host 0.0.0.0 --port 8000 --reload
```
Open http://localhost:8000 in your browser.

---

## Build & Deploy to Google Cloud Run

### Prerequisites
- Google Cloud CLI (`gcloud`) authenticated with billing enabled on your GCP project.
- Cloud Run, Cloud Build, and Firestore APIs enabled:
  ```bash
  gcloud services enable run.googleapis.com cloudbuild.googleapis.com firestore.googleapis.com --project=YOUR_PROJECT_ID
  ```
- Default Firestore database created (if not already present):
  ```bash
  gcloud firestore databases create --database="(default)" --location=us-east1 --type=firestore-native --project=YOUR_PROJECT_ID
  ```

### Deploy
Cloud Run builds the container automatically from `requirements.txt` and `Procfile`:
```bash
gcloud run deploy indus-voice-tutor \
  --project=YOUR_PROJECT_ID \
  --source . \
  --region=us-east1 \
  --allow-unauthenticated \
  --update-env-vars="RATE_LIMIT_SESSIONS_PER_MIN=10,RATE_LIMIT_MESSAGES_PER_MIN=15,RATE_LIMIT_MESSAGES_PER_HOUR=60"
```

---

## Environment Variables

| Variable | Default | Description |
|---|---|---|
| `SARVAM_API_KEY` | `""` (optional) | Fallback server key; omit for pure BYOK mode |
| `USE_FIRESTORE` | `""` (auto on Cloud Run) | Set to `1` to force Firestore locally |
| `RATE_LIMIT_SESSIONS_PER_MIN` | `10` | Max new sessions per IP per minute |
| `RATE_LIMIT_MESSAGES_PER_MIN` | `15` | Max voice/text messages per IP per minute |
| `RATE_LIMIT_MESSAGES_PER_HOUR` | `60` | Max voice/text messages per IP per hour |
