# Indus Voice Tutor — Multilingual AI Tutor

A real-time streaming **multilingual voice & text AI tutor** built with **Sarvam AI** and **FastAPI**, designed with an **Indus Valley Civilization** editorial aesthetic celebrating Indian art and 11 living Indian languages.

**Live App:** https://indus-voice-tutor-342484969531.us-east1.run.app/

## Live Demo

![Indus Voice Tutor Live Demo](docs/demo.gif)

![Indus Voice Tutor Process Flow](docs/process-flow.png)

---

## Features

- **11 Living Indian Languages**: English (`en-IN`), Hindi (`hi-IN`), Bengali (`bn-IN`), Gujarati (`gu-IN`), Kannada (`kn-IN`), Malayalam (`ml-IN`), Marathi (`mr-IN`), Odia (`od-IN`), Punjabi (`pa-IN`), Tamil (`ta-IN`), and Telugu (`te-IN`).
- **Voice-First & Text Tutoring**: Live microphone streaming over WebSockets (`saaras:v3` STT → `sarvam-105b` LLM → `bulbul:v4-flash` TTS).
- **Inline Voice Playback & Translation**: Every tutor reply includes an inline `<audio>` player, **Replay**, **Download (.mp3)**, and a per-message **Translate** bar (`mayura:v1`) with **Speak** and **MP3** export.
- **Voices of Indus (`bulbul:v4-flash`)**: Switch between **Female / Male** voices, 28 curated personas (EdTech, Conversational, Hinglish, Regional), and speaking **Pace** (`0.50x` – `2.00x`).
- **Bring Your Own Key (BYOK)**: Visitors enter their own Sarvam API key in the browser (`localStorage`), never stored on the server.
- **Rate Limiting**: Per-IP sliding-window limits (`10` sessions/min, `15` messages/min, `60` messages/hr) to protect API usage.
- **Mastery Check (`sarvam-prism`)**: One-click comprehension scoring (1–5) and readiness check using Sarvam Prism (`decisions.create`).
- **Study Notes Dictation & Document AI**: Dedicated `/api/dictate` (`dictate.transcribe`) and `/api/document-study` (`document_intelligence`) endpoints for lecture dictation and PDF/image study notes.
- **Persistent Sessions**: Cloud Firestore in production, SQLite locally — with single-session delete and **Clear All**.
- **Indus Valley Craft UI**: Handmade khadi light mode & kiln charcoal dark mode, `Fraunces` + `Plus Jakarta Sans` typography, responsive mobile/tablet drawer, font-size scaling (`Small` / `Normal` / `Large` / `XL`), and full conversation export (`.txt`, `.md`, `.json`).

---

## Tech Stack

| Layer | Technology |
|---|---|
| **AI Models** | Sarvam AI (`saaras:v3`, `sarvam-105b`, `bulbul:v4-flash`, `mayura:v1`, `sarvam-prism`, `dictate`, `document-ai`) |
| **Backend** | Python 3.12, FastAPI, Uvicorn, WebSockets |
| **Frontend** | Vanilla HTML, CSS, JavaScript |
| **Database** | Google Cloud Firestore (production), SQLite (local dev) |
| **Deployment** | Google Cloud Run, Cloud Buildpacks |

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
*(In BYOK mode, you can also leave `.env` empty and enter your key directly in the web UI.)*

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
