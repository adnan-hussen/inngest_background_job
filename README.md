# Background Job & Report API

A fast, event-driven API built with FastAPI and Inngest. Slow report generation tasks are offloaded to durable background workers with automatic retries, status polling, and cron scheduling.

---

## How to Run

### 1. Prerequisites
- Python 3.10+
- Node.js (for running the Inngest Dev Server CLI)

### 2. Installation
```bash
pip install fastapi uvicorn inngest pydantic