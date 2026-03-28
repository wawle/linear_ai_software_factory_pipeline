# Linear AI Software Factory Pipeline

A stateless, cron-driven autonomous software pipeline that processes Azure DevOps work items through AI-powered steps using Claude Code CLI.

## Setup

1. Clone the repo
2. Create virtual environment: `python3 -m venv .venv && source .venv/bin/activate`
3. Install dependencies: `pip install -r requirements-dev.txt`
4. Copy config: `cp .env.example .env` and fill in your tokens
5. Run once: `python pipeline/main.py`

## Cron Setup

```bash
# Run every 30 minutes
*/30 * * * * cd /path/to/pipeline && /path/to/.venv/bin/python pipeline/main.py >> /tmp/pipeline.log 2>&1
```

## Architecture

See [docs/architecture.md](docs/architecture.md)
