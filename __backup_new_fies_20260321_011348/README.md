# 🚀 Crypto Pump Catalyst Monitor

AI-powered system that scans 150+ Binance USDT pairs every 9 minutes,
detects early pump signals using Gemini AI + technical analysis + whale detection,
and sends alerts to Telegram and Discord.

---

## ⚙️ Quick Setup (Local)

```bash
# 1. Clone / download this folder
cd crypto_pump_monitor

# 2. Install dependencies
pip install -r requirements.txt

# 3. Configure
cp .env.example .env
# Open .env and fill in your API keys

# 4. Run
python main.py
```

---

## 🔑 API Keys You Need

| Key | Where to get | Free? |
|-----|-------------|-------|
| `GEMINI_API_KEY` | [aistudio.google.com](https://aistudio.google.com/app/apikey) | ✅ Yes |
| `GEMINI_API_KEY_2` | Same site, create 2nd key | ✅ Yes |
| `TELEGRAM_BOT_TOKEN` | Message [@BotFather](https://t.me/BotFather) → /newbot | ✅ Yes |
| `TELEGRAM_CHAT_ID` | Message [@userinfobot](https://t.me/userinfobot) | ✅ Yes |
| `DISCORD_WEBHOOK_URL` | Server Settings → Integrations → Webhooks | ✅ Yes |
| Binance | Public API — **no key needed** | ✅ Yes |

---

## 🌐 Free Deployment Options

### Option 1 — Railway (Recommended ⭐)

**Free tier**: 500 hours/month (~20 days). Enough for continuous running.

```
1. Go to railway.app → Sign up with GitHub
2. New Project → Deploy from GitHub repo
   (upload this folder to a GitHub repo first)
3. Add environment variables:
   Click your service → Variables → Add all keys from .env
4. Deploy → Done!
```

Railway auto-detects the `railway.toml` and `Dockerfile` in this project.

**Persistent storage note**: Railway free tier does NOT persist files between restarts.
Set `ENABLE_HISTORY_DB=false` on Railway OR upgrade to paid ($5/mo) for a volume.

---

### Option 2 — Render

**Free tier**: 750 hours/month. Spins down after 15 min inactivity (worker type stays up).

```
1. Go to render.com → Sign up with GitHub
2. New → Background Worker
3. Connect your GitHub repo
4. Build Command: pip install -r requirements.txt
5. Start Command: python main.py
6. Add environment variables (same as .env)
7. Plan: Free → Create Worker
```

The `render.yaml` in this project auto-configures everything if you use
"New → Blueprint" instead of manual setup.

**Persistent storage note**: Same as Railway — free tier has no persistent disk.
Set `ENABLE_HISTORY_DB=false` on Render free tier.

---

### Option 3 — Oracle Cloud Free Tier (Best for 24/7 ✅)

Oracle gives a **permanently free** VM that never expires.

```
1. Sign up at cloud.oracle.com (requires credit card but never charges)
2. Create → Compute → Instance
   - Shape: VM.Standard.E2.1.Micro (Always Free)
   - OS: Ubuntu 22.04
3. SSH into your VM:
   ssh ubuntu@YOUR_VM_IP

4. Install Python + dependencies:
   sudo apt update && sudo apt install python3-pip python3-venv -y
   git clone YOUR_REPO  (or upload files via scp)
   cd crypto_pump_monitor
   python3 -m venv venv
   source venv/bin/activate
   pip install -r requirements.txt

5. Create .env file:
   nano .env
   (paste your keys, Ctrl+X to save)

6. Run with auto-restart using screen:
   screen -S pump_monitor
   python main.py
   (Ctrl+A then D to detach — keeps running after you close SSH)

7. Or use systemd for proper auto-restart on reboot:
   sudo nano /etc/systemd/system/pump_monitor.service
```

Paste this into the systemd file:
```ini
[Unit]
Description=Crypto Pump Monitor
After=network.target

[Service]
Type=simple
User=ubuntu
WorkingDirectory=/home/ubuntu/crypto_pump_monitor
Environment=PATH=/home/ubuntu/crypto_pump_monitor/venv/bin
ExecStart=/home/ubuntu/crypto_pump_monitor/venv/bin/python main.py
Restart=always
RestartSec=10

[Install]
WantedBy=multi-user.target
```

Then enable it:
```bash
sudo systemctl daemon-reload
sudo systemctl enable pump_monitor
sudo systemctl start pump_monitor
sudo systemctl status pump_monitor   # check it's running
```

Oracle Cloud is the **best free option** — it runs 24/7, never spins down,
has a real disk for SQLite history + CSV exports, and never expires.

---

### Option 4 — Docker (Any VPS)

If you have any cheap VPS ($3-5/mo on Hetzner, DigitalOcean, Vultr):

```bash
# On your VPS:
git clone YOUR_REPO
cd crypto_pump_monitor
cp .env.example .env
nano .env  # fill in your keys

# Build and run
docker-compose up -d

# View logs
docker-compose logs -f

# Stop
docker-compose down
```

---

### Option 5 — GitHub Actions (Hacky but free)

Run the bot via GitHub Actions cron job. **Not recommended** — 6 hour time limit
per job, unreliable scheduling.

---

## 📁 Project Structure

```
crypto_pump_monitor/
├── main.py                      # Entry point + CLI commands
├── .env.example                 # Config template
├── requirements.txt
├── Dockerfile                   # Container deployment
├── docker-compose.yml           # Docker Compose
├── railway.toml                 # Railway deployment config
├── render.yaml                  # Render deployment config
├── Procfile                     # Render/Heroku worker
├── core/
│   ├── models.py                # Data models
│   ├── scheduler.py             # Main orchestration loop
│   └── history_db.py            # SQLite + outcome tracking + CSV export
├── monitors/
│   ├── binance_monitor.py       # Two-tier market data (EWMA, RSI, MACD, OBV)
│   ├── news_monitor.py          # RSS feeds with strength classifier (1-5)
│   ├── social_monitor.py        # Grok (X/Twitter) + Reddit
│   ├── telegram_monitor.py      # Pump channel monitoring
│   ├── whale_detector.py        # Large trade + order book imbalance
│   └── ai_analyzer.py           # Gemini dual-key + triple confirmation
├── alerts/
│   └── alert_manager.py         # Tier-specific Telegram + Discord templates
└── utils/
    ├── config.py                # .env loader
    └── logger.py                # Colored console + rotating file logs
```

---

## 🖥️ CLI Commands

```bash
python main.py               # Run the monitor
python main.py --export-csv  # Export signal history to CSV
python main.py --stats       # Show 7-day accuracy stats
```

---

## 📊 Signal Accuracy Tracking

Every alert is automatically tracked over 48 hours:
- Price checked at T+1h, T+4h, T+24h, T+48h
- Signal marked ✅ correct if price rises ≥5% at any checkpoint
- CSV exported daily to `exports/` folder
- Records auto-deleted after 14 days

---

## ⚠️ Disclaimer

Informational only. Crypto is highly volatile. Always do your own research.
Never invest money you cannot afford to lose.
