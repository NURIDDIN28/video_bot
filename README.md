# Media Downloader SaaS Bot

A production-ready Telegram Bot to download media from YouTube, Instagram, TikTok, and Facebook.
Built with Python 3.11+, Aiogram 3.x, and yt-dlp.

## Features
- Instagram (Reels, Posts, Stories)
- TikTok (No Watermark)
- YouTube (Shorts, Video, Audio)
- Facebook (Video)
- Admin Panel (Broadcast, Stats)
- Force Channel Subscription
- Daily Limits (Freemium Model)
- SQLite Database Architecture
- Asynchronous Non-blocking Design

## Setup Instructions

1. **Clone & Install Dependencies:**
   ```bash
   pip install -r requirements.txt
   ```

2. **FFmpeg Required:**
   Make sure you have `ffmpeg` installed on your system for audio extraction and video merging.
   - Ubuntu: `sudo apt install ffmpeg`
   - Windows: Download from official site and add to PATH.

3. **Environment Setup:**
   Copy `.env.example` to `.env` and fill in your Bot Token and Admin Telegram IDs.
   ```bash
   cp .env.example .env
   ```

4. **Run the Bot:**
   ```bash
   python main.py
   ```

## Deployment Notes

- **Railway / Render / VPS:** 
  Ensure your server has FFmpeg installed. You can use a Dockerfile based on `python:3.11-slim` and run `apt-get install -y ffmpeg`.
- **Database:** 
  The app uses `sqlite3`. For heavy production with multiple containers, migrate the queries to PostgreSQL.
- **Webhook vs Polling:** 
  Currently configured for fast polling. For production behind reverse proxies, configure aiogram webhooks.
