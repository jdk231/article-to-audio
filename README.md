# Article-to-Audio for Unraid + Speaches + Audiobookshelf

Automatically converts free Substack newsletters and blogs (including **Where's Your Ed At**) into word-for-word spoken MP3 podcast episodes using your existing **Speaches** TTS container, then drops them straight into **Audiobookshelf** for listening on iOS over **Tailscale**.

## What It Does
- Polls RSS feeds on a schedule (Substack `/feed`, Ghost `/rss/`, or standard RSS/Atom).
- Extracts the **full word-for-word article** (with automatic webpage fallback if a feed only includes a short teaser).
- Cleans boilerplate ("Subscribe now", raw URLs, `[1]` footnote brackets) so long 30–50 minute pieces sound natural.
- Chunks text cleanly along paragraph/sentence boundaries and synthesizes via your local **Speaches** (`Kokoro-82M`) container.
- Saves episodes into Audiobookshelf's exact **Podcast** folder layout with auto-downloaded cover art and ID3 metadata (`Title`, `Show`, `Author`, `Date`, `Show Notes`, embedded artwork):
  ```text
  /podcasts/
  ├── Where's Your Ed At/
  │   ├── cover.jpg
  │   └── 2026-12-09 - Article Title.mp3
  └── Your Favorite Substack/
      ├── cover.jpg
      └── 2026-12-08 - Another Post.mp3
  ```
- Tracks processed posts in SQLite (`/data/state.db`) and only converts the newest `max_initial_episodes` (default `2`) on first run so you don't trigger hours of backlog rendering.
- Supports **one-off articles** via `urls.txt` or CLI `--url`.

---

## 1. Make Sure Kokoro Is Ready in Speaches

Verify your `Speaches` container has the Kokoro TTS model downloaded (replace `<UNRAID_IP>:<PORT>` with your Speaches address, usually port `8000`):

```bash
# List available/downloaded TTS models in Speaches
curl http://<UNRAID_IP>:8000/v1/models

# If speaches-ai/Kokoro-82M-v1.0-ONNX is not downloaded yet, pull it via Speaches:
docker exec -it Speaches uvx speaches-cli model download speaches-ai/Kokoro-82M-v1.0-ONNX
```

Quick voice test:
```bash
curl http://<UNRAID_IP>:8000/v1/audio/speech \
  -H "Content-Type: application/json" \
  -d '{"model":"speaches-ai/Kokoro-82M-v1.0-ONNX","input":"Testing local article narration.","voice":"am_michael","response_format":"mp3"}' \
  --output test.mp3
```

---

## 2. Deploy on Unraid

1. Clone this private repo onto Unraid via SSH (use a GitHub Personal Access Token with `repo` read access as the password, or an SSH key):
   ```bash
   mkdir -p /mnt/user/appdata/article-to-audio/{config,data}
   git clone https://github.com/jdk231/article-to-audio.git /mnt/user/appdata/article-to-audio/src
   ```
2. Copy the starter config files into `config/` and fix Unraid ownership (`nobody:users`):
   ```bash
   cp /mnt/user/appdata/article-to-audio/src/feeds.yaml /mnt/user/appdata/article-to-audio/config/
   cp /mnt/user/appdata/article-to-audio/src/urls.txt /mnt/user/appdata/article-to-audio/config/
   chown -R 99:100 /mnt/user/appdata/article-to-audio
   ```
3. Edit `/mnt/user/appdata/article-to-audio/config/feeds.yaml` to add your Substack feeds (`https://<name>.substack.com/feed`) and pick voices per publication (`Where's Your Ed At` is already configured!).
4. Edit `/mnt/user/appdata/article-to-audio/src/docker-compose.yml`:
   - Set `SPEACHES_URL` to your Unraid LAN IP + Speaches port (e.g. `http://192.168.1.50:8000`).
   - Update the `/podcasts` volume host path to match your **Audiobookshelf Podcasts** folder (e.g. `/mnt/user/media/podcasts:/podcasts`).
   - *(Optional)* Uncomment `ABS_URL`, `ABS_API_TOKEN`, and `ABS_LIBRARY_ID` to trigger instant scans in Audiobookshelf when new episodes finish.
5. Build and start the container (via SSH or Unraid's **Compose Manager** plugin):
   ```bash
   cd /mnt/user/appdata/article-to-audio/src
   docker compose up -d --build
   docker logs -f article-to-audio
   ```

To pull future updates on Unraid:
```bash
cd /mnt/user/appdata/article-to-audio/src
git pull && docker compose up -d --build
```

---

## 3. Configure Audiobookshelf

1. In Audiobookshelf, go to **Settings → Libraries → Add Library**.
2. Choose **Media Type: Podcasts** (important—Podcasts use one folder per publication and treat each MP3 as an episode).
3. Name it something like **Articles** or **Newsletters** and point its folder to the same path you mapped to `/podcasts`.
4. Under the library's **Scanner** settings, keep **Watcher** enabled (or configure `ABS_URL` / `ABS_API_TOKEN` / `ABS_LIBRARY_ID` in `docker-compose.yml` for instant API-triggered scans).
   - You can find your API token in Audiobookshelf under **Settings → Users → (your user)**, and the Library ID in the browser URL when viewing that library.

---

## 4. Listen on iOS (Home & Away via Tailscale)

1. Install **Tailscale** on your iPhone (signed into the same tailnet as Unraid).
2. Install a native iOS Audiobookshelf client with full Podcast support:
   - **ShelfPlayer** (recommended — great Podcast episode view, playback speed, CarPlay, widgets, and offline downloads)
   - **Plappa** or **Still** (also support Audiobookshelf podcast libraries)
3. In the app, connect to your Audiobookshelf server using your Unraid Tailscale MagicDNS hostname or Tailscale IP (e.g. `http://unraid:13378` or `http://100.x.y.z:13378`).
4. **Pro tip:** Tap **Download** on long 45-minute episodes before flights or low-signal drives so playback stays completely offline and remembers your exact spot.

---

## Converting One-Off Articles or Back-Catalog Posts

- **Option A (File Queue):** Paste any article URL on a new line in `/mnt/user/appdata/article-to-audio/config/urls.txt`. It will be converted into the **Saved Articles** podcast on the next poll cycle and automatically commented out.
- **Option B (Run Immediately via CLI):**
  ```bash
  docker exec -it article-to-audio --url "https://www.wheresyoured.at/some-older-post/" --show "Where's Your Ed At"
  ```
