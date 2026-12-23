# Article-to-Audio for Unraid + Speaches + Chatterbox + Audiobookshelf

Automatically converts free Substack newsletters and blogs (including **Where's Your Ed At**) into word-for-word spoken MP3 podcast episodes using your existing **Speaches** (Kokoro — fast preset voices) and/or **Chatterbox TTS** (zero-shot custom voice cloning) containers, then drops them straight into **Audiobookshelf** for listening on iOS over **Tailscale**.

## What It Does
- **Built-in Web UI (port `8090`)**: Paste any Substack/blog URL to convert on demand, add/edit/remove RSS subscriptions, choose **Speaches** or **Chatterbox (Custom Voice)** per publication or per link, upload 10–20s author voice samples directly from your browser, preview voices, and watch live chunk-by-chunk conversion progress (works on iPhone over Tailscale too).
- **Dual TTS Engines**:
  - **Speaches (`Kokoro-82M`)**: Blazing fast GPU narration with built-in voices.
  - **Chatterbox TTS Server (`port 8004`)**: Zero-shot voice cloning from any 10–20 second audio clip (auto-converted to clean 24kHz mono WAV via `ffmpeg` and uploaded directly to Chatterbox's `reference_audio/` folder), with automatic Chatterbox-friendly chunk sizes (~280 chars).
- Polls RSS feeds on a schedule (Substack `/feed`, Ghost `/rss/`, or standard RSS/Atom).
- Extracts the **full word-for-word article** (with automatic webpage fallback if a feed only includes a short teaser).
- Cleans boilerplate ("Subscribe now", raw URLs, `[1]` footnote brackets) so long 30–50 minute pieces sound natural.
- Chunks text cleanly along paragraph/sentence boundaries and synthesizes via your local **Speaches** (`Kokoro-82M`) container.
- Saves episodes into Audiobookshelf's exact **Podcast** folder layout (`/mnt/user/data/media/articles/`) with auto-downloaded cover art and ID3 metadata (`Title`, `Show`, `Author`, `Date`, `Show Notes`, embedded artwork):
  ```text
  /mnt/user/data/media/articles/
  ├── Where's Your Ed At/
  │   ├── cover.jpg
  │   └── 2026-12-09 - Article Title.mp3
  └── Your Favorite Substack/
      ├── cover.jpg
      └── 2026-12-08 - Another Post.mp3
  ```
- Tracks processed posts in SQLite (`/data/state.db`) and only converts the newest `max_initial_episodes` (default `2`) on first run so you don't trigger hours of backlog rendering. You can convert any skipped older post later with one click in the Web UI.

---

## 1. Make Sure Kokoro Is Ready in Speaches

Verify your `Speaches` container has the Kokoro TTS model downloaded (replace `<UNRAID_IP>:<PORT>` with your Speaches address, usually port `8000`):

```bash
# List available/downloaded TTS models in Speaches
curl http://<UNRAID_IP>:8000/v1/models

# If speaches-ai/Kokoro-82M-v1.0-ONNX is not downloaded yet, pull it via Speaches' HTTP API:
curl -X POST "http://<UNRAID_IP>:8000/v1/models/speaches-ai/Kokoro-82M-v1.0-ONNX"
```

Quick voice test:
```bash
curl http://<UNRAID_IP>:8000/v1/audio/speech \
  -H "Content-Type: application/json" \
  -d '{"model":"speaches-ai/Kokoro-82M-v1.0-ONNX","input":"Testing local article narration.","voice":"am_michael","response_format":"mp3"}' \
  --output test.mp3
```

---

## 2. Deploy on Unraid (Docker Compose Manager)

GitHub Actions automatically builds and publishes the container image to **`ghcr.io/jdk231/article-to-audio:latest`** on every push to `main`.

1. **GHCR image pull:** If the GHCR package is **Public**, no `docker login` is required. If you keep the package **Private**, run `docker login ghcr.io -u jdk231` once in Unraid's web terminal using a GitHub Personal Access Token (classic) with `read:packages` scope. (The container image contains no secrets or personal feeds; your feeds live only on Unraid.)
2. In Unraid WebUI, go to **Docker → Compose → Add New Stack**, name it `article-to-audio`, and click **Edit Stack → Compose File**.
3. Paste the contents of `docker-compose.yml` and adjust:
   - `SPEACHES_URL` → your Unraid LAN IP + Speaches port (e.g. `http://192.168.1.50:8000`)
   - `CHATTERBOX_URL` → your Unraid LAN IP + Chatterbox port (e.g. `http://192.168.1.50:8004`)
   - `/mnt/user/data/media/articles:/podcasts` → already set to match your Audiobookshelf Articles folder
   - *(Optional)* Uncomment `ABS_URL`, `ABS_API_TOKEN`, and `ABS_LIBRARY_ID` for instant Audiobookshelf library scans.

### Using Custom Cloned Voices (Chatterbox TTS)
1. Start your **`chatterbox-tts`** container on Unraid (listening on port `8004`).
2. Add `- CHATTERBOX_URL=http://<YOUR_UNRAID_IP>:8004` to `article-to-audio`'s `docker-compose.yml` (or set it in the Web UI under **TTS Settings**).
3. In the Web UI (`http://<YOUR_UNRAID_IP>:8090`), open **Custom Voices (Chatterbox Cloning)**:
   - Upload any clean **10–20 second** audio clip of an author (`.wav`, `.mp3`, `.m4a`, `.mp4`, etc.) — optional Start/Length trim fields are built right in!
   - Click **🔊 Test Clone** to hear a sample immediately.
   - Select **Chatterbox (Custom Voice)** when pasting a link, or click **Edit Voice** on any existing RSS subscription to assign a cloned voice to that author.
4. Click **Compose Up**.
   - On first start, the container automatically fixes `PUID=99`/`PGID=100` permissions and creates starter `feeds.yaml` and `urls.txt` in `/mnt/user/appdata/article-to-audio/config/`.
5. Open the **Web UI** at **`http://<YOUR_UNRAID_IP>:8090`** (also reachable from your iPhone over Tailscale):
   - Paste any Substack or blog link to convert on demand
   - Add/remove RSS subscriptions and pick voices per publication
   - Click **Test Voice** to preview voices directly in the browser
   - Watch live chunk-by-chunk progress and check Speaches connection status

To update later in Compose Manager, just click **Update Stack**.

---

## 3. Configure Audiobookshelf

1. In Audiobookshelf (`http://<YOUR_UNRAID_IP>:13378`), go to **Settings → Libraries → Add Library**.
2. Choose **Media Type: Podcasts** (important—Podcasts use one folder per publication and treat each MP3 as an episode).
3. Name it **Articles** and choose `/mnt/user/data/media/articles/` as its folder.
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

---

## Security Note

The built-in Web UI (`:8090`) has no built-in authentication and is designed strictly for trusted local LAN and private Tailscale networks — **do not expose port `8090` directly to the public internet.**
