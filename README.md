# SwiftDrop

**High-speed, long-distance, peer-to-peer (P2P) file sharing website — zero backend, zero file storage, zero paid hosting.**

Files, folders, and quick notes travel **directly** between devices over an end-to-end encrypted **raw binary WebRTC** channel.

## Features (v2)

- **Light & Dark Mode:** Clean, bright **Light Mode** by default with a 1-click toggle to Obsidian **Dark Mode** (saved in `localStorage`).
- **High-Speed Raw Binary Engine:** `serialization: 'raw'` (zero BinaryPack bloat), 1 MB disk reads sliced into negotiated 64 KB–256 KB WebRTC chunks, and an adaptive 4 MB backpressure buffer.
- **100 GB+ Direct-to-Disk Mode:** On desktop Chrome/Edge/Brave (`https://` or `http://localhost`), incoming files stream straight to your drive via `showSaveFilePicker` with coalesced 2 MB disk writes.
- **Folders + Multi-File Queue:** Drag-and-drop entire folders recursively or click **Send Folder**, with overall queue progress and file-type icons.
- **Quick Encrypted Text & Links:** Share links, OTPs, passwords, or notes directly inside the connected room with 1-click copy.
- **Improved Public Link Sharing:**
  - Auto-detects `LOCAL` (`127.0.0.1` / LAN) vs `PUBLIC` links.
  - Custom **Public Base URL** option so share links & QR codes always use your hosted domain.
  - 1-click **WhatsApp**, **Telegram**, **Copy Invite** (code + link), and native Share buttons.
  - Paste either a 6-character code *or* a full share link (`?room=`, `?r=`, or `#CODE`) to join.
- **Live Telemetry & Heartbeat:** Real-time speed (MB/s), peak speed, total shared, ETA, route badge (`Direct LAN`, `Direct P2P`, or `TURN Relay`), live RTT latency (`ms`), subtle completion chime, and mobile Wake Lock.

## Files

- `index.html` — App markup & modals (zero build step)
- `style.css` — Light/Dark theme tokens & responsive UI
- `app.js` — WebRTC P2P engine, streaming, folders, notes, public links & UI logic

## Make It Public (Free)

1. **Netlify Drop (15 sec):** Open `https://app.netlify.com/drop` and drag this folder onto the page for an instant public `https://` link.
2. **GitHub Pages / Cloudflare Pages:** Upload these files to a repo and enable Pages (free forever).
3. **Instant Tunnel from PC (Zero Hosting):** While the local server is running on port `8080`, run:
   ```powershell
   npx cloudflared tunnel --url http://127.0.0.1:8080
   ```

## Run Locally

```powershell
# Using Python (if installed)
python -m http.server 8080
```

Then open `http://localhost:8080`.
