# SylhetiHub

Anonymous random stranger chat with a Sylheti cha-adda soul. Real visitors are matched
with each other over WebSockets. Adults only (18+). Chats live in memory only and are
deleted when someone leaves — nothing is stored in a database.

Features: matching queue, live messages, typing indicator, press-and-hold quote replies,
emoji picker, GIF picker beside the emoji button (GIPHY), Next → Sure skip, stranger-left
/ new-chat flow, weak-signal reconnect grace, report button, dark mode, language choice
(Banglish / Sylheti / English), interests, basic rate limiting.

## Run locally

```bash
npm install
npm start
# open http://localhost:3000  (open two tabs / two browsers to match with yourself)
```

Optional: `GIPHY_API_KEY=your_key npm start` enables live GIPHY search.
Without a key, the GIF picker uses a curated set of GIPHY GIFs.

## Deploy on Render (free)

Render deploys from a Git repository, so the code first needs to be on GitHub
(or GitLab / Bitbucket). You need a free Render account and a free GitHub account —
sign in with GitHub on both, no card needed for the free web service.

### Option A — Blueprint (uses render.yaml, easiest)

1. Create a new GitHub repository, e.g. `sylhetihub`, and push this folder's contents to it
   (all files, including `render.yaml`; not `node_modules`).
2. Go to https://dashboard.render.com → **New +** → **Blueprint**.
3. Connect your GitHub account, pick the `sylhetihub` repo. Render reads `render.yaml`
   and creates a free web service named `sylhetihub`.
4. (Optional) In the service's **Environment** tab add `GIPHY_API_KEY` for live GIF search.
5. Click **Apply / Create**. First build takes a few minutes.
6. Your public link will be like `https://sylhetihub.onrender.com` — that is the link to share.

### Option B — Manual web service

1. Push this folder to a GitHub repo as above.
2. Render dashboard → **New +** → **Web Service** → connect the repo.
3. Settings:
   - Runtime: **Node**
   - Build command: `npm install`
   - Start command: `npm start`
   - Instance type: **Free**
4. (Optional) Add env var `GIPHY_API_KEY`.
5. **Create Web Service** → wait for "Live" → open the `*.onrender.com` URL.

### Free-tier notes

- The free service sleeps after ~15 minutes with no visitors; the next visitor waits
  roughly a minute while it wakes up. This is normal on Render free.
- Matching state is in memory on one instance, which is exactly right for the free tier.
  Do not scale to multiple instances without adding a shared store (e.g. Redis).
- Custom domain: Render service → **Settings → Custom Domains**, then point your domain's
  DNS at Render as instructed there. HTTPS is automatic.

## Safety

18+ confirmation before matching, no accounts, no personal data collected, message length
and rate limits, GIF URLs restricted to giphy.com, report button (logged server-side,
in memory). You are responsible for moderating a public deployment and complying with
local law.
