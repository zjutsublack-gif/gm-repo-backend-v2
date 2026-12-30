# ZeusScrape backend — Railway

This service runs the scrape worker continuously on Railway, persists leads/jobs/history in PostgreSQL, verifies frontend requests with Firebase Auth, and exposes a protected Streamable HTTP MCP endpoint at `/mcp`.

## Deploy to Railway

1. Create a Railway project and add a **PostgreSQL** service.
2. Extract the backend ZIP. Deploy either by linking a GitHub repository whose root is this backend folder, or install Railway CLI and run `railway login`, `railway link`, then `railway up` from this extracted folder. The deploy root must contain this `package.json` and `railway.json`.
3. Use **Node.js 24.x** (the package declares `engines` and Firebase requires Node 24.12 or newer). Set `DATABASE_URL` to the PostgreSQL service's reference variable (Railway commonly offers it as `${{Postgres.DATABASE_URL}}`). `PORT` is provided by Railway.
4. In Firebase Console, create/download a **service account JSON** for the same Firebase project used by the frontend. Add its full contents as `FIREBASE_SERVICE_ACCOUNT_JSON` in Railway only. Never put that private key in the Vercel frontend.
5. Set `FIRESTORE_DATABASE_ID` to the existing database ID: `ai-studio-boltmapsscraper-6f6e83fb-0390-4b33-b149-a94f77f6622c`.
6. Set `FRONTEND_ORIGIN` to the exact Vercel URL, e.g. `https://your-app.vercel.app`. Add multiple comma-separated origins only if you need preview domains.
7. To enable Yelp search, set `YELP_SCRAPER_URL` to the public base URL of the separate Yelp scraper Railway service and `YELP_SCRAPER_API_KEY` to that service's API key. Keep both in the backend's Railway Variables; never add the API key to the Vercel frontend.
8. Deploy and wait for `/health` to return `{"ok":true,"database":"connected",...}`. Tables/indexes are created automatically at startup. Running jobs are safely re-queued after a service restart and deduplicated by Place ID/CID.

## Connect the Vercel frontend

Set `VITE_API_BASE_URL` on the Vercel frontend project to the Railway public HTTPS domain, with no trailing slash, e.g. `https://your-service.up.railway.app`. See the frontend ZIP's README for build settings. Confirm Firebase Authentication's authorized domains include the Vercel hostname.

The Yelp Leads page calls the authenticated backend route `GET /api/yelp/search` with the user's Firebase ID token. The backend proxies to the Yelp scraper using the private Railway variables above. One search is capped to five sequential result pages (up to 50 listings); a request cannot ask for a higher page.

## Enable MCP for AI agents

1. Generate a long random secret (for example, `openssl rand -hex 32`) and add it as `MCP_API_KEY` in Railway.
2. Add `MCP_OWNER_UID` with the Firebase UID of the active account whose authorized data the agent should use. This is the UID from Firebase Authentication, not the email address. The account must already have an active profile in Firestore.
3. Redeploy/restart, then configure an MCP client to use the Railway URL `/mcp` and HTTP header `Authorization: Bearer <MCP_API_KEY>`.

Example remote MCP client configuration:

```json
{
  "mcpServers": {
    "zeusscrape": {
      "url": "https://YOUR-RAILWAY-DOMAIN/mcp",
      "headers": { "Authorization": "Bearer YOUR_MCP_API_KEY" }
    }
  }
}
```

Available MCP tools: `start_google_maps_scrape` (returns a job ID immediately), `get_scrape_job` (poll progress), `list_scraped_leads` (read saved leads), and `control_scrape_job` (pause/resume/stop). Keep the MCP key secret and rotate it if exposed. The MCP endpoint is disabled until both `MCP_API_KEY` and `MCP_OWNER_UID` are configured.

## Data and security notes

- Firebase Auth and the existing Firestore user profile remain the identity/access source; users must have verified email and `status: active`.
- PostgreSQL stores per-user active leads, complete history sessions, job state, progress and settings for each job. Existing browser IndexedDB leads/history are migrated on the user's next authenticated frontend load.
- Website enrichment rejects private/non-public IP addresses, pins DNS resolution for outbound requests, revalidates every redirect and caps response bodies. The backend has a per-account active-job limit.
- Google Maps scraping uses the repository's current public-web scraping approach; results and availability may vary if Google changes its markup or applies rate limits. Follow the applicable terms and laws for your use.
- Yelp search uses the configured separate scraper service; it is not Yelp's official API. Availability and results may vary; respect applicable terms, laws, and service rate limits.
- The worker is an always-on Railway process, not a laptop process. Railway plan usage, PostgreSQL storage and outbound network access are subject to your Railway account settings.
