import 'dotenv/config';
import crypto from 'node:crypto';
import express, { type NextFunction, type Request, type Response } from 'express';
import { Pool } from 'pg';
import { cert, getApps, initializeApp } from 'firebase-admin/app';
import { getAuth } from 'firebase-admin/auth';
import { FieldValue, getFirestore } from 'firebase-admin/firestore';
import { McpServer } from '@modelcontextprotocol/sdk/server/mcp.js';
import { StreamableHTTPServerTransport } from '@modelcontextprotocol/sdk/server/streamableHttp.js';
import { z } from 'zod';
import {
  DEFAULT_SETTINGS,
  getLeadUniqueKey,
  runScrapeJob,
  type ScrapedLead,
  type ScrapeProgressUpdate,
  type ScraperSettings,
} from './runner.ts';
import { parseFirebaseServiceAccount } from './serviceAccount.ts';

const PORT = Number(process.env.PORT || 4000);
const FIRESTORE_DATABASE_ID = process.env.FIRESTORE_DATABASE_ID ||
  'ai-studio-boltmapsscraper-6f6e83fb-0390-4b33-b149-a94f77f6622c';
const MAX_JOB_KEYWORDS = 100;
const MAX_INITIAL_LEADS = 5000;
const MAX_LIST_LIMIT = 5000;
// Pulse Flow (separate Railway service) lead import. Set PULSE_FLOW_API_URL
// to the Pulse Flow backend origin, e.g. https://your-pulse-flow.up.railway.app
const PULSE_FLOW_API_URL = (process.env.PULSE_FLOW_API_URL || '').replace(/\/+$/, '');
const PULSE_FLOW_IMPORT_BATCH = 1000;
// The separate Yelp Scraper Railway service. Keep its shared key server-side.
const YELP_SCRAPER_URL = (process.env.YELP_SCRAPER_URL || '').replace(/\/+$/, '');
const YELP_SCRAPER_API_KEY = (process.env.YELP_SCRAPER_API_KEY || '').trim();
const MAX_YELP_SEARCH_PAGES = 5;

if (!process.env.DATABASE_URL) throw new Error('DATABASE_URL is required. Add a Railway PostgreSQL service and expose its DATABASE_URL.');
if (!process.env.FIREBASE_SERVICE_ACCOUNT_JSON) throw new Error('FIREBASE_SERVICE_ACCOUNT_JSON is required for secure Firebase ID-token verification.');

const parsedServiceAccount = parseFirebaseServiceAccount(process.env.FIREBASE_SERVICE_ACCOUNT_JSON);
const firebaseApp = getApps()[0] || initializeApp({ credential: cert(parsedServiceAccount) });
const firebaseAuth = getAuth(firebaseApp);
const firestore = getFirestore(firebaseApp, FIRESTORE_DATABASE_ID);
const pool = new Pool({
  connectionString: process.env.DATABASE_URL,
  ssl: process.env.PGSSLMODE === 'disable' ? false : { rejectUnauthorized: false },
  max: Number(process.env.PG_POOL_MAX || 10),
  idleTimeoutMillis: 30_000,
  connectionTimeoutMillis: 10_000,
});

interface AuthenticatedRequest extends Request {
  appUser?: { uid: string; email: string; role: string };
}
interface JobRow {
  id: string;
  uid: string;
  status: string;
  keywords: string[];
  settings: Partial<ScraperSettings>;
  mode: 'scrape' | 'enrich';
  start_index: number;
  progress: ScrapeProgressUpdate;
  error: string | null;
  created_at: Date;
  updated_at: Date;
}
interface RuntimeControl { stopped: boolean; paused: boolean; pauseWaiters: Array<() => void> }
const runningJobs = new Set<string>();
const controls = new Map<string, RuntimeControl>();

const app = express();
app.disable('x-powered-by');
app.set('trust proxy', 1);
app.use(express.json({ limit: '20mb' }));

const allowedOrigins = (process.env.FRONTEND_ORIGIN || '*').split(',').map((origin) => origin.trim()).filter(Boolean);
app.use((req, res, next) => {
  const origin = req.headers.origin;
  if (origin && (allowedOrigins.includes('*') || allowedOrigins.includes(origin))) {
    res.setHeader('Access-Control-Allow-Origin', allowedOrigins.includes('*') ? '*' : origin);
    res.setHeader('Vary', 'Origin');
    res.setHeader('Access-Control-Allow-Headers', 'Authorization, Content-Type, Accept');
    res.setHeader('Access-Control-Allow-Methods', 'GET, POST, PUT, PATCH, DELETE, OPTIONS');
    res.setHeader('Access-Control-Max-Age', '86400');
  }
  if (req.method === 'OPTIONS') return res.status(204).end();
  next();
});

async function initializeDatabase() {
  await pool.query(`
    CREATE TABLE IF NOT EXISTS scrape_leads (
      uid TEXT NOT NULL,
      unique_key TEXT NOT NULL,
      data JSONB NOT NULL,
      updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
      PRIMARY KEY (uid, unique_key)
    );
    CREATE INDEX IF NOT EXISTS scrape_leads_uid_updated_idx ON scrape_leads(uid, updated_at DESC);
    CREATE TABLE IF NOT EXISTS scrape_sessions (
      uid TEXT NOT NULL,
      id TEXT NOT NULL,
      created_at BIGINT NOT NULL,
      note TEXT NOT NULL DEFAULT '',
      data JSONB NOT NULL,
      updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
      PRIMARY KEY (uid, id)
    );
    CREATE INDEX IF NOT EXISTS scrape_sessions_uid_created_idx ON scrape_sessions(uid, created_at DESC);
    CREATE TABLE IF NOT EXISTS scrape_jobs (
      id UUID PRIMARY KEY,
      uid TEXT NOT NULL,
      status TEXT NOT NULL CHECK (status IN ('queued','running','paused','completed','stopped','failed')),
      mode TEXT NOT NULL DEFAULT 'scrape' CHECK (mode IN ('scrape','enrich')),
      keywords JSONB NOT NULL DEFAULT '[]'::jsonb,
      settings JSONB NOT NULL DEFAULT '{}'::jsonb,
      start_index INTEGER NOT NULL DEFAULT 0,
      progress JSONB NOT NULL DEFAULT '{}'::jsonb,
      error TEXT,
      stats_applied_at TIMESTAMPTZ,
      created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
      updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
    );
    ALTER TABLE scrape_jobs ADD COLUMN IF NOT EXISTS stats_applied_at TIMESTAMPTZ;
    ALTER TABLE scrape_jobs ADD COLUMN IF NOT EXISTS start_index INTEGER NOT NULL DEFAULT 0;
    CREATE INDEX IF NOT EXISTS scrape_jobs_uid_created_idx ON scrape_jobs(uid, created_at DESC);
    CREATE INDEX IF NOT EXISTS scrape_jobs_queue_idx ON scrape_jobs(status, created_at);
  `);
  // A process restart can interrupt a running scrape. Re-queue it; place-ID dedupe makes replay safe.
  await pool.query("UPDATE scrape_jobs SET status='queued', updated_at=NOW() WHERE status IN ('running','paused')");
}

async function getUserProfile(uid: string) {
  const snapshot = await firestore.collection('users').doc(uid).get();
  return snapshot.exists ? snapshot.data() as Record<string, any> : null;
}

function normalizedSessionKeywords(keywords: unknown): string {
  if (!Array.isArray(keywords)) return '';
  return [...new Set(keywords.map((keyword) => String(keyword).trim().toLowerCase()).filter(Boolean))].sort().join('|');
}

// Same scrape saved twice (backend auto-archive + frontend Clear button, or
// repeated retries): same keywords + same lead count within a short window.
function isDuplicateSessionRow(
  existing: { id: string; created_at: number; data: any },
  candidate: { id: string; createdAt: number; keywords: unknown; uniqueLeads: number },
): boolean {
  if (existing.id === candidate.id) return false;
  if (Math.abs(Number(existing.created_at) - Number(candidate.createdAt)) > 10 * 60 * 1000) return false;
  const existingKey = normalizedSessionKeywords(existing.data?.keywords);
  if (!existingKey || existingKey !== normalizedSessionKeywords(candidate.keywords)) return false;
  return Number(existing.data?.uniqueLeads ?? existing.data?.totalLeads ?? -1) === Number(candidate.uniqueLeads);
}

async function findDuplicateSession(uid: string, candidate: { id: string; createdAt: number; keywords: unknown; uniqueLeads: number }) {
  const { rows } = await pool.query(
    'SELECT id, created_at, data FROM scrape_sessions WHERE uid=$1 AND created_at BETWEEN $2 AND $3',
    [uid, Number(candidate.createdAt) - 10 * 60 * 1000, Number(candidate.createdAt) + 10 * 60 * 1000],
  );
  return rows.find((row) => isDuplicateSessionRow(row, candidate)) || null;
}

// One-time cleanup for rows duplicated before dedupe existed: keep the oldest
// row of each duplicate group, delete the newer copies.
async function cleanupDuplicateSessions() {
  const { rows } = await pool.query(
    'SELECT uid, id, created_at, data FROM scrape_sessions ORDER BY uid, created_at ASC',
  );
  const keptByUser = new Map<string, typeof rows>();
  let removed = 0;
  for (const row of rows) {
    const kept = keptByUser.get(row.uid) || [];
    const candidate = {
      id: String(row.id),
      createdAt: Number(row.created_at),
      keywords: row.data?.keywords,
      uniqueLeads: Number(row.data?.uniqueLeads ?? row.data?.totalLeads ?? -1),
    };
    if (kept.some((keptRow) => isDuplicateSessionRow(keptRow, candidate))) {
      await pool.query('DELETE FROM scrape_sessions WHERE uid=$1 AND id=$2', [row.uid, row.id]);
      removed += 1;
      try {
        await firestore.collection('users').doc(row.uid).collection('sessions').doc(String(row.id)).delete();
      } catch { /* Firestore summary cleanup is best effort */ }
    } else {
      kept.push(row);
      keptByUser.set(row.uid, kept);
    }
  }
  if (removed) console.log(`Removed ${removed} duplicate history session(s).`);
}

async function authenticate(req: AuthenticatedRequest, res: Response, next: NextFunction) {
  const match = String(req.headers.authorization || '').match(/^Bearer\s+(.+)$/i);
  if (!match) return res.status(401).json({ error: 'Firebase ID token required.' });
  try {
    const decoded = await firebaseAuth.verifyIdToken(match[1], true);
    if (!decoded.email || decoded.email_verified !== true) return res.status(403).json({ error: 'A verified email is required.' });
    const profile = await getUserProfile(decoded.uid);
    if (!profile) return res.status(403).json({ error: 'No ZeusScrape profile exists for this account. Sign in through the frontend first.' });
    if (profile.status !== 'active') return res.status(403).json({ error: `Account access is ${String(profile.status || 'pending')}.` });
    req.appUser = { uid: decoded.uid, email: decoded.email, role: String(profile.role || 'user') };
    next();
  } catch (error) {
    console.warn('Firebase authentication failed:', error instanceof Error ? error.message : error);
    return res.status(401).json({ error: 'Invalid or expired Firebase ID token.' });
  }
}

const userOnly = (handler: (req: AuthenticatedRequest, res: Response) => Promise<unknown> | unknown) =>
  async (req: Request, res: Response, next: NextFunction) => {
    try { await handler(req as AuthenticatedRequest, res); } catch (error) { next(error); }
  };
const requireUser = [authenticate] as const;

function safeSettings(raw: unknown): Partial<ScraperSettings> {
  if (!raw || typeof raw !== 'object' || Array.isArray(raw)) return {};
  const value = raw as Record<string, unknown>;
  return {
    scrapeWebsite: value.scrapeWebsite === true,
    ultraMode: value.ultraMode === true,
    scrapeMode: value.scrapeMode === 'deep' ? 'deep' : 'fast',
    exactCategoryMatch: value.exactCategoryMatch === true,
    exactCategoryText: typeof value.exactCategoryText === 'string' ? value.exactCategoryText.slice(0, 120) : '',
    delayMs: typeof value.delayMs === 'number' ? Math.min(15_000, Math.max(0, value.delayMs)) : DEFAULT_SETTINGS.delayMs,
    maxPagesPerGrid: typeof value.maxPagesPerGrid === 'number' ? Math.min(50, Math.max(1, Math.floor(value.maxPagesPerGrid))) : DEFAULT_SETTINGS.maxPagesPerGrid,
    exportOnlyNoWebsite: value.exportOnlyNoWebsite === true,
    exportOnlyNotClaimed: value.exportOnlyNotClaimed === true,
    customExportFields: Array.isArray(value.customExportFields) ? value.customExportFields.filter((item): item is string => typeof item === 'string').slice(0, 100) : null,
    theme: value.theme === 'dark' ? 'dark' : 'light',
  };
}

async function saveLeads(uid: string, leads: ScrapedLead[]) {
  const deduplicated = new Map<string, ScrapedLead>();
  for (const lead of leads) deduplicated.set(getLeadUniqueKey(lead), lead);
  leads = [...deduplicated.values()];
  const client = await pool.connect();
  try {
    await client.query('BEGIN');
    // The workspace mirrors exactly the array the caller last sent. Without
    // this delete, rows removed by Clear (or by a fresh panel scrape that
    // sends only its own leads) stayed in PostgreSQL forever and kept
    // reappearing in the table and in MCP results.
    await client.query('DELETE FROM scrape_leads WHERE uid=$1', [uid]);
    for (let offset = 0; offset < leads.length; offset += 100) {
      const batch = leads.slice(offset, offset + 100);
      if (!batch.length) continue;
      const params: unknown[] = [];
      const values = batch.map((lead, index) => {
        const base = index * 3;
        params.push(uid, getLeadUniqueKey(lead), JSON.stringify(lead));
        return `($${base + 1}, $${base + 2}, $${base + 3}::jsonb, NOW())`;
      }).join(',');
      await client.query(`INSERT INTO scrape_leads(uid, unique_key, data, updated_at) VALUES ${values}
        ON CONFLICT(uid, unique_key) DO UPDATE SET data=EXCLUDED.data, updated_at=NOW()`, params);
    }
    await client.query('COMMIT');
  } catch (error) {
    await client.query('ROLLBACK');
    throw error;
  } finally { client.release(); }
}

async function loadLeads(uid: string, limit = MAX_LIST_LIMIT): Promise<ScrapedLead[]> {
  const { rows } = await pool.query('SELECT data FROM scrape_leads WHERE uid=$1 ORDER BY updated_at ASC LIMIT $2', [uid, Math.min(limit, MAX_LIST_LIMIT)]);
  return rows.map((row) => row.data as ScrapedLead);
}

const initialProgress = (keywords: string[], startIndex = 0): ScrapeProgressUpdate => ({
  keywordIndex: startIndex, totalKeywords: keywords.length || 1, currentKeyword: keywords[startIndex] || '',
  gridIndex: 0, totalGrids: 1, currentPage: 0, message: 'Queued on Railway; it will keep running if your browser or laptop disconnects.', phase: 'idle',
});

async function createJob(uid: string, body: Record<string, any>) {
  const mode = body.mode === 'enrich' ? 'enrich' : 'scrape';
  const rawKeywords = Array.isArray(body.keywords) ? body.keywords : [];
  if (mode === 'scrape' && rawKeywords.length > MAX_JOB_KEYWORDS) throw Object.assign(new Error(`At most ${MAX_JOB_KEYWORDS} keywords are allowed per job.`), { status: 400 });
  if (rawKeywords.some((value: unknown) => typeof value !== 'string' || value.trim().length > 200)) throw Object.assign(new Error('Each keyword must be a string no longer than 200 characters.'), { status: 400 });
  const keywords = rawKeywords.filter((value: unknown): value is string => typeof value === 'string').map((value: string) => value.trim()).filter(Boolean);
  if (mode === 'scrape' && !keywords.length) throw Object.assign(new Error('Provide at least one keyword.'), { status: 400 });
  if (mode === 'enrich' && !Array.isArray(body.initialLeads)) throw Object.assign(new Error('Existing leads are required for website enrichment.'), { status: 400 });
  if (mode === 'enrich' && body.initialLeads.length > MAX_INITIAL_LEADS) throw Object.assign(new Error(`At most ${MAX_INITIAL_LEADS} leads can be enriched in one job.`), { status: 413 });
  const activeCount = await pool.query(
    "SELECT COUNT(*)::int AS count FROM scrape_jobs WHERE uid=$1 AND status IN ('queued','running','paused')", [uid],
  );
  if (activeCount.rows[0].count >= 1) throw Object.assign(new Error('This account already has an active scrape job. Stop or wait for it before starting another.'), { status: 409 });
  const existing = Array.isArray(body.initialLeads) ? body.initialLeads.slice(0, MAX_INITIAL_LEADS) as ScrapedLead[] : [];
  if (existing.length) await saveLeads(uid, existing);
  const actualKeywords = mode === 'enrich' ? ['Existing Leads'] : keywords;
  const startIndex = mode === 'enrich' ? 0 : Math.min(actualKeywords.length - 1, Math.max(0, Math.floor(Number(body.startIndex) || 0)));
  const id = crypto.randomUUID();
  await pool.query(
    `INSERT INTO scrape_jobs(id,uid,status,mode,keywords,settings,start_index,progress)
     VALUES($1,$2,'queued',$3,$4::jsonb,$5::jsonb,$6,$7::jsonb)`,
    [id, uid, mode, JSON.stringify(actualKeywords), JSON.stringify(safeSettings(body.settings)), startIndex, JSON.stringify(initialProgress(actualKeywords, startIndex))],
  );
  void processQueue();
  return { id, status: 'queued', progress: initialProgress(actualKeywords, startIndex) };
}

async function updateJobStatus(id: string, status: string, extra: Record<string, unknown> = {}) {
  await pool.query('UPDATE scrape_jobs SET status=$2, updated_at=NOW(), error=$3 WHERE id=$1', [id, status, extra.error || null]);
}

// A History file must contain only the leads this job actually added. Leads
// that were already in the shared workspace before the job started (e.g. an
// earlier "dentist in houston" scrape) belong to their own earlier files and
// must not be merged into the new job's file (e.g. "plumber in houston").
function leadsAddedByJob(allLeads: ScrapedLead[], startingLeads: ScrapedLead[]): ScrapedLead[] {
  const startingKeys = new Set(startingLeads.map((lead) => getLeadUniqueKey(lead)));
  return allLeads.filter((lead) => !startingKeys.has(getLeadUniqueKey(lead)));
}

async function archiveCompletedJob(uid: string, jobId: string, keywords: string[], leads: ScrapedLead[], addedLeadCount: number) {
  if (!leads.length) return;
  const emailsFound = leads.filter((lead) => !!lead.email1 || !!lead.email2).length;
  const phonesFound = leads.filter((lead) => !!lead.phoneStandardFormat || !!lead.phone).length;
  const scored = leads.filter((lead) => lead.localSeoScore != null);
  const avgSeoScore = scored.length ? Math.round(scored.reduce((sum, lead) => sum + Number(lead.localSeoScore || 0), 0) / scored.length) : null;
  const now = Date.now();
  const session = {
    id: `job-${jobId}`,
    createdAt: now,
    note: keywords.slice(0, 2).join(', ') || 'Website Enrichment',
    keywords,
    totalLeads: leads.length,
    uniqueLeads: leads.length,
    emailsFound,
    phonesFound,
    avgSeoScore,
    leads,
  };
  await pool.query(
    `INSERT INTO scrape_sessions(uid,id,created_at,note,data) VALUES($1,$2,$3,$4,$5::jsonb)
     ON CONFLICT(uid,id) DO UPDATE SET created_at=EXCLUDED.created_at,note=EXCLUDED.note,data=EXCLUDED.data,updated_at=NOW()`,
    [uid, session.id, now, session.note, JSON.stringify(session)],
  );
  try {
    await firestore.collection('users').doc(uid).collection('sessions').doc(session.id).set({
      id: session.id, ownerId: uid, note: session.note.slice(0, 200),
      keywords: keywords.slice(0, 50).map((keyword) => keyword.slice(0, 160)),
      uniqueLeads: leads.length, emailsFound, phonesFound,
      avgSeoScore: avgSeoScore == null ? -1 : avgSeoScore,
      createdAt: FieldValue.serverTimestamp(), updatedAt: FieldValue.serverTimestamp(),
    }, { merge: true });
  } catch (error) { console.warn('Unable to update Firebase session summary:', error); }
  // PostgreSQL guards against replaying Firebase counters on a Railway restart.
  const applied = await pool.query(
    "UPDATE scrape_jobs SET stats_applied_at=NOW() WHERE id=$1 AND stats_applied_at IS NULL RETURNING id", [jobId],
  );
  if (applied.rowCount) {
    const addedLeads = Math.max(0, addedLeadCount);
    try {
      await firestore.collection('users').doc(uid).update({
        totalScrapes: FieldValue.increment(1),
        totalLeadsScraped: FieldValue.increment(addedLeads),
        updatedAt: FieldValue.serverTimestamp(),
      });
    } catch (error) { console.warn('Unable to update Firebase usage counters:', error); }
  }
}

async function processQueue() {
  if (runningJobs.size) return;
  const { rows } = await pool.query("SELECT id FROM scrape_jobs WHERE status='queued' ORDER BY created_at ASC LIMIT 1");
  const id = rows[0]?.id as string | undefined;
  if (!id || runningJobs.has(id)) return;
  runningJobs.add(id);
  const control: RuntimeControl = { stopped: false, paused: false, pauseWaiters: [] };
  controls.set(id, control);
  try {
    const found = await pool.query('SELECT * FROM scrape_jobs WHERE id=$1', [id]);
    const job = found.rows[0] as JobRow | undefined;
    if (!job) return;
    await updateJobStatus(id, 'running');
    const startingLeads = await loadLeads(job.uid);
    const updateProgress = async (progress: ScrapeProgressUpdate) => {
      await pool.query('UPDATE scrape_jobs SET progress=$2::jsonb, updated_at=NOW() WHERE id=$1', [id, JSON.stringify(progress)]);
    };
    const updateLeads = async (leads: ScrapedLead[], keywordIndex: number) => {
      await saveLeads(job.uid, leads);
      const progress = (await pool.query('SELECT progress FROM scrape_jobs WHERE id=$1', [id])).rows[0]?.progress || initialProgress(job.keywords);
      await pool.query(
        'UPDATE scrape_jobs SET progress=$2::jsonb, updated_at=NOW() WHERE id=$1',
        [id, JSON.stringify({ ...progress, keywordIndex, message: `${leads.length.toLocaleString()} unique leads saved to PostgreSQL.` })],
      );
    };
    const result = await runScrapeJob({
      keywords: job.keywords || [],
      startIndex: job.start_index || 0,
      existingLeads: startingLeads,
      settings: job.settings || {},
      mode: job.mode,
      control: {
        isStopped: () => control.stopped,
        waitIfPaused: async () => {
          while (control.paused && !control.stopped) {
            await new Promise<void>((resolve) => {
              const timer = setTimeout(resolve, 500);
              control.pauseWaiters.push(() => { clearTimeout(timer); resolve(); });
            });
          }
        },
      },
      onProgress: async (progress) => {
        await updateProgress(progress);
        if (progress.phase === 'warning') console.warn(`[scrape ${id}] ${progress.message}`);
      },
      onLeadsUpdate: updateLeads,
    });
    const finalLeads = result.finalLeads;
    await saveLeads(job.uid, finalLeads);
    if (control.stopped || !result.completed) {
      await updateJobStatus(id, 'stopped');
    } else {
      let jobLeadCount = 0;
      if (job.mode === 'scrape') {
        const jobLeads = leadsAddedByJob(finalLeads, startingLeads);
        jobLeadCount = jobLeads.length;
        if (jobLeads.length) {
          await archiveCompletedJob(job.uid, id, job.keywords || [], jobLeads, jobLeads.length);
        } else {
          // Job found no new leads (all duplicates of existing workspace
          // leads): still count the completed scrape, but create no file.
          await pool.query(
            "UPDATE scrape_jobs SET stats_applied_at=NOW() WHERE id=$1 AND stats_applied_at IS NULL", [id],
          );
        }
      }
      const completionMessage = job.mode === 'scrape'
        ? `Completed. This job added ${jobLeadCount.toLocaleString()} new unique leads (${finalLeads.length.toLocaleString()} total in workspace). Call list_scraped_leads with jobId "${id}" to fetch this job's leads.`
        : `Completed. ${finalLeads.length.toLocaleString()} unique leads are saved in PostgreSQL.`;
      await updateProgress({ keywordIndex: job.keywords.length, totalKeywords: job.keywords.length, currentKeyword: '', gridIndex: 0, totalGrids: 1, currentPage: 0, message: completionMessage, phase: 'idle' });
      await updateJobStatus(id, 'completed');
    }
  } catch (error) {
    console.error(`Scrape job ${id} failed:`, error);
    await updateJobStatus(id, 'failed', { error: error instanceof Error ? error.message : String(error) });
  } finally {
    controls.delete(id);
    runningJobs.delete(id);
    setTimeout(() => void processQueue().catch((error) => console.error('Queue restart failed:', error)), 250);
  }
}

async function getJob(uid: string, id: string) {
  const { rows } = await pool.query('SELECT id, status, mode, keywords, settings, start_index, progress, error, created_at, updated_at FROM scrape_jobs WHERE id=$1 AND uid=$2', [id, uid]);
  return rows[0] || null;
}

function asyncRoute(handler: (req: AuthenticatedRequest, res: Response) => Promise<unknown> | unknown) {
  return (req: Request, res: Response, next: NextFunction) => {
    Promise.resolve(handler(req as AuthenticatedRequest, res)).catch(next);
  };
}

app.get('/health', async (_req, res) => {
  try {
    await pool.query('SELECT 1');
    res.setHeader('Cache-Control', 'no-store');
    res.json({ ok: true, database: 'connected', timestamp: Date.now() });
  } catch {
    res.status(503).json({ ok: false, database: 'unavailable' });
  }
});

app.get('/api/health', async (_req, res) => {
  try { await pool.query('SELECT 1'); res.json({ ok: true, database: 'connected', timestamp: Date.now() }); }
  catch { res.status(503).json({ ok: false, database: 'unavailable' }); }
});

// Authenticated server-to-server proxy to the separate Yelp scraper service.
// A single query is capped at five 10-result pages; the client fetches pages sequentially.
app.get('/api/yelp/search', ...requireUser, asyncRoute(async (req, res) => {
  if (!YELP_SCRAPER_URL || !YELP_SCRAPER_API_KEY) {
    return res.status(503).json({ error: 'Yelp scraper is not configured on the backend.' });
  }

  const query = typeof req.query.query === 'string' ? req.query.query.trim().slice(0, 200) : '';
  const location = typeof req.query.location === 'string' ? req.query.location.trim().slice(0, 200) : '';
  const category = typeof req.query.category === 'string' ? req.query.category.trim().slice(0, 100) : '';
  const page = Number(req.query.page ?? 1);
  const sortBy = typeof req.query.sort_by === 'string' ? req.query.sort_by : 'recommended';
  if ((!query && !category) || !location) {
    return res.status(400).json({ error: 'Provide a search query or category and a location.' });
  }
  if (!Number.isInteger(page) || page < 1 || page > MAX_YELP_SEARCH_PAGES) {
    return res.status(400).json({ error: `Page must be between 1 and ${MAX_YELP_SEARCH_PAGES}.` });
  }
  if (!['recommended', 'highest_rated', 'most_reviewed'].includes(sortBy)) {
    return res.status(400).json({ error: 'sort_by must be recommended, highest_rated, or most_reviewed.' });
  }

  const upstreamUrl = new URL('/search', `${YELP_SCRAPER_URL}/`);
  if (query) upstreamUrl.searchParams.set('query', query);
  if (category) upstreamUrl.searchParams.set('category', category);
  upstreamUrl.searchParams.set('location', location);
  upstreamUrl.searchParams.set('page', String(page));
  upstreamUrl.searchParams.set('sort_by', sortBy);

  try {
    const upstream = await fetch(upstreamUrl, {
      headers: { Accept: 'application/json', 'X-API-Key': YELP_SCRAPER_API_KEY },
      signal: AbortSignal.timeout(90_000),
    });
    const payload = await upstream.json().catch(() => null) as Record<string, any> | null;
    if (!upstream.ok) {
      const status = upstream.status === 429 ? 429 : 502;
      const message = upstream.status === 401 || upstream.status === 403
        ? 'Yelp scraper credentials were rejected; check backend configuration.'
        : typeof payload?.error === 'string' ? payload.error : `Yelp search failed (${upstream.status}).`;
      return res.status(status).json({ error: message });
    }
    if (!payload || !Array.isArray(payload.results)) {
      return res.status(502).json({ error: 'Yelp scraper returned an unexpected response.' });
    }
    res.setHeader('Cache-Control', 'no-store');
    return res.json(payload);
  } catch (error) {
    const timedOut = error instanceof Error && (error.name === 'TimeoutError' || error.name === 'AbortError');
    return res.status(timedOut ? 504 : 502).json({
      error: timedOut ? 'Yelp search timed out. Try again later.' : 'Could not reach the Yelp scraper service.',
    });
  }
}));

app.get('/api/data/leads', ...requireUser, asyncRoute(async (req, res) => {
  const limit = Number(req.query.limit || MAX_LIST_LIMIT);
  res.setHeader('Cache-Control', 'no-store');
  res.json({ leads: await loadLeads(req.appUser!.uid, Number.isFinite(limit) ? limit : MAX_LIST_LIMIT) });
}));
/**
 * Send scraped leads to Pulse Flow as a new lead list.
 *
 * IMPORTANT: ZeusScrape and Pulse Flow are on DIFFERENT Firebase projects,
 * so the user's ZeusScrape ID token cannot verify in Pulse Flow. Instead,
 * this backend (which has verified the token and the email via
 * `requireUser`) calls Pulse Flow's import endpoint server-to-server with:
 *  - header `X-Zeusscrape-Secret` = ZEUSSCRAPE_IMPORT_SECRET (same value on
 *    both Railway services), and
 *  - `targetEmail` = the verified email of the signed-in user.
 * Pulse Flow resolves that email to its own Firebase uid and imports into
 * that workspace. The user must have a Pulse Flow account with the same
 * email. Requires PULSE_FLOW_API_URL + ZEUSSCRAPE_IMPORT_SECRET here.
 * Body: { listName?, excludeClosed?, deduplicate?, excludePreviouslyContacted?, leads? }
 * If `leads` is omitted, all leads currently stored for the user are sent.
 */
const ZEUSSCRAPE_IMPORT_SECRET = (process.env.ZEUSSCRAPE_IMPORT_SECRET || '').trim();
app.post('/api/data/leads/send-to-pulseflow', ...requireUser, asyncRoute(async (req, res) => {
  if (!PULSE_FLOW_API_URL) {
    return res.status(503).json({ error: 'PULSE_FLOW_API_URL is not configured on the ZeusScrape backend.' });
  }
  if (!ZEUSSCRAPE_IMPORT_SECRET) {
    return res.status(503).json({ error: 'ZEUSSCRAPE_IMPORT_SECRET is not configured on the ZeusScrape backend.' });
  }
  const targetEmail = String(req.appUser!.email || '').trim().toLowerCase();
  const provided = Array.isArray(req.body?.leads) ? req.body.leads : await loadLeads(req.appUser!.uid);
  if (!provided.length) return res.status(400).json({ error: 'No leads to send.' });

  const listName = typeof req.body?.listName === 'string' && req.body.listName.trim()
    ? req.body.listName.trim().slice(0, 200)
    : `ZeusScrape ${new Date().toISOString().slice(0, 10)}`;
  const totals = { imported: 0, excludedClosed: 0, excludedDuplicates: 0, excludedPreviouslyContacted: 0 };
  let listId = '';
  for (let offset = 0; offset < provided.length; offset += PULSE_FLOW_IMPORT_BATCH) {
    const batch = provided.slice(offset, offset + PULSE_FLOW_IMPORT_BATCH);
    const upstream = await fetch(`${PULSE_FLOW_API_URL}/api/leads/import-scraped`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json', 'X-Zeusscrape-Secret': ZEUSSCRAPE_IMPORT_SECRET },
      body: JSON.stringify({
        leads: batch,
        targetEmail,
        listName: offset === 0 ? listName : `${listName} (part ${Math.floor(offset / PULSE_FLOW_IMPORT_BATCH) + 1})`,
        fileName: 'zeusscrape-session',
        excludeClosed: req.body?.excludeClosed !== false,
        deduplicate: req.body?.deduplicate !== false,
        excludePreviouslyContacted: req.body?.excludePreviouslyContacted === true,
      }),
    });
    const payload = await upstream.json().catch(() => ({} as Record<string, unknown>));
    if (!upstream.ok) {
      return res.status(502).json({
        error: typeof payload.error === 'string' ? payload.error : `Pulse Flow import failed (${upstream.status}).`,
      });
    }
    if (!listId && typeof payload.listId === 'string') listId = payload.listId;
    totals.imported += Number(payload.imported || 0);
    totals.excludedClosed += Number(payload.excludedClosed || 0);
    totals.excludedDuplicates += Number(payload.excludedDuplicates || 0);
    totals.excludedPreviouslyContacted += Number(payload.excludedPreviouslyContacted || 0);
  }
  res.json({ ok: true, listId, listName, sent: provided.length, ...totals });
}));
app.put('/api/data/leads', ...requireUser, asyncRoute(async (req, res) => {
  const leads = req.body?.leads;
  if (!Array.isArray(leads)) return res.status(400).json({ error: 'leads must be an array.' });
  if (leads.length > MAX_INITIAL_LEADS) return res.status(413).json({ error: `At most ${MAX_INITIAL_LEADS} leads can be stored in one request.` });
  await saveLeads(req.appUser!.uid, leads);
  res.json({ ok: true, saved: leads.length });
}));
app.delete('/api/data/leads', ...requireUser, asyncRoute(async (req, res) => {
  await pool.query('DELETE FROM scrape_leads WHERE uid=$1', [req.appUser!.uid]);
  res.json({ ok: true });
}));

app.get('/api/data/sessions', ...requireUser, asyncRoute(async (req, res) => {
  const { rows } = await pool.query('SELECT data FROM scrape_sessions WHERE uid=$1 ORDER BY created_at DESC LIMIT 500', [req.appUser!.uid]);
  res.json({ sessions: rows.map((row) => row.data) });
}));
app.put('/api/data/sessions/:id', ...requireUser, asyncRoute(async (req, res) => {
  const session = req.body?.session;
  if (!session || typeof session !== 'object' || session.id !== req.params.id || !Array.isArray(session.leads)) return res.status(400).json({ error: 'A matching session object is required.' });
  const candidate = {
    id: String(session.id),
    createdAt: Number(session.createdAt || Date.now()),
    keywords: session.keywords,
    uniqueLeads: Number(session.uniqueLeads ?? session.totalLeads ?? session.leads.length),
  };
  const duplicate = await findDuplicateSession(req.appUser!.uid, candidate);
  if (duplicate) return res.json({ ok: true, deduplicated: true, existingId: duplicate.id });
  await pool.query(
    `INSERT INTO scrape_sessions(uid,id,created_at,note,data) VALUES($1,$2,$3,$4,$5::jsonb)
     ON CONFLICT(uid,id) DO UPDATE SET created_at=EXCLUDED.created_at,note=EXCLUDED.note,data=EXCLUDED.data,updated_at=NOW()`,
    [req.appUser!.uid, String(session.id), Number(session.createdAt || Date.now()), String(session.note || '').slice(0, 200), JSON.stringify(session)],
  );
  res.json({ ok: true });
}));
app.delete('/api/data/sessions/:id', ...requireUser, asyncRoute(async (req, res) => {
  const { rowCount } = await pool.query('DELETE FROM scrape_sessions WHERE uid=$1 AND id=$2', [req.appUser!.uid, req.params.id]);
  try {
    await firestore.collection('users').doc(req.appUser!.uid).collection('sessions').doc(String(req.params.id)).delete();
  } catch (error) { console.warn('Unable to delete Firebase session summary:', error); }
  res.setHeader('Cache-Control', 'no-store');
  res.json({ ok: true, deleted: rowCount ? 1 : 0 });
}));

app.post('/api/jobs', ...requireUser, asyncRoute(async (req, res) => {
  const job = await createJob(req.appUser!.uid, req.body || {});
  res.status(202).json({ job });
}));
app.get('/api/jobs/active', ...requireUser, asyncRoute(async (req, res) => {
  const { rows } = await pool.query("SELECT id,status,mode,keywords,settings,start_index,progress,error,created_at,updated_at FROM scrape_jobs WHERE uid=$1 AND status IN ('queued','running','paused') ORDER BY created_at DESC LIMIT 1", [req.appUser!.uid]);
  res.json({ job: rows[0] || null });
}));
app.get('/api/jobs/:id', ...requireUser, asyncRoute(async (req, res) => {
  const job = await getJob(req.appUser!.uid, String(req.params.id));
  if (!job) return res.status(404).json({ error: 'Job not found.' });
  res.setHeader('Cache-Control', 'no-store');
  res.json({ job });
}));
app.post('/api/jobs/:id/control', ...requireUser, asyncRoute(async (req, res) => {
  const action = req.body?.action;
  if (!['pause', 'resume', 'stop'].includes(action)) return res.status(400).json({ error: 'action must be pause, resume, or stop.' });
  const job = await getJob(req.appUser!.uid, String(req.params.id));
  if (!job) return res.status(404).json({ error: 'Job not found.' });
  const control = controls.get(String(req.params.id));
  if (action === 'stop') {
    if (control) { control.stopped = true; control.paused = false; control.pauseWaiters.splice(0).forEach((wake) => wake()); }
    else await pool.query("UPDATE scrape_jobs SET status='stopped',updated_at=NOW() WHERE id=$1 AND status IN ('queued','paused')", [String(req.params.id)]);
  } else if (control) {
    control.paused = action === 'pause';
    if (action === 'pause') await updateJobStatus(String(req.params.id), 'paused');
    else { control.pauseWaiters.splice(0).forEach((wake) => wake()); await updateJobStatus(String(req.params.id), 'running'); }
  } else if (action === 'pause') {
    await pool.query("UPDATE scrape_jobs SET status='paused',updated_at=NOW() WHERE id=$1 AND status='queued'", [String(req.params.id)]);
  } else {
    const resumed = await pool.query("UPDATE scrape_jobs SET status='queued',updated_at=NOW() WHERE id=$1 AND status='paused'", [String(req.params.id)]);
    if (resumed.rowCount) void processQueue();
  }
  res.json({ ok: true, action });
}));

function apiKeyMatches(request: Request) {
  const configured = process.env.MCP_API_KEY;
  const authHeader = String(request.headers.authorization || '');
  const provided = authHeader.replace(/^Bearer\s+/i, '');
  if (!configured || !provided) return false;
  const expected = Buffer.from(configured);
  const actual = Buffer.from(provided);
  return expected.length === actual.length && crypto.timingSafeEqual(expected, actual);
}
async function getMcpOwner() {
  const uid = process.env.MCP_OWNER_UID;
  if (!uid) throw new Error('MCP_OWNER_UID must be configured in Railway.');
  const profile = await getUserProfile(uid);
  if (!profile || profile.status !== 'active' || !profile.email) throw new Error('MCP_OWNER_UID is not an active ZeusScrape account.');
  return { uid, email: String(profile.email), role: String(profile.role || 'user') };
}

async function buildMcpServer(owner: { uid: string; email: string; role: string }) {
  const server = new McpServer({ name: 'zeusscrape', version: '1.0.0' });
  server.tool(
    'start_google_maps_scrape',
    'Start a background Google Maps business-lead scrape. The Railway worker continues even if the caller disconnects. Poll get_scrape_job until completed, then call list_scraped_leads.',
    {
      keywords: z.array(z.string().min(1).max(200)).min(1).max(MAX_JOB_KEYWORDS),
      scrapeWebsite: z.boolean().optional(),
      ultraMode: z.boolean().optional(),
      scrapeMode: z.enum(['fast', 'deep']).optional(),
      exactCategoryMatch: z.boolean().optional(),
      exactCategoryText: z.string().max(120).optional(),
      delayMs: z.number().int().min(0).max(15_000).optional(),
      maxPagesPerGrid: z.number().int().min(1).max(50).optional(),
    },
    async (args) => {
      const job = await createJob(owner.uid, {
        keywords: args.keywords,
        settings: {
          scrapeWebsite: args.scrapeWebsite,
          ultraMode: args.ultraMode,
          scrapeMode: args.scrapeMode,
          exactCategoryMatch: args.exactCategoryMatch,
          exactCategoryText: args.exactCategoryText,
          delayMs: args.delayMs,
          maxPagesPerGrid: args.maxPagesPerGrid,
        },
      });
      return { content: [{ type: 'text', text: JSON.stringify(job) }] };
    },
  );
  server.tool(
    'get_scrape_job',
    'Get status and live progress for a scrape job you started.',
    { jobId: z.string().uuid() },
    async ({ jobId }) => {
      const job = await getJob(owner.uid, jobId);
      return { content: [{ type: 'text', text: JSON.stringify(job || { error: 'Job not found.' }) }] };
    },
  );
  server.tool(
    'list_scraped_leads',
    'List saved leads from the owner account. Pass jobId (from start_google_maps_scrape) to get exactly the leads that job added, or a text query to search all saved leads. count is always the total number of matching leads; leads is the first page.',
    { jobId: z.string().uuid().optional(), query: z.string().optional(), limit: z.number().int().min(1).max(500).optional() },
    async ({ jobId, query, limit }) => {
      const pageSize = limit || 100;
      if (jobId) {
        const job = await getJob(owner.uid, jobId);
        if (!job) return { content: [{ type: 'text', text: JSON.stringify({ error: 'Job not found.' }) }], isError: true };
        if (job.mode === 'scrape') {
          // Prefer the archived History file for this job: it holds exactly
          // the leads the job added, even if the workspace was cleared or a
          // newer scrape has since replaced it.
          const { rows } = await pool.query('SELECT data FROM scrape_sessions WHERE uid=$1 AND id=$2', [owner.uid, `job-${jobId}`]);
          const archived = Array.isArray(rows[0]?.data?.leads) ? rows[0].data.leads as ScrapedLead[] : null;
          if (archived) {
            const q = query?.trim().toLowerCase();
            const filtered = q ? archived.filter((lead) => JSON.stringify(lead).toLowerCase().includes(q)) : archived;
            return { content: [{ type: 'text', text: JSON.stringify({ jobId, status: job.status, count: filtered.length, returned: Math.min(pageSize, filtered.length), leads: filtered.slice(0, pageSize) }) }] };
          }
        }
        // Job still running (or enrich mode): fall back to workspace leads
        // belonging to this job's keywords.
        const jobKeywords = new Set((Array.isArray(job.keywords) ? job.keywords : []).map((keyword: string) => String(keyword).trim().toLowerCase()));
        const leads = await loadLeads(owner.uid, MAX_LIST_LIMIT);
        const byJob = jobKeywords.size ? leads.filter((lead) => jobKeywords.has(String(lead.keyword || '').trim().toLowerCase())) : leads;
        const q = query?.trim().toLowerCase();
        const filtered = q ? byJob.filter((lead) => JSON.stringify(lead).toLowerCase().includes(q)) : byJob;
        return { content: [{ type: 'text', text: JSON.stringify({ jobId, status: job.status, count: filtered.length, returned: Math.min(pageSize, filtered.length), leads: filtered.slice(0, pageSize) }) }] };
      }
      const leads = await loadLeads(owner.uid, query?.trim() ? MAX_LIST_LIMIT : pageSize);
      const q = query?.trim().toLowerCase();
      const filtered = q ? leads.filter((lead) => JSON.stringify(lead).toLowerCase().includes(q)) : leads;
      return { content: [{ type: 'text', text: JSON.stringify({ count: filtered.length, returned: Math.min(pageSize, filtered.length), leads: filtered.slice(0, pageSize) }) }] };
    },
  );
  server.tool(
    'control_scrape_job',
    'Pause, resume, or stop one of the owner account scrape jobs.',
    { jobId: z.string().uuid(), action: z.enum(['pause', 'resume', 'stop']) },
    async ({ jobId, action }) => {
      const job = await getJob(owner.uid, jobId);
      if (!job) return { content: [{ type: 'text', text: JSON.stringify({ error: 'Job not found.' }) }], isError: true };
      const control = controls.get(jobId);
      if (action === 'stop') {
        if (control) { control.stopped = true; control.paused = false; control.pauseWaiters.splice(0).forEach((wake) => wake()); }
        else await pool.query("UPDATE scrape_jobs SET status='stopped',updated_at=NOW() WHERE id=$1 AND status='queued'", [jobId]);
      } else if (control) {
        control.paused = action === 'pause';
        if (action === 'pause') await updateJobStatus(jobId, 'paused');
        else { control.pauseWaiters.splice(0).forEach((wake) => wake()); await updateJobStatus(jobId, 'running'); }
      }
      return { content: [{ type: 'text', text: JSON.stringify({ ok: true, action, jobId }) }] };
    },
  );
  return server;
}

app.all('/mcp', async (req, res) => {
  if (!apiKeyMatches(req)) return res.status(401).json({ error: 'Valid MCP bearer API key required.' });
  try {
    const owner = await getMcpOwner();
    const mcpServer = await buildMcpServer(owner);
    const transport = new StreamableHTTPServerTransport({ sessionIdGenerator: undefined });
    await mcpServer.connect(transport);
    await transport.handleRequest(req, res, req.method === 'GET' || req.method === 'DELETE' ? undefined : req.body);
    res.on('close', () => { void transport.close(); void mcpServer.close(); });
  } catch (error) {
    console.error('MCP request failed:', error);
    if (!res.headersSent) res.status(500).json({ error: error instanceof Error ? error.message : 'MCP server error' });
  }
});

app.use((error: unknown, _req: Request, res: Response, _next: NextFunction) => {
  const status = Number((error as { status?: number })?.status) || 500;
  const message = error instanceof Error ? error.message : 'Internal server error.';
  if (status >= 500) console.error('API error:', error);
  res.status(status).json({ error: message });
});

async function main() {
  await initializeDatabase();
  await cleanupDuplicateSessions().catch((error) => console.warn('Duplicate session cleanup failed:', error));
  app.listen(PORT, '0.0.0.0', () => {
    console.log(`ZeusScrape backend listening on 0.0.0.0:${PORT}`);
    if (!process.env.MCP_API_KEY) console.warn('MCP_API_KEY is not set; /mcp access remains disabled.');
    if (!process.env.MCP_OWNER_UID) console.warn('MCP_OWNER_UID is not set; configure it to enable MCP tools.');
  });
  void processQueue().catch((error) => console.error('Initial job queue scan failed:', error));
}

void main().catch((error) => {
  console.error('Backend startup failed:', error);
  process.exit(1);
});
