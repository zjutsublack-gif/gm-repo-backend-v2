import {
  handleGeocode,
  handlePlaceDetails,
  handleScrapeMaps,
  handleScrapeWebsiteBatch,
} from './scrapeCore.ts';

export interface ScrapedLead {
  [key: string]: any;
  keyword: string;
  name: string;
  fullAddress: string;
  phone: string;
  latitude: string | number;
  longitude: string | number;
  placeId: string;
  cid: string;
  website?: string;
  websiteScraped?: boolean;
  firstCategory: string;
  secondCategory: string;
  allCategories: string;
  summary: string;
  hasSummary: string;
}

export interface ScraperSettings {
  scrapeWebsite: boolean;
  ultraMode: boolean;
  scrapeMode: 'fast' | 'deep';
  exactCategoryMatch: boolean;
  exactCategoryText: string;
  delayMs: number;
  maxPagesPerGrid: number;
  exportOnlyNoWebsite: boolean;
  exportOnlyNotClaimed: boolean;
  customExportFields: string[] | null;
  theme: 'dark' | 'light';
}

export interface ScrapeProgressUpdate {
  keywordIndex: number;
  totalKeywords: number;
  currentKeyword: string;
  gridIndex: number;
  totalGrids: number;
  currentPage: number;
  message: string;
  phase: 'maps' | 'deep' | 'websites' | 'idle' | 'warning';
}

export interface RunnerControl {
  isStopped(): boolean;
  waitIfPaused(): Promise<void>;
}

export const DEFAULT_SETTINGS: ScraperSettings = {
  scrapeWebsite: false,
  ultraMode: false,
  scrapeMode: 'fast',
  exactCategoryMatch: false,
  exactCategoryText: '',
  delayMs: 850,
  maxPagesPerGrid: 50,
  exportOnlyNoWebsite: false,
  exportOnlyNotClaimed: false,
  customExportFields: null,
  theme: 'light',
};

export function getLeadUniqueKey(lead: ScrapedLead): string {
  if (lead.placeId) return `pid:${lead.placeId}`;
  if (lead.cid) return `cid:${lead.cid}`;
  return `geo:${lead.name}|${lead.fullAddress}|${lead.phone}|${lead.latitude}|${lead.longitude}`;
}

function parseKeywordEntry(raw: string): { searchTerm: string; geoLocation: string } | null {
  const trimmed = raw.trim();
  if (!trimmed) return null;
  const match = trimmed.match(/\s+in\s+/i);
  if (match && match.index !== undefined) {
    const searchTerm = trimmed.slice(0, match.index).trim();
    const geoLocation = trimmed.slice(match.index + match[0].length).trim();
    if (searchTerm && geoLocation) return { searchTerm, geoLocation };
  }
  return { searchTerm: trimmed, geoLocation: '' };
}

const sleep = (ms: number) => new Promise((resolve) => setTimeout(resolve, ms));
const resultBody = (result: { body: unknown }) => result.body as Record<string, any>;

function mergeWebsiteResult(lead: ScrapedLead, result: Record<string, any>) {
  lead.websiteScraped = true;
  const emails = Array.isArray(result.emails) ? result.emails.filter(Boolean) : [];
  lead.email1 = emails[0] || lead.email1 || '';
  lead.email2 = emails[1] || (emails[0] && lead.email2 !== emails[0] ? lead.email2 : '') || '';
  const fields = [
    'facebook', 'instagram', 'linkedin', 'youtube', 'tiktok', 'twitter', 'yelp',
    'whatsapp', 'telegram', 'pinterest', 'snapchat', 'favicon_url', 'logo_url',
    'facebook_pixel_id', 'gtm_container_id',
  ];
  for (const field of fields) {
    const fromResult = field === 'favicon_url' || field === 'logo_url' || field.endsWith('_id')
      ? result[field]
      : result.socialLinks?.[field];
    lead[field] = fromResult || lead[field] || '';
  }
}

export async function runScrapeJob(options: {
  keywords: string[];
  startIndex?: number;
  existingLeads: ScrapedLead[];
  settings: Partial<ScraperSettings>;
  mode?: 'scrape' | 'enrich';
  control: RunnerControl;
  onProgress(progress: ScrapeProgressUpdate): Promise<void> | void;
  onLeadsUpdate(leads: ScrapedLead[], keywordIndex: number): Promise<void> | void;
}): Promise<{ completed: boolean; finalLeads: ScrapedLead[] }> {
  const settings = { ...DEFAULT_SETTINGS, ...options.settings };
  const { keywords, control, onProgress, onLeadsUpdate } = options;
  const collected = [...options.existingLeads];
  const seen = new Map<string, ScrapedLead>();
  collected.forEach((lead) => seen.set(getLeadUniqueKey(lead), lead));
  const mode = options.mode || 'scrape';
  const sessionId = `railway-${Date.now()}-${Math.random().toString(36).slice(2, 8)}`;

  if (mode === 'enrich') {
    const pending = collected.filter((lead) => lead.website?.trim() && !lead.websiteScraped);
    const batchSize = 25;
    for (let start = 0; start < pending.length; start += batchSize) {
      await control.waitIfPaused();
      if (control.isStopped()) return { completed: false, finalLeads: collected };
      const batch = pending.slice(start, start + batchSize);
      await onProgress({
        keywordIndex: 0, totalKeywords: 1, currentKeyword: 'Existing Leads', gridIndex: 0,
        totalGrids: 1, currentPage: 1,
        message: `Enriching business websites (${Math.min(start + batch.length, pending.length)}/${pending.length})...`,
        phase: 'websites',
      });
      try {
        const body = resultBody(await handleScrapeWebsiteBatch(batch.map((lead) => lead.website)));
        if (body.success && Array.isArray(body.results)) {
          body.results.forEach((result: Record<string, any>, index: number) => {
            if (batch[index] && result) mergeWebsiteResult(batch[index], result);
          });
          await onLeadsUpdate([...collected], 0);
        }
      } catch (error) {
        console.warn('Website batch enrichment failed:', error);
      }
    }
    return { completed: true, finalLeads: collected };
  }

  for (let kIdx = options.startIndex || 0; kIdx < keywords.length; kIdx++) {
    await control.waitIfPaused();
    if (control.isStopped()) return { completed: false, finalLeads: collected };
    const rawKeyword = keywords[kIdx];
    const parsed = parseKeywordEntry(rawKeyword);
    if (!parsed) continue;

    let grids: Array<{ lat?: number; lng?: number; label: string }> = [{ label: 'Standard Search' }];
    if (settings.ultraMode && parsed.geoLocation) {
      await onProgress({
        keywordIndex: kIdx, totalKeywords: keywords.length, currentKeyword: rawKeyword,
        gridIndex: 0, totalGrids: 1, currentPage: 0,
        message: `Resolving "${parsed.geoLocation}" area for Ultra Mode 3x3 grid...`, phase: 'maps',
      });
      try {
        const geo = resultBody(await handleGeocode(parsed.geoLocation));
        if (geo.success && Array.isArray(geo.grid) && geo.grid.length) {
          grids = [{ label: 'City Overview' }, ...geo.grid.map((pt: { lat: number; lng: number }, idx: number) => ({
            lat: pt.lat, lng: pt.lng, label: `Sub-region ${idx + 1}/9`,
          }))];
        }
      } catch (error) {
        console.warn('Ultra Mode geocoding failed; using standard search:', error);
      }
    }

    const matchedForKeyword: ScrapedLead[] = [];
    let sessionCookies: Record<string, string> = {};
    for (let gIdx = 0; gIdx < grids.length; gIdx++) {
      let offset = 0;
      let page = 1;
      let consecutiveErrors = 0;
      while (page <= settings.maxPagesPerGrid) {
        await control.waitIfPaused();
        if (control.isStopped()) return { completed: false, finalLeads: collected };
        const grid = grids[gIdx];
        await onProgress({
          keywordIndex: kIdx, totalKeywords: keywords.length, currentKeyword: rawKeyword,
          gridIndex: gIdx, totalGrids: grids.length, currentPage: page,
          message: `Scanning ${grid.label} · Page ${page} for "${rawKeyword}"`, phase: 'maps',
        });
        try {
          const response = await handleScrapeMaps({
            searchTerm: parsed.searchTerm,
            geoLocation: parsed.geoLocation,
            sessionId,
            cookies: sessionCookies,
            offset,
            lat: grid.lat,
            lng: grid.lng,
          });
          const body = resultBody(response);
          if (response.status === 429 || body.captchaRequired) {
            await onProgress({
              keywordIndex: kIdx, totalKeywords: keywords.length, currentKeyword: rawKeyword,
              gridIndex: gIdx, totalGrids: grids.length, currentPage: page,
              message: 'Google rate limit or unusual-traffic check detected. Waiting before continuing...',
              phase: 'warning',
            });
            await sleep(6000);
            consecutiveErrors += 1;
            if (consecutiveErrors >= 2) break;
            continue;
          }
          if (response.status >= 400 || body.success === false) {
            consecutiveErrors += 1;
            if (consecutiveErrors >= 2) break;
            await sleep(1200);
            continue;
          }
          if (body.sessionCookies && typeof body.sessionCookies === 'object') sessionCookies = body.sessionCookies;
          const pageLeads: ScrapedLead[] = Array.isArray(body.leads) ? body.leads : [];
          if (!pageLeads.length) break;
          let added = 0;
          for (const lead of pageLeads) {
            if (settings.exactCategoryMatch && settings.exactCategoryText.trim()) {
              const target = settings.exactCategoryText.trim().toLowerCase();
              const categories = [lead.firstCategory, lead.secondCategory, lead.allCategories]
                .map((value) => String(value || '').toLowerCase());
              if (!categories.some((value) => value.includes(target))) continue;
            }
            const key = getLeadUniqueKey(lead);
            const existing = seen.get(key);
            if (!existing) {
              seen.set(key, lead);
              collected.push(lead);
              matchedForKeyword.push(lead);
              added += 1;
            } else if (!existing.websiteScraped) {
              matchedForKeyword.push(existing);
            }
          }
          consecutiveErrors = 0;
          if (added) await onLeadsUpdate([...collected], kIdx);
          offset += 20;
          page += 1;
          if (settings.delayMs > 0) {
            await sleep(Math.min(15000, Math.max(0, settings.delayMs)) + Math.random() * 250);
          }
        } catch (error) {
          console.warn('Maps scrape page failed:', error);
          consecutiveErrors += 1;
          if (consecutiveErrors >= 2) break;
          await sleep(1500);
        }
      }
    }

    if (settings.scrapeMode === 'deep' && matchedForKeyword.length && !control.isStopped()) {
      await onProgress({
        keywordIndex: kIdx, totalKeywords: keywords.length, currentKeyword: rawKeyword,
        gridIndex: Math.max(0, grids.length - 1), totalGrids: grids.length, currentPage: 1,
        message: `Deep Mode: Enriching ${Math.min(matchedForKeyword.length, 30)} place cards...`, phase: 'deep',
      });
      const deepLeads = matchedForKeyword.filter((lead) => lead.placeId && !lead.summary).slice(0, 30);
      for (const lead of deepLeads) {
        await control.waitIfPaused();
        if (control.isStopped()) break;
        try {
          const body = resultBody(await handlePlaceDetails(lead.placeId));
          if (body.success && body.details?.extraSummary) {
            lead.summary = body.details.extraSummary;
            lead.hasSummary = 'Yes';
          }
        } catch (error) {
          console.warn('Place detail enrichment failed:', error);
        }
      }
      await onLeadsUpdate([...collected], kIdx);
    }

    if (settings.scrapeWebsite && matchedForKeyword.length && !control.isStopped()) {
      const pending = matchedForKeyword.filter((lead) => lead.website?.trim() && !lead.websiteScraped);
      for (let start = 0; start < pending.length; start += 25) {
        await control.waitIfPaused();
        if (control.isStopped()) break;
        const batch = pending.slice(start, start + 25);
        await onProgress({
          keywordIndex: kIdx, totalKeywords: keywords.length, currentKeyword: rawKeyword,
          gridIndex: 0, totalGrids: 1, currentPage: 1,
          message: `Scanning business websites (${Math.min(start + batch.length, pending.length)}/${pending.length})...`,
          phase: 'websites',
        });
        try {
          const body = resultBody(await handleScrapeWebsiteBatch(batch.map((lead) => lead.website)));
          if (body.success && Array.isArray(body.results)) {
            body.results.forEach((result: Record<string, any>, index: number) => {
              if (batch[index] && result) mergeWebsiteResult(batch[index], result);
            });
            await onLeadsUpdate([...collected], kIdx);
          }
        } catch (error) {
          console.warn('Website enrichment failed:', error);
        }
      }
    }
  }
  return { completed: true, finalLeads: collected };
}
