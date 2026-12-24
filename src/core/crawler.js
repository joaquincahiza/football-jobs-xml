const tribepad = require("../connectors/tribepad");
const custom = require("../connectors/custom");
const dayforce = require("../connectors/dayforce");
const teamtailor = require("../connectors/teamtailor");
const teamworkonline = require("../connectors/teamworkonline");
const intervieweb = require("../connectors/intervieweb");
const workforceready = require("../connectors/workforceready");
const talos = require("../connectors/talos");
const pinpoint = require("../connectors/pinpoint");
const hibob = require("../connectors/hibob");
const softgarden = require("../connectors/softgarden");
const postingpanda = require("../connectors/postingpanda");
const paylocity = require("../connectors/paylocity");
const successfactors = require("../connectors/successfactors");
const jobylon = require("../connectors/jobylon");
const icims = require("../connectors/icims");
const taleez = require("../connectors/taleez");
const losc = require("../connectors/losc");
const staderennais = require("../connectors/staderennais");
const efl = require("../connectors/efl");
const greenhouse = require("../connectors/greenhouse");
const lever = require("../connectors/lever");
const welcomekit = require("../connectors/welcomekit");
const { normalizeJobRecord } = require("../connectors/utils");
const { syncClubResults } = require("../storage/fileStore");
const {
  isDisabledSourceEntry,
  findDisabledSourcePolicy,
  describeDisabledSource,
} = require("../config/disabledSources");

const BLOCKED_NATIVE_ATS = new Set([
  "workday",
  "smartrecruiters",
  "workable",
  "jazzhr",
  "bamboohr",
  "level",
  "trakstar",
]);

const CONNECTORS = {
  tribepad,
  custom,
  dayforce,
  teamtailor,
  teamworkonline,
  intervieweb,
  workforceready,
  talos,
  pinpoint,
  hibob,
  softgarden,
  postingpanda,
  paylocity,
  successfactors,
  jobylon,
  icims,
  taleez,
  losc,
  staderennais,
  efl,
  greenhouse,
  lever,
  welcomekit,
};

const LANDING_PAGE_TITLES = new Set([
  "careers",
  "jobs",
  "jobs and careers",
  "permanent and temporary opportunities",
]);

function normalizeSourceType(sourceType) {
  return String(sourceType || "").trim().toLowerCase();
}

function isBlockedSourceType(sourceType) {
  return BLOCKED_NATIVE_ATS.has(normalizeSourceType(sourceType));
}

function normalizeComparableUrl(value) {
  try {
    const parsed = new URL(String(value || ""));
    parsed.hash = "";

    if (parsed.pathname.length > 1) {
      parsed.pathname = parsed.pathname.replace(/\/+$/, "");
    }

    return parsed.href;
  } catch {
    return String(value || "").trim();
  }
}

function normalizeLandingTitle(value) {
  return String(value || "")
    .toLowerCase()
    .replace(/&/g, " and ")
    .replace(/[^a-z0-9]+/g, " ")
    .replace(/\s+/g, " ")
    .trim();
}

function shouldSkipLandingPage(club, job) {
  if (!job || !job.source_id) {
    return true;
  }

  const sourceType = normalizeSourceType(club && club.source_type);
  const normalizedJobUrl = normalizeComparableUrl(job.url);
  const normalizedSourceUrl = normalizeComparableUrl(club && club.source_url);

  if (
    sourceType !== "workforceready" &&
    normalizedJobUrl &&
    normalizedSourceUrl &&
    normalizedJobUrl === normalizedSourceUrl
  ) {
    return true;
  }

  const normalizedTitle = normalizeLandingTitle(job.title);
  if (LANDING_PAGE_TITLES.has(normalizedTitle)) {
    return true;
  }

  return false;
}

function logLandingPageSkip(club, job, fallbackUrl) {
  const title = String((job && job.title) || "").trim();
  const url = String((job && job.url) || fallbackUrl || "").trim();
  console.log(`[skip] landing page: ${club.club_id} ${title} ${url}`.trim());
}

async function crawlClub(club) {
  const sourceType = normalizeSourceType(club.source_type);
  const result = {
    club,
    jobs: [],
    sync_safe: false,
    sync_reason: "",
    discovered_job_urls: 0,
    fetch_error_count: 0,
  };

  if (isDisabledSourceEntry(club)) {
    const policy = findDisabledSourcePolicy(club);
    console.warn(
      `[skip] ${club.club_id}: ${describeDisabledSource(policy)}`
    );
    result.sync_reason = "disabled_source";
    return result;
  }

  if (isBlockedSourceType(sourceType)) {
    console.warn(
      `[skip] ${club.club_id}: source_type "${club.source_type}" bloqueado por integración nativa`
    );
    result.sync_reason = "blocked_source_type";
    return result;
  }

  const connector = CONNECTORS[sourceType];
  if (!connector) {
    console.warn(
      `[skip] ${club.club_id}: source_type "${club.source_type}" sin conector implementado`
    );
    result.sync_reason = "missing_connector";
    return result;
  }

  let session;

  try {
    if (typeof connector.createSession === "function") {
      try {
        session = await connector.createSession();
      } catch (error) {
        console.warn(
          `[warn] ${club.club_id}: fallo al iniciar sesión de navegador -> ${error.message}`
        );
        session = undefined;
      }
    }

    let jobUrls = [];
    try {
      jobUrls = await connector.discoverJobUrls(club, {
        page: session && session.page ? session.page : undefined,
      });
    } catch (error) {
      console.error(
        `[warn] ${club.club_id}: fallo en discoverJobUrls -> ${error.message}`
      );
      result.sync_reason = "discover_failed";
      return result;
    }

    const uniqueJobUrls = Array.from(new Set(jobUrls));
    result.discovered_job_urls = uniqueJobUrls.length;
    console.log(
      `[crawl] ${club.club_id}: encontrados ${uniqueJobUrls.length} job urls`
    );
    const jobs = [];

    for (const jobUrl of uniqueJobUrls) {
      try {
        const rawJob = await connector.fetchJob(club, jobUrl, {
          page: session && session.page ? session.page : undefined,
        });
        const job = normalizeJobRecord(club, rawJob);

        if (!job) {
          logLandingPageSkip(club, rawJob, jobUrl);
          continue;
        }

        if (shouldSkipLandingPage(club, job)) {
          logLandingPageSkip(club, job, jobUrl);
          continue;
        }

        jobs.push(job);
      } catch (error) {
        result.fetch_error_count += 1;
        console.error(
          `[warn] ${club.club_id}: fallo al procesar ${jobUrl} -> ${error.message}`
        );
      }
    }

    result.jobs = jobs;
    result.sync_safe = result.fetch_error_count === 0;
    result.sync_reason = result.sync_safe ? "synced" : "fetch_errors";
    return result;
  } finally {
    if (session && typeof session.close === "function") {
      await session.close();
    }
  }
}

async function crawlClubs(clubs) {
  const collected = [];
  const clubResults = [];

  for (const club of clubs) {
    if (!club || !club.club_id || !club.source_url) {
      continue;
    }

    console.log(`[crawl] ${club.club_id} (${club.source_type})`);
    const clubResult = await crawlClub(club);
    console.log(`[crawl] ${club.club_id}: ${clubResult.jobs.length} jobs`);
    collected.push(...clubResult.jobs);
    clubResults.push(clubResult);
  }

  const { jobs: storedJobs, reports } = await syncClubResults(clubResults);
  for (const report of reports) {
    if (report && report.replaced === false) {
      console.warn(
        `[store] ${report.club_id}: preservado store existente (${report.reason})`
      );
    }
  }

  return { scrapedJobs: collected, storedJobs, clubResults, syncReports: reports };
}

module.exports = {
  crawlClubs,
  BLOCKED_NATIVE_ATS,
};
