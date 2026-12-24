const cheerio = require("cheerio");
const {
  RATE_LIMIT_MS,
  RETRIES,
  canonicalizeUrl,
  extractEmploymentTypeFromJsonLd,
  extractJobPostingJsonLd,
  extractLocationFromJsonLd,
  htmlToStructuredPlainText,
  normalizeHtmlFragment,
  normalizeText,
  parseDateToIso,
  selectDescriptionHtml,
} = require("./utils");

const USER_AGENT =
  "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/122.0.0.0 Safari/537.36";

function sleep(ms) {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

function isWelcomeKitJobUrl(url) {
  try {
    const parsed = new URL(String(url || ""));
    return /^\/jobs\/[a-z0-9][a-z0-9_-]*\/?$/i.test(parsed.pathname);
  } catch {
    return false;
  }
}

function isSpontaneousApplication(url) {
  return /candidatures-spontanees/i.test(String(url || ""));
}

async function requestText(url) {
  let lastError;

  for (let attempt = 0; attempt <= RETRIES; attempt += 1) {
    try {
      const response = await fetch(url, {
        headers: {
          Accept: "text/html",
          "User-Agent": USER_AGENT,
        },
        signal: AbortSignal.timeout(30000),
      });

      if (!response.ok) {
        throw new Error(`HTTP ${response.status}`);
      }

      const text = await response.text();
      await sleep(RATE_LIMIT_MS);
      return text;
    } catch (error) {
      lastError = error;
      if (attempt < RETRIES) {
        await sleep(RATE_LIMIT_MS);
      }
    }
  }

  throw lastError || new Error("WelcomeKit request failed");
}

function extractJobUrls(html, baseUrl) {
  const $ = cheerio.load(String(html || ""));
  const urls = new Set();

  $("a[href]").each((_, element) => {
    const absolute = canonicalizeUrl(baseUrl, $(element).attr("href"), {
      dropSearch: true,
    });
    if (!absolute || !isWelcomeKitJobUrl(absolute) || isSpontaneousApplication(absolute)) {
      return;
    }
    urls.add(absolute);
  });

  return Array.from(urls);
}

async function discoverJobUrls(club) {
  const html = await requestText(club.source_url);
  return extractJobUrls(html, club.source_url);
}

async function fetchJob(club, jobUrl) {
  const html = await requestText(jobUrl);
  const $ = cheerio.load(html);
  const jobPosting = extractJobPostingJsonLd($);
  const sourceId =
    (jobUrl.split("/").filter(Boolean).pop() || "").replace(/\/$/, "") || jobUrl;
  const rawTitle =
    normalizeText(jobPosting && (jobPosting.title || jobPosting.name)) ||
    normalizeText($("h1").first().text());
  const title = rawTitle.replace(/\s+chez\s+SkillCorner.*$/i, "").trim();
  const htmlDescription =
    normalizeHtmlFragment(jobPosting && jobPosting.description) ||
    selectDescriptionHtml($);

  return {
    club_id: club.club_id,
    source_id: sourceId,
    id: sourceId,
    url: jobUrl,
    application_link: jobUrl,
    title,
    employment_type:
      extractEmploymentTypeFromJsonLd(jobPosting) ||
      (/\b(stagiaire|internship|intern)\b/i.test(title) ? "internship" : ""),
    location: extractLocationFromJsonLd(jobPosting) || normalizeText($("[class*='location']").first().text()),
    published_at: parseDateToIso(jobPosting && (jobPosting.datePosted || jobPosting.dateCreated)),
    expires_at: parseDateToIso(jobPosting && jobPosting.validThrough),
    html_description: htmlDescription,
    plain_text_description: htmlToStructuredPlainText(htmlDescription),
    company_name: club.name,
    company_url: club.company_url || "",
    company_logo_url: club.company_logo_url || "",
    _jobPosting: jobPosting || undefined,
  };
}

module.exports = {
  discoverJobUrls,
  fetchJob,
  extractJobUrls,
  isWelcomeKitJobUrl,
};
