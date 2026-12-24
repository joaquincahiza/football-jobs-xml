const {
  RATE_LIMIT_MS,
  RETRIES,
  decodeHtmlEntities,
  htmlToStructuredPlainText,
  normalizeHtmlFragment,
  normalizeText,
  parseDateToIso,
} = require("./utils");

const USER_AGENT =
  "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/122.0.0.0 Safari/537.36";

function sleep(ms) {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

function boardTokenFromUrl(sourceUrl) {
  try {
    const parsed = new URL(String(sourceUrl || ""));
    const parts = parsed.pathname.split("/").filter(Boolean);
    const boardsIndex = parts.indexOf("boards");
    if (boardsIndex >= 0 && parts[boardsIndex + 1]) {
      return parts[boardsIndex + 1];
    }
    return parts[0] || "";
  } catch {
    return "";
  }
}

function jobIdFromUrl(jobUrl) {
  try {
    const parsed = new URL(String(jobUrl || ""));
    const match = parsed.pathname.match(/\/jobs\/(\d+)/);
    if (match) {
      return match[1];
    }
    return parsed.searchParams.get("gh_jid") || "";
  } catch {
    return "";
  }
}

async function requestJson(url) {
  let lastError;

  for (let attempt = 0; attempt <= RETRIES; attempt += 1) {
    try {
      const response = await fetch(url, {
        headers: {
          Accept: "application/json",
          "User-Agent": USER_AGENT,
        },
        signal: AbortSignal.timeout(30000),
      });

      if (!response.ok) {
        throw new Error(`HTTP ${response.status}`);
      }

      const payload = await response.json();
      await sleep(RATE_LIMIT_MS);
      return payload;
    } catch (error) {
      lastError = error;
      if (attempt < RETRIES) {
        await sleep(RATE_LIMIT_MS);
      }
    }
  }

  throw lastError || new Error("Greenhouse request failed");
}

function jobsApiUrl(boardToken) {
  return `https://boards-api.greenhouse.io/v1/boards/${encodeURIComponent(boardToken)}/jobs`;
}

function jobApiUrl(boardToken, jobId) {
  return `https://boards-api.greenhouse.io/v1/boards/${encodeURIComponent(boardToken)}/jobs/${encodeURIComponent(jobId)}`;
}

async function discoverJobUrls(club) {
  const boardToken = boardTokenFromUrl(club && club.source_url);
  if (!boardToken) {
    throw new Error("Greenhouse board token missing");
  }

  const payload = await requestJson(jobsApiUrl(boardToken));
  const jobs = Array.isArray(payload && payload.jobs) ? payload.jobs : [];

  return jobs
    .map((job) => normalizeText(job && job.absolute_url))
    .filter(Boolean);
}

async function fetchJob(club, jobUrl) {
  const boardToken = boardTokenFromUrl(club && club.source_url);
  let jobId = jobIdFromUrl(jobUrl);

  if (!jobId) {
    const payload = await requestJson(jobsApiUrl(boardToken));
    const match = (payload.jobs || []).find(
      (job) => normalizeText(job.absolute_url) === normalizeText(jobUrl)
    );
    jobId = match ? String(match.id) : "";
  }

  if (!boardToken || !jobId) {
    throw new Error(`Greenhouse job id missing for ${jobUrl}`);
  }

  const job = await requestJson(jobApiUrl(boardToken, jobId));
  const htmlDescription = normalizeHtmlFragment(decodeHtmlEntities(job.content || ""));
  const publicUrl = normalizeText(job.absolute_url) || jobUrl;

  return {
    club_id: club.club_id,
    source_id: String(job.id || jobId),
    id: String(job.id || jobId),
    url: publicUrl,
    application_link: publicUrl,
    title: normalizeText(job.title),
    employment_type: "",
    location: normalizeText(job.location && job.location.name),
    published_at: parseDateToIso(job.first_published || job.updated_at || ""),
    expires_at: parseDateToIso(job.application_deadline || ""),
    html_description: htmlDescription,
    plain_text_description: htmlToStructuredPlainText(htmlDescription),
    department: normalizeText(
      Array.isArray(job.departments) && job.departments[0] && job.departments[0].name
    ),
    company_name: club.name,
    company_url: club.company_url || "",
    company_logo_url: club.company_logo_url || "",
  };
}

module.exports = {
  discoverJobUrls,
  fetchJob,
  boardTokenFromUrl,
  jobIdFromUrl,
};
