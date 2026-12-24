const {
  RATE_LIMIT_MS,
  RETRIES,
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

function companyFromUrl(sourceUrl) {
  try {
    const parsed = new URL(String(sourceUrl || ""));
    const parts = parsed.pathname.split("/").filter(Boolean);
    if (parsed.hostname.includes("lever.co")) {
      const postingsIndex = parts.indexOf("postings");
      if (postingsIndex >= 0 && parts[postingsIndex + 1]) {
        return parts[postingsIndex + 1];
      }
      return parts[0] || "";
    }
    return parts[0] || "";
  } catch {
    return "";
  }
}

function postingIdFromUrl(jobUrl) {
  try {
    const parsed = new URL(String(jobUrl || ""));
    const parts = parsed.pathname.split("/").filter(Boolean);
    return parts[parts.length - 1] || "";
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

  throw lastError || new Error("Lever request failed");
}

function postingsUrl(company) {
  return `https://api.lever.co/v0/postings/${encodeURIComponent(company)}?mode=json`;
}

async function discoverJobUrls(club) {
  const company = companyFromUrl(club && club.source_url);
  if (!company) {
    throw new Error("Lever company slug missing");
  }

  const payload = await requestJson(postingsUrl(company));
  const postings = Array.isArray(payload) ? payload : [];

  return postings
    .map((posting) => normalizeText(posting && posting.hostedUrl))
    .filter(Boolean);
}

async function fetchJob(club, jobUrl) {
  const company = companyFromUrl(club && club.source_url);
  const postingId = postingIdFromUrl(jobUrl);
  if (!company || !postingId) {
    throw new Error(`Lever posting id missing for ${jobUrl}`);
  }

  const posting = await requestJson(
    `https://api.lever.co/v0/postings/${encodeURIComponent(company)}/${encodeURIComponent(postingId)}`
  );
  const htmlDescription = normalizeHtmlFragment(
    posting.description || posting.descriptionBody || ""
  );
  const publicUrl = normalizeText(posting.hostedUrl) || jobUrl;
  const categories = posting.categories || {};

  return {
    club_id: club.club_id,
    source_id: String(posting.id || postingId),
    id: String(posting.id || postingId),
    url: publicUrl,
    application_link: publicUrl,
    title: normalizeText(posting.text),
    employment_type: normalizeText(categories.commitment),
    location: normalizeText(categories.location),
    location_type: normalizeText(posting.workplaceType) || "onsite",
    published_at: posting.createdAt ? parseDateToIso(new Date(posting.createdAt).toISOString()) : "",
    html_description: htmlDescription,
    plain_text_description:
      normalizeText(posting.descriptionPlain) || htmlToStructuredPlainText(htmlDescription),
    department: normalizeText(categories.team || categories.department),
    company_name: club.name,
    company_url: club.company_url || "",
    company_logo_url: club.company_logo_url || "",
  };
}

module.exports = {
  discoverJobUrls,
  fetchJob,
  companyFromUrl,
  postingIdFromUrl,
};
