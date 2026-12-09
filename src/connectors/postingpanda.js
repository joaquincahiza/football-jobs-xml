const cheerio = require("cheerio");
const {
  RATE_LIMIT_MS,
  RETRIES,
  normalizeText,
  parseDateToIso,
  htmlToStructuredPlainText,
  normalizeHtmlFragment,
  canonicalizeUrl,
  mapArrangementFromEmploymentType,
} = require("./utils");

const DEFAULT_API_BASE =
  "https://postingpandaapi-live-prelive.azurewebsites.net/api";
const VACANCY_CACHE = new Map();

function sleep(ms) {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

function logHttp(club, message) {
  const clubId = normalizeText(club && club.club_id) || "unknown";
  console.log(`[http] ${clubId} ${message}`);
}

function buildCacheKey(club, sourceId) {
  return `${normalizeText(club && club.club_id)}::${normalizeText(sourceId)}`;
}

function extractSourceIdFromPostingPandaUrl(jobUrl) {
  try {
    const parsed = new URL(jobUrl);
    const byQuery = normalizeText(
      parsed.searchParams.get("job") ||
        parsed.searchParams.get("id") ||
        parsed.searchParams.get("advertid") ||
        ""
    );
    if (byQuery) {
      return byQuery;
    }

    const pathMatch = parsed.pathname.match(/\/job\/([^/?#]+)/i);
    if (pathMatch) {
      return normalizeText(pathMatch[1]);
    }
  } catch {
    // Ignore URL parsing failures.
  }

  const match = String(jobUrl || "").match(/\/job\/([^/?#]+)/i);
  return match ? normalizeText(match[1]) : "";
}

function buildApiUrl(club) {
  const base = normalizeText(club && club.postingpanda_api_base) || DEFAULT_API_BASE;
  const apiBase = base.replace(/\/+$/, "");
  const country = encodeURIComponent(normalizeText(club && club.country) || "UK");
  const distanceMiles = encodeURIComponent(
    normalizeText(club && club.distance_miles) || "10"
  );
  const searchTerm = encodeURIComponent(normalizeText(club && club.search_term) || "");
  const location = encodeURIComponent(normalizeText(club && club.location) || "");
  const extraDataFilters = encodeURIComponent(
    normalizeText(club && club.extra_data_filters) || ""
  );

  return `${apiBase}/liveadverts/filter/-in-?country=${country}&extraDataFilters=${extraDataFilters}&searchTerm=${searchTerm}&location=${location}&distanceMiles=${distanceMiles}`;
}

async function requestJsonWithRetry(club, url, options = {}) {
  let lastError;

  for (let attempt = 0; attempt <= RETRIES; attempt += 1) {
    try {
      logHttp(club, `${options.method || "GET"} ${url}`);
      const response = await fetch(url, options);
      logHttp(club, `${response.status} ${url}`);

      if (!response.ok) {
        throw new Error(`HTTP ${response.status}`);
      }

      const text = await response.text();
      const parsed = JSON.parse(text);
      await sleep(RATE_LIMIT_MS);
      return parsed;
    } catch (error) {
      lastError = error;
      logHttp(club, `ERROR ${url} -> ${error.message}`);
      if (attempt < RETRIES) {
        await sleep(RATE_LIMIT_MS);
      }
    }
  }

  throw lastError || new Error("error de request JSON");
}

function readExtraDataValue(extraData, key) {
  const entries = Array.isArray(extraData) ? extraData : [];
  const expectedPrefix = `${normalizeText(key)}_`.toLowerCase();

  for (const entry of entries) {
    const text = normalizeText(entry);
    if (!text) {
      continue;
    }

    if (text.toLowerCase().startsWith(expectedPrefix)) {
      return text.slice(expectedPrefix.length);
    }
  }

  return "";
}

function resolveLocation(vacancy) {
  const parts = [vacancy.Address, vacancy.County, vacancy.Country]
    .map((value) => normalizeText(value))
    .filter(Boolean);

  return Array.from(new Set(parts)).join(", ");
}

function resolveEmploymentType(vacancy) {
  return [vacancy.EmploymentType, vacancy.Employment]
    .map((value) => normalizeText(value))
    .filter(Boolean)
    .join(" ");
}

function normalizeVacancy(club, vacancy) {
  const sourceId = normalizeText(
    vacancy.AdvertId || vacancy.advertId || vacancy.Id || vacancy.id || ""
  );
  if (!sourceId) {
    return null;
  }

  const employmentType = resolveEmploymentType(vacancy);
  const expiryFromExtraData = readExtraDataValue(vacancy.ExtraData, "Expiry");
  const htmlDescription = normalizeHtmlFragment(vacancy.JobDescription || "");
  const plainTextDescription =
    htmlToStructuredPlainText(htmlDescription) ||
    normalizeText(vacancy.JobDescription || "");
  const jobUrl = canonicalizeUrl(club.source_url, `/job/${sourceId}`);

  return {
    club_id: club.club_id,
    source_id: sourceId,
    id: sourceId,
    title: normalizeText(vacancy.JobTitle || ""),
    location: resolveLocation(vacancy),
    location_type: "onsite",
    department: normalizeText(vacancy.BusinessTypes || ""),
    arrangement: mapArrangementFromEmploymentType(employmentType),
    employment_type: employmentType,
    published_at: parseDateToIso(vacancy.DateCreated || vacancy.DateAdded || ""),
    expires_at: parseDateToIso(expiryFromExtraData || ""),
    html_description: htmlDescription,
    plain_text_description: plainTextDescription,
    url: jobUrl || normalizeText(club.source_url),
    // The /Apply/... token changes between crawls for the same AdvertId.
    // The public job page does not, so it is the link the importer should see.
    application_link: jobUrl || normalizeText(club.source_url),
    company_name: club.name,
    company_url: club.company_url || club.source_url || "",
    company_logo_url: club.company_logo_url || "",
    source_url: club.source_url || "",
    ats: "postingpanda",
    _meta: {
      job_reference: normalizeText(vacancy.JobReference || ""),
    },
  };
}

async function loadVacancies(club) {
  const apiUrl = buildApiUrl(club);
  const origin = (() => {
    try {
      return new URL(club.source_url).origin;
    } catch {
      return "";
    }
  })();
  const headers = {
    Accept: "application/json, text/plain, */*",
    Referer: club.source_url,
    "User-Agent":
      "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/122.0.0.0 Safari/537.36",
  };

  if (origin) {
    headers.Origin = origin;
  }

  const response = await requestJsonWithRetry(club, apiUrl, {
    method: "GET",
    headers,
  });

  return Array.isArray(response) ? response : [];
}

async function discoverJobUrls(club) {
  let vacancies;

  try {
    vacancies = await loadVacancies(club);
  } catch (error) {
    console.warn(
      `[warn] ${club.club_id}: postingpanda discover falló -> ${error.message}`
    );
    return [];
  }

  const urls = [];

  for (const vacancy of vacancies) {
    const normalized = normalizeVacancy(club, vacancy);
    if (!normalized || !normalized.source_id || !normalized.url) {
      continue;
    }

    VACANCY_CACHE.set(buildCacheKey(club, normalized.source_id), normalized);
    urls.push(normalized.url);
  }

  return Array.from(new Set(urls));
}

async function loadPageDescription(jobUrl) {
  const response = await fetch(jobUrl, {
    headers: {
      Accept: "text/html",
      "User-Agent":
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/122.0.0.0 Safari/537.36",
    },
  });
  if (!response.ok) {
    throw new Error(`HTTP ${response.status}`);
  }
  const html = await response.text();
  const $ = cheerio.load(html);
  const fragment = String(
    $(".content-text.description").first().html() ||
      $(".description").first().html() ||
      ""
  ).trim();
  const plain = htmlToStructuredPlainText(fragment);
  if (plain.length < 300) {
    return null;
  }
  return { html: fragment, plain };
}

async function fetchJob(club, jobUrl) {
  const sourceId = extractSourceIdFromPostingPandaUrl(jobUrl);
  const key = buildCacheKey(club, sourceId);
  let cached = sourceId ? VACANCY_CACHE.get(key) : null;

  if (!cached) {
    const vacancies = await loadVacancies(club);
    for (const vacancy of vacancies) {
      const normalized = normalizeVacancy(club, vacancy);
      if (!normalized || !normalized.source_id) {
        continue;
      }

      VACANCY_CACHE.set(buildCacheKey(club, normalized.source_id), normalized);
    }

    cached = sourceId ? VACANCY_CACHE.get(key) : null;
  }

  if (!cached) {
    return {
      club_id: club.club_id,
      source_id: sourceId,
      id: sourceId,
      url: normalizeText(jobUrl),
      application_link: "",
      title: "",
      location: "",
      department: "",
      html_description: "",
      plain_text_description: "",
      company_name: club.name,
      company_url: club.company_url || club.source_url || "",
      company_logo_url: club.company_logo_url || "",
      source_url: club.source_url || "",
      ats: "postingpanda",
    };
  }

  let description = null;
  try {
    description = await loadPageDescription(cached.url || jobUrl);
  } catch (error) {
    console.warn(
      `[warn] ${club.club_id}: postingpanda detail falló ${jobUrl} -> ${error.message}`
    );
  }

  return {
    ...cached,
    url: cached.url || normalizeText(jobUrl),
    html_description: (description && description.html) || cached.html_description,
    plain_text_description:
      (description && description.plain) || cached.plain_text_description,
    detail_complete: Boolean(description),
  };
}

module.exports = {
  discoverJobUrls,
  fetchJob,
};
