const cheerio = require("cheerio");
const {
  RATE_LIMIT_MS,
  RETRIES,
  normalizeText,
  canonicalizeUrl,
  parseDateToIso,
  htmlToStructuredPlainText,
  mapArrangementFromEmploymentType,
  sanitizeTitle,
  sanitizeLocation,
} = require("./utils");

const LISTING_CACHE = new Map();
const USER_AGENT =
  "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/122.0.0.0 Safari/537.36";
const MAX_PAGES = 15;
const PAGER_TARGET = "ctl00$ContentContainer$ctl00$VacancyPager";

function sleep(ms) {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

function buildCacheKey(club, sourceId) {
  return `${normalizeText(club && club.club_id)}::${normalizeText(sourceId)}`;
}

function stableJobUrl(sourceId) {
  return `https://irecruit.efl.com/vacancies/${sourceId}/job.html`;
}

function vacancyIdFromHref(href) {
  const text = String(href || "");
  const query = text.match(/VacancyID=(\d{3,})/i);
  if (query) {
    return query[1];
  }

  const path = text.match(/(?:^|\/)(\d{3,})(?:\/|\.html|["'#?]|$)/i);
  return path ? path[1] : "";
}

function fieldText($, root, suffix) {
  const node = root.find(`[id$="${suffix}"]`).first();
  return normalizeText(node.text());
}

function storeCookies(jar, response) {
  const list =
    typeof response.headers.getSetCookie === "function"
      ? response.headers.getSetCookie()
      : [];
  for (const cookie of list) {
    const pair = String(cookie || "").split(";")[0];
    const eq = pair.indexOf("=");
    if (eq > 0) {
      jar.set(pair.slice(0, eq).trim(), pair.slice(eq + 1).trim());
    }
  }
}

function cookieHeader(jar) {
  return Array.from(jar.entries())
    .map(([key, value]) => `${key}=${value}`)
    .join("; ");
}

async function requestText(jar, url, options = {}) {
  let lastError;

  for (let attempt = 0; attempt <= RETRIES; attempt += 1) {
    try {
      const headers = {
        Accept: "text/html,application/xhtml+xml",
        "User-Agent": USER_AGENT,
        ...(options.headers || {}),
      };
      const cookie = cookieHeader(jar);
      if (cookie) {
        headers.Cookie = cookie;
      }

      const response = await fetch(url, {
        method: options.method || "GET",
        headers,
        body: options.body,
        redirect: "follow",
        signal: AbortSignal.timeout(45000),
      });
      storeCookies(jar, response);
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

  throw lastError || new Error("EFL request failed");
}

function parseListing(club, html) {
  const $ = cheerio.load(String(html || ""));
  const jobs = [];

  $(".vsr-job").each((_, node) => {
    const card = $(node);
    const link = card.find("h2 a[href], .vsr-job__title a[href]").first();
    const href = normalizeText(link.attr("href"));
    const sourceId = vacancyIdFromHref(href) || vacancyIdFromHref(card.attr("id"));
    if (!sourceId) {
      return;
    }

    const companyName =
      fieldText($, card, "VacV_ComCD_Name") || normalizeText(club.name);
    const location = sanitizeLocation(fieldText($, card, "VacV_LocationID"));
    const employmentType = fieldText($, card, "VacV_VacancyTypeID");
    const department = fieldText($, card, "VacV_PositionID");
    const closing = fieldText($, card, "VacV_AdvertisingEndDate") ||
      normalizeText(
        card
          .find(".vsr-job__list-item")
          .filter((__, item) => /advertising end date/i.test($(item).text()))
          .find(".content")
          .first()
          .text()
      );
    const summary = normalizeText(card.find(".vsr-job__desc").first().text());
    const logo = canonicalizeUrl(
      club.source_url,
      card.find("img.vsr__logo").attr("src") || ""
    );
    const title = sanitizeTitle(link.text()) || `Vacancy ${sourceId}`;
    const url = stableJobUrl(sourceId);

    jobs.push({
      club_id: club.club_id,
      club: companyName,
      source_id: sourceId,
      id: sourceId,
      title,
      location,
      location_type: "onsite",
      department,
      arrangement: mapArrangementFromEmploymentType(employmentType),
      employment_type: employmentType,
      expires_at: parseDateToIso(closing),
      plain_text_description: summary,
      html_description: summary ? `<p>${summary}</p>` : "",
      url,
      application_link: url,
      company_name: companyName,
      company_url: club.company_url || "https://www.efl.com/",
      company_logo_url: logo || club.company_logo_url || "",
      source_url: club.source_url || "",
      ats: "efl",
    });
  });

  return jobs;
}

function pageIsLinked($, pageNumber) {
  const target = String(pageNumber);
  let found = false;
  $("a[href]").each((_, node) => {
    const href = String($(node).attr("href") || "");
    if (href.includes(`${PAGER_TARGET}`) && href.includes(`'${target}'`)) {
      found = true;
    }
  });
  return found;
}

function formBody($, pageNumber) {
  const body = new URLSearchParams();
  $("#aspnetForm input[type='hidden']").each((_, node) => {
    const name = $(node).attr("name");
    if (!name) {
      return;
    }
    body.set(name, $(node).attr("value") || "");
  });
  body.set("__EVENTTARGET", PAGER_TARGET);
  body.set("__EVENTARGUMENT", String(pageNumber));
  return body;
}

async function loadAllListings(club) {
  const jar = new Map();
  const listingUrl = club.source_url;
  const seen = new Set();
  const jobs = [];
  let html = await requestText(jar, listingUrl);
  if (!html.includes("vsr-job") && !html.includes("pnVacancyResults")) {
    throw new Error("EFL listing did not return a vacancy page");
  }

  for (let page = 1; page <= MAX_PAGES; page += 1) {
    const found = parseListing(club, html);
    let added = 0;
    for (const job of found) {
      if (seen.has(job.source_id)) {
        continue;
      }
      seen.add(job.source_id);
      LISTING_CACHE.set(buildCacheKey(club, job.source_id), job);
      jobs.push(job);
      added += 1;
    }

    console.log(`[crawl] ${club.club_id}: efl page ${page} new=${added} total=${jobs.length}`);
    const $ = cheerio.load(html);
    if (!added || !pageIsLinked($, page + 1)) {
      break;
    }

    try {
      html = await requestText(jar, listingUrl, {
        method: "POST",
        headers: {
          "Content-Type": "application/x-www-form-urlencoded",
          Referer: listingUrl,
          Origin: "https://irecruit.efl.com",
        },
        body: formBody($, page + 1).toString(),
      });
    } catch (error) {
      console.warn(
        `[warn] ${club.club_id}: efl page ${page + 1} falló -> ${error.message}`
      );
      break;
    }
  }

  return jobs;
}

async function discoverJobUrls(club) {
  const jobs = await loadAllListings(club);
  console.log(`[crawl] ${club.club_id}: efl listings ${jobs.length}`);
  return jobs.map((job) => job.url);
}

async function fetchJob(club, jobUrl) {
  const sourceId = vacancyIdFromHref(jobUrl);
  const cached = sourceId ? LISTING_CACHE.get(buildCacheKey(club, sourceId)) : null;

  try {
    const jar = new Map();
    const html = await requestText(jar, jobUrl);
    const $ = cheerio.load(html);
    const detail = $(".vac-details__description").first();
    const htmlDescription = String(detail.html() || "").trim();
    const plain = htmlToStructuredPlainText(htmlDescription);
    const title =
      sanitizeTitle($("h1").first().text()) ||
      (cached && cached.title) ||
      "";

    if (!plain && cached) {
      return cached;
    }

    return {
      ...(cached || {}),
      club_id: club.club_id,
      source_id: sourceId || (cached && cached.source_id),
      id: sourceId || (cached && cached.id),
      url: (cached && cached.url) || jobUrl,
      application_link: (cached && cached.application_link) || jobUrl,
      title: title || (cached && cached.title) || "",
      location: sanitizeLocation((cached && cached.location) || ""),
      html_description: htmlDescription || (cached && cached.html_description) || "",
      plain_text_description: plain || (cached && cached.plain_text_description) || "",
      company_name: (cached && cached.company_name) || club.name,
      company_url: (cached && cached.company_url) || club.company_url || "",
      company_logo_url: (cached && cached.company_logo_url) || "",
      source_url: club.source_url || "",
      ats: "efl",
    };
  } catch (error) {
    if (cached && cached.title) {
      console.warn(
        `[warn] ${club.club_id}: efl detail falló ${jobUrl} -> ${error.message}`
      );
      return cached;
    }
    throw error;
  }
}

module.exports = {
  discoverJobUrls,
  fetchJob,
};
