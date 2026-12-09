const crypto = require("crypto");
const { chromium } = require("playwright");
const cheerio = require("cheerio");

const RATE_LIMIT_MS = 1000;
const RETRIES = 2;
const MAX_DISCOVERY_PAGES = 10;

const BLOCK_TAGS = new Set([
  "p",
  "div",
  "section",
  "article",
  "blockquote",
  "pre",
  "h1",
  "h2",
  "h3",
  "h4",
  "h5",
  "h6",
]);

const MONTHS = {
  january: 1,
  february: 2,
  march: 3,
  april: 4,
  may: 5,
  june: 6,
  july: 7,
  august: 8,
  september: 9,
  october: 10,
  november: 11,
  december: 12,
};

const IDENTITY_QUERY_PARAM_ALLOWLIST = new Set([
  "company",
  "careerjobreqid",
  "jobreqid",
  "jobid",
  "reqid",
  "id",
  "job",
  "ghjid",
  "opportunityid",
  "postingid",
]);

const IDENTITY_QUERY_PARAM_BLOCKLIST = [
  /^utm_/i,
  /^fbclid$/i,
  /^gclid$/i,
  /^yclid$/i,
  /^_ga$/i,
  /^_gl$/i,
  /^mc_cid$/i,
  /^mc_eid$/i,
  /^browsertimezone$/i,
  /^selectedlang$/i,
  /^rcmsitelocale$/i,
  /^careerns$/i,
  /^navbarlevel$/i,
  /^jobalertcontroller/i,
  /^locale$/i,
  /^lang$/i,
  /^source$/i,
  /^ref$/i,
  /^referer$/i,
  /^tracking$/i,
  /^_s\.?crb$/i,
];

function normalizeText(value) {
  return String(value || "")
    .replace(/\u00a0/g, " ")
    .replace(/\s+/g, " ")
    .trim();
}

function normalizeMultilineText(value) {
  const lines = String(value || "")
    .replace(/\u00a0/g, " ")
    .replace(/\r/g, "")
    .split("\n")
    .map((line) => line.replace(/[ \t]+/g, " ").trim());

  while (lines.length && !lines[0]) {
    lines.shift();
  }

  while (lines.length && !lines[lines.length - 1]) {
    lines.pop();
  }

  const compact = [];
  let previousEmpty = false;

  for (const line of lines) {
    if (!line) {
      if (!previousEmpty) {
        compact.push("");
      }
      previousEmpty = true;
      continue;
    }

    compact.push(line);
    previousEmpty = false;
  }

  return compact.join("\n");
}

function toSingleLine(value) {
  return normalizeMultilineText(value).replace(/\n+/g, " ").trim();
}

function decodeHtmlEntities(value) {
  let text = String(value || "");
  for (let pass = 0; pass < 2; pass += 1) {
    const decoded = text
      .replace(/&#x([0-9a-f]+);/gi, (_, hex) => {
        const code = Number.parseInt(hex, 16);
        return Number.isFinite(code) ? String.fromCodePoint(code) : _;
      })
      .replace(/&#(\d+);/g, (_, num) => {
        const code = Number(num);
        return Number.isFinite(code) ? String.fromCodePoint(code) : _;
      })
      .replace(/&nbsp;/gi, " ")
      .replace(/&amp;/gi, "&")
      .replace(/&lt;/gi, "<")
      .replace(/&gt;/gi, ">")
      .replace(/&quot;/gi, '"')
      .replace(/&apos;|&#39;/gi, "'");
    if (decoded === text) {
      break;
    }
    text = decoded;
  }
  return text;
}

function stripCssFragments(value) {
  return String(value || "")
    .replace(/<style\b[^>]*>[\s\S]*?<\/style>/gi, " ")
    .replace(/<script\b[^>]*>[\s\S]*?<\/script>/gi, " ")
    .replace(/(?:^|\s)[#.][\w-]+(?:\s*[.#][\w-]+)*\s*\{[^}]*\}/gi, " ")
    .replace(/\{[^}]*\bdisplay\s*:[^}]*\}/gi, " ");
}

function stripTrackingParams(value) {
  const raw = normalizeText(value);
  if (!raw) {
    return "";
  }

  try {
    const parsed = new URL(raw);
    const drop = [];
    for (const key of parsed.searchParams.keys()) {
      if (/^utm_/i.test(key) || /^(fbclid|gclid|mc_cid|mc_eid)$/i.test(key)) {
        drop.push(key);
      }
    }
    for (const key of drop) {
      parsed.searchParams.delete(key);
    }
    return parsed.href;
  } catch {
    return raw;
  }
}

const LOCATION_COUNTRY_NAMES = {
  AE: "United Arab Emirates",
  AT: "Austria",
  AU: "Australia",
  BE: "Belgium",
  BR: "Brazil",
  CH: "Switzerland",
  DE: "Germany",
  DK: "Denmark",
  ES: "Spain",
  FR: "France",
  GB: "United Kingdom",
  IE: "Ireland",
  IT: "Italy",
  JP: "Japan",
  MX: "Mexico",
  NL: "Netherlands",
  NO: "Norway",
  PL: "Poland",
  PT: "Portugal",
  QA: "Qatar",
  SA: "Saudi Arabia",
  SE: "Sweden",
  UK: "United Kingdom",
  US: "United States",
};

function expandCountryToken(part) {
  const token = normalizeText(part);
  if (!token) {
    return "";
  }
  const upper = token.toUpperCase();
  if (LOCATION_COUNTRY_NAMES[upper] && upper === token.toUpperCase() && token.length === 2) {
    return LOCATION_COUNTRY_NAMES[upper];
  }
  return token;
}

function sanitizeTitle(value) {
  let title = normalizeText(decodeHtmlEntities(value));
  if (!title) {
    return "";
  }

  title = title.replace(/^vacancies\b[\s:\-–—]*/i, "").trim();

  // Boards such as Newcastle append a "New" badge to a posting for a day or
  // two. The badge is not part of the title; when it disappears the importer
  // treats the same vacancy as a different job.
  title = title.replace(/\s*[\(\[]\s*new\s*[\)\]]\s*$/i, "").trim();
  const withoutBadge = title.replace(/\s+new$/i, "").trim();
  if (withoutBadge.length >= 3) {
    title = withoutBadge;
  }

  return title;
}

function usefulFieldValue(value) {
  const text = normalizeText(value)
    .replace(/^[:\-–—|]+\s*/, "")
    .trim();
  if (!text || /^[:\-–—.|/]+$/.test(text)) {
    return "";
  }
  return text;
}

function sanitizeLocation(value) {
  let text = stripCssFragments(decodeHtmlEntities(value));
  text = text.replace(/<[^>]+>/g, " ");
  text = usefulFieldValue(text);
  if (!text) {
    return "";
  }

  text = text.replace(/^(?:job\s*)?location\s*:\s*/i, "").trim();
  const cut = text.search(
    /\s+(?:discipline|job\s*type|job\s*ref(?:erence)?|published|expiry\s*date|closing\s*date|duration|department|contract\s*type|hours(?:\s+of\s+work)?|posted)\s*:/i
  );
  if (cut > 0) {
    text = text.slice(0, cut);
  }

  text = text
    .replace(/\b[A-Z]{1,2}\d[A-Z\d]?\s*\d[A-Z]{2}\b/gi, " ")
    .replace(/\b\d{5}(?:-\d{4})?\b/g, " ")
    .replace(/\b(?!19|20)\d{4}\b/g, " ");

  const parts = text
    .split(",")
    .map((part) => expandCountryToken(part))
    .flatMap((part) => part.split(","))
    .map((part) => normalizeText(part))
    .filter(Boolean);

  const seen = new Set();
  const unique = [];
  for (const part of parts) {
    const key = part.toLowerCase();
    if (seen.has(key)) {
      continue;
    }
    seen.add(key);
    unique.push(part);
  }

  text = unique.join(", ");
  if (!text || /^[:\-–—.|/]+$/.test(text)) {
    return "";
  }
  return text;
}

function stripLeadingSiteChrome(value) {
  let text = String(value || "");
  const marker = text.search(/\babout the role\b/i);
  if (
    marker > 0 &&
    marker < 2000 &&
    /skip to content|we use cookies|cookie banner|working for us/i.test(text.slice(0, marker))
  ) {
    text = text.slice(marker).replace(/^\s*about the role\s*/i, "");
  }
  return text.replace(/^\s*skip to content\s*/i, "");
}

function sanitizePlainDescription(value) {
  let text = stripCssFragments(decodeHtmlEntities(value));
  text = text.replace(/<[^>]+>/g, " ");
  text = stripLeadingSiteChrome(text);
  text = text.replace(/\b\d+\s+hours?\s+ago\b/gi, " ");
  return normalizeMultilineText(text);
}

function sanitizeDescriptionHtml(value) {
  const raw = String(value || "").trim();
  if (!raw) {
    return "";
  }

  const $ = cheerio.load(`<div id="__desc__">${raw}</div>`);
  $("#__desc__ style, #__desc__ script, #__desc__ noscript").remove();
  $("#__desc__ [class*='cookie'], #__desc__ [id*='cookie']").remove();
  $("#__desc__ *").each((_, el) => {
    $(el).removeAttr("style");
  });

  const html = String($("#__desc__").html() || "").trim();
  return stripCssFragments(html).replace(/\s{2,}/g, " ").trim();
}

function slugify(value) {
  return normalizeText(value)
    .toLowerCase()
    .normalize("NFD")
    .replace(/[\u0300-\u036f]/g, "")
    .replace(/[^a-z0-9]+/g, "-")
    .replace(/^-+|-+$/g, "");
}

function escapeHtml(value) {
  return String(value || "")
    .replace(/&/g, "&amp;")
    .replace(/</g, "&lt;")
    .replace(/>/g, "&gt;");
}

function escapeRegExp(value) {
  return String(value || "").replace(/[.*+?^${}()|[\]\\]/g, "\\$&");
}

function canonicalizeUrl(baseUrl, value, options = {}) {
  if (!value) {
    return "";
  }

  try {
    const url = new URL(value, baseUrl);

    if (options.dropHash !== false) {
      url.hash = "";
    }

    if (options.dropSearch) {
      url.search = "";
    }

    return url.href;
  } catch {
    return "";
  }
}

function normalizeIdentityQueryParamKey(value) {
  return normalizeText(value).toLowerCase().replace(/[^a-z0-9]+/g, "");
}

function shouldIgnoreIdentityQueryParam(key) {
  const normalizedKey = normalizeIdentityQueryParamKey(key);
  if (!normalizedKey) {
    return true;
  }

  return IDENTITY_QUERY_PARAM_BLOCKLIST.some((pattern) =>
    pattern.test(normalizedKey)
  );
}

function normalizeUrlForIdentity(value) {
  const raw = normalizeText(value);
  if (!raw) {
    return "";
  }

  try {
    const parsed = new URL(raw);
    parsed.hash = "";

    if (parsed.pathname.length > 1) {
      parsed.pathname = parsed.pathname.replace(/\/+$/, "");
    }

    const params = Array.from(parsed.searchParams.entries())
      .map(([key, entryValue]) => [normalizeText(key), normalizeText(entryValue)])
      .filter(([key, entryValue]) => key && entryValue)
      .filter(([key]) => !shouldIgnoreIdentityQueryParam(key));

    const keepAllowlistedOnly = params.some(([key]) =>
      IDENTITY_QUERY_PARAM_ALLOWLIST.has(normalizeIdentityQueryParamKey(key))
    );

    const filteredParams = (keepAllowlistedOnly
      ? params.filter(([key]) =>
          IDENTITY_QUERY_PARAM_ALLOWLIST.has(normalizeIdentityQueryParamKey(key))
        )
      : params
    ).sort(([keyA, valueA], [keyB, valueB]) => {
      const normalizedKeyA = normalizeIdentityQueryParamKey(keyA);
      const normalizedKeyB = normalizeIdentityQueryParamKey(keyB);

      if (normalizedKeyA === normalizedKeyB) {
        return valueA.localeCompare(valueB);
      }

      return normalizedKeyA.localeCompare(normalizedKeyB);
    });

    parsed.search = "";
    for (const [key, entryValue] of filteredParams) {
      parsed.searchParams.append(key, entryValue);
    }

    return parsed.href;
  } catch {
    return raw.replace(/\/+$/, "");
  }
}

function buildUrlIdentity(value) {
  const normalizedUrl = normalizeUrlForIdentity(value);
  if (!normalizedUrl) {
    return "";
  }

  const hash = crypto
    .createHash("sha1")
    .update(normalizedUrl)
    .digest("hex")
    .slice(0, 16);

  return `url-${hash}`;
}

function normalizeIdentifier(value) {
  const text = normalizeText(value);
  if (!text) {
    return "";
  }

  const match = text.match(/(\d{3,})/);
  if (match) {
    return match[1];
  }

  return text
    .toLowerCase()
    .replace(/[^a-z0-9]+/g, "-")
    .replace(/^-+|-+$/g, "");
}

function extractSourceIdFromUrl(jobUrl) {
  try {
    const parsed = new URL(jobUrl);
    const segments = parsed.pathname
      .split("/")
      .filter(Boolean)
      .map((segment) => decodeURIComponent(segment));

    for (let i = segments.length - 1; i >= 0; i -= 1) {
      const cleaned = segments[i].replace(/\.[a-z0-9]+$/i, "");
      if (
        !cleaned ||
        /^jobs?$/i.test(cleaned) ||
        /^careers?$/i.test(cleaned) ||
        /^positions?$/i.test(cleaned) ||
        /^vacanc(?:y|ies)$/i.test(cleaned)
      ) {
        continue;
      }

      const normalized = normalizeIdentifier(cleaned);
      if (normalized) {
        return normalized;
      }
    }
  } catch {
    // Ignore URL parsing errors.
  }

  return "";
}

function buildStableJobId(sourceId, url, applicationLink) {
  const normalizedSourceId = normalizeText(sourceId);
  if (normalizedSourceId) {
    return normalizedSourceId;
  }

  return (
    buildUrlIdentity(url) ||
    buildUrlIdentity(applicationLink) ||
    extractSourceIdFromUrl(url) ||
    extractSourceIdFromUrl(applicationLink)
  );
}

function buildStableGuid(clubIdentity, jobId) {
  const normalizedJobId = normalizeText(jobId);
  if (!normalizedJobId) {
    return "";
  }

  const scope =
    buildUrlIdentity(clubIdentity) || slugify(clubIdentity) || "club";

  return `${scope}-${normalizedJobId}`;
}

function parseDayMonthYear(text) {
  const match = String(text || "").match(
    /(\d{1,2})(?:st|nd|rd|th)?\s+([A-Za-z]+),?\s+(\d{4})/
  );

  if (!match) {
    return null;
  }

  const day = Number(match[1]);
  const month = MONTHS[String(match[2] || "").toLowerCase()];
  const year = Number(match[3]);

  if (!day || !month || !year) {
    return null;
  }

  return { day, month, year };
}

function formatIsoDateAtMidnightUtc(year, month, day) {
  const yyyy = String(year).padStart(4, "0");
  const mm = String(month).padStart(2, "0");
  const dd = String(day).padStart(2, "0");
  return `${yyyy}-${mm}-${dd}T00:00:00Z`;
}

function parseDateToIso(value) {
  const cleaned = normalizeText(value)
    .replace(/^posted on\s*/i, "")
    .replace(/^closing date\s*/i, "");

  if (!cleaned) {
    return "";
  }

  const dayMonthYear = parseDayMonthYear(cleaned);
  if (dayMonthYear) {
    return formatIsoDateAtMidnightUtc(
      dayMonthYear.year,
      dayMonthYear.month,
      dayMonthYear.day
    );
  }

  const slashDate = cleaned.match(
    /^(\d{1,2})[/-](\d{1,2})[/-](\d{2,4})(?:\D.*)?$/
  );
  if (slashDate) {
    const day = Number(slashDate[1]);
    const month = Number(slashDate[2]);
    let year = Number(slashDate[3]);
    if (year < 100) {
      year += 2000;
    }
    return formatIsoDateAtMidnightUtc(year, month, day);
  }

  const parsed = new Date(cleaned);
  if (Number.isNaN(parsed.getTime())) {
    return "";
  }

  const hasTime =
    /t\d{1,2}:\d{2}/i.test(cleaned) || /\b\d{1,2}:\d{2}\b/.test(cleaned);
  const hasZone = /z$|[+\-]\d{2}:?\d{2}$/i.test(cleaned);

  if (hasTime || hasZone) {
    return parsed.toISOString();
  }

  return formatIsoDateAtMidnightUtc(
    parsed.getUTCFullYear(),
    parsed.getUTCMonth() + 1,
    parsed.getUTCDate()
  );
}

function extractInlineText($, node) {
  let output = "";

  $(node)
    .contents()
    .each((_, child) => {
      if (child.type === "text") {
        output += child.data || "";
        return;
      }

      if (child.type !== "tag") {
        return;
      }

      const tag = String(child.name || "").toLowerCase();
      if (tag === "script" || tag === "style" || tag === "noscript") {
        return;
      }

      if (tag === "br") {
        output += "\n";
        return;
      }

      output += extractInlineText($, child);
    });

  return normalizeMultilineText(output);
}

function extractListBlock($, listNode) {
  const lines = [];

  $(listNode)
    .children("li")
    .each((_, liNode) => {
      const line = toSingleLine(extractInlineText($, liNode));
      if (line) {
        lines.push(`- ${line}`);
      }
    });

  return lines.join("\n");
}

function pushBlock(blocks, value) {
  const cleaned = normalizeMultilineText(value);
  if (cleaned) {
    blocks.push(cleaned);
  }
}

function extractBlocksFromNode($, node, blocks) {
  if (node.type === "text") {
    pushBlock(blocks, node.data || "");
    return;
  }

  if (node.type !== "tag") {
    return;
  }

  const tag = String(node.name || "").toLowerCase();

  if (tag === "script" || tag === "style" || tag === "noscript") {
    return;
  }

  if (tag === "ul" || tag === "ol") {
    pushBlock(blocks, extractListBlock($, node));
    return;
  }

  if (tag === "li") {
    const line = toSingleLine(extractInlineText($, node));
    if (line) {
      blocks.push(`- ${line}`);
    }
    return;
  }

  if (BLOCK_TAGS.has(tag)) {
    const hasBlockChildren =
      $(node)
        .children()
        .filter((_, child) => {
          const childTag = String(child.name || "").toLowerCase();
          return BLOCK_TAGS.has(childTag) || childTag === "ul" || childTag === "ol";
        }).length > 0;

    if (hasBlockChildren) {
      $(node)
        .contents()
        .each((_, child) => extractBlocksFromNode($, child, blocks));
      return;
    }

    pushBlock(blocks, extractInlineText($, node));
    return;
  }

  $(node)
    .contents()
    .each((_, child) => extractBlocksFromNode($, child, blocks));
}

function htmlToStructuredPlainText(html) {
  const fragment = String(html || "").trim();
  if (!fragment) {
    return "";
  }

  const $ = cheerio.load(`<div id="__plain_root__">${fragment}</div>`);
  const blocks = [];

  $("#__plain_root__")
    .contents()
    .each((_, node) => extractBlocksFromNode($, node, blocks));

  return blocks.filter(Boolean).join("\n\n");
}

function plainTextToHtml(text) {
  const cleaned = normalizeMultilineText(text);
  if (!cleaned) {
    return "";
  }

  return cleaned
    .split(/\n{2,}/)
    .map((paragraph) => paragraph.trim())
    .filter(Boolean)
    .map((paragraph) => `<p>${escapeHtml(paragraph).replace(/\n/g, "<br/>")}</p>`)
    .join("\n");
}

function normalizeHtmlFragment(value) {
  const raw = String(value || "").trim();
  if (!raw) {
    return "";
  }

  const hasHtmlTags = /<([a-z][a-z0-9]*)\b[^>]*>/i.test(raw);
  const hasEscapedTags = /&lt;\/?[a-z][^&]*&gt;/i.test(raw);

  if (!hasHtmlTags && hasEscapedTags) {
    const $ = cheerio.load(`<div id="__decode__">${raw}</div>`);
    return String($("#__decode__").text() || "").trim();
  }

  return raw;
}

function parseJsonLdPayload(raw) {
  const source = String(raw || "")
    .replace(/^\s*<!--/, "")
    .replace(/-->\s*$/, "")
    .trim();

  if (!source) {
    return null;
  }

  try {
    return JSON.parse(source);
  } catch {
    return null;
  }
}

function flattenJsonLd(value, items) {
  if (!value) {
    return;
  }

  if (Array.isArray(value)) {
    for (const entry of value) {
      flattenJsonLd(entry, items);
    }
    return;
  }

  if (typeof value !== "object") {
    return;
  }

  items.push(value);

  if (value["@graph"]) {
    flattenJsonLd(value["@graph"], items);
  }
}

function hasJobPostingType(typeValue) {
  if (!typeValue) {
    return false;
  }

  if (Array.isArray(typeValue)) {
    return typeValue.some((value) =>
      String(value || "").toLowerCase().includes("jobposting")
    );
  }

  return String(typeValue).toLowerCase().includes("jobposting");
}

function extractJobPostingJsonLd($) {
  const scripts = $('script[type*="ld+json"]');
  const items = [];

  scripts.each((_, el) => {
    const payload = parseJsonLdPayload($(el).contents().text());
    if (payload) {
      flattenJsonLd(payload, items);
    }
  });

  return (
    items.find((item) => item && hasJobPostingType(item["@type"])) || null
  );
}

function extractIdentifierFromJsonLd(jobPosting) {
  if (!jobPosting || typeof jobPosting !== "object") {
    return "";
  }

  const { identifier, jobId } = jobPosting;
  const value = identifier || jobId;

  if (Array.isArray(value)) {
    for (const entry of value) {
      const extracted = extractIdentifierFromJsonLd({ identifier: entry });
      if (extracted) {
        return extracted;
      }
    }
    return "";
  }

  if (typeof value === "string" || typeof value === "number") {
    return normalizeIdentifier(value);
  }

  if (value && typeof value === "object") {
    return normalizeIdentifier(
      value.value || value.name || value["@id"] || value.identifier
    );
  }

  return "";
}

function extractLocationFromJsonLd(jobPosting) {
  if (!jobPosting || typeof jobPosting !== "object") {
    return "";
  }

  const source = jobPosting.jobLocation || jobPosting.location || "";
  const locations = [];

  const visit = (value) => {
    if (!value) {
      return;
    }

    if (Array.isArray(value)) {
      for (const entry of value) {
        visit(entry);
      }
      return;
    }

    if (typeof value === "string") {
      const normalized = normalizeText(value);
      if (normalized) {
        locations.push(normalized);
      }
      return;
    }

    if (typeof value === "object") {
      if (value.address) {
        visit(value.address);
      }

      const parts = [
        value.name,
        value.streetAddress,
        value.addressLocality,
        value.addressRegion,
        value.postalCode,
        value.addressCountry,
      ]
        .map((part) => normalizeText(part))
        .filter(Boolean);

      if (parts.length) {
        locations.push(parts.join(", "));
      }
    }
  };

  visit(source);

  return Array.from(new Set(locations)).join(" | ");
}

function extractEmploymentTypeFromJsonLd(jobPosting) {
  if (!jobPosting || typeof jobPosting !== "object") {
    return "";
  }

  const source = jobPosting.employmentType || jobPosting.jobType || "";
  if (Array.isArray(source)) {
    return source.map((value) => normalizeText(value)).filter(Boolean).join(", ");
  }

  return normalizeText(source);
}

function extractMetaDescription($) {
  return normalizeText(
    $('meta[name="description"]').attr("content") ||
      $('meta[property="og:description"]').attr("content") ||
      ""
  );
}

function selectDescriptionHtml($) {
  const selectors = [
    '[itemprop="description"]',
    '[data-testid*="description"]',
    ".job-description",
    ".description",
    '[class*="job-description"]',
    "main article",
    "article",
    "main",
    "#main-content",
  ];

  for (const selector of selectors) {
    const node = $(selector).first();
    if (!node.length) {
      continue;
    }

    const text = normalizeText(node.text());
    if (!text) {
      continue;
    }

    const html = String(node.html() || "").trim();
    if (html) {
      return html;
    }
  }

  const metaDescription = extractMetaDescription($);
  if (metaDescription) {
    return `<p>${escapeHtml(metaDescription)}</p>`;
  }

  return "";
}

function findValueByLabels($, labels) {
  const normalizedLabels = Array.isArray(labels)
    ? labels.map((label) => normalizeText(label).toLowerCase()).filter(Boolean)
    : [];

  if (!normalizedLabels.length) {
    return "";
  }

  let value = "";

  $("dt,th").each((_, el) => {
    if (value) {
      return;
    }

    const label = normalizeText($(el).text()).toLowerCase().replace(/:$/, "");
    if (!normalizedLabels.includes(label)) {
      return;
    }

    const neighbor =
      $(el).next("dd").text() || $(el).next("td").text() || $(el).parent().find("td").eq(0).text();
    value = usefulFieldValue(neighbor);
  });

  if (value) {
    return value;
  }

  for (const label of normalizedLabels) {
    const pattern = new RegExp(`^${escapeRegExp(label)}\\s*:\\s*(.+)$`, "i");

    $("li,p,div,span").each((_, el) => {
      if (value) {
        return;
      }

      const text = normalizeText($(el).text());
      const match = text.match(pattern);
      if (!match) {
        return;
      }

      value = usefulFieldValue(match[1]);
    });

    if (value) {
      return value;
    }
  }

  return "";
}

function mapArrangementFromEmploymentType(employmentType) {
  const normalized = normalizeText(employmentType).toLowerCase();

  if (/\bintern(ship)?\b|\bstage\b|\bplacement\b/.test(normalized)) {
    return "internship";
  }

  if (
    normalized.includes("contract") ||
    normalized.includes("fixed") ||
    normalized.includes("temporary") ||
    normalized.includes("temp")
  ) {
    return "contract";
  }

  if (
    normalized.includes("casual") ||
    normalized.includes("part-time") ||
    normalized.includes("part time")
  ) {
    return "parttime";
  }

  return "fulltime";
}

function normalizeJobRecord(club, rawJob) {
  const input = rawJob || {};
  const url = stripTrackingParams(input.url || input.job_url || input.application_link);
  const applicationLink = stripTrackingParams(input.application_link || url);
  const sourceId = buildStableJobId(
    input.source_id ||
      extractIdentifierFromJsonLd(input._jobPosting) ||
      extractSourceIdFromUrl(url),
    url,
    applicationLink
  );

  if (!sourceId) {
    return null;
  }

  const titleCandidate = normalizeText(input.title || input.position || "");
  const title = sanitizeTitle(titleCandidate) || titleCandidate || `job-${sourceId}`;
  const plainTextDescription = sanitizePlainDescription(
    normalizeMultilineText(input.plain_text_description) ||
      htmlToStructuredPlainText(input.html_description)
  );
  const htmlDescription =
    sanitizeDescriptionHtml(input.html_description) || plainTextToHtml(plainTextDescription);
  const employmentType = normalizeText(
    input.employment_type || input.contract_type || ""
  );
  const arrangementCandidate =
    normalizeText(input.arrangement).toLowerCase() ||
    mapArrangementFromEmploymentType(employmentType);
  const arrangement = ["fulltime", "parttime", "casual", "contract", "internship"].includes(
    arrangementCandidate
  )
    ? arrangementCandidate
    : "fulltime";
  const id =
    normalizeText(input.id || buildStableJobId(sourceId, url, applicationLink)) ||
    sourceId;
  const clubIdentity =
    input.source_url ||
    club.source_url ||
    input.company_url ||
    club.company_url ||
    club.club_id;

  return {
    club_id: club.club_id,
    club: normalizeText(input.club || club.name || ""),
    source_id: sourceId,
    id,
    guid: normalizeText(input.guid || buildStableGuid(clubIdentity, id)),
    url,
    application_link: applicationLink,
    title,
    arrangement,
    location_type: normalizeText(input.location_type || "onsite") || "onsite",
    location: sanitizeLocation(input.location || ""),
    published_at: parseDateToIso(input.published_at || input.posted_on || ""),
    expires_at: parseDateToIso(input.expires_at || input.closing_date || ""),
    highlighted: false,
    sticky: false,
    html_description: htmlDescription,
    plain_text_description: plainTextDescription,
    department: normalizeText(input.department || input.team || ""),
    company_name: normalizeText(input.company_name || club.name || ""),
    company_url: normalizeText(input.company_url || club.company_url || club.source_url || ""),
    company_logo_url: String(
      input.company_logo_url !== undefined
        ? input.company_logo_url
        : club.company_logo_url || ""
    ),
    source_url: normalizeText(input.source_url || club.source_url || ""),
    ats: normalizeText(input.ats || club.source_type || ""),
    detail_complete: input.detail_complete === true,
    detail_unavailable: input.detail_unavailable === true,
    _meta: input._meta || undefined,
  };
}

async function gotoWithRetry(page, url) {
  for (let attempt = 0; attempt <= RETRIES; attempt += 1) {
    try {
      await page.goto(url, { waitUntil: "domcontentloaded", timeout: 45000 });
      await page.waitForTimeout(RATE_LIMIT_MS);
      return;
    } catch (error) {
      if (attempt === RETRIES) {
        throw error;
      }
      await page.waitForTimeout(RATE_LIMIT_MS);
    }
  }
}

async function createSession() {
  const browser = await chromium.launch({ headless: true });
  const context = await browser.newContext();
  const page = await context.newPage();

  return {
    browser,
    context,
    page,
    close: async () => {
      await context.close();
      await browser.close();
    },
  };
}

async function withPage(options, runner) {
  if (options && options.page) {
    return runner(options.page);
  }

  const session = await createSession();
  try {
    return await runner(session.page);
  } finally {
    await session.close();
  }
}

module.exports = {
  RATE_LIMIT_MS,
  RETRIES,
  MAX_DISCOVERY_PAGES,
  normalizeText,
  normalizeMultilineText,
  toSingleLine,
  sanitizeTitle,
  sanitizeLocation,
  sanitizePlainDescription,
  sanitizeDescriptionHtml,
  decodeHtmlEntities,
  stripCssFragments,
  stripTrackingParams,
  usefulFieldValue,
  slugify,
  escapeHtml,
  canonicalizeUrl,
  normalizeUrlForIdentity,
  buildUrlIdentity,
  extractSourceIdFromUrl,
  buildStableJobId,
  buildStableGuid,
  parseDateToIso,
  htmlToStructuredPlainText,
  plainTextToHtml,
  normalizeHtmlFragment,
  extractJobPostingJsonLd,
  extractIdentifierFromJsonLd,
  extractLocationFromJsonLd,
  extractEmploymentTypeFromJsonLd,
  extractMetaDescription,
  selectDescriptionHtml,
  findValueByLabels,
  mapArrangementFromEmploymentType,
  normalizeJobRecord,
  gotoWithRetry,
  createSession,
  withPage,
};
