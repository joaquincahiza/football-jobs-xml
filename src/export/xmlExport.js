const fs = require("fs/promises");
const path = require("path");
const { loadJobs } = require("../storage/fileStore");
const {
  buildStableGuid,
  normalizeText,
  sanitizeTitle,
  sanitizeLocation,
  sanitizePlainDescription,
  sanitizeDescriptionHtml,
  stripTrackingParams,
  extractSourceIdFromUrl,
} = require("../connectors/utils");
const { exclusionReason } = require("../config/filters");

const OUTPUT_FILE = path.resolve(__dirname, "../../public/jobs.xml");
const ROOT_OUTPUT_FILE = path.resolve(__dirname, "../../jobs.xml");

function slugify(value) {
  return normalizeText(value)
    .toLowerCase()
    .normalize("NFD")
    .replace(/[\u0300-\u036f]/g, "")
    .replace(/[^a-z0-9]+/g, "-")
    .replace(/^-+|-+$/g, "");
}

function escapeXml(value) {
  return String(value || "")
    .replace(/&/g, "&amp;")
    .replace(/</g, "&lt;")
    .replace(/>/g, "&gt;")
    .replace(/"/g, "&quot;")
    .replace(/'/g, "&apos;");
}

function escapeForCdata(value) {
  return String(value || "").replace(/]]>/g, "]]]]><![CDATA[>");
}

function buildHtmlDescription(job) {
  if (job.html_description && job.html_description.trim()) {
    return job.html_description.trim();
  }

  const plain = escapeXml(job.plain_text_description || "");
  return `<p>${plain}</p>`;
}

function feedPublishedAt() {
  // Job Boardly sets expiry to published_at + 30 days and ignores expires_at.
  // Sending the employer's original posting date makes a live job look expired
  // on arrival. An empty value makes the importer use the import date instead.
  return "";
}

function feedExpiresAt(value) {
  const text = normalizeText(value);
  if (!text) {
    return "";
  }

  const parsed = new Date(text);
  if (Number.isNaN(parsed.getTime()) || parsed.getTime() <= Date.now()) {
    return "";
  }

  return parsed.toISOString().replace(/\.\d{3}Z$/, "Z");
}

function serializeJob(job) {
  const htmlDescription = escapeForCdata(buildHtmlDescription(job));
  const id = normalizeText(job.id || job.source_id || "");
  const title = sanitizeTitle(job.title || "") || normalizeText(job.title || "");
  const guid =
    normalizeText(job.guid) ||
    buildStableGuid(
      job.source_url || job.company_url || job.club_id || job.company_name,
      id
    ) ||
    `${id}-${slugify(title || id)}`;

  return [
    " <job>",
    `  <guid isPermaLink="false">${escapeXml(guid)}</guid>`,
    `  <id>${escapeXml(id)}</id>`,
    `  <url>${escapeXml(job.url)}</url>`,
    `  <application_link>${escapeXml(job.application_link)}</application_link>`,
    `  <title>${escapeXml(title)}</title>`,
    `  <arrangement>${escapeXml(job.arrangement || "fulltime")}</arrangement>`,
    `  <location_type>${escapeXml(job.location_type || "onsite")}</location_type>`,
    `  <location>${escapeXml(job.location)}</location>`,
    "  <location_limits><location>Worldwide</location></location_limits>",
    `  <published_at>${escapeXml(feedPublishedAt())}</published_at>`,
    `  <expires_at>${escapeXml(feedExpiresAt(job.expires_at))}</expires_at>`,
    "  <highlighted>false</highlighted>",
    "  <sticky>false</sticky>",
    `  <html_description><![CDATA[ ${htmlDescription} ]]></html_description>`,
    `  <plain_text_description>${escapeXml(job.plain_text_description)}</plain_text_description>`,
    `  <company_name>${escapeXml(job.company_name)}</company_name>`,
    `  <company_url>${escapeXml(job.company_url)}</company_url>`,
    `  <company_logo_url>${escapeXml(job.company_logo_url)}</company_logo_url>`,
    "  <salary_minimum/>",
    "  <salary_maximum/>",
    "  <salary_schedule/>",
    "  <salary_currency/>",
    " </job>",
  ].join("\n");
}

function companyKey(job) {
  return normalizeText(job.company_name || job.club || job.club_id)
    .toLowerCase()
    .normalize("NFD")
    .replace(/[\u0300-\u036f]/g, "")
    .replace(/&/g, " and ")
    .replace(/[^a-z0-9]+/g, " ")
    .trim();
}

function titleKey(job) {
  return companyKey({ company_name: sanitizeTitle(job.title) });
}

function stableJobId(job) {
  const explicit = normalizeText(job.source_id || job.id);
  if (/^\d{3,}$/.test(explicit)) {
    return explicit;
  }

  return (
    extractSourceIdFromUrl(job.url) ||
    extractSourceIdFromUrl(job.application_link) ||
    explicit
  );
}

function exportDedupeKey(job) {
  return `${companyKey(job)}::${titleKey(job)}::${stableJobId(job)}`;
}

function preferJob(candidate, current) {
  const candidateDate = normalizeText(candidate.published_at);
  const currentDate = normalizeText(current.published_at);
  if (candidateDate && currentDate && candidateDate !== currentDate) {
    return candidateDate > currentDate ? candidate : current;
  }
  if (candidateDate && !currentDate) {
    return candidate;
  }
  if (currentDate && !candidateDate) {
    return current;
  }

  const candidateLength = String(candidate.plain_text_description || "").length;
  const currentLength = String(current.plain_text_description || "").length;
  return candidateLength >= currentLength ? candidate : current;
}

function isUnusableStub(job) {
  const text = normalizeText(job.plain_text_description);
  if (text.length >= 300) {
    return false;
  }
  if (job.detail_complete === true) {
    return false;
  }
  if (job.detail_unavailable === true) {
    return true;
  }
  return /see description below/i.test(text);
}

function prepareJob(job) {
  const title = sanitizeTitle(job.title) || normalizeText(job.title);
  const htmlDescription = sanitizeDescriptionHtml(job.html_description || "");
  const plainTextDescription =
    sanitizePlainDescription(job.plain_text_description) ||
    sanitizePlainDescription(htmlDescription);
  return {
    ...job,
    title,
    location: sanitizeLocation(job.location),
    url: stripTrackingParams(job.url),
    application_link: stripTrackingParams(job.application_link || job.url),
    html_description: htmlDescription,
    plain_text_description: plainTextDescription,
  };
}

function prepareJobsForExport(jobsInput) {
  const jobs = Array.isArray(jobsInput) ? jobsInput : [];
  const kept = new Map();
  const excluded = new Map();
  let duplicates = 0;

  for (const job of jobs) {
    const prepared = prepareJob(job);
    if (isUnusableStub(prepared)) {
      excluded.set("short_description", (excluded.get("short_description") || 0) + 1);
      continue;
    }
    const reason = exclusionReason(prepared);
    if (reason) {
      excluded.set(reason, (excluded.get(reason) || 0) + 1);
      continue;
    }

    const key = exportDedupeKey(prepared);
    const existing = kept.get(key);
    if (!existing) {
      kept.set(key, prepared);
      continue;
    }

    duplicates += 1;
    kept.set(key, preferJob(prepared, existing));
  }

  const preparedJobs = Array.from(kept.values()).sort((a, b) => {
    const keyA = `${normalizeText(a.club_id)}::${normalizeText(a.id)}`;
    const keyB = `${normalizeText(b.club_id)}::${normalizeText(b.id)}`;
    return keyA.localeCompare(keyB);
  });

  return {
    jobs: preparedJobs,
    excluded,
    duplicates,
  };
}

async function exportJobsToXml(jobsInput) {
  const jobs = Array.isArray(jobsInput) ? jobsInput : await loadJobs();
  const prepared = prepareJobsForExport(jobs);
  if (prepared.excluded.size || prepared.duplicates) {
    const reasons = Array.from(prepared.excluded.entries())
      .map(([reason, count]) => `${reason}=${count}`)
      .join(" ");
    console.log(
      `[export] in=${jobs.length} out=${prepared.jobs.length} duplicates=${prepared.duplicates} ${reasons}`.trim()
    );
  }

  const xmlJobs = prepared.jobs.map((job) => serializeJob(job)).join("\n");
  const xml = `<jobs>\n${xmlJobs ? `${xmlJobs}\n` : ""}</jobs>\n`;

  await fs.mkdir(path.dirname(OUTPUT_FILE), { recursive: true });
  await fs.writeFile(OUTPUT_FILE, xml, "utf8");
  await fs.writeFile(ROOT_OUTPUT_FILE, xml, "utf8");

  return OUTPUT_FILE;
}

module.exports = {
  OUTPUT_FILE,
  ROOT_OUTPUT_FILE,
  exportJobsToXml,
  prepareJobsForExport,
  feedPublishedAt,
  feedExpiresAt,
};
