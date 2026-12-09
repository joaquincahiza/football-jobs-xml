const { normalizeText } = require("../connectors/utils");

// US K-12 / college hiring portals. These are not football-club vacancies.
const BLOCKED_APPLY_HOSTS = [
  "schoolspring.com",
  "tedk12.com",
  "applicantpro.com",
  "isolvedhire.com",
  "applicantpool.com",
  "applitrack.com",
];

const HARD_SCHOOL_EMPLOYER =
  /\b(school district|public schools|academy district|unified school district|high school|middle school|elementary school|montessori|\bisd\b|\busd\b)\b/i;

const SCHOOL_EMPLOYER =
  /\b(schools?|colleges?|universit(?:y|ies)|school district|montessori)\b/i;

const CLUB_ACADEMY_EXCEPTION =
  /\b(fc|afc|f\.c\.|football club|soccer club|football|soccer)\b/i;

function hostOf(value) {
  try {
    return new URL(String(value || "")).hostname.toLowerCase();
  } catch {
    return "";
  }
}

function hostIsBlocked(value) {
  const host = hostOf(value);
  if (!host) {
    return false;
  }

  return BLOCKED_APPLY_HOSTS.some(
    (domain) => host === domain || host.endsWith(`.${domain}`)
  );
}

function isSchoolEmployer(name) {
  const text = normalizeText(name);
  if (!text) {
    return false;
  }

  if (HARD_SCHOOL_EMPLOYER.test(text)) {
    return true;
  }

  if (!SCHOOL_EMPLOYER.test(text)) {
    return false;
  }

  // Club academies ("Arsenal Academy", "City Football School") are in scope.
  // A district or a "high school" already returned above.
  if (CLUB_ACADEMY_EXCEPTION.test(text) && !/\b(high school|public school|school district)\b/i.test(text)) {
    return false;
  }

  return true;
}

function isAmericanFootballRole(job) {
  const title = normalizeText(job && job.title);
  const description = normalizeText(job && (job.plain_text_description || job.html_description));
  const blob = `${title}\n${description}`;

  if (/\bamerican football\b/i.test(blob) || /\bgridiron\b/i.test(blob)) {
    return true;
  }

  if (/\b(quarterback|linebacker|wide receiver|running back|tight end)\b/i.test(title)) {
    return true;
  }

  // US schools say "football" for American football. Club jobs do not.
  if (isSchoolEmployer(job && job.company_name) && /\bfootball\b/i.test(title)) {
    return true;
  }

  return false;
}

function exclusionReason(job) {
  if (!job) {
    return "empty";
  }

  if (hostIsBlocked(job.application_link) || hostIsBlocked(job.url)) {
    return "school_portal";
  }

  if (isSchoolEmployer(job.company_name) || isSchoolEmployer(job.club)) {
    return "school_employer";
  }

  if (isAmericanFootballRole(job)) {
    return "american_football";
  }

  return "";
}

function shouldExcludeJob(job) {
  return Boolean(exclusionReason(job));
}

module.exports = {
  BLOCKED_APPLY_HOSTS,
  exclusionReason,
  shouldExcludeJob,
  isSchoolEmployer,
  isAmericanFootballRole,
};
