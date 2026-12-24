const { normalizeText } = require("../connectors/utils");

// US K-12 / college hiring portals. These are not football-club vacancies.
// Aston Villa is ingested by the Job Boardly aggregator from Workday.
const ASTON_VILLA_HOSTS = ["avfc.wd502.myworkdayjobs.com", "avfc.co.uk"];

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

function hostMatches(value, domains) {
  const host = hostOf(value);
  if (!host) {
    return false;
  }

  return domains.some((domain) => host === domain || host.endsWith(`.${domain}`));
}

function hostIsBlocked(value) {
  return hostMatches(value, BLOCKED_APPLY_HOSTS);
}

function isAstonVillaJob(job) {
  if (!job) {
    return false;
  }

  const clubId = normalizeText(job.club_id).toLowerCase();
  if (clubId === "astonvilla") {
    return true;
  }

  const names = [job.company_name, job.club, job.name]
    .map((value) => normalizeText(value).toLowerCase())
    .filter(Boolean);
  if (names.some((name) => name === "aston villa" || name.includes("aston villa"))) {
    return true;
  }

  return [job.url, job.application_link, job.company_url, job.source_url].some((value) =>
    hostMatches(value, ASTON_VILLA_HOSTS)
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

// Sports-tech boards also hire for other sports and for generic corporate roles.
// Club vacancies are left alone; this only applies to these company ids.
const SPORTS_TECH_CLUBS = new Set([
  "hudl",
  "catapult",
  "geniussports",
  "kitmanlabs",
  "transferroom",
  "statsperform",
  "skillcorner",
]);

const OTHER_SPORT_TITLE =
  /\b(american football|gridiron|basketball|nba|wnba|netball|ice hockey|baseball|softball|high school|college basketball|sportsbook|betting|gambling|talent community)\b/i;

const GENERIC_TITLE =
  /\b(engineers?|developers?|devops|quality assurance|\bqa\b|finance|finops|accountants?|accounting|legal|counsel|payroll|talent acquisition|marketing|\bseo\b|office assistant|office manager|designers?|inventory|order management|revenue operations|people systems|site reliability|hris|human resources)\b/i;

const CONTENT_TITLE = /\b(journalists?|journaliste|pigiste|producers?|copywriters?)\b/i;

const FOOTBALL_ROLE_TITLE =
  /\b(scouts?|analysts?|performance|data collection|data scientists?|computer vision|officiating|customer success|account managers?|account executives?|business development|sales managers?|solutions consultants?|partners?|implementation)\b/i;

const OTHER_SPORTS = [
  "basketball",
  "volleyball",
  "ice hockey",
  "baseball",
  "softball",
  "netball",
  "rugby",
  "american football",
];

function footballBlob(job) {
  return `${normalizeText(job && job.title)}\n${normalizeText(
    job && (job.plain_text_description || job.html_description)
  )}`.replace(/american football/gi, " ");
}

function hasFootballSignal(job) {
  const blob = footballBlob(job);
  if (/\b(soccer|wyscout|statsbomb|futbol|fútbol)\b/i.test(blob)) {
    return true;
  }
  return /\bfootball\b/i.test(blob);
}

function otherSportCount(job) {
  const blob = footballBlob(job).toLowerCase();
  return OTHER_SPORTS.filter((sport) => blob.includes(sport)).length;
}

function isSportsTechJob(job) {
  return SPORTS_TECH_CLUBS.has(normalizeText(job && job.club_id).toLowerCase());
}

function sportsTechExclusionReason(job) {
  if (!isSportsTechJob(job)) {
    return "";
  }

  const title = normalizeText(job && job.title);
  if (!title) {
    return "not_football_relevant";
  }

  if (OTHER_SPORT_TITLE.test(title) && !/\b(football|soccer)\b/i.test(title)) {
    return "not_football_relevant";
  }

  if (/\bamerican football\b/i.test(title)) {
    return "not_football_relevant";
  }

  if (GENERIC_TITLE.test(title) && !/\b(football|soccer|scout|wyscout|statsbomb)\b/i.test(title)) {
    return "not_football_relevant";
  }

  if (CONTENT_TITLE.test(title)) {
    return "not_football_relevant";
  }

  if (!hasFootballSignal(job)) {
    return "not_football_relevant";
  }

  const titleNamesFootball = /\b(football|soccer|wyscout|statsbomb)\b/i.test(
    title.replace(/american football/gi, " ")
  );
  if (!titleNamesFootball && otherSportCount(job) >= 2) {
    return "not_football_relevant";
  }

  if (!titleNamesFootball && !FOOTBALL_ROLE_TITLE.test(title) && !/\b(data|scout|performance)\b/i.test(title)) {
    return "not_football_relevant";
  }

  return "";
}

function exclusionReason(job) {
  if (!job) {
    return "empty";
  }

  if (isAstonVillaJob(job)) {
    return "aston_villa_aggregator";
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

  const sportsTechReason = sportsTechExclusionReason(job);
  if (sportsTechReason) {
    return sportsTechReason;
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
  isAstonVillaJob,
  sportsTechExclusionReason,
  SPORTS_TECH_CLUBS,
};
