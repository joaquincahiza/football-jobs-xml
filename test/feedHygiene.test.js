const test = require("node:test");
const assert = require("node:assert/strict");
const cheerio = require("cheerio");
const {
  sanitizeTitle,
  sanitizeLocation,
  sanitizePlainDescription,
  stripTrackingParams,
  findValueByLabels,
  mapArrangementFromEmploymentType,
} = require("../src/connectors/utils");
const { shouldExcludeJob, isAstonVillaJob, sportsTechExclusionReason } = require("../src/config/filters");
const greenhouse = require("../src/connectors/greenhouse");
const lever = require("../src/connectors/lever");
const { extractJobUrls } = require("../src/connectors/welcomekit");
const {
  prepareJobsForExport,
  feedPublishedAt,
  feedExpiresAt,
} = require("../src/export/xmlExport");

test("titles drop a trailing New badge and a Vacancies prefix", () => {
  assert.equal(
    sanitizeTitle("Finance Ledger Assistant ( Fixed Term) New"),
    "Finance Ledger Assistant ( Fixed Term)"
  );
  assert.equal(sanitizeTitle("NUW Hybrid Youth Scout (New)"), "NUW Hybrid Youth Scout");
  assert.equal(sanitizeTitle("Vacancies: Analyst"), "Analyst");
  assert.equal(sanitizeTitle("Newcastle United Scout"), "Newcastle United Scout");
});

test("locations drop css, postcodes, repeated parts, and country codes", () => {
  assert.equal(
    sanitizeLocation(
      "Manchester, GB #job-location.job-location-inline { display: inline; }"
    ),
    "Manchester, United Kingdom"
  );
  assert.equal(
    sanitizeLocation("Highbury House, London, N7 7AJ, GB"),
    "Highbury House, London, United Kingdom"
  );
  assert.equal(
    sanitizeLocation("Nyon, Switzerland, Nyon, 1260"),
    "Nyon, Switzerland"
  );
  assert.equal(
    sanitizeLocation("AFC Bournemouth Performance Centre, Wimborne, Wimborne, Dorset"),
    "AFC Bournemouth Performance Centre, Wimborne, Dorset"
  );
  assert.equal(
    sanitizeLocation("Chicago, IL, 60611, US"),
    "Chicago, IL, United States"
  );
});

test("titles decode entities and collapse whitespace", () => {
  assert.equal(
    sanitizeTitle("Women&apos;s Team &amp; Development   Squad"),
    "Women's Team & Development Squad"
  );
  assert.equal(
    mapArrangementFromEmploymentType("Internship"),
    "internship"
  );
  assert.equal(mapArrangementFromEmploymentType("Stage"), "internship");
});

test("descriptions lose css and relative times, and links lose tracking", () => {
  assert.equal(
    sanitizePlainDescription("Kick off 2 hours ago. <style>.x{display:inline}</style> Real duties."),
    "Kick off . Real duties."
  );
  assert.equal(
    stripTrackingParams("https://example.com/job/1?utm_source=feed&id=9"),
    "https://example.com/job/1?id=9"
  );
});

test("locations drop pasted vacancy metadata and empty colons", () => {
  assert.equal(
    sanitizeLocation(
      "Newcastle upon Tyne Discipline: Football Operations Job type: Casual Job ref: 012742 Published: 5 days ago Expiry date: 18 Dec 2026 08:00"
    ),
    "Newcastle upon Tyne"
  );
  assert.equal(sanitizeLocation(":"), "");
  assert.equal(sanitizeLocation("Job location:"), "");
  assert.equal(sanitizeLocation("Turf Moor, Lancashire, United Kingdom"), "Turf Moor, Lancashire, United Kingdom");
});

test("labelled location ignores an empty Job location badge", () => {
  const $ = cheerio.load(`
    <div><span class="d-block">Job location:</span></div>
    <div><span class="d-block">Job location: Newcastle upon Tyne</span></div>
  `);
  assert.equal(
    findValueByLabels($, ["location", "job location"]),
    "Newcastle upon Tyne"
  );
});

test("content filter drops US school portals and American football, keeps club jobs", () => {
  assert.equal(
    shouldExcludeJob({
      company_name: "Springfield Public Schools",
      title: "Head Football Coach",
      url: "https://springfield.schoolspring.com/job/1",
      application_link: "https://springfield.schoolspring.com/job/1",
    }),
    true
  );
  assert.equal(
    shouldExcludeJob({
      company_name: "Lincoln High School",
      title: "Football Coach",
      url: "https://example.com/job/1",
      application_link: "https://example.com/job/1",
    }),
    true
  );
  assert.equal(
    shouldExcludeJob({
      company_name: "Some Club",
      title: "Analyst",
      plain_text_description: "Experience in American football is useful.",
      url: "https://example.com/job/2",
      application_link: "https://example.com/job/2",
    }),
    true
  );
  assert.equal(
    shouldExcludeJob({
      company_name: "Burton Albion",
      title: "Primary Alternative Education Deliverer",
      url: "https://irecruit.efl.com/vacancies/3558/job.html",
      application_link: "https://irecruit.efl.com/vacancies/3558/job.html",
    }),
    false
  );
  assert.equal(
    shouldExcludeJob({
      company_name: "Newcastle United",
      title: "Academy Regional Scout",
      url: "https://careers.newcastleunited.com/job/1",
      application_link: "https://careers.newcastleunited.com/job/1",
    }),
    false
  );
});

test("Aston Villa jobs and avfc apply links are excluded", () => {
  assert.equal(
    isAstonVillaJob({
      club_id: "astonvilla",
      company_name: "Aston Villa",
      url: "https://avfc.wd502.myworkdayjobs.com/avfc_careers/job/London/Analyst_R1",
      application_link: "https://avfc.wd502.myworkdayjobs.com/avfc_careers/job/London/Analyst_R1",
    }),
    true
  );
  assert.equal(
    shouldExcludeJob({
      company_name: "Some Other Club",
      title: "Analyst",
      url: "https://example.com/job/1",
      application_link: "https://www.avfc.co.uk/careers/analyst",
    }),
    true
  );
  assert.equal(
    isAstonVillaJob({
      company_name: "Newcastle United",
      url: "https://careers.newcastleunited.com/job/1",
      application_link: "https://careers.newcastleunited.com/job/1/apply",
    }),
    false
  );
});

test("the feed leaves published_at empty and keeps a future expires_at", () => {
  assert.equal(feedPublishedAt(), "");
  const future = new Date(Date.now() + 10 * 24 * 60 * 60 * 1000).toISOString();
  const past = new Date(Date.now() - 10 * 24 * 60 * 60 * 1000).toISOString();
  assert.match(feedExpiresAt(future), /^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}Z$/);
  assert.equal(feedExpiresAt(past), "");
  assert.equal(feedExpiresAt("not-a-date"), "");
  assert.equal(feedExpiresAt(""), "");
});

test("export dedupe collapses the same vacancy when only the New badge differs", () => {
  const prepared = prepareJobsForExport([
    {
      club_id: "newcastle",
      company_name: "Newcastle United",
      id: "6110339",
      source_id: "6110339",
      title: "Finance Ledger Assistant ( Fixed Term) New",
      url: "https://careers.newcastleunited.com/job/finance-ledger-assistant-fixed-term-6110339",
      application_link: "https://careers.newcastleunited.com/job/finance-ledger-assistant-fixed-term-6110339/apply",
      location: "Newcastle upon Tyne Discipline: Finance Job type: Fixed-Term",
      published_at: "2026-12-08T00:00:00Z",
      plain_text_description: "short",
    },
    {
      club_id: "newcastle",
      company_name: "Newcastle United",
      id: "6110339",
      source_id: "6110339",
      title: "Finance Ledger Assistant ( Fixed Term)",
      url: "https://careers.newcastleunited.com/job/finance-ledger-assistant-fixed-term-6110339",
      application_link: "https://careers.newcastleunited.com/job/finance-ledger-assistant-fixed-term-6110339",
      location: "Newcastle upon Tyne",
      published_at: "2026-12-09T00:00:00Z",
      plain_text_description: "longer description",
    },
  ]);

  assert.equal(prepared.jobs.length, 1);
  assert.equal(prepared.duplicates, 1);
  assert.equal(prepared.jobs[0].title, "Finance Ledger Assistant ( Fixed Term)");
  assert.equal(prepared.jobs[0].location, "Newcastle upon Tyne");
  assert.equal(prepared.jobs[0].published_at, "2026-12-09T00:00:00Z");
});

test("sports-tech filter keeps football roles and drops other sports and generic jobs", () => {
  assert.equal(
    sportsTechExclusionReason({
      club_id: "hudl",
      title: "Customer Success Manager II - Italy and DACH",
      plain_text_description: "You'll manage a portfolio of mid-market football accounts across Italy.",
    }),
    ""
  );
  assert.equal(
    sportsTechExclusionReason({
      club_id: "geniussports",
      title: "Football Officiating Specialist",
      plain_text_description: "Support football officiating operations.",
    }),
    ""
  );
  assert.equal(
    sportsTechExclusionReason({
      club_id: "skillcorner",
      title: "Senior Data Scientist - Football",
      plain_text_description: "Build football tracking models.",
    }),
    ""
  );
  assert.equal(
    sportsTechExclusionReason({
      club_id: "hudl",
      title: "Customer Success Manager II - Basketball",
      plain_text_description: "Support basketball teams.",
    }),
    "not_football_relevant"
  );
  assert.equal(
    sportsTechExclusionReason({
      club_id: "catapult",
      title: "Senior Software Engineer",
      plain_text_description: "Help football clubs explore our data.",
    }),
    "not_football_relevant"
  );
  assert.equal(
    sportsTechExclusionReason({
      club_id: "hudl",
      title: "Solutions Consultant I",
      plain_text_description: "You'll cover football, basketball and rugby clubs.",
    }),
    "not_football_relevant"
  );
  assert.equal(
    sportsTechExclusionReason({
      club_id: "liverpool",
      title: "Senior Software Engineer",
      plain_text_description: "Club engineering role.",
    }),
    ""
  );
});

test("public board connectors read stable ids from listing urls", () => {
  assert.equal(
    greenhouse.boardTokenFromUrl("https://boards-api.greenhouse.io/v1/boards/hudl/jobs"),
    "hudl"
  );
  assert.equal(
    greenhouse.jobIdFromUrl("https://job-boards.greenhouse.io/hudl/jobs/8274728"),
    "8274728"
  );
  assert.equal(
    lever.companyFromUrl("https://api.lever.co/v0/postings/kitmanlabs?mode=json"),
    "kitmanlabs"
  );
  assert.equal(
    lever.postingIdFromUrl("https://jobs.lever.co/kitmanlabs/aced9e6c-46fd-47d3-b2e9-7900b2a7f843"),
    "aced9e6c-46fd-47d3-b2e9-7900b2a7f843"
  );
  assert.deepEqual(
    extractJobUrls(
      '<a href="/jobs/senior-football-data-scient-ist_paris">Football</a><a href="/jobs/candidatures-spontanees">Open</a>',
      "https://skillcorner.welcomekit.co/"
    ),
    ["https://skillcorner.welcomekit.co/jobs/senior-football-data-scient-ist_paris"]
  );
});
