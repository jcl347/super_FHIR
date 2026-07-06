# super_FHIR

## Project scaffold

This repository is a working/reference space for a health insurance payer's
FHIR test-environment initiative. There is no application code here yet — the
content below is a research reference compiled to inform the design of a
pipeline that pulls FHIR test data (from real hospital-published endpoints
where feasible, and from synthetic/sandbox sources otherwise) into a test
Snowflake environment for use from Python, PySpark, and SQL.

When adding code to this repo:
- Keep credentials, client secrets, and any real patient data out of the
  repo and out of commits. Only synthetic/sandbox data belongs here.
- Prefer NDJSON (one resource per line) as the canonical on-disk format for
  FHIR data landed from bulk `$export`, since that is what loads cleanly
  into a single-VARIANT-column Snowflake table (see Part B below).
- Document any new hospital/EHR endpoint or credential source you add,
  including whether it's a production endpoint, a vendor sandbox, or
  synthetic data, and cite where you got it.

Research below is dated **2026-07-06**. FHIR endpoint directories, CMS rule
timelines, and HIE org names change; re-verify anything load-bearing before
relying on it in a build. Every claim is marked **VERIFIED** (I fetched a
primary source myself and cite it) or **INFERRED/UNCERTAIN** (secondary
source, trade press, or reasoning without a primary citation) — check the
tag before treating a claim as fact.

---

# Part A — LA-area hospital FHIR landscape for a payer

## A.1 Which LA-area hospital systems expose FHIR APIs, on what platform, and where

### How to find these yourself

- **Epic**: `https://open.epic.com/MyApps/Endpoints` is Epic's public directory
  of FHIR R4 (and legacy DSTU2) endpoints. It's a human-readable table with a
  machine-readable download (a FHIR `Bundle` of `Endpoint`/`Organization`
  resources, ~1,200+ entries). No login required. **VERIFIED** — I fetched
  this page directly on 2026-07-06 (via `curl`, not a rendered/summarized
  copy) and extracted the raw `<td>id, name, url</td>` rows.
- **Oracle Health (Cerner)**: the equivalent public directory is on GitHub —
  `github.com/oracle-samples/ignite-endpoints`, with raw JSON bundles at
  `oracle_health_fhir_endpoints/millennium_provider_r4_endpoints.json`
  (provider-facing) and `millennium_patient_r4_endpoints.json`
  (patient-facing). Every listed base URL follows the pattern
  `https://fhir-ehr.cerner.com/r4/{endpoint-id}/`. **VERIFIED** — I
  downloaded and parsed both JSON bundles directly on 2026-07-06.
- **ONC Lantern project** (`lantern.healthit.gov`, redirects to
  `healthit.gov/topic/interoperability/investments/lantern-project`): a
  public ONC dashboard that crawls FHIR servers' `/metadata`
  (CapabilityStatement) endpoints nationally and reports FHIR version,
  supported resources, and security/SMART configuration. **Useful for
  validating conformance of a URL you already have, not for discovering a
  health system's URL from scratch** — it doesn't provide a name→URL lookup
  in the way the Epic/Oracle directories do. **VERIFIED** description via
  direct fetch of the healthit.gov page; I did not exhaustively query
  Lantern's own data explorer for each LA system.
- **CMS Provider Directory / Blue Button 2.0**: this is a **different,
  payer-side thing** — CMS's own Medicare claims/beneficiary FHIR API, not a
  directory of hospital-published endpoints. Don't confuse the two. See
  Part A.5 for what it actually offers.

### Findings by system (LA-area)

| System | EHR platform | FHIR directory presence | Base URL (as published, subject to change) | Confidence |
|---|---|---|---|---|
| **Cedars-Sinai** | Epic | Epic directory | `https://cslinkmobile.csmc.edu/fhirproxy/api/FHIR/R4` | **VERIFIED** — raw Epic bundle row, id 709 |
| **UCLA Health** | Epic | Epic directory | `https://arrprox.mednet.ucla.edu/FHIRPRD/api/FHIR/R4` (org: "UCLA Medical Center"); a separate entry "UCLA Health Medicare Advantage Plan" exists at `.../FHIRPRD/HEALTHPLAN/api/FHIR/R4` — that's UCLA's *health plan* (payer) tenant, not the hospital's clinical data | **VERIFIED** — raw Epic bundle rows, id 341 |
| **Keck Medicine of USC** | Oracle Health / Cerner | Oracle Health directory (as "USC Health System on behalf of its inpatient and outpatient facilities"); absent from Epic's list | `https://fhir-ehr.cerner.com/r4/e6f9b4bf-142e-47be-8246-33cebe5229b6/` | Platform **VERIFIED** independently by Becker's Hospital Review ("Keck Medicine of USC implements Cerner PDMP access for EHR") and cerner.com/clients/keck-medicine-of-usc; directory entry **VERIFIED** from raw Oracle JSON |
| **Providence** (Southern California) | Epic | Epic directory, but not LA/OC-specific — Providence runs a shared multi-state Epic tenant | `https://haikuor.providence.org/fhirproxy/api/FHIR/R4` (entry: "Providence Health & Services – Oregon/California"). A second, facility-specific entry exists for the Cedars-Sinai/Providence joint venture: **"Providence Cedars Sinai Tarzana"** → `https://haikuor.providence.org/fhirproxy/api/FHIR/R4` (id 6277) | **VERIFIED** from raw Epic bundle. Legacy St. Joseph Health facilities were reportedly still on MEDITECH as of the last Providence system-wide Epic push — **INFERRED/UNCERTAIN** which specific SoCal facilities have fully cut over as of mid-2026 (source: AHA Center for Health Innovation market scan, trade press, not a primary Providence disclosure) |
| **Kaiser Permanente Southern California** | Epic | Epic directory | `https://fhir.kp.org/service/ptnt_care/EpicEdiFhirRoutingSvc/v2014/esb-envlbl/226/api/FHIR/R4/` (entry: "Kaiser Permanente - Southern California") | **VERIFIED** from raw Epic bundle. Note: Kaiser's FHIR base URL is routed through an internal ESB path per KP region/instance — Northern California has a distinct URL — confirm the exact path against a fresh directory pull before building against it, since these path segments look environment-specific |
| **Dignity Health / CommonSpirit Health** | Mixed — CommonSpirit is mid-migration to a single Epic instance system-wide (target completion ~2030 per Becker's); as of the last reporting, ~65% of the system was on Epic, 11 EHRs remained across 5 regions | A single consolidated national Epic entry, "CommonSpirit Health," appears in Epic's directory; no LA-facility-specific URL (e.g., California Hospital Medical Center, St. Vincent, Northridge) is separately listed. A distinct "Dignity Health CAREB" entry also appears in Oracle Health's bundle, of unclear/unconfirmed facility mapping | Migration status **VERIFIED** via Becker's Hospital Review reporting on CommonSpirit's "OneEHR" initiative; specific LA-facility endpoint mapping **INFERRED/UNCERTAIN** |
| **LA County Dept. of Health Services** (LAC+USC, Harbor-UCLA, Olive View-UCLA, Rancho Los Amigos) | Oracle Health / Cerner (internal name **"ORCHID"** — PowerChart/FirstNet/SurgiNet) | Oracle Health directory, as "LOS ANGELES COUNTY DEPT OF HEALTH SERVICES"; absent from Epic's list | `https://fhir-ehr.cerner.com/r4/208486af-ceea-4a7d-b4d7-95c884a327df/` | Platform name/rollout **VERIFIED** via California Healthline and dhs.lacounty.gov; directory entry **VERIFIED** from raw Oracle JSON |
| **Children's Hospital Los Angeles (CHLA)** | Oracle Health / Cerner | Oracle Health directory, as "Children's Hospital Los Angeles"; absent from Epic's list | `https://fhir-ehr.cerner.com/r4/fjycTxieSBez9BFs-LP0YIikqnvefkZc/` | **VERIFIED** from raw Oracle JSON |
| **MemorialCare** (Long Beach Memorial, Orange Coast, Saddleback, Miller Children's) | Epic | Epic directory | Two candidate URLs surfaced across two independent lookups: `https://epicproxy.et0498.epichosted.com/APIProxyPRD/api/FHIR/R4` (id 342, from my direct raw-HTML parse) and `https://fhir.memorialcare.org/fhir/api/FHIR/R4/` (from a second, independent fetch). These may both be live (a legacy proxy path and a newer vanity domain) — **re-pull the live bundle before hard-coding either** | **VERIFIED presence**, exact current base URL **UNCERTAIN** pending re-check — directory contents can change between fetches |
| **Torrance Memorial Medical Center** | Oracle Health / Cerner | Oracle Health directory; absent from Epic's list | `https://fhir-ehr.cerner.com/r4/Dbsl25a-uo0gf9Q0PnfwA-QlUbZ5qTHL/` | Directory entry **VERIFIED** from raw Oracle JSON; platform independently corroborated by cerner.com/clients/torrance-memorial-health-system and public reviews — **INFERRED/lightly-sourced** beyond the directory listing itself |
| **Huntington Health** (Pasadena; formerly Huntington Memorial Hospital) | Epic, via **CS-Link** — Cedars-Sinai's shared Epic instance, following Huntington's 2021 affiliation with Cedars-Sinai | Shares Cedars-Sinai's Epic directory entry (id 709, same base URL as Cedars-Sinai above) rather than having its own. A separate, apparently **stale** "Huntington Hospital" entry also exists in Oracle Health's bundle at `https://fhir-ehr.cerner.com/r4/4f35ff00-14bf-43a5-ae42-4f4f2c554bc0/` — almost certainly a pre-affiliation legacy Cerner record | Epic/CS-Link affiliation **VERIFIED** via Cedars-Sinai newsroom coverage of the 2021 affiliation and its 3-year-anniversary retrospective; both endpoint-bundle entries **VERIFIED** as present, but the Cerner one should be treated as **UNCERTAIN/likely dead** |
| **Adventist Health** (Glendale, White Memorial) | Historically Cerner; **mid-migration to Epic system-wide** (all 28 hospitals/440 clinics on the West Coast + Hawaii), reported target go-live ~September 2026 | Not found in either Epic's or Oracle Health's current public directories for the LA-area facilities specifically. Do not confuse with **AdventHealth** (Florida-based, unrelated company) which *is* Epic-listed (`https://mobile.adventhealth.com/oauth2-PRD/api/FHIR/R4`) | Migration and timeline **VERIFIED** via Becker's Hospital Review ("Adventist Health moves to Epic," "Adventist Health taps $1B in bonds to fund Epic EHR"); absence from current directories **VERIFIED** by direct query (i.e., confirmed absent, not just "not found") |
| **PIH Health** | Reported as having selected Epic | Not found in either public directory | — | Epic selection **INFERRED/weakly sourced** (a software-purchase tracking database, appsruntheworld.com, not a primary/press source); no confirmable public FHIR base URL |

**Net for a payer test build**: the fastest path to a *real, currently-published* base URL is Cedars-Sinai, UCLA Health, Kaiser Permanente SoCal, Keck/USC (Oracle Health), LA County DHS (Oracle Health), CHLA (Oracle Health), MemorialCare, or Torrance Memorial (Oracle Health) — but see Part A.2–A.4 below for why having a base URL is not the same as being able to pull data from it as a payer.

## A.2 What's actually retrievable, and under which access mode

**US Core / USCDI**: the current published US Core Implementation Guide is
**STU 6.1.0** (`hl7.org/fhir/us/core/`), with an in-progress STU9 build
(`build.fhir.org/ig/HL7/US-Core/`) reflecting newer USCDI versions.
**VERIFIED**. US Core profiles cover Patient, Encounter, Condition,
Observation, Procedure, MedicationRequest, AllergyIntolerance, Immunization,
DiagnosticReport, CarePlan, DocumentReference, CareTeam, Goal, Location,
Organization, Practitioner/PractitionerRole, ServiceRequest, Specimen,
Provenance, and (in newer builds) Coverage as insurance-info-on-file.
**VERIFIED** (IG table of contents).

**Important correction to the naive assumption**: **ExplanationOfBenefit is
not a hospital/EHR-side resource.** It's defined by the CARIN Alliance's
"CARIN IG for Blue Button" (`build.fhir.org/ig/HL7/carin-bb/`) and Da Vinci
PDEX (`hl7.org/fhir/us/davinci-pdex/`) — payer-authored IGs used for the CMS
Patient Access API and payer-to-payer exchange. A hospital's FHIR server has
no reason to expose adjudicated claims data; that only exists on the payer
side. Coverage (the patient's insurance-on-file, as recorded by the
provider) can appear in a hospital's US Core feed, but full EOB/claims
detail cannot. **VERIFIED** (IG scope statements) — this is a load-bearing
distinction for scoping the pipeline correctly.

Three real access modes, and what a payer can expect from each:

- **(a) SMART on FHIR patient-facing apps**: patient OAuth2-authorizes an
  app; the app receives that one patient's US Core-scoped data. This is the
  most realistic pathway for simulating a "patient consented data pull" in a
  test environment. **VERIFIED** (US Core / SMART App Launch spec,
  `hl7.org/fhir/smart-app-launch/`).
- **(b) B2B / backend services** (SMART Backend Services, client-credentials
  OAuth2, `hl7.org/fhir/smart-app-launch/backend-services.html`): realistically
  only granted by a hospital to a client it has **pre-authorized** — another
  provider, a registry, or a contracted intermediary. **A payer has no
  standing to invoke this against an arbitrary hospital's FHIR server absent
  a specific contract or individual patient consent.** **VERIFIED**
  (spec + reasoning).
- **(c) Bulk FHIR `$export`** (HL7 Bulk Data Access IG,
  `hl7.org/fhir/uv/bulkdata/`): invoked only by a client the server has
  pre-authorized via SMART Backend Services auth. Real-world use is
  population-level (an ACO exporting its attributed patients, or a payer
  exporting *its own* members if the provider has a data-sharing agreement)
  — **not** something a payer can call unprompted against a hospital.
  **VERIFIED**.
- **(d) Payer-to-payer exchange** (CMS-9115-F / CMS-0057-F): data flows
  **between payers**, at patient request, and is the USCDI-scoped
  claims/encounter/clinical data the *other payer already holds* from its
  own Patient Access API dataset — **not new clinical data pulled from
  hospitals**. **VERIFIED** via CMS FAQ
  (`cms.gov/priorities/burden-reduction/overview/interoperability/frequently-asked-questions/payer-payer-api`).

## A.3 Regulatory access pathways relevant to a payer

- **21st Century Cures Act information blocking (ONC)**: regulates three
  "actor" types — healthcare providers, health IT developers of certified
  health IT, and HINs/HIEs — prohibiting practices likely to interfere with
  access/exchange/use of electronic health information (EHI) absent a
  recognized exception. Providers are held to an "actual knowledge"
  standard; developers/HINs to a "knew or should have known" standard.
  Provider disincentives were finalized July 1, 2024
  (Federal Register 2024-13793) and enforcement reportedly began in early
  2026. **VERIFIED** core mechanics (healthit.gov/information-blocking,
  Federal Register); the "enforcement is now active" framing is sourced to
  a law-firm client alert (Holland & Knight), so treat the exact
  enforcement-start date as **lightly-sourced/UNCERTAIN** pending a primary
  HHS/OIG confirmation. **This rule constrains hospitals from refusing
  reasonable data requests — it does not itself grant a payer a technical or
  legal right to pull clinical data without patient authorization.**
- **CMS-9115-F** (CMS Interoperability and Patient Access final rule, 2020):
  requires CMS-regulated payers (MA, Medicaid/CHIP managed care, QHP issuers
  on FFEs) to build a Patient Access API and Provider Directory API; the
  payer-to-payer provision existed but was under enforcement discretion
  since Dec 2021. **VERIFIED**
  (cms.gov/.../cms-interoperability-patient-access-final-rule-cms-9115-f).
  This rule governs what **payers must expose**, not what hospitals must
  expose to payers.
- **CMS-0057-F** (CMS Interoperability and Prior Authorization final rule,
  finalized Jan 17, 2024): compliance timeline —
  - **Jan 1, 2026**: operational prior-auth process requirements (72-hour
    expedited / 7-day standard decisions); first public PA metrics due
    Mar 31, 2026.
  - **Jan 1, 2027**: API requirements go live in production — Patient
    Access API (adds PA status), **Provider Access API** (payer shares
    claims/encounter/clinical data *with* in-network providers, patient
    opt-out available), **Payer-to-Payer API**, and **Prior Authorization
    API**.
  **VERIFIED** (cms.gov/.../cms-interoperability-prior-authorization-final-rule-cms-0057-f),
  cross-checked against multiple vendor summaries (Firely, Tegria,
  Clearlink). Note the **direction** of the Provider Access API is
  payer→provider (the payer pushes its own claims data to providers who
  need it for care) — it is not a mechanism for a payer to pull clinical
  detail out of a hospital's EHR.
- **TEFCA / QHINs**: live since Dec 2023; as of 2026, roughly 11 designated
  QHINs (including eHealth Exchange, Health Gorilla, Epic Nexus, MedAllies,
  KONZA, CommonWell, and — reportedly newly designated — Oracle Health),
  with 21,000+ organizations live on the network
  (`rce.sequoiaproject.org/designated-qhins/`, `healthit.gov/policy/tefca/`).
  **VERIFIED** general status. Whether a payer can straightforwardly join as
  a Participant and query for a "Payment" exchange purpose without
  per-patient authorization is **UNCERTAIN** — worth confirming directly
  with a candidate QHIN before assuming it's operationally available.
- **Carequality & CommonWell**: CommonWell has been a Carequality Implementer
  since 2018 (mutual query access between networks); CommonWell became a
  designated QHIN in 2024 and completed its TEFCA-readiness technical
  migration in Nov 2025 (commonwellalliance.org). **VERIFIED** re:
  CommonWell/Carequality/TEFCA relationship. Whether the specific LA
  hospitals above participate in Carequality/CommonWell is **UNCERTAIN** —
  not established by this research; check each system's own interoperability
  page or the Carequality/CommonWell participant directories directly.
- **California's CalHHS Data Exchange Framework (DxF)**: signed into law
  July 27, 2021; Data Sharing Agreement (DSA) signing deadline Jan 31, 2023
  (1,400+ signatories, including 114+ hospitals and 75+ health plans); full
  data-exchange obligations began **Jan 31, 2024**, with some
  smaller/deferred entity types pushed to Jan 31, 2026. Portal:
  `dxf.chhs.ca.gov`. **VERIFIED** (cdii.ca.gov, dxf.chhs.ca.gov). Notably,
  L.A. Care Health Plan was reported as the first CA managed care plan to
  send claims/encounter/clinical data to LANES via FHIR under DxF — a
  concrete example of a payer→HIE FHIR flow already happening in LA.
  **VERIFIED** via HealthcareInnovationGroup coverage — a secondary source,
  so treat as **lightly-sourced** on the specifics.

## A.4 LA-area HIEs, and what's realistically obtainable with vs. without patient authorization

- **LANES** (Los Angeles Network for Enhanced Services): a nonprofit
  QHIO/HIE covering LA County — reportedly 40+ hospitals, 350+ FQHCs, all 6
  Medi-Cal managed care plans in LA County, 10M+ patients — operating on an
  **opt-out model** (data is shared by default unless a patient opts out).
  **VERIFIED** general description (lanesla.org, lanesla.org/faqs). This
  opt-out design makes LANES membership a realistic channel for a payer to
  obtain **population-level** clinical + claims data, distinct from
  per-patient SMART consent.
- **Manifest MedEx (MX)**: describes itself as California's largest
  nonprofit health data network (140+ hospitals, 19 health plans, 44M
  lives), having affiliated with SCHIO (Oct 2025) and Orange County Partners
  in Health (Apr 2026) — i.e., it has grown via affiliation rather than
  being renamed/absorbed into a different-named successor.
  **VERIFIED/lightly-sourced** — sourced to Manifest MedEx's own press
  releases rather than independent confirmation; treat the specific
  membership counts as self-reported. MX and LANES are separate
  organizations, both operating as DxF QHIOs; LANES is the LA County-focused
  one.

**Summary matrix — what a payer can realistically get:**

| Path | What's realistically obtainable |
|---|---|
| No patient authorization, no contract | Essentially nothing clinical. Provider directory / NPI-style data at most. Information-blocking rules stop hospitals from *refusing* reasonable requests but don't compel opening a FHIR API to an uncontracted payer. |
| Patient-mediated SMART app | Full US Core dataset for that one patient (Condition, Observation, Procedure, MedicationRequest, etc.) — the most realistic pattern to simulate in a **test** sandbox, since sandboxes provide exactly this flow with synthetic patients. |
| B2B backend services / bulk `$export` | Only with the hospital's/EHR's pre-authorization — a contract (ACO participation, HIE membership, DxF/CalHHS DSA, direct bilateral agreement). |
| HIE / TEFCA / Carequality / CommonWell | Broader population-level clinical + claims data via QHIO/QHIN participation agreements — LANES's opt-out model is the most scalable non-per-patient channel for an LA-focused payer, per the L.A. Care Health Plan → LANES precedent above. |
| Payer-to-payer (CMS-9115-F / CMS-0057-F) | Claims/encounter/USCDI clinical data the *other payer* already holds — not new data pulled from hospitals. |

**Recommendation for the test environment**: build the "patient-authorized"
half of the pipeline against a SMART on FHIR sandbox (Epic's own, or a public
US Core test server), and treat any "population-level HIE feed" scenario as
a *simulated* LANES-style bulk feed using synthetic data — don't plan to hit
a real LA hospital's production FHIR endpoint without an actual contract in
place.

## A.5 Genuinely open/test data sources

- **Hospital price-transparency machine-readable files (MRFs)**: required
  under 45 CFR Part 180 (effective Jan 1, 2021). As of **July 1, 2024**,
  files must conform to a CMS-specified template (CSV "tall"/"wide", or
  JSON), with a required filename convention
  `<ein>_<hospital-name>_standardcharges.[json|csv]`; as of **Jan 1, 2025**,
  additional elements (Estimated Allowed Amount, drug unit/type, applicable
  modifiers) became mandatory. Templates/data dictionary:
  `github.com/CMSgov/hospital-price-transparency`. **VERIFIED**
  (cms.gov hospital price transparency page + CMS webinar slides). Further
  CY2026 changes were under discussion in CMS materials as of late 2025 —
  **UNCERTAIN** exactly which CY2026 elements are final vs. proposed as of
  this writing; check the current OPPS/ASC final rule text if it matters
  operationally.
  - Spot-checked and **VERIFIED**: Cedars-Sinai
    (`cedars-sinai.org/price-transparency.html`), UCLA Health
    (`uclahealth.org/patient-resources/billing-insurance/price-transparency/machine-readable-files`
    — UCLA's own page notes files "may be as large as one Terabyte"), and
    Keck Medicine of USC (`keckmedicine.org/hospital-pricing-information/`,
    chargemaster downloads, explicitly not reflecting negotiated/insurer
    rates). The other LA systems were not individually re-checked but should
    follow the same CMS-template pattern.
- **CMS synthetic/Medicare claims sources**:
  - **DE-SynPUF**: a 5% synthetic sample of 2008 Medicare beneficiaries with
    2008–2010 claims (Beneficiary Summary, Inpatient, Outpatient, Carrier,
    Part D Prescription Drug Event), free, no DUA required.
    **VERIFIED** (`cms.gov/data-research/.../medicare-claims-synthetic-public-use-files`).
    Old data (2008–2010) — good for claims-structure testing, not current
    coding/pricing patterns.
  - **CMS Blue Button 2.0 sandbox** (`sandbox.bluebutton.cms.gov`,
    docs at `bluebutton.cms.gov`): a FHIR API (STU3-based) exposing
    **Patient, Coverage, and ExplanationOfBenefit** for **10,000 synthetic**
    Medicare beneficiaries, with pre-issued test logins; synthetic records
    use negative FHIR IDs. Free developer registration, no PHI, no approval
    process for sandbox use. **VERIFIED**
    (`bluebutton.cms.gov/api-documentation/developer-sandbox/`). This is
    genuinely the closest **open** analog to "payer FHIR data (EOB/Coverage)
    for testing" available today.
  - **CMS Beneficiary Claims Data API (BCDA)** (`bcda.cms.gov`): bulk-FHIR
    (not per-patient), returns ExplanationOfBenefit/Patient/Coverage NDJSON
    for an ACO's attributed beneficiaries; sandbox is open to try/download
    synthetic files without being an actual ACO. **VERIFIED**
    (`bcda.cms.gov/api-documentation.html`).
  - **CMS Data at the Point of Care (DPC)** (`dpc.cms.gov`): another
    bulk-FHIR pilot (NDJSON EOB), ships ~101 sample synthetic
    patients/MBIs uploadable via `github.com/CMSgov/dpc-app`. **VERIFIED**
    docs exist; **UNCERTAIN** whether DPC is still an actively operating
    pilot as of mid-2026 — confirm before building against it.
- **EHR-vendor / HL7 public FHIR sandboxes** (all synthetic data, none of
  these expose real patients):
  - **Epic** (`fhir.epic.com`): free developer registration, auto-provisioned
    non-production client, fabricated test patients only. **VERIFIED**.
  - **Oracle Health / Cerner**: developer portal is the **code console**
    (`code-console.cerner.com`), free CernerCare account; there is also an
    **open, unauthenticated read-only** sandbox at `fhir-open.cerner.com`
    usable without registration. **VERIFIED**
    (`docs.oracle.com/en/industries/health/millennium-platform-apis/`,
    Cerner's own "SMART on FHIR tutorial").
  - **SMART Health IT sandbox** (`launch.smarthealthit.org`): no
    registration, HAPI-based FHIR servers (DSTU2/STU3/R4/R5) pre-loaded with
    Synthea-style synthetic patients. **VERIFIED**.
  - **HAPI FHIR public test server** (`hapi.fhir.org`): open, no
    registration, explicitly **not** a persistent store — data is
    periodically purged; maintainers warn against storing PHI or
    bulk-scripting the whole DB, and recommend Synthea for anything you need
    to control. **VERIFIED** (HAPI FHIR Google Group notice).
  - HL7's own community-maintained list of public test servers:
    `confluence.hl7.org/display/FHIR/Public+Test+Servers` (volunteer-run,
    reliability not guaranteed). **VERIFIED** page exists.

---

# Part B — Getting FHIR test data into Snowflake

## B.1 Concrete test-data sources for the pull

- **Synthea** (`github.com/synthetichealth/synthea`): real, actively
  maintained, MITRE-originated open-source synthetic patient generator
  (Java). **VERIFIED**. Run via `./gradlew build && ./run_synthea -p 100`.
  - Default output is **one FHIR Bundle JSON per patient**, not NDJSON — set
    `exporter.fhir.bulk_data=true` in `synthea.properties` to get
    one-resource-type-per-line NDJSON instead, which is the format you
    actually want for Snowflake `COPY INTO`/Snowpipe (see B.2).
    **VERIFIED** (Synthea wiki, "Records/HL7 FHIR").
  - Synthea generates `Claim`, `ExplanationOfBenefit`, and `Coverage`
    resources, plus a dedicated **CPCDS export**
    (`--exporter.cpcds.export true`) producing flat CSVs aligned to the
    CARIN Alliance's Common Payer Consumer Data Set — directly useful for a
    payer test environment. **VERIFIED** (Synthea wiki, "CPCDS Export").
    A historical GitHub issue (#963) flagged Coverage sometimes
    missing/mislinked in generated claims — spot-check whichever Synthea
    version you pin rather than assuming full referential completeness.
    **INFERRED caveat**, not a current confirmed bug.
  - MITRE hosts pre-generated dumps at **SyntheticMass**
    (`synthea.mitre.org/downloads`, `synthea.mitre.org/fhir-api`) — 1M+
    Synthea patients, no generation step required. **VERIFIED**. I found no
    evidence of a distinct "Synthea Mass General Brigham" dataset by that
    name — don't cite that; it appears to be a conflation with
    SyntheticMass, which is unrelated to the Mass General Brigham health
    system.
- **SMART on FHIR reference infrastructure** — all real/current:
  `launch.smarthealthit.org` (sandbox), the SMART App Launch spec
  (`hl7.org/fhir/smart-app-launch/`, current 2.2.0), the SMART Backend
  Services profile within it, and the **HL7 Bulk Data Access IG**
  (`hl7.org/fhir/uv/bulkdata/`) defining `$export` kickoff
  (`GET/POST [base]/$export`, `Prefer: respond-async`), status polling via
  the returned `Content-Location`, and a completion manifest listing
  per-resource-type NDJSON file URLs. **VERIFIED**.
- **`smart-on-fhir/bulk-data-client`** (`github.com/smart-on-fhir/bulk-data-client`):
  real, maintained, Apache-2.0 Node.js reference CLI implementing the full
  flow — backend-services JWT auth, kickoff, async status polling, streaming
  NDJSON download with per-file resource-count validation against the
  manifest. Example: `node . -f https://bulk-data.smarthealthit.org/fhir`
  or `node . --global` for a system-level export. **VERIFIED**. This is the
  right tool to sit at the front of the pipeline (EHR → NDJSON on disk/object
  storage) before anything Snowflake-specific happens.
- A companion reference test server, `bulk-data.smarthealthit.org`
  (`github.com/smart-on-fhir/bulk-data-server`), implements `$export`
  server-side over ~100 Synthea patients — useful for pipeline testing
  without any real or vendor-sandbox endpoint. **VERIFIED**.
- **No dominant, widely-adopted "FHIR NDJSON → Snowflake" open-source
  project exists.** This is a genuine gap, not an oversight — treat the
  pipeline in B.2 as build-your-own. What does exist as prior art:
  - Snowflake's own developer-guide quickstart, **"Processing HL7 FHIR
    Messages with Snowflake"**
    (`snowflake.com/en/developers/guides/processing-hl7-fhir-messages-with-snowflake/`)
    — an MVP-level tutorial using plain `FLATTEN` + masking policies over
    Synthea-generated data. **VERIFIED** exists; treat as a tutorial, not a
    packaged product.
  - Commercial/partner connectors: **CData Sync** (FHIR→Snowflake
    connector), **Matillion + Hakkōda "FHIR Data Loader for Snowflake"**,
    **CareEvolution "Orchestrate"** (Snowflake Marketplace-listed,
    converts CDA/HL7v2 into FHIR bundles), and assorted Snowflake
    Marketplace listings (e.g., kipi.ai). **VERIFIED their marketing pages
    exist**; I did not verify production maturity or evaluate them —
    flag as commercial options to evaluate, not endorsed reference
    implementations.
  - **Snowflake OpenFlow** (built on Apache NiFi) is described in a
    Snowflake Medium/Builders blog post as having HL7v2/FHIR R4
    connectors/processors — **UNCERTAIN**, I could not find this documented
    on `docs.snowflake.com` proper, only on Snowflake's own blog and
    third-party write-ups. Don't treat as confirmed first-party product
    documentation.

## B.2 Snowflake architecture for staging FHIR test data

**Pipeline shape**: EHR/vendor sandbox `$export` (or Synthea NDJSON output)
→ object storage (S3/Azure Blob/GCS) → Snowflake external stage → `COPY
INTO` a `VARIANT` landing table (or Snowpipe auto-ingest for continuous
loads) → `FLATTEN`-based views/dbt models per FHIR resource type → marts
joining across resources by parsed reference strings.

1. **External stage + storage integration** (recommended over embedding
   credentials in the stage object): `CREATE STORAGE INTEGRATION ... 
   TYPE = EXTERNAL_STAGE STORAGE_PROVIDER = 'S3' STORAGE_AWS_ROLE_ARN = '...'
   STORAGE_ALLOWED_LOCATIONS = ('s3://bucket/path/')`, then trust the
   Snowflake-generated IAM user/external ID in your bucket's IAM role, then
   `CREATE STAGE ... STORAGE_INTEGRATION = ... URL = 's3://...' FILE_FORMAT =
   ...`. Azure (`STORAGE_PROVIDER = 'AZURE'`) and GCS
   (`STORAGE_PROVIDER = 'GCS'`) work analogously. **VERIFIED**
   (`docs.snowflake.com/en/sql-reference/sql/create-storage-integration`,
   `docs.snowflake.com/en/user-guide/data-load-s3-config-storage-integration`).
2. **`FILE_FORMAT` for NDJSON**: use `TYPE = JSON`. Bulk-export NDJSON is
   already one resource object per line (no enclosing array), so
   `STRIP_OUTER_ARRAY` — which is for a *single JSON array wrapping many
   objects* — is generally **not needed**. **VERIFIED** the option's
   documented purpose (`docs.snowflake.com/en/sql-reference/sql/copy-into-table`);
   the NDJSON-specific implication is a straightforward inference from that
   documented behavior, not a Snowflake FHIR-specific statement.
3. **Landing table**: a table with a single `VARIANT` column, loaded via
   `COPY INTO landing.patient (raw_json) FROM @stage/Patient/ FILE_FORMAT =
   (TYPE = JSON) ON_ERROR = 'CONTINUE'`. `MATCH_BY_COLUMN_NAME` doesn't apply
   here — it's for matching source fields to *multiple* target columns,
   irrelevant when the whole document lands in one VARIANT column.
   **VERIFIED** (`docs.snowflake.com/en/sql-reference/sql/copy-into-table`).
   Since bulk `$export` already organizes NDJSON one file per resource type,
   either **one landing table per resource type** (`landing.patient`,
   `landing.observation`, ...) or **one generic table** plus a
   `resource_type` column (from `raw_json:resourceType::string`) both work —
   this is standard semi-structured-landing practice, not a documented
   FHIR-specific pattern (**inferred generalization**).
4. **Snowpipe (classic, auto-ingest) vs. Snowpipe Streaming**: classic
   Snowpipe is triggered by cloud storage event notifications (S3 via
   SNS/SQS, Azure via Event Grid, GCS via Pub/Sub) — file lands, event
   fires, Snowflake runs the underlying `COPY INTO`. Snowpipe Streaming is a
   newer low-latency **row-based** API (Java/Python/Node SDK) for
   continuously-streaming sources like Kafka/CDC. **Since bulk FHIR exports
   are periodic batch NDJSON dumps, classic auto-ingest Snowpipe is the
   better fit** — Snowpipe Streaming would be a mismatch unless the pipeline
   were re-architected to stream individual resources rather than export
   files. **VERIFIED** mechanics of both
   (`docs.snowflake.com/en/user-guide/data-load-snowpipe-auto-s3`,
   `docs.snowflake.com/en/user-guide/snowpipe-streaming/...`); the "better
   fit" judgment is this document's analysis, not a documented Snowflake
   recommendation specific to FHIR.
5. **Flattening**: `LATERAL FLATTEN(input => col:path)` turns a nested
   array into rows — needed for `Patient.name[]`, `Patient.telecom[]`,
   `Observation.component[]`, `Bundle.entry[]`, and open-ended
   `extension[]` arrays. Field access uses colon/dot notation
   (`col:level1.level2`) or bracket notation, with `::string`/`::number`
   casts. For `extension` arrays specifically: flatten, then filter
   `WHERE value:url::string = '...'` and pick whichever `value[x]` field is
   populated — a general pattern for open/polymorphic JSON, not something
   Snowflake docs describe as FHIR-specific. **VERIFIED** the FLATTEN/casting
   mechanics themselves
   (`docs.snowflake.com/en/sql-reference/functions/flatten`,
   `docs.snowflake.com/en/user-guide/querying-semistructured`); the FHIR
   application is **inferred**.
6. **Cross-resource references**: `Observation.subject.reference` is a
   plain string like `"Patient/123"` — there's no FHIR-reference-aware join
   primitive in Snowflake, so parse it with `SPLIT_PART(obs:subject.reference::string,
   '/', 2) = patient.id` or `REGEXP_SUBSTR`. **Inferred/standard SQL string
   handling**, not a documented FHIR feature.
7. **dbt (`dbt-snowflake` adapter)**: real, actively maintained
   (`pip install dbt-snowflake`; adapter now lives under
   `dbt-labs/dbt-adapters`). **VERIFIED**
   (`docs.getdbt.com/docs/local/connect-data-platform/snowflake-setup`).
   Typical pattern (well-known dbt convention, not Snowflake- or
   FHIR-specific documentation): one staging model per resource type doing
   the FLATTEN + cast work (`stg_fhir__patient.sql`,
   `stg_fhir__observation.sql`, ...), then mart models joining across
   staging models via the parsed-reference technique above.
8. **Querying from Python and PySpark**:
   - Python: **Snowflake Connector for Python**
     (`snowflake-connector-python`, DB API 2.0) for direct SQL, or
     **Snowpark for Python** for a DataFrame API (including
     `snowflake.snowpark.functions.flatten`). **VERIFIED**
     (`docs.snowflake.com/en/developer-guide/python-connector/python-connector`,
     Snowpark API reference).
   - PySpark: the **Snowflake Connector for Spark**
     (`spark-snowflake`, Maven-distributed) reads/writes Snowflake tables as
     Spark DataFrames, with predicate/query pushdown. **VERIFIED**
     (`docs.snowflake.com/en/user-guide/spark-connector-overview`,
     `.../spark-connector-use`, `.../spark-connector-install`).
   - SQL: once the FLATTEN-based views/dbt models exist, this is ordinary
     Snowflake SQL — no FHIR-specific query layer needed at that point.

**No FHIR-specific native Snowflake connector exists as core, first-party,
documented product** (checked `docs.snowflake.com` directly) — only generic
"Healthcare & Life Sciences" marketing pages, the tutorial in item B.1, and
third-party/partner products. Don't assume a packaged connector will do this
for you; plan for the build-your-own pipeline above.

## B.3 Tooling recap / confidence flags

| Tool | Status |
|---|---|
| Synthea | **VERIFIED** real, maintained, generates FHIR + CPCDS claims-shaped output |
| SyntheticMass (MITRE) | **VERIFIED** real, pre-generated Synthea dumps |
| SMART Health IT sandbox / bulk-data-server | **VERIFIED** real, maintained |
| `smart-on-fhir/bulk-data-client` | **VERIFIED** real, maintained reference CLI for `$export` |
| CMS Blue Button 2.0 / BCDA / DPC sandboxes | **VERIFIED** real; DPC's current operational status is **UNCERTAIN** |
| Google Cloud Healthcare API → BigQuery streaming/batch export | **VERIFIED** real, current, GCP-native — cited only as a **conceptual analog** (per-resource-type tables, managed FHIR→columnar sync); **not portable to Snowflake**, don't imply otherwise |
| Snowflake external stage / storage integration / COPY INTO / Snowpipe / FLATTEN | **VERIFIED** against `docs.snowflake.com` |
| `dbt-snowflake` | **VERIFIED** real, current adapter |
| Snowflake Connector for Python / Snowpark / Spark Connector | **VERIFIED** against `docs.snowflake.com` |
| A dedicated "FHIR NDJSON → Snowflake" OSS project | **Not found** — treat as a genuine gap, build your own per B.2 |
| CData Sync / Matillion+Hakkōda / CareEvolution Orchestrate FHIR connectors | **VERIFIED marketing pages exist**; production maturity **not evaluated** here |
| Snowflake OpenFlow FHIR/HL7v2 support | **UNCERTAIN** — blog-sourced, not found on `docs.snowflake.com` |
