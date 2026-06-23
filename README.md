# Player Selection Data Product — Technical Documentation

| Field | Value |
|-------|-------|
| **Project** | `hellosource_dbt` |
| **Target Database** | `HELLOSOURCE_DB` |
| **Target Schema** | `DATA_PRODUCT_2` |
| **Role** | `HELLOSOURCE_GROUP` |
| **Warehouse** | `HELLOSOURCE_GROUP_XS_WH` |
| **Document Version** | 1.0 |
| **Last Updated** | June 2026 |

---

## Table of Contents

1. [Executive Summary](#1-executive-summary)
2. [Dataset Overview](#2-dataset-overview)
3. [Architecture & Design Principles](#3-architecture--design-principles)
4. [Staging Layer](#4-staging-layer)
5. [Intermediate Layer](#5-intermediate-layer)
6. [Marts Layer](#6-marts-layer)
7. [Complete File Inventory](#7-complete-file-inventory)
8. [End-to-End Data Flow](#8-end-to-end-data-flow)
9. [Model Dependency Order](#9-model-dependency-order)
10. [How to Run](#10-how-to-run)
11. [Snowflake Output](#11-snowflake-output)
12. [Key Design Decisions (Q&A)](#12-key-design-decisions-qa)
13. [Comparison with Reference Data Product](#13-comparison-with-reference-data-product)
14. [Future Extensions](#14-future-extensions)

---

## 1. Executive Summary

This dbt project transforms raw Google Sheets data (synced via Fivetran) into client-ready analytics tables for **player selection decisions**. The pipeline follows a standard 3-layer architecture used across HelloSource data products.

### Layer Summary

| Layer | # Models | Materialization | Purpose |
|-------|----------|-----------------|---------|
| **Staging** | 3 | Views | Clean, flag, dedupe — **no data loss** |
| **Intermediate** | 4 | Views | Join and enrich — **preserve all columns** |
| **Marts** | 3 | Tables | Business logic and reporting for client |

### Core Design Principle

> **Data is never silently deleted.** Bad or incomplete rows are **flagged** in staging, **kept** in intermediate, and **filtered** only in marts when the client needs clean reporting.

This ensures:
- Full audit trail at all times
- No rework if client needs excluded data later
- Business rules can change in marts without rebuilding upstream layers

---

## 2. Dataset Overview

### 2.1 Data Source

Data originates from **3 Google Sheets** synced by Fivetran:

| Setting | Value |
|---------|-------|
| Fivetran Database | `FIVETRAN_DB` |
| Fivetran Schema | `HELLO_DATAVERSE_GSHEETS` |
| Sync Method | Fivetran Google Sheets connector |

### 2.2 Source Tables

| Fivetran Table | Business Meaning | Primary Key | Join Keys |
|----------------|------------------|-------------|-----------|
| `LIKJ_2` | Player assessments — how each player scored on each criteria | `assessment_id` | `player_id`, `criteria_id`, `selection_cycle` |
| `LIKJ` | Selection decisions — committee outcome per player per cycle | `decision_id` | `player_id`, `selection_cycle` |
| `PHOTKAR` | Selection criteria — rules, weights, min/max scores | `criteria_id` | Joined via `criteria_id` on assessments |

### 2.3 Entity Relationship

```
┌─────────────────────┐         ┌─────────────────────┐
│  PLAYER ASSESSMENT  │         │  SELECTION CRITERIA │
│  (LIKJ_2)           │────────▶│  (PHOTKAR)          │
│                     │criteria │                     │
│  assessment_id (PK) │   _id   │  criteria_id (PK)   │
│  player_id          │         │  minimum_score      │
│  criteria_id        │         │  maximum_score      │
│  selection_cycle    │         │  mandatory_flag     │
│  score              │         │  weight_percentage  │
└─────────┬───────────┘         └─────────────────────┘
          │
          │ player_id + selection_cycle
          ▼
┌─────────────────────┐
│  SELECTION DECISION │
│  (LIKJ)             │
│                     │
│  decision_id (PK)   │
│  player_id          │
│  selection_cycle    │
│  selection_outcome  │
│  selected_position  │
└─────────────────────┘
```

### 2.4 Source Column Reference

#### LIKJ_2 — Player Assessments (21 columns)

| Column | Description | Example |
|--------|-------------|---------|
| `assessment_id` | Unique assessment ID | `ASS005799` |
| `player_id` | Player being assessed | `P0117` |
| `criteria_id` | Criteria evaluated | `CRT002` |
| `evaluator_id` | Evaluator ID | `E001` |
| `evaluator_name` | Evaluator name | `James Harrison` |
| `assessment_date` | Date of assessment | `2023-12-03` |
| `assessment_round` | Round of assessment | `R1` |
| `score` | Raw score | `39.5` |
| `remarks` | Evaluator notes | `Assessed during final selection round` |
| `recommendation` | Evaluator recommendation | `Reject` |
| `assessment_location` | Where assessed | `Home Ground` |
| `assessment_period` | Period name | `Final Selection` |
| `review_required_flag` | Needs review? | `FALSE` |
| `evaluator_role` | Role of evaluator | `Scout` |
| `assessment_status` | Status | `Submitted`, `Cancelled` |
| `submission_date` | When submitted | `2023-12-06` |
| `selection_cycle` | Selection cycle code | `SC_2024_JAN` |
| `weighted_score` | Score × weight | `3.555` |
| `assessment_age_days` | Days since assessment | `43` |
| `assessment_completion_status` | Complete? | `INCOMPLETE` |
| `review_status` | Review state | `REVIEWED` |

#### LIKJ — Selection Decisions (16 columns)

| Column | Description | Example |
|--------|-------------|---------|
| `decision_id` | Unique decision ID | `DEC00001` |
| `player_id` | Player | `P0001` |
| `selection_cycle` | Cycle code | `SC_2022_JUL` |
| `selection_cycle_date` | Cycle start date | `2022-07-01` |
| `committee_name` | Committee name | `Regional Scouting Board` |
| `decision_date` | Date of decision | `2022-07-01` |
| `final_recommendation` | Recommendation | `Selected` |
| `decision_reason` | Reason text | `Met all key selection criteria` |
| `ranking_within_position` | Rank in position | `15` |
| `captain_consideration_flag` | Captain candidate? | `TRUE` |
| `selected_position` | Position assigned | `DEFENDER` |
| `committee_comments` | Committee notes | `Review completed for SC_2022_JUL` |
| `selection_score` | Overall selection score | `100` |
| `selection_outcome` | Final outcome | `IN_SQUAD`, `STANDBY`, `NOT_SELECTED` |
| `selection_percentage` | Selection % | `100` |
| `position_rank_category` | Rank category | `LOWER_RANKED` |

#### PHOTKAR — Selection Criteria (18 columns)

| Column | Description | Example |
|--------|-------------|---------|
| `CRITERIA_ID` | Unique criteria ID | `CRT002` |
| `CRITERIA_NAME` | Criteria name | `Passing Accuracy` |
| `CRITERIA_CATEGORY` | Category | `Technical`, `Physical` |
| `DESCRIPTION` | Description text | — |
| `WEIGHT_PERCENTAGE` | Weight in total score | `15` |
| `MINIMUM_SCORE` | Minimum passing score | `40` |
| `MAXIMUM_SCORE` | Maximum score | `80` |
| `APPLICABLE_POSITION` | Which positions | `ALL` |
| `MANDATORY_FLAG` | Is mandatory? | `TRUE` |
| `EVALUATION_FREQUENCY` | How often evaluated | `Per Cycle` |
| `SCORING_METHOD` | Scoring method | `Numeric` |
| `OWNER_TEAM` | Owning team | `Technical Staff` |
| `EFFECTIVE_START_DATE` | Valid from | `2022-01-01` |
| `EFFECTIVE_END_DATE` | Valid until | `2025-12-31` |
| `ACTIVE_FLAG` | Is active? | `TRUE` |
| `CRITERIA_STATUS` | Status | `ACTIVE` |
| `WEIGHT_BAND` | Weight band | `HIGH` |
| `CRITERIA_PRIORITY` | Priority level | `1` |

### 2.5 Key Business Values

| Field | Values | Meaning |
|-------|--------|---------|
| `selection_cycle` | `SC_2022_JUL`, `SC_2023_JAN`, `SC_2024_JAN` | A selection window linking assessments to decisions |
| `selection_outcome` | `IN_SQUAD` | Player selected for squad |
| | `STANDBY` | Player on standby/reserve |
| | `NOT_SELECTED` | Player not selected |
| `assessment_completion_status` | `INCOMPLETE` | Assessment not finished — flagged, not deleted |
| `assessment_status` | `Cancelled`, `Submitted` | Row lifecycle status |
| `score_performance_level` | `Exceeds`, `Meets`, `Below` | Derived: score vs criteria min/max |
| `mandatory_status` | `CRITICAL`, `MANDATORY_MET`, `OPTIONAL` | Derived: mandatory criteria check |

### 2.6 Example: One Player Through the Pipeline

| Step | Data | Layer |
|------|------|-------|
| 1. Player assessed | `P0001` scores `65` on `CRT002` in `SC_2024_JAN` | Raw → Staging |
| 2. Criteria applied | `CRT002` min=`40`, max=`80` → score `65` = **Meets** | Intermediate |
| 3. Committee decides | `P0001` → `IN_SQUAD`, position `DEFENDER` | Intermediate (joined) |
| 4. Mart output | One summary row: avg scores + `IN_SQUAD` + `DEFENDER` | Mart |

---

## 3. Architecture & Design Principles

### 3.1 Three-Layer Architecture

```
┌──────────────────────────────────────────────────────────────────┐
│  RAW DATA (Fivetran Google Sheets)                               │
│  FIVETRAN_DB.HELLO_DATAVERSE_GSHEETS                           │
│  Tables: LIKJ_2, LIKJ, PHOTKAR                                  │
└────────────────────────────┬─────────────────────────────────────┘
                             │
                             ▼
┌──────────────────────────────────────────────────────────────────┐
│  STAGING LAYER (Views)                                           │
│  "What came in, cleaned and flagged"                             │
│                                                                  │
│  ✓ Trim ID fields                                                │
│  ✓ Add data quality flags                                        │
│  ✓ Mark duplicates (keep ALL rows)                               │
│  ✓ Only drop rows with NULL primary key                          │
│  ✗ NO business filters                                           │
│  ✗ NO column removal                                             │
└────────────────────────────┬─────────────────────────────────────┘
                             │
                             ▼
┌──────────────────────────────────────────────────────────────────┐
│  INTERMEDIATE LAYER (Views)                                      │
│  "Joined and enriched, nothing hidden"                           │
│                                                                  │
│  ✓ LEFT JOINs only (no silent row loss)                         │
│  ✓ All source columns preserved (with prefixes where needed)     │
│  ✓ Simple technical derivations (score labels)                   │
│  ✓ Join mismatch flags                                           │
│  ✗ NO client business filters                                    │
│  ✗ NO reporting WHERE clauses                                    │
└────────────────────────────┬─────────────────────────────────────┘
                             │
                             ▼
┌──────────────────────────────────────────────────────────────────┐
│  MARTS LAYER (Tables)                                            │
│  "What the client sees"                                          │
│                                                                  │
│  ✓ Filter valid rows (is_valid_for_reporting)                    │
│  ✓ Business flags (selected, standby, rejected)                  │
│  ✓ Aggregations for dashboards                                   │
│  ✓ Data quality alerts                                           │
│  ✓ Client-facing column names                                    │
└──────────────────────────────────────────────────────────────────┘
```

### 3.2 Design Principles

| Principle | Implementation | Benefit |
|-----------|----------------|---------|
| **No silent data loss** | Flag bad rows; filter only in marts | Audit trail; client can request excluded data later |
| **LEFT JOIN everywhere** | Intermediate never uses INNER JOIN | Assessments without criteria/decisions are kept |
| **Column preservation** | All source columns kept with prefixes (`cr_`, `dec_`) | Nothing lost if client needs a field later |
| **Separation of concerns** | Staging=clean, Intermediate=join, Marts=business | Business rule changes only touch marts |
| **Duplicate handling** | All duplicates kept; `is_latest` marks canonical row | No accidental deletion of valid history |
| **Documentation** | Every model has matching `.yml` file | Team understands what each model does |

### 3.3 Materialization Strategy

| Layer | Materialization | Reason |
|-------|-----------------|--------|
| Staging | **View** | Always reflects latest raw data from Fivetran |
| Intermediate | **View** | Lightweight joins; no duplicate storage cost |
| Marts | **Table** | Fast queries for dashboards and client BI tools |

---

## 4. Staging Layer

**Location:** `models/staging/`  
**Reads from:** Fivetran sources (`_sources.yml`)  
**Output:** Views in `HELLOSOURCE_DB.DATA_PRODUCT_2`  
**Files:** 3 SQL models + 1 sources YAML

---

### 4.1 `stg_player_assessment.sql`

| Attribute | Value |
|-----------|-------|
| **Source table** | `LIKJ_2` |
| **Grain** | One row per `assessment_id` |
| **Primary key** | `assessment_id` |
| **Materialization** | View (default from `dbt_project.yml`) |

#### What It Does (Step by Step)

1. **Read** all rows from Fivetran source `LIKJ_2`
2. **Trim** whitespace from `player_id`, `criteria_id`, `selection_cycle`
3. **Drop** only rows where `assessment_id` IS NULL (unidentifiable rows)
4. **Flag** data quality issues (row is kept, flag is added)
5. **Deduplicate** using `ROW_NUMBER()` partitioned by `assessment_id`, ordered by `submission_date DESC`, `assessment_date DESC`
6. **Mark** `is_latest = true` for rank 1, `is_duplicate = true` for rank > 1
7. **Compute** `is_valid_for_reporting` — composite flag for mart filtering

#### Source Columns Preserved (21)

```
assessment_id, player_id, criteria_id, evaluator_id, evaluator_name,
assessment_date, assessment_round, score, remarks, recommendation,
assessment_location, assessment_period, review_required_flag, evaluator_role,
assessment_status, submission_date, selection_cycle, weighted_score,
assessment_age_days, assessment_completion_status, review_status
```

#### Flags Added (10)

| Flag | Type | Condition (TRUE when…) |
|------|------|------------------------|
| `is_missing_player_id` | boolean | `player_id` IS NULL or blank |
| `is_missing_criteria_id` | boolean | `criteria_id` IS NULL or blank |
| `is_missing_selection_cycle` | boolean | `selection_cycle` IS NULL or blank |
| `is_cancelled` | boolean | `assessment_status = 'Cancelled'` |
| `is_missing_score` | boolean | `score` IS NULL |
| `is_incomplete` | boolean | `assessment_completion_status = 'INCOMPLETE'` |
| `is_not_reviewed` | boolean | `review_status` IS NOT NULL AND `review_status != 'REVIEWED'` |
| `is_latest` | boolean | `duplicate_rank = 1` |
| `is_duplicate` | boolean | `duplicate_rank > 1` |
| `is_valid_for_reporting` | boolean | NOT (any of the exclusion flags above) |

#### `is_valid_for_reporting` Logic

A row is valid for reporting when ALL of the following are false:
- `is_missing_player_id`
- `is_missing_criteria_id`
- `is_missing_selection_cycle`
- `is_cancelled`
- `is_missing_score`
- `is_incomplete`
- `is_duplicate`

#### Why This Design

- Assessments are the **core fact table** of the project
- Real data contains `INCOMPLETE` and `Cancelled` rows — these must be kept for audit
- Excluding them from marts is done via `is_valid_for_reporting`, not hard deletion
- Duplicate `assessment_id` values can occur in Google Sheets — all are kept, latest is marked

---

### 4.2 `stg_selection_decision.sql`

| Attribute | Value |
|-----------|-------|
| **Source table** | `LIKJ` |
| **Grain** | One row per `decision_id` |
| **Primary key** | `decision_id` |
| **Materialization** | View |

#### What It Does (Step by Step)

1. **Read** all rows from Fivetran source `LIKJ`
2. **Trim** `player_id`, `selection_cycle`, `selected_position`
3. **Drop** only rows where `decision_id` IS NULL
4. **Flag** data quality issues
5. **Deduplicate** by `decision_id`, ordered by `decision_date DESC`, `selection_cycle_date DESC`
6. **Compute** `is_valid_for_reporting`

#### Source Columns Preserved (16)

```
decision_id, player_id, selection_cycle, selection_cycle_date, committee_name,
decision_date, final_recommendation, decision_reason, ranking_within_position,
captain_consideration_flag, selected_position, committee_comments, selection_score,
selection_outcome, selection_percentage, position_rank_category
```

#### Flags Added (7)

| Flag | Type | Condition (TRUE when…) |
|------|------|------------------------|
| `is_missing_player_id` | boolean | `player_id` IS NULL or blank |
| `is_missing_selection_cycle` | boolean | `selection_cycle` IS NULL or blank |
| `is_missing_position` | boolean | `selected_position` IS NULL or blank |
| `is_missing_outcome` | boolean | `selection_outcome` IS NULL |
| `is_latest` | boolean | `duplicate_rank = 1` |
| `is_duplicate` | boolean | `duplicate_rank > 1` |
| `is_valid_for_reporting` | boolean | NOT (`is_missing_player_id` OR `is_missing_selection_cycle` OR `is_duplicate`) |

#### Why This Design

- Decisions link to assessments via `player_id + selection_cycle`
- Missing position is **flagged but does not block reporting** — outcome may still be valid
- `selection_outcome` values (`IN_SQUAD`, `STANDBY`, `NOT_SELECTED`) drive all mart business logic

---

### 4.3 `stg_selection_criteria.sql`

| Attribute | Value |
|-----------|-------|
| **Source table** | `PHOTKAR` |
| **Grain** | One row per `criteria_id` (versions flagged) |
| **Primary key** | `criteria_id` |
| **Materialization** | View |

#### What It Does (Step by Step)

1. **Read** from `PHOTKAR` (columns are UPPERCASE in Fivetran)
2. **Rename** all columns to lowercase (e.g. `CRITERIA_ID` → `criteria_id`)
3. **Trim** `criteria_id`
4. **Drop** only rows where `CRITERIA_ID` IS NULL
5. **Deduplicate** by `CRITERIA_ID`, ordered by `EFFECTIVE_START_DATE DESC` (latest version = `is_latest`)
6. **Flag** inactive criteria and missing status

#### Source Columns Preserved (18)

```
criteria_id, criteria_name, criteria_category, description, weight_percentage,
minimum_score, maximum_score, applicable_position, mandatory_flag,
evaluation_frequency, scoring_method, owner_team, effective_start_date,
effective_end_date, active_flag, criteria_status, weight_band, criteria_priority
```

#### Flags Added (5)

| Flag | Type | Condition (TRUE when…) |
|------|------|------------------------|
| `is_inactive` | boolean | `active_flag = false` (or NULL) |
| `is_missing_status` | boolean | `criteria_status` IS NULL |
| `is_latest` | boolean | `duplicate_rank = 1` |
| `is_duplicate` | boolean | `duplicate_rank > 1` |
| `is_valid_for_reporting` | boolean | NOT `is_duplicate` |

#### Why This Design

- Criteria define how scores are interpreted (min/max thresholds, mandatory rules)
- Inactive criteria are **flagged but kept** — historical assessments referencing them remain explainable
- Version control via `effective_start_date` handles criteria changes over time

---

### 4.4 `_sources.yml`

Defines the 3 Fivetran source tables for dbt `source()` function:

```yaml
sources:
  - name: fivetran_google_sheets
    database: FIVETRAN_DB
    schema: HELLO_DATAVERSE_GSHEETS
    tables:
      - name: PHOTKAR      # Selection criteria
      - name: LIKJ         # Selection decisions
      - name: LIKJ_2       # Player assessments
```

---

## 5. Intermediate Layer

**Location:** `models/intermediate/`  
**Reads from:** Staging models (+ other intermediate models)  
**Output:** Views in `HELLOSOURCE_DB.DATA_PRODUCT_2`  
**Files:** 4 SQL models + 4 YAML documentation files

**Rule for all intermediate models:**
- LEFT JOINs only
- All columns preserved
- No `WHERE is_valid_for_reporting` filters
- No client business logic

---

### 5.1 `int_assessments_enriched.sql`

| Attribute | Value |
|-----------|-------|
| **Reads from** | `stg_player_assessment`, `stg_selection_criteria` |
| **Grain** | One row per `assessment_id` |
| **Join** | LEFT JOIN on `criteria_id` (criteria filtered to `is_latest = true`) |
| **Materialization** | View |

#### What It Does (Step by Step)

1. Read **all** assessment rows from staging (including duplicates, incomplete, cancelled)
2. LEFT JOIN criteria where `is_latest = true`
3. Keep every assessment column unchanged
4. Add every criteria column with `cr_` prefix (prevents name collisions)
5. Flag `is_missing_criteria_match` when no criteria found
6. Derive `score_performance_level` and `mandatory_status`

#### Columns Added

| Column | Logic |
|--------|-------|
| `cr_*` (22 columns) | All criteria fields prefixed with `cr_` |
| `is_missing_criteria_match` | `cr_criteria_id IS NULL` |
| `score_performance_level` | `Exceeds` if score ≥ max; `Meets` if score ≥ min; `Below` otherwise |
| `mandatory_status` | `CRITICAL` if mandatory AND below min; `MANDATORY_MET` if mandatory AND met; `OPTIONAL` otherwise |
| `_dbt_loaded_at` | Timestamp of dbt run |

#### Score Performance Level Logic

```
IF score >= maximum_score  → 'Exceeds'
IF score >= minimum_score  → 'Meets'
IF score IS NOT NULL       → 'Below'
ELSE                       → NULL
```

#### Mandatory Status Logic

```
IF mandatory_flag = TRUE AND score < minimum_score → 'CRITICAL'
IF mandatory_flag = TRUE                           → 'MANDATORY_MET'
ELSE                                               → 'OPTIONAL'
```

#### Why This Design

- First enrichment step in the pipeline
- Assessments without matching criteria are **kept** (not dropped via INNER JOIN)
- `is_missing_criteria_match = true` surfaces data issues for investigation

---

### 5.2 `int_selection_decisions_enriched.sql`

| Attribute | Value |
|-----------|-------|
| **Reads from** | `stg_selection_decision`, `int_assessments_enriched` |
| **Grain** | One row per `decision_id` |
| **Join** | LEFT JOIN assessment coverage on `player_id + selection_cycle` |
| **Materialization** | View |

#### What It Does (Step by Step)

1. Read **all** decision rows from staging
2. Aggregate assessment metrics per `player_id + selection_cycle` from `int_assessments_enriched`
3. LEFT JOIN coverage metrics to decisions
4. Keep every decision column unchanged
5. Add assessment coverage counts and averages
6. Flag `is_missing_assessment_match` when no assessments exist for that player+cycle

#### Enrichment Columns Added

| Column | Description |
|--------|-------------|
| `linked_assessment_count` | Number of assessments for this player+cycle |
| `linked_criteria_count` | Distinct criteria assessed |
| `incomplete_assessment_count` | Assessments with `is_incomplete = true` |
| `cancelled_assessment_count` | Assessments with `is_cancelled = true` |
| `valid_assessment_count` | Assessments passing quality checks |
| `avg_assessment_score` | Average raw score |
| `avg_weighted_score` | Average weighted score |
| `is_missing_assessment_match` | No assessments found for this player+cycle |

#### Why This Design

- Decision-focused view: "Does this decision have supporting assessments?"
- A decision with zero linked assessments is a **data quality signal**, not a reason to drop the row
- Useful for committee review: "Was this player actually assessed before being selected?"

---

### 5.3 `int_player_selection_joined.sql` ⭐ Master Fact Table

| Attribute | Value |
|-----------|-------|
| **Reads from** | `int_assessments_enriched`, `stg_selection_decision` |
| **Grain** | One row per `assessment_id` |
| **Join** | LEFT JOIN decisions on `player_id + selection_cycle` (`is_latest = true`) |
| **Materialization** | View |

#### What It Does (Step by Step)

1. Start from `int_assessments_enriched` (assessment + criteria already joined)
2. LEFT JOIN latest decision per `player_id + selection_cycle`
3. Keep **all** assessment/criteria columns (no prefix)
4. Add **all** decision columns with `dec_` prefix
5. Flag `is_missing_decision_match` when no decision found

#### Column Naming Convention

| Prefix | Source | Example |
|--------|--------|---------|
| (no prefix) | Assessment fields | `player_id`, `score`, `assessment_status` |
| `cr_` | Criteria fields | `cr_criteria_name`, `cr_minimum_score` |
| `dec_` | Decision fields | `dec_selection_outcome`, `dec_selected_position` |

#### Why This Design

- **Central wide table** — all marts read from this model
- One row per assessment with full context (criteria thresholds + committee decision)
- LEFT JOIN ensures assessments without decisions are kept (player assessed but not yet decided)
- Business logic is intentionally **not** applied here — that belongs in marts

---

### 5.4 `int_player_cycle_metrics.sql`

| Attribute | Value |
|-----------|-------|
| **Reads from** | `int_assessments_enriched` |
| **Grain** | One row per `player_id + selection_cycle` |
| **Materialization** | View |

#### What It Does (Step by Step)

1. Aggregate all assessments per player per selection cycle
2. Count assessments by status (total, valid, incomplete, cancelled, duplicate)
3. Compute score statistics (avg, min, max, weighted avg)
4. Count performance levels (exceeds, meets, below) and mandatory failures
5. Record assessment date range (first and last)

#### Metrics Produced

| Metric | Description |
|--------|-------------|
| `total_assessments` | All assessment rows (any status) |
| `criteria_assessed_count` | Distinct criteria evaluated |
| `evaluators_count` | Distinct evaluators |
| `valid_assessment_count` | Assessments passing quality checks |
| `incomplete_assessment_count` | Incomplete assessments |
| `cancelled_assessment_count` | Cancelled assessments |
| `duplicate_assessment_count` | Duplicate assessment rows |
| `avg_score` / `avg_weighted_score` | Score averages |
| `min_score` / `max_score` | Score range |
| `exceeds_count` / `meets_count` / `below_count` | Performance distribution |
| `mandatory_failure_count` | Failed mandatory criteria |
| `first_assessment_date` / `last_assessment_date` | Assessment timeline |

#### Why This Design

- Player-level summary at a **different grain** without losing detail in `int_player_selection_joined`
- Includes ALL assessment statuses in counts — marts filter later
- Available for future marts or ad-hoc analysis

---

### 5.5 Intermediate YAML Documentation

Each intermediate model has a matching `.yml` file documenting the model and key columns:

| SQL File | YAML File |
|----------|-----------|
| `int_assessments_enriched.sql` | `int_assessments_enriched.yml` |
| `int_selection_decisions_enriched.sql` | `int_selection_decisions_enriched.yml` |
| `int_player_selection_joined.sql` | `int_player_selection_joined.yml` |
| `int_player_cycle_metrics.sql` | `int_player_cycle_metrics.yml` |

---

## 6. Marts Layer

**Location:** `models/marts/`  
**Reads from:** `int_player_selection_joined` (primary)  
**Output:** Tables in `HELLOSOURCE_DB.DATA_PRODUCT_2`  
**Files:** 3 SQL models + 3 YAML documentation files

**Rule for all mart models:**
- Apply `is_valid_for_reporting` filters
- Add business flags and labels
- Aggregate to client-facing grain
- Materialize as **tables** for fast querying

### Shared Mart Filter (Applied in All 3 Marts)

```sql
WHERE is_assessment_valid_for_reporting = true   -- valid assessment
  AND is_latest = true                            -- not a duplicate row
  AND COALESCE(dec_is_valid_for_reporting, true)  -- valid decision (if exists)
```

---

### 6.1 `mart_player_selection_summary.sql`

| Attribute | Value |
|-----------|-------|
| **Purpose** | Main player dashboard — one row per player per cycle |
| **Grain** | `player_id`, `selection_cycle` |
| **Reads from** | `int_player_selection_joined` |
| **Materialization** | **Table** |
| **Reference equivalent** | `MART_PLAYER_SUMMARY` |

#### What It Does (Step by Step)

1. Read from `int_player_selection_joined` with validity filters
2. Add business flags: `is_selected_flag`, `is_standby_flag`, `is_rejected_flag`
3. Add `data_quality_flag` — alert if selected despite mandatory criteria failure
4. Group by `player_id`, `selection_cycle`
5. Aggregate decision fields (MAX), scores (AVG, SUM, COUNT)

#### Business Logic Applied

| Rule | SQL Logic | Output Column |
|------|-----------|---------------|
| Player selected | `dec_selection_outcome = 'IN_SQUAD'` | `is_selected_flag = 1` |
| Player on standby | `dec_selection_outcome = 'STANDBY'` | `is_standby_flag = 1` |
| Player rejected | `dec_selection_outcome = 'NOT_SELECTED'` | `is_rejected_flag = 1` |
| Quality alert | Selected AND mandatory failed | `data_quality_alert` message |

#### Output Columns

| Column | Description |
|--------|-------------|
| `player_id` | Player identifier |
| `selection_cycle` | Selection cycle |
| `decision_id` | Committee decision ID |
| `selected_position` | Position assigned (e.g. DEFENDER) |
| `final_recommendation` | Committee recommendation |
| `selection_outcome` | IN_SQUAD / STANDBY / NOT_SELECTED |
| `selection_percentage` | Selection percentage score |
| `ranking_within_position` | Rank within position |
| `position_rank_category` | Rank category |
| `committee_name` | Committee that made the decision |
| `decision_date` | Date of decision |
| `captain_consideration_flag` | Captain candidate flag |
| `total_criteria_assessed` | Count of distinct criteria assessed |
| `avg_assessment_score` | Average raw assessment score |
| `total_weighted_score` | Sum of weighted scores |
| `criteria_exceeded_count` | Criteria where player exceeded max |
| `criteria_met_count` | Criteria where player met minimum |
| `criteria_below_count` | Criteria where player scored below minimum |
| `mandatory_failures_count` | Mandatory criteria failures |
| `is_selected_flag` | 1 if IN_SQUAD |
| `is_standby_flag` | 1 if STANDBY |
| `is_rejected_flag` | 1 if NOT_SELECTED |
| `data_quality_alert` | Alert message if anomaly detected |

---

### 6.2 `mart_player_criteria_breakdown.sql`

| Attribute | Value |
|-----------|-------|
| **Purpose** | How a player performed in each criteria category |
| **Grain** | `player_id`, `selection_cycle`, `criteria_category` |
| **Reads from** | `int_player_selection_joined` |
| **Materialization** | **Table** |
| **Reference equivalent** | `MART_PLAYER_CHARACTERISTICS` |

#### What It Does (Step by Step)

1. Read from `int_player_selection_joined` with validity filters
2. Group by `player_id`, `selection_cycle`, `cr_criteria_category`, position, outcome
3. Count criteria and aggregate scores per category

#### Output Columns

| Column | Description |
|--------|-------------|
| `player_id` | Player identifier |
| `selection_cycle` | Selection cycle |
| `criteria_category` | Category name (e.g. Technical, Physical) |
| `selected_position` | Position from decision |
| `selection_outcome` | Outcome from decision |
| `criteria_count` | Number of criteria in this category |
| `avg_score_in_category` | Average score within category |
| `total_weighted_score_in_category` | Sum of weighted scores in category |
| `exceeded_count` | Criteria exceeded in category |
| `met_count` | Criteria met in category |
| `below_count` | Criteria below minimum in category |
| `mandatory_failures` | Mandatory failures in category |

---

### 6.3 `mart_selection_by_position.sql`

| Attribute | Value |
|-----------|-------|
| **Purpose** | Selection committee view — rates and scores by position |
| **Grain** | `selected_position`, `selection_cycle` |
| **Reads from** | `int_player_selection_joined` |
| **Materialization** | **Table** |
| **Reference equivalent** | `MART_SELECTION_DECISION` |

#### What It Does (Step by Step)

1. Read from `int_player_selection_joined` with validity filters
2. Add selection flags (`is_selected_flag`, `is_standby_flag`, `is_rejected_flag`)
3. Dedupe to player level (one row per `player_id + selection_cycle`)
4. Group by `selected_position`, `selection_cycle`
5. Calculate selection rates and average scores by outcome

#### Output Columns

| Column | Description |
|--------|-------------|
| `selected_position` | Position (e.g. DEFENDER, MIDFIELDER) |
| `selection_cycle` | Selection cycle |
| `total_players` | Total players in this position for cycle |
| `selected_count` | Players with IN_SQUAD |
| `standby_count` | Players with STANDBY |
| `rejected_count` | Players with NOT_SELECTED |
| `selection_rate_pct` | % of players selected (IN_SQUAD) |
| `avg_score_selected` | Average assessment score of selected players |
| `avg_score_rejected` | Average assessment score of rejected players |

---

### 6.4 Marts YAML Documentation

| SQL File | YAML File |
|----------|-----------|
| `mart_player_selection_summary.sql` | `mart_player_selection_summary.yml` |
| `mart_player_criteria_breakdown.sql` | `mart_player_criteria_breakdown.yml` |
| `mart_selection_by_position.sql` | `mart_selection_by_position.yml` |

---

## 7. Complete File Inventory

```
dataproductnew/
├── dbt_project.yml
├── profiles.yml
├── docs/
│   └── PLAYER_SELECTION_DATA_PRODUCT_DOCUMENTATION.md   ← this file
│
└── models/
    ├── staging/
    │   ├── _sources.yml                          # Fivetran source definitions
    │   ├── stg_player_assessment.sql             # LIKJ_2 → assessments
    │   ├── stg_selection_decision.sql            # LIKJ → decisions
    │   └── stg_selection_criteria.sql            # PHOTKAR → criteria
    │
    ├── intermediate/
    │   ├── int_assessments_enriched.sql          # Assessment + criteria join
    │   ├── int_assessments_enriched.yml
    │   ├── int_selection_decisions_enriched.sql # Decision + assessment coverage
    │   ├── int_selection_decisions_enriched.yml
    │   ├── int_player_selection_joined.sql       # Master joined fact table
    │   ├── int_player_selection_joined.yml
    │   ├── int_player_cycle_metrics.sql          # Player+cycle aggregates
    │   └── int_player_cycle_metrics.yml
    │
    └── marts/
        ├── mart_player_selection_summary.sql     # Player dashboard
        ├── mart_player_selection_summary.yml
        ├── mart_player_criteria_breakdown.sql    # Category breakdown
        ├── mart_player_criteria_breakdown.yml
        ├── mart_selection_by_position.sql        # Position selection rates
        └── mart_selection_by_position.yml

Total: 10 SQL models + 7 YAML docs + 1 sources YAML + 1 project doc = 19 files
```

---

## 8. End-to-End Data Flow

```
FIVETRAN_DB.HELLO_DATAVERSE_GSHEETS
│
├── LIKJ_2 (Assessments)
│       └──▶ stg_player_assessment
│                   └──▶ int_assessments_enriched ◀── stg_selection_criteria ◀── PHOTKAR
│                               │         │
│                               │         ├──▶ int_player_cycle_metrics
│                               │         │
│                               └──▶ int_player_selection_joined ◀── stg_selection_decision ◀── LIKJ
│                                           │
│                                           ├──▶ mart_player_selection_summary
│                                           ├──▶ mart_player_criteria_breakdown
│                                           └──▶ mart_selection_by_position
│
└── LIKJ (Decisions)
        └──▶ stg_selection_decision
                    └──▶ int_selection_decisions_enriched
```

---

## 9. Model Dependency Order

| Run Order | Model | Depends On |
|-----------|-------|------------|
| 1 | `stg_player_assessment` | Source: `LIKJ_2` |
| 2 | `stg_selection_decision` | Source: `LIKJ` |
| 3 | `stg_selection_criteria` | Source: `PHOTKAR` |
| 4 | `int_assessments_enriched` | `stg_player_assessment`, `stg_selection_criteria` |
| 5 | `int_selection_decisions_enriched` | `stg_selection_decision`, `int_assessments_enriched` |
| 6 | `int_player_selection_joined` | `int_assessments_enriched`, `stg_selection_decision` |
| 7 | `int_player_cycle_metrics` | `int_assessments_enriched` |
| 8 | `mart_player_selection_summary` | `int_player_selection_joined` |
| 9 | `mart_player_criteria_breakdown` | `int_player_selection_joined` |
| 10 | `mart_selection_by_position` | `int_player_selection_joined` |

---

## 10. How to Run

### Prerequisites

- dbt installed (`dbt --version`)
- Snowflake access with role `HELLOSOURCE_GROUP`
- `profiles.yml` configured (external browser auth)

### Commands

```bash
# Navigate to project
cd dataproductnew

# Run entire pipeline (staging → intermediate → marts)
dbt run

# Run only staging layer
dbt run --select staging

# Run intermediate and everything upstream
dbt run --select intermediate+

# Run only marts and their dependencies
dbt run --select marts+

# Run tests defined in YAML files
dbt test

# Generate documentation website
dbt docs generate
dbt docs serve
```

### Verify in Snowflake

```sql
-- Check row counts
SELECT 'mart_player_selection_summary' AS table_name, COUNT(*) AS rows
FROM HELLOSOURCE_DB.DATA_PRODUCT_2.mart_player_selection_summary
UNION ALL
SELECT 'mart_player_criteria_breakdown', COUNT(*)
FROM HELLOSOURCE_DB.DATA_PRODUCT_2.mart_player_criteria_breakdown
UNION ALL
SELECT 'mart_selection_by_position', COUNT(*)
FROM HELLOSOURCE_DB.DATA_PRODUCT_2.mart_selection_by_position;

-- Check data quality flags in staging (audit)
SELECT
    is_valid_for_reporting,
    is_incomplete,
    is_cancelled,
    is_duplicate,
    COUNT(*) AS row_count
FROM HELLOSOURCE_DB.DATA_PRODUCT_2.stg_player_assessment
GROUP BY 1, 2, 3, 4
ORDER BY 5 DESC;
```

---

## 11. Snowflake Output

### Connection Details

| Setting | Value |
|---------|-------|
| Database | `HELLOSOURCE_DB` |
| Schema | `DATA_PRODUCT_2` |
| Role | `HELLOSOURCE_GROUP` |
| Warehouse | `HELLOSOURCE_GROUP_XS_WH` |

### Client-Facing Tables (Query These)

| Table | Purpose | Grain |
|-------|---------|-------|
| `mart_player_selection_summary` | Player dashboard | player + cycle |
| `mart_player_criteria_breakdown` | Score by category | player + cycle + category |
| `mart_selection_by_position` | Position selection rates | position + cycle |

### Internal / Audit Tables

| Table | Purpose |
|-------|---------|
| `stg_player_assessment` | All assessments with quality flags |
| `stg_selection_decision` | All decisions with quality flags |
| `stg_selection_criteria` | All criteria with version flags |
| `int_player_selection_joined` | Full joined detail (all columns) |
| `int_player_cycle_metrics` | Player-level aggregates |

---

## 12. Key Design Decisions (Q&A)

| Question | Answer |
|----------|--------|
| **Why not filter bad rows in staging?** | Client may need excluded rows later. Flags allow audit without re-ingesting raw data. |
| **Why LEFT JOIN in intermediate?** | INNER JOIN would silently drop assessments without matching criteria or decisions. |
| **Why prefix columns (`cr_`, `dec_`)?** | Avoids name collisions when joining tables. All columns from each source are preserved. |
| **Why views for staging/intermediate?** | Always reflects latest Fivetran data. No extra storage cost. |
| **Why tables for marts?** | Fast dashboard queries. Stable client-facing layer that doesn't change when raw data updates. |
| **What if business rules change?** | Update marts only. Staging and intermediate remain unchanged. |
| **How are duplicates handled?** | All duplicate rows are kept. `is_latest = true` identifies the canonical row for reporting. |
| **What about INCOMPLETE assessments?** | Kept in staging and intermediate. Excluded from marts via `is_valid_for_reporting = false`. |
| **What if a player has no decision?** | Assessment rows are kept with `is_missing_decision_match = true`. Visible in intermediate, excluded from marts if needed. |
| **What if criteria is inactive?** | Flagged as `cr_is_inactive = true` but kept. Historical assessments remain explainable. |

---

## 13. Comparison with Reference Data Product

The reference `DATA_PRODUCT_2` project (built by another team) uses the same architecture with different source data:

| Aspect | Reference Project | Our Project |
|--------|-------------------|-------------|
| **Domain** | Player fitness + master data | Player selection decisions |
| **Source tables** | Fitness assessments, player master | LIKJ_2, LIKJ, PHOTKAR |
| **Staging models** | ~3+ | 3 |
| **Intermediate models** | ~20+ | 4 |
| **Mart: Player summary** | `MART_PLAYER_SUMMARY` | `mart_player_selection_summary` |
| **Mart: Characteristics** | `MART_PLAYER_CHARACTERISTICS` | `mart_player_criteria_breakdown` |
| **Mart: Selection** | `MART_SELECTION_DECISION` | `mart_selection_by_position` |
| **Architecture** | Staging → Intermediate → Marts | Same |
| **Materialization** | Views / Tables | Same |
| **Schema** | `DATA_PRODUCT_2` | Same |

---

## 14. Future Extensions

These are **not built yet** — add only when the client requests:

| Client Need | Model to Add | Layer |
|-------------|--------------|-------|
| Report of excluded/bad rows | `mart_data_quality_audit` | Mart |
| Evaluator performance analysis | `mart_evaluator_summary` | Mart |
| Committee decisions over time | `mart_committee_trends` | Mart |
| Criteria effectiveness analysis | `mart_criteria_effectiveness` | Mart |
| Player master data integration | `stg_player_master` + `int_player_profile` | Staging + Intermediate |

---

## Appendix A: Flag Reference Quick Guide

### Staging Flags

| Flag | Table | Meaning |
|------|-------|---------|
| `is_missing_player_id` | assessment, decision | No player linked |
| `is_missing_criteria_id` | assessment | No criteria linked |
| `is_missing_selection_cycle` | assessment, decision | No cycle linked |
| `is_cancelled` | assessment | Assessment cancelled |
| `is_missing_score` | assessment | No score recorded |
| `is_incomplete` | assessment | Assessment not finished |
| `is_not_reviewed` | assessment | Not yet reviewed |
| `is_missing_position` | decision | No position assigned |
| `is_missing_outcome` | decision | No outcome recorded |
| `is_inactive` | criteria | Criteria deactivated |
| `is_latest` | all | Canonical row (not duplicate) |
| `is_duplicate` | all | Older duplicate row |
| `is_valid_for_reporting` | all | Passes quality checks for marts |

### Intermediate Flags

| Flag | Model | Meaning |
|------|-------|---------|
| `is_missing_criteria_match` | int_assessments_enriched | criteria_id not found in criteria table |
| `is_missing_decision_match` | int_player_selection_joined | No decision for player+cycle |
| `is_missing_assessment_match` | int_selection_decisions_enriched | No assessments for player+cycle |

### Mart Business Flags

| Flag | Model | Meaning |
|------|-------|---------|
| `is_selected_flag` | all marts | Player is IN_SQUAD |
| `is_standby_flag` | summary, by_position | Player is STANDBY |
| `is_rejected_flag` | summary, by_position | Player is NOT_SELECTED |
| `data_quality_alert` | summary | Selected despite mandatory failure |

---

*End of Document*
