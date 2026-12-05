CREATE SCHEMA IF NOT EXISTS staging;
CREATE SCHEMA IF NOT EXISTS intermediate;
CREATE SCHEMA IF NOT EXISTS marts;
CREATE TEMP TABLE IF NOT EXISTS requisition_code_corrections (
    requisition_id VARCHAR PRIMARY KEY,
    new_code VARCHAR NOT NULL UNIQUE
);

CREATE OR REPLACE TABLE staging.stg_lever__requisition AS
WITH normalized AS (
    SELECT
        nullif(trim(id), '') AS requisition_id,
        coalesce(correction.new_code, trim(requisition_code)) AS requisition_code,
        nullif(trim(name), '') AS requisition_name,
        lower(trim(status)) AS status,
        lower(trim(employment_status)) AS employment_status,
        upper(trim(compensation_band_currency)) AS currency,
        lower(trim(compensation_band_interval)) AS pay_interval,
        CASE WHEN compensation_band_min >= 0 THEN compensation_band_min END AS band_min,
        compensation_band_max AS band_max,
        nullif(trim(location), '') AS location,
        nullif(trim(team), '') AS team,
        nullif(trim(creator_id), '') AS creator_user_id,
        nullif(trim(owner_id), '') AS owner_user_id,
        nullif(trim(hiring_manager_id), '') AS hiring_manager_user_id,
        try_cast(regexp_replace(created_at, ' ([+-][0-9]{4})$', '\1') AS timestamptz)
            AT TIME ZONE 'UTC' AS created_at,
        backfill,
        cast(headcount_hired AS integer) AS headcount_hired,
        headcount_infinite,
        cast(headcount_total AS integer) AS headcount_total,
        internal_notes
    FROM raw.requisition
    LEFT JOIN requisition_code_corrections AS correction ON correction.requisition_id = trim(id)
)
SELECT
    requisition_id, requisition_code, requisition_name, status, employment_status,
    CASE WHEN currency IN ('USD', 'EUR', 'GBP', 'CNY', 'CAD', 'AUD') THEN currency END AS compensation_band_currency,
    CASE WHEN pay_interval IN ('hourly', 'monthly', 'yearly') THEN pay_interval END AS compensation_band_interval,
    band_min AS compensation_band_min,
    CASE WHEN band_max >= coalesce(band_min, 0) THEN band_max END AS compensation_band_max,
    location, team, creator_user_id, owner_user_id, hiring_manager_user_id, created_at, backfill,
    CASE WHEN headcount_total IS NULL OR headcount_infinite OR headcount_hired <= headcount_total
         THEN headcount_hired END AS headcount_hired,
    headcount_infinite,
    CASE WHEN headcount_infinite IS FALSE THEN headcount_total END AS headcount_total,
    internal_notes
FROM normalized
WHERE requisition_id IS NOT NULL
  AND requisition_code LIKE 'REQ-%'
  AND requisition_name IS NOT NULL
  AND status IN ('open', 'closed', 'cancelled', 'draft', 'pending')
  AND employment_status IN ('full-time', 'part-time', 'contract', 'internship', 'temporary')
  AND creator_user_id IS NOT NULL AND owner_user_id IS NOT NULL AND backfill IS NOT NULL;

CREATE OR REPLACE TABLE staging.stg_lever__user AS
WITH normalized AS (
    SELECT
        nullif(trim(id), '') AS user_id,
        lower(trim(access_role)) AS access_role,
        lower(trim(email)) AS email,
        nullif(trim(name), '') AS user_name,
        nullif(lower(trim(username)), '') AS username,
        try_cast(regexp_replace(created_at, ' ([+-][0-9]{4})$', '\1') AS timestamptz)
            AT TIME ZONE 'UTC' AS created_at,
        try_cast(regexp_replace(deactivated_at, ' ([+-][0-9]{4})$', '\1') AS timestamptz)
            AT TIME ZONE 'UTC' AS deactivated_at,
        cast(external_directory_id AS varchar) AS external_directory_user_id,
        CASE WHEN regexp_matches(photo, '^https?://') THEN photo END AS photo
    FROM raw."user"
)
SELECT user_id, access_role, email, user_name, username, created_at, deactivated_at, external_directory_user_id, photo
FROM normalized
WHERE user_id IS NOT NULL AND user_name IS NOT NULL AND username IS NOT NULL
  AND access_role IN ('admin', 'team_admin', 'limited', 'super_admin', 'interviewer')
  AND regexp_full_match(email, '[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+[.][A-Za-z]{2,}')
  AND (deactivated_at IS NULL OR created_at IS NULL OR deactivated_at >= created_at);

CREATE OR REPLACE TABLE staging.stg_lever__requisition_posting AS
SELECT trim(requisition_id) AS requisition_id, trim(posting_id) AS posting_id
FROM raw.requisition_posting
WHERE nullif(trim(requisition_id), '') IS NOT NULL AND nullif(trim(posting_id), '') IS NOT NULL;

CREATE OR REPLACE TABLE staging.stg_lever__requisition_offer AS
SELECT trim(requisition_id) AS requisition_id, trim(offer_id) AS offer_id
FROM raw.requisition_offer
WHERE nullif(trim(requisition_id), '') IS NOT NULL AND nullif(trim(offer_id), '') IS NOT NULL;

CREATE OR REPLACE TABLE intermediate.int_lever__requisition_users AS
SELECT r.* REPLACE (headcount_hired::BOOLEAN AS headcount_hired, headcount_total::BOOLEAN AS headcount_total),
       owner.user_name AS owner_name, creator.user_name AS creator_name
FROM staging.stg_lever__requisition AS r
LEFT JOIN staging.stg_lever__user AS owner ON owner.user_id = r.owner_user_id
LEFT JOIN staging.stg_lever__user AS creator ON creator.user_id = r.creator_user_id;

CREATE OR REPLACE TABLE marts.lever__requisition_enhanced AS
WITH postings AS (
    SELECT requisition_id, count(*) AS number_of_postings
    FROM staging.stg_lever__requisition_posting GROUP BY requisition_id
),
offers AS (
    SELECT requisition_id, count(*) AS number_of_offers
    FROM staging.stg_lever__requisition_offer GROUP BY requisition_id
)
SELECT
    r.*,
    coalesce(p.number_of_postings, 0) AS count_postings,
    p.number_of_postings IS NOT NULL AS has_posting,
    coalesce(o.number_of_offers, 0) AS count_offers,
    o.number_of_offers IS NOT NULL AS has_offer
FROM intermediate.int_lever__requisition_users AS r
LEFT JOIN postings AS p USING (requisition_id)
LEFT JOIN offers AS o USING (requisition_id);
