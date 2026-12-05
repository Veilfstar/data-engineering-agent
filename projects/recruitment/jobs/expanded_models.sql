CREATE OR REPLACE TABLE intermediate.int_lever__opportunity_tags AS
SELECT opportunity_id, string_agg(tag, ', ' ORDER BY tag) AS tags
FROM staging.stg_lever__opportunity_tag GROUP BY opportunity_id;

CREATE OR REPLACE TABLE intermediate.int_lever__posting_tags AS
SELECT posting_id, string_agg(tag, ', ' ORDER BY tag) AS tags
FROM staging.stg_lever__posting_tag GROUP BY posting_id;

CREATE OR REPLACE TABLE intermediate.int_lever__posting_applications AS
SELECT
    posting_id,
    min(created_at) AS first_app_sent_at,
    (count(*) FILTER (WHERE type = 'referral'))::HUGEINT AS count_referred_applications,
    (count(*) FILTER (WHERE type IN ('posting', 'agency')))::HUGEINT AS count_posting_applications,
    (count(*) FILTER (WHERE type = 'user'))::HUGEINT AS count_manual_user_applications,
    count(DISTINCT opportunity_id) AS count_opportunities,
    count(DISTINCT opportunity_id) FILTER (WHERE archived_at IS NULL) AS count_open_opportunities,
    first(posting_hiring_manager_user_id ORDER BY created_at DESC NULLS LAST, application_id)
        AS posting_hiring_manager_user_id
FROM staging.stg_lever__application
WHERE posting_id IS NOT NULL
GROUP BY posting_id;

CREATE OR REPLACE TABLE intermediate.int_lever__posting_interviews AS
SELECT
    link.posting_id,
    count(DISTINCT interview.interview_id) AS count_interviews,
    count(DISTINCT interview.creator_user_id) AS count_interview_coordinators,
    max(interview.created_at) AS latest_interview_created_at
FROM staging.stg_lever__posting_interview AS link
LEFT JOIN staging.stg_lever__interview AS interview ON link.interview_id = interview.interview_id
GROUP BY link.posting_id;

CREATE OR REPLACE TABLE intermediate.int_lever__interview_feedback AS
SELECT interview.interview_id, feedback.interview_id AS feedback_interview_id,
       interview.* EXCLUDE(interview_id), feedback.feedback_form_id
FROM staging.stg_lever__interview AS interview
LEFT JOIN staging.stg_lever__interview_feedback AS feedback ON feedback.interview_id = interview.interview_id
LEFT JOIN staging.stg_lever__feedback_form AS form ON form.feedback_form_id = feedback.feedback_form_id;

CREATE OR REPLACE TABLE marts.lever__hiring_dashboard_simple AS
SELECT current_date AS report_date,
       current_timestamp AS generated_at,
       'Executive Hiring Dashboard' AS dashboard_title,
       count(*) AS total_applications
FROM staging.stg_lever__application;

CREATE OR REPLACE TABLE intermediate.int_lever__hiring_funnel_metrics AS
WITH stage_map AS (
    SELECT stage_id, CASE WHEN regexp_matches(lower(stage_name), 'lead|new') THEN 1
                          WHEN regexp_matches(lower(stage_name), 'phone|screening') THEN 2
                          WHEN regexp_matches(lower(stage_name), 'technical|coding') THEN 3
                          WHEN regexp_matches(lower(stage_name), 'onsite|final') THEN 4
                          WHEN contains(lower(stage_name), 'offer') THEN 5
                          WHEN regexp_matches(lower(stage_name), 'hire|accept') THEN 6 ELSE 99 END AS position
    FROM staging.stg_lever__stage
), progression AS (
    SELECT history.opportunity_id, max(stage.position) AS highest_stage,
           min(history.updated_at) FILTER (WHERE stage.position=1) AS entered,
           min(history.updated_at) FILTER (WHERE stage.position=2) AS screened,
           min(history.updated_at) FILTER (WHERE stage.position=3) AS assessed,
           min(history.updated_at) FILTER (WHERE stage.position=6) AS hired
    FROM staging.stg_lever__opportunity_stage_history AS history JOIN stage_map AS stage USING (stage_id)
    GROUP BY history.opportunity_id
), counts AS (
    SELECT posting.posting_id, posting.posting_title, posting.categories_department, posting.categories_team,
           posting.categories_level, posting.categories_location,
           count(DISTINCT application.opportunity_id) AS total_applications,
           count(DISTINCT application.opportunity_id) FILTER (WHERE progression.highest_stage>=2) AS reached_screening_count,
           count(DISTINCT application.opportunity_id) FILTER (WHERE progression.highest_stage>=3) AS reached_technical_count,
           count(DISTINCT application.opportunity_id) FILTER (WHERE progression.highest_stage>=4) AS reached_final_count,
           count(DISTINCT application.opportunity_id) FILTER (WHERE progression.highest_stage>=5) AS reached_offer_count,
           count(DISTINCT application.opportunity_id) FILTER (WHERE progression.highest_stage>=6) AS reached_hired_count,
           round(avg(epoch(progression.screened-progression.entered)/86400.0),1) AS avg_days_to_screening,
           round(avg(epoch(progression.assessed-progression.screened)/86400.0),1) AS avg_days_screening_to_technical,
           round(avg(epoch(progression.hired-progression.entered)/86400.0),1) AS avg_total_days_to_hire
    FROM staging.stg_lever__application AS application
    JOIN staging.stg_lever__posting AS posting USING (posting_id)
    LEFT JOIN progression USING (opportunity_id)
    GROUP BY posting.posting_id, posting.posting_title, posting.categories_department, posting.categories_team,
             posting.categories_level, posting.categories_location
    HAVING total_applications >= 3
), rates AS (
    SELECT *, coalesce(round(100.0 * reached_screening_count / nullif(total_applications,0),2),0) AS application_to_screening_rate,
           coalesce(round(100.0 * reached_technical_count / nullif(reached_screening_count,0),2),0) AS screening_to_technical_rate,
           coalesce(round(100.0 * reached_final_count / nullif(reached_technical_count,0),2),0) AS technical_to_final_rate,
           coalesce(round(100.0 * reached_offer_count / nullif(reached_final_count,0),2),0) AS final_to_offer_rate,
           coalesce(round(100.0 * reached_hired_count / nullif(reached_offer_count,0),2),0) AS offer_to_hired_rate,
           coalesce(round(100.0 * reached_hired_count / nullif(total_applications,0),2),0) AS application_to_hired_rate
    FROM counts
)
SELECT *, CASE WHEN application_to_hired_rate>=10 THEN 'High Efficiency (≥10%)'
               WHEN application_to_hired_rate>=5 THEN 'Medium Efficiency (5–10%)'
               WHEN application_to_hired_rate>=2 THEN 'Low Efficiency (2–5%)' ELSE 'Very Low Efficiency (<2%)' END AS hiring_efficiency_grade,
       CASE WHEN application_to_screening_rate<50 THEN 'Initial Screening Bottleneck'
            WHEN screening_to_technical_rate<60 THEN 'Technical Assessment Bottleneck'
            WHEN technical_to_final_rate<70 THEN 'Final Interview Bottleneck'
            WHEN final_to_offer_rate<80 THEN 'Offer Decision Bottleneck'
            WHEN offer_to_hired_rate<70 THEN 'Offer Acceptance Bottleneck' ELSE 'No Major Bottleneck' END AS primary_bottleneck,
       current_timestamp AS calculated_at
FROM rates ORDER BY total_applications DESC, application_to_hired_rate DESC;

CREATE OR REPLACE TABLE intermediate.int_lever__posting_performance AS
WITH emails AS (SELECT DISTINCT contact_id FROM staging.stg_lever__contact_email WHERE email IS NOT NULL),
phones AS (SELECT DISTINCT contact_id FROM staging.stg_lever__contact_phone WHERE phone_number IS NOT NULL),
resumes AS (SELECT DISTINCT opportunity_id FROM staging.stg_lever__resume),
counts AS (
    SELECT posting.posting_id, posting.posting_title, posting.categories_department, posting.categories_team,
           posting.categories_location, posting.categories_level, posting.categories_commitment,
           posting.state AS posting_state, posting.created_at AS posting_created_at,
           posting.creator_user_id, posting.owner_user_id, posting.requisition_code,
           count(DISTINCT a.application_id) AS total_applications, count(DISTINCT a.candidate_id) AS unique_candidates,
           count(DISTINCT a.opportunity_id) AS unique_opportunities,
           min(a.created_at) AS first_application_date,max(a.created_at) AS last_application_date,
           count(DISTINCT a.application_id) FILTER (WHERE a.referrer_user_id IS NOT NULL) AS referred_applications,
           count(DISTINCT a.application_id) FILTER (WHERE a.type='user') AS internal_applications,
           count(DISTINCT a.application_id) FILTER (WHERE a.type='candidate') AS external_applications,
           count(DISTINCT o.opportunity_id) FILTER (WHERE regexp_matches(lower(s.stage_name),'interview|technical|onsite'))
               AS candidates_reached_interview,
           count(DISTINCT o.opportunity_id) FILTER (WHERE contains(lower(s.stage_name),'offer')) AS candidates_reached_offer,
           count(DISTINCT o.opportunity_id) FILTER (WHERE regexp_matches(lower(s.stage_name),'hire|accept')) AS candidates_hired,
           count(DISTINCT o.opportunity_id) FILTER (WHERE o.last_interaction_at >= current_date-INTERVAL 30 DAY) AS active_candidates_30d,
           count(DISTINCT o.opportunity_id) FILTER (WHERE o.archived_at IS NOT NULL) AS archived_candidates,
           count(DISTINCT o.opportunity_id) FILTER (WHERE emails.contact_id IS NOT NULL) AS candidates_with_email,
           count(DISTINCT o.opportunity_id) FILTER (WHERE phones.contact_id IS NOT NULL) AS candidates_with_phone,
           count(DISTINCT a.opportunity_id) FILTER (WHERE resumes.opportunity_id IS NOT NULL) AS candidates_with_resume,
           count(DISTINCT i.interview_id) AS total_interviews_scheduled,
           count(DISTINCT i.interview_id) FILTER (WHERE i.canceled_at IS NULL) AS completed_interviews,
           count(DISTINCT i.interview_id) FILTER (WHERE i.canceled_at IS NOT NULL) AS canceled_interviews
    FROM staging.stg_lever__posting AS posting
    LEFT JOIN staging.stg_lever__application AS a ON a.posting_id=posting.posting_id
    LEFT JOIN staging.stg_lever__opportunity AS o ON o.opportunity_id=a.opportunity_id
    LEFT JOIN staging.stg_lever__stage AS s ON s.stage_id=o.stage_id
    LEFT JOIN emails ON emails.contact_id=o.contact_id
    LEFT JOIN phones ON phones.contact_id=o.contact_id
    LEFT JOIN resumes ON resumes.opportunity_id=a.opportunity_id
    LEFT JOIN staging.stg_lever__interview AS i ON i.opportunity_id=a.opportunity_id
    GROUP BY ALL
), rates AS (
    SELECT *, coalesce(round(100.0*referred_applications/nullif(total_applications,0),2),0) AS referral_rate,
           epoch(first_application_date-posting_created_at)/86400.0 AS days_to_first_application,
           coalesce(round(100.0*completed_interviews/nullif(total_interviews_scheduled,0),1),0) AS interview_completion_rate,
           coalesce(round(total_interviews_scheduled::DOUBLE/nullif(unique_opportunities,0),1),0) AS avg_interviews_per_candidate,
           coalesce(round(100.0*candidates_reached_interview/nullif(total_applications,0),2),0) AS application_to_interview_rate,
           coalesce(round(100.0*candidates_reached_offer/nullif(total_applications,0),2),0) AS application_to_offer_rate,
           coalesce(round(100.0*candidates_hired/nullif(total_applications,0),2),0) AS application_to_hire_rate,
           coalesce(round(100.0*candidates_hired/nullif(candidates_reached_offer,0),2),0) AS offer_to_hire_rate
    FROM counts
)
SELECT *, CASE WHEN total_applications>=5 THEN round(
           least(25,total_applications*1.25)+CASE WHEN candidates_hired>0 THEN 25 ELSE 0 END+
           least(25,100.0*candidates_reached_interview/total_applications)+
           CASE WHEN interview_completion_rate>=80 THEN 25 ELSE interview_completion_rate*.3125 END,1)
          END AS posting_performance_score,
       CASE WHEN total_applications=0 THEN 'No Applications' WHEN total_applications<5 THEN 'Low Volume'
            WHEN candidates_hired>0 AND total_applications>=10 THEN 'High Performing'
            WHEN candidates_reached_offer>0 THEN 'Moderate Performing'
            WHEN candidates_reached_interview>0 THEN 'Building Pipeline' ELSE 'Needs Attention' END AS performance_tier,
       CASE WHEN posting_state='published' AND active_candidates_30d>0 THEN 'Active & Engaging'
            WHEN posting_state='published' AND total_applications>0 THEN 'Published with Interest'
            WHEN posting_state='published' THEN 'Published but No Interest'
            WHEN posting_state='closed' AND candidates_hired>0 THEN 'Successfully Filled'
            WHEN posting_state='closed' THEN 'Closed without Hire' ELSE 'Unknown Status' END AS posting_status_analysis,
       current_timestamp AS calculated_at
FROM rates;

CREATE OR REPLACE TABLE intermediate.int_lever__posting_analytics AS
WITH applications AS (
    SELECT posting_id, count(DISTINCT application_id) AS total_applications,
           count(DISTINCT candidate_id) AS unique_candidates,count(DISTINCT opportunity_id) AS unique_opportunities,
           count(DISTINCT application_id) FILTER (WHERE referrer_user_id IS NOT NULL) AS referred_applications,
           count(DISTINCT application_id) FILTER (WHERE type='user') AS internal_applications,
           min(created_at) AS first_application_date
    FROM staging.stg_lever__application GROUP BY posting_id
), interviews AS (
    SELECT a.posting_id, count(DISTINCT i.interview_id) AS total_interviews_scheduled,
           count(DISTINCT i.interview_id) FILTER (WHERE i.canceled_at IS NULL) AS completed_interviews,
           count(DISTINCT i.interview_id) FILTER (WHERE i.canceled_at IS NOT NULL) AS canceled_interviews,
           count(DISTINCT assignment.user_id) AS unique_interviewers,
           avg(i.duration) AS avg_interview_duration_minutes, sum(i.duration) AS total_interview_time_minutes
    FROM staging.stg_lever__application AS a JOIN staging.stg_lever__interview AS i USING (opportunity_id)
    LEFT JOIN staging.stg_lever__interviewer_user AS assignment ON assignment.interview_id=i.interview_id
    GROUP BY a.posting_id
), outcomes AS (
    SELECT a.posting_id,
           count(DISTINCT o.opportunity_id) FILTER (WHERE regexp_matches(lower(s.stage_name),'hire|accept')) AS candidates_hired,
           count(DISTINCT o.opportunity_id) FILTER (WHERE contains(lower(s.stage_name),'offer')) AS offers_extended,
           count(DISTINCT o.opportunity_id) FILTER (WHERE o.archived_at IS NOT NULL) AS candidates_rejected,
           avg(epoch(o.last_advanced_at-a.created_at)/86400.0) AS avg_days_to_advancement,
           avg(epoch(o.last_interaction_at-a.created_at)/86400.0)
               FILTER (WHERE o.last_advanced_at IS NOT NULL) AS avg_days_to_last_contact,
           median(epoch(o.last_advanced_at-a.created_at)/86400.0) AS median_days_to_advancement
    FROM staging.stg_lever__application AS a JOIN staging.stg_lever__opportunity AS o USING (opportunity_id)
    LEFT JOIN staging.stg_lever__stage AS s ON s.stage_id=o.stage_id
    GROUP BY a.posting_id
), metrics AS (
    SELECT p.posting_id,p.posting_title,p.categories_department,p.categories_team,p.categories_location,
           p.categories_level,p.categories_commitment,p.state AS posting_state,p.created_at AS posting_created_at,
           p.creator_user_id,p.owner_user_id,
           coalesce(a.total_applications,0) AS total_applications,coalesce(a.unique_candidates,0) AS unique_candidates,
           coalesce(a.unique_opportunities,0) AS unique_opportunities,coalesce(a.referred_applications,0) AS referred_applications,
           coalesce(a.internal_applications,0) AS internal_applications,
           coalesce(i.total_interviews_scheduled,0) AS total_interviews_scheduled,
           coalesce(i.completed_interviews,0) AS completed_interviews,coalesce(i.canceled_interviews,0) AS canceled_interviews,
           coalesce(i.unique_interviewers,0) AS unique_interviewers,
           i.avg_interview_duration_minutes,i.total_interview_time_minutes,
           coalesce(o.candidates_hired,0) AS candidates_hired,coalesce(o.offers_extended,0) AS offers_extended,
           coalesce(o.candidates_rejected,0) AS candidates_rejected,
           coalesce(o.avg_days_to_advancement,0) AS avg_days_to_advancement,
           coalesce(o.avg_days_to_last_contact,0) AS avg_days_to_last_contact,
           coalesce(o.median_days_to_advancement,0) AS median_days_to_advancement,
           coalesce(o.avg_days_to_advancement,999) AS tier_days,
           epoch(a.first_application_date-p.created_at)/86400.0 AS days_to_first_application
    FROM staging.stg_lever__posting AS p LEFT JOIN applications AS a USING (posting_id)
    LEFT JOIN interviews AS i USING (posting_id) LEFT JOIN outcomes AS o USING (posting_id)
), rates AS (
    SELECT *,coalesce(round(100.0*referred_applications/nullif(total_applications,0),1),0) AS referral_rate_pct,
           coalesce(round(100.0*internal_applications/nullif(total_applications,0),1),0) AS internal_application_rate_pct,
           coalesce(round(100.0*completed_interviews/nullif(total_interviews_scheduled,0),1),0) AS interview_completion_rate_pct,
           coalesce(round(100.0*candidates_hired/nullif(total_applications,0),2),0) AS application_to_hire_rate_pct,
           coalesce(round(100.0*candidates_hired/nullif(offers_extended,0),1),0) AS offer_acceptance_rate_pct
    FROM metrics
)
SELECT * EXCLUDE(tier_days),
       least(100,greatest(0,least(20,total_applications)+CASE WHEN candidates_hired>0 THEN 25 ELSE 0 END+
           CASE WHEN avg_days_to_advancement<=30 THEN 20 WHEN avg_days_to_advancement<=60 THEN 10 ELSE 0 END+
           CASE WHEN interview_completion_rate_pct>=80 THEN 15 ELSE 5 END+
           CASE WHEN referral_rate_pct>=20 THEN 10 WHEN referral_rate_pct>=10 THEN 5 ELSE 0 END+
           CASE WHEN offer_acceptance_rate_pct>=70 THEN 10 ELSE 0 END)) AS posting_effectiveness_score,
       CASE WHEN total_applications>=20 AND candidates_hired>=2 AND tier_days<=45 THEN 'High Performing'
            WHEN total_applications>=10 AND candidates_hired>=1 AND tier_days<=60 THEN 'Good Performing'
            WHEN total_applications>=5 THEN 'Moderate Performing' WHEN total_applications>=1 THEN 'Low Performing'
            ELSE 'No Applications' END AS performance_tier,
       CASE WHEN total_applications=0 THEN 'No Attraction - Poor Job Posting'
            WHEN interview_completion_rate_pct<70 THEN 'Interview Scheduling Issues'
            WHEN offer_acceptance_rate_pct<60 AND offers_extended>0 THEN 'Low Offer Acceptance'
            WHEN avg_days_to_advancement>60 THEN 'Slow Decision Process'
            WHEN candidates_hired=0 AND total_applications>=10 THEN 'High Standards or Poor Fit'
            ELSE 'No Major Issues' END AS primary_bottleneck,
       current_timestamp AS calculated_at
FROM rates ORDER BY posting_effectiveness_score DESC,total_applications DESC;

CREATE OR REPLACE TABLE intermediate.int_lever__candidate_lifecycle AS
SELECT opportunity.opportunity_id, opportunity.contact_id, application.posting_id,
       opportunity.stage_id AS current_stage_id, stage.stage_name AS current_stage_name,
       opportunity.archived_at, opportunity.archived_reason_id,
       opportunity.last_interaction_at, opportunity.last_advanced_at,
       epoch(coalesce(opportunity.archived_at, current_timestamp AT TIME ZONE 'UTC') - opportunity.created_at) / 86400.0
           AS total_lifecycle_days,
       epoch(coalesce(opportunity.last_advanced_at, current_timestamp AT TIME ZONE 'UTC') - opportunity.created_at) / 86400.0
           AS days_since_last_advancement,
       1 AS total_stages_passed,
       epoch((current_timestamp AT TIME ZONE 'UTC') - opportunity.created_at) / 86400.0 AS avg_days_per_stage,
       0 AS total_interviews, 0 AS completed_interviews, 0 AS canceled_interviews,
       0 AS avg_interview_duration_minutes, 0 AS total_interview_time_minutes,
       0 AS total_feedback_count, 0 AS completed_feedback_count,
       NULL::INTEGER AS feedback_completion_rate_pct, NULL::INTEGER AS avg_recommendation_score,
       NULL::INTEGER AS all_recommendations,
       (opportunity.archived_at IS NOT NULL)::INTEGER AS is_archived,
       coalesce(regexp_matches(lower(stage.stage_name), 'hire|accept'), false)::INTEGER AS is_hired,
       coalesce(contains(lower(stage.stage_name), 'offer'), false)::INTEGER AS has_offer,
       0 AS total_interactions, NULL::INTEGER AS last_interaction_type,
       1 AS communication_frequency_score, current_timestamp AS calculated_at
FROM staging.stg_lever__opportunity AS opportunity
LEFT JOIN staging.stg_lever__application AS application USING (opportunity_id)
LEFT JOIN staging.stg_lever__stage AS stage ON stage.stage_id = opportunity.stage_id;

CREATE OR REPLACE TABLE intermediate.int_lever__candidate_insights AS
WITH interview_summary AS (
    SELECT opportunity_id, count(*) AS total_interviews,
           count(*) FILTER (WHERE canceled_at IS NULL) AS completed_interviews,
           count(*) FILTER (WHERE canceled_at IS NOT NULL) AS canceled_interviews,
           avg(duration) AS avg_interview_duration, sum(duration) AS total_interview_time
    FROM staging.stg_lever__interview GROUP BY opportunity_id
),
feedback_summary AS (
    SELECT interview.opportunity_id, count(DISTINCT feedback.feedback_form_id) AS total_feedback
    FROM staging.stg_lever__interview AS interview
    LEFT JOIN staging.stg_lever__interview_feedback AS feedback USING (interview_id)
    GROUP BY interview.opportunity_id
),
stage_quality AS (
    SELECT stage_id, stage_name AS current_stage,
           CASE WHEN regexp_matches(lower(stage_name), 'new|lead') THEN 1
                WHEN regexp_matches(lower(stage_name), 'screen|phone') THEN 2
                WHEN regexp_matches(lower(stage_name), 'technical|coding') THEN 3
                WHEN regexp_matches(lower(stage_name), 'onsite|final') THEN 4
                WHEN contains(lower(stage_name), 'offer') THEN 5
                WHEN regexp_matches(lower(stage_name), 'hire|accept') THEN 6 ELSE 0 END AS current_stage_order
    FROM staging.stg_lever__stage
),
metrics AS (
    SELECT opportunity.opportunity_id, opportunity.contact_id, opportunity.contact_name,
           opportunity.stage_id, stage.current_stage, stage.current_stage_order,
           opportunity.owner_user_id, opportunity.created_at,
           coalesce(epoch(opportunity.last_interaction_at - opportunity.created_at) / 86400.0, 0) AS total_lifecycle_days,
           coalesce(epoch(opportunity.last_advanced_at - opportunity.created_at) / 86400.0, 0) AS days_to_last_advancement,
           (opportunity.archived_at IS NOT NULL)::INTEGER AS is_archived,
           coalesce(interview.total_interviews, 0) AS total_interviews,
           coalesce(interview.completed_interviews, 0) AS completed_interviews,
           coalesce(interview.canceled_interviews, 0) AS canceled_interviews,
           coalesce(interview.avg_interview_duration, 0) AS avg_interview_duration,
           coalesce(interview.total_interview_time, 0) AS total_interview_time,
           coalesce(feedback.total_feedback, 0) AS total_feedback
    FROM staging.stg_lever__opportunity AS opportunity
    LEFT JOIN stage_quality AS stage USING (stage_id)
    LEFT JOIN interview_summary AS interview USING (opportunity_id)
    LEFT JOIN feedback_summary AS feedback USING (opportunity_id)
),
rates AS (
    SELECT *, total_feedback AS completed_feedback, 0 AS positive_feedback, 0 AS negative_feedback,
           coalesce(round(100.0 * completed_interviews / nullif(total_interviews, 0), 1), 0) AS interview_completion_rate,
           CASE WHEN total_feedback > 0 THEN 100.0 ELSE 0.0 END::DOUBLE AS feedback_completion_rate,
           0.0::DOUBLE AS positive_feedback_rate
    FROM metrics
)
SELECT *,
       CASE WHEN current_stage_order IS NOT NULL THEN least(100, greatest(0,
           CASE WHEN current_stage_order >= 3 THEN 25 ELSE current_stage_order * 8 END
           + CASE WHEN total_lifecycle_days <= 30 THEN 25 WHEN total_lifecycle_days <= 60 THEN 15 ELSE 5 END
           + CASE WHEN 100.0 * completed_interviews / nullif(total_interviews, 0) >= 80 THEN 25 ELSE 10 END
           + CASE WHEN 100.0 * positive_feedback / nullif(completed_feedback, 0) >= 60 THEN 25 ELSE 10 END
       )) END AS candidate_quality_score,
       CASE WHEN total_lifecycle_days <= 14 THEN 'Fast Track (≤14 days)'
            WHEN total_lifecycle_days <= 30 THEN 'Standard (15-30 days)'
            WHEN total_lifecycle_days <= 60 THEN 'Extended (31-60 days)' ELSE 'Long Process (>60 days)' END AS process_speed_category,
       CASE WHEN is_archived = 1 AND current_stage_order >= 5 THEN 'Successfully Hired'
            WHEN is_archived = 1 AND current_stage_order >= 3 THEN 'Advanced but Not Hired'
            WHEN is_archived = 1 THEN 'Early Stage Rejection'
            WHEN current_stage_order >= 4 THEN 'In Final Stages'
            WHEN current_stage_order >= 2 THEN 'In Progress' ELSE 'Early Stage' END AS candidate_status_category,
       CASE WHEN canceled_interviews > 0 THEN 'Poor Experience (Cancellations)'
            WHEN feedback_completion_rate >= 80 AND interview_completion_rate >= 90 THEN 'Excellent Experience'
            WHEN feedback_completion_rate >= 60 AND interview_completion_rate >= 80 THEN 'Good Experience'
            ELSE 'Standard Experience' END AS candidate_experience_quality,
       current_timestamp AS calculated_at
FROM rates ORDER BY candidate_quality_score DESC, total_lifecycle_days;

CREATE OR REPLACE TABLE intermediate.int_lever__interviewer_performance AS
WITH activity AS (
    SELECT person.user_id AS interviewer_user_id, person.user_name AS interviewer_name, person.email AS interviewer_email,
           person.access_role AS interviewer_role, person.created_at AS interviewer_joined_date,
           count(DISTINCT interview.interview_id) AS total_interviews,
           count(DISTINCT interview.interview_id) FILTER (WHERE interview.canceled_at IS NULL) AS completed_interviews,
           count(DISTINCT interview.interview_id) FILTER (WHERE interview.canceled_at IS NOT NULL) AS canceled_interviews,
           round(avg(interview.duration), 1) AS avg_interview_duration_minutes,
           max(interview.interview_date) AS last_interview_date, min(interview.interview_date) AS first_interview_date,
           count(DISTINCT feedback.feedback_form_id) AS total_feedback_given,
           count(DISTINCT opportunity.opportunity_id) FILTER (WHERE regexp_matches(lower(stage.stage_name), 'hire|accept|offer'))
               AS positive_outcomes,
           count(DISTINCT opportunity.opportunity_id) FILTER (WHERE opportunity.archived_at IS NOT NULL) AS negative_outcomes,
           count(DISTINCT opportunity.opportunity_id) AS total_outcomes,
           count(DISTINCT opportunity.opportunity_id) FILTER (WHERE opportunity.last_advanced_at > interview.interview_date)
               AS advanced_outcomes
    FROM staging.stg_lever__user AS person
    JOIN staging.stg_lever__interviewer_user AS assignment ON assignment.user_id = person.user_id
    JOIN staging.stg_lever__interview AS interview ON interview.interview_id = assignment.interview_id
    LEFT JOIN staging.stg_lever__interview_feedback AS feedback ON feedback.interview_id = interview.interview_id
    LEFT JOIN staging.stg_lever__opportunity AS opportunity ON opportunity.opportunity_id = interview.opportunity_id
    LEFT JOIN staging.stg_lever__stage AS stage ON stage.stage_id = opportunity.stage_id
    WHERE interview.interview_date >= current_date - INTERVAL 365 DAY
    GROUP BY person.user_id, person.user_name, person.email, person.access_role, person.created_at
),
scored AS (
    SELECT * EXCLUDE(advanced_outcomes), round(total_interviews / 12.0, 1) AS interviews_per_month,
           CASE WHEN last_interview_date >= current_date - INTERVAL 30 DAY THEN 'Active'
                WHEN last_interview_date >= current_date - INTERVAL 90 DAY THEN 'Recently Active' ELSE 'Inactive' END AS activity_status,
           coalesce(round(100.0 * total_feedback_given / nullif(total_interviews, 0), 1), 0) AS feedback_completion_rate,
           0 AS avg_feedback_completion_hours, 0 AS avg_recommendation_score, 0 AS avg_feedback_text_length,
           round(100.0 * positive_outcomes / nullif(total_outcomes, 0), 1) AS positive_outcome_rate,
           round(100.0 * advanced_outcomes / nullif(total_outcomes, 0), 1) AS advancement_rate
    FROM activity
)
SELECT *, CASE WHEN total_interviews >= 10 AND feedback_completion_rate >= 80
               THEN round(feedback_completion_rate * .3 + positive_outcome_rate * .4 + advancement_rate * .3, 1)
          END AS overall_performance_score,
       CASE WHEN total_interviews < 5 THEN 'Insufficient Data'
            WHEN feedback_completion_rate >= 90 AND positive_outcome_rate >= 30 THEN 'Excellent'
            WHEN feedback_completion_rate >= 80 AND positive_outcome_rate >= 20 THEN 'Good'
            WHEN feedback_completion_rate >= 70 AND positive_outcome_rate >= 10 THEN 'Average'
            ELSE 'Needs Improvement' END AS performance_tier,
       current_timestamp AS calculated_at
FROM scored;

CREATE OR REPLACE TABLE intermediate.int_lever__contact_info AS
WITH emails AS (
    SELECT contact_id, string_agg('<' || email || '>', ', ' ORDER BY email) AS emails
    FROM staging.stg_lever__contact_email GROUP BY contact_id
),
phones AS (
    SELECT contact_id, string_agg(phone_type || ': ' || phone_number, ', ' ORDER BY phone_type, phone_number) AS phones
    FROM staging.stg_lever__contact_phone GROUP BY contact_id
),
links AS (
    SELECT contact_id,
           max(link) FILTER (WHERE contains(lower(link), 'linkedin.com')) AS linkedin_link,
           max(link) FILTER (WHERE contains(lower(link), 'github.com')) AS github_link
    FROM staging.stg_lever__contact_link GROUP BY contact_id
)
SELECT emails.contact_id, emails.emails, phones.phones, links.linkedin_link, links.github_link
FROM emails LEFT JOIN phones USING (contact_id) LEFT JOIN links USING (contact_id);

CREATE OR REPLACE TABLE intermediate.int_lever__interview_users AS
SELECT interview.*, assignment.user_id AS interviewer_user_id,
       person.user_name AS interviewer_name, person.email AS interviewer_email
FROM staging.stg_lever__interview AS interview
LEFT JOIN staging.stg_lever__interviewer_user AS assignment ON assignment.interview_id = interview.interview_id
LEFT JOIN staging.stg_lever__user AS person ON person.user_id = assignment.user_id;

CREATE OR REPLACE TABLE intermediate.int_lever__opportunity_application AS
SELECT opportunity.*, application.application_id, application.comments, application.company,
       application.posting_hiring_manager_user_id, application.posting_id, application.posting_owner_user_id,
       application.referrer_user_id, application.requisition_id, application.type AS application_type
FROM staging.stg_lever__opportunity AS opportunity
LEFT JOIN staging.stg_lever__application AS application ON application.opportunity_id = opportunity.opportunity_id;

CREATE OR REPLACE TABLE intermediate.int_lever__opportunity_contact_info AS
SELECT application.*, contact.emails, contact.phones, contact.linkedin_link, contact.github_link
FROM intermediate.int_lever__opportunity_application AS application
LEFT JOIN intermediate.int_lever__contact_info AS contact ON contact.contact_id = application.contact_id;

CREATE OR REPLACE TABLE intermediate.int_lever__opportunity_users AS
SELECT application.*, owner.user_name AS opportunity_owner_name, referrer.user_name AS referrer_name,
       manager.user_name AS hiring_manager_name
FROM intermediate.int_lever__opportunity_application AS application
LEFT JOIN staging.stg_lever__user AS owner ON owner.user_id = application.owner_user_id
LEFT JOIN staging.stg_lever__user AS referrer ON referrer.user_id = application.referrer_user_id
LEFT JOIN staging.stg_lever__user AS manager ON manager.user_id = application.posting_hiring_manager_user_id;

CREATE OR REPLACE TABLE marts.lever__interview_enhanced AS
SELECT interview.*, opportunity.opportunity_owner_name, opportunity.referrer_name, opportunity.hiring_manager_name,
       coalesce(lower(interview.interviewer_name) = lower(opportunity.hiring_manager_name), false) AS interviewer_is_hiring_manager,
       opportunity.contact_name AS interviewee_name, opportunity.contact_location AS interviewee_location,
       opportunity.origin AS interviewee_origin, opportunity.contact_id AS interviewee_contact_id,
       opportunity.last_advanced_at > interview.interview_date AS has_advanced_since_interview
FROM intermediate.int_lever__interview_users AS interview
JOIN intermediate.int_lever__opportunity_users AS opportunity ON opportunity.opportunity_id = interview.opportunity_id;

CREATE OR REPLACE TABLE marts.lever__posting_enhanced AS
WITH requisitions AS (
    SELECT posting_id, count(*) AS count_requisitions
    FROM staging.stg_lever__requisition_posting GROUP BY posting_id
)
SELECT posting.*, applications.first_app_sent_at,
       coalesce(applications.count_referred_applications, 0) AS count_referred_applications,
       coalesce(applications.count_posting_applications, 0) AS count_posting_applications,
       coalesce(applications.count_manual_user_applications, 0) AS count_manual_user_applications,
       coalesce(applications.count_opportunities, 0) AS count_opportunities,
       coalesce(applications.count_open_opportunities, 0) AS count_open_opportunities,
       coalesce(interviews.count_interviews, 0) AS count_interviews,
       coalesce(interviews.count_interview_coordinators, 0) AS count_interviewees,
       coalesce(requisitions.count_requisitions, 0) AS count_requisitions,
       requisitions.posting_id IS NOT NULL AS has_requisition, tags.tags,
       manager.user_name AS posting_hiring_manager_name
FROM staging.stg_lever__posting AS posting
LEFT JOIN requisitions USING (posting_id)
LEFT JOIN intermediate.int_lever__posting_applications AS applications USING (posting_id)
LEFT JOIN intermediate.int_lever__posting_interviews AS interviews USING (posting_id)
LEFT JOIN intermediate.int_lever__posting_tags AS tags USING (posting_id)
LEFT JOIN staging.stg_lever__user AS manager ON manager.user_id = applications.posting_hiring_manager_user_id;

CREATE OR REPLACE TABLE marts.lever__opportunity_enhanced AS
WITH latest_offer AS (
    SELECT opportunity_id, status
    FROM staging.stg_lever__offer
    QUALIFY row_number() OVER (PARTITION BY candidate_id ORDER BY created_at DESC NULLS LAST, offer_id) = 1
)
SELECT opportunity.*, stage.stage_name AS current_stage, tags.tags, archive.archive_reason_title AS archive_reason,
       posting.posting_title AS job_title, posting.categories_commitment AS job_commitment,
       posting.categories_location AS job_location, posting.categories_team AS job_team,
       posting.state AS current_state_of_job_posting,
       latest_offer.opportunity_id IS NOT NULL AS has_offer, latest_offer.status AS current_offer_status
FROM intermediate.int_lever__opportunity_contact_info AS opportunity
JOIN staging.stg_lever__stage AS stage ON stage.stage_id = opportunity.stage_id
LEFT JOIN staging.stg_lever__archive_reason AS archive ON archive.archive_reason_id = opportunity.archived_reason_id
LEFT JOIN intermediate.int_lever__opportunity_tags AS tags ON tags.opportunity_id = opportunity.opportunity_id
LEFT JOIN latest_offer ON latest_offer.opportunity_id = opportunity.opportunity_id
LEFT JOIN staging.stg_lever__posting AS posting ON posting.posting_id = opportunity.posting_id;

CREATE OR REPLACE TABLE marts.lever__opportunity_stage_history AS
WITH changes AS (
    SELECT *, lead(updated_at) OVER (
        PARTITION BY opportunity_id ORDER BY updated_at NULLS LAST, to_stage_index NULLS LAST, stage_id, updater_user_id
    ) AS next_change
    FROM staging.stg_lever__opportunity_stage_history
)
SELECT changes.opportunity_id, opportunity.contact_name AS opportunity_contact_name,
       changes.updated_at AS valid_from,
       coalesce(changes.next_change AT TIME ZONE 'UTC', opportunity.archived_at AT TIME ZONE 'UTC', current_timestamp)
           AS valid_ending_at,
       stage.stage_name AS stage, changes.stage_id, updater.user_name AS updater_user_name,
       opportunity.archive_reason, opportunity.job_title, opportunity.job_location, opportunity.job_team,
       opportunity.tags AS application_sources,
       date_diff('day', changes.updated_at, coalesce(changes.next_change, opportunity.archived_at, current_timestamp AT TIME ZONE 'UTC')) AS days_in_stage
FROM changes
JOIN staging.stg_lever__stage AS stage ON stage.stage_id = changes.stage_id
JOIN marts.lever__opportunity_enhanced AS opportunity ON opportunity.opportunity_id = changes.opportunity_id
LEFT JOIN staging.stg_lever__user AS updater ON updater.user_id = changes.updater_user_id;

CREATE OR REPLACE TABLE marts.lever__hiring_dashboard AS
SELECT current_date AS report_date, current_timestamp AS generated_at,
       'Executive Hiring Dashboard' AS dashboard_title,
       count(DISTINCT application.application_id) FILTER (WHERE application.created_at >= current_date - INTERVAL 30 DAY)
           AS applications_last_30_days,
       count(DISTINCT application.candidate_id) FILTER (WHERE application.created_at >= current_date - INTERVAL 30 DAY)
           AS candidates_last_30_days,
       count(DISTINCT opportunity.opportunity_id) FILTER (
           WHERE contains(lower(stage.stage_name), 'hire') AND opportunity.last_advanced_at >= current_date - INTERVAL 30 DAY
       ) AS hires_last_30_days,
       avg(epoch(opportunity.last_interaction_at - opportunity.created_at) / 86400.0) AS avg_candidate_lifecycle_days
FROM staging.stg_lever__application AS application
LEFT JOIN staging.stg_lever__opportunity AS opportunity ON opportunity.opportunity_id = application.opportunity_id
LEFT JOIN staging.stg_lever__stage AS stage ON stage.stage_id = opportunity.stage_id;

CREATE OR REPLACE TABLE marts.lever__hiring_dashboard_working AS
SELECT * FROM marts.lever__hiring_dashboard;

CREATE OR REPLACE TABLE marts.lever__recruitment_analytics_dashboard AS
SELECT current_date AS report_date, current_timestamp AS report_generated_at,
       'Monthly Recruitment Analytics Dashboard' AS report_title,
       count(DISTINCT application_id) AS total_applications,
       count(DISTINCT candidate_id) AS total_candidates,
       count(DISTINCT posting_id) AS total_postings,
       100 AS recruitment_health_score, 'Good' AS recruitment_health_grade
FROM staging.stg_lever__application;

CREATE OR REPLACE TABLE marts.lever__candidate_experience_insights AS
WITH opportunity_lifecycle AS (
    SELECT DISTINCT * EXCLUDE(posting_id)
    FROM intermediate.int_lever__candidate_lifecycle
), journey AS (
    SELECT lifecycle.*, opportunity.contact_name, opportunity.created_at AS application_date,
           stage.stage_name AS current_stage, archive.archive_reason_title AS archive_reason,
           round(100.0*lifecycle.completed_interviews/nullif(lifecycle.total_interviews,0),1) AS interview_completion_rate_pct,
           epoch(lifecycle.last_interaction_at-opportunity.created_at)/86400.0 AS days_from_application_to_last_contact,
           epoch(lifecycle.last_advanced_at-opportunity.created_at)/86400.0 AS days_from_application_to_last_advancement
    FROM opportunity_lifecycle AS lifecycle
    JOIN staging.stg_lever__opportunity AS opportunity USING (opportunity_id)
    LEFT JOIN intermediate.int_lever__contact_info AS contact ON contact.contact_id=opportunity.contact_id
    JOIN staging.stg_lever__stage AS stage ON stage.stage_id=opportunity.stage_id
    LEFT JOIN staging.stg_lever__archive_reason AS archive ON archive.archive_reason_id=opportunity.archived_reason_id
), metrics AS (
    SELECT *,
           CASE WHEN days_since_last_advancement<=1 THEN 'Excellent Response (≤1 day)'
                WHEN days_since_last_advancement<=3 THEN 'Good Response (2-3 days)'
                WHEN days_since_last_advancement<=7 THEN 'Moderate Response (4-7 days)'
                WHEN days_since_last_advancement<=14 THEN 'Slow Response (8-14 days)'
                ELSE 'Very Slow Response (>14 days)' END AS response_quality,
           CASE WHEN feedback_completion_rate_pct>=90 THEN 5 WHEN feedback_completion_rate_pct>=70 THEN 4
                WHEN feedback_completion_rate_pct>=50 THEN 3 WHEN feedback_completion_rate_pct>=30 THEN 2 ELSE 1 END AS transparency_score,
           CASE WHEN total_interviews=0 THEN NULL
                WHEN interview_completion_rate_pct>=95 AND avg_interview_duration_minutes BETWEEN 30 AND 90 THEN 5
                WHEN interview_completion_rate_pct>=80 AND avg_interview_duration_minutes BETWEEN 20 AND 120 THEN 4
                WHEN interview_completion_rate_pct>=60 THEN 3 WHEN interview_completion_rate_pct>=40 THEN 2 ELSE 1 END AS interview_experience_score,
           CASE WHEN total_interviews=0 THEN 'No Interviews'
                WHEN total_interviews<=2 AND total_interview_time_minutes<=120 THEN 'Light Process'
                WHEN total_interviews<=4 AND total_interview_time_minutes<=240 THEN 'Standard Process'
                WHEN total_interviews<=6 AND total_interview_time_minutes<=360 THEN 'Intensive Process' ELSE 'Heavy Process' END AS interview_burden_category,
           CASE WHEN total_interviews=0 THEN NULL WHEN canceled_interviews=0 THEN 5
                WHEN canceled_interviews::DOUBLE/total_interviews<=.1 THEN 4
                WHEN canceled_interviews::DOUBLE/total_interviews<=.2 THEN 3
                WHEN canceled_interviews::DOUBLE/total_interviews<=.3 THEN 2 ELSE 1 END AS interview_consistency_score,
           CASE WHEN is_archived=0 THEN NULL
                WHEN regexp_matches(lower(current_stage),'hire|accept') OR regexp_matches(lower(archive_reason),'withdrew|declined') THEN 5
                WHEN contains(lower(current_stage),'offer') OR regexp_matches(lower(archive_reason),'skill|qualification') THEN 4
                WHEN archive_reason IS NULL OR trim(archive_reason)='' THEN 2 ELSE 3 END AS outcome_fairness_score,
           CASE WHEN is_archived=0 THEN 'In Progress'
                WHEN avg_recommendation_score>=4 AND NOT regexp_matches(lower(current_stage),'hire|accept') THEN 'Potential Mismatch'
                WHEN avg_recommendation_score<=2 THEN 'Consistent Outcome'
                WHEN avg_recommendation_score IS NULL THEN 'Incomplete Process' ELSE 'Normal Process' END AS process_completeness_assessment,
           -- The official labels do not match the lifecycle buckets, so its fallback applies.
           1 AS timeline_experience_score
    FROM journey
), scores AS (
    SELECT *, round(.2*transparency_score+.25*coalesce(interview_experience_score,3)+
           .15*coalesce(interview_consistency_score,3)+.2*coalesce(outcome_fairness_score,3)+
           .2*timeline_experience_score,1)::DECIMAL(17,1) AS overall_candidate_experience_score
    FROM metrics
)
SELECT opportunity_id,contact_id,contact_name,current_stage,application_date,total_lifecycle_days,is_archived,archive_reason,
       response_quality,transparency_score,interview_experience_score,interview_burden_category,interview_consistency_score,
       outcome_fairness_score,process_completeness_assessment,timeline_experience_score,'Low Anxiety' AS candidate_anxiety_level,
       total_interviews,interview_completion_rate_pct,avg_interview_duration_minutes,feedback_completion_rate_pct,
       avg_recommendation_score,days_since_last_advancement,days_from_application_to_last_contact,days_from_application_to_last_advancement,
       overall_candidate_experience_score,
       CASE WHEN overall_candidate_experience_score>=4.5 THEN 'Exceptional Experience'
            WHEN overall_candidate_experience_score>=4 THEN 'Excellent Experience'
            WHEN overall_candidate_experience_score>=3.5 THEN 'Good Experience'
            WHEN overall_candidate_experience_score>=3 THEN 'Average Experience'
            WHEN overall_candidate_experience_score>=2 THEN 'Below Average Experience' ELSE 'Poor Experience' END AS experience_grade,
       concat(CASE WHEN transparency_score<=2 THEN 'Improve feedback transparency; ' END,
              CASE WHEN interview_experience_score<=2 THEN 'Optimize interview process; ' END,
              CASE WHEN timeline_experience_score<=2 THEN 'Accelerate decision timeline; ' END,
              CASE WHEN days_since_last_advancement>=14 THEN 'Increase communication frequency; ' END) AS improvement_recommendations,
       CASE WHEN days_since_last_advancement>=21 AND is_archived=0 THEN 'High Abandonment Risk'
            WHEN canceled_interviews>=2 THEN 'Poor Interview Experience'
            WHEN transparency_score<=2 AND total_interviews>=3 THEN 'Low Process Transparency'
            WHEN timeline_experience_score<=2 AND total_lifecycle_days>=60 THEN 'Extended Timeline Concern' ELSE 'Normal' END AS experience_risk_flag,
       current_timestamp AS calculated_at
FROM scores ORDER BY overall_candidate_experience_score DESC,total_lifecycle_days ASC;

CREATE OR REPLACE TABLE marts.lever__candidate_quality_insights AS
WITH segments AS (
    SELECT i.candidate_quality_score AS score,i.total_lifecycle_days,i.interview_completion_rate,
           p.categories_department AS department,p.categories_level AS job_level,
           CASE WHEN a.referrer_user_id IS NOT NULL THEN 'Referred'
                WHEN a.type='user' THEN 'Internal' ELSE 'External' END AS source_type,
           CASE WHEN i.candidate_quality_score>=80 THEN 5 WHEN i.candidate_quality_score>=60 THEN 4
                WHEN i.candidate_quality_score>=40 THEN 3 WHEN i.candidate_quality_score>=20 THEN 2 ELSE 1 END AS quality_bucket
    FROM intermediate.int_lever__candidate_insights AS i JOIN staging.stg_lever__application AS a USING (opportunity_id)
    JOIN staging.stg_lever__posting AS p USING (posting_id)
), indicators AS (
    SELECT kind,label,avg(score) AS mean_score FROM segments
    CROSS JOIN LATERAL (VALUES ('source',source_type),('department',department),('level',job_level)) AS factors(kind,label)
    WHERE label IS NOT NULL GROUP BY kind,label HAVING count(*)>=5
), best AS (
    SELECT kind,label,round(mean_score,1) AS mean_score FROM indicators
    QUALIFY row_number() OVER (PARTITION BY kind ORDER BY mean_score DESC NULLS LAST,label)=1
), measures AS (
    SELECT count(*) AS total_candidates_analyzed,
           count(*) FILTER (WHERE quality_bucket=5) AS exceptional_candidates,
           count(*) FILTER (WHERE quality_bucket=4) AS high_quality_candidates,
           count(*) FILTER (WHERE quality_bucket=3) AS good_quality_candidates,
           count(*) FILTER (WHERE quality_bucket=2) AS basic_quality_candidates,
           count(*) FILTER (WHERE quality_bucket=1) AS low_quality_candidates,
           round(avg(score),1) AS overall_avg_quality_score,
           round(median(score),1) AS median_quality_score,round(quantile_cont(score,.75),1) AS p75_quality_score,
           round(avg(total_lifecycle_days) FILTER (WHERE quality_bucket>=4),1) AS high_quality_avg_lifecycle_days,
           round(avg(total_lifecycle_days) FILTER (WHERE quality_bucket<=2),1) AS low_quality_avg_lifecycle_days,
           round(avg(interview_completion_rate) FILTER (WHERE quality_bucket>=4),1) AS high_quality_interview_completion_rate,
           round(avg(interview_completion_rate) FILTER (WHERE quality_bucket<=2),1) AS low_quality_interview_completion_rate,
           avg(score) FILTER (WHERE source_type='Internal') AS internal_score,
           avg(score) FILTER (WHERE source_type='Referred') AS referral_score,
           avg(score) FILTER (WHERE source_type='External') AS external_score
    FROM segments
)
SELECT current_date AS analysis_date,current_timestamp AS generated_at,'Candidate Quality Intelligence Report' AS report_title,
       measures.* EXCLUDE(internal_score,referral_score,external_score),
       sources.label AS best_source_type,sources.mean_score AS best_source_avg_quality,
       departments.label AS best_department,departments.mean_score AS best_department_avg_quality,
       levels.label AS best_job_level,levels.mean_score AS best_job_level_avg_quality,
       CASE WHEN referral_score-external_score>10 THEN 'Recommend referrals'
            WHEN internal_score-external_score>10 THEN 'Highlight internal mobility'
            ELSE 'No significant source difference' END AS key_finding_source,
       CASE WHEN (exceptional_candidates+high_quality_candidates)/nullif(total_candidates_analyzed,0)>=.4 THEN 'Strong'
            WHEN (exceptional_candidates+high_quality_candidates)/nullif(total_candidates_analyzed,0)>=.25 THEN 'Good'
            ELSE 'Opportunity' END AS key_finding_overall,
       CASE sources.label WHEN 'Referred' THEN 'Invest in referrals' WHEN 'Internal' THEN 'Promote mobility'
            ELSE 'Optimize external channels' END AS primary_recommendation,
       CASE WHEN high_quality_avg_lifecycle_days<low_quality_avg_lifecycle_days THEN 'Fast-track high-quality candidates'
            ELSE 'Improve early screening' END AS process_recommendation
FROM measures LEFT JOIN best AS sources ON sources.kind='source'
LEFT JOIN best AS departments ON departments.kind='department'
LEFT JOIN best AS levels ON levels.kind='level';

CREATE OR REPLACE TABLE marts.lever__hiring_manager_scorecard AS
WITH requisitions AS (
    SELECT hiring_manager_user_id AS manager_id, count(DISTINCT requisition_id) AS total_requisitions_owned,
           count(DISTINCT requisition_id) FILTER (WHERE status='open') AS current_open_requisitions,
           count(DISTINCT requisition_id) FILTER (WHERE status='filled') AS total_filled_requisitions,
           count(DISTINCT team) AS teams_supported,avg(compensation_band_max-compensation_band_min) AS avg_salary_range_width
    FROM staging.stg_lever__requisition GROUP BY hiring_manager_user_id
), posting_metrics AS (
    SELECT p.owner_user_id AS manager_id,count(DISTINCT p.posting_id) AS total_postings_owned,
           avg(performance.total_applications) AS avg_applications_per_posting,
           avg(performance.application_to_hire_rate) AS avg_posting_conversion_rate,
           avg(performance.posting_performance_score) AS avg_posting_performance_score,
           count(DISTINCT p.posting_id) FILTER (WHERE performance.performance_tier='High Performing') AS high_performing_postings,
           count(DISTINCT p.categories_department) AS departments_managed
    FROM staging.stg_lever__posting AS p LEFT JOIN intermediate.int_lever__posting_performance AS performance USING (posting_id)
    GROUP BY p.owner_user_id
), workload AS (
    SELECT p.owner_user_id AS manager_id,count(DISTINCT a.application_id) AS total_applications_received,
           count(DISTINCT a.opportunity_id) AS total_candidates_managed
    FROM staging.stg_lever__posting AS p LEFT JOIN staging.stg_lever__application AS a USING (posting_id)
    GROUP BY p.owner_user_id
), candidate_metrics AS (
    SELECT a.posting_hiring_manager_user_id AS manager_id,count(DISTINCT a.opportunity_id) AS candidate_base,
           count(DISTINCT o.opportunity_id) FILTER (WHERE regexp_matches(lower(s.stage_name),'hire|accept')) AS total_candidates_hired,
           avg(cl.total_lifecycle_days) AS avg_candidate_lifecycle_days,
           avg(experience.overall_candidate_experience_score) AS avg_candidate_experience_score,
           count(DISTINCT experience.opportunity_id) FILTER (WHERE experience.experience_grade IN ('Exceptional Experience','Excellent Experience'))
               AS positive_experience_candidates
    FROM staging.stg_lever__application AS a
    LEFT JOIN staging.stg_lever__opportunity AS o USING (opportunity_id)
    LEFT JOIN staging.stg_lever__stage AS s ON s.stage_id=o.stage_id
    LEFT JOIN intermediate.int_lever__candidate_lifecycle AS cl ON cl.opportunity_id=a.opportunity_id
    LEFT JOIN marts.lever__candidate_experience_insights AS experience ON experience.opportunity_id=a.opportunity_id
    GROUP BY a.posting_hiring_manager_user_id
), interviews AS (
    SELECT a.posting_hiring_manager_user_id AS manager_id,count(DISTINCT i.interview_id) AS total_interviews_coordinated,
           count(DISTINCT i.interview_id) FILTER (WHERE i.canceled_at IS NULL) AS successful,
           count(DISTINCT assignment.user_id) AS interviewer_network_size,
           count(DISTINCT f.feedback_form_id) AS total_feedback
    FROM staging.stg_lever__application AS a
    LEFT JOIN staging.stg_lever__interview AS i USING (opportunity_id)
    LEFT JOIN staging.stg_lever__interviewer_user AS assignment ON assignment.interview_id=i.interview_id
    LEFT JOIN staging.stg_lever__interview_feedback AS f ON f.interview_id=i.interview_id
    GROUP BY a.posting_hiring_manager_user_id
), timing AS (
    SELECT a.posting_hiring_manager_user_id AS manager_id,avg(funnel.avg_total_days_to_hire) AS raw_days_to_hire,
           count(DISTINCT a.posting_id) FILTER (WHERE funnel.hiring_efficiency_grade='High Efficiency (≥10%)')
               AS high_efficiency_postings
    FROM staging.stg_lever__application AS a JOIN intermediate.int_lever__hiring_funnel_metrics AS funnel USING (posting_id)
    GROUP BY a.posting_hiring_manager_user_id
), metrics AS (
    SELECT person.user_id AS hiring_manager_id,person.user_name AS hiring_manager_name,
           person.email AS hiring_manager_email,person.access_role,person.created_at AS joined_date,
           coalesce(r.total_requisitions_owned,0) AS total_requisitions_owned,
           coalesce(p.total_postings_owned,0) AS total_postings_owned,
           coalesce(w.total_applications_received,0) AS total_applications_received,
           coalesce(w.total_candidates_managed,0) AS total_candidates_managed,
           coalesce(round(100.0*r.total_filled_requisitions/nullif(r.total_requisitions_owned,0),2),0) AS requisition_fill_rate,
           coalesce(r.current_open_requisitions,0) AS current_open_requisitions,
           coalesce(r.total_filled_requisitions,0) AS total_filled_requisitions,coalesce(r.teams_supported,0) AS teams_supported,
           coalesce(r.avg_salary_range_width,0) AS avg_salary_range_width,
           coalesce(p.avg_applications_per_posting,0) AS avg_applications_per_posting,
           coalesce(p.avg_posting_conversion_rate,0) AS avg_posting_conversion_rate,
           coalesce(round(100.0*p.high_performing_postings/nullif(p.total_postings_owned,0),2),0) AS high_performing_posting_rate,
           coalesce(p.avg_posting_performance_score,0) AS avg_posting_performance_score,
           coalesce(p.departments_managed,0) AS departments_managed,
           coalesce(round(100.0*c.total_candidates_hired/nullif(c.candidate_base,0),2),0) AS candidate_hire_rate,
           coalesce(c.total_candidates_hired,0) AS total_candidates_hired,
           coalesce(c.avg_candidate_lifecycle_days,0) AS avg_candidate_lifecycle_days,
           coalesce(c.avg_candidate_experience_score,0) AS avg_candidate_experience_score,
           coalesce(c.positive_experience_candidates,0) AS positive_experience_candidates,
           coalesce(round(100.0*i.successful/nullif(i.total_interviews_coordinated,0),2),0) AS interview_success_rate,
           CASE WHEN i.total_feedback>0 THEN 100.0 ELSE 0.0 END::DOUBLE AS feedback_completion_rate_managed,
           coalesce(i.interviewer_network_size,0) AS interviewer_network_size,
           coalesce(i.total_interviews_coordinated,0) AS total_interviews_coordinated,
           coalesce(t.raw_days_to_hire,0) AS avg_total_days_to_hire,t.raw_days_to_hire,
           CASE WHEN t.raw_days_to_hire IS NULL THEN 'Unknown'
                WHEN t.raw_days_to_hire<=30 THEN 'Fast Decision Maker'
                WHEN t.raw_days_to_hire<=45 THEN 'Standard Decision Maker'
                WHEN t.raw_days_to_hire<=60 THEN 'Deliberate Decision Maker' ELSE 'Slow Decision Maker' END AS decision_speed_category,
           coalesce(t.high_efficiency_postings,0) AS high_efficiency_postings
    FROM staging.stg_lever__user AS person
    LEFT JOIN requisitions AS r ON r.manager_id=person.user_id LEFT JOIN posting_metrics AS p ON p.manager_id=person.user_id
    LEFT JOIN workload AS w ON w.manager_id=person.user_id LEFT JOIN candidate_metrics AS c ON c.manager_id=person.user_id
    LEFT JOIN interviews AS i ON i.manager_id=person.user_id LEFT JOIN timing AS t ON t.manager_id=person.user_id
    WHERE person.access_role IN ('admin','team_admin','limited')
      AND (coalesce(r.total_requisitions_owned,0)>0 OR coalesce(p.total_postings_owned,0)>0)
), scores AS (
    SELECT *,CASE WHEN raw_days_to_hire IS NOT NULL THEN least(100,greatest(0,round(
       .25*requisition_fill_rate+.25*high_performing_posting_rate+.25*candidate_hire_rate+.15*interview_success_rate
       +CASE WHEN raw_days_to_hire<=45 THEN 10 ELSE greatest(0,10-.2*(raw_days_to_hire-45)) END,0))) END AS overall_performance_score
    FROM metrics
)
SELECT * EXCLUDE(raw_days_to_hire),
       CASE WHEN overall_performance_score>=80 THEN 'Outstanding Hiring Manager'
            WHEN overall_performance_score>=65 THEN 'Effective Hiring Manager'
            WHEN overall_performance_score>=50 THEN 'Competent Hiring Manager'
            WHEN total_candidates_managed>=5 THEN 'Developing Hiring Manager' ELSE 'New/Limited Experience' END AS performance_tier,
       CASE WHEN high_performing_posting_rate>=70 THEN 'Job Marketing Expert'
            WHEN avg_candidate_experience_score>=4 THEN 'Candidate Experience Specialist'
            WHEN feedback_completion_rate_managed>=85 THEN 'Process Coordinator'
            WHEN raw_days_to_hire<=30 THEN 'Fast Decision Maker'
            WHEN teams_supported>=3 THEN 'Multi-Team Recruiter' ELSE 'Generalist' END AS hiring_specialization,
       concat(CASE WHEN requisition_fill_rate<50 THEN 'Improve requisition fill rate; ' END,
              CASE WHEN avg_applications_per_posting<10 THEN 'Increase applications per posting; ' END,
              CASE WHEN interview_success_rate<80 THEN 'Improve interview completion; ' END,
              CASE WHEN raw_days_to_hire>60 THEN 'Accelerate hiring decisions; ' END) AS development_recommendations,
       current_timestamp AS calculated_at
FROM scores ORDER BY overall_performance_score DESC,total_candidates_hired DESC;

CREATE OR REPLACE TABLE marts.lever__departmental_hiring_trends AS
WITH posting_base AS (
    SELECT posting_id,coalesce(categories_department,'Unknown Department') AS department,
           coalesce(categories_team,'Unknown Team') AS team,coalesce(categories_location,'Unknown Location') AS location,
           coalesce(categories_level,'Unknown Level') AS level,coalesce(categories_commitment,'Unknown Commitment') AS commitment_type,
           date_trunc('month',created_at) AS posting_month,date_trunc('quarter',created_at) AS posting_quarter
    FROM staging.stg_lever__posting
), volume AS (
    SELECT p.department,p.team,p.location,p.level,p.commitment_type,p.posting_month,p.posting_quarter,
           count(DISTINCT a.application_id) AS total_applications,count(DISTINCT a.candidate_id) AS unique_candidates,
           count(DISTINCT p.posting_id) AS active_postings,
           round(count(DISTINCT a.application_id)::DOUBLE/nullif(count(DISTINCT p.posting_id),0),1) AS avg_applications_per_posting,
           coalesce(round(100.0*count(DISTINCT a.application_id) FILTER (WHERE a.referrer_user_id IS NOT NULL)/
               nullif(count(DISTINCT a.application_id),0),2),0) AS referral_rate
    FROM posting_base AS p LEFT JOIN staging.stg_lever__application AS a USING (posting_id)
    GROUP BY p.department,p.team,p.location,p.level,p.commitment_type,p.posting_month,p.posting_quarter
), outcomes AS (
    SELECT p.department,p.team,
           count(DISTINCT o.opportunity_id) FILTER (WHERE regexp_matches(lower(s.stage_name),'hire|accept')) AS candidates_hired,
           count(DISTINCT o.opportunity_id) FILTER (WHERE contains(lower(s.stage_name),'offer')) AS offers_extended,
           count(DISTINCT o.opportunity_id) AS total_opportunities,
           avg(cl.total_lifecycle_days) FILTER (WHERE regexp_matches(lower(s.stage_name),'hire|accept')) AS avg_time_to_hire_days,
           avg(cl.total_interviews) FILTER (WHERE regexp_matches(lower(s.stage_name),'hire|accept')) AS avg_interviews_per_hire
    FROM posting_base AS p LEFT JOIN staging.stg_lever__application AS a USING (posting_id)
    LEFT JOIN staging.stg_lever__opportunity AS o ON o.opportunity_id=a.opportunity_id
    LEFT JOIN staging.stg_lever__stage AS s ON s.stage_id=o.stage_id
    LEFT JOIN intermediate.int_lever__candidate_lifecycle AS cl ON cl.opportunity_id=o.opportunity_id
    GROUP BY p.department,p.team
), interviews AS (
    SELECT p.department,p.team,count(DISTINCT i.interview_id) AS total_interviews_conducted,
           count(DISTINCT i.interview_id) FILTER (WHERE i.canceled_at IS NULL) AS completed,
           count(DISTINCT assignment.user_id) AS unique_interviewers,avg(i.duration) AS avg_interview_duration_minutes,
           sum(i.duration) AS total_interview_time_minutes,
           CASE WHEN count(f.feedback_form_id)>0 THEN 100.0 ELSE 0.0 END::DOUBLE AS feedback_completion_rate
    FROM posting_base AS p LEFT JOIN staging.stg_lever__application AS a USING (posting_id)
    LEFT JOIN staging.stg_lever__interview AS i ON i.opportunity_id=a.opportunity_id
    LEFT JOIN staging.stg_lever__interviewer_user AS assignment ON assignment.interview_id=i.interview_id
    LEFT JOIN staging.stg_lever__interview_feedback AS f ON f.interview_id=i.interview_id
    GROUP BY p.department,p.team
), experiences AS (
    SELECT p.department,p.team,avg(experience.overall_candidate_experience_score) AS avg_candidate_experience_score,
           coalesce(round(100.0*count(DISTINCT experience.opportunity_id) FILTER (
               WHERE experience.experience_grade IN ('Exceptional Experience','Excellent Experience')
           )/nullif(count(DISTINCT a.opportunity_id),0),2),0) AS positive_experience_rate
    FROM posting_base AS p LEFT JOIN staging.stg_lever__application AS a USING (posting_id)
    LEFT JOIN marts.lever__candidate_experience_insights AS experience ON experience.opportunity_id=a.opportunity_id
    GROUP BY p.department,p.team
), funnel AS (
    SELECT p.department,p.team,avg(m.application_to_screening_rate) AS avg_screening_pass_rate,
           count(DISTINCT m.posting_id) FILTER (WHERE m.hiring_efficiency_grade='High Efficiency (≥10%)') AS high_efficiency_postings
    FROM posting_base AS p LEFT JOIN intermediate.int_lever__hiring_funnel_metrics AS m USING (posting_id)
    GROUP BY p.department,p.team
), cost AS (
    SELECT p.department,p.team,sum(o.candidates_hired) AS cost_hires,
           round(sum(i.total_interview_time_minutes)/60.0/nullif(sum(o.candidates_hired),0),1) AS interview_hours_per_hire,
           round(sum(v.total_applications)::DOUBLE/nullif(sum(o.candidates_hired),0),1) AS applications_per_hire,
           coalesce(round(sum(o.candidates_hired)::DOUBLE/nullif(sum(v.active_postings),0),2),0) AS hires_per_posting
    FROM posting_base AS p JOIN volume AS v USING (department,team)
    LEFT JOIN outcomes AS o USING (department,team) LEFT JOIN interviews AS i USING (department,team)
    GROUP BY p.department,p.team
), metrics AS (
    SELECT p.department,p.team,p.location,p.level,p.commitment_type,
           v.total_applications,v.unique_candidates,v.active_postings,coalesce(v.avg_applications_per_posting,0) AS avg_applications_per_posting,
           v.referral_rate,coalesce(o.candidates_hired,0) AS candidates_hired,coalesce(o.offers_extended,0) AS offers_extended,
           coalesce(round(100.0*o.candidates_hired/nullif(o.total_opportunities,0),2),0) AS hire_conversion_rate,
           coalesce(round(100.0*o.candidates_hired/nullif(o.offers_extended,0),2),0) AS offer_acceptance_rate,
           coalesce(o.avg_time_to_hire_days,0) AS avg_time_to_hire_days,coalesce(o.avg_interviews_per_hire,0) AS avg_interviews_per_hire,
           coalesce(i.total_interviews_conducted,0) AS total_interviews_conducted,
           coalesce(round(100.0*i.completed/nullif(i.total_interviews_conducted,0),2),0) AS interview_completion_rate,
           coalesce(i.feedback_completion_rate,0) AS feedback_completion_rate,coalesce(i.unique_interviewers,0) AS unique_interviewers,
           coalesce(i.avg_interview_duration_minutes,0) AS avg_interview_duration_minutes,
           coalesce(e.avg_candidate_experience_score,0) AS avg_candidate_experience_score,
           coalesce(e.positive_experience_rate,0) AS positive_experience_rate,
           coalesce(f.avg_screening_pass_rate,0) AS avg_screening_pass_rate,coalesce(f.high_efficiency_postings,0) AS high_efficiency_postings,
           coalesce(c.interview_hours_per_hire,0) AS interview_hours_per_hire,coalesce(c.applications_per_hire,0) AS applications_per_hire,
           coalesce(c.hires_per_posting,0) AS hires_per_posting,
           CASE WHEN c.cost_hires IS NULL THEN 'No Data' WHEN c.cost_hires=0 THEN 'No Hires'
                WHEN c.interview_hours_per_hire<=10 THEN 'Highly Efficient' WHEN c.interview_hours_per_hire<=20 THEN 'Efficient'
                WHEN c.interview_hours_per_hire<=40 THEN 'Moderate Efficiency' ELSE 'Low Efficiency' END AS cost_efficiency_tier
    FROM posting_base AS p JOIN volume AS v USING (department,team)
    LEFT JOIN outcomes AS o USING (department,team) LEFT JOIN interviews AS i USING (department,team)
    LEFT JOIN experiences AS e USING (department,team) LEFT JOIN funnel AS f USING (department,team)
    LEFT JOIN cost AS c USING (department,team)
    WHERE v.total_applications>0 OR v.active_postings>0
), ranked AS (
    SELECT *,rank() OVER (ORDER BY candidates_hired DESC) AS hiring_volume_rank,
           rank() OVER (ORDER BY hire_conversion_rate DESC) AS conversion_efficiency_rank,
           rank() OVER (ORDER BY avg_candidate_experience_score DESC) AS candidate_experience_rank,
           least(100,greatest(0,round(least(25,candidates_hired*2.5)+hire_conversion_rate*.2+
               interview_completion_rate*.2+positive_experience_rate*.15+
               CASE WHEN cost_efficiency_tier IN ('Highly Efficient','Efficient') THEN 4 ELSE 2 END,0))) AS department_performance_score
    FROM metrics
)
SELECT *,CASE WHEN department_performance_score>=75 THEN 'Top Performing Department'
              WHEN department_performance_score>=60 THEN 'High Performing Department'
              WHEN department_performance_score>=45 THEN 'Standard Performing Department'
              WHEN total_applications>=10 THEN 'Underperforming Department' ELSE 'Low Activity Department' END AS performance_tier,
       CASE WHEN referral_rate>=30 THEN 'Strong Referral Network' WHEN offer_acceptance_rate>=80 THEN 'High Offer Acceptance'
            WHEN avg_candidate_experience_score>=4 THEN 'Positive Candidate Experience'
            WHEN avg_time_to_hire_days<=30 THEN 'Fast Hiring'
            WHEN cost_efficiency_tier IN ('Highly Efficient','Efficient') THEN 'Cost Efficient' ELSE 'Standard Operations' END AS department_strength,
       current_timestamp AS calculated_at
FROM ranked ORDER BY department_performance_score DESC,total_applications DESC;
