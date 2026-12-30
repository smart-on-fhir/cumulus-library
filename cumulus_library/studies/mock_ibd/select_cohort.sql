-- Randomly pick five IBD patients, and up to three of their notes for each kind of event.
--
-- Patients must have a candidate note for all three kinds of event, so that every task has
-- something to find. That favors sicker patients (all five had surgery coded), so do not
-- read any rates from this sample.
--
-- "Random" is the order of a seeded hash, so a rebuild picks the same notes and can reuse
-- cached NLP results. Change both 'ihl-919' seeds to draw a different sample.
CREATE TABLE mock_ibd__cohort AS
WITH candidate_notes AS (
    SELECT DISTINCT
        dx.subject_ref,
        dx.note_ref,
        'condition' AS event_type
    FROM ibd__sample_task_diagnosis AS dx
    UNION ALL
    SELECT DISTINCT
        surg.subject_ref,
        surg.note_ref,
        'procedure' AS event_type
    FROM ibd__sample_task_surgery AS surg
    WHERE surg.tier = 1
    UNION ALL
    SELECT DISTINCT
        rx.subject_ref,
        rx.note_ref,
        'medication' AS event_type
    FROM ibd__sample_task_medication AS rx
    WHERE rx.tier = 1
),

eligible_patients AS (
    SELECT cn.subject_ref
    FROM candidate_notes AS cn
    GROUP BY cn.subject_ref
    HAVING COUNT(DISTINCT cn.event_type) = 3
),

sampled_patients AS (
    SELECT ep.subject_ref
    FROM eligible_patients AS ep
    ORDER BY MD5(TO_UTF8(CONCAT('ihl-919', ep.subject_ref)))
    LIMIT 5
),

ranked_notes AS (
    SELECT
        cn.subject_ref,
        cn.note_ref,
        cn.event_type,
        ROW_NUMBER() OVER (
            PARTITION BY cn.subject_ref, cn.event_type
            ORDER BY MD5(TO_UTF8(CONCAT('ihl-919', cn.note_ref)))
        ) AS note_rank
    FROM candidate_notes AS cn
    INNER JOIN sampled_patients AS sp ON cn.subject_ref = sp.subject_ref
)

-- One row per note. All three tasks read every note, whichever event type selected it.
SELECT
    rn.subject_ref,
    rn.note_ref,
    BOOL_OR(rn.event_type = 'condition') AS selected_for_condition,
    BOOL_OR(rn.event_type = 'procedure') AS selected_for_procedure,
    BOOL_OR(rn.event_type = 'medication') AS selected_for_medication
FROM ranked_notes AS rn
WHERE rn.note_rank <= 3
GROUP BY rn.subject_ref, rn.note_ref
