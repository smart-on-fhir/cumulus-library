CREATE TABLE ibd__llm_treatment_wide AS
SELECT DISTINCT
    nlp.note_ref,
    nlp.encounter_ref,
    nlp.subject_ref,
    'ibd__nlp_treatment_gpt_oss_120b' AS origin,
    nlp.generated_on AS generated_on,
    nlp.task_version AS task_version,
    nlp.system_fingerprint AS system_fingerprint,
    CAST(rx_annotation_ordinal AS bigint) AS rx_annotation_ordinal,
    med.rx_name AS rx_name,
    med.rx_class.rx_class AS rx_class,
    CAST(med.rx_class.spans AS array(array(integer))) AS rx_class_spans,
    med.rx_start_date.rx_start_date AS rx_start_date,
    med.rx_start_date.rx_start_date_precision AS rx_start_date_precision,
    med.rx_start_date.rx_start_timing AS rx_start_timing,
    med.rx_course_event.rx_course_event AS rx_course_event,
    CAST(med.rx_course_event.rx_course_ended_bool AS boolean) AS rx_course_ended_bool,
    med.rx_course_event.rx_stop_date AS rx_stop_date,
    med.rx_course_event.rx_stop_date_precision AS rx_stop_date_precision,
    ade.ade AS ade
FROM
    ibd__nlp_treatment_gpt_oss_120b AS nlp
    CROSS JOIN UNNEST(nlp.result.rx_annotations) WITH ORDINALITY AS t_med(med, rx_annotation_ordinal)
    LEFT JOIN UNNEST(med.rx_adverse_drug_events) AS t_ade(ade) ON TRUE
WHERE
    nlp.task_version IN (8)
