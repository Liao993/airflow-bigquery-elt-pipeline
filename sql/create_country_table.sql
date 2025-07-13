CREATE TABLE IF NOT EXISTS `{{ params.project_id }}.{{ params.transform_dataset_id }}.{{ params.country_lower }}_table` AS
SELECT *
FROM `{{ params.source_table }}`
WHERE country = '{{ params.country }}'
