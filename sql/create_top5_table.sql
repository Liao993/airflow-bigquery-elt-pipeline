CREATE TABLE IF NOT EXISTS `{{ params.project_id }}.{{ params.transform_dataset_id }}.top5GDP_table` AS
SELECT *
FROM `{{ params.source_table }}`
WHERE country IN {{ params.countries }}