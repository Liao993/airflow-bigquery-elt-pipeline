CREATE OR REPLACE VIEW `{{ params.project_id }}.{{ params.reporting_dataset_id }}.{{ params.country_lower }}_chronic_view` AS
SELECT 
    `Year` AS year, 
    `Country` AS country,
    `Disease Name` AS disease_name, 
    `Disease Category` AS disease_category, 
    `Gender` AS gender, 
    `Age Group` AS age_group, 
    `Prevalence Rate` AS prevalence_rate, 
    `Incidence Rate` AS incidence_rate,
    `Mortality Rate` AS mortality_rate,
    `Recovery Rate` AS recovery_rate
FROM `{{ params.project_id }}.{{ params.transform_dataset_id }}.{{ params.country_lower }}_table`
WHERE `Disease Name` IN (
    "Alzheimer's Disease",
    "Parkinson's Disease",
    "Cancer",
    "Asthma",
    "Diabetes",
    "Hypertension (High Blood Pressure)",
    "HIV/AIDS",
    "Leprosy",
    "Hepatitis"
)
