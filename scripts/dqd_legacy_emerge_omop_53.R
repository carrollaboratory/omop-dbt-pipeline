
# eMERGE legacy notes -----------------------------------------------------
# eMERGE legacy tables, not including vocabulary tables.
#'CARE_SITE',
#'OBSERVATION',
#'CONDITION_OCCURENCE',
#'MEASUREMENT',
#'PERSON',
#'PROCEDURE_OCCURRENCE',
#'SPECIMEN'

# R imports ---------------------------------------------------------------

if(!require("duckdb")) {install.packages("duckdb")}
if(!require("DataQualityDashboard")) {remotes::install_github("OHDSI/DataQualityDashboard")}
if(!require("Achilles")) {remotes::install_github("OHDSI/Achilles")}
library(tidyverse) 
library(DatabaseConnector)


# Copy and store a db stored in the terra workspace ---------------------
# IMPORTANT: To refresh, delete the ~/{db} if existing.
if(!file.exists("~/dbt.duckdb_legacy_emerge")) {
  system2("gcloud", c("storage","cp","$WORKSPACE_BUCKET/dbt.duckdb_legacy_emerge", "~/"))
}
  

# Connect to local db -----------------------------------------------------
connectionDetails <- DatabaseConnector::createConnectionDetails(
    dbms="duckdb",
    server = "~/dbt.duckdb_legacy_emerge"
  )

# Open the active connection
con <- connect(connectionDetails)


# Configurations to run the dqd -------------------------------------------
cdmDatabaseSchema <- "main_gwas" # the fully qualified database schema name of the CDM
resultsDatabaseSchema <- "results_schema" # the fully qualified database schema name of the results schema (that you can write to)
vocabDatabaseSchema <- "main_omop"
cdmSourceName <- "omop5.3" # a human readable name for your CDM source. Used for the output data.
cdmVersion <- "5.3" # the CDM version you are targeting. Currently supports 5.2, 5.3, and 5.3

numThreads <- 1 
sqlOnly <- FALSE # set to TRUE if you just want to get the SQL scripts and not actually run the queries

outputFolder <- "output/"
outputFile <- "legacy_emerge_results.json"
jsonFilePath <- "~/output/omop5.3/legacy_emerge_results2.json"

verboseMode <- TRUE # set to FALSE if you don't want the logs to be printed to the console
writeToTable <- TRUE # set to FALSE if you want to skip writing to a SQL table in the results schema
writeTableName <- "dqdashboard_results"

checkLevels <- c("TABLE", "FIELD", "CONCEPT")

tablesToExclude <- c('OBSERVATION_PERIOD',
                     'VISIT_DETAIL',
                     'DEATH',
                     'NOTE',
                     'NOTE_NLP',
                     'SPECIMEN',
                     'FACT_RELATIONSHIP',
                     'LOCATION',
                     'PROVIDER',
                     'PAYER_PLAN_PERIOD',
                     'COST',
                     'DRUG_ERA',
                     'DOSE_ERA',
                     'CONDITION_ERA',
                     'EPISODE',
                     'EPISODE_EVENT',
                     'METADATA',
                     'CONCEPT',
                     'VOCABULARY',
                     'DOMAIN',
                     'CONCEPT_CLASS',
                     'CONCEPT_RELATIONSHIP',
                     'RELATIONSHIP',
                     'CONCEPT_SYNONYM',
                     'CONCEPT_ANCESTOR',
                     'SOURCE_TO_CONCEPT_MAP',
                     'DRUG_STRENGTH',
                     'COHORT',
                     'COHORT_DEFINITION',
                     'CDM_SOURCE',
                     'VISIT_OCCURRENCE',
                     'DRUG_EXPOSURE',
                     'DEVICE_EXPOSURE'
                     )


# Run the DQD using the variables set above. ------------------------------

DataQualityDashboard::executeDqChecks(connectionDetails = connectionDetails,
                                      cdmDatabaseSchema = cdmDatabaseSchema,
                                      resultsDatabaseSchema = resultsDatabaseSchema,
                                      vocabDatabaseSchema = vocabDatabaseSchema,
                                      cdmSourceName = cdmSourceName,
                                      cdmVersion = cdmVersion,
                                      numThreads = numThreads,
                                      sqlOnly = sqlOnly,
                                      outputFolder = outputFolder,
                                      outputFile = outputFile,
                                      verboseMode = verboseMode,
                                      writeToTable = writeToTable,
                                      checkLevels = checkLevels,
                                      tablesToExclude = tablesToExclude)

# Open the shiny output ---------------------------------------------------
ParallelLogger::launchLogViewer(logFileName = file.path(outputFolder, cdmSourceName,
                                                        sprintf("log_DqDashboard_%s.txt", cdmSourceName)))


# Push files to the workspace bucket --------------------------------------


if(file.exists("~/legacy_emerge/dqd_legacy_emerge.R")) {
  system2("gcloud", c("storage","cp","~/legacy_emerge/", "$WORKSPACE_BUCKET/legacy_emerge_validation/omop5.3"))
}

