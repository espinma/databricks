-- Databricks notebook source
-- DBTITLE 1,Introduction
-- MAGIC %md
-- MAGIC The purpose of this notebook is to show how a SQL notebook can be used in the Databricks environment to perform data analysis on a certain data archive. The notebook contains in each cell below examples of the most common used ways and features to perform basic data analysis using SQL syntax. 
-- MAGIC This notebook assumes that the user has already looked at the Quickstart Tutorial of Databricks, and is familiar with using the notebooks in Databricks.

-- COMMAND ----------

-- DBTITLE 1,Checking the structure of the data to analyse
-- The tables names of the available data to analyse can be found in the left bar by clicking on the "Data" icon
-- NOTE: in order to show the tables there needs to be at least one cluster running in Databricks
DESCRIBE TABLE canonic_position;

-- COMMAND ----------

-- DBTITLE 1,Sample 1 Raw AIS
SELECT timestamp, originator, raw_message, message_id FROM raw_ais WHERE source = 'T-AIS' AND (message_id = '1' OR message_id = '2' OR message_id = '3' OR message_id = '4' OR message_id = '5' OR message_id = '8' OR message_id = '18' OR message_id = '19' OR message_id = '21' OR message_id = '24') AND (originator = 'BEL' OR originator = 'BG' OR originator = 'CY' OR originator = 'DEU' OR originator = 'DNK' OR originator = 'ES' OR originator = 'EST' OR originator = 'FIN' OR originator = 'FR' OR originator = 'FRA' OR originator = 'GR' OR originator = 'HR' OR originator = 'IRL' OR originator = 'ISL' OR originator = 'IT' OR originator = 'LTU' OR originator = 'LVA' OR originator = 'MT' OR originator = 'NLD' OR originator = 'NOR' OR originator = 'POL' OR originator = 'PT' OR originator = 'RO' OR originator = 'SI' OR originator = 'SWE') AND timestamp BETWEEN '2021-12-10T10:00:00.000+0000' AND '2021-12-10T10:02:00.000+0000'order by timestamp asc

-- COMMAND ----------

-- DBTITLE 1,Sample 2 LTS
SELECT timestamp, source, originator, countryOfOrigin, messageType, shipParticulars_ids_mmsi, shipParticulars_ids_csd, shipParticulars_ids_imo, shipParticulars_callSign, shipParticulars_name, shipParticulars_flagState, shipParticulars_shipType, shipParticulars_thetisDescription, shipParticulars_dimensions_beam, shipParticulars_dimensions_lengthOverall, position_latitude, position_longitude, position_sog, position_cog, position_quality_accurate, position_heading, position_rateOfTurn, original_messageType, original_navigationalStatus FROM canonic_position WHERE source = 'T-AIS' AND (original_messageType = '1' OR original_messageType = '2' OR original_messageType = '3' OR original_messageType = '4' OR original_messageType = '5' OR original_messageType = '8' OR original_messageType = '18' OR original_messageType = '19' OR original_messageType = '21' OR original_messageType = '24') AND (countryOfOrigin = 'BE' OR countryOfOrigin = 'BG' OR countryOfOrigin = 'CY' OR countryOfOrigin = 'DE' OR countryOfOrigin = 'DK' OR countryOfOrigin = 'ES' OR countryOfOrigin = 'EE' OR countryOfOrigin = 'FI' OR countryOfOrigin = 'FR' OR countryOfOrigin = 'GR' OR countryOfOrigin = 'HR' OR countryOfOrigin = 'IE' OR countryOfOrigin = 'IS' OR countryOfOrigin = 'IT' OR countryOfOrigin = 'LT' OR countryOfOrigin = 'LV' OR countryOfOrigin = 'MT' OR countryOfOrigin = 'NL' OR countryOfOrigin = 'NO' OR countryOfOrigin = 'PL' OR countryOfOrigin = 'PT' OR countryOfOrigin = 'RO' OR countryOfOrigin = 'SI' OR countryOfOrigin = 'SE') AND timestamp BETWEEN '2021-12-10T10:00:00.000+0000' AND '2021-12-10T10:02:00.000+0000'

-- COMMAND ----------

DESCRIBE TABLE raw_ais;

-- COMMAND ----------

-- DBTITLE 1,raw ais check message 5
SELECT DISTINCT message_id FROM raw_ais WHERE source = 'T-AIS' AND timestamp BETWEEN '2021-01-14T00:00:00.000+0000' AND '2021-01-14T01:00:00.000+0000' AND latitude between 51 and 60 and longitude between 4 and 14 

-- COMMAND ----------

SELECT DISTINCT message_id FROM raw_ais WHERE source = 'T-AIS' AND timestamp BETWEEN '2021-07-10T00:00:00.000+0000' AND '2021-07-10T23:02:00.000+0000' AND originator = 'DNK' AND latitude between 51 and 60 and longitude between 4 and 14 
