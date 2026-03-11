-- Databricks notebook source
-- DBTITLE 1,Instructions
-- MAGIC %md
-- MAGIC The purpose of this notebook is to produce 2 excel tables for the Ukraine report to be done every morning.
-- MAGIC
-- MAGIC 1. Click "Run All"
-- MAGIC 2. Once the commands are finished, download results from both cells. If on any of the cells preview only shows first 1000 records, run that cell again.
-- MAGIC
-- MAGIC
-- MAGIC Further Instructions P:\Maritime Support Services Operations\24 - Impact of developments in Ukraine\All ships from databricks 

-- COMMAND ----------

-- DBTITLE 1,Cell 1 - All vessels in AOI for the last 24 hour
SELECT shipParticulars_ids_mmsi as ids_mmsi, shipParticulars_ids_imo as ids_imo, shipParticulars_name as name, shipParticulars_callSign as callSign, shipParticulars_flagState as flagState, shipParticulars_shipType as shipType,shipParticulars_thetisCode as thetisCode, shipParticulars_dimensions_beam as dimensions_beam, shipParticulars_dimensions_lengthOverall as dimensions_lengthOverall FROM canonic_position where timestamp >= NOW() - INTERVAL 24 HOUR AND (position_latitude BETWEEN 43.5 AND 47.5) AND (position_longitude BETWEEN 30 AND 40) GROUP BY ids_mmsi, ids_imo, name, callSign, flagState, shipType, thetisCode, dimensions_beam, dimensions_lengthOverall

-- COMMAND ----------

-- DBTITLE 1,Cell 2 - All vessels in Black sea for the last 24 hour
SELECT shipParticulars_ids_mmsi as ids_mmsi, shipParticulars_ids_imo as ids_imo, shipParticulars_name as name, shipParticulars_callSign as callSign, shipParticulars_flagState as flagState, shipParticulars_shipType as shipType,shipParticulars_thetisCode as thetisCode, shipParticulars_dimensions_beam as dimensions_beam, shipParticulars_dimensions_lengthOverall as dimensions_lengthOverall FROM canonic_position where timestamp >= NOW() - INTERVAL 24 HOUR AND (position_latitude BETWEEN 41.25 AND 47.5) AND (position_longitude BETWEEN 27 AND 42) GROUP BY ids_mmsi, ids_imo, name, callSign, flagState, shipType, thetisCode, dimensions_beam, dimensions_lengthOverall

-- COMMAND ----------

-- DBTITLE 1,Cell 3 - All vessels in AOI for the selected period
SELECT shipParticulars_ids_mmsi as ids_mmsi, shipParticulars_ids_imo as ids_imo, shipParticulars_name as name, shipParticulars_callSign as callSign, shipParticulars_flagState as flagState, shipParticulars_shipType as shipType,shipParticulars_thetisCode as thetisCode, shipParticulars_dimensions_beam as dimensions_beam, shipParticulars_dimensions_lengthOverall as dimensions_lengthOverall FROM canonic_position where (timestamp BETWEEN '2023-07-31T07:00:00.000+0000' AND '2023-08-01T07:00:00.000+0000') AND (position_latitude BETWEEN 43.5 AND 47.5) AND (position_longitude BETWEEN 30 AND 40) GROUP BY ids_mmsi, ids_imo, name, callSign, flagState, shipType, thetisCode, dimensions_beam, dimensions_lengthOverall

-- COMMAND ----------

-- DBTITLE 1,Cell 4 - All vessels in Black sea for the selected period
SELECT shipParticulars_ids_mmsi as ids_mmsi, shipParticulars_ids_imo as ids_imo, shipParticulars_name as name, shipParticulars_callSign as callSign, shipParticulars_flagState as flagState, shipParticulars_shipType as shipType,shipParticulars_thetisCode as thetisCode, shipParticulars_dimensions_beam as dimensions_beam, shipParticulars_dimensions_lengthOverall as dimensions_lengthOverall FROM canonic_position where (timestamp BETWEEN '2023-08-01T07:00:00.000+0000' AND '2023-08-02T07:00:00.000+0000') AND (position_latitude BETWEEN 41.25 AND 47.5) AND (position_longitude BETWEEN 27 AND 42) GROUP BY ids_mmsi, ids_imo, name, callSign, flagState, shipType, thetisCode, dimensions_beam, dimensions_lengthOverall
