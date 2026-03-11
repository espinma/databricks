-- Databricks notebook source
-- DBTITLE 1,Introduction
-- MAGIC %md
-- MAGIC The purpose of this notebook is to show how a SQL notebook can be used in the Databricks environment to perform data analysis on a certain data archive. The notebook contains in each cell below examples of the most common used ways and features to perform basic data analysis using SQL syntax. 
-- MAGIC This notebook assumes that the user has already looked at the Quickstart Tutorial of Databricks, and is familiar with using the notebooks in Databricks.

-- COMMAND ----------

SELECT * FROM raw_ais WHERE mmsi = '224000000' AND timestamp BETWEEN '2022-08-09T23:59:00.000+0000' AND '2022-08-11T23:59:00.000+0000'

-- COMMAND ----------

SELECT * FROM canonic_position WHERE shipParticulars_ids_mmsi in (314582000,241259000,636017855,636020977,636022285,272027300,272977000,577556000) AND timestamp BETWEEN '2022-08-09T23:59:00.000+0000' AND '2022-08-11T23:59:00.000+0000'
