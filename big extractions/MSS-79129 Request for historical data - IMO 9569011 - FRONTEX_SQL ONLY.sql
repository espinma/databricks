-- Databricks notebook source
-- DBTITLE 1,Introduction
-- MAGIC %md
-- MAGIC The purpose of this notebook is to show how a SQL notebook can be used in the Databricks environment to perform data analysis on a certain data archive. The notebook contains in each cell below examples of the most common used ways and features to perform basic data analysis using SQL syntax. 
-- MAGIC This notebook assumes that the user has already looked at the Quickstart Tutorial of Databricks, and is familiar with using the notebooks in Databricks.

-- COMMAND ----------

SELECT * FROM canonic_position WHERE shipParticulars_ids_imo = '9569011' AND timestamp BETWEEN '2017-11-19T00:00:00.000+0000' AND '2017-12-05T23:59:59.000+0000' order by timestamp asc

-- COMMAND ----------

SELECT * FROM canonic_position WHERE shipParticulars_ids_imo = '9569011' AND timestamp BETWEEN '2017-12-06T00:00:00.000+0000' AND '2017-12-21T23:59:59.000+0000' order by timestamp asc
