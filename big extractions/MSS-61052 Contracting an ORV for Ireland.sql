-- Databricks notebook source
-- DBTITLE 1,Introduction
-- MAGIC %md
-- MAGIC The purpose of this notebook is to show how a SQL notebook can be used in the Databricks environment to perform data analysis on a certain data archive. The notebook contains in each cell below examples of the most common used ways and features to perform basic data analysis using SQL syntax. 
-- MAGIC This notebook assumes that the user has already looked at the Quickstart Tutorial of Databricks, and is familiar with using the notebooks in Databricks.

-- COMMAND ----------

SELECT shipParticulars_ids_mmsi, to_date(`timestamp`,'d-M-y') FROM canonic_position WHERE position_latitude BETWEEN 51 AND 55 AND position_longitude BETWEEN -11 AND -5 AND to_date('26-10-2021','d-M-y')<to_date(`timestamp`,'d-M-y') GROUP BY shipParticulars_ids_mmsi, to_date(`timestamp`,'d-M-y')

-- COMMAND ----------

SELECT shipParticulars_ids_mmsi, COUNT(1) FROM (SELECT shipParticulars_ids_mmsi, to_date(`timestamp`,'d-M-y') FROM canonic_position WHERE position_latitude BETWEEN 51 AND 55 AND position_longitude BETWEEN -11 AND -5 AND to_date(`timestamp`,'d-M-y')>to_date('27-10-2020','d-M-y') AND to_date(`timestamp`,'d-M-y')<to_date('28-10-2021','d-M-y') GROUP BY shipParticulars_ids_mmsi, to_date(`timestamp`,'d-M-y')) GROUP BY shipParticulars_ids_mmsi

-- COMMAND ----------

SELECT shipParticulars_ids_mmsi, position_latitude, to_date(`timestamp`,'d-M-y') FROM canonic_position WHERE shipParticulars_ids_mmsi = 235114028 AND to_date('31-10-2021','d-M-y')<to_date(`timestamp`,'d-M-y') GROUP BY shipParticulars_ids_mmsi, to_date(`timestamp`,'d-M-y')

-- COMMAND ----------

-- DBTITLE 1,Checking the structure of the data to analyse
-- The tables names of the available data to analyse can be found in the left bar by clicking on the "Data" icon
-- NOTE: in order to show the tables there needs to be at least one cluster running in Databricks
DESCRIBE TABLE canonic_position;

-- COMMAND ----------

-- DBTITLE 1,Looking at some sample data
SELECT shipParticulars_flagState='LU'FROM canonic_position TABLESAMPLE (20 ROWS)

-- COMMAND ----------

-- DBTITLE 1,Creating widgets to input query parameters
-- Widgets can be used to input data that can be referenced in the SQL commands (similar to variables). This is not mandatory to use, and is shown here only as example.
-- It is normally useful in cases where you have repetitive executions of SQL queries by simply changing some parameters. To change the input parameters values it is enough to modify the values in the widget panel and when the SQL queries are re-executed the variable value will be taken from the widget. It is even possible to configure on the widget configuration to run the whole notebook each time that a new value is input in the widget panel.
-- NOTE: It is advisable to pin the widget panel, so that there is no need to scroll up to modify the input parameters.
CREATE WIDGET TEXT inYear DEFAULT "2020";
-- this is the week of the year that you want to process
CREATE WIDGET TEXT inWeek DEFAULT "45";
-- coordinates of the rectagular area in decimal degree
CREATE WIDGET TEXT fromLat DEFAULT "30";
CREATE WIDGET TEXT toLat DEFAULT "40"; 
CREATE WIDGET TEXT fromLon DEFAULT "120"; 
CREATE WIDGET TEXT toLon DEFAULT "130"; 

-- COMMAND ----------

-- DBTITLE 1,Remove widgets from the notebook
-- MAGIC %python
-- MAGIC # Removes one specific widget
-- MAGIC dbutils.widgets.remove("inWeek")
-- MAGIC # Removes all widgets
-- MAGIC dbutils.widgets.removeAll()

-- COMMAND ----------

-- DBTITLE 1,Ship Ids for which only Ship-AIS positions exist
-- example returning the query results in a table (default behaviour)
SELECT shipParticulars_ids_imdate, count(*) FROM canonic_position WHERE source = 'Ship-AIS' AND year = getArgument("inYear") AND week = getArgument("inWeek") AND position_latitude BETWEEN getArgument("fromLat") AND getArgument("toLat") AND position_longitude BETWEEN getArgument("fromLon") and getArgument("toLon") AND shipParticulars_ids_imdate NOT IN (SELECT DISTINCT(shipParticulars_ids_imdate) FROM canonic_position WHERE source = 'Sat-AIS' AND year = getArgument("inYear") AND week = getArgument("inWeek") AND position_latitude BETWEEN getArgument("fromLat") AND getArgument("toLat") AND position_longitude BETWEEN getArgument("fromLon") and getArgument("toLon") ) GROUP BY shipParticulars_ids_imdate ORDER BY count(*) DESC;

-- COMMAND ----------

-- DBTITLE 1,Number of positions per source type
-- Example of a bar plot
-- To change the plot type select a new option from the dropdown list at the bottom of the chart. Click on Plot Options to configure the plot
-- To view the data as a table click on the table icon next to the chart icon, and to download data as CSV file click on download icon next to the Plot Options. 
SELECT source, count(*) FROM canonic_position WHERE year = getArgument("inYear") AND week = getArgument("inWeek") AND position_latitude BETWEEN getArgument("fromLat") AND getArgument("toLat") AND position_longitude BETWEEN getArgument("fromLon") and getArgument("toLon") GROUP BY source;

-- COMMAND ----------

-- DBTITLE 1,Statistics of vessel types for which only Ship-AIS positions exist
-- example of a pie chart
SELECT DISTINCT shipParticulars_ids_imdate, shipParticulars_shipType FROM canonic_position WHERE source = 'Ship-AIS' AND year = getArgument("inYear") AND week = getArgument("inWeek") AND position_latitude BETWEEN getArgument("fromLat") AND getArgument("toLat") AND position_longitude BETWEEN getArgument("fromLon") and getArgument("toLon") AND shipParticulars_ids_imdate NOT IN (SELECT DISTINCT(shipParticulars_ids_imdate) FROM canonic_position WHERE source = 'Sat-AIS' AND year = getArgument("inYear") AND week = getArgument("inWeek") AND position_latitude BETWEEN getArgument("fromLat") AND getArgument("toLat") AND position_longitude BETWEEN getArgument("fromLon") and getArgument("toLon") );

-- COMMAND ----------

-- DBTITLE 1,Statistics on source and navigational status for the vessels in query
-- example of pivot table
SELECT source, position_navigationalStatus, count(*) FROM canonic_position WHERE year = getArgument("inYear") AND week = getArgument("inWeek") AND position_latitude BETWEEN getArgument("fromLat") AND getArgument("toLat") AND position_longitude BETWEEN getArgument("fromLon") and getArgument("toLon") GROUP BY source, position_navigationalStatus;

-- COMMAND ----------

-- DBTITLE 1,Statistics on Ships Flags and sources for the vessels in query
-- example of area plot
SELECT shipParticulars_flagState, source, count(*) FROM canonic_position WHERE year = getArgument("inYear") AND week = getArgument("inWeek") AND position_latitude BETWEEN getArgument("fromLat") AND getArgument("toLat") AND position_longitude BETWEEN getArgument("fromLon") and getArgument("toLon") GROUP BY shipParticulars_flagState, source;
