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
SELECT shipParticulars_ids_mmsi as ids_mmsi, shipParticulars_ids_imo as ids_imo, shipParticulars_name as name, shipParticulars_callSign as callSign, shipParticulars_flagState as flagState, shipParticulars_shipType as shipType,shipParticulars_thetisCode as thetisCode, shipParticulars_dimensions_beam as dimensions_beam, shipParticulars_dimensions_lengthOverall as dimensions_lengthOverall FROM canonic_position where LEFT(shipParticulars_ids_mmsi,3) = 273 and shipParticulars_shipType in (313,314,321,322) and timestamp >= NOW() - INTERVAL 24 HOUR) GROUP BY ids_mmsi, ids_imo, name, callSign, flagState, shipType, thetisCode, dimensions_beam, dimensions_lengthOverall

-- COMMAND ----------

SELECT (SELECT COUNT(DISTINCT(shipParticulars_ids_mmsi)) FROM canonic_position where LEFT(shipParticulars_ids_mmsi,3) = 273 and shipParticulars_shipType in (313,314,321,322) and timestamp >= NOW() - INTERVAL 168 HOUR) as last7Days

-- COMMAND ----------

SELECT 
  (SELECT COUNT(DISTINCT(shipParticulars_ids_mmsi)) as last24HRuVessels FROM canonic_position where LEFT(shipParticulars_ids_mmsi,3) = 273 and shipParticulars_shipType in (313,314,321,322) and timestamp < '2022-02-25T00:00:00.000+0000') as beforeWarStart, 
  (SELECT COUNT(DISTINCT(shipParticulars_ids_mmsi)) as last24HRuVessels FROM canonic_position where LEFT(shipParticulars_ids_mmsi,3) = 273 and shipParticulars_shipType in (313,314,321,322) and timestamp BETWEEN '2022-02-25T00:00:00.000+0000' AND '2022-03-03T00:00:00.000+0000') as 1WeekWar,
  (SELECT COUNT(DISTINCT(shipParticulars_ids_mmsi)) as last24HRuVessels FROM canonic_position where LEFT(shipParticulars_ids_mmsi,3) = 273 and shipParticulars_shipType in (313,314,321,322) and timestamp BETWEEN '2022-03-03T00:00:00.000+0000' AND '2022-03-10T00:00:00.000+0000') as 2WeekWar,
  (SELECT COUNT(DISTINCT(shipParticulars_ids_mmsi)) as last24HRuVessels FROM canonic_position where LEFT(shipParticulars_ids_mmsi,3) = 273 and shipParticulars_shipType in (313,314,321,322) and timestamp BETWEEN '2022-03-10T00:00:00.000+0000' AND '2022-03-17T00:00:00.000+0000') as 3WeekWar,
  (SELECT COUNT(DISTINCT(shipParticulars_ids_mmsi)) as last24HRuVessels FROM canonic_position where LEFT(shipParticulars_ids_mmsi,3) = 273 and shipParticulars_shipType in (313,314,321,322) and timestamp BETWEEN '2022-03-17T00:00:00.000+0000' AND '2022-03-24T00:00:00.000+0000') as 4WeekWar, 
  (SELECT COUNT(DISTINCT(shipParticulars_ids_mmsi)) as last24HRuVessels FROM canonic_position where LEFT(shipParticulars_ids_mmsi,3) = 273 and shipParticulars_shipType in (313,314,321,322) and timestamp BETWEEN '2022-03-24T00:00:00.000+0000' AND '2022-03-31T00:00:00.000+0000') as 5WeekWar,  

-- COMMAND ----------

SELECT 
  (SELECT COUNT(DISTINCT(shipParticulars_ids_mmsi)) as last24HRuVessels FROM canonic_position where LEFT(shipParticulars_ids_mmsi,3) = 273 and shipParticulars_shipType in (313,314,321,322) and timestamp BETWEEN '2022-02-04T00:00:00.000+0000' AND '2022-02-11T00:00:00.000+0000') as 3WeekBeforeWarStart, 
  (SELECT COUNT(DISTINCT(shipParticulars_ids_mmsi)) as last24HRuVessels FROM canonic_position where LEFT(shipParticulars_ids_mmsi,3) = 273 and shipParticulars_shipType in (313,314,321,322) and timestamp BETWEEN '2022-02-11T00:00:00.000+0000' AND '2022-02-18T00:00:00.000+0000') as 2WeekBeforeWarStart, 
  (SELECT COUNT(DISTINCT(shipParticulars_ids_mmsi)) as last24HRuVessels FROM canonic_position where LEFT(shipParticulars_ids_mmsi,3) = 273 and shipParticulars_shipType in (313,314,321,322) and timestamp BETWEEN '2022-02-18T00:00:00.000+0000' AND '2022-02-25T00:00:00.000+0000') as 1WeekBeforeWarStart, 
  (SELECT COUNT(DISTINCT(shipParticulars_ids_mmsi)) as last24HRuVessels FROM canonic_position where LEFT(shipParticulars_ids_mmsi,3) = 273 and shipParticulars_shipType in (313,314,321,322) and timestamp BETWEEN '2022-02-25T00:00:00.000+0000' AND '2022-03-03T00:00:00.000+0000') as 1WeekAfterWar,
  (SELECT COUNT(DISTINCT(shipParticulars_ids_mmsi)) as last24HRuVessels FROM canonic_position where LEFT(shipParticulars_ids_mmsi,3) = 273 and shipParticulars_shipType in (313,314,321,322) and timestamp BETWEEN '2022-03-03T00:00:00.000+0000' AND '2022-03-10T00:00:00.000+0000') as 2WeekAfterWar,
  (SELECT COUNT(DISTINCT(shipParticulars_ids_mmsi)) as last24HRuVessels FROM canonic_position where LEFT(shipParticulars_ids_mmsi,3) = 273 and shipParticulars_shipType in (313,314,321,322) and timestamp BETWEEN '2022-03-10T00:00:00.000+0000' AND '2022-03-17T00:00:00.000+0000') as 3WeekAfterWar,
  (SELECT COUNT(DISTINCT(shipParticulars_ids_mmsi)) as last24HRuVessels FROM canonic_position where LEFT(shipParticulars_ids_mmsi,3) = 273 and shipParticulars_shipType in (313,314,321,322) and timestamp BETWEEN '2022-03-17T00:00:00.000+0000' AND '2022-03-24T00:00:00.000+0000') as 4WeekAfterWar, 
  (SELECT COUNT(DISTINCT(shipParticulars_ids_mmsi)) as last24HRuVessels FROM canonic_position where LEFT(shipParticulars_ids_mmsi,3) = 273 and shipParticulars_shipType in (313,314,321,322) and timestamp BETWEEN '2022-03-24T00:00:00.000+0000' AND '2022-03-31T00:00:00.000+0000') as 5WeekAfterWar  

-- COMMAND ----------

SELECT CAST(timestamp AS DATE) as dateDay, 
case(original_shipType) 
  WHEN 'CARGO' then 'CARGO' 
  WHEN 'TANKER' then 'TANKER' 
  WHEN 'PASSENGER' then 'PASSENGER' 
  WHEN 'OTHER' then 'OTHER' 
  ELSE 'NOT CLASIFIED'
END as originalShipType,
  COUNT(DISTINCT(shipParticulars_ids_mmsi)) as numRuTanker FROM canonic_position where LEFT(shipParticulars_ids_mmsi,3) = 273 and timestamp >= NOW() - INTERVAL 90 DAY group by dateDay, originalShipType order by dateDay, originalShipType

-- COMMAND ----------

SELECT CAST(timestamp AS DATE) as dateDay, COUNT(DISTINCT(shipParticulars_ids_mmsi)) as numRuVessels FROM canonic_position where LEFT(shipParticulars_ids_mmsi,3) = 273 and timestamp >= NOW() - INTERVAL 90 DAY group by dateDay order by dateDay

-- COMMAND ----------

SELECT CAST(timestamp AS DATE) as dateDay, COUNT(DISTINCT(shipParticulars_ids_mmsi)) as numRuTanker FROM canonic_position where LEFT(shipParticulars_ids_mmsi,3) = 273 and shipParticulars_shipType in (310,311,313,314,321,322,330,380) and timestamp >= NOW() - INTERVAL 90 DAY group by dateDay order by dateDay  

-- COMMAND ----------

select distinct(original_shipType) FROM canonic_position where timestamp >= NOW() - INTERVAL 10 DAY

-- COMMAND ----------

SELECT CAST(timestamp AS DATE) as dateDay, 
case(original_shipType) 
  WHEN 'CARGO' then 'CARGO' 
  WHEN 'TANKER' then 'TANKER' 
  WHEN 'PASSENGER' then 'PASSENGER' 
  WHEN 'OTHER' then 'OTHER' 
  ELSE 'NOT CLASIFIED'
END as originalShip,
  COUNT(DISTINCT(shipParticulars_ids_mmsi)) as numRuTanker FROM canonic_position where LEFT(shipParticulars_ids_mmsi,3) = 273 and timestamp >= NOW() - INTERVAL 10 DAY group by dateDay, originalShip order by dateDay, originalShip

-- COMMAND ----------

SELECT dateDay, table1.numRuTanker,  FROM 
(SELECT CAST(timestamp AS DATE) as dateDay, COUNT(DISTINCT(shipParticulars_ids_mmsi)) as numRuTanker 
FROM canonic_position 
where LEFT(shipParticulars_ids_mmsi,3) = 273 and shipParticulars_shipType in (310,311,313,314,321,322,330,380) and timestamp >= NOW() - INTERVAL 10 DAY 
group by dateDay order by dateDay) table1, 
(SELECT CAST(timestamp AS DATE) as dateDay2, 
case(original_shipType) 
  WHEN 'CARGO' then 'CARGO' 
  WHEN 'TANKER' then 'TANKER' 
  WHEN 'PASSENGER' then 'PASSENGER' 
  WHEN 'OTHER' then 'OTHER' 
  ELSE 'NOT CLASIFIED'
END as originalShip,
  COUNT(DISTINCT(shipParticulars_ids_mmsi)) as numRuTanker FROM canonic_position where LEFT(shipParticulars_ids_mmsi,3) = 273 and timestamp >= NOW() - INTERVAL 10 DAY group by dateDay2, originalShip order by dateDay2, originalShip) table2 order by dateDay, dateDay2
