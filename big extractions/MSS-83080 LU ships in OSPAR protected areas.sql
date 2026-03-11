-- Databricks notebook source
-- DBTITLE 1,Instructions
-- MAGIC %md
-- MAGIC The purpose of this notebook is to select the vessels that passed over the following period and protected areas. This notebook considers only areas with 4 vertices. Areas with >4 vertices need to be extacted configuring LTS
-- MAGIC export template.
-- MAGIC
-- MAGIC

-- COMMAND ----------

-- DBTITLE 1,Milne Seamount Complex Marine Protected Area
SELECT DISTINCT ids_mmsi, name FROM (SELECT timestamp, position_latitude, position_longitude, shipParticulars_ids_mmsi as ids_mmsi, shipParticulars_ids_imo as ids_imo, shipParticulars_name as name, shipParticulars_callSign as callSign, shipParticulars_flagState as flagState, shipParticulars_shipType as shipType,shipParticulars_thetisCode as thetisCode, shipParticulars_dimensions_beam as dimensions_beam, shipParticulars_dimensions_lengthOverall as dimensions_lengthOverall FROM canonic_position where (timestamp BETWEEN '2022-10-02T00:00:00.000+0000' AND '2023-10-01T23:59:59.000+0000') AND source='Sat-AIS' AND shipParticulars_flagState='LU'AND (position_latitude BETWEEN 44.30 AND 45.50) AND (position_longitude BETWEEN -41.37 AND -39.17) GROUP BY timestamp, position_latitude, position_longitude, ids_mmsi, ids_imo, name, callSign, flagState, shipType, thetisCode, dimensions_beam, dimensions_lengthOverall)

-- COMMAND ----------

-- DBTITLE 1,Altair Seamount High Seas Marine Protected Area
SELECT DISTINCT ids_mmsi, name FROM (SELECT shipParticulars_ids_mmsi as ids_mmsi, shipParticulars_ids_imo as ids_imo, shipParticulars_name as name, shipParticulars_callSign as callSign, shipParticulars_flagState as flagState, shipParticulars_shipType as shipType,shipParticulars_thetisCode as thetisCode, shipParticulars_dimensions_beam as dimensions_beam, shipParticulars_dimensions_lengthOverall as dimensions_lengthOverall FROM canonic_position where (timestamp BETWEEN '2022-10-02T00:00:00.000+0000' AND '2023-10-01T23:59:59.000+0000') AND source='Sat-AIS' AND shipParticulars_flagState='LU'AND (position_latitude BETWEEN 44.143 AND 44.53) AND (position_longitude BETWEEN -34.77 AND -33.90) GROUP BY ids_mmsi, ids_imo, name, callSign, flagState, shipType, thetisCode, dimensions_beam, dimensions_lengthOverall)

-- COMMAND ----------

-- DBTITLE 1,Antialtair Seamount High Seas Marine Protected Area
SELECT DISTINCT ids_mmsi, name FROM (SELECT shipParticulars_ids_mmsi as ids_mmsi, shipParticulars_ids_imo as ids_imo, shipParticulars_name as name, shipParticulars_callSign as callSign, shipParticulars_flagState as flagState, shipParticulars_shipType as shipType,shipParticulars_thetisCode as thetisCode, shipParticulars_dimensions_beam as dimensions_beam, shipParticulars_dimensions_lengthOverall as dimensions_lengthOverall FROM canonic_position where (timestamp BETWEEN '2021-10-02T00:00:00.000+0000' AND '2022-10-01T23:59:59.000+0000') AND source='Sat-AIS' AND shipParticulars_flagState='LU'AND (position_latitude BETWEEN 43.137 AND 43.60) AND (position_longitude BETWEEN -22.17 AND -22.130) GROUP BY ids_mmsi, ids_imo, name, callSign, flagState, shipType, thetisCode, dimensions_beam, dimensions_lengthOverall)

-- COMMAND ----------

-- DBTITLE 1,Mid-Atlantic Ridge North of the Azores High Seas Marine Protected Area
SELECT DISTINCT ids_mmsi, name FROM (SELECT shipParticulars_ids_mmsi as ids_mmsi, shipParticulars_ids_imo as ids_imo, shipParticulars_name as name, shipParticulars_callSign as callSign, shipParticulars_flagState as flagState, shipParticulars_shipType as shipType,shipParticulars_thetisCode as thetisCode, shipParticulars_dimensions_beam as dimensions_beam, shipParticulars_dimensions_lengthOverall as dimensions_lengthOverall FROM canonic_position where (timestamp BETWEEN '2022-10-02T00:00:00.000+0000' AND '2023-10-01T23:59:59.000+0000') AND source='Sat-AIS' AND shipParticulars_flagState='LU'AND (position_latitude BETWEEN 44.117 AND 43.50) AND (position_longitude BETWEEN -32.50 AND -24.133) GROUP BY ids_mmsi, ids_imo, name, callSign, flagState, shipType, thetisCode, dimensions_beam, dimensions_lengthOverall)

-- COMMAND ----------

-- DBTITLE 1, Create User-Defined Functions to query polygons (ST_Within, ST_Point and ST_GeomFromGeiJSON)
-- MAGIC
-- MAGIC %python
-- MAGIC from pyspark.sql.functions import udf
-- MAGIC from pyspark.sql.types import BooleanType
-- MAGIC
-- MAGIC # Define your custom ST_Within function
-- MAGIC def custom_st_within(geometry1, geometry2):
-- MAGIC     # Implement your spatial logic here
-- MAGIC     # Return True or False based on whether the geometries are within each other
-- MAGIC     pass
-- MAGIC
-- MAGIC # Register the UDF
-- MAGIC spark.udf.register("ST_Within", custom_st_within, BooleanType())
-- MAGIC
-- MAGIC # Now you can use ST_Within in your SQL queries
-- MAGIC
-- MAGIC from pyspark.sql.functions import udf
-- MAGIC from pyspark.sql.types import StringType
-- MAGIC
-- MAGIC # Define the custom ST_Point function
-- MAGIC def custom_st_point(latitude, longitude):
-- MAGIC     # Implement your logic to create a point geometry from latitude and longitude
-- MAGIC     # Return the point geometry in a compatible format (e.g., WKT or GeoJSON)
-- MAGIC     pass
-- MAGIC
-- MAGIC # Register the UDF
-- MAGIC spark.udf.register("ST_Point", custom_st_point, StringType())
-- MAGIC
-- MAGIC # Now you can use ST_Point in your SQL queries
-- MAGIC from pyspark.sql.functions import udf
-- MAGIC from pyspark.sql.types import StringType
-- MAGIC
-- MAGIC # Define the custom ST_GeomFromGeoJSON function
-- MAGIC def custom_st_geom_from_geojson(geojson_str):
-- MAGIC     # Implement your logic to parse the GeoJSON string and create a geometry object
-- MAGIC     # Return the geometry object in a compatible format (e.g., WKT or other supported formats)
-- MAGIC     pass
-- MAGIC
-- MAGIC # Register the UDF
-- MAGIC spark.udf.register("ST_GeomFromGeoJSON", custom_st_geom_from_geojson, StringType())
-- MAGIC
-- MAGIC # Now you can use ST_GeomFromGeoJSON in your SQL queries
-- MAGIC
-- MAGIC

-- COMMAND ----------

-- DBTITLE 1,Josephine test (polygon area)  - not getting any results... :(
SELECT
    shipParticulars_ids_mmsi as ids_mmsi,
    shipParticulars_ids_imo as ids_imo,
    shipParticulars_name as name,
    shipParticulars_callSign as callSign,
    shipParticulars_flagState as flagState,
    shipParticulars_shipType as shipType,
    shipParticulars_thetisCode as thetisCode,
    shipParticulars_dimensions_beam as dimensions_beam,
    shipParticulars_dimensions_lengthOverall as dimensions_lengthOverall
FROM
    canonic_position
WHERE
    (timestamp BETWEEN '2021-10-02T00:00:00.000+0000' AND '2022-10-01T23:59:59.000+0000')
    AND source='Sat-AIS'
    AND shipParticulars_flagState='LU'
    AND ST_Within(
        ST_Point(position_longitude, position_latitude),
        ST_GeomFromGeoJSON('{"type":"FeatureCollection","features":[{"type":"Feature","properties":{},"geometry":{"coordinates":[[[-39.681,53.122],[-37.979,50.996],[-31.998,50.994],[-31.999,46.765],[-39.916,41.911],[-42,44.18],[-42,45.492],[-40.506,46.504],[-41.173,48.762],[-42.001,49.588],[-42,53.118],[-39.681,53.122],[-39.681,53.122]]],"type":"Polygon"}}]}')
    )
GROUP BY
    ids_mmsi, ids_imo, name, callSign, flagState, shipType, thetisCode, dimensions_beam, dimensions_lengthOverall;



-- COMMAND ----------

SELECT
    shipParticulars_ids_mmsi as ids_mmsi,
    shipParticulars_ids_imo as ids_imo,
    shipParticulars_name as name,
    shipParticulars_callSign as callSign,
    shipParticulars_flagState as flagState,
    shipParticulars_shipType as shipType,
    shipParticulars_thetisCode as thetisCode,
    shipParticulars_dimensions_beam as dimensions_beam,
    shipParticulars_dimensions_lengthOverall as dimensions_lengthOverall
FROM
    canonic_position
WHERE
    (timestamp BETWEEN '2021-10-02T00:00:00.000+0000' AND '2022-10-01T23:59:59.000+0000')
    AND source='Sat-AIS'
    AND shipParticulars_flagState='LU'
    AND ST_Within(ST_Point(position_longitude, position_latitude), ST_GeomFromGeoJSON('{"type":"FeatureCollection","features":[{"type":"Feature","properties":{},"geometry":{"coordinates":[[[-39.681,53.122],[-37.979,50.996],[-31.998,50.994],[-31.999,46.765],[-39.916,41.911],[-42,44.18],[-42,45.492],[-40.506,46.504],[-41.173,48.762],[-42.001,49.588],[-42,53.118],[-39.681,53.122],[-39.681,53.122]]],"type":"Polygon"}}]'))
GROUP BY
    ids_mmsi, ids_imo, name, callSign, flagState, shipType, thetisCode, dimensions_beam, dimensions_lengthOverall;

