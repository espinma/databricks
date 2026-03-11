-- Databricks notebook source
SELECT * FROM canonic_position WHERE shipParticulars_ids_mmsi = 246545000 AND (timestamp BETWEEN '2021-06-15T00:00:00.000+0000' AND '2021-06-16T00:00:00.000+0000')

-- COMMAND ----------

SELECT * FROM raw_ais WHERE decodedSuccessfully = true AND mmsi = 246545000 AND (timestamp BETWEEN '2021-06-15T00:00:00.000+0000' AND '2021-06-16T00:00:00.000+0000') AND (source = 'T-AIS' OR source = 'Sat-AIS')

-- COMMAND ----------

Sselect
    my_json_field ->> 'decoded_text',
    my_json_field -> 'transaction' ->> 'id',
    my_json_field -> 'transaction' ->> 'sku'
from my_table;

-- COMMAND ----------

-- DBTITLE 1,Plot of the Speed over ground
SELECT source, timestamp, latitude, longitude, get_json_object(formatted_message, '$.sogDFO.ais_value') FROM raw_ais WHERE year = 2021 AND month = 6 AND day in (15, 16) 
AND mmsi = 246545000 AND message_id in (1,2,3,18,19,27) ORDER BY timestamp;

-- COMMAND ----------

-- DBTITLE 1,Plot of the Ship's True Heading
SELECT source, timestamp, latitude, longitude, get_json_object(formatted_message, '$.trueHeadingDFO.ais_value') FROM raw_ais WHERE year = 2021 AND month = 6 AND day in (15, 16) 
AND mmsi = 246545000 AND message_id in (1,2,3,18,19,27) ORDER BY timestamp;

-- COMMAND ----------

-- DBTITLE 1,Plot of the Course over ground
SELECT source, timestamp, latitude, longitude, get_json_object(formatted_message, '$.cogDFO.ais_value') FROM raw_ais WHERE year = 2021 AND month = 6 AND day in (15, 16) 
AND mmsi = 246545000 AND message_id in (1,2,3,18,19,27) ORDER BY timestamp;
