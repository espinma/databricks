-- Databricks notebook source
-- DBTITLE 1,Final extraction
SELECT formatted_message, day, month, year, source, latitude, longitude, unique_id, message_id, hub_id, mmsi, originator, timestamp, decodedSuccessfully, formatted_message:cogDFO:ais_value AS CourseOverGround_AISvalue, formatted_message:cogDFO:decoded_text AS CourseOverGround_decodedtext, formatted_message:rotDFO:ais_value AS RateOfTurn_AISvalue, formatted_message:rotDFO:decoded_text AS RateOfTurn_decodedtext, formatted_message:sogDFO:ais_value AS SpeedOverGround_AISvalue, formatted_message:sogDFO:decoded_text AS SpeedOverGround_decodedtext, formatted_message:trueHeadingDFO:ais_value AS TrueHeading_AISvalue, formatted_message:trueHeadingDFO:decoded_text AS TrueHeading_decodedtext, formatted_message:navStatusDFO:ais_value AS NavigationalStatus_AISvalue, formatted_message:navStatusDFO:decoded_text AS NavigationalStatus_decodedtext, formatted_message:posAccDFO:ais_value AS PositionAccuracy_AISvalue, formatted_message:posAccDFO:decoded_text AS PositionAccuracy_decodedtext, formatted_message:raimDFO:ais_value AS ReceiverAutonomousIntegrityMonitoring_AISvalue, formatted_message:raimDFO:decoded_text AS ReceiverAutonomousIntegrityMonitoring__decodedtext, formatted_message:repeatDFO:ais_value AS RepeatIndicator_AISvalue, formatted_message:repeatDFO:decoded_text AS RepeatIndicator_decodedtext, formatted_message:specialManIndicatorDFO:ais_value AS SpecialManouvreIndicator_AISvalue, formatted_message:specialManIndicatorDFO:decoded_text AS SpecialManouvreIndicator_decodedtext, formatted_message:message AS Message_ID
 FROM raw_ais WHERE mmsi = '224819000' and year = 2022 AND timestamp BETWEEN '2022-01-25T21:00:00.000+0000'AND '2022-02-15T05:00:00.000+0000'

-- COMMAND ----------

-- DBTITLE 1,Test with less fields
SELECT formatted_message, day, month, year, source, latitude, longitude, unique_id, message_id, hub_id, mmsi, originator, timestamp, decodedSuccessfully, formatted_message:cogDFO:ais_value AS CourseOverGround_AISvalue, formatted_message:cogDFO:decoded_text AS CourseOverGround_decodedtext, formatted_message:rotDFO:ais_value AS RateOfTurn_AISvalue, formatted_message:rotDFO:decoded_text AS RateOfTurn_decodedtext, formatted_message:sogDFO:ais_value AS SpeedOverGround_AISvalue, formatted_message:sogDFO:decoded_text AS SpeedOverGround_decodedtext, formatted_message:trueHeadingDFO:ais_value AS TrueHeading_AISvalue, formatted_message:trueHeadingDFO:decoded_text AS TrueHeading_decodedtext FROM raw_ais WHERE mmsi = '224819000' and year = 2022 AND month = 2 AND timestamp BETWEEN '2022-02-14T00:00:00.000+0000'AND '2022-02-15T04:30:00.000+0000'

-- COMMAND ----------

-- DBTITLE 1,Test with just Sat-AIS
SELECT shipParticulars_ids_mmsi,timestamp, source, originator, countryOfOrigin, messageType, system_timestamp, position_latitude, position_longitude, position_altitude, position_sog, position_cog, position_navigationalStatus, position_geoAreas, position_quality_accurate, position_heading, position_rateOfTurn, original_messageType, original_navigationalStatus
 FROM canonic_position WHERE shipParticulars_ids_mmsi = '224819000' AND source = 'Sat-AIS' and timestamp BETWEEN '2022-02-14T00:00:00.000+0000' AND '2022-02-15T04:30:00.000+0000'

-- COMMAND ----------

-- DBTITLE 1,Test with just VMS
SELECT shipParticulars_ids_mmsi,timestamp, source, originator, countryOfOrigin, messageType, system_timestamp, position_latitude, position_longitude, position_altitude, position_sog, position_cog, position_navigationalStatus, position_geoAreas, position_quality_accurate, position_heading, position_rateOfTurn, original_messageType, original_navigationalStatus
 FROM canonic_position WHERE shipParticulars_ids_mmsi = '224819000' AND source = 'VMS' and timestamp BETWEEN '2022-02-14T00:00:00.000+0000' AND '2022-02-15T04:30:00.000+0000'
