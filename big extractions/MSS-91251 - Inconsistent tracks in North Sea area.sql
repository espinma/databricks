-- Databricks notebook source
SELECT shipParticulars_ids_mmsi as ids_mmsi, shipParticulars_ids_imo as ids_imo, shipParticulars_name as name, position_latitude as latitude, position_longitude as longitude, countryOfOrigin as Origin, timestamp as position_timestamp, system_timestamp as system_timestamp, created_on as created_on, eventHub_timestamp as eventHub_timestamp 
FROM canonic_position
where source = 'T-AIS' AND timestamp BETWEEN '2023-03-29T01:00:00.000+0000' AND '2023-03-31T23:00:00.000+0000' 
AND position_latitude BETWEEN '51.3' AND '51.9' 
AND position_longitude BETWEEN '2.14' AND '2.7'
