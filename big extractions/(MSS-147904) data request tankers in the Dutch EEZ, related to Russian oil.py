# Databricks notebook source
# MAGIC %sql
# MAGIC DESCRIBE TABLE hpims_prod.`ship-track_silver`.Canonic_position;

# COMMAND ----------

# DBTITLE 1,Set Inputs
# Date Filters
startDate = "2024-04-01T00:00:00"
endDate = "2025-07-31T23:59:00"

# Column Filters
columnFilters = "messageType,class;source,messageType;timestamp,Timestamp;countryOfOrigin,OrigID;original_messageType,AISType;shipParticulars_ids_mmsi,MMSI;position_latitude,Lat;position_longitude,Lon;position_sog,SOG;position_cog,COG;original_navigationalStatus,NavStatus;year;week;shipParticulars_thetisDescription"

# Set GeoJson string
geoJsonString = """{
  "type": "FeatureCollection",
  "features": [
    {
      "type": "Feature",
      "geometry": {
        "type": "Polygon",
        "coordinates": [
          [
            [3.094887839615912, 51.54573680933495],
            [6.333733325100805, 53.73854213104125],
            [5.012997835146891, 54.98878686644257],
            [3.430760649112365, 55.78960288932308],
            [2.787241826058391, 54.35600651196485],
            [3.182652394791912, 52.64601864033113],
            [2.556623207448605, 51.90677118714255],
            [2.563031006506067, 51.86574846811545],
            [3.094887839615912, 51.54573680933495]
          ]
        ]
      },
      "properties": {
        "name": "NL_Simplified_ZEE",
        "tessellate": true
      }
    }
  ]
}"""

# COMMAND ----------

# DBTITLE 1,Validate Inputs
import datetime

formatDateInput = "%Y-%m-%dT%H:%M:%S"
startDateToExport = datetime.datetime.min
endDateToExport = datetime.datetime.max

if bool(startDate.strip()):
  startDateToExport = datetime.datetime.strptime(startDate.strip(), formatDateInput) 

if bool(endDate.strip()):
  endDateToExport = datetime.datetime.strptime(endDate.strip(), formatDateInput)

if (startDateToExport > endDateToExport):
  raise RuntimeError("Start date must be inferior to end date.")

# COMMAND ----------

# DBTITLE 1,Display Polygon
import folium
import json

try:
  if geoJsonString:
    f = folium.Figure(height=400)
    m1 = folium.Map(zoom_start=10).add_to(f)
    m1.add_child(folium.LatLngPopup())
    
    try:
      json_data = json.loads(geoJsonString)
      layer = folium.GeoJson(json_data).add_to(m1)
      m1.fit_bounds(layer.get_bounds())
      display(m1)
    except json.JSONDecodeError as e:
      print("Error decoding JSON data:", e)
  else:
    print("geoJsonString is empty.")
except Exception as ex:
  print("An error occurred:", ex)

# COMMAND ----------

from pyspark.sql.functions import col, date_format, row_number
from pyspark.sql.window import Window

# Read the canonic_position table
df = spark.read.table("hpims_prod.`ship-track_silver`.canonic_position")

# Filter the DataFrame based on the date range
filtered_df = df.filter(
    (col("timestamp") >= startDateToExport) & 
    (col("timestamp") <= endDateToExport)
)

# Extract the week part and get unique MMSI per week
windowSpec = Window.partitionBy("year", "week", "shipParticulars_ids_mmsi").orderBy("timestamp")

unique_mmsi_per_week = filtered_df.withColumn("row_number", row_number().over(windowSpec)) \
    .filter(col("row_number") == 1) \
    .select(
        col("messageType").alias("class"),
        col("source").alias("messageType"),
        col("timestamp").alias("Timestamp"),
        col("countryOfOrigin").alias("OrigID"),
        col("original_messageType").alias("AISType"),
        col("shipParticulars_ids_mmsi").alias("MMSI"),
        col("position_latitude").alias("Lat"),
        col("position_longitude").alias("Lon"),
        col("position_sog").alias("SOG"),
        col("position_cog").alias("COG"),
        col("original_navigationalStatus").alias("NavStatus"),
        col("year").alias("year"),
        col("week").alias("week"),
    )

display(unique_mmsi_per_week)

# COMMAND ----------

# DBTITLE 1,Write DataFrame to CSV
# Define the output path for the CSV files
output_path = "/dbfs/path/to/output/directory/unique_mmsi_per_day"

# Write the DataFrame to a directory with multiple CSV files
unique_mmsi_per_day.write.option("header", "true").csv(output_path)

# COMMAND ----------

# MAGIC %pip install databricks-cli
