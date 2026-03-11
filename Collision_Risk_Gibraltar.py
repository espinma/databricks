# Databricks notebook source
# MAGIC %sql
# MAGIC DESCRIBE TABLE hpims_prod.`ship-track_silver`.Canonic_position;

# COMMAND ----------

# DBTITLE 1,Set Inputs
# Date Filters
startDate = "2025-01-01T00:00:00"
endDate = "2025-06-31T23:59:00"

# Column Filters
columnFilters = "messageType,class;source,messageType;timestamp,timestamp;original_messageType,AISType;shipParticulars_ids_mmsi,mmsi;position_latitude,Lat;position_longitude,Lon;position_sog,sog;position_cog,cog;shipParticulars_thetisDescription,ship_type"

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
            [-6.0325, 35.776],
            [-5.2787, 35.776],
            [-5.2787, 36.1869],
            [-6.0325, 36.1869],
            [-6.0325, 35.776]
          ]
        ]
      },
      "properties": {
        "name": "GIB_Area",
        "tessellate": true
      }
    }
  ]
}"""

# COMMAND ----------

# DBTITLE 1,# Save the entire DataFrame to a single CSV file (no truncation)
import datetime

startDate = "2025-01-01T00:00:00"
endDate = "2025-06-30T23:59:00"  # Fixed: June 30, not June 31

formatDateInput = "%Y-%m-%dT%H:%M:%S"
startDateToExport = datetime.datetime.min
endDateToExport = datetime.datetime.max

try:
    if bool(startDate.strip()):
        startDateToExport = datetime.datetime.strptime(
            startDate.strip(),
            formatDateInput
        )
except ValueError as e:
    raise ValueError(f"Invalid startDate: {startDate}. Error: {e}")

try:
    if bool(endDate.strip()):
        endDateToExport = datetime.datetime.strptime(
            endDate.strip(),
            formatDateInput
        )
except ValueError as e:
    raise ValueError(f"Invalid endDate: {endDate}. Error: {e}")

if startDateToExport > endDateToExport:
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

# DBTITLE 1,Write DataFrame to CSV
output_path = "dbfs:/FileStore/GIB_mmsi_2025"

(
    unique_mmsi_per_week
    .coalesce(1)
    .write
    .option("header", True)
    .mode("overwrite")
    .csv(output_path)
)

# COMMAND ----------

# DBTITLE 1,List the files to find the actual CSV file name
files = dbutils.fs.ls("dbfs:/FileStore/GIB_mmsi_2025")
display(files)

# COMMAND ----------

# DBTITLE 1,Copy the CSV file to a downloadable location
# Update the directory path to the correct location where the CSV files are stored
directory_path = 'dbfs:/correct/path/to/existing_directory/'

# List the files in the specified directory
files = dbutils.fs.ls("dbfs:/FileStore/GIB_mmsi_2025")

# Filter the CSV file from the list of files
part_file = [f.path for f in files if f.name.endswith(".csv")][0]

# Copy the selected CSV file to a new location
dbutils.fs.cp(part_file, "dbfs:/FileStore/GIB_mmsi_2025_download.csv", True)

# COMMAND ----------

# DBTITLE 1,Download the file from your browser
url = "https://adb-3188218146587934.14.azuredatabricks.net/files/GIB_mmsi_2025_download.csv"
