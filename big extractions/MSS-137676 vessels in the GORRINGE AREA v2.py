# Databricks notebook source
# DBTITLE 1,Instruction to define a Polygon and get its GeoJson? 
# MAGIC %md
# MAGIC - Go to https://geoman.io/geojson-editor and follow the instructions in the screenshot below (other tools can be used to generate the GeoJson as long as the GeoJson string input in the "Set Inputs" cell complies with the expected structure of the GeoJson)
# MAGIC <br>
# MAGIC <br>
# MAGIC <img src="files/tables/GeoJsonSelector.png" alt="GeoJsonSelector Image" width="1200px"/>
# MAGIC <br>
# MAGIC <br>
# MAGIC - Open the downloaded JSON and copy its content and paste it to the geoJsonString variable in the "Set Inputs" cell below

# COMMAND ----------

# MAGIC %sql
# MAGIC DESCRIBE TABLE canonic_position;

# COMMAND ----------

# DBTITLE 1,Set Inputs
# Date Filters
# example : startDate = "2021-02-25T14:00:00"
#startDate = "2021-02-25T13:59:59"
startDate = "2021-01-01T00:00:00"
endDate = "2023-12-31T00:00:00"
# Column Filters
# example : columnFilters = "source,mycolumnName;position_latitude"
columnFilters = "messageType,class;source,messageType;timestamp,Timestamp;countryOfOrigin,OrigID;original_messageType,AISType;shipParticulars_ids_mmsi,MMSI;position_latitude,Lat;position_longitude,Lon;position_sog,SOG;position_cog,COG;original_navigationalStatus,NavStatus"

#Set GeoJson string
# example : geoJsonString="""{"type":"FeatureCollection","features":[{"type":"Feature","properties":{"shape":"Polygon","name":"Unnamed Layer","category":"default"},"geometry":{"type":"Polygon","coordinates":[[[-74.007993,40.717635],[-74.009537,40.715229],[-74.005034,40.713279],[-73.995727,40.714287],[-73.995855,40.7177],[-74.002418,40.718285],[-74.007993,40.717635]]]},"id":"01c65511-759e-42b5-8882-700352d4a291"}]}"""
# NOTE: The id of the GeoJson is not used so you can set it as an empty value, but the structure of the GeoJson needs to be maintained

geoJsonString="""{
  "type": "FeatureCollection",
  "features": [
    {
      "type": "Feature",
      "properties": {
        "id": 512,
        "shape": "Polygon"
      },
      "geometry": {
        "type": "Polygon",
        "coordinates": [
          [
            [
              -12.34720800,
              35.86752380
            ],
            [
              -12.30030600,
              36.85415210
            ],
            [
              -10.78412200,
              37.41282590
            ],
            [
              -10.3614000,
              37.14775660
            ],
            [
              -10.30061800,
              36.40609630
            ],
                        [
              -11.54178400,
              35.82664920
            ],
            [
              -12.34720800,
              35.86752380
            ]
          ]
        ]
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
if(geoJsonString != ""):  
  f = folium.Figure(height=400)
  m1 = folium.Map(zoom_start=10).add_to(f)
  m1.add_child(folium.LatLngPopup())
  layer = folium.GeoJson(geoJsonString).add_to(m1)
  m1.fit_bounds(layer.get_bounds())
  display(m1)

# COMMAND ----------

%pip install geojson

# COMMAND ----------

import geojson
from shapely.geometry import Point, Polygon

if geoJsonString != "":
    objGeoJson = geojson.loads(geoJsonString)
    coordinates = objGeoJson.features[0].geometry.coordinates[0]
    polygon = Polygon([tuple(coordinate) for coordinate in coordinates])

display(polygon)

# COMMAND ----------

# DBTITLE 1,Construct Polygon
import geojson
from shapely.geometry import Point, Polygon

# Define geoJsonString with a valid GeoJSON string
geoJsonString = '{"type": "FeatureCollection", "features": [{"type": "Feature", "geometry": {"type": "Polygon", "coordinates": [[[30, 10], [40, 40], [20, 40], [10, 20], [30, 10]]]}}]}'

if geoJsonString != "":
    objGeoJson = geojson.loads(geoJsonString)
    coordinates = objGeoJson['features'][0]['geometry']['coordinates'][0]
    polygon = Polygon([tuple(coordinate) for coordinate in coordinates])

# Display the polygon
display(polygon)

# COMMAND ----------

# DBTITLE 1,Create Dataframe from the Delta
canonicPositionDf = spark.table("canonic_position")

# COMMAND ----------

# DBTITLE 1,Exclude Internal Columns
colsToExcludePrefixes = ("eventHub_", "system_", "imdate_bucket")
canonicPositionDfAllCols = canonicPositionDf.columns
canonicPositionDfQueryCols = [x for x in canonicPositionDfAllCols if not x.startswith(colsToExcludePrefixes)]
canonicPositionDfQueryCols = ";".join(canonicPositionDfQueryCols)

# COMMAND ----------

# DBTITLE 1,Build Column Filters
columnNamesFilters = {}
def constructFilters(filters):
  selectExpression = ""  
  splitFilters = filters.split(";")  
  for splitFilter in splitFilters:
    if splitFilter != "":
      columnFilter = splitFilter.split(",")    
      if(len(columnFilter) > 0):      
        columnName = columnFilter[0].strip()      
        if(len(columnFilter) > 1):
          columnNameAlias = columnFilter[1].strip()
        else:
          columnNameAlias = columnName
      columnNamesFilters[columnName] = columnNameAlias
      selectExpression   = selectExpression + ",'" + columnName + " as " + columnNameAlias + "'"
  #Always select timestamp column for partitioning
  selectExpression   = selectExpression + ",'timestamp as date'"
  return selectExpression[2:]

# Define columnFilters before using it
columnFilters = ""  # or set it to some default value

if (columnFilters == "" or columnFilters == "*"):
  columnFilters = canonicPositionDfQueryCols
selectExpression = constructFilters(columnFilters)
selectExpression = selectExpression.replace("'", "").split(",")
listSelectExpression = [c.split(" as ")[1] for c in selectExpression]

# COMMAND ----------

# DBTITLE 1,Function PointWithinPolygon
from pyspark.sql.types import BooleanType
from pyspark.sql.functions import struct
point_within_polygon_udf = udf(lambda row: True if polygon.contains(Point(row[0],row[1])) else False, BooleanType())

# COMMAND ----------

# DBTITLE 1,Filter Dataframe
from pyspark.sql.functions import sequence, date_format, col, struct
from pyspark.sql.functions import concat_ws

# Define startDateToExport and endDateToExport
startDateToExport = '2021-01-01'
endDateToExport = '2023-12-31'

toBeExportedDf = canonicPositionDf\
                  .filter((canonicPositionDf.timestamp >= startDateToExport) &
                          (canonicPositionDf.timestamp <= endDateToExport))

if geoJsonString != "":
  # Filter latitude and longitude columns that have null values
  toBeExportedDf = toBeExportedDf.na.drop(subset=["position_longitude", "position_latitude"])
  toBeExportedDf = toBeExportedDf.filter(point_within_polygon_udf(struct([toBeExportedDf["position_longitude"], toBeExportedDf["position_latitude"]])))

toBeExportedDf = toBeExportedDf.selectExpr(selectExpression)

# Always select timestamp column for partitioning
toBeExportedDf = toBeExportedDf.withColumn("date", date_format(toBeExportedDf.date, "yyyyMMdd"))

if "position_geoAreas" in listSelectExpression:
  toBeExportedDf = toBeExportedDf.withColumn("position_geoAreas", concat_ws(',', 'position_geoAreas'))

# More filters can be added at this point, if wanted, by adding filter commands in SQL syntax as in the example below.
# To note that the columns names to use in the SQL filter expression must be selected as a column to be exported in the inputs and in case an alias is defined the alias name should be used (otherwise the filter will not recognise the column name)
# Example: toBeExportedDf = toBeExportedDf.filter("source == 'T-AIS' AND (countryOfOrigin == 'PT' OR countryOfOrigin == 'FR')")
toBeExportedDf = toBeExportedDf.filter("original_messageType='1' OR original_messageType='2' OR original_messageType ='3'")

display(toBeExportedDf)

# COMMAND ----------

# DBTITLE 1,Flatten Schema
from pyspark.sql.types import StructType, ArrayType  

def flattenSchema(schema, prefix=None):
    fields = []    
    for field in schema.fields:
        name = prefix + '.' + field.name if prefix else field.name
        dtype = field.dataType        
        if isinstance(dtype, ArrayType):            
            dtype = dtype.elementType
        if isinstance(dtype, StructType):
            fields += flattenSchema(dtype, prefix=name)
        else:
            fields.append(name + ':' + str(dtype))
    return fields 

fieldsGeneral = flattenSchema(toBeExportedDf.schema)

# COMMAND ----------

# DBTITLE 1,Build FieldName:Type Dict
dictGeneralFieldList = [x for x in fieldsGeneral if not x.startswith(colsToExcludePrefixes)] 
dictGeneralFieldTypes = dict(i.split(':') for i in dictGeneralFieldList)
dictFieldTypes = {}
dictFieldTypes.update(dictGeneralFieldTypes)
dictFieldTypes.pop('date', None)

# COMMAND ----------

# DBTITLE 1,Quote String Columns Only
from pyspark.sql.functions import regexp_replace
#for col in listSelectExpression:
stringCols = []
for key, value in dictFieldTypes.items():
  if value == "StringType":
    stringCols.append(key)
stringCols = ['`' + c + '`' if "." in c else c for c in stringCols ]
from pyspark.sql.functions import col, lit, concat
colsWithConcat = [concat(lit('"'), regexp_replace(col(c),'"','\\"'), lit('"')).alias(c.replace('`','')) if c in stringCols else col(c) for c in toBeExportedDf.columns]
colsWithConcat
finalDf = toBeExportedDf.select(*colsWithConcat)

# COMMAND ----------

# DBTITLE 1,Create Container
import uuid
from azure.storage.blob import ContainerClient

runId = uuid.uuid4()
print(runId)
storageConnString = dbutils.secrets.get(scope = "azure-secrets", key = "output-sa-connstring")
container_client = ContainerClient.from_connection_string(conn_str=storageConnString, container_name=str(runId))
container_client.create_container()

# COMMAND ----------

# DBTITLE 1,Generate SAS URL
from azure.storage.blob import generate_container_sas,ContainerSasPermissions
from datetime import datetime
from dateutil.relativedelta import relativedelta
sasUrl = generate_container_sas(
       container_client.account_name,
       container_client.container_name,
       account_key=container_client.credential.account_key,       
       permission=ContainerSasPermissions(read=True, list=True),
       expiry=datetime.utcnow() + relativedelta(months=2)       
   )

# COMMAND ----------

# DBTITLE 1,Mount Container
storageSourceUrl = f"wasbs://{str(runId)}@{container_client.account_name}.blob.core.windows.net/"
extraConfig = {f'fs.azure.account.key.{container_client.account_name}.blob.core.windows.net': container_client.credential.account_key}
tempPathToMount = "/mnt/{0}".format(runId)
dbutils.fs.mount(source = storageSourceUrl, mount_point = tempPathToMount, extra_configs = extraConfig)

# COMMAND ----------

# DBTITLE 1,Export to CSV
finalDf.repartition("date").coalesce(1)\
              .write\
              .partitionBy("date")\
              .csv(path=tempPathToMount,\
                   mode="overwrite",\
                   header= True,\
                   emptyValue="",
                   quote= "\u0000")

# COMMAND ----------

# DBTITLE 1,Rename CSV Files
def renameCsv(folder, partition):
  countCsv = 0
  oldPath=""
  newPath=""
  for entity in dbutils.fs.ls(folder):    
    if entity.isFile() and entity.name.endswith(".csv"):
      countCsv=countCsv+1
      oldPath=entity.path      
      partition = partition.replace("date=","")
      year = partition[0:4]
      month = partition[4:6]
      day = partition[6:8]
      newPath=f"dbfs:{tempPathToMount}/{year}_{month}_{day}.csv"
    if entity.isFile() and entity.name.startswith("_"):
      dbutils.fs.rm(entity.path)
  if countCsv == 1:
    dbutils.fs.mv(oldPath, newPath)
  else:
    print(f"WARNING count {countCsv} - " + folder)
      
for entity in dbutils.fs.ls(tempPathToMount):  
  if "date=" in entity.name:
    partition = entity.name.replace("partition=", "").replace("/","")    
    renameCsv(entity.path, partition)
  if entity.isFile() and entity.name.startswith("_"):
    dbutils.fs.rm(entity.path)

# COMMAND ----------

# DBTITLE 1,Unmount Container
dbutils.fs.unmount(mount_point = tempPathToMount)

# COMMAND ----------

# DBTITLE 1,Print SAS URL
sasUrl = "https://{0}.blob.core.windows.net/{1}?{2}".format(container_client.account_name, container_client.container_name, sasUrl)
print(sasUrl)
