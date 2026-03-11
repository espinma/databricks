# Databricks notebook source
# MAGIC %md
# MAGIC #Instructions
# MAGIC
# MAGIC ###Objective
# MAGIC The notebook serves as a template for performing some filtering and exporting data from the Long Term Storage (LTS) archive to CSV file. The notebook allows the following.
# MAGIC  - Filter the LTS table by start date and end date
# MAGIC  - Select the columns to export as CSV and give alias names to the exported columns
# MAGIC  - Filter the LTS table by checking if the latitude and longitude of the position falls within a user-defined polygon
# MAGIC  - Exported data will be saved in a storage (one CSV file generated for each day within the start and end date of the export) and the user will receive a SAS (Shared Access Signature) URL to access the data during 2 months from the creation (data can be accessed using the Azure Storage Explorer https://azure.microsoft.com/en-us/features/storage-explorer/#features)
# MAGIC
# MAGIC ###Inputs
# MAGIC The inputs for the notebook are set in cell "Set Inputs" below. The inputs are the following:
# MAGIC   
# MAGIC   | Parameter Name | Description |
# MAGIC   | -------------- | ----------- |
# MAGIC   | StartDate | Start date to filter the LTS table in UTC. Format yyyy-MM-ddTHH:mm:ss. If empty, no lower filter will be applied.|
# MAGIC   | EndDate | End date to filter the LTS table in UTC. Format yyyy-MM-ddTHH:mm:ss. If empty, no upper filter will be applied.|
# MAGIC   | ColumnFilters | List of columns to be exported to the CSV file. When nothing is passed, all the columns are exported. <br>Use ';' to separate columns and use ',' to separate alias names for the CSV columnname (optional). Format: <i>&lt;ColumnName1ToExport>,&lt;ColumnName1AliasToExport>;&lt;ColumnName2ToExport>,&lt;ColumnName2AliasToExport>;&lt;ColumnName3ToExport>;...</i> <br> <b>Example</b> : <i>shipParticulars_ids_imdate,shipParticulars_ids_imdate_alias; position_cog</i> <br> The above example will export 2 columns, shipParticulars_ids_imdate named in file as shipParticulars_ids_imdate_alias and position_cog named in file as position_cog
# MAGIC   | Polygon |Select the polygon to filter the latitudes and longitudes thats falls within. More instructions in the cell "Instruction to define a Polygon and get its GeoJson?" |
# MAGIC   
# MAGIC
# MAGIC <b>Available Column Names in LTS Table</b>:
# MAGIC
# MAGIC
# MAGIC | ColumnNames                              | ColumnNames                       | ColumnNames              | ColumnNames                 |
# MAGIC |------------------------------------------|-----------------------------------|--------------------------|-----------------------------|
# MAGIC | shipParticulars_ids_imdate               | shipParticulars_thetisDescription | position_altitude        | original_originator         |
# MAGIC | shipParticulars_shipType                 | shipParticulars_dimensions_beam   | position_heading         | original_navigationalStatus |
# MAGIC | shipParticulars_callSign                 | shipParticulars_ids_mmsi          | position_quality_doppler | original_messageId          |
# MAGIC | shipParticulars_ids_csd                  | shipParticulars_ids_imo           | position_rateOfTurn      | original_shipType           |
# MAGIC | shipParticulars_dimensions_lengthOverall | shipParticulars_name              | position_longitude       | position_navigationalStatus |
# MAGIC | shipParticulars_flagState                | position_cog                      | position_geoAreas        | timestamp                   |
# MAGIC | shipParticulars_ids_ir                   | position_sog                      | original_responseType    | year                        |
# MAGIC | shipParticulars_thetisCode               | position_quality_accurate         | original_messageType     | week                        |
# MAGIC | shipParticulars_ids_xr                   | position_latitude                 | source                   | originator                  |
# MAGIC | messageType                              | created_on                        | systemSource             | countryOfOrigin             |

# COMMAND ----------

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

# DBTITLE 1,Set Inputs
# Date Filters
# example : startDate = "2021-02-25T14:00:00"
# startDate = "2024-03-30T13:59:59"
startDate = "2025-09-30T23:59:59"
endDate = "2025-12-31T23:59:59"

# Column Filters
# example : columnFilters = "source,mycolumnName;position_latitude"
columnFilters = "timestamp;shipParticulars_ids_mmsi;shipParticulars_ids_imo;position_latitude;position_longitude;position_sog;position_cog;shipParticulars_dimensions_beam;shipParticulars_dimensions_lengthOverall;original_navigationalStatus;shipParticulars_flagState;original_messageType;countryOfOrigin;source;shipParticulars_thetisCode;shipParticulars_name;shipParticulars_thetisDescription;shipParticulars_callSign;messageType"

#Set GeoJson string
# example : geoJsonString="""{"type":"FeatureCollection","features":[{"type":"Feature","properties":{"shape":"Polygon","name":"Unnamed Layer","category":"default"},"geometry":{"type":"Polygon","coordinates":[[[-74.007993,40.717635],[-74.009537,40.715229],[-74.005034,40.713279],[-73.995727,40.714287],[-73.995855,40.7177],[-74.002418,40.718285],[-74.007993,40.717635]]]},"id":"01c65511-759e-42b5-8882-700352d4a291"}]}"""
# NOTE: The id of the GeoJson is not used so you can set it as an empty value, but the structure of the GeoJson needs to be maintained
geoJsonString="""{"type": "FeatureCollection",
"name": "BSH_bbox_wgs84",
"crs": { "type": "name", "properties": { "name": "urn:ogc:def:crs:OGC:1.3:CRS84" } },
"features": [
{ "type": "Feature", "properties": { "name": "UK complex" }, "geometry": { "type": "Polygon", "coordinates": [ 
[ [ -5, 67.3415317172936 ], 
 [ -5, 48.3131839670087 ],
 [ 31.4117489774023, 48.3131839670087 ],
 [ 31.4117489774023, 67.3415317172936 ],
 [ -5, 67.3415317172936 ] ] ] } }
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

# DBTITLE 1,Construct Polygon
import geojson
from shapely.geometry import Point, Polygon
if(geoJsonString != ""):
  objGeoJson = geojson.loads(geoJsonString)
  coordinates = objGeoJson.features[0].geometry.coordinates[0]  
  polygon = Polygon([tuple(coordinate) for coordinate in coordinates])  

# COMMAND ----------

# DBTITLE 1,Create Dataframe from the Delta
canonicPositionDf = spark.table("hpims_prod.`ship-track_silver`.canonic_position")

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
from pyspark.sql.functions import sequence, date_format, col
from pyspark.sql.functions import concat_ws
toBeExportedDf = canonicPositionDf\
                  .filter((canonicPositionDf.timestamp >= startDateToExport)\
                           & (canonicPositionDf.timestamp <= endDateToExport))

if(geoJsonString != ""):
  #Filter latitude and longitude columns that have null values
  toBeExportedDf = toBeExportedDf.na.drop(subset=["position_longitude","position_latitude"])
  toBeExportedDf = toBeExportedDf.filter(point_within_polygon_udf(struct([toBeExportedDf["position_longitude"], toBeExportedDf["position_latitude"]])))
  

toBeExportedDf = toBeExportedDf.selectExpr(selectExpression)

#Always select timestamp column for patitioning
toBeExportedDf = toBeExportedDf.withColumn("date", date_format(toBeExportedDf.date, "yyyyMMdd"))

if("position_geoAreas" in listSelectExpression):
  toBeExportedDf = toBeExportedDf.withColumn("position_geoAreas", concat_ws(',', 'position_geoAreas'))

# more filters can be added at this point, if wanted, by adding filter commands in SQL syntax as in the example below. 
# To note that the columns names to use in the SQL filter expression must be selected as a column to be exported in the inputs and in case an alias is defined the alias name should be used (otherwise the filter will not recognise the column name)
# Example: toBeExportedDf = toBeExportedDf.filter("source == 'T-AIS' AND (countryOfOrigin == 'PT' OR countryOfOrigin == 'FR')")

toBeExportedDf = toBeExportedDf.filter("(countryOfOrigin == 'BE' OR countryOfOrigin == 'BG' OR countryOfOrigin == 'CY' OR countryOfOrigin == 'DE' OR countryOfOrigin == 'DK' OR countryOfOrigin == 'ES' OR countryOfOrigin == 'EE' OR countryOfOrigin == 'FI' OR countryOfOrigin == 'FR' OR countryOfOrigin == 'GR' OR countryOfOrigin == 'HR' OR countryOfOrigin == 'IE' OR countryOfOrigin == 'IS' OR countryOfOrigin == 'IT' OR countryOfOrigin == 'LT' OR countryOfOrigin == 'LU' OR countryOfOrigin == 'LV' OR countryOfOrigin == 'MT' OR countryOfOrigin == 'NL' OR countryOfOrigin == 'NO' OR countryOfOrigin == 'PL' OR countryOfOrigin == 'PT' OR countryOfOrigin == 'RO' OR countryOfOrigin == 'SI' OR countryOfOrigin == 'SE'  OR originator == 'XEE' OR originator == 'XLS' OR originator == 'XNS' OR originator == 'XSP') AND (source == 'T-AIS' OR source == 'Sat-AIS') AND (original_messageType =='1' OR original_messageType == '2' OR original_messageType == '3' OR original_messageType == '18')")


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
  if value == "StringType()":
    stringCols.append(key)
stringCols = ['`' + c + '`' if "." in c else c for c in stringCols ]
from pyspark.sql.functions import col, lit, concat
colsWithConcat = [concat(lit('"'), regexp_replace(col(c),'"','\\"'), lit('"')).alias(c.replace('`','')) if c in stringCols else col(c) for c in toBeExportedDf.columns]
colsWithConcat
finalDf = toBeExportedDf.select(*colsWithConcat)

# COMMAND ----------

# finalDf.display()

# COMMAND ----------

import uuid
from azure.storage.blob import ContainerClient

runId = uuid.uuid4()
print(runId)

storageConnString = dbutils.secrets.get(scope = "azure-secrets", key = "output-sa-connstring")
container_client = ContainerClient.from_connection_string(conn_str=storageConnString, container_name=str(runId))
container_client.create_container()

spark.conf.set(
    f"fs.azure.account.key.{container_client.account_name}.dfs.core.windows.net",
    container_client.credential.account_key
)

# COMMAND ----------

from azure.storage.blob import generate_container_sas, ContainerSasPermissions, AccessPolicy
from datetime import datetime
from dateutil.relativedelta import relativedelta

access_policy = AccessPolicy(permission=ContainerSasPermissions(read=True, list=True),
                                expiry=datetime.utcnow() + relativedelta(months=2),
                                start=datetime.utcnow() - relativedelta(minutes=1))
                                
identifiers = {runId: access_policy}

container_client.set_container_access_policy(signed_identifiers=identifiers)

# COMMAND ----------

sasUrl = generate_container_sas(
   container_client.account_name,
   container_client.container_name,
   account_key=container_client.credential.account_key,       
   policy_id=runId
)

# COMMAND ----------

# DBTITLE 1,Create Container
# import uuid
# from azure.storage.blob import ContainerClient

# runId = uuid.uuid4()
# print(runId)
# storageConnString = dbutils.secrets.get(scope = "azure-secrets", key = "output-sa-connstring")
# container_client = ContainerClient.from_connection_string(conn_str=storageConnString, container_name=str(runId))
# container_client.create_container()

# COMMAND ----------

# DBTITLE 1,Generate Container SAS Policy
# from azure.storage.blob import generate_container_sas,ContainerSasPermissions,AccessPolicy
# from datetime import datetime
# from dateutil.relativedelta import relativedelta
# access_policy = AccessPolicy(permission=ContainerSasPermissions(read=True, list=True),
#                                 expiry=datetime.utcnow() + relativedelta(months=2),
#                                 start=datetime.utcnow() - relativedelta(minutes=1))
                                
# identifiers = {runId: access_policy}

# container_client.set_container_access_policy(signed_identifiers=identifiers)


# COMMAND ----------

# DBTITLE 1,Generate SAS URL
# from azure.storage.blob import generate_container_sas,ContainerSasPermissions
# from datetime import datetime
# from dateutil.relativedelta import relativedelta
# sasUrl = generate_container_sas(
#        container_client.account_name,
#        container_client.container_name,
#        account_key=container_client.credential.account_key,       
#        policy_id=runId 
#    )

# COMMAND ----------

# DBTITLE 1,Mount Container
storageSourceUrl = f"wasbs://{str(runId)}@{container_client.account_name}.blob.core.windows.net/"
extraConfig = {
    f'fs.azure.account.key.{container_client.account_name}.blob.core.windows.net': container_client.credential.account_key
}

# COMMAND ----------


from pyspark.sql.functions import collect_set

dates = finalDf.select(collect_set("date")).first()[0]
storage_path = f"abfss://{str(runId)}@{container_client.account_name}.dfs.core.windows.net"

for d in dates:
  temp_df = finalDf.filter(col('date')==d).drop("date")

  temp_df.sort('timestamp').coalesce(1).write.csv(path=storage_path,mode="append",header=True,emptyValue="",quote="\u0000")

  for entity in dbutils.fs.ls(storage_path):
    countCsv=0  
    if entity.isFile() and entity.name.startswith("_"):
      dbutils.fs.rm(entity.path)

    if entity.isFile() and entity.name.startswith("part-") and entity.name.endswith(".csv"):
      countCsv=countCsv+1
      oldPath=entity.path
      year = d[0:4]
      month = d[4:6]
      day = d[6:8]
      newPath=f"abfss://{str(runId)}@{container_client.account_name}.dfs.core.windows.net/{year}_{month}_{day}.csv"

  if countCsv == 1:
    dbutils.fs.mv(oldPath, newPath)
  else:
    print(f"WARNING count {countCsv} csv ")

# COMMAND ----------

# %python

# from pyspark.sql.functions import collect_set

# dates = finalDf.select(collect_set("date")).first()[0]

# for d in dates:
#   temp_df = finalDf.filter(col('date')==d).drop("date")

#   temp_df.sort('timestamp').coalesce(1).write.csv(path=tempPathToMount,mode="append",header=True,emptyValue="",quote="\u0000")

#   for entity in dbutils.fs.ls(tempPathToMount):
#     countCsv=0  
#     if entity.isFile() and entity.name.startswith("_"):
#       dbutils.fs.rm(entity.path)

#     if entity.isFile() and entity.name.startswith("part-") and entity.name.endswith(".csv"):
#       countCsv=countCsv+1
#       oldPath=entity.path
#       year = d[0:4]
#       month = d[4:6]
#       day = d[6:8]
#       newPath=f"dbfs:{tempPathToMount}/{year}_{month}_{day}.csv"

#   if countCsv == 1:
#     dbutils.fs.mv(oldPath, newPath)
#   else:
#     print(f"WARNING count {countCsv} csv ")

# COMMAND ----------

# DBTITLE 1,Export to CSV
# %python
# #added sortWithinPartitions command to order by timestamp within the CSV files (as per user request)
# finalDf.repartition("date").sortWithinPartitions("timestamp", ascending=True)\
#               .write\
#               .partitionBy("date")\
#               .csv(path=tempPathToMount,\
#                    mode="overwrite",\
#                    header= True,\
#                    emptyValue="",\
#                    quote= "\u0000")

# COMMAND ----------

# DBTITLE 1,Rename CSV Files
# def renameCsv(folder, partition):
#   countCsv = 0
#   oldPath=""
#   newPath=""
#   for entity in dbutils.fs.ls(folder):    
#     if entity.isFile() and entity.name.endswith(".csv"):
#       countCsv=countCsv+1
#       oldPath=entity.path      
#       partition = partition.replace("date=","")
#       year = partition[0:4]
#       month = partition[4:6]
#       day = partition[6:8]
#       newPath=f"dbfs:{tempPathToMount}/{year}_{month}_{day}.csv"
#     if entity.isFile() and entity.name.startswith("_"):
#       dbutils.fs.rm(entity.path)
#   if countCsv == 1:
#     dbutils.fs.mv(oldPath, newPath)
#   else:
#     print(f"WARNING count {countCsv} - " + folder)
      
# for entity in dbutils.fs.ls(tempPathToMount):  
#   if "date=" in entity.name:
#     partition = entity.name.replace("partition=", "").replace("/","")    
#     renameCsv(entity.path, partition)
#   if entity.isFile() and entity.name.startswith("_"):
#     dbutils.fs.rm(entity.path)

# COMMAND ----------

# DBTITLE 1,Unmount Container
# dbutils.fs.unmount(mount_point = tempPathToMount)

# COMMAND ----------

# DBTITLE 1,Print SAS URL
sasUrl = "https://{0}.blob.core.windows.net/{1}?{2}".format(container_client.account_name, container_client.container_name, sasUrl)
print(sasUrl)
