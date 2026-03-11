# Databricks notebook source
# MAGIC %pip install folium geojson shapely

# COMMAND ----------

import pyspark.sql.functions as F

# COMMAND ----------

# MAGIC %md
# MAGIC #Instructions
# MAGIC
# MAGIC ###Objective
# MAGIC The notebook serves as a template for performing some filtering and exporting data from the Raw AIS archive to CSV file. The notebook allows the following.
# MAGIC  - Filter the RawAIS table by start date and end date
# MAGIC  - Select the columns to export as CSV and give alias names to the exported columns
# MAGIC  - Filter the RawAIS table by checking if the latitude and longitude of the message falls within a user-defined polygon
# MAGIC  - Exported data will be saved in a storage (one CSV file generated for each day within the start and end date of the export) and the user will receive a SAS (Shared Access Signature) URL to access the data during 2 months from the creation (data can be accessed using the Azure Storage Explorer https://azure.microsoft.com/en-us/features/storage-explorer/#features)
# MAGIC
# MAGIC ###Inputs
# MAGIC The inputs for the notebook are set in cell "Set Inputs" below (except when mentioned that they are available in the widget at the top). The inputs are the following:
# MAGIC
# MAGIC   | Parameter Name | Description |
# MAGIC   | -------------- | ----------- |
# MAGIC   | StartDate | Start date to filter the LTS table in UTC. Format yyyy-MM-ddTHH:mm:ss. If empty, no lower filter will be applied.|
# MAGIC   | EndDate | End date to filter the LTS table in UTC. Format yyyy-MM-ddTHH:mm:ss. If empty, no upper filter will be applied.|
# MAGIC   | ColumnFilters | List of columns to be exported to the CSV file. When nothing is passed, all the columns are exported. <br>Use ';' to separate columns and use ',' to separate alias names for the CSV columnname (optional). Format: <i>&lt;ColumnName1ToExport>,&lt;ColumnName1AliasToExport>;&lt;ColumnName2ToExport>,&lt;ColumnName2AliasToExport>;&lt;ColumnName3ToExport>;...</i> <br> <b>Example</b> : <i>timestamp; f.cogDFO.decoded_text, COG</i> <br> The above example will export 2 columns, f.cogDFO.decoded_text named in file as COG and timestamp named in file as timestamp
# MAGIC   | Polygon | Select the polygon to filter the latitudes and longitudes thats falls within. More instructions in the cell "Instruction to define a Polygon and get its GeoJson?". |
# MAGIC   | Provider | Filter based on the 'originator' column. Filter set in the widget at the top. |
# MAGIC   | MessageType | Filter based on the 'message_id' column. Filter set in the widget at the top. |
# MAGIC   | Source | Filter based on the 'source' column. Filter set in the widget at the top. |
# MAGIC   | MMSI | List of MMSIs seperated by comma. |
# MAGIC   | DecodedOk | Filter based on the 'decodedSuccessfully' column. Filter set in the widget at the top. |
# MAGIC   
# MAGIC  
# MAGIC   <b>Available Column Names in Raw Table</b>:
# MAGIC
# MAGIC | ColumnNames       | ColumnNames | ColumnNames         | ColumnNames | ColumnNames |
# MAGIC |-------------------|-------------|---------------------|-------------|-------------|
# MAGIC | formatted_message | raw_message |    day         |  month   |      year    |
# MAGIC |     source        |   latitude    |    longitude         |  unique_id |       message_id      |
# MAGIC |     hub_id          |  mmsi  |     originator       |   timestamp      |    decodedSuccessfully         |  
# MAGIC   
# MAGIC <b>Available Column Names in Raw Table's formatted_message json</b>:
# MAGIC
# MAGIC | ColumnNames                           | ColumnNames                   | ColumnNames                         | ColumnNames                         |
# MAGIC |---------------------------------------|-------------------------------|-------------------------------------|-------------------------------------|
# MAGIC | f.altitudeDFO.ais_value                 | f.dimBowDFO.decoded_text        | f.position.latitude                   | f.syncStateDFO.ais_value              |
# MAGIC | f.altitudeDFO.decoded_text              | f.dimPortDFO.ais_value          | f.position.longitude                  | f.syncStateDFO.decoded_text           |
# MAGIC | f.assignedDFO.ais_value                 | f.dimPortDFO.decoded_text       | f.posAccDFO.ais_value                 | f.transmissionControlDFO.ais_value    |
# MAGIC | f.assignedDFO.decoded_text              | f.dimStarboardDFO.ais_value     | f.posAccDFO.decoded_text              | f.transmissionControlDFO.decoded_text |
# MAGIC | f.atonTypeDFO.ais_value                 | f.dimStarboardDFO.decoded_text  | f.posDFO.latitude                     | f.trueHeadingDFO.ais_value            |
# MAGIC | f.atonTypeDFO.decoded_text              | f.dimSternDFO.ais_value         | f.posDFO.longitude                    | f.trueHeadingDFO.decoded_text         |
# MAGIC | f.calendarDateDFO.dateInMillis          | f.dimSternDFO.decoded_text      | f.posTypeDFO.ais_value                | f.utcSecDFO.ais_value                 |
# MAGIC | f.calendarDateDFO.textDate              | f.draughtDFO.ais_value          | f.posTypeDFO.decoded_text             | f.utcSecDFO.decoded_text              |
# MAGIC | f.classBBandFlagDFO.ais_value           | f.draughtDFO.decoded_text       | f.positionDFO.latitude                | f.versionDFO.ais_value                |
# MAGIC | f.classBBandFlagDFO.decoded_text        | f.dteDFO.ais_value              | f.positionDFO.longitude               | f.versionDFO.decoded_text             |
# MAGIC | f.classBDisplayFlagDFO.ais_value        | f.dteDFO.decoded_text           | f.raimDFO.ais_value                   | f.virtualDFO.ais_value                |
# MAGIC | f.classBDisplayFlagDFO.decoded_text     | f.etaDFO.dateInMillis           | f.raimDFO.decoded_text                | f.virtualDFO.decoded_text             |
# MAGIC | f.classBDscFlagDFO.ais_value            | f.etaDFO.textDate               | f.repeatDFO.ais_value                 | f.callsign                            |
# MAGIC | f.classBDscFlagDFO.decoded_text         | f.gnssPosStatusDFO.ais_value    | f.repeatDFO.decoded_text              | f.dest                                |
# MAGIC | f.classBMsg22FlagDFO.ais_value          | f.gnssPosStatusDFO.decoded_text | f.retransmitDFO.ais_value             | f.destination                         |
# MAGIC | f.classBMsg22FlagDFO.decoded_text       | f.lat.ais_value                 | f.retransmitDFO.decoded_text          | f.imo                                 |
# MAGIC | f.classBUnitFlagDFO.ais_value           | f.lat.decoded_text              | f.rotDFO.ais_value                    | f.message                             |
# MAGIC | f.classBUnitFlagDFO.decoded_text        | f.lon.ais_value                 | f.rotDFO.decoded_text                 | f.msgId                               |
# MAGIC | f.cogDFO.ais_value                      | f.lon.decoded_text              | f.shipTypeDFO.ais_value               | f.name                                |
# MAGIC | f.cogDFO.decoded_text                   | f.modeFlagDFO.ais_value         | f.shipTypeDFO.decoded_text            | f.nameExt                             |
# MAGIC | f.commStateDFO.ais_value                | f.modeFlagDFO.decoded_text      | f.slotTimeoutDFO bigint               | f.seqNum                              |
# MAGIC | f.commStateDFO.decoded_text             | f.navStatusDFO.ais_value        | f.sogDFO.ais_value                    | f.userId                              |
# MAGIC | f.commStateSelectorFlagDFO.ais_value    | f.navStatusDFO.decoded_text     | f.sogDFO.decoded_text                 |                                       |
# MAGIC | f.commStateSelectorFlagDFO.decoded_text | f.offPositionDFO.ais_value      | f.specialManIndicatorDFO.ais_value    |                                       |
# MAGIC | f.dimBowDFO.ais_value                   | f.offPositionDFO.decoded_text   | f.specialManIndicatorDFO.decoded_text |                                       |

# COMMAND ----------

# DBTITLE 1,Create Dataframe from the Delta
rawAisDf = spark.table("raw_ais")

# COMMAND ----------

# DBTITLE 1,Populate Filters - not to be executed unless there have been new data providers contracted by EMSA

#The following are to be executed only when a new sourceList and providerList are to be fetched from the raw_ais table
#sourceList = rawAisDf.select("source").distinct().rdd.flatMap(lambda x: x).collect()
#sourceList.insert(0, "selectAll")
#providerList = rawAisDf.select("originator").distinct().rdd.flatMap(lambda x: x).collect()
#providerList.insert(0, "selectAll")

#Set the distinct values to populate the widget filters
sourceList = ["selectAll", "T-AIS", "Sat-AIS", "Ship-AIS"] 
messageIdList = list(range(1, 28))
messageIdList.insert(0, "selectAll")
providerList = ["selectAll", "BEL", "BG", "CY", "DEU", "DNK", "ES", "EST", "FIN", "FR", "FRA", "FRO", "GBR", "GE", "GI", "GR", "HR", "ICG", "IRL", "ISL", "IT",
                "LTU", "LVA", "MA", "ME", "MT", "NLD", "NOR", "POL", "PT", "RO", "RUS", "SI", "SWE", "TN", "UA", "XEE", "XLS", "XNS", "XSP" ]
decodedOkList = ["selectAll", "True", "False"]

# COMMAND ----------

# DBTITLE 1,Create the widgets - only executed if there has been an update of the filters above
from pyspark.sql.functions import sequence
dbutils.widgets.multiselect("1.Provider", str(providerList[0]), [str(x) for x in providerList if x is not None])
dbutils.widgets.multiselect("2.MessageType", str(messageIdList[0]), [str(x) for x in messageIdList if x is not None])
dbutils.widgets.multiselect("3.Source", str(sourceList[0]), [str(x) for x in sourceList if x is not None])
dbutils.widgets.multiselect("4.Decoded Ok", str(decodedOkList[0]), [str(x) for x in decodedOkList if x is not None])

provider = str(dbutils.widgets.get("1.Provider"));
messageType = str(dbutils.widgets.get("2.MessageType"));
source = str(dbutils.widgets.get("3.Source"));
decodedOk = str(dbutils.widgets.get("4.Decoded Ok"));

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
# example : start Date = "2021-02-25T14:00:00"
startDate = "2018-01-01T00:00:00"
endDate = "2020-12-31T23:59:59"

# List of columns to be exported with an optional alias name. If all the columns are to be exported,  Do not change the variable 'columnFilters'
# example : columnFilters = "originator,mytest;source;f.gnssPosStatusDFO.ais_value,GnssPosStatusDfoAisValue;f.userId;f.utcSecDFO.ais_value;latitude;longitude"
columnFilters = "timestamp,Timestamp;raw_message;message_id;originator;mmsi,MMSI"

# Pass the list of MMSIs to be used to filter. Each MMSI is to be seperated by a comma. If no MMSI based filtering is needed, Do not change the variable 'mmsi'
# example: mmsi = "264001010,2470034" 
mmsi = ""

# Define a polygon, download the GeoJson file and copy its content. Pass to geoJsonString as shown in the example below. If no Polygon based filtering is needed, Do not change the variable 'geoJsonString'
# example : geoJsonString="""{"type":"FeatureCollection","features":[{"type":"Feature","properties":{"shape":"Polygon","name":"Unnamed Layer","category":"default"},"geometry":{"type":"Polygon","coordinates":[[[-74.007993,40.717635],[-74.009537,40.715229],[-74.005034,40.713279],[-73.995727,40.714287],[-73.995855,40.7177],[-74.002418,40.718285],[-74.007993,40.717635]]]},"id":"01c65511-759e-42b5-8882-700352d4a291"}]}"""
# NOTE: The id of the GeoJson is not used so you can set it as an empty value, but the structure of the GeoJson needs to be maintained

geoJsonString="""{
  "type": "FeatureCollection",
  "features": [
    {
      "type": "Feature",
      "properties": {},
      "geometry": {
        "coordinates": [
          [
            [
              12.2,
              53.919
            ],
            [
              18.184,
              53.919
            ],
            [
              18.184,
              56.311
            ],
            [
              12.2,
              56.311
            ],
            [
              12.2,
              53.919
            ]
          ]
        ],
        "type": "Polygon"
      }
    }
  ]
}"""

# COMMAND ----------

# DBTITLE 1,Build ColumnFilterExpression
filterExpression = "1=1"
if(provider != "" and provider.find("selectAll") == -1):
  providerlist = provider.split(',')
  filterExpression = filterExpression + " and {0} in ({1})".format("originator", ','.join(map("'{0}'".format, providerlist)))
elif(provider != "" and provider.find("selectAll") != -1 and len(provider.split(',')) > 1):
  raise RuntimeError("Provider - Uncheck 'selectAll' when other values are selected")

if(messageType != "" and messageType.find("selectAll") == -1):
  messageTypelist = messageType.split(',')
  filterExpression = filterExpression + " and {0} in ({1})".format("message_id", ','.join(map("'{0}'".format, messageTypelist)))
elif(messageType != "" and messageType.find("selectAll") != -1 and len(messageType.split(',')) > 1):
  raise RuntimeError("MessageType- Uncheck 'selectAll' when other values are selected")  

if(source != "" and source.find("selectAll") == -1):
  sourcelist = source.split(',')
  filterExpression = filterExpression + " and {0} in ({1})".format("source", ','.join(map("'{0}'".format, sourcelist)))
elif(source != "" and source.find("selectAll") != -1 and len(source.split(',')) > 1):
  raise RuntimeError("Source - Uncheck 'selectAll' when other values are selected")
  
if(mmsi != ""):
  mmsilist = mmsi.split(',')
  filterExpression = filterExpression + " and {0} in ({1})".format("mmsi", ','.join(map("'{0}'".format, mmsilist)))

if(decodedOk != "" and decodedOk.find("selectAll") == -1):
  decodedOklist = decodedOk.split(',')
  filterExpression = filterExpression + " and {0} in ({1})".format("decodedSuccessfully", ','.join(map("{0}".format, decodedOklist)))
elif(decodedOk != "" and decodedOk.find("selectAll") != -1 and len(decodedOk.split(',')) > 1):
  raise RuntimeError("Decoded Ok - Uncheck 'selectAll' when other values are selected")
  
if(filterExpression.startswith(" and ")):
  filterExpression = filterExpression[5:]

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

# DBTITLE 1,Function PointWithinPolygon
from pyspark.sql.types import BooleanType
from pyspark.sql.functions import struct
point_within_polygon_udf = udf(lambda row: True if polygon.contains(Point(row[0], row[1])) else False, BooleanType())

# COMMAND ----------

# DBTITLE 1,Filter Dataframe
from pyspark.sql.functions import sequence, date_format
rawAisFilteredDf = rawAisDf\
                  .filter((rawAisDf.timestamp >= startDateToExport)\
                           & (rawAisDf.timestamp <= endDateToExport))\
                  .filter(filterExpression)

if(geoJsonString != ""):  
  #Filter latitude and longitude columns that have null values
  rawAisFilteredDf = rawAisFilteredDf.na.drop(subset=["latitude","longitude"])
  rawAisFilteredDf = rawAisFilteredDf.filter(point_within_polygon_udf(struct([rawAisDf["longitude"], rawAisDf["latitude"]])))   

# COMMAND ----------

# DBTITLE 1,Filter Columns
from pyspark.sql.functions import get_json_object
newcols = [c + '_cloned' for c in rawAisFilteredDf.columns]
clonedRawAisFilteredDf = rawAisFilteredDf.toDF(*newcols)

#If no columnFilters is selected, generate columnFilters will all columns
if(columnFilters == ""):
  prefixOfColsToExclude = ("eventHub", "system")
  columnFilters = ';'.join([c for c in rawAisFilteredDf.columns if not c.startswith(prefixOfColsToExclude)])

clonedRawAisFilteredDf = clonedRawAisFilteredDf.withColumn("_internal_date", date_format(clonedRawAisFilteredDf["timestamp_cloned"], "yyyyMMdd"))
columnNamesFilters = {}
if(columnFilters != ""):  
  firstLoopFlag = True
  for cols in columnFilters.split(';'):
    if cols != "":
      colsList = cols.split(",")
      if(len(colsList) > 0):      
        columnName = colsList[0].strip()    
        if(len(colsList) > 1):
          columnNameAlias = colsList[1].strip()
        else:
          columnNameAlias = columnName
      columnNamesFilters[columnName] = columnNameAlias
      columnName = columnName + "_cloned"      
      columnNameAlias = "_internal_" + columnNameAlias      
      if columnName.startswith("f."):
        clonedRawAisFilteredDf = clonedRawAisFilteredDf.withColumn(columnNameAlias,
                                                                   get_json_object(clonedRawAisFilteredDf["formatted_message_cloned"],
                                                                                   columnName.replace("f.", "$.")))
      else:
        clonedRawAisFilteredDf = clonedRawAisFilteredDf.withColumn(columnNameAlias, clonedRawAisFilteredDf[columnName])
        
# more filters can be added at this point, if wanted, by adding filter commands in SQL syntax as in the example below. 
# To note that the columns names to use in the SQL filter expression must be selected as a column to be exported in the inputs and in case an alias is defined the alias name should be used (otherwise the filter will not recognise the column name)
# Example: clonedRawAisFilteredDf = clonedRawAisFilteredDf.filter("hub_id == 'NCA_TEST' AND (f.imo_alias == 234441 OR f.imo_alias == 344521)")

# COMMAND ----------

# DBTITLE 1,Drop and Rename Columns
clonedDfAllCols = clonedRawAisFilteredDf.columns
clonedDfColumnsToDrop = [x for x in clonedDfAllCols if x.endswith("_cloned")]
clonedRawAisFilteredDf = clonedRawAisFilteredDf.drop(*clonedDfColumnsToDrop)

for name in clonedRawAisFilteredDf.columns:
  clonedRawAisFilteredDf = clonedRawAisFilteredDf.withColumnRenamed(name, name.replace('_internal_', ''))

# COMMAND ----------

# DBTITLE 1,Define formatted_message Schema
from pyspark.sql.types import StructField, StructType, StringType, IntegerType, DoubleType
schemaDefined = StructType([StructField('f', StructType([
  StructField('altitudeDFO', StructType([StructField('ais_value', IntegerType()), StructField('decoded_text', StringType())])),
  StructField('assignedDFO', StructType([StructField('ais_value', IntegerType()), StructField('decoded_text', StringType())])),
  StructField('atonTypeDFO', StructType([StructField('ais_value', IntegerType()), StructField('decoded_text', StringType())])),
  StructField('calendarDateDFO', StructType([StructField('dateInMillis', IntegerType()), StructField('textDate', StringType())])),
  StructField('callsign', StringType(), True),
  StructField('classBBandFlagDFO', StructType([StructField('ais_value', IntegerType()), StructField('decoded_text', StringType())])),
  StructField('classBDisplayFlagDFO', StructType([StructField('ais_value', IntegerType()), StructField('decoded_text', StringType())])),
  StructField('classBDscFlagDFO', StructType([StructField('ais_value', IntegerType()), StructField('decoded_text', StringType())])),
  StructField('classBMsg22FlagDFO', StructType([StructField('ais_value', IntegerType()), StructField('decoded_text', StringType())])),
  StructField('classBUnitFlagDFO', StructType([StructField('ais_value', IntegerType()), StructField('decoded_text', StringType())])),
  StructField('cogDFO', StructType([StructField('ais_value', IntegerType()), StructField('decoded_text', StringType())])),
  StructField('commStateDFO', StructType([StructField('ais_value', IntegerType()), StructField('decoded_text', StringType())])),
  StructField('commStateSelectorFlagDFO', StructType([StructField('ais_value', IntegerType()), StructField('decoded_text', StringType())])),
  StructField('dest', StringType(), True),
  StructField('destination', IntegerType(), True),
  StructField('dimBowDFO', StructType([StructField('ais_value', IntegerType()), StructField('decoded_text', StringType())])),
  StructField('dimPortDFO', StructType([StructField('ais_value', IntegerType()), StructField('decoded_text', StringType())])),
  StructField('dimStarboardDFO', StructType([StructField('ais_value', IntegerType()), StructField('decoded_text', StringType())])),
  StructField('dimSternDFO', StructType([StructField('ais_value', IntegerType()), StructField('decoded_text', StringType())])),
  StructField('draughtDFO', StructType([StructField('ais_value', IntegerType()), StructField('decoded_text', StringType())])),
  StructField('dteDFO', StructType([StructField('ais_value', IntegerType()), StructField('decoded_text', StringType())])),
  StructField('etaDFO', StructType([StructField('dateInMillis', IntegerType()), StructField('textDate', StringType())])),
  StructField('gnssPosStatusDFO', StructType([StructField('ais_value', IntegerType()), StructField('decoded_text', StringType())])),  
  StructField('imo', IntegerType(), True),
  StructField('lat', StructType([StructField('ais_value', IntegerType()), StructField('decoded_text', StringType())])),
  StructField('lon', StructType([StructField('ais_value', IntegerType()), StructField('decoded_text', StringType())])),
  StructField('message', StringType(), True),
  StructField('modeFlagDFO', StructType([StructField('ais_value', IntegerType()), StructField('decoded_text', StringType())])),
  StructField('msgId', IntegerType(), True),
  StructField('name', StringType(), True),
  StructField('nameExt', StringType(), True),
  StructField('navStatusDFO', StructType([StructField('ais_value', IntegerType()), StructField('decoded_text', StringType())])),
  StructField('offPositionDFO', StructType([StructField('ais_value', IntegerType()), StructField('decoded_text', StringType())])),
  StructField('posAccDFO', StructType([StructField('ais_value', IntegerType()), StructField('decoded_text', StringType())])),
  StructField('posDFO', StructType([StructField('latitude', DoubleType()), StructField('longitude', DoubleType())])),
  StructField('posTypeDFO', StructType([StructField('ais_value', IntegerType()), StructField('decoded_text', StringType())])),
  StructField('position', StructType([StructField('latitude', DoubleType()), StructField('longitude', DoubleType())])),
  StructField('positionDFO', StructType([StructField('latitude', DoubleType()), StructField('longitude', DoubleType())])),
  StructField('raimDFO', StructType([StructField('ais_value', IntegerType()), StructField('decoded_text', StringType())])),
  StructField('repeatDFO', StructType([StructField('ais_value', IntegerType()), StructField('decoded_text', StringType())])),
  StructField('retransmitDFO', StructType([StructField('ais_value', IntegerType()), StructField('decoded_text', StringType())])),
  StructField('rotDFO', StructType([StructField('ais_value', IntegerType()), StructField('decoded_text', StringType())])),
  StructField('seqNum', IntegerType(), True),
  StructField('shipTypeDFO', StructType([StructField('ais_value', IntegerType()), StructField('decoded_text', StringType())])),
  StructField('slotTimeoutDFO', IntegerType(), True),
  StructField('sogDFO', StructType([StructField('ais_value', IntegerType()), StructField('decoded_text', StringType())])),  
  StructField('specialManIndicatorDFO', StructType([StructField('ais_value', IntegerType()), StructField('decoded_text', StringType())])),
  StructField('syncStateDFO', StructType([StructField('ais_value', IntegerType()), StructField('decoded_text', StringType())])),
  StructField('transmissionControlDFO', StructType([StructField('ais_value', IntegerType()), StructField('decoded_text', StringType())])),
  StructField('trueHeadingDFO', StructType([StructField('ais_value', IntegerType()), StructField('decoded_text', StringType())])),  
  StructField('userId', StringType(), True),
  StructField('utcSecDFO', StructType([StructField('ais_value', IntegerType()), StructField('decoded_text', StringType())])),
  StructField('versionDFO', StructType([StructField('ais_value', IntegerType()), StructField('decoded_text', StringType())])),
  StructField('virtualDFO', StructType([StructField('ais_value', IntegerType()), StructField('decoded_text', StringType())]))
]))])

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
  
fieldsFormattedMsg = flattenSchema(schemaDefined)
fieldsGeneral = flattenSchema(rawAisFilteredDf.schema)

# COMMAND ----------

# DBTITLE 1,Build FieldName:Type Dict
dictFormattedMsgTypes = dict(i.split(':') for i in fieldsFormattedMsg)
prefixesToExclude =("eventHub", "system", "formatted_message")
dictGeneralFieldList = [x for x in fieldsGeneral if not x.startswith(prefixesToExclude)] 
dictGeneralFieldTypes = dict(i.split(':') for i in dictGeneralFieldList)
dictFieldTypes = {}
dictFieldTypes.update(dictGeneralFieldTypes)
if(columnFilters.find("f.") > -1):
  dictFieldTypes.update(dictFormattedMsgTypes)
else:
  dictFieldTypes['formatted_message'] =  'StringType'

# COMMAND ----------

# DBTITLE 1,Quote String Columns Only *(modified, copied from notebook 930583085522719)
from pyspark.sql.functions import regexp_replace,expr
#Get list of StringCols
for col in columnNamesFilters:
  stringCols = [columnNamesFilters[c] for c in columnNamesFilters if dictFieldTypes[c] == "StringType"]
#Add Backticks to ColumnNames if it contains period
stringCols = ['`' + c + '`' if "." in c else c for c in stringCols]
dfCols = ['`' + c + '`' if "." in c else c for c in clonedRawAisFilteredDf.columns] 

#Add quotes to string columns only
from pyspark.sql.functions import col, lit, concat
colsWithConcat = [concat(lit('"'), regexp_replace(col(c),'"','\\"'), lit('"')).alias(c.replace('`','')) if c in stringCols else col(c) for c in dfCols]
finalDf = clonedRawAisFilteredDf.select(*colsWithConcat)
#finalDf = finalDf.withColumn('Formatted_message', regexp_replace('Formatted_message', '"', '""'))
#finalDf = finalDf.withColumn('Formatted_message', expr("substring(Formatted_message, 2, length(Formatted_message)-2)"))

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

# DBTITLE 1,Generate Container SAS Policy
from azure.storage.blob import generate_container_sas,ContainerSasPermissions,AccessPolicy
from datetime import datetime
from dateutil.relativedelta import relativedelta
access_policy = AccessPolicy(permission=ContainerSasPermissions(read=True, list=True),
                                expiry=datetime.utcnow() + relativedelta(months=2),
                                start=datetime.utcnow() - relativedelta(minutes=1))
                                
identifiers = {runId: access_policy}

container_client.set_container_access_policy(signed_identifiers=identifiers)

# COMMAND ----------

# DBTITLE 1,Generate SasUrl
from azure.storage.blob import generate_container_sas,ContainerSasPermissions
from datetime import datetime
from dateutil.relativedelta import relativedelta
sasUrl = generate_container_sas(
       container_client.account_name,
       container_client.container_name,
       account_key=container_client.credential.account_key,       
       policy_id=runId       
   )

# COMMAND ----------

# DBTITLE 1,Mount Container
storageSourceUrl = f"wasbs://{str(runId)}@{container_client.account_name}.blob.core.windows.net/"
extraConfig = {f'fs.azure.account.key.{container_client.account_name}.blob.core.windows.net': container_client.credential.account_key}
tempPathToMount = "/mnt/{0}".format(runId)
dbutils.fs.mount(source = storageSourceUrl, mount_point = tempPathToMount, extra_configs = extraConfig)

# COMMAND ----------

tempPathToMount

# COMMAND ----------

# DBTITLE 1,Export to CSV + sort by timestamp
#added sortWithinPartitions command to order by timestamp within the CSV files (as per user request)
finalDf.drop("MMSI").repartition("date").sortWithinPartitions("timestamp", ascending=True)\
              .write\
              .partitionBy("date")\
              .csv(path=tempPathToMount,\
                   mode="overwrite",\
                   header= True,\
                   emptyValue="",\
                   quote= "\u0000")

# COMMAND ----------

# DBTITLE 1,Rename CSV Files
def renameCsv(folder, partition, new_path=tempPathToMount):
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
      newPath=f"dbfs:{new_path}/{year}_{month}_{day}.csv"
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

# MAGIC %md
# MAGIC The following cells commented are a sample to get the message_type 5 of each mmsi/date, based on the extract done above. The code gets the list of unique MMSIs per day extracted above and gets the respective messages of type 5 for those MMSIs. The data is exported into different files than the ones from above.<br>
# MAGIC NOTE: This operation needs the MMSI column and if an alias name is used for MMSI, replace it in the cells.

# COMMAND ----------

 from pyspark.sql.functions import first
 distinctMmsiDate=finalDf.groupBy("date","MMSI").agg(first("date"),first("MMSI")).select("date","MMSI")

# COMMAND ----------

# DBTITLE 1,Select type5 messages with attributes and criteria
 data5Df = spark.sql("""
SELECT
  mmsi,
  date_format(timestamp, "yyyyMMdd") as date,
  timestamp as Timestamp,
  raw_message,
  message_id,
  CASE WHEN originator IS NOT NULL THEN concat('"', replace(originator, '"', '\\"'), '"') ELSE originator END as originator
FROM raw_ais
WHERE
  timestamp BETWEEN "2018-01-01T00:00:00" AND "2020-12-31T23:59:59"
  AND message_id IN (5)
  AND decodedSuccessfully = true
  AND source = 'T-AIS'
  AND originator NOT IN ('FRO', 'GBR', 'GE', 'GI', 'MA', 'ME', 'SWE', 'TN', 'UA', 'XEE', 'XLS', 'XNS', 'XSP', 'RUS');
 """)

# COMMAND ----------

 from pyspark.sql.functions import get_json_object
  newcols = [c + '_cloned' for c in data5Df.columns]
  cloned5DfFilteredDf = data5Df.toDF(*newcols)
#If no columnFilters is selected, generate columnFilters will all columns
if(data5Df.columns == ""):
   prefixOfColsToExclude = ("eventHub", "system")
   columnFilters = ';'.join([c for c in data5Df.columns if not c.startswith(prefixOfColsToExclude)])

# clonedRawAisFilteredDf = clonedRawAisFilteredDf.withColumn("_internal_date", date_format(clonedRawAisFilteredDf["timestamp_cloned"], "yyyyMMdd"))
columnNamesFilters = {}
if(data5Df.columns != ""):  
   firstLoopFlag = True
   for cols in data5Df.columns:
     if cols != "":
       colsList = cols.split(",")
       if(len(colsList) > 0):      
         columnName = colsList[0].strip()    
         if(len(colsList) > 1):
           columnNameAlias = colsList[1].strip()
         else:
           columnNameAlias = columnName
       columnNamesFilters[columnName] = columnNameAlias
       columnName = columnName + "_cloned"      
       columnNameAlias = "_internal_" + columnNameAlias      
       if columnName.startswith("f."):
         cloned5DfFilteredDf = cloned5DfFilteredDf.withColumn(columnNameAlias,
                                                                    get_json_object(cloned5DfFilteredDf["formatted_message_cloned"],
                                                                                    columnName.replace("f.", "$.")))
       else:
         cloned5DfFilteredDf = cloned5DfFilteredDf.withColumn(columnNameAlias, cloned5DfFilteredDf[columnName])
        
# # more filters can be added at this point, if wanted, by adding filter commands in SQL syntax as in the example below. 
# # To note that the columns names to use in the SQL filter expression must be selected as a column to be exported in the inputs and in case an alias is defined the alias name should be used (otherwise the filter will not recognise the column name)
# # Example: clonedRawAisFilteredDf = clonedRawAisFilteredDf.filter("hub_id == 'NCA_TEST' AND (f.imo_alias == 234441 OR f.imo_alias == 344521)")

#clonedRawAisFilteredDf = clonedRawAisFilteredDf.orderBy(df.timestamp.asc())

# COMMAND ----------

clonedDfAllCols = cloned5DfFilteredDf.columns
 clonedDfColumnsToDrop = [x for x in clonedDfAllCols if x.endswith("_cloned")]
 cloned5DfFilteredDf = cloned5DfFilteredDf.drop(*clonedDfColumnsToDrop)

 for name in cloned5DfFilteredDf.columns:
   cloned5DfFilteredDf = cloned5DfFilteredDf.withColumnRenamed(name, name.replace('_internal_', ''))

# COMMAND ----------

 fieldsGeneral = flattenSchema(cloned5DfFilteredDf.schema)
 dictGeneralFieldList = [x for x in fieldsGeneral] 
 dictGeneralFieldTypes = dict(i.split(':') for i in dictGeneralFieldList)
 dictFieldTypes = {}
 dictFieldTypes.update(dictGeneralFieldTypes)
 print (dictFieldTypes)

# COMMAND ----------

print(columnNamesFilters)

# COMMAND ----------

from pyspark.sql.functions import regexp_replace,expr
#Get list of StringCols
for col in columnNamesFilters:
  # stringCols = [columnNamesFilters[c] for c in columnNamesFilters if dictFieldTypes[c] == "StringType"]
  stringCols = [columnNamesFilters[c] for c in columnNamesFilters if dictFieldTypes.get(c, "") == "StringType"]
#Add Backticks to ColumnNames if it contains period
stringCols = ['`' + c + '`' if "." in c else c for c in stringCols]
dfCols = ['`' + c + '`' if "." in c else c for c in cloned5DfFilteredDf.columns] 

#Add quotes to string columns only
from pyspark.sql.functions import col, lit, concat
colsWithConcat = [concat(lit('"'), regexp_replace(col(c),'"','\\"'), lit('"')).alias(c.replace('`','')) if c in stringCols else col(c) for c in dfCols]
# final5Df = clonedRawAisFilteredDf.select(*colsWithConcat)
final5Df = cloned5DfFilteredDf.select(*colsWithConcat)
#final5Df = final5Df.withColumn('formatted_message', regexp_replace('formatted_message', '"', '""'))
#final5Df = final5Df.withColumn('formatted_message', expr("substring(formatted_message, 2, length(formatted_message)-2)"))
final5Df.display()

# COMMAND ----------

from pyspark.sql.functions import col
final5Df_trimmed = final5Df.withColumn("date", F.expr("TRIM(BOTH '\"' FROM date)"))
matchedData5Df=final5Df_trimmed.alias("a").join(distinctMmsiDate.alias("b")).where((col("a.MMSI") == col("b.MMSI")) & (col("a.date") == col("b.date"))).select("a.*")

# COMMAND ----------

 only5ExportPath = tempPathToMount + "/msgtype5/"
 matchedData5Df\
 .withColumn("originator", regexp_replace('originator','""', '"'))\
 .withColumn("raw_message", regexp_replace("raw_message", "[\n\r]", ""))\
 .sort("timestamp", ascending=True)\
 .drop("mmsi") \
 .repartition("date")\
 .write\
 .partitionBy("date")\
 .format("csv")\
 .option("header", "true")\
 .option("mode", "overwrite")\
 .option("nullValue",None)\
 .option("quote","")\
 .option("escape","")\
 .option("timestampFormat", "yyyy-MM-dd HH:mm:ss")\
 .save(only5ExportPath)

# COMMAND ----------

for entity in dbutils.fs.ls(only5ExportPath):  
  if "date=" in entity.name:
    partition = entity.name.replace("partition=", "").replace("/","")    
    renameCsv(entity.path, partition, only5ExportPath)
  if entity.isFile() and entity.name.startswith("_"):
    dbutils.fs.rm(entity.path)

# COMMAND ----------

# DBTITLE 1,Unmount Container
dbutils.fs.unmount(mount_point = tempPathToMount)

# COMMAND ----------

# DBTITLE 1,Print SAS URL
sasUrl = "https://{0}.blob.core.windows.net/{1}?{2}".format(container_client.account_name, container_client.container_name, sasUrl)
print(sasUrl)
