# Databricks notebook source
# MAGIC %md
# MAGIC #Instructions
# MAGIC
# MAGIC ###Objective
# MAGIC The notebook serves as a template for performing some filtering and exporting data from the Long Term Storage (LTS) archive to CSV file. The notebook allows the following.
# MAGIC  - Filter the LTS table by start date and end date
# MAGIC  - Select the columns to export as CSV and give alias names to the exported columns
# MAGIC  - Filter the LTS table by checking if the latitude and longitude of the position falls within a user-defined polygon
# MAGIC  - Exported data will be saved in a storage (one CSV file generated for each day within the start and end date of the export or one single CSV file) and the user will receive a SAS (Shared Access Signature) URL to access the data during 2 months from the creation (data can be accessed using the Azure Storage Explorer https://azure.microsoft.com/en-us/features/storage-explorer/#features)
# MAGIC
# MAGIC ###Inputs
# MAGIC The inputs for the notebook are set in cell "Set Inputs" below. The inputs are the following:
# MAGIC   
# MAGIC   | Parameter Name | Description |
# MAGIC   | -------------- | ----------- |
# MAGIC   | Start date | Start date to filter the LTS table in UTC. Format yyyy-MM-ddTHH:mm:ss. If empty, no lower filter will be applied.|
# MAGIC   | End date | End date to filter the LTS table in UTC. Format yyyy-MM-ddTHH:mm:ss. If empty, no upper filter will be applied.|
# MAGIC   | Columns to export | List of columns to be exported to the CSV file.|
# MAGIC   | Polygon |Select the polygon to filter the latitudes and longitudes thats falls within. More instructions in the cell "Instruction to define a Polygon and get its GeoJson?" |
# MAGIC   | Country of origin | Filter based on the 'countryOfOrigin' column. Filter set in the widget at the top. |
# MAGIC   | Source | Filter based on the 'source' column. Filter set in the widget at the top. |
# MAGIC   | Export type | Select whether to extract the data in separate files (one file per day) or to a single file (max: 50M rows) |
# MAGIC   | Quote symbol | Select whether the text fields to be encoded with double quotes |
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
# MAGIC
# MAGIC ###Running the notebook
# MAGIC
# MAGIC 1. Attach the data-extraction cluster to the notebook from the top right corner and run the first 8 cells to make the widgets visible on top of the notebook. If the widgets are visible on top of the notebook, proceed to step 2.
# MAGIC 2. Select the columns to be exported and the filters to be applied from the widgets on top of the notebook. It is important to select the columns used in filtering from the "Columns to export" list in order for the filters to be applied. If there is a need to use one filter, "selectAll" option must be unchecked before selecting other values.
# MAGIC 3. If there is a need to filter with geoJSON area, follow the instructions on cell 11 and replace geoJsonString with the new geoJsonString from geojson.io
# MAGIC 4. If there is a need to rename the columns selected from the list, follow the instructions on cell 18 and replace the rename_map with a dictionary mapping the old name to the new name of the column as in the example
# MAGIC 5. If there is a need to filter the columns selected that do not appear on the widgets on top of the notebook, follow the instructions on cell 19. It is important to use the new name for the columns that have been renamed.
# MAGIC 6. Select the columns that need to be quoted on cell 20.
# MAGIC 7. When all the above steps have been completed according to the needs of the export, click on "Run all" button on top of the notebook. 
# MAGIC 8. When the process is completed, scroll to the last cell of the notebook where the SAS url for the export can be found.

# COMMAND ----------

# DBTITLE 1,Extraction method (User can hide this cell)
dbutils.widgets.dropdown("Export type", "One file per day", ["Single file", "One file per day"])

exportType = dbutils.widgets.get("Export type")

# COMMAND ----------

# DBTITLE 1,Quote symbol (User can hide this cell)
dbutils.widgets.dropdown("Quote symbol", '"', ['"', "'"])

quoteSymbol = dbutils.widgets.get("Quote symbol")

# COMMAND ----------

# DBTITLE 1,Filters widgets (User can hide this cell)
dbutils.widgets.text("Start date", "2021-01-01T00:00:00")
dbutils.widgets.text("End date", "2021-01-02T00:00:00")

startDate = dbutils.widgets.get("Start date")
endDate = dbutils.widgets.get("End date")

# COMMAND ----------

# DBTITLE 1,Validate Inputs (User can hide this cell)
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

# DBTITLE 1,Partition filters (User can hide this cell)
start_year = startDateToExport.year
end_year = endDateToExport.year

years_list = list(range(start_year, end_year + 1))
year_partitions = ",".join(map(str, years_list))

partitionQuery = f"year in ({year_partitions})"

if start_year == end_year:
    start_year, start_week, _ = startDateToExport.isocalendar()
    end_year, end_week, _ = endDateToExport.isocalendar()

    weeks_list = list(range(start_week, end_week + 1))
    week_partitions = ",".join(map(str,weeks_list))

    partitionQuery = f"year in ({year_partitions}) and week in ({week_partitions})"

# COMMAND ----------

# DBTITLE 1,Extraction columns widget (checkbox) (User can hide this cell)
columnList = ["selectAll", "shipParticulars_ids_imdate", "shipParticulars_thetisDescription", "position_altitude", "original_originator", "shipParticulars_shipType", "shipParticulars_dimensions_beam", "position_heading", "original_navigationalStatus", "shipParticulars_callSign", "shipParticulars_ids_mmsi", "position_quality_doppler", "original_messageId", "shipParticulars_ids_csd", "shipParticulars_ids_imo", "position_rateOfTurn", "original_shipType", "shipParticulars_dimensions_lengthOverall", "shipParticulars_name", "position_longitude", "position_navigationalStatus", "shipParticulars_flagState", "position_cog", "position_geoAreas", "timestamp", "shipParticulars_ids_ir", "position_sog", "original_responseType", "year", "shipParticulars_thetisCode", "position_quality_accurate", "original_messageType", "week", "shipParticulars_ids_xr", "position_latitude", "source", "originator", "messageType", "created_on", "systemSource", "countryOfOrigin"]

dbutils.widgets.multiselect("Columns to export", "selectAll", columnList)

columnFilters = dbutils.widgets.get("Columns to export")

if columnFilters != "" and "selectAll" not in columnFilters:
    columnFilters = [col.strip() for col in columnFilters.split(',')]
    # Use `countryOfOrigin_condition` wherever `filterExpression` was being used
elif columnFilters != "" and "selectAll" in columnFilters and len(columnFilters.split(',')) > 1:
    raise RuntimeError("Columns - Uncheck 'selectAll' when other values are selected")
else:
    columnFilters = "*"

# COMMAND ----------

# DBTITLE 1,Source and CountryOfOrigin filter (User can hide this cell)
sourceList = ["selectAll", "Sat-AIS", "EUNAVFOR", "VMS", "Ship-AIS", "T-AIS", "LRIT", "MRS"]

dbutils.widgets.multiselect("Source", "selectAll", sourceList)

sourceFilter = dbutils.widgets.get("Source")

if sourceFilter != "" and "selectAll" not in sourceFilter:
    sourcelist = sourceFilter.split(',')
    source_condition = "source IN ({})".format(','.join(f"'{item}'" for item in sourcelist))
    # Use `source_condition` wherever `filterExpression` was being used
elif sourceFilter != "" and "selectAll" in sourceFilter and len(sourceFilter.split(',')) > 1:
    print(1)
    raise RuntimeError("Source - Uncheck 'selectAll' when other values are selected")
else:
    source_condition = "1=1"

countriesList = [
    "selectAll", "AD", "AE", "AF", "AG", "AI", "AL", "AM", "AN", "AO", "AR", "AT", "AU", "AW", "AZ", 
    "BA", "BB", "BD", "BE", "BF", "BG", "BH", "BJ", "BM", "BN", "BO", "BR", "BS", "BT", "BZ", "CA", 
    "CD", "CG", "CH", "CI", "CK", "CL", "CM", "CN", "CO", "CR", "CU", "CV", "CW", "CX", "CY", "CZ", 
    "DE", "DJ", "DK", "DM", "DO", "DZ", "EC", "EE", "EG", "ER", "ES", "ET", "EU", "FI", "FJ", "FK", 
    "FM", "FO", "FR", "GA", "GB", "GD", "GE", "GF", "GH", "GI", "GL", "GM", "GN", "GP", "GQ", "GR", 
    "GT", "GW", "GY", "HK", "HN", "HR", "HT", "HU", "ID", "IE", "IL", "IM", "IN", "IO", "IQ", "IR", 
    "IS", "IT", "JM", "JO", "JP", "KE", "KH", "KI", "KM", "KN", "KP", "KR", "KW", "KY", "KZ", "LA", 
    "LB", "LC", "LI", "LK", "LR", "LS", "LT", "LU", "LV", "LY", "MA", "MC", "MD", "ME", "MG", "MH", 
    "MK", "MM", "MN", "MO", "MP", "MQ", "MR", "MS", "MT", "MU", "MV", "MW", "MX", "MY", "MZ", "NA", 
    "NC", "NE", "NG", "NI", "NL", "NO", "NP", "NR", "NU", "NZ", "OM", "PA", "PE", "PF", "PG", "PH", 
    "PK", "PL", "PM", "PN", "PR", "PS", "PT", "PW", "PY", "QA", "RE", "RO", "RS", "RU", "RW", "SA", 
    "SB", "SC", "SD", "SE", "SG", "SH", "SI", "SK", "SL", "SM", "SN", "SO", "SR", "ST", "SV", "SY", 
    "SZ", "TC", "TD", "TF", "TG", "TH", "TJ", "TL", "TM", "TN", "TO", "TR", "TT", "TV", "TW", "TZ", 
    "UA", "US", "UY", "VC", "VE", "VG", "VN", "VU", "WF", "WS", "XE", "XL", "XN", "XR", "XS", "XV", 
    "XX", "YE", "ZA", "ZM"
]

dbutils.widgets.multiselect("Country of origin", "selectAll", countriesList)

countryOfOriginFilter = dbutils.widgets.get("Country of origin")

if countryOfOriginFilter != "" and "selectAll" not in countryOfOriginFilter:
    countryOfOriginlist = countryOfOriginFilter.split(',')
    countryOfOrigin_condition = "CountryOfOrigin IN ({})".format(','.join(f"'{item}'" for item in countryOfOriginlist))
    # Use `countryOfOrigin_condition` wherever `filterExpression` was being used
elif countryOfOriginFilter != "" and "selectAll" in countryOfOriginFilter and len(countryOfOriginFilter.split(',')) > 1:
    print(1)
    raise RuntimeError("CountryOfOrigin - Uncheck 'selectAll' when other values are selected")
else:
    countryOfOrigin_condition = "1=1"

# Combine conditions into a single filterExpression
filterExpression = " AND ".join(cond for cond in [source_condition, countryOfOrigin_condition] if cond)

# COMMAND ----------

# DBTITLE 1,Instruction to define a Polygon and get its GeoJson? 
# MAGIC %md
# MAGIC - Go to https://geojson.io/ and follow the instructions in the screenshot below (other tools can be used to generate the GeoJson as long as the GeoJson string input in the "GeoJson filter" cell complies with the expected structure of the GeoJson)
# MAGIC <br>
# MAGIC <br>
# MAGIC <img src="files/tables/GeoJsonSelector.png" alt="GeoJsonSelector Image" width="1200px"/>
# MAGIC <br>
# MAGIC <br>
# MAGIC - Copy the JSON and paste it to the geoJsonString variable in the "GeoJson filter" cell below

# COMMAND ----------

# DBTITLE 1,GeoJson filter
#Set GeoJson string
# example : geoJsonString="""{"type":"FeatureCollection","features":[{"type":"Feature","properties":{"shape":"Polygon","name":"Unnamed Layer","category":"default"},"geometry":{"type":"Polygon","coordinates":[[[-74.007993,40.717635],[-74.009537,40.715229],[-74.005034,40.713279],[-73.995727,40.714287],[-73.995855,40.7177],[-74.002418,40.718285],[-74.007993,40.717635]]]},"id":"01c65511-759e-42b5-8882-700352d4a291"}]}"""
# NOTE: The id of the GeoJson is not used so you can set it as an empty value, but the structure of the GeoJson needs to be maintained

geoJsonString=""""""

# COMMAND ----------

# DBTITLE 1,Display Polygon (User can hide this cell)
import folium
if(geoJsonString != ""):  
  f = folium.Figure(height=400)
  m1 = folium.Map(zoom_start=10).add_to(f)
  m1.add_child(folium.LatLngPopup())
  layer = folium.GeoJson(geoJsonString).add_to(m1)
  m1.fit_bounds(layer.get_bounds())
  display(m1)

# COMMAND ----------

# DBTITLE 1,Construct Polygon (User can hide this cell)
import geojson
from shapely.geometry import Point, Polygon
if(geoJsonString != ""):
  objGeoJson = geojson.loads(geoJsonString)
  coordinates = objGeoJson.features[0].geometry.coordinates[0]  
  polygon = Polygon([tuple(coordinate) for coordinate in coordinates])  

# COMMAND ----------

# DBTITLE 1,Query canonic_position (User can hide this cell)
canonicPositionDf = spark.table("`ship-track_silver`.canonic_position")

canonicPositionFilteredDf = canonicPositionDf\
                  .filter(partitionQuery)\
                  .filter((canonicPositionDf.timestamp >= startDateToExport)\
                           & (canonicPositionDf.timestamp <= endDateToExport))\
                  .filter(filterExpression)\
                  .select(*columnFilters)

# COMMAND ----------

# DBTITLE 1,Function PointWithinPolygon (User can hide this cell)
from pyspark.sql.types import BooleanType
from pyspark.sql.functions import struct
point_within_polygon_udf = udf(lambda row: True if polygon.contains(Point(row[0],row[1])) else False, BooleanType())

# COMMAND ----------

# DBTITLE 1,Extract specific polygon (User can hide this cell)
if(geoJsonString != ""):
  #Filter latitude and longitude columns that have null values
  canonicPositionFilteredDf = canonicPositionFilteredDf.na.drop(subset=["position_longitude","position_latitude"])
  canonicPositionFilteredDf = canonicPositionFilteredDf.filter(point_within_polygon_udf(struct([canonicPositionFilteredDf["position_longitude"], canonicPositionFilteredDf["position_latitude"]])))

# COMMAND ----------

# DBTITLE 1,Convert position_geoAreas into string type (User can hide this cell)
from pyspark.sql.functions import concat_ws
if("position_geoAreas" in canonicPositionFilteredDf.columns):
  canonicPositionFilteredDf = canonicPositionFilteredDf.withColumn("position_geoAreas", concat_ws(',', 'position_geoAreas'))

# COMMAND ----------

# DBTITLE 1,Exclude eventHub, system, imdate_bucket columns (User can hide this cell)
colsToExcludePrefixes = ("eventHub_", "system_", "imdate_bucket")
canonicPositionDfAllCols = canonicPositionFilteredDf.columns
dropCols = [x for x in canonicPositionDfAllCols if x.startswith(colsToExcludePrefixes)]
canonicPositionFilteredDf = canonicPositionFilteredDf.drop(*dropCols)

# COMMAND ----------

# Use the rename_map to rename the columns selected in the previous steps. 
# DO NOT rename "timestamp" column as this will create issues later in the notebook
# Rename_map should look like this: rename_map = {"old_name": "new_name", ...}
# eg remame_map = {"mmsi": "mmsi_number"}
# If the column is not in the columnList, it will be skipped

rename_map = {
}

for old_name, new_name in rename_map.items():
    if old_name in columnList and old_name in canonicPositionFilteredDf.columns:
        canonicPositionFilteredDf = canonicPositionFilteredDf.withColumnRenamed(old_name, new_name)
    else:
        print(f"Skipping column '{old_name}': Not found in DataFrame or not in approved list.")

# COMMAND ----------

# DBTITLE 1,Extra filters
# more filters can be added at this point, if wanted, by uncommenting the following line of code and adding filter commands in SQL syntax as in the example below. 
# To note that the columns names to use in the SQL filter expression must be selected as a column to be exported in the inputs and in case an alias is defined the alias name should be used (otherwise the filter will not recognise the column name)
# Example: canonicPositionFilteredDf = canonicPositionFilteredDf.filter("messageType == 5 AND "ship_particulars_ids_mmsi" == 123456789")

# canonicPositionFilteredDf = canonicPositionFilteredDf.filter()

# COMMAND ----------

from pyspark.sql.functions import col, expr, regexp_replace

def quote_columns(df, columns, quoteSymbol='"'):
    for column in columns:
        # Quote with double quotes first, escaping inner quotes by doubling them
        df = df.withColumn(
            column,
            expr(f"""concat('"', regexp_replace({column}, '"', '""'), '"')""")
        )

    # If the desired quote symbol is single quote, replace the outer and escaped quotes
    if quoteSymbol == "'":
        for column in columns:
            df = df.withColumn(
                column,
                regexp_replace(col(column), '"', "'")
            )
    return df

# Example usage
columns_to_quote = []
canonicPositionFilteredDf = quote_columns(canonicPositionFilteredDf, columns_to_quote, quoteSymbol)

# COMMAND ----------

# DBTITLE 1,Create Container (User can hide this cell)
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

# DBTITLE 1,Generate Container SAS Policy (User can hide this cell)
from azure.storage.blob import generate_container_sas, ContainerSasPermissions, AccessPolicy
from datetime import datetime
from dateutil.relativedelta import relativedelta

access_policy = AccessPolicy(permission=ContainerSasPermissions(read=True, list=True),
                                expiry=datetime.utcnow() + relativedelta(months=2),
                                start=datetime.utcnow() - relativedelta(minutes=1))
                                
identifiers = {runId: access_policy}

container_client.set_container_access_policy(signed_identifiers=identifiers)

# COMMAND ----------

# DBTITLE 1,Generate SAS URL (User can hide this cell)
sasUrl = generate_container_sas(
   container_client.account_name,
   container_client.container_name,
   account_key=container_client.credential.account_key,       
   policy_id=runId
)

# COMMAND ----------

# DBTITLE 1,Extract in single file or separate file each day (User can hide this cell)
from pyspark.sql.functions import collect_set, date_format, col
#Always select timestamp column for patitioning
storage_path = f"abfss://{str(runId)}@{container_client.account_name}.dfs.core.windows.net"

if (exportType == 'Single file') and canonicPositionFilteredDf.count() < 50000000:
    canonicPositionFilteredDf.sort('timestamp').coalesce(1).write.csv(path=storage_path, mode="append", header=True,quote="",emptyValue="",escapeQuotes=False)

    #Rename the file
    for entity in dbutils.fs.ls(storage_path):
        countCsv=0  
        if entity.isFile() and entity.name.startswith("_"):
            dbutils.fs.rm(entity.path)

        if entity.isFile() and entity.name.startswith("part-") and entity.name.endswith(".csv"):
            countCsv=countCsv+1
            oldPath=entity.path
            newPath=f"abfss://{str(runId)}@{container_client.account_name}.dfs.core.windows.net/lts_export.csv"

    if countCsv == 1:
        dbutils.fs.mv(oldPath, newPath)
    else:
        print(f"WARNING count {countCsv} csv ")

else:
    canonicPositionFilteredDf = canonicPositionFilteredDf.withColumn("date", date_format(canonicPositionFilteredDf.timestamp, "yyyyMMdd"))

    dates = canonicPositionFilteredDf.select(collect_set("date")).first()[0]
    storage_path = f"abfss://{str(runId)}@{container_client.account_name}.dfs.core.windows.net"

    for d in dates:
        #Create dataframe for each day
        temp_df = canonicPositionFilteredDf.filter(col('date')==d).drop("date")

        #Write dataframe into the container
        temp_df.sort('timestamp').coalesce(1).write.csv(path=storage_path,mode="append",header=True,quote="",emptyValue="",escapeQuotes=False)
        
        #Rename the file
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

# DBTITLE 1,Print SAS URL (User can hide this cell)
sasUrl = f"https://{container_client.account_name}.blob.core.windows.net/{container_client.container_name}?{sasUrl}"
print(sasUrl)
