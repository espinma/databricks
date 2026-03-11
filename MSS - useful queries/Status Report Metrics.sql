-- Databricks notebook source
-- DBTITLE 1,Cell 1 - Data Volume metric
select * from (
select CONCAT(source,originator) as originator, left(timestamp,10) AS REP_DATE, 
count(*) as AIS
from canonic_position
where originator in ( 'EFCA','EU_LRIT_DC','RHLuxspaceProd','XEE','XSP','starhub.guardiacostiera.gov.it', 'aisemsa03' ) and 
(timestamp BETWEEN current_date()-30 AND current_date()) and 
created_on < current_date()
group by CONCAT(source,originator), LEFT(timestamp,10)
order by LEFT(timestamp,10) asc
)
pivot 
(
   sum(ais)
   for originator in (
   'T-AISstarhub.guardiacostiera.gov.it' AS TAIS_MARES, 
   'T-AISaisemsa03' AS TAIS_NO,
   'T-AISRHLuxspaceProd' AS TAIS_LUX,    
   'Sat-AISXEE' AS SAIS_EE, 
   'Sat-AISaisemsa03' AS SAIS_NO,
   'Sat-AISXSP' AS SAIS_SP,
   'VMSEFCA' AS VMS, 
   'LRITEU_LRIT_DC' AS LRIT) 
)
where rep_date <> current_date()
order by rep_date

-- COMMAND ----------

-- DBTITLE 1,Cell 2 - Data Latency Metric
select * from (
select CONCAT(source,originator) as originator, left(timestamp,10) AS REP_DATE, 
avg(EXTRACT(SECOND FROM CREATED_ON-timestamp)
+EXTRACT(MINUTE FROM CREATED_ON-timestamp)*60
+EXTRACT(HOUR FROM CREATED_ON-timestamp)*3600)/ 100000 as latency
from canonic_position
where originator in ( 'EFCA','EU_LRIT_DC','RHLuxspaceProd','XEE','XSP','starhub.guardiacostiera.gov.it', 'aisemsa03' ) and 
(timestamp BETWEEN current_date()-30 AND current_date()) and 
created_on < current_date()
group by CONCAT(source,originator), LEFT(timestamp,10)
order by LEFT(timestamp,10) asc
)
pivot 
(
   sum(LATENCY)
   for originator in (
   'T-AISstarhub.guardiacostiera.gov.it' AS TAIS_MARES, 
   'T-AISaisemsa03' AS TAIS_NO,
   'T-AISRHLuxspaceProd' AS TAIS_LUX,    
   'Sat-AISXEE' AS SAIS_EE, 
   'Sat-AISaisemsa03' AS SAIS_NO,
   'Sat-AISXSP' AS SAIS_SP,
   'VMSEFCA' AS VMS, 
   'LRITEU_LRIT_DC' AS LRIT) 
)
where rep_date <> current_date()
order by rep_date

-- COMMAND ----------

-- DBTITLE 1,Cell 3 - Transmittion time metric
select rep_date, sum(below) as below, sum(above) as above, avg(average)*1000 as average
from (
select * from(
select rep_date, metric2, count(metric2) as total, avg(time) as average
from (
select left(timestamp,10) AS REP_DATE,
    case when (EXTRACT(SECOND FROM created_on-eventhub_timestamp)+EXTRACT(MINUTE FROM created_on-eventhub_timestamp)*60+EXTRACT(HOUR FROM created_on-  eventhub_timestamp)*3660)/100000 <= '0.00005' then 'below'
    when (EXTRACT(SECOND FROM created_on-eventhub_timestamp)+EXTRACT(MINUTE FROM created_on-eventhub_timestamp)*60+EXTRACT(HOUR FROM created_on-eventhub_timestamp)*3660)/100000 > '0.00005' then 'above'
    end as metric2,
    (EXTRACT(SECOND FROM created_on-eventhub_timestamp)+EXTRACT(MINUTE FROM created_on-eventhub_timestamp)*60+EXTRACT(HOUR FROM created_on-eventhub_timestamp)*3660)/100000 as time
from canonic_position 
where (timestamp BETWEEN current_date()-30 AND current_date()) and 
created_on < current_date())
group by REP_DATE,metric2
)
pivot 
(
   sum(total)
   for metric2 in (
   'below' AS below, 
   'above' AS above) 
))
where rep_date < current_date()
group by rep_date
order by rep_date

-- COMMAND ----------


