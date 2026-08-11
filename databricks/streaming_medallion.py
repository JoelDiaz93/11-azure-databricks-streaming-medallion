# Databricks notebook source
from pyspark.sql.functions import col, from_json, window, avg
from pyspark.sql.types import StructType,StructField,IntegerType,StringType

# COMMAND ----------
# La conexión Kafka/Event Hubs debe cargarse desde un secret scope, NO desde texto versionado.
EH_NAMESPACE=dbutils.secrets.get('eventhubs','namespace')
EH_NAME=dbutils.secrets.get('eventhubs','name')
SASL=dbutils.secrets.get('eventhubs','sasl-jaas-config')
BOOTSTRAP=f'{EH_NAMESPACE}.servicebus.windows.net:9093'
raw=(spark.readStream.format('kafka').option('kafka.bootstrap.servers',BOOTSTRAP).option('subscribe',EH_NAME).option('kafka.security.protocol','SASL_SSL').option('kafka.sasl.mechanism','PLAIN').option('kafka.sasl.jaas.config',SASL).load())

# COMMAND ----------
bronze_df=raw.select(col('timestamp').alias('ingest_timestamp'),col('partition'),col('offset'),col('value').cast('string').alias('raw_json'))
bronze_query=(bronze_df.writeStream.format('delta').outputMode('append').option('checkpointLocation','/mnt/checkpoints/weather_bronze').toTable('bronze_weather'))

# COMMAND ----------
schema=StructType([StructField('temperature',IntegerType()),StructField('humidity',IntegerType()),StructField('windSpeed',IntegerType()),StructField('windDirection',StringType()),StructField('precipitation',IntegerType()),StructField('conditions',StringType())])
silver_df=(spark.readStream.table('bronze_weather').select(col('ingest_timestamp'),from_json(col('raw_json'),schema).alias('data')).select('ingest_timestamp','data.*'))
silver_query=(silver_df.writeStream.format('delta').outputMode('append').option('checkpointLocation','/mnt/checkpoints/weather_silver').toTable('silver_weather'))

# COMMAND ----------
gold_df=(spark.readStream.table('silver_weather').withWatermark('ingest_timestamp','5 minutes').groupBy(window(col('ingest_timestamp'),'1 minute'),col('conditions')).agg(avg('temperature').alias('avg_temperature'),avg('humidity').alias('avg_humidity'),avg('windSpeed').alias('avg_wind_speed')))
gold_query=(gold_df.writeStream.format('delta').outputMode('append').option('checkpointLocation','/mnt/checkpoints/weather_gold').toTable('gold_weather'))
