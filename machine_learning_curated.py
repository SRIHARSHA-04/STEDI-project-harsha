import sys
from awsglue.transforms import *
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.job import Job
from pyspark.sql.functions import col

## @params: [JOB_NAME]
args = getResolvedOptions(sys.argv, ['JOB_NAME'])

sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session
job = Job(glueContext)
job.init(args['JOB_NAME'], args)

trusted_accelerometer_df=spark.read.json("s3://stedi-human-balance-sri/trusted/trusted_accelerometer/")

trusted_step_trainer_df=spark.read.json("s3://stedi-human-balance-sri/trusted/trusted_step_trainer/")

machine_learning_curated_df=trusted_accelerometer_df.join(trusted_step_trainer_df,col("timeStamp")==col("sensorReadingTime"),"inner").select(
    col("timeStamp"),
    col("user"),
    col("x"),
    col("y"),
    col("z"),
    col("distanceFromObject"))
    
machine_learning_curated_df.write.mode("overwrite").json("s3://stedi-human-balance-sri/curated/machine_learning_curated/")
job.commit()