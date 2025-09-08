import os
import urllib.request
import ssl

import pyspark.sql.functions


# ======================================================================================

from pyspark import SparkConf, SparkContext
from pyspark.sql import SparkSession
from pyspark.sql.functions import *
import sys


python_path = sys.executable
os.environ['PYSPARK_PYTHON'] = python_path
os.environ['HADOOP_HOME'] ="hadoop"
os.environ['JAVA_HOME'] = r'C:\Users\Priyanka\.jdks\corretto-18.0.2'
######################🔴🔴🔴################################

#os.environ['PYSPARK_SUBMIT_ARGS'] = '--packages com.datastax.spark:spark-cassandra-connector_2.12:3.5.1 pyspark-shell'
#os.environ['PYSPARK_SUBMIT_ARGS'] = '--packages org.apache.spark:spark-avro_2.12:3.5.4 pyspark-shell'
#os.environ['PYSPARK_SUBMIT_ARGS'] = '--packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.4 pyspark-shell'


conf = SparkConf().setAppName("pyspark").setMaster("local[*]").set("spark.driver.host","localhost").set("spark.default.parallelism", "1")
sc = SparkContext(conf=conf)

spark = SparkSession.builder.getOrCreate()

spark.read.format("csv").load("data/test.txt").toDF("Success").show(20, False)

##################🔴🔴🔴🔴🔴🔴 -> DON TOUCH ABOVE CODE -- TYPE BELOW ####################################
""""
data = [
    (0, "06-26-2011", 300.4, "Exercise", "Gymnas ticsPro", "cash"),
    (1, "05-26-2011", 200.0, "Exercise Band", "Weigh tlifting", "credit"),
    (2, "06-01-2011", 300.4, "Exercise", "Gymnastics Pro", "cash"),
    (3, "06-05-2011", 100.0, "Gymnastics", "Rings", "credit"),
    (4, "12-17-2011", 300.0, "Team Sports", "Field", "cash"),
    (5, "02-14-2011", 200.0, "Gymnastics", None, "cash"),
    (6, "06-05-2011", 100.0, "Exercise", "Rings", "credit"),
    (7, "12-17-2011", 300.0, "Team Sports", "Field", "cash"),
    (8, "02-14-2011", 200.0, "Gymnastics", None, "cash")
]
df1 = spark.createDataFrame(data,("id","tdate","amt","category","product","spendby"))
df1.show()

ra= df1.selectExpr("id",
                   "split(tdate,'-')[2] as year",
                   "concat(amt,'+zeyo') as amt",
                   "upper(category) as category",
                   "product",
                   "case when spendby='cash' then 0 else 1 end as status"
                  )
ra.show()
print("===============dataframe_calling====================")

fill=spark.read.format("parquet").load("file5.parquet")
fill.show()

fill.createOrReplaceTempView("covid")
spark.sql("select * from covid where city='%Mc%'").show()

data1 = [
    (1, "ram"),
    (2, "raj"),
    (3, "ra"),
    (7, "rsm")

]
df1 = spark.createDataFrame(data1,("id","name"))
df1.show()
data2 = [
    (1, "mouse"),
    (5, "mobil"),
    (7, "laptop")


]
df = spark.createDataFrame(data2,"id","name")
df.show()

rr=df1.join(df,["id"],"inner")
rr.show()

"""
from pyspark.sql.window import Window
from pyspark.sql.functions import *

"""
data2 = [
    ("dept1", 1000),
    ("dept1", 700),
    ("dept1", 500),
    ("dept2", 400),
    ("dept2", 300),
    ("dept3", 200),
    ("dept3", 100)

]
df=spark.createDataFrame(data2,("department","salary"))
df.show()
wcreate = Window.partitionBy("department").orderBy(col("salary").desc())
r=df.withColumn("rnk" , dense_rank().over(wcreate))
r.show()
s = r.filter("rnk=2")
s.show()
s.drop("rnk").show()

"""
from pyspark.sql.window import Window
from pyspark.sql.functions import *
data=[
    ( 1, "Alice",	70000 ,	10  ) ,
    ( 2, "Bob",     81000,	10   ) ,
    ( 3, "Carol",   75000,	10   ) ,
    ( 4, "Dan",	    90000,	20   ) ,
    ( 5, "Eva",	    90000,	20   ) ,
    ( 6, "Frank",	88000,	20   ) ,
    ( 7, "Grace",	79000,	30   ) ,
    ( 8, "Helen",	82000,	30  )
]
fs=spark.createDataFrame(data,("EMP_ID","EMP_NAME","SALARY","DEPARTMENT_ID"))
fs.show()


wcreate = Window.partitionBy("DEPARTMENT_ID").orderBy(col("SALARY").desc())
r=fs.withColumn("rnk" , dense_rank().over(wcreate))
r.show()
s = r.filter("rnk=1")
s.show()
e=s.drop("rnk")
e.show()
#wcreatee = Window.partitionBy("DEPARTMENT_ID").orderBy(col("SALARY").desc())
df=e.withColumn("rnk1" , dense_rank().over(wcreate))
df.show()


