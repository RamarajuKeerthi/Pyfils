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


"""
import os
import urllib.request
import ssl

urldata = urllib.request.urlopen("https://randomuser.me/api/0.8/?results=5",context=ssl._create_unverified_context()).read().decode('utf-8')

print(urldata)






urldf = spark.read.json(sc.parallelize([urldata]))
urldf.show()
urldf.printSchema()

from pyspark.sql.functions import *

explodedf = (urldf
             .withColumn("results" , expr("explode(results)"))
             .withColumn("location",expr("results.user.location.city")))

explodedf.show()
explodedf.printSchema()

"""




data = [
    ("a", "aa"),
    ("b", "bb"),
    ("b", "ccc"),
    ("a", "aaa"),
    ("bb", "bbb"),
    ("cc", "ccc"),
]
df=spark.sparkContext.parallelize(data).toDF(["child","parent"])
df.show()
#df1   =    df
#df1.show()

df2  = df.withColumnRenamed("child","child1").withColumnRenamed("parent","parent1")
df2.show()

innerjoin = df.join (df2, df["parent"] == df2["child1"],"inner")
innerjoin.show()


finaldf = innerjoin.drop("child1").withColumnRenamed("parent1","GrandParent")
finaldf.show()




















