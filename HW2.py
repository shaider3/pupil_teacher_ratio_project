#!/usr/bin/env python
# coding: utf-8

# In[1]:


from pyspark.sql import SparkSession
from pyspark.sql.functions import col, when
from pyspark.sql.functions import count
from pyspark.sql.functions import avg
from pyspark.sql.functions import max, min
import matplotlib.pyplot as plt
import os


# In[2]:


spark=SparkSession.builder.remote("sc://localhost").getOrCreate()
spark


# In[3]:


df_2015_2016=spark.read.csv("/home/analytics4220/Fizza:)/filtered_2015_2016.csv", header=True)
df_2018_2019=spark.read.csv("/home/analytics4220/Fizza:)/filtered_2018_2019.csv", header=True)


# In[4]:


df_2015_2016.show(5)
df_2018_2019.show(5)


# In[5]:


df_2015_2016.select("Name","School Pupil-Teacher").show()
df_2018_2019.select("Name","School Pupil-Teacher").show()


# In[6]:


df_2015_2016 = df_2015_2016.withColumn(
    "School Pupil-Teacher",
    when(
        col("School Pupil-Teacher").rlike("^[0-9.]+$"),
        col("School Pupil-Teacher").cast("float")
    )
)

df_2018_2019 = df_2018_2019.withColumn(
    "School Pupil-Teacher",
    when(
        col("School Pupil-Teacher").rlike("^[0-9.]+$"),
        col("School Pupil-Teacher").cast("float")
    )
)


# In[7]:


df_2015_2016 = df_2015_2016.filter(
    col("School Pupil-Teacher").isNotNull()
)

df_2018_2019 = df_2018_2019.filter(
    col("School Pupil-Teacher").isNotNull()
)


# In[8]:


df_2015_2016 = df_2015_2016.dropna(subset=["School Pupil-Teacher"])
df_2018_2019 = df_2018_2019.dropna(subset=["School Pupil-Teacher"])


# In[9]:


df_2015_2016.printSchema()
df_2018_2019.printSchema()


# In[10]:


df_2015_2016.filter(df_2015_2016["School Pupil-Teacher"]>15).show()
df_2018_2019.filter(df_2018_2019["School Pupil-Teacher"]>15).show()


# In[11]:


df_2015_2016.withColumn(
    "Adjusted Ratio",
    col("School Pupil-Teacher")+1
)

df_2018_2019.withColumn(
    "Adjusted Ratio",
    col("School Pupil-Teacher")+1
)

df_2015_2016.show()
df_2018_2019.show()


# In[12]:


df_2015_2016.groupBy("Name")\
    .agg(count("*").alias("Total_Records"))\
    .show()

df_2018_2019.groupBy("Name")\
    .agg(count("*").alias("Total_Records"))\
    .show()


# In[13]:


df_2015_2016.agg(
    avg("School Pupil-Teacher").alias("Average_Ratio")
).show()

df_2018_2019.agg(
    avg("School Pupil-Teacher").alias("Average_Ratio")
).show()


# In[14]:


df_2015_2016.select(
    max("School Pupil-Teacher").alias("Max_Ratio"),
    min("School Pupil-Teacher").alias("Min_Ratio")
).show()

df_2018_2019.select(
    max("School Pupil-Teacher").alias("Max_Ratio"),
    min("School Pupil-Teacher").alias("Min_Ratio")
).show()


# In[15]:


df1 = df_2015_2016.select("School Pupil-Teacher").toPandas()
df2 = df_2018_2019.select("School Pupil-Teacher").toPandas()

data = [
    df1["School Pupil-Teacher"].max(),
    df1["School Pupil-Teacher"].min(),
    df1["School Pupil-Teacher"].mean(),
    df2["School Pupil-Teacher"].max(),
    df2["School Pupil-Teacher"].min(),
    df2["School Pupil-Teacher"].mean()
]

labels = [
    "2015-16 Max", "2015-16 Min", "2015-16 Avg",
    "2018-19 Max", "2018-19 Min", "2018-19 Avg"
]

plt.figure()
plt.bar(labels, data)
plt.xticks(rotation=45)
plt.title("Student-Teacher Ratio Comparison")
plt.tight_layout()
plt.show()

