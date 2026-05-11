from pyspark.sql import SparkSession

from pyspark.sql.functions import *

from pyspark.sql.window import Window

# -----------------------------------

# Spark Session

# -----------------------------------

spark = SparkSession.builder.appName('"Employee Data Pipeline"').getOrCreate()

# -----------------------------------

# Read CSV Files

# -----------------------------------

df_emp = spark.read.csv('data/employees.csv', header=True, inferSchema=True)
df_dept = spark.read.csv('data/departments.csv', header=True, inferSchema=True)

print("\n✅ Raw Employee Data")
df_emp.show()
df_dept.show()

# -----------------------------------

# Data Cleaning

# -----------------------------------

df_emp = df_emp.fillna({
    'name': 'unknown',
    'salary': 0
})

# Remove duplicates using id
df_emp = df_emp.dropDuplicates(['id'])

# Convert salary datatype
df_emp = df_emp.withColumn('salary', col('salary').cast('int'))



# -----------------------------------

# Filter invalid salary

# -----------------------------------

df_emp = df_emp.filter(col('salary') > 0)

print("\n✅ Cleaned Employee Data")
df_emp.show()

# -----------------------------------

# JOIN

# -----------------------------------

joined_df = df_emp.join(df_dept, on='dept_id', how='left')

print("\n✅ Joined Data")
joined_df.show()

# -----------------------------------

# Salary Category

# -----------------------------------

joined_df = joined_df.withColumn(
    'salary catogory', 
    when(col('salary') >= 52000, 'high')
    .when(col('salary') >= 47000, 'Medium') 
    .otherwise('Low')
)

print("\n✅ Salary Categories")
joined_df.show()


# -----------------------------------

# Average Salary Per Department

# -----------------------------------

print("\n🎯 Average Salary Per Department")
joined_df.groupBy('dept_name')\
.avg('salary')\
.show()


# -----------------------------------

# Gender Count

# -----------------------------------

print("\n🎯 Gender Count Per Department")

joined_df.groupBy('dept_id', 'gender').count().show()


# ----------------------------------------------------------------------
# -----------------------------------

# Spark SQL

# -----------------------------------

joined_df.createOrReplaceTempView('employees')

# result1 = spark.sql("""
# select name, salary
# from employees
# where salary > 50000
# """)

# print("\n🎯 Employees with salary > 50000")
# result1.show()


# 🧠 Ab next level — REAL SQL ANALYTICS
# TASK 1 — Average Salary Per Department
# result2 = spark.sql("""
# select dept_name, avg(salary) as avg_salary 
# from employees
# group by dept_name
# """)
# print("\n🎯 Average Salary Per Department")
# result2.show()

# 🎯 TASK 2 — Highest Salary
# result3 = spark.sql("""
# select max(salary) as highest_salary
# from employees
# """)

# print("\n🎯 Highest Salary")
# result3.show()

# 🎯 TASK 3 — Count Employees Per Department
# result4 = spark.sql("""
# select dept_name, count(*)
# from employees
# group by dept_name
# """)
# print("\n🎯 total employees")
# result4.show()

# 🎯 TASK 4 — Order By Salary
# result5 = spark.sql("""
# select dept_name, name, salary
# from employees
# order by salary desc
# """)

# print("\n🎯 Salary Ranking")
# result5.show()

# 🎯 TASK — Rank Employees By Salary
# result6 = spark.sql("""
# select dept_name, name, salary, 
# rank() over(partition by dept_name order by salary desc) as salary_rank
# from employees
# """)

# print("\n🎯 Department-wise Salary Rank")
# result6.show()

# 🎯 ROW_NUMBER()
# result7 = spark.sql("""
# select dept_name, name, salary, 
# row_number() over(partition by dept_name order by salary desc) as row_num
# from employees
# """)
# print("\n🎯 ROW_NUMBER Example")
# result7.show()

# 🎯 DENSE_RANK()
# result8 = spark.sql("""
# select dept_name, name, salary, 
# dense_rank() over(partition by dept_name order by salary desc) as dans_rank
# from employees
# """)
# print("\n🎯 DENSE_RANK Example")
# result8.show()

# Top 2 employees per department

# result9 = spark.sql("""
# select *
# from(
# select dept_name, name, salary,
# row_number() over(partition by dept_name order by salary desc) as rn
# from employees
# )
# where rn <= 2
# """)

# print("\n🎯 Top 2 Employees Per Department")
# result9.show()


# 🔥 Running Total / Cumulative Sum
# result10 = spark.sql("""
# select dept_name, name, salary, 
# sum(salary) over(order by salary) as running_salary
# from employees
# """)

# print("\n🎯 Running Total Salary")
# result10.show()


df = df_emp.filter(df_emp.salary > 40000)
# df.show()
# df.count()
# df.collect()
df.cache()
df.show()
print(df.rdd.getNumPartitions())
df = df.repartition(4)
print(df.rdd.getNumPartitions())


# -------------------------------------------------------------------------------------------------

# Window Function

# Top Employee Per Department

# -----------------------------------

# window_spec = Window.partitionBy('dept_id').orderBy(col('salary').desc())
# ranked_df = joined_df.withColumn('rank', row_number().over(window_spec))
# top_emp = ranked_df.filter(col('rank') == 1)

# print("\n🎯 Top Employee Per Department")

# top_emp.show()



# -----------------------------------

# ANTI JOIN

# Departments with no employees

# -----------------------------------
# print("\n🎯 Departments with NO Employees")
# df_dept.join(df_emp, on='dept_id', how='left_anti').show()



# -----------------------------------

# Save Output

# -----------------------------------

# joined_df.write.mode('overwrite').parquet("output/employee_pipeline_output")
# joined_df.write.csv('output/employee_pipeline_output', header=True, mode='overwrite')

# print("\n✅ Pipeline Completed Successfully")

# -----------------------------------

# Stop Spark

# -----------------------------------

spark.stop()