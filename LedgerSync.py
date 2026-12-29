# Databricks notebook source
"""LedgerSync: test payment corrections, refunds and retries using synthetic cents."""
from uuid import uuid4
from pyspark.sql import Window, functions as F

schema = 'ledger_' + uuid4().hex[:12]
spark.sql(f'CREATE SCHEMA {schema}')
target = schema + '.payments'
print(target)
initial = spark.range(100000).selectExpr(
    'id AS payment_id', '1 AS revision', '1000 + id % 100 AS cents',
    "'settled' AS state")
initial.write.format('delta').saveAsTable(target)

# 10k refunds, 10k corrections, 5k inserts, 5k stale events and 1k retries.
changes = spark.range(25000).selectExpr(
    'IF(id < 20000,id,id+80000) AS payment_id',
    'IF(id < 20000,2,1) AS revision',
    '1000 + id % 100 + IF(id >= 10000 AND id < 20000,100,0) AS cents',
    "IF(id < 10000,'refunded','settled') AS state")
stale = initial.where('payment_id >= 30000 AND payment_id < 35000').selectExpr(
    'payment_id','0 AS revision','1L AS cents',"'refunded' AS state")
raw = changes.unionByName(stale).unionByName(changes.where('payment_id < 1000'))
raw.write.format('delta').saveAsTable(schema + '.events')
events = spark.table(schema + '.events')
assert events.count() == 31000
unique = events.distinct()
# Fail closed on conflicting versions in the source batch.
assert unique.groupBy('payment_id','revision').count().where('count > 1').count() == 0
w = Window.partitionBy('payment_id').orderBy(F.desc('revision'))
latest = unique.withColumn('rn',F.row_number().over(w)).where('rn=1').drop('rn')
latest.createOrReplaceTempView('ledger_updates')


def apply_batch():
    spark.sql(f'''MERGE INTO {target} AS t USING ledger_updates AS s
        ON t.payment_id = s.payment_id
        WHEN MATCHED AND s.revision > t.revision THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *''').collect()


def balance():
    return tuple(spark.sql(f'''SELECT count(*),count(DISTINCT payment_id),
        count_if(state='refunded'),sum(IF(state='settled',cents,0))
        FROM {target}''').first())


apply_batch()
before = balance()
assert before == (105000,105000,10000,100702500), before
spark.table(target).write.format('delta').saveAsTable(schema + '.before_retry')
apply_batch()
after = balance()
assert before == after
original = spark.table(schema + '.before_retry')
current = spark.table(target)
assert current.exceptAll(original).count() == 0
assert original.exceptAll(current).count() == 0
print('PASS | rows, keys, refunds, net cents',after)
display(current.groupBy('state').agg(F.count('*').alias('payments'),F.sum('cents').alias('gross_cents')))
