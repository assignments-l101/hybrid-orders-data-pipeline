# شرح ملف `src/spark_loader.py` سطرًا سطرًا

## 1. الفكرة العامة

ملف `spark_loader.py` هو مسار معالجة الملفات الكبيرة في المشروع. عندما يقرر `file_router.py` أن الملف أكبر من الحد، يستدعي `main.py` هذا الملف لتشغيل PySpark.

دورة العمل فيه هي:

```text
إنشاء SparkSession
→ قراءة CSV باستخدام Schema ثابت
→ ضبط quote وescape لحقل items_json
→ حساب عدد الصفوف والتقسيمات
→ تحميل كل السجلات إلى orders_raw
→ تطبيق quality_rules.py عبر UDF
→ إرسال كل Partition إلى Validated أو Quarantine
→ Bulk Upsert للطبقة النهائية
→ تجميع Metrics صغيرة
→ التحقق من الاتساق
→ إيقاف Spark
```

النسخة الحالية مصممة خصيصًا لتجنب `repartition()` الكامل؛ لأن إعادة تقسيم ملف 12.354 GB قد تنشئ Shuffle كبيرًا وتستهلك مساحة القرص المؤقت.

---

# أولًا: الاستيرادات

## السطر 1

```python
"""Distributed loader for large CSV files using Spark DataFrame API."""
```

هذا وصف الملف. معناه أن الملف Loader موزع للملفات الكبيرة، ويستخدم DataFrame API الخاص بـSpark.

---

## السطر 2

```python
from __future__ import annotations
```

يسمح باستخدام Type Hints الحديثة بطريقة مرنة. لا ينفذ أي معالجة على البيانات.

---

## السطر 4

```python
import hashlib
```

يستورد خوارزمية Hash. يستخدمها الكود في السطر 136 لإنشاء `record_hash` لكل سجل مقبول.

البصمة تساعد على معرفة هل السجل تغير منذ آخر تشغيل أم بقي كما هو.

---

## السطر 5

```python
import json
```

يستخدم للتعامل مع JSON في مواضع متعددة:

```text
تحويل items إلى JSON نصي
قراءة corrections_json
تحويل raw_record إلى JSON
بناء fingerprint_payload
```

---

## السطر 6

```python
import os
```

يستخدم لقراءة متغير البيئة `SPARK_LOCAL_DIR`، وهو المسار الذي يستخدمه Spark للملفات المؤقتة.

في تشغيلك تم ضبطه إلى:

```powershell
$env:SPARK_LOCAL_DIR = "D:\spark-temp"
```

---

## السطر 7

```python
import time
```

يستخدم لقياس زمن التشغيل وإنشاء وقت الإدخال `ingested_at`.

---

## السطر 8

```python
from collections import Counter
```

يستورد `Counter` لحساب تكرار أنواع الأخطاء.

مثلًا:

```text
INVALID_EMAIL
MISSING_CUSTOMER_ID
CORRUPTED_ITEMS_JSON
```

---

## السطر 9

```python
from pathlib import Path
```

يستخدم للتعامل مع مسار الملف وقراءة حجمه في `load_large_with_spark`.

---

## السطر 10

```python
from typing import Any
```

يستخدم Type Hint مرنًا لبعض المتغيرات التي قد تكون Row أو Dictionary أو كائن PyMongo.

---

## السطر 12

```python
from pyspark import StorageLevel
```

يستورد `StorageLevel` من PySpark، لكنه غير مستخدم في النسخة الحالية.

وجوده لا يؤثر على التشغيل. كان يمكن استخدامه مع `persist()` أو `cache()`، لكن الكود الحالي لا يثبت DataFrame بهذا الأسلوب، لتجنب استهلاك ذاكرة وقرص إضافيين.

إذا سألك الدكتور عنه، قل إن الاستيراد غير مستخدم في المسار النهائي ويمكن تنظيفه، لكن لا يمثل جزءًا من منطق المعالجة الحالي.

---

## السطر 13

```python
from pyspark.sql import DataFrame, SparkSession
```

يستورد:

| العنصر | الاستخدام |
|---|---|
| `SparkSession` | إنشاء نقطة الدخول إلى Spark |
| `DataFrame` | نوع PySpark، لكنه غير مستخدم صراحة في النسخة الحالية |

---

## السطر 14

```python
from pyspark.sql.functions import col, lit, monotonically_increasing_id, struct, to_json, udf
```

يستورد دوال DataFrame:

| الدالة | وظيفتها في الملف |
|---|---|
| `col` | الإشارة إلى عمود بالاسم |
| `lit` | إنشاء قيمة ثابتة تضاف لكل صف |
| `monotonically_increasing_id` | إنشاء رقم صف موزع |
| `struct` | تجميع عدة أعمدة في Struct واحد لتمريره إلى UDF أو تحويله إلى JSON |
| `to_json` | تحويل Struct إلى نص JSON |
| `udf` | تسجيل دالة Python كدالة Spark UDF |

---

## الأسطر 15 إلى17

```python
from pyspark.sql.types import (
    ArrayType, DoubleType, LongType, StringType, StructField, StructType,
)
```

تستورد أنواع Schema الخاصة بـSpark.

| النوع | الاستخدام |
|---|---|
| `ArrayType` | تعريف `error_codes` كمصفوفة نصوص |
| `DoubleType` | تعريف مبالغ وتكاليف مالية |
| `LongType` | مستورد لكنه غير مستخدم مباشرة في Schema الحالية |
| `StringType` | تعريف الحقول النصية |
| `StructField` | تعريف عمود داخل Struct |
| `StructType` | بناء Schema كاملة |

---

## السطر 19

```python
from config.settings import EXPECTED_COLUMNS, Settings
```

يستورد قائمة الأعمدة المتوقعة وكلاس الإعدادات.

`EXPECTED_COLUMNS` تربط هذا الملف بمخطط المشروع الموحد:

```text
order_id ... items_json
```

أما `Settings` فيحمل إعدادات MongoDB وSpark واسم Connector.

---

## السطر 20

```python
from .metrics import RunMetrics
```

يستورد كلاس العدادات الخاص بالتشغيل.

---

## السطر 21

```python
from .mongo_setup import upsert_documents
```

يستورد دالة Bulk Upsert من طبقة MongoDB.

هذا يعني أن Spark لا يكرر منطق Upsert، بل يعيد استخدام الدالة المركزية الموجودة في `mongo_setup.py`.

---

## السطر 22

```python
from .quality_rules import clean_record
```

يستورد دالة التنظيف المركزية.

نفس قواعد الجودة تُستخدم داخل Python Batch وداخل PySpark، وهذا يحافظ على اتساق النتائج بين المحركين.

---

# ثانيًا: تعريف Schemas

## السطر 25

```python
RAW_SCHEMA = StructType([
    StructField(column, StringType(), True)
    for column in EXPECTED_COLUMNS
])
```

يبني Schema للبيانات الخام.

لكل عمود متوقع ينشئ `StructField` من نوع String وقابل للقيمة الفارغة `True`.

سبب جعل Raw كلها نصوصًا هو الحفاظ على القيمة الواردة كما هي قبل تطبيق قواعد التنظيف والتحويل.

إذا حدثت قيمة مثل:

```text
٧٠٦٠٠٠٫٠
```

تبقى نصًا في Raw، ثم تتعامل معها `quality_rules.py`.

---

## السطر 26

```python
CLASSIFIED_SCHEMA = StructType([
```

يبدأ Schema الناتجة بعد تطبيق قواعد الجودة.

هذه ليست Schema المصدر فقط؛ بل تحتوي الأعمدة الأصلية مع حقول الجودة الإضافية.

---

## الأسطر 27 إلى36

```python
StructField("order_id", StringType(), True),
StructField("order_date", StringType(), True),
StructField("status", StringType(), True),
StructField("customer_id", StringType(), True),
StructField("customer_name", StringType(), True),
StructField("customer_phone", StringType(), True),
StructField("customer_email", StringType(), True),
StructField("city", StringType(), True),
StructField("district", StringType(), True),
StructField("delivery_type", StringType(), True),
```

تعرف الحقول النصية الأساسية الخاصة بالطلب والعميل والعنوان والتوصيل.

---

## السطر 37

```python
StructField("delivery_cost", DoubleType(), True),
```

يعرف تكلفة التوصيل كرقم عشري.

إذا كانت القيمة غير قابلة للتحويل، تعيد `_as_float` القيمة `None`.

---

## الأسطر 38 و39

```python
StructField("payment_method", StringType(), True),
StructField("payment_status", StringType(), True),
```

يعرف وسيلة الدفع وحالة الدفع كنصوص.

---

## السطر 40

```python
StructField("payment_amount", DoubleType(), True),
```

يعرف مبلغ الدفع كرقم عشري.

---

## السطر 41

```python
StructField("currency", StringType(), True),
```

يعرف العملة كنص، مثل:

```text
YER
```

---

## السطر 42

```python
StructField("total_amount", DoubleType(), True),
```

يعرف إجمالي الطلب كرقم عشري.

---

## السطر 43

```python
StructField("items_json", StringType(), True),
```

يبقي عناصر الطلب كنص JSON في الناتج.

بعد تحليل JSON في `clean_record`، يعيد `_classify` العناصر إلى JSON نصي مرة أخرى حتى يمكن تخزينها في Spark وMongoDB.

---

## الأسطر 44 إلى47

```python
StructField("quality_status", StringType(), True),
StructField("error_codes", ArrayType(StringType()), True),
StructField("error_details", StringType(), True),
StructField("corrections_json", StringType(), True),
```

هذه حقول الجودة:

| الحقل | وظيفته |
|---|---|
| `quality_status` | `valid` أو `corrected` أو `quarantined` |
| `error_codes` | قائمة أنواع الأخطاء |
| `error_details` | وصف مختصر للأخطاء |
| `corrections_json` | التصحيحات التي تمت بصيغة JSON نصية |

---

## السطر 48

```python
])
```

يغلق تعريف Schema المصنفة.

---

# ثالثًا: دالة `_as_float`

## السطر 51

```python
def _as_float(value: Any) -> float | None:
```

تعرف دالة مساعدة لتحويل قيمة إلى رقم عشري أو إرجاع `None`.

---

## السطر 52

```python
try:
```

يبدأ محاولة التحويل بأمان.

---

## السطران 53 و54

```python
return float(value) if value is not None and value != "" else None
```

إذا كانت القيمة موجودة وليست نصًا فارغًا، يحاول تحويلها إلى `float`.

أمثلة:

```text
"5000.0" → 5000.0
""       → None
None     → None
```

---

## السطران 55 و56

```python
except (TypeError, ValueError):
    return None
```

إذا كانت القيمة غير قابلة للتحويل، لا ينهار البرنامج؛ بل يعيد `None`.

هذا يحافظ على استمرار تصنيف بقية الحقول، بينما تسجل قواعد الجودة مشكلة القيمة عند الحاجة.

---

# رابعًا: دالة `_classify`

## السطر 58

```python
def _classify(row: dict[str, Any]) -> tuple[Any, ...]:
```

تعرف دالة تصنيف صف واحد.

تستقبل صفًا، وتعيد Tuple مرتبة تتوافق تمامًا مع `CLASSIFIED_SCHEMA`.

---

## السطران 59 و60

```python
if hasattr(row, "asDict"):
    row = row.asDict(recursive=True)
```

Spark يمرر أحيانًا كائن `Row` وليس Dictionary عاديًا.

إذا كان الكائن يملك `asDict`، يحوله إلى Dictionary متداخل بشكل Recursive.

هذا الإصلاح مهم لأن `clean_record` مكتوبة للتعامل مع قاموس.

---

## السطر 61

```python
result = clean_record(row)
```

يمرر الصف إلى قواعد الجودة في `quality_rules.py`.

هناك تحدث عمليات مثل:

```text
تطبيع الأرقام العربية
فحص البريد والهاتف
تحليل items_json
فحص التاريخ
إعادة حساب الإجماليات
تحديد valid/corrected/quarantined
```

---

## الأسطر 62 إلى68

```python
return (
    result.get("order_id"), result.get("order_date"), result.get("status"),
    result.get("customer_id"), result.get("customer_name"), result.get("customer_phone"),
    result.get("customer_email"), result.get("city"), result.get("district"),
    result.get("delivery_type"), _as_float(result.get("delivery_cost")),
    result.get("payment_method"), result.get("payment_status"), _as_float(result.get("payment_amount")),
    result.get("currency"), _as_float(result.get("total_amount")),
```

تعيد الحقول الأصلية بالترتيب المحدد في `CLASSIFIED_SCHEMA`.

القيم المالية تمر عبر `_as_float` حتى تكون متوافقة مع `DoubleType`.

استخدام `result.get(...)` بدل `result[...]` يمنع KeyError عندما يكون حقل مفقودًا؛ إذ يعيد `None`.

---

## السطر 69

```python
json.dumps(
    result.get("items", result.get("items_json")),
    ensure_ascii=False
),
```

يحول عناصر الطلب إلى JSON نصي.

إذا وجدت نتيجة التنظيف مفتاح `items`، يستخدم القائمة المحللة. وإذا لم يوجد، يستخدم `items_json`.

`ensure_ascii=False` يحافظ على العربية بدل تحويلها إلى Unicode escapes.

---

## السطران 70 و71

```python
result.get("quality_status"), result.get("error_codes", []),
result.get("error_details", ""),
json.dumps(result.get("corrections", []), ensure_ascii=False),
```

تكمل الدالة حقول التصنيف:

```text
الحالة
قائمة الأخطاء
تفاصيل الأخطاء
قائمة التصحيحات بصيغة JSON
```

---

## السطر 72

```python
)
```

يغلق Tuple الناتج من `_classify`.

يجب أن يكون ترتيب القيم مطابقًا لترتيب `CLASSIFIED_SCHEMA`؛ وإلا قد توضع قيمة في عمود خاطئ.

---

# خامسًا: دالة `_write_final_partition`

## السطر 75

```python
def _write_final_partition(
    rows: Any,
    settings: Settings,
    run_id: str,
    source_file: str
):
```

تعرف دالة تكتب Partition واحدًا إلى MongoDB.

هذه الدالة لا تستقبل DataFrame كاملًا؛ بل تستقبل Iterator من صفوف Partition.

---

## السطر 76

```python
"""Write one Spark partition to MongoDB without a DataFrame-wide shuffle."""
```

يوضح التصميم الأساسي:

> اكتب Partition واحدًا دون إعادة تقسيم DataFrame كاملًا.

هذا هو سبب إزالة `repartition()` من النسخة النهائية.

---

## السطر 77

```python
from pymongo import MongoClient
```

يستورد MongoClient داخل الدالة، أي داخل سياق Executor/Partition.

وضع الاستيراد داخل الدالة يقلل العمل عند تحميل الوحدة، ويجعل كل Partition ينشئ اتصاله عند بدء الكتابة.

---

## السطر 79

```python
client = MongoClient(settings.mongo_uri)
```

ينشئ اتصال MongoDB من داخل مهمة Partition.

في تشغيلك النهائي كان العنوان:

```text
mongodb://127.0.0.1:27018
```

---

## السطر 80

```python
database = client[settings.mongo_database]
```

يفتح قاعدة البيانات المحددة في الإعدادات، مثل:

```text
orders_pipeline_big
```

---

## الأسطر 81 و82

```python
validated = database["orders_validated"]
quarantine = database["orders_quarantine"]
```

يحصل على مرجع إلى مجموعتي النتائج النهائية.

لا يكتب هذا المسار إلى `orders_raw`؛ لأن Raw يتم تحميلها قبل التصنيف في `load_large_with_spark`.

---

## الأسطر 83 و84

```python
valid_docs: list[dict[str, Any]] = []
quarantine_docs: list[dict[str, Any]] = []
```

ينشئ قائمتين مؤقتتين داخل Partition:

```text
valid_docs       للسجلات valid/corrected
quarantine_docs  للسجلات quarantined
```

---

## الأسطر 85 إلى89

```python
counts = {
    "valid_count": 0, "corrected_count": 0, "quarantine_count": 0,
    "inserted_count": 0, "updated_count": 0, "unchanged_count": 0,
    "error_case_counts": {},
}
```

ينشئ عدادات محلية لهذا Partition.

هذه العدادات لا تحتوي كل السجلات؛ بل أرقام صغيرة فقط، ولذلك يمكن جمعها لاحقًا بأمان.

---

## السطر 90

```python
errors = Counter()
```

ينشئ عدادًا لأنواع الأخطاء في هذا Partition.

---

## السطر 92

```python
def flush_valid() -> None:
```

يعرف دالة داخلية لإرسال دفعة السجلات المقبولة.

---

## السطر 93

```python
nonlocal valid_docs
```

يخبر Python أن الدالة الداخلية ستغير المتغير `valid_docs` الموجود في الدالة الخارجية.

---

## الأسطر 94 و95

```python
if not valid_docs:
    return
```

إذا لم توجد سجلات مقبولة معلقة، لا ينفذ أي كتابة.

---

## السطر 96

```python
result = upsert_documents(validated, valid_docs)
```

يرسل الدفعة إلى `orders_validated` باستخدام دالة Upsert المركزية.

هنا يحدث:

```text
مقارنة order_id
مقارنة record_hash
تحديد inserted/updated/unchanged
تنفيذ Bulk Write
```

---

## الأسطر 97 و98

```python
for key in ("inserted_count", "updated_count", "unchanged_count"):
    counts[key] += result[key]
```

ينقل عدادات Upsert من نتيجة `mongo_setup.py` إلى عدادات Partition الحالية.

---

## السطر 99

```python
valid_docs = []
```

يفرغ قائمة السجلات المقبولة بعد إرسالها، حتى لا تتراكم في الذاكرة.

---

## السطر 101

```python
def flush_quarantine() -> None:
```

يعرف دالة داخلية لإرسال دفعة Quarantine.

---

## السطر 102

```python
nonlocal quarantine_docs
```

يسمح للدالة بتغيير قائمة Quarantine الموجودة في النطاق الخارجي.

---

## الأسطر 103 و104

```python
if not quarantine_docs:
    return
```

إذا لم توجد سجلات معزولة معلقة، لا ينفذ كتابة.

---

## السطر 105

```python
quarantine.insert_many(quarantine_docs, ordered=False)
```

يدخل سجلات Quarantine دفعة واحدة.

استخدام `ordered=False` يسمح باستمرار إدخال بقية الدفعة عند وجود مشكلة في سجل واحد.

Quarantine لا تستخدم Upsert هنا؛ لأنها سجل تدقيق لكل تشغيل وتحتوي `_id` مبنيًا على `run_id` ورقم الصف.

---

## السطر 106

```python
quarantine_docs = []
```

يفرغ قائمة Quarantine بعد الكتابة.

---

## السطر 108

```python
try:
```

يبدأ معالجة صفوف Partition مع ضمان إغلاق اتصال MongoDB لاحقًا.

---

## السطر 109

```python
for row in rows:
```

يمر على الصفوف الموجودة في Partition الحالي فقط.

هذا يختلف عن المرور على DataFrame كامل في Driver.

---

## السطر 110

```python
data = row.asDict(recursive=True)
```

يحول Spark Row إلى Dictionary.

---

## السطر 111

```python
quality_status = data.get("quality_status")
```

يقرأ نتيجة الجودة التي أضافتها `_classify`.

القيم المحتملة:

```text
valid
corrected
quarantined
```

---

## الأسطر 112 و113

```python
data["run_id"] = run_id
data["source_file"] = source_file
```

يضيف معلومات التشغيل ومصدر الملف إلى Document النهائي.

---

## السطر 114

```python
data["raw_record"] = data.pop("raw_record_json", "")
```

ينقل النص الموجود في `raw_record_json` إلى الحقل النهائي `raw_record`، ثم يحذفه من القاموس.

`raw_record` يسمح بتتبع القيمة الأصلية قبل التنظيف.

---

## السطر 115

```python
data["corrections"] = json.loads(
    data.pop("corrections_json", "[]")
)
```

يحول نص التصحيحات إلى قائمة Python.

بعد ذلك يحفظها MongoDB كقيمة منظمة بدل بقائها JSON string مزدوجة.

---

## السطر 116

```python
row_number = data.get("source_row_number", 0)
```

يأخذ رقم الصف الأصلي.

في Spark، `source_row_number` ناتج من `monotonically_increasing_id()`، لذلك هو معرف موزع وليس بالضرورة أرقامًا متصلة مثل 1، 2، 3 عبر كل Partitions.

---

## السطر 117

```python
if quality_status == "quarantined":
```

إذا كانت جودة السجل Quarantined، يدخل مسار العزل.

---

## السطر 118

```python
error_codes = data.get("error_codes") or []
```

يأخذ قائمة الأخطاء، أو يستخدم قائمة فارغة إذا كانت القيمة None.

---

## السطر 119

```python
errors.update(error_codes)
```

يزيد عداد كل نوع خطأ في Partition.

مثلًا إذا احتوى السجل على:

```text
INVALID_EMAIL
CORRUPTED_ITEMS_JSON
```

يزيد كل منهما مرة.

---

## السطر 120

```python
data["_id"] = f"{run_id}:{row_number}"
```

ينشئ معرفًا فريدًا لسجل Quarantine باستخدام معرف التشغيل ورقم الصف.

هذا يجعل السجل قابلًا للتتبع، ويقلل احتمالية تصادم `_id` بين تشغيلين.

---

## السطر 121

```python
quarantine_docs.append(data)
```

يضيف السجل إلى دفعة Quarantine المؤقتة.

---

## السطر 122

```python
counts["quarantine_count"] += 1
```

يزيد عدد السجلات المعزولة في Partition.

---

## الأسطر 123 و124

```python
if len(quarantine_docs) >= 1000:
    flush_quarantine()
```

عندما تصل دفعة Quarantine إلى 1,000 سجل، يرسلها إلى MongoDB ويفرغها.

هذا يوازن بين سرعة `insert_many` واستهلاك الذاكرة.

---

## السطر 125

```python
else:
```

إذا لم تكن حالة السجل `quarantined`، فهو إما `valid` أو `corrected`.

---

## الأسطر 126 و127

```python
if quality_status == "corrected":
    counts["corrected_count"] += 1
```

إذا احتاج السجل تصحيحًا آليًا، يزيد عداد `corrected_count`.

---

## الأسطر 128 و129

```python
else:
    counts["valid_count"] += 1
```

إذا لم يكن السجل `corrected` أو `quarantined`، يعامله كـ`valid` ويزيد عداد `valid_count`.

---

## السطران 130 و131

```python
data.pop("error_codes", None)
data.pop("error_details", None)
```

يحذف حقول الأخطاء من السجلات المقبولة قبل إدخالها إلى `orders_validated`.

Validated تحتوي بيانات ناجحة أو مصححة، لذلك لا نريد الاحتفاظ بحقول الأخطاء فيها.

---

## الأسطر 132 إلى135

```python
fingerprint_payload = {
    key: value for key, value in data.items()
    if key not in {
        "run_id", "source_file", "ingested_at",
        "raw_record", "source_row_number"
    }
}
```

يبني قاموسًا خاصًا بالبصمة.

يستبعد Metadata المتغيرة بين التشغيلات:

```text
run_id
source_file
ingested_at
raw_record
source_row_number
```

الهدف أن تتغير البصمة فقط إذا تغيرت البيانات التجارية أو حالة الجودة، وليس لأن وقت التشغيل أو رقم التشغيل تغير.

---

## الأسطر 136 إلى138

```python
data["record_hash"] = hashlib.sha256(
    json.dumps(
        fingerprint_payload,
        ensure_ascii=False,
        sort_keys=True,
        default=str
    ).encode("utf-8")
).hexdigest()
```

ينشئ بصمة SHA-256 للسجل.

التسلسل:

```text
fingerprint_payload
→ JSON مرتب المفاتيح
→ UTF-8 bytes
→ SHA-256
→ نص hexadecimal
```

### `sort_keys=True`

يجعل ترتيب المفاتيح ثابتًا، حتى لا تتغير البصمة بسبب اختلاف ترتيب القاموس فقط.

### `default=str`

يحاول تحويل القيم الخاصة إلى نص بدل فشل `json.dumps`.

### `record_hash`

تستخدمه `mongo_setup.py` لتحديد Unchanged عند إعادة التشغيل.

---

## السطر 139

```python
valid_docs.append(data)
```

يضيف السجل المقبول أو المصحح إلى دفعة Validated.

---

## الأسطر 140 و141

```python
if len(valid_docs) >= 1000:
    flush_valid()
```

عند وصول دفعة Validated إلى 1,000 سجل، ينفذ Bulk Upsert ويفرغ القائمة.

---

## الأسطر 142 و143

```python
flush_valid()
flush_quarantine()
```

بعد نهاية Partition، قد تبقى دفعة أصغر من 1,000 سجل.

هذان السطران يضمنان عدم فقدان الدفعة الأخيرة من Validated أو Quarantine.

---

## السطر 144

```python
counts["error_case_counts"] = dict(sorted(errors.items()))
```

يحول عداد الأخطاء إلى Dictionary مرتب أبجديًا.

الترتيب يجعل `results.json` ثابتًا وأسهل للمراجعة.

---

## السطر 145

```python
yield counts
```

يعيد نتيجة هذا Partition كعنصر Generator.

هذه النتيجة صغيرة، وتحتوي عدادات فقط، لا تحتوي 30 مليون سجل.

---

## الأسطر 146 و147

```python
finally:
    client.close()
```

مهما حدث أثناء معالجة Partition، يغلق اتصال MongoDB.

إغلاق الاتصال مهم حتى لا تبقى اتصالات معلقة بعد انتهاء المهمة.

---

# سادسًا: بناء SparkSession

## السطر 150

```python
def build_spark(settings: Settings) -> SparkSession:
```

يعرف دالة إنشاء SparkSession وفق إعدادات المشروع.

---

## السطران 151 و152

```python
builder = (
    SparkSession.builder.appName(settings.spark_app_name)
```

يبدأ بناء SparkSession ويحدد اسم التطبيق، مثل:

```text
HybridOrdersDataPipeline
```

---

## السطر 153

```python
.master(settings.spark_master)
```

يحدد Master الخاص بـSpark.

في جهازك استخدمنا:

```text
local[2]
```

أي تشغيل محلي محدود بنواتين تقريبًا لتقليل ضغط الذاكرة.

---

## السطران 154 و155

```python
.config("spark.mongodb.read.connection.uri", settings.mongo_uri)
.config("spark.mongodb.write.connection.uri", settings.mongo_uri)
```

يحددان عنوان MongoDB للقراءة والكتابة عبر Connector.

في مشروعك:

```text
mongodb://127.0.0.1:27018
```

وهذا يعزل المشروع عن قاعدة MongoDB الأساسية على `27017`.

---

## السطر 156

```python
.config("spark.jars.packages", settings.mongo_connector_package)
```

يحدد MongoDB Spark Connector الذي يحتاجه Spark للكتابة إلى MongoDB.

في سجلك ظهر أن Ivy وجد الحزمة:

```text
org.mongodb.spark:mongo-spark-connector_2.12:10.3.0
```

---

## السطر 157

```python
.config("spark.driver.memory", settings.spark_driver_memory)
```

يضبط ذاكرة Spark Driver حسب الإعدادات.

القيمة المستخدمة:

```text
2g
```

---

## السطر 158

```python
.config("spark.executor.memory", settings.spark_executor_memory)
```

يضبط ذاكرة Executor.

في تشغيلك استخدمت أيضًا:

```text
2g
```

---

## السطر 159

```python
.config("spark.driver.maxResultSize", "512m")
```

يحدد أكبر حجم لنتائج يمكن أن يعيدها Driver.

المسار لا يجمع السجلات كلها في Driver؛ بل يجمع عدادات صغيرة من كل Partition فقط.

---

## السطر 160

```python
.config("spark.sql.shuffle.partitions", str(settings.spark_partitions))
```

يضبط إعداد Spark SQL الخاص بعدد Partitions الافتراضي لبعض عمليات Shuffle.

مهم: هذا السطر لا ينفذ `repartition()` بنفسه. النسخة الحالية تتجنب إعادة التقسيم الكامل صراحة.

---

## السطر 161

```python
)
```

يغلق بناء SparkSession الأساسي.

---

## السطر 162

```python
local_dir = os.getenv("SPARK_LOCAL_DIR")
```

يقرأ مسار Spark المؤقت من البيئة.

في تشغيلك:

```text
D:\spark-temp
```

---

## الأسطر 163 و164

```python
if local_dir:
    builder = builder.config("spark.local.dir", local_dir)
```

إذا كان المسار موجودًا، يطلب من Spark استخدامه بدل المجلد المؤقت الافتراضي في قرص C.

هذا كان مهمًا لأن قرص C عندك كان شبه ممتلئ.

---

## السطر 165

```python
return builder.getOrCreate()
```

ينشئ SparkSession أو يعيد جلسة موجودة بالإعدادات المناسبة.

---

# سابعًا: دالة `load_large_with_spark`

## السطر 168

```python
def load_large_with_spark(
    input_path: str | Path,
    settings: Settings,
    run_id: str,
    source_file: str
) -> RunMetrics:
```

هذه هي الدالة الرئيسية لمسار الملف الكبير.

تستقبل:

| المدخل | المعنى |
|---|---|
| `input_path` | مسار CSV الكبير |
| `settings` | إعدادات MongoDB وSpark |
| `run_id` | معرف التشغيل |
| `source_file` | اسم المصدر |

وتعيد `RunMetrics`.

---

## السطر 169

```python
path = Path(input_path)
```

يحول مسار الإدخال إلى كائن `Path`.

---

## الأسطر 170 إلى174

```python
metrics = RunMetrics(
    run_id=run_id, file_name=source_file,
    file_size_mb=round(path.stat().st_size / (1024 * 1024), 4),
    engine_used="pyspark", partitions=settings.spark_partitions,
)
```

ينشئ عدادات التشغيل الأولية.

يسجل:

```text
run_id
اسم الملف
الحجم بالميجابايت
المحرك pyspark
عدد Partitions من الإعدادات
```

---

## السطر 175

```python
spark = build_spark(settings)
```

يبني SparkSession باستخدام الإعدادات المحددة.

هنا يبدأ Spark فعليًا، وقد تظهر رسائل Java وIvy وConnector.

---

## السطر 176

```python
try:
```

يبدأ دورة المعالجة مع ضمان إيقاف Spark في `finally`.

---

## السطر 177

```python
started = time.perf_counter()
```

يسجل وقت بداية معالجة الملف، لاستخدامه في حساب الزمن ومعدل المعالجة.

---

## السطر 178

```python
# Deliberately no repartition: it creates a full shuffle and can exhaust local disk.
```

تعليق تصميمي مهم:

> لا نستخدم repartition عمدًا؛ لأنه قد ينشئ Shuffle كاملًا ويملأ القرص المحلي.

هذه هي المشكلة التي ظهرت في التشغيل الأول عندما امتلأ القرص المؤقت.

---

## الأسطر 179 و180

```python
base_df = (
    spark.read.option("header", True).option("mode", "PERMISSIVE")
```

يبدأ قراءة CSV.

### `header=True`

يعني أن أول سطر يحتوي أسماء الأعمدة.

### `mode=PERMISSIVE`

يعني أن Spark يحاول قراءة الصفوف حتى عند وجود مشكلات، بدل إسقاط القراءة كلها مباشرة.

---

## السطر 181

```python
.option("quote", '"').option("escape", '"')
```

يحدد قواعد الاقتباس والهروب في CSV.

هذا السطر كان الإصلاح الأساسي للمشكلة التي جعلت `items_json` يظهر تالفًا.

ملفك يستخدم صيغة:

```text
"[{""sku"":""SKU-1010""}]"
```

لذلك يجب أن يفهم Spark أن `""` داخل الحقل تعني علامة اقتباس داخلية، وليس نهاية الحقل.

---

## السطر 182

```python
.schema(RAW_SCHEMA).csv(str(input_path))
```

يطبق Schema الخام ثم يقرأ الملف.

استخدام Schema ثابتة أفضل من التخمين التلقائي لأن ترتيب الأعمدة وأنواعها معروفان، ولأن Raw يجب أن تحفظ القيم قبل التنظيف.

---

## السطر 183

```python
.withColumn("source_row_number", monotonically_increasing_id())
```

يضيف معرفًا موزعًا لكل صف.

هذا المعرف يستخدم لتتبع السجل وبناء `_id` في Quarantine.

ليس بالضرورة أن يكون متصلًا مثل 1، 2، 3 عبر كل الملف، لأن Spark يعمل بالتوازي.

---

## السطر 184

```python
)
```

يغلق تعريف DataFrame الخام.

---

## السطر 185

```python
input_partitions = base_df.rdd.getNumPartitions()
```

يحصل على عدد Partitions الفعلي الذي أنشأه Spark عند قراءة الملف.

في تشغيلك ظهر:

```text
input_partitions=99
```

---

## السطر 186

```python
metrics.data["input_partitions"] = input_partitions
```

يحفظ عدد Partitions الفعلي في Metrics.

---

## السطر 187

```python
print(
    f"[PySpark] input_partitions={input_partitions}; "
    "no full repartition shuffle configured"
)
```

يطبع دليلًا واضحًا أن Spark استخدم Partitions القراءة الطبيعية ولم ينفذ Shuffle كاملًا.

---

## الأسطر 188 و189

```python
print("[PySpark] physical plan for the input DataFrame:")
base_df.explain(mode="formatted")
```

يطبع الخطة الفيزيائية التي سيستخدمها Spark لقراءة DataFrame.

هذه مفيدة في المناقشة لإثبات أن البرنامج يستخدم DataFrame API وأن الخطة قابلة للفحص.

---

## السطر 190

```python
metrics.data["rows_read"] = base_df.count()
```

ينفذ Action لحساب عدد الصفوف المقروءة.

في ملفك الكبير:

```text
rows_read = 30000000
```

مهم: `count()` يقرأ البيانات، لكنه لا يحفظ كل الصفوف في Driver.

---

# ثامنًا: تحميل Raw قبل التصنيف

## السطر 192

```python
# ELT rule: the complete raw DataFrame is written before the UDF classification.
```

هذا يوضح أن المشروع يتبع ELT:

```text
Extract
→ Load Raw
→ Transform بعد التحميل
```

أي أن البيانات الأصلية تدخل `orders_raw` قبل تطبيق قواعد الجودة.

---

## الأسطر 193 إلى199

```python
raw_df = (
    base_df.withColumn("run_id", lit(run_id))
    .withColumn("source_file", lit(source_file))
    .withColumn(
        "ingested_at",
        lit(time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()))
    )
    .withColumn("engine_used", lit("pyspark"))
    .withColumn(
        "raw_record",
        to_json(struct(*[col(c) for c in EXPECTED_COLUMNS]))
    )
)
```

يبني DataFrame Raw النهائي بإضافة Metadata:

| الحقل | قيمته |
|---|---|
| `run_id` | معرف التشغيل نفسه لكل الصفوف |
| `source_file` | اسم CSV |
| `ingested_at` | وقت الإدخال UTC |
| `engine_used` | `pyspark` |
| `raw_record` | JSON يحتوي الأعمدة الأصلية |

### `lit`

تحول قيمة Python الثابتة إلى Column ثابتة في Spark.

### `struct(*[col(c) ...])`

يجمع الأعمدة الأصلية في Struct واحد.

### `to_json`

يحول Struct إلى JSON نصي يمكن تخزينه في MongoDB.

---

## الأسطر 200 إلى203

```python
(
    raw_df.write.format("mongodb").mode("append")
    .option("database", settings.mongo_database)
    .option("collection", "orders_raw")
    .save()
)
```

يكتب Raw DataFrame إلى MongoDB باستخدام MongoDB Spark Connector.

### `format("mongodb")`

يحدد Connector المستخدم.

### `mode("append")`

يضيف السجلات الجديدة ولا يستبدل البيانات الموجودة.

### `database`

يحدد قاعدة البيانات من الإعدادات.

### `collection`

يحدد Collection `orders_raw`.

### `save()`

ينفذ الكتابة الفعلية.

---

## السطر 205

```python
metrics.data["raw_loaded"] = metrics.data["rows_read"]
```

بعد نجاح عملية Raw Write، يسجل أن عدد السجلات المحملة يساوي عدد السجلات المقروءة.

إذا حدث فشل في Connector، لن يصل التنفيذ إلى هذه النقطة، ولن يسجل التشغيل كنجاح.

---

# تاسعًا: التصنيف باستخدام UDF

## السطر 207

```python
classify_udf = udf(_classify, CLASSIFIED_SCHEMA)
```

يسجل `_classify` كـUDF يستطيع Spark تشغيلها على الصفوف.

ويحدد Schema الناتجة حتى يعرف Spark أنواع وترتيب القيم الراجعة.

---

## السطر 208

```python
classified = base_df.withColumn(
    "classified",
    classify_udf(struct(*[col(c) for c in EXPECTED_COLUMNS]))
)
```

يجمع الأعمدة الأصلية في Struct، ثم يمرر كل Struct إلى `_classify`.

الناتج يوضع في عمود Struct اسمه `classified`.

---

## السطر 209

```python
result_df = classified.select("source_row_number", "classified.*")
```

يفك Struct `classified` إلى أعمدة منفصلة، مع الاحتفاظ بـ`source_row_number`.

في هذه اللحظة يصبح DataFrame محتويًا على:

```text
الأعمدة الأصلية بعد التنظيف
quality_status
error_codes
error_details
corrections_json
source_row_number
```

---

## الأسطر 210 إلى214

```python
result_df = (
    result_df.withColumn("run_id", lit(run_id))
    .withColumn("source_file", lit(source_file))
    .withColumn(
        "raw_record_json",
        to_json(struct(*[col(c) for c in EXPECTED_COLUMNS]))
    )
)
```

يضيف Metadata إلى النتيجة المصنفة.

لاحظ أن اسم الحقل هنا `raw_record_json`، ثم يحوله `_write_final_partition` إلى `raw_record`.

---

## السطر 216

```python
# One distributed pass writes both final collections and returns compact metrics.
```

يوضح أن Spark ينفذ مرورًا موزعًا على Partitions، وكل Partition يكتب إلى Validated أو Quarantine ويعيد عدادات صغيرة.

---

## الأسطر 217 إلى219

```python
partition_results = result_df.rdd.mapPartitions(
    lambda rows: _write_final_partition(
        rows,
        settings,
        run_id,
        source_file
    )
).collect()
```

هذا جزء مهم جدًا.

### `result_df.rdd`

يحول DataFrame إلى RDD للتعامل مع Partitions مباشرة.

### `mapPartitions`

يشغل `_write_final_partition` مرة لكل Partition بدل فتح اتصال MongoDB لكل صف.

هذا يقلل عدد الاتصالات والعمليات المتكررة.

### `collect()`

يجمع نتائج العدادات فقط، وليس كل Documents.

كل Partition يعيد قاموسًا صغيرًا مثل:

```python
{
    "valid_count": 7008,
    "corrected_count": 2050,
    "quarantine_count": 942,
    "error_case_counts": {...}
}
```

لذلك لا يتم جمع 30 مليون سجل داخل Driver.

---

# عاشرًا: تجميع نتائج Partitions

## السطر 220

```python
for result in partition_results:
```

يمر على نتيجة كل Partition.

---

## الأسطر 221 و222

```python
for key in (
    "valid_count",
    "corrected_count",
    "quarantine_count",
    "inserted_count",
    "updated_count",
    "unchanged_count",
):
    metrics.data[key] += int(result[key])
```

يجمع عدادات كل Partitions في Metrics النهائية.

---

## السطر 223

```python
merged_errors = Counter(
    metrics.data.get("error_case_counts", {})
)
```

ينشئ Counter من الأخطاء التي تم جمعها سابقًا.

---

## السطر 224

```python
merged_errors.update(result.get("error_case_counts", {}))
```

يضيف أخطاء Partition الحالي إلى العدادات الكلية.

---

## السطر 225

```python
metrics.data["error_case_counts"] = dict(sorted(merged_errors.items()))
```

يحفظ عدادات الأخطاء بعد ترتيبها.

---

## السطر 227

```python
metrics.data["elapsed_seconds"] = round(
    time.perf_counter() - started,
    4
)
```

يحسب زمن التشغيل الكلي من بداية القراءة حتى انتهاء الكتابة النهائية.

---

## السطر 228

```python
metrics.data["throughput"] = round(
    metrics.data["rows_read"] /
    max(metrics.data["elapsed_seconds"], 1e-9),
    2
)
```

يحسب معدل المعالجة:

```text
rows_read / elapsed_seconds
```

واستخدام `max(..., 1e-9)` يمنع القسمة على صفر.

---

# الحادي عشر: فحص الاتساق

## السطر 229

```python
expected = metrics.data["raw_loaded"]
```

يحدد العدد المتوقع من السجلات التي يجب أن تظهر في نتائج التصنيف.

---

## السطر 230

```python
observed = (
    metrics.data["valid_count"]
    + metrics.data["corrected_count"]
    + metrics.data["quarantine_count"]
)
```

يجمع كل التصنيفات النهائية.

---

## الأسطر 231 و232

```python
if expected != observed:
    raise AssertionError(
        f"Consistency failure: raw={expected}, classified={observed}"
    )
```

يتأكد أن كل سجل Raw انتهى إلى تصنيف واحد.

المعادلة المطلوبة:

```text
raw_loaded = valid_count + corrected_count + quarantine_count
```

في اختبارك المصحح:

```text
10000 = 7008 + 2050 + 942
```

إذا لم تتساوَ الأرقام، يرفع البرنامج خطأ بدل حفظ نتيجة ناقصة أو مضللة.

---

## السطر 233

```python
return metrics
```

يعيد Metrics النهائية إلى `main.py`.

بعد ذلك يضيف `main.py` بيانات Router ويحفظ النتائج في `reports/results.json`.

---

# الثاني عشر: إيقاف Spark

## الأسطر 234 و235

```python
finally:
    spark.stop()
```

سواء نجحت المعالجة أو حدث خطأ، يحاول البرنامج إيقاف Spark وإغلاق جلسة Java.

هذا مهم لتحرير الذاكرة والعمليات والملفات المؤقتة.

رسائل تنظيف ملفات JAR أو عمليات Windows التي ظهرت عندك بعد `[Done]` مرتبطة بمرحلة الإغلاق، ولا تعني بالضرورة فشل المعالجة إذا كانت `[Done]` قد ظهرت.

---

# 36. دورة تشغيل الملف الكبير كاملة

عند تنفيذ:

```powershell
python -m src.main --input data/orders_huge_mixed_quality.csv --threshold-mb 200 --spark-partitions 2
```

يحدث الآتي:

```text
1. main.py يقرأ الأمر
2. file_router يكتشف أن الحجم أكبر من 200 MB
3. main.py يختار pyspark
4. build_spark ينشئ SparkSession
5. Spark يقرأ CSV بـRAW_SCHEMA
6. quote/escape يحافظان على items_json
7. يضيف source_row_number
8. يحسب rows_read
9. يكتب raw_df إلى orders_raw
10. ينشئ classify_udf
11. يطبق clean_record على Partitions
12. كل Partition يفصل Validated وQuarantine
13. valid_docs تذهب عبر Bulk Upsert
14. quarantine_docs تذهب عبر insert_many
15. Partitions تعيد عدادات صغيرة
16. Driver يجمع العدادات
17. يفحص معادلة الاتساق
18. يعيد Metrics إلى main.py
19. Spark يتوقف
20. النتائج تحفظ في results.json
```

---

# 37. تفسير نتيجتك المصححة

في اختبار `huge_preview_utf8.csv` ظهرت:

| العداد | القيمة |
|---|---:|
| `rows_read` | 10,000 |
| `raw_loaded` | 10,000 |
| `valid_count` | 7,008 |
| `corrected_count` | 2,050 |
| `quarantine_count` | 942 |
| `input_partitions` | 2 |
| `engine_used` | `pyspark` |
| `status` | `success` |

والتحقق:

```text
10000 = 7008 + 2050 + 942
```

هذا يثبت أن قارئ CSV وقواعد الجودة والتصنيف يعملون بشكل متسق.

---

# 38. تفسير مشكلات التشغيل التي ظهرت

## `WinError 2`

كان سببه أن Windows لم يجد `cmd.exe` لتشغيل ملفات Spark من نوع `.cmd`. تم تجاوز ذلك بإضافة مسار `SysWOW64` إلى PATH.

## نفاد مساحة القرص

كان سببه Shuffle ناتجًا عن إعادة تقسيم DataFrame كامل. تم إزالة `repartition()` واستخدام Partitions القراءة الأصلية.

## انهيار Java بسبب الذاكرة

كان سببه تشغيل موارد كثيرة محليًا. تم استخدام `local[2]` وذاكرة محددة.

## رفض الاتصال بـMongoDB

كان سببه توقف نسخة MongoDB على `27018`. تم عزل نسخة المشروع وتشغيلها على قرص D.

## `CORRUPTED_ITEMS_JSON` لكل السجلات

كان سببه قراءة Spark لاقتباسات JSON داخل CSV بإعداد غير مناسب. تم تصحيح `quote` و`escape`، وأثبتت عينة UTF‑8 المصححة أن النتيجة أصبحت Valid/Corrected/Quarantine بدل عزل كل السجلات.

---

# 39. إجابة جاهزة للدكتور

> `spark_loader.py` هو مسار الملفات الكبيرة. يبدأ بإنشاء SparkSession وإعداد MongoDB Connector والذاكرة والـMaster. يقرأ CSV باستخدام Schema ثابتة وPERMISSIVE mode، ويضبط quote وescape لأن حقل items_json يحتوي JSON داخل CSV. بعد ذلك يحفظ DataFrame الكامل في orders_raw وفق ELT، ثم ينشئ UDF تستدعي قواعد الجودة نفسها المستخدمة في Python. النتيجة تقسم إلى Partitions، وكل Partition يكتب السجلات المقبولة أو المصححة إلى orders_validated باستخدام Bulk Upsert، ويكتب السجلات المعزولة إلى orders_quarantine. بعد الكتابة يعيد كل Partition عدادات صغيرة فقط، ويجمعها Driver، ثم يفحص أن raw_loaded يساوي valid_count زائد corrected_count زائد quarantine_count. وأخيرًا يعيد Metrics إلى main.py ويوقف Spark.

---

# 40. أسئلة مناقشة متوقعة

### لماذا استخدمت PySpark بدل Python Batch؟

لأن الملف أكبر من الحد المحدد، ويحتاج تقسيم القراءة والمعالجة إلى Partitions.

### لماذا استخدمت Schema ثابتة؟

لضمان ثبات أسماء الأعمدة وأنواعها، والحفاظ على Raw قبل التنظيف.

### لماذا `quote` و`escape` كلاهما علامة الاقتباس؟

لأن CSV يستخدم `""` لتمثيل علامة اقتباس داخل الحقل، خصوصًا داخل `items_json`.

### لماذا لم تستخدم `repartition()`؟

لأنها تنشئ Shuffle كاملًا قد يملأ القرص المؤقت عند ملف 12.354 GB. استخدمنا Partitions القراءة الطبيعية و`mapPartitions`.

### لماذا تستخدم UDF؟

لإعادة استخدام منطق `clean_record` على كل صف داخل Spark، مع تعريف Schema واضحة للناتج.

### هل `collect()` يجمع كل البيانات؟

لا. في هذا الكود يجمع قاموس عدادات صغيرًا من كل Partition، وليس Documents.

### لماذا نكتب Raw قبل التنظيف؟

لتطبيق ELT والاحتفاظ بالقيم الأصلية لإعادة المعالجة والتدقيق.

### ما الفرق بين `input_partitions` و`partitions`؟

`input_partitions` هو العدد الفعلي الناتج من قراءة الملف، بينما `partitions` إعداد المشروع. قد يختلفان.

### لماذا `local[2]`؟

لأن الجهاز محلي وموارده محدودة، ونواتان تقللان ضغط Java والذاكرة.

### كيف تمنع Duplicate؟

Validated تستخدم `order_id` كمفتاح عمل و`record_hash` لمقارنة التغير، ثم Bulk Upsert مع Unique Index.

### ماذا يحدث للسجل الذي لا يمكن تصحيحه؟

يذهب إلى Quarantine مع `error_codes` و`error_details` و`raw_record`.

---

# 41. الخلاصة

احفظ هذه الجملة:

> `spark_loader.py` ينفذ مسار PySpark للملفات الكبيرة: يقرأ CSV بـSchema ثابتة، يحافظ على JSON داخل CSV، يحمّل Raw أولًا، يطبق قواعد الجودة موزعًا، يكتب Validated وQuarantine لكل Partition، يجمع عدادات صغيرة، ويتحقق من اتساق النتائج دون Shuffle كامل.

والتسلسل المختصر:

```text
build_spark
→ read CSV
→ RAW_SCHEMA
→ quote/escape
→ source_row_number
→ count
→ raw_df → orders_raw
→ classify_udf
→ result_df
→ mapPartitions
→ Validated/Quarantine
→ counters
→ consistency check
→ return metrics
→ spark.stop
```
