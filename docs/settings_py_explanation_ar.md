# شرح ملف `config/settings.py` سطرًا سطرًا

## 1. الوظيفة العامة للملف

ملف `settings.py` هو **مركز إعدادات المشروع**. بدل أن يكتب كل ملف عنوان MongoDB أو حجم الدفعة أو إعدادات Spark بنفسه، يقرأ المشروع القيم من هذا الملف.

يمكن تلخيص وظيفته هكذا:

```text
متغيرات البيئة أو القيم الافتراضية
→ كائن Settings
→ main.py وfile_router.py وspark_loader.py وmongo_setup.py
```

هذا الفصل بين الإعدادات والمنطق يجعل تغيير البيئة أسهل. مثلًا نستطيع تشغيل المشروع على قاعدة MongoDB مختلفة بتغيير `MONGO_URI` من PowerShell دون تعديل الكود.

---

## 2. السطر 1

```python
"""Central configuration for the hybrid orders data pipeline."""
```

هذا وصف الملف، ويسمى **Module Docstring**.

معناه أن الملف يحتوي الإعدادات المركزية لخط بيانات الطلبات الهجين. كلمة هجين تعني أن المشروع يستطيع استخدام Python Batch أو PySpark حسب حجم الملف.

---

## 3. السطر 2

```python
from dataclasses import dataclass
```

يستورد `dataclass` من مكتبة Python القياسية.

الـ`dataclass` تساعدنا على إنشاء كلاس إعدادات منظم دون كتابة دوال إنشاء طويلة يدويًا. كل متغير داخل `Settings` يصبح إعدادًا له اسم وقيمة ونوع.

بدل كتابة كلاس طويل يحتوي `__init__` يدويًا، يكفي تعريف الحقول.

---

## 4. السطر 3

```python
from pathlib import Path
```

يستورد `Path` للتعامل مع مسارات الملفات والمجلدات بطريقة منظمة.

يستخدمه الملف في بناء:

```text
مسار المشروع
مسار data
مسار reports
مسار results.json
```

استخدام `Path` أفضل من جمع النصوص يدويًا؛ لأنه يتعامل مع الفواصل والمسارات بطريقة أوضح عبر أنظمة التشغيل.

---

## 5. السطر 4

```python
import os
```

يستورد مكتبة `os`، وتحديدًا نستخدمها هنا للوصول إلى متغيرات البيئة عبر:

```python
os.getenv(...)
```

متغير البيئة هو قيمة خارجية يضعها المستخدم أو نظام التشغيل، مثل:

```powershell
$env:MONGO_URI = "mongodb://127.0.0.1:27018"
```

وبعدها يقرأها Python باستخدام:

```python
os.getenv("MONGO_URI", default_value)
```

---

## 6. السطران 5 و6

```python


```

لا ينفذان أي عملية. هما فقط مسافتان تنظمان الكود ويفصلان الاستيرادات عن تعريف مسارات المشروع.

---

## 7. السطر 7: جذر المشروع

```python
PROJECT_ROOT = Path(__file__).resolve().parents[1]
```

هذا السطر يحدد المجلد الرئيسي للمشروع.

نشرح الأجزاء:

### `__file__`

يمثل مسار الملف الحالي، أي:

```text
...\config\settings.py
```

### `.resolve()`

يحول المسار إلى مسار كامل وواضح، ويزيل المسارات النسبية إن وجدت.

### `.parents[1]`

ملف `settings.py` داخل مجلد `config`، ولذلك:

```text
parents[0] = config
parents[1] = مجلد المشروع الرئيسي
```

فتصبح قيمة `PROJECT_ROOT` تقريبًا:

```text
C:\Users\ALQURSAN\Downloads\midterm-data-pipeline\midterm-data-pipeline
```

هذا يجعل بقية المسارات مبنية من مكان المشروع نفسه بدل الاعتماد على مكان تشغيل PowerShell.

---

## 8. السطر 8: مجلد البيانات

```python
DATA_DIR = PROJECT_ROOT / "data"
```

يبني مسار مجلد `data` داخل المشروع.

إذا كان `PROJECT_ROOT` هو:

```text
C:\Users\ALQURSAN\Downloads\midterm-data-pipeline\midterm-data-pipeline
```

فستكون قيمة `DATA_DIR`:

```text
C:\Users\ALQURSAN\Downloads\midterm-data-pipeline\midterm-data-pipeline\data
```

يحتوي هذا المجلد على ملفات مثل:

```text
demo_orders.csv
sample_orders.csv
orders_huge_mixed_quality.csv
```

ملاحظة مهمة: `DATA_DIR` معرف لتوحيد مكان البيانات، لكن `main.py` يستقبل مسار الإدخال من `--input`، ولذلك يمكن تمرير ملف خارج مجلد `data` أيضًا.

---

## 9. السطر 9: مجلد التقارير

```python
REPORTS_DIR = PROJECT_ROOT / "reports"
```

يبني مسار مجلد التقارير.

قيمته تكون تقريبًا:

```text
C:\Users\ALQURSAN\Downloads\midterm-data-pipeline\midterm-data-pipeline\reports
```

يستخدمه الملف لاحقًا لحفظ:

```text
results.json
```

---

## 10. السطران 10 و11

```python


```

لا ينفذان عملية. يفصلان مسارات المشروع عن تعريف كلاس الإعدادات.

---

## 11. السطر 12: تعريف Settings

```python
@dataclass(frozen=True)
```

هذا Decorator يخبر Python أن `Settings` سيكون Dataclass.

أما `frozen=True` فتعني أن كائن الإعدادات **غير قابل للتعديل بعد إنشائه**.

مثلًا لا نستطيع عادةً تنفيذ:

```python
settings.mongo_uri = "another-uri"
```

بعد إنشاء الكائن.

سبب استخدام `frozen=True` هو حماية الإعدادات من التغيير العرضي أثناء تشغيل Pipeline. إذا احتجنا تشغيلًا بقيم مختلفة، ينشئ `main.py` كائن Runtime جديدًا بدل تغيير الكائن العام.

---

## 12. السطر 13

```python
class Settings:
```

يعرّف كلاسًا اسمه `Settings`.

هذا الكلاس يجمع كل الإعدادات المتعلقة بـ:

```text
MongoDB
Python Batch
PySpark
MongoDB Connector
الملف المصدر
التقارير
```

---

## 13. السطر 14: عنوان MongoDB

```python
mongo_uri: str = os.getenv("MONGO_URI", "mongodb://localhost:27017")
```

هذا الحقل يخزن عنوان الاتصال بـMongoDB.

### `mongo_uri: str`

يعني أن القيمة المتوقعة نص.

### `os.getenv("MONGO_URI", ...)`

يبحث عن متغير بيئة اسمه `MONGO_URI`.

إذا كان موجودًا، يستخدمه. وإذا لم يكن موجودًا، يستخدم القيمة الافتراضية:

```text
mongodb://localhost:27017
```

في تشغيلك استخدمت MongoDB منفصلة على:

```powershell
$env:MONGO_URI = "mongodb://127.0.0.1:27018"
```

لذلك أصبحت الاتصالات الخاصة بالمشروع تذهب إلى المنفذ `27018` بدل `27017`، وبذلك لم نلمس قواعد مشاريعك الأخرى.

يستخدم هذا الإعداد في:

```text
main.py للاتصال
mongo_setup.py للاتصال وUpsert
spark_loader.py لاتصال Spark وMongoDB
```

---

## 14. السطر 15: اسم قاعدة البيانات

```python
mongo_database: str = os.getenv("MONGO_DATABASE", "orders_pipeline")
```

يحدد اسم قاعدة البيانات.

القيمة الافتراضية:

```text
orders_pipeline
```

وفي الاختبارات استخدمت مثلًا:

```powershell
$env:MONGO_DATABASE = "orders_pipeline_big"
```

أو:

```powershell
$env:MONGO_DATABASE = "orders_pipeline_debug_v4"
```

الفائدة هي عزل التجارب عن بعضها، وعزل مشروع المادة عن قواعد مشاريع أخرى.

يستخدم `main.py` هذا الحقل في:

```python
db = client[runtime_settings.mongo_database]
```

---

## 15. السطر 16: حد حجم الملف

```python
small_file_threshold_mb: float = float(
    os.getenv("SMALL_FILE_THRESHOLD_MB", "200")
)
```

يحدد الحد الذي يفصل الملف الصغير عن الكبير.

القيمة الافتراضية هي:

```text
200 MB
```

يتم تحويل النص إلى رقم عشري بواسطة:

```python
float(...)
```

بعدها يستخدمه `main.py` و`file_router.py`:

```text
size <= 200 → python_batch
size > 200  → pyspark
```

في مشروعك:

```text
sample_orders.csv ≈ 125 MB → Python Batch
orders_huge_mixed_quality.csv ≈ 12,650 MB → PySpark
```

وعند استخدام:

```powershell
--threshold-mb 0
```

فإن العينة، مهما كان حجمها، تصبح أكبر من صفر وتدخل مسار PySpark لأغراض الاختبار.

---

## 16. السطر 17: حجم دفعة Python

```python
batch_size: int = int(os.getenv("BATCH_SIZE", "5000"))
```

يحدد عدد السجلات التي يجمعها Python Batch قبل إرسالها إلى MongoDB.

القيمة الافتراضية:

```text
5000 سجل
```

يحول `int(...)` القيمة النصية إلى عدد صحيح.

في `batch_loader.py`، عندما تصل القائمة إلى 5,000 سجل، ينفذ البرنامج:

```python
insert_many(current, ordered=False)
```

الفائدة هي عدم تحميل الملف كاملًا في الذاكرة، وعدم تنفيذ عملية منفصلة لكل سجل.

---

## 17. السطر 18: عدد تقسيمات Spark

```python
spark_partitions: int = int(os.getenv("SPARK_PARTITIONS", "8"))
```

يحدد إعداد عدد تقسيمات Spark.

القيمة الافتراضية المكتوبة في الإعدادات هي:

```text
8
```

لكن في تشغيل Windows المحلي استخدمت:

```powershell
--spark-partitions 2
```

لتقليل الضغط على الذاكرة والقرص.

مهم للمناقشة: هذا الحقل لا يعني أن كل DataFrame يجب أن يعيد تقسيمه قسرًا. النسخة النهائية أزالت `repartition()` الكامل لتجنب Shuffle كبير، وتحتفظ بتقسيمات القراءة الطبيعية وتستخدم `mapPartitions`.

---

## 18. السطر 19: نمط تشغيل Spark

```python
spark_master: str = os.getenv("SPARK_MASTER", "local[2]")
```

يحدد أين وكيف يعمل Spark.

القيمة:

```text
local[2]
```

تعني تشغيل Spark محليًا باستخدام نواتين تقريبًا بدل الاتصال بعنقود Cluster خارجي.

هذا مناسب لمشروع فردي على جهاز شخصي. لا يعني أننا تخلينا عن المعالجة الموزعة داخل Spark؛ بل يعني أن Spark يعمل محليًا ويقسم البيانات إلى Partitions داخل الجهاز.

---

## 19. السطر 20: ذاكرة Driver

```python
spark_driver_memory: str = os.getenv("SPARK_DRIVER_MEMORY", "2g")
```

يحدد الذاكرة المخصصة لـSpark Driver.

الـDriver هو البرنامج الرئيسي الذي ينسق Jobs وStages ويجمع العدادات الصغيرة.

القيمة الافتراضية:

```text
2g
```

احتجنا هذا الإعداد لأن تشغيل `local[*]` على جهاز محدود تسبب في انهيار Java. لذلك ثبتنا عدد الأنوية والذاكرة بقيم أقل وأكثر أمانًا.

---

## 20. السطر 21: ذاكرة Executor

```python
spark_executor_memory: str = os.getenv("SPARK_EXECUTOR_MEMORY", "2g")
```

يحدد الذاكرة المخصصة لـSpark Executor.

الـExecutor ينفذ مهام القراءة والمعالجة على Partitions. في تشغيلك المحلي يعمل داخل نفس الجهاز، لكن ما زالت هذه القيمة تؤثر على إدارة موارد Spark.

---

## 21. السطر 22: اسم تطبيق Spark

```python
spark_app_name: str = os.getenv(
    "SPARK_APP_NAME",
    "HybridOrdersDataPipeline"
)
```

يحدد الاسم الذي يظهر لتطبيق Spark.

الاسم الافتراضي:

```text
HybridOrdersDataPipeline
```

هذا الاسم مفيد عند مراجعة Spark UI أو سجل التشغيل، لأنه يوضح أن التطبيق خاص بخط بيانات الطلبات الهجين.

---

## 22. الأسطر من 23 إلى 26: MongoDB Connector

```python
mongo_connector_package: str = os.getenv(
    "MONGO_CONNECTOR_PACKAGE",
    "org.mongodb.spark:mongo-spark-connector_2.12:10.3.0",
)
```

هذه القيمة تحدد حزمة الربط بين Spark وMongoDB.

تفكيك القيمة الافتراضية:

| الجزء | معناه |
|---|---|
| `org.mongodb.spark` | الجهة الناشرة للحزمة |
| `mongo-spark-connector` | اسم Connector |
| `_2.12` | إصدار Scala المتوافق |
| `10.3.0` | إصدار Connector |

يستخدم `spark_loader.py` هذه القيمة في:

```python
.config("spark.jars.packages", settings.mongo_connector_package)
```

وبفضلها يستطيع Spark تنفيذ:

```text
raw_df.write.format("mongodb")
```

وفي سجل تشغيلك ظهرت رسائل Ivy التي تؤكد أن Spark بحث عن Connector وحمله أو وجده في الكاش.

---

## 23. السطر 27: الملف المصدر

```python
source_file: str = os.getenv("SOURCE_FILE", "")
```

يخزن اسم أو مسار الملف المصدر إذا تم تحديده من متغير البيئة.

القيمة الافتراضية نص فارغ:

```text
""
```

في التشغيل الفعلي، `main.py` يحدد `source_file` من `args.input` باستخدام `Path(args.input).name`، لذلك تصبح أسماء مثل:

```text
sample_orders.csv
orders_huge_mixed_quality.csv
```

وتُحفظ داخل MongoDB والتقرير.

---

## 24. السطر 28

السطر فارغ للفصل بين حقول الإعدادات وخصائص الكلاس.

---

## 25. السطر 29: property

```python
@property
```

هذا Decorator يحول الدالة التالية إلى خاصية تُقرأ كأنها متغير.

بدل كتابة:

```python
settings.reports_file()
```

نكتب:

```python
settings.reports_file
```

---

## 26. السطر 30

```python
def reports_file(self) -> Path:
```

يعرّف خاصية اسمها `reports_file`، ونوع إرجاعها `Path`.

وظيفتها إعطاء المسار النهائي لملف النتائج.

---

## 27. السطر 31

```python
return REPORTS_DIR / "results.json"
```

يربط مجلد التقارير باسم الملف:

```text
reports/results.json
```

إذا كان `REPORTS_DIR`:

```text
C:\...\midterm-data-pipeline\reports
```

فالقيمة النهائية تكون:

```text
C:\...\midterm-data-pipeline\reports\results.json
```

يستخدم `main.py` هذه الخاصية هنا:

```python
write_results(settings.reports_file, result)
```

---

## 28. الأسطر 32 و33

```python


```

لا تنفذ عملية، وتفصل property عن إنشاء كائن الإعدادات.

---

## 29. السطر 34: إنشاء الإعدادات العامة

```python
settings = Settings()
```

ينشئ كائنًا عامًا من كلاس `Settings`.

عند هذه اللحظة تُقرأ كل متغيرات البيئة مرة واحدة، وتُحفظ القيم داخل الكائن.

مثلًا في PowerShell:

```powershell
$env:MONGO_URI = "mongodb://127.0.0.1:27018"
$env:MONGO_DATABASE = "orders_pipeline_big"
```

ثم عند استيراد `settings.py` تصبح القيم داخل:

```python
settings.mongo_uri
settings.mongo_database
```

ملاحظة مهمة: لأن `Settings` يستخدم `frozen=True`، لا نغير هذا الكائن أثناء التشغيل. `main.py` ينشئ نسخة Runtime عند الحاجة.

---

## 30. السطر 35

السطر فارغ ويفصل الكائن العام عن ثوابت أسماء المجموعات.

---

## 31. السطر 36

```python
RAW_COLLECTION = "orders_raw"
```

يحدد اسم مجموعة الطبقة الخام.

تستخدمها الوحدات بدل كتابة الاسم كنص عشوائي في أماكن كثيرة.

وظيفتها:

```text
حفظ كل ما وصل من الملف قبل التنظيف
```

---

## 32. السطر 37

```python
VALIDATED_COLLECTION = "orders_validated"
```

يحدد اسم المجموعة النهائية للسجلات المقبولة.

تحتوي على السجلات:

```text
valid
corrected
```

وتستخدم فيها قاعدة Unique على `order_id` وعمليات Upsert.

---

## 33. السطر 38

```python
QUARANTINE_COLLECTION = "orders_quarantine"
```

يحدد اسم مجموعة السجلات المعزولة.

تذهب إليها السجلات التي تحتوي أخطاء جوهرية تحتاج مراجعة أو لا يمكن تصحيحها آليًا، مع الاحتفاظ بـ`error_codes` و`error_details`.

---

## 34. السطر 39

السطر فارغ ويفصل أسماء المجموعات عن قائمة الأعمدة.

---

## 35. السطر 40

```python
EXPECTED_COLUMNS = [
```

يبدأ تعريف قائمة الأعمدة المتوقعة في CSV.

هذه القائمة مركزية ومهمة جدًا؛ لأن Python وSpark يجب أن يتفقا على نفس مخطط البيانات.

---

## 36. السطران 41 و42

```python
"order_id", "order_date", "status", "customer_id", "customer_name",
"customer_phone", "customer_email", "city", "district", "delivery_type",
```

هذه أول عشرة أعمدة من مخطط الطلب:

| العمود | وظيفته |
|---|---|
| `order_id` | المفتاح التجاري للطلب |
| `order_date` | تاريخ الطلب |
| `status` | حالة الطلب |
| `customer_id` | معرف العميل |
| `customer_name` | اسم العميل |
| `customer_phone` | هاتف العميل |
| `customer_email` | بريد العميل |
| `city` | المدينة |
| `district` | المنطقة |
| `delivery_type` | نوع التوصيل |

تقرأها Python كأسماء مفاتيح في `DictReader`، ويستخدمها Spark في بناء `RAW_SCHEMA` و`struct`.

---

## 37. السطران 43 و44

```python
"delivery_cost", "payment_method", "payment_status", "payment_amount",
"currency", "total_amount", "items_json",
```

تكمل هذه الأسطر الأعمدة السبعة المتبقية:

| العمود | وظيفته |
|---|---|
| `delivery_cost` | تكلفة التوصيل |
| `payment_method` | وسيلة الدفع |
| `payment_status` | حالة الدفع |
| `payment_amount` | مبلغ الدفع |
| `currency` | العملة مثل YER |
| `total_amount` | إجمالي الطلب |
| `items_json` | عناصر الطلب داخل JSON |

`items_json` هو أكثر حقل يحتاج عناية؛ لأنه JSON داخل CSV، ولذلك يضبط Spark قارئ CSV باستخدام `quote` و`escape` المناسبين.

---

## 38. السطر 45

```python
]
```

يغلق قائمة `EXPECTED_COLUMNS`.

في هذه اللحظة أصبح لدينا مخطط موحد مكون من 17 عمودًا.

---

## 39. كيف تنتقل إعدادات الملف إلى بقية المشروع؟

### في `main.py`

يستخدم:

```python
settings.mongo_uri
settings.mongo_database
settings.batch_size
settings.spark_partitions
settings.spark_master
```

ثم ينشئ `runtime_settings` مع قيم التشغيل الحالية.

### في `file_router.py`

يستخدم الحد:

```python
settings.small_file_threshold_mb
```

لتحديد المحرك.

### في `batch_loader.py`

يستخدم:

```python
settings.batch_size
```

لتقسيم الإدخال إلى دفعات.

### في `spark_loader.py`

يستخدم:

```python
settings.spark_master
settings.spark_driver_memory
settings.spark_executor_memory
settings.mongo_connector_package
settings.spark_partitions
```

لبناء SparkSession وقراءة وكتابة البيانات.

### في `mongo_setup.py`

يستخدم:

```python
settings.mongo_uri
settings.mongo_database
```

للاتصال وفتح قاعدة البيانات.

### في `metrics.py`

يستخدم `main.py` الخاصية:

```python
settings.reports_file
```

لحفظ النتائج.

---

## 40. مثال إعداد كامل من PowerShell

في بيئة تشغيل معزولة مثل بيئتك، يمكن كتابة:

```powershell
$env:MONGO_URI = "mongodb://127.0.0.1:27018"
$env:MONGO_DATABASE = "orders_pipeline_big"
$env:SMALL_FILE_THRESHOLD_MB = "200"
$env:BATCH_SIZE = "5000"
$env:SPARK_PARTITIONS = "2"
$env:SPARK_MASTER = "local[2]"
$env:SPARK_DRIVER_MEMORY = "2g"
$env:SPARK_EXECUTOR_MEMORY = "2g"
```

ثم عند تشغيل البرنامج، يقرأ `settings.py` هذه القيم بدل القيم الافتراضية.

---

## 41. إجابة جاهزة للدكتور

> `settings.py` هو مركز الإعدادات في المشروع. يستخدم Dataclass ثابتة لتجميع عنوان MongoDB واسم قاعدة البيانات وحد حجم الملف وحجم دفعة Python وإعدادات Spark واسم MongoDB Connector وقائمة الأعمدة المتوقعة. يقرأ القيم من متغيرات البيئة مع قيم افتراضية، وهذا يسمح بتغيير البيئة دون تعديل منطق البرنامج. كما يعرّف أسماء المجموعات الثلاث ومسار `results.json`. بهذه الطريقة تتفق كل المكونات على نفس الإعدادات والمخطط.

---

## 42. أسئلة مناقشة متوقعة

### لماذا فصلت الإعدادات في ملف مستقل؟

حتى لا نكرر القيم داخل الوحدات، ولتسهيل تشغيل المشروع في بيئات مختلفة دون تعديل الكود.

### لماذا استخدمت متغيرات البيئة؟

لأن عنوان قاعدة البيانات والذاكرة والمسارات قد تختلف بين الجهاز المحلي والخادم، كما أن ذلك يقلل وضع إعدادات البيئة داخل الكود.

### ما فائدة `frozen=True`؟

يحمي الإعدادات من التعديل العرضي أثناء التشغيل.

### لماذا ينشئ `main.py` كائن `runtime_settings` جديدًا؟

لأن الكائن الأصلي ثابت، ولأن بعض الخيارات تأتي من سطر الأوامر للتشغيل الحالي.

### لماذا توجد `EXPECTED_COLUMNS`؟

لتوحيد مخطط CSV بين Python وSpark وMongoDB، ومنع اختلاف ترتيب أو أسماء الأعمدة.

### لماذا `spark_master` هو `local[2]`؟

لأن المشروع يعمل على جهاز محلي محدود الموارد، ونواتان تحققان توازنًا بين المعالجة وتقليل ضغط الذاكرة.

### ما الفرق بين `spark_partitions` و`local[2]`؟

`local[2]` يحدد عدد أنوية التنفيذ المحلية، أما `spark_partitions` فهو إعداد لعدد تقسيمات Spark في بعض عمليات SQL، ولا يعني بالضرورة تنفيذ `repartition()` كامل.

### لماذا `items_json` موجود كنص في القائمة؟

لأنه يصل داخل CSV كحقل JSON نصي، ونحتاج أولًا قراءته كحقل واحد ثم تحليله داخل `quality_rules.py`.

---

## 43. الخلاصة

احفظ هذه الجملة:

> `settings.py` لا يعالج البيانات؛ هو يجهز لغة مشتركة لكل المشروع. يحدد أين توجد MongoDB، ما اسم القاعدة، متى نستخدم Python أو Spark، كيف نضبط Spark، ما أسماء المجموعات، وما أعمدة CSV المتوقعة.

والتسلسل المختصر هو:

```text
os.getenv
→ Settings
→ settings = Settings()
→ main.py يبني runtime_settings
→ بقية الملفات تستخدم نفس الإعدادات
```
