# شرح ملف `src/main.py` سطرًا سطرًا

## 1. وظيفة الملف

ملف `main.py` هو **نقطة الدخول الوحيدة** للمشروع. أي أن المستخدم لا يشغّل `file_router.py` أو `batch_loader.py` مباشرة، بل يشغّل الأمر:

```powershell
python -m src.main --input data/sample_orders.csv
```

ثم يتولى `main.py` تنسيق دورة الحياة كاملة:

```text
قراءة الخيارات
→ فحص حجم الملف
→ اختيار المحرك
→ إنشاء run_id
→ الاتصال بـMongoDB
→ تجهيز المجموعات والفهارس
→ تشغيل Python Batch أو PySpark
→ إضافة معلومات التشغيل
→ حفظ النتائج
→ إغلاق الاتصال
```

---

## 2. شرح الأسطر من 1 إلى 13: التعريف والاستيرادات

### السطر 1

```python
"""Single entry point for the hybrid orders pipeline."""
```

هذا يسمى **Module Docstring**، أي وصف مختصر للملف. يخبر المبرمج أن هذا الملف هو نقطة الدخول الوحيدة لخط البيانات الهجين الخاص بالطلبات.

كلمة `hybrid` تعني أن البرنامج يستطيع استخدام محركين: Python Batch للملفات الصغيرة وPySpark للملفات الكبيرة.

### السطر 2

```python
from __future__ import annotations
```

هذا يجعل Python يتعامل مع أنواع البيانات المكتوبة في الـType Hints بطريقة مرنة، خصوصًا الأنواع التي قد تعتمد على تعريفات تظهر لاحقًا. لا يغير دورة البيانات نفسها، لكنه يحسن توافق تعريفات الأنواع.

### السطر 4

```python
import argparse
```

مكتبة قياسية في Python لقراءة الخيارات التي يكتبها المستخدم في PowerShell، مثل:

```text
--input
--threshold-mb
--batch-size
--spark-partitions
```

بدونها لن يستطيع البرنامج معرفة اسم الملف أو الإعدادات التي أدخلها المستخدم.

### السطر 5

```python
import sys
```

يستخدم الملف هذا الاستيراد في السطر 70 لإرسال رسائل الخطأ إلى `stderr` بدلًا من `stdout`:

```python
print(..., file=sys.stderr)
```

الفائدة هي تمييز الخطأ عن الرسائل الطبيعية مثل `[Run]` و`[Done]`.

### السطر 6

```python
import uuid
```

مكتبة إنشاء المعرفات الفريدة. يستخدمها البرنامج لإنشاء `run_id` مختلف لكل عملية تشغيل.

مثال:

```text
1011f29c444440c898b0711c1dd2d178
```

هذا المعرف يربط سجلات Raw ونتائج التشغيل بعملية واحدة، ويفصل تشغيل اليوم عن تشغيل الأمس.

### السطر 7

```python
from pathlib import Path
```

يستورد `Path` للتعامل مع مسارات الملفات بطريقة منظمة، وخصوصًا لاستخراج اسم الملف فقط من المسار الكامل.

مثال:

```text
C:\data\orders_huge_mixed_quality.csv
```

يتحول إلى اسم مصدر:

```text
orders_huge_mixed_quality.csv
```

### السطر 9

```python
from config.settings import settings
```

يستورد كائن الإعدادات المركزي من `config/settings.py`. يحتوي هذا الكائن على:

```text
عنوان MongoDB
اسم قاعدة البيانات
حد حجم الملف
حجم دفعة Python
عدد تقسيمات Spark
ذاكرة Spark
اسم Connector
مسار results.json
```

الفكرة أن الإعدادات تكون في مكان واحد بدل تكرارها داخل كل وحدة.

### السطر 10

```python
from .elt_pipeline import run_python_elt
```

يستورد مسار ELT الخاص بـPython Batch. عند اختيار `python_batch` سيستدعي `main.py` هذه الدالة، وهي بدورها:

```text
تحميل Raw
→ قراءة Raw حسب run_id
→ تنظيف وتصنيف
→ الكتابة إلى Validated أو Quarantine
```

### السطر 11

```python
from .file_router import inspect_and_route
```

يستورد الموجه المسؤول عن فحص حجم الملف وتحديد المحرك المناسب.

الموجه لا ينظف البيانات ولا يكتب في MongoDB؛ وظيفته الوحيدة هي اتخاذ قرار:

```text
size <= threshold → python_batch
size > threshold  → pyspark
```

### السطر 12

```python
from .metrics import write_results
```

يستورد الدالة التي تضيف نتيجة التشغيل إلى:

```text
reports/results.json
```

الملف لا يستبدل النتائج السابقة عادةً، بل يضيف نتيجة جديدة إلى قائمة تاريخية من عمليات التشغيل.

### السطر 13

```python
from .mongo_setup import connect, setup_collections
```

يستورد دالتين من `mongo_setup.py`:

| الدالة | الوظيفة |
|---|---|
| `connect` | فتح الاتصال بـMongoDB وتنفيذ `ping` للتأكد من جاهزية السيرفر |
| `setup_collections` | إنشاء المجموعات والفهارس والـValidator عند الحاجة |

---

## 3. الأسطر من 16 إلى 24: دالة `parse_args`

### السطر 16

```python
def parse_args() -> argparse.Namespace:
```

يعرّف دالة اسمها `parse_args`. وظيفتها قراءة خيارات سطر الأوامر وإرجاعها في كائن اسمه `Namespace`.

نوع الإرجاع `argparse.Namespace` هو توضيح للمبرمج أن النتيجة ستكون كائنًا يحتوي على خصائص مثل:

```python
args.input
args.threshold_mb
args.batch_size
```

### السطر 17

```python
parser = argparse.ArgumentParser(
    description="Hybrid ELT pipeline for dirty e-commerce orders"
)
```

ينشئ كائن parser مسؤولًا عن تحليل خيارات الأمر. النص الموجود في `description` يظهر عند كتابة:

```powershell
python -m src.main --help
```

ويشرح أن البرنامج خط ELT هجين لطلبات تجارة إلكترونية غير نظيفة.

### السطر 18

```python
parser.add_argument(
    "--input",
    required=True,
    help="Path to the original dirty CSV"
)
```

يضيف خيار `--input`، وهو **إجباري** بسبب `required=True`.

مثال صحيح:

```powershell
python -m src.main --input data/sample_orders.csv
```

إذا لم يكتب المستخدم `--input`، يرفض البرنامج الأمر قبل بدء الاتصال أو قراءة البيانات.

القيمة التي تصل إلى البرنامج هي مسار ملف CSV الأصلي، وليس مسار مجلد.

### السطر 19

```python
parser.add_argument(
    "--threshold-mb",
    type=float,
    default=settings.small_file_threshold_mb
)
```

يضيف حد الحجم بالميجابايت. `type=float` يحول القيمة إلى رقم عشري.

إذا لم يكتب المستخدم هذا الخيار، يستخدم البرنامج القيمة الموجودة في الإعدادات، وهي في مشروعك:

```text
200 MB
```

أمثلة:

```powershell
--threshold-mb 200
--threshold-mb 0
```

استخدام `--threshold-mb 0` كان مفيدًا لاختبار PySpark على عينة صغيرة، لأنه يجبر Router على اختيار PySpark حتى لو كان الملف صغيرًا.

### السطر 20

```python
parser.add_argument(
    "--batch-size",
    type=int,
    default=settings.batch_size
)
```

يحدد عدد السجلات في دفعة Python Batch. القيمة الافتراضية في المشروع هي 5,000.

هذا الخيار يؤثر على مسار Python، وليس على قراءة Spark الأساسية.

مثال:

```powershell
--batch-size 5000
```

### السطر 21

```python
parser.add_argument(
    "--spark-partitions",
    type=int,
    default=settings.spark_partitions
)
```

يحدد إعداد تقسيمات Spark. يتم تمريره لاحقًا إلى `runtime_settings` حتى تستخدمه وحدة `spark_loader.py` في إعدادات Spark والعدادات.

في التشغيل المحلي استخدمنا قيمة قليلة مثل 2 لتقليل استهلاك الذاكرة. هذا لا يعني أن الملف لا يعالج بتقسيمات، بل يعني أننا لا نفتح عددًا كبيرًا من المهام المتزامنة على جهاز محدود الموارد.

### السطران 22 و23

```python
parser.add_argument(
    "--force-engine",
    choices=["python_batch", "pyspark"],
    default=None,
    help="Testing override; normal evaluation should use automatic routing"
)
```

يضيف خيارًا خاصًا بالاختبار والعرض. يسمح بإجبار البرنامج على محرك محدد:

```powershell
--force-engine python_batch
--force-engine pyspark
```

لكن التقييم الطبيعي يجب أن يعتمد على الحجم، لا على الإجبار. لذلك يقول النص إن الخيار للاختبار المراقب فقط.

### السطر 24

```python
return parser.parse_args()
```

ينفذ عملية التحليل الفعلية ويعيد الخيارات.

لو شغّلنا:

```powershell
python -m src.main --input data/sample_orders.csv --batch-size 5000
```

فستصبح القيم تقريبًا:

```python
args.input = "data/sample_orders.csv"
args.threshold_mb = 200.0
args.batch_size = 5000
args.spark_partitions = 8
args.force_engine = None
```

---

## 4. الأسطر من 27 إلى 35: بداية `main`

### السطر 27

```python
def main() -> int:
```

يعرّف الدالة الرئيسية ويعلن أنها ترجع عددًا صحيحًا. في هذا المشروع:

```text
0 = نجاح
1 = فشل
```

### السطر 28

```python
args = parse_args()
```

يستدعي الدالة السابقة لقراءة خيارات المستخدم وتخزينها في `args`.

هذا أول تنفيذ فعلي داخل دورة البرنامج.

### السطر 29

```python
route = inspect_and_route(args.input, args.threshold_mb)
```

يمرر مسار الملف والحد إلى Router.

يرجع Router قاموسًا يحتوي على معلومات مثل:

```python
{
    "path": "data/orders_huge_mixed_quality.csv",
    "file_name": "orders_huge_mixed_quality.csv",
    "file_size_mb": 12650.3196,
    "engine": "pyspark",
    "reason": "file_size_mb=12650.3196 > threshold_mb=200.0"
}
```

في هذه اللحظة لم تُقرأ السجلات بعد؛ تم فحص الملف وحجمه فقط.

### السطر 30

```python
engine = args.force_engine or route["engine"]
```

يحدد المحرك النهائي.

منطق `or` هو:

```text
إذا أعطى المستخدم force-engine استخدمه
وإلا استخدم قرار Router التلقائي
```

في التشغيل الطبيعي تكون `args.force_engine = None`، ولذلك يُستخدم `route["engine"]`.

### السطران 31 و32

```python
if args.force_engine:
    print(f"[File Router] forced engine={engine} for controlled demonstration")
```

إذا استخدم المستخدم `--force-engine`، يطبع البرنامج أن الاختيار تم إجباره لأغراض العرض أو الاختبار.

هذا يحافظ على الشفافية؛ فلا يظن الدكتور أن Router اختار محركًا تلقائيًا بينما تم إجباره يدويًا.

### السطر 33

```python
run_id = uuid.uuid4().hex
```

ينشئ معرف تشغيل فريدًا بدون شرطات.

مثال:

```text
cd653bc819634fcd932ae4dea6fc68af
```

يُستخدم هذا المعرف في:

```text
_id في Raw
run_id داخل Raw
run_id في Validated/Quarantine
ملخص results.json
تتبع التشغيل وإعادة التشغيل
```

### السطر 34

```python
source_file = Path(args.input).name
```

يستخرج اسم الملف من المسار، حتى يتم تخزين اسم واضح داخل MongoDB والتقرير.

مثلًا:

```text
من data/orders_huge_mixed_quality.csv
إلى orders_huge_mixed_quality.csv
```

### السطر 35

```python
print(f"[Run] run_id={run_id} source_file={source_file}")
```

يطبع بداية التشغيل حتى يستطيع المستخدم ربط رسائل Spark أو Python بنفس `run_id` واسم المصدر.

مثال:

```text
[Run] run_id=1011f29c... source_file=orders_huge_mixed_quality.csv
```

---

## 5. الأسطر من 37 إلى 49: إنشاء إعدادات التشغيل

### السطر 37

```python
runtime_settings = settings.__class__(
```

ينشئ نسخة جديدة من نفس نوع كائن الإعدادات. السبب هو دمج إعدادات المشروع الثابتة مع الخيارات التي كتبها المستخدم في الأمر الحالي.

بدل تعديل الكائن العام `settings`، ينشئ البرنامج كائنًا خاصًا بهذا التشغيل.

### السطر 38

```python
mongo_uri=settings.mongo_uri,
```

ينقل عنوان MongoDB من الإعدادات.

في التشغيل المعزول عندك أصبح العنوان:

```text
mongodb://127.0.0.1:27018
```

أما القيمة الافتراضية في الكود فهي `mongodb://localhost:27017`.

### السطر 39

```python
mongo_database=settings.mongo_database,
```

ينقل اسم قاعدة البيانات.

يمكن تغييره من PowerShell مثلًا:

```powershell
$env:MONGO_DATABASE = "orders_pipeline_big"
```

### السطر 40

```python
small_file_threshold_mb=args.threshold_mb,
```

يضع حد الحجم الذي قرأه المستخدم في إعدادات التشغيل الحالية.

مثلًا إذا كتب:

```powershell
--threshold-mb 200
```

فإن Runtime Settings تحفظ `200.0`.

### السطر 41

```python
batch_size=args.batch_size,
```

ينقل حجم دفعة Python إلى إعدادات التشغيل.

### السطر 42

```python
spark_partitions=args.spark_partitions,
```

ينقل عدد تقسيمات Spark إلى المسار الكبير.

### الأسطر من 43 إلى 47

```python
spark_master=settings.spark_master,
spark_driver_memory=settings.spark_driver_memory,
spark_executor_memory=settings.spark_executor_memory,
spark_app_name=settings.spark_app_name,
mongo_connector_package=settings.mongo_connector_package,
```

تنقل إعدادات Spark وMongoDB Connector من الإعدادات المركزية إلى كائن التشغيل:

| الحقل | وظيفته |
|---|---|
| `spark_master` | يحدد نمط التشغيل مثل `local[2]` |
| `spark_driver_memory` | ذاكرة Spark Driver |
| `spark_executor_memory` | ذاكرة Executor |
| `spark_app_name` | اسم التطبيق في Spark |
| `mongo_connector_package` | حزمة الربط بين Spark وMongoDB |

### السطر 48

```python
source_file=args.input,
```

يحفظ المسار الكامل للمصدر داخل إعدادات التشغيل. هذا مفيد للوحدات التي تحتاج معرفة الملف الذي تعمل عليه.

### السطر 49

```python
)
```

يغلق إنشاء كائن `runtime_settings`.

في هذه النقطة أصبح لدينا إعداد مخصص لهذا التشغيل، لكن لم تبدأ عملية تحميل السجلات بعد.

---

## 6. الأسطر من 50 إلى 54: الاتصال وتجهيز MongoDB

### السطر 50

```python
client = None
```

يهيئ متغير الاتصال بقيمة `None` قبل دخول `try`.

السبب هو أن `finally` في السطر 73 سيحتاج معرفة هل تم إنشاء اتصال أم لا. إذا فشل الاتصال قبل إنشاء `client`، فلن يحاول البرنامج إغلاق كائن غير موجود.

### السطر 51

```python
try:
```

يبدأ كتلة الحماية من الأخطاء. أي استثناء يحدث أثناء الاتصال أو القراءة أو التنظيف أو الكتابة سيذهب إلى `except`.

### السطر 52

```python
client = connect(runtime_settings)
```

ينشئ اتصال MongoDB ويعمل `ping`.

الترتيب مهم: البرنامج يتأكد من أن قاعدة البيانات متاحة قبل بدء عملية طويلة على ملف كبير.

### السطر 53

```python
db = client[runtime_settings.mongo_database]
```

يختار قاعدة البيانات بالاسم المحدد.

في تشغيلك النهائي:

```python
db = client["orders_pipeline_big"]
```

في MongoDB، الحصول على قاعدة بالاسم لا يعني دائمًا إنشاءها فورًا؛ تظهر فعليًا عندما تُكتب بيانات أو تُنشأ مجموعة.

### السطر 54

```python
setup_collections(db)
```

يجهز بنية MongoDB:

```text
orders_raw
orders_validated
orders_quarantine
```

وينشئ الفهارس المطلوبة، ومنها:

```text
Unique Index على orders_validated.order_id
Index على run_id في Raw وQuarantine
```

هذا السطر يضمن أن بقية دورة البرنامج ستجد البنية المطلوبة قبل الكتابة.

---

## 7. الأسطر من 55 إلى 59: اختيار مسار التنفيذ

### السطر 55

```python
if engine == "python_batch":
```

يسأل هل المحرك الذي اختاره Router هو Python Batch.

إذا كان الملف صغيرًا مثل `sample_orders.csv` بحجم يقارب 125 MB، والحد 200 MB، ستكون الإجابة نعم.

### السطر 56

```python
result = run_python_elt(
    args.input,
    db,
    runtime_settings,
    run_id,
    source_file
)
```

يبدأ مسار Python ELT.

الدالة تنفذ بالتسلسل:

```text
batch_loader.load_raw_batch
→ orders_raw
→ finalize_raw_run
→ clean_record
→ orders_validated أو orders_quarantine
→ عدادات metrics
```

ترجع الدالة قاموس النتائج إلى المتغير `result`.

### السطر 57

```python
else:
```

إذا لم يكن المحرك `python_batch`، فالمسار يكون PySpark.

في مشروعك، ملف 12.354 GB دخل إلى هذا الفرع.

### السطر 58

```python
from .spark_loader import load_large_with_spark
```

يستورد دالة Spark داخل الفرع نفسه بدل استيرادها في أعلى الملف.

الفائدة العملية أن متطلبات PySpark لا تُحمّل عند استخدام مسار Python Batch. هذا يجعل بدء الملفات الصغيرة أخف، ويفصل المسارين بوضوح.

### السطر 59

```python
result = load_large_with_spark(
    args.input,
    runtime_settings,
    run_id,
    source_file
).finish()
```

يبدأ مسار PySpark للملف الكبير.

الدالة تنفذ تقريبًا:

```text
إنشاء SparkSession
→ قراءة CSV بـSchema ثابت وquote/escape
→ حساب rows_read
→ كتابة كل السجلات إلى orders_raw
→ تطبيق quality UDF
→ mapPartitions للكتابة إلى Validated/Quarantine
→ تجميع العدادات
```

بعد عودة كائن `RunMetrics`، تستدعي `.finish()` لحساب الزمن ومعدل المعالجة.

ملاحظة مهمة للمناقشة: البرنامج لا يستخدم `collect()` لجمع ملايين السجلات؛ يجمع فقط نتائج صغيرة مثل العدادات من الـPartitions.

---

## 8. الأسطر من 60 إلى 65: توحيد النتيجة النهائية

### السطر 60

```python
result.update({
```

يضيف معلومات عامة إلى قاموس النتائج الذي رجع من Python أو Spark.

### السطر 61

```python
"router_reason": route["reason"],
```

يحفظ سبب اختيار المحرك.

مثال:

```text
file_size_mb=12650.3196 > threshold_mb=200.0
```

هذا مهم لإثبات أن اختيار PySpark كان تلقائيًا وليس عشوائيًا.

### السطر 62

```python
"threshold_mb": args.threshold_mb,
```

يحفظ الحد المستخدم في هذه العملية. بذلك نعرف لاحقًا هل التشغيل تم بحد 200 MB أو بحد 0 أثناء اختبار العينة.

### السطر 63

```python
"mongo_database": runtime_settings.mongo_database,
```

يحفظ اسم قاعدة البيانات التي استُخدمت فعليًا.

في تشغيلك المنفصل يجب أن يكون مثلًا:

```text
orders_pipeline_big
```

وعند اختبار العينة كان:

```text
orders_pipeline_debug_v4
```

### السطر 64

```python
"status": "success",
```

يضع حالة النجاح في النتيجة، لكن هذا السطر لا ينفذ إلا إذا خرجت دالة التحميل دون استثناء.

إذا حدث خطأ، لن يصل البرنامج إلى هذا الجزء، بل ينتقل إلى `except`.

### السطر 65

```python
})
```

يغلق قاموس المعلومات العامة ويحدث قاموس `result` الأصلي.

---

## 9. الأسطر من 66 إلى 68: حفظ النتائج والنجاح

### السطر 66

```python
write_results(settings.reports_file, result)
```

يحفظ النتيجة في:

```text
reports/results.json
```

الدالة في `metrics.py` تقرأ النتائج القديمة إن وجدت، ثم تضيف النتيجة الجديدة إلى القائمة.

لذلك قد يحتوي الملف على أكثر من تشغيل:

```json
[
  {"file_name": "demo_orders.csv", ...},
  {"file_name": "sample_orders.csv", ...},
  {"file_name": "orders_huge_mixed_quality.csv", ...}
]
```

### السطر 67

```python
print(f"[Done] results saved to {settings.reports_file}")
```

يطبع رسالة نجاح واضحة مع مكان حفظ التقرير.

هذه الرسالة ظهرت في تشغيلك حتى عندما بقيت رسائل تنظيف Spark بعد ذلك؛ لذلك ظهور `[Done]` يعني أن دورة البيانات الرئيسية انتهت وحُفظت النتائج.

### السطر 68

```python
return 0
```

يرجع رمز نجاح إلى نظام التشغيل.

في PowerShell، القيمة 0 تعني أن البرنامج انتهى بنجاح.

---

## 10. الأسطر من 69 إلى 75: معالجة الخطأ والإغلاق الآمن

### السطر 69

```python
except Exception as exc:
```

يمسك أي استثناء غير معالج يحدث داخل كتلة `try`.

أمثلة الأخطاء التي يمكن أن تصل إلى هنا:

```text
ملف غير موجود
MongoDB غير متاحة
Spark لا يبدأ
نفاد مساحة القرص
خطأ في Connector
فشل الكتابة
فشل فحص الاتساق
```

### السطر 70

```python
print(f"[Fatal] pipeline failed: {exc}", file=sys.stderr)
```

يطبع سبب الخطأ في `stderr` مع بادئة واضحة:

```text
[Fatal] pipeline failed: سبب الخطأ
```

هذا يساعد في تمييز الفشل عن التحذيرات الطبيعية.

### السطر 71

```python
return 1
```

يرجع رمز فشل إلى نظام التشغيل.

إذًا لدى الملف عقد واضح:

```text
0 = pipeline success
1 = pipeline failure
```

### السطر 72

السطر الفارغ يفصل منطقيًا بين `except` و`finally` ولا ينفذ شيئًا.

### السطر 73

```python
finally:
```

هذه الكتلة تُنفذ سواء نجح البرنامج أو فشل أو حدث استثناء.

### السطر 74

```python
if client is not None:
```

يتأكد أن اتصال MongoDB تم إنشاؤه بالفعل.

إذا فشل `connect()` قبل إرجاع العميل، تبقى قيمة `client=None` ولا ينفذ الإغلاق.

### السطر 75

```python
client.close()
```

يغلق اتصال MongoDB بعد نهاية التشغيل.

هذا مهم حتى لا تبقى اتصالات مفتوحة أو موارد محجوزة بعد انتهاء البرنامج.

---

## 11. الأسطر من 77 إلى 78: تشغيل الملف كبرنامج

### السطر 77

```python
if __name__ == "__main__":
```

يسأل Python: هل شُغّل هذا الملف مباشرة كنقطة دخول، أم تم استيراده كجزء من ملف آخر؟

عند الأمر:

```powershell
python -m src.main
```

تكون قيمة `__name__` مساوية لـ`__main__`، ولذلك ينفذ السطر 78.

### السطر 78

```python
raise SystemExit(main())
```

ينفذ `main()`، ثم يخرج من البرنامج بالرمز الذي رجعته:

```text
0 عند النجاح
1 عند الفشل
```

استخدام `SystemExit` يجعل رمز الإنهاء يصل بوضوح إلى Windows أو أي نظام تشغيل يستدعي البرنامج.

---

## 12. الدورة الكاملة عند تشغيل العينة

عند تنفيذ:

```powershell
python -m src.main --input data/sample_orders.csv --batch-size 5000
```

تحدث الأحداث بهذا الترتيب:

| الترتيب | الملف/الدالة | ماذا يحدث؟ |
|---:|---|---|
| 1 | `main.py` | يقرأ الخيارات |
| 2 | `file_router.py` | يفحص الحجم ويختار `python_batch` |
| 3 | `main.py` | ينشئ `run_id` |
| 4 | `mongo_setup.py` | يتصل بـMongoDB وينشئ البنية |
| 5 | `batch_loader.py` | يقرأ CSV Streaming على دفعات 5,000 |
| 6 | `orders_raw` | يحفظ المصدر كما وصل |
| 7 | `elt_pipeline.py` | يقرأ Raw حسب `run_id` |
| 8 | `quality_rules.py` | ينظف ويصنف كل سجل |
| 9 | `mongo_setup.py` | يعمل Upsert للسجلات المقبولة |
| 10 | `orders_quarantine` | يحفظ السجلات الجوهرية الخطأ |
| 11 | `metrics.py` | يحسب العدادات والزمن |
| 12 | `main.py` | يحفظ `results.json` ويغلق الاتصال |

---

## 13. الدورة الكاملة عند تشغيل الملف الكبير

عند تنفيذ:

```powershell
python -m src.main --input data/orders_huge_mixed_quality.csv --threshold-mb 200 --spark-partitions 2
```

تحدث الأحداث بهذا الترتيب:

| الترتيب | الملف/الدالة | ماذا يحدث؟ |
|---:|---|---|
| 1 | `main.py` | يقرأ الخيارات |
| 2 | `file_router.py` | يقرأ الحجم 12,650 MB تقريبًا ويختار PySpark |
| 3 | `main.py` | ينشئ `run_id` |
| 4 | `mongo_setup.py` | يتصل بقاعدة المشروع على `27018` |
| 5 | `spark_loader.py` | ينشئ SparkSession |
| 6 | `spark_loader.py` | يقرأ CSV بـSchema وquote/escape |
| 7 | Spark | يحسب `rows_read` |
| 8 | MongoDB Connector | يكتب كل المصدر إلى `orders_raw` |
| 9 | UDF | يطبق `clean_record` على كل سجل |
| 10 | `mapPartitions` | يكتب Validated وQuarantine على مستوى التقسيم |
| 11 | `RunMetrics` | يجمع العدادات فقط |
| 12 | `main.py` | يحفظ التقرير ويغلق العميل |

---

## 14. لماذا `main.py` مهم في المناقشة؟

يمكنك القول:

> `main.py` هو Orchestrator أو منسق خط البيانات. لا يحتوي كل قواعد التنظيف داخله، بل ينسق الوحدات المتخصصة. يبدأ بقراءة الخيارات، ثم يستدعي File Router، ثم ينشئ Run ID، ويتصل بـMongoDB، ويجهز المجموعات، وبعدها يختار مسار Python Batch أو PySpark. عند النجاح يضيف سبب التوجيه واسم قاعدة البيانات وحالة التنفيذ إلى النتائج، يحفظها في `results.json`، ثم يغلق الاتصال. وعند الفشل يعرض رسالة Fatal ويرجع رمز خروج يساوي 1.

هذه الإجابة تبين أنك تفهم الفصل بين المسؤوليات، وليس فقط تحفظ الكود.

---

## 15. أسئلة مباشرة عن `main.py`

### لماذا لا ينفذ `main.py` التنظيف بنفسه؟

لأن كل وحدة لها مسؤولية واحدة. فصل Router عن Loader عن Quality Rules يجعل الاختبار والصيانة أسهل، ويمنع تضخم ملف نقطة الدخول.

### لماذا تنشئ `runtime_settings` بدل استخدام `settings` مباشرة؟

حتى يتم دمج خيارات التشغيل الحالية مثل `threshold_mb` و`batch_size` و`spark_partitions` في كائن مستقل، دون تغيير الإعداد العام.

### لماذا يستخدم البرنامج `run_id`؟

لتتبع كل تشغيل وفصل سجلات Raw بين العمليات وإسناد العداد إلى تشغيل محدد.

### لماذا يوجد `try/except/finally`؟

`try` للتنفيذ، و`except` لعرض الخطأ وإرجاع رمز فشل، و`finally` لإغلاق اتصال MongoDB في كل الحالات.

### لماذا `client = None` قبل `try`؟

حتى يستطيع `finally` فحص هل تم إنشاء الاتصال قبل محاولة إغلاقه.

### لماذا استيراد `spark_loader` داخل `else`؟

لفصل مسار PySpark عن مسار Python Batch وعدم تحميل مكونات Spark عند تشغيل ملف صغير.

### ماذا يعني ظهور `[Done]`؟

يعني أن المسار الرئيسي انتهى وحُفظ `results.json`. قد تبقى بعده رسائل تنظيف من Spark، لكنها ليست بالضرورة فشلًا.

### ماذا يحدث إذا فشل الاتصال بـMongoDB؟

يحدث استثناء داخل `try`، وتظهر `[Fatal] pipeline failed: ...`، ويرجع البرنامج `1` بدل بدء قراءة الملف.

---

## 16. ملخص الحفظ قبل المناقشة

احفظ هذه الجملة:

> `main.py` لا يعالج كل البيانات بنفسه؛ هو المنسق. يقرأ الإعدادات والخيارات، يوجه الملف، ينشئ هوية التشغيل، يجهز MongoDB، يختار المحرك، يستلم النتيجة، يحفظ التقرير، ثم يغلق الاتصال بأمان.

وإذا طلب الدكتور تسلسل الأسطر، استخدم هذا المختصر:

```text
1–13  تعريف واستيرادات
16–24 parse_args
27–35 بداية main وRouter وrun_id
37–49 runtime settings
50–54 try وMongoDB
55–59 اختيار Python أو Spark
60–65 توحيد النتيجة
66–68 حفظ results والنجاح
69–75 الخطأ والإغلاق
77–78 نقطة الدخول
```
