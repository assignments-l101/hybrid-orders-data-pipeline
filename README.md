# Hybrid Orders Data Pipeline

## Midterm Big Data Pipeline Project — Individual Submission

هذا المستودع يحتوي على مشروع خط بيانات هجين لمعالجة ملف طلبات تجارة إلكترونية غير متجانس الجودة. صُمم المشروع ليكون قابلًا للتشغيل محليًا، وقابلًا للتتبع، وآمنًا عند إعادة التشغيل، مع اختيار محرك المعالجة تلقائيًا حسب حجم الملف.

> **ملاحظة مهمة:** ملف البيانات الأصلي حجمه يقارب **12.65 GB**، ولذلك لا يتم رفعه إلى GitHub. المستودع يحتوي على الكود، والاختبارات، والتوثيق، وعينة صغيرة فقط. يجب توفير ملف البيانات محليًا عند التشغيل.

---

## 1. Project Overview

يطبق المشروع نمط **ELT** بدل تنفيذ التنظيف قبل التخزين. يتم أولًا تحميل السجلات كما وصلت إلى طبقة `orders_raw`، ثم تُطبق قواعد الجودة والتصحيح بعد ذلك، وتُنقل كل سجلات الطلبات إلى إحدى الطبقتين النهائيتين:

| الطبقة | الغرض |
|---|---|
| `orders_raw` | الاحتفاظ الكامل بالسجل الأصلي مع Metadata للتتبع |
| `orders_validated` | السجلات السليمة أو التي أمكن تصحيحها آليًا |
| `orders_quarantine` | السجلات التي تحتاج مراجعة، مع أسباب العزل ونسخة من الأصل |

يستخدم النظام **Python Batch** للملفات التي لا تتجاوز `200 MB`، ويستخدم **PySpark** للملفات الأكبر. وبما أن ملف المقرر يبلغ نحو `12.65 GB`، فإن الـRouter يختار PySpark تلقائيًا عند تشغيله.

---

## 2. Project Objectives

يحقق المشروع الأهداف التالية:

1. إنشاء عينة قابلة لإعادة الإنتاج من ملف كبير دون تحميله كاملًا إلى الذاكرة.
2. اختيار محرك المعالجة تلقائيًا بناءً على حجم الملف.
3. تحميل البيانات الخام قبل تطبيق التحويلات وفق نمط ELT.
4. تطبيق قواعد جودة متعددة مع الاحتفاظ بسجل تدقيق للتصحيحات.
5. عزل السجلات التي لا يمكن تصحيحها بدل إسقاطها بصمت.
6. تنفيذ Bulk Upsert قابل لإعادة التشغيل ومنع Duplicate في الطبقة النهائية.
7. حفظ Metrics لكل تشغيل والتحقق من اتساق العدادات.
8. توفير اختبارات ووثائق قابلة للمراجعة والتسليم.

---

## 3. Architecture

```mermaid
flowchart TD
    A[CSV Input] --> B[create_small_sample.py]
    A --> C[main.py]
    C --> D[file_router.py]
    D -->|<= 200 MB| E[Python Batch]
    D -->|> 200 MB| F[PySpark]
    E --> G[orders_raw]
    F --> G
    G --> H[ELT Quality Rules]
    H --> I[Valid or Corrected]
    H --> J[Quarantined]
    I --> K[orders_validated]
    J --> L[orders_quarantine]
    K --> M[Metrics and Audit]
    L --> M
    M --> N[reports/results.json]
```

المسار التنفيذي المختصر هو:

```text
main.py
→ file_router.py
→ Python Batch أو PySpark
→ orders_raw
→ quality_rules.py
→ orders_validated أو orders_quarantine
→ metrics.py
→ reports/results.json
```

---

## 4. Data Schema

يتوقع المشروع ملف CSV يحتوي على الأعمدة التالية:

```text
order_id,order_date,status,customer_id,customer_name,
customer_phone,customer_email,city,district,delivery_type,
 delivery_cost,payment_method,payment_status,payment_amount,
 currency,total_amount,items_json
```

ويحتوي `items_json` على قائمة عناصر الطلب، مثل:

```json
[
  {
    "sku": "SKU-1010",
    "name": "هاتف سامسونج A54",
    "qty": 1,
    "unit_price": 215000.0,
    "total": 215000.0
  }
]
```

يتم التعامل مع هذا الحقل بحذر لأن JSON موجود داخل CSV ويحتوي على فواصل وعلامات اقتباس داخلية.

---

## 5. Repository Structure

```text
midterm-data-pipeline/
├── config/
│   ├── __init__.py
│   └── settings.py
├── data/
│   ├── demo_orders.csv
│   └── README.md                 # يوضح مصدر البيانات عند إضافته
├── docs/
│   ├── architecture.md
│   ├── lifecycle_explanation_ar.md
│   ├── presentation_script.md
│   └── *_explanation_ar.md
├── reports/
│   ├── results.json              # ناتج التشغيل المحلي، لا يرفع عادة إلى GitHub
│   └── results.md
├── src/
│   ├── main.py
│   ├── file_router.py
│   ├── create_small_sample.py
│   ├── batch_loader.py
│   ├── spark_loader.py
│   ├── quality_rules.py
│   ├── elt_pipeline.py
│   ├── mongo_setup.py
│   └── metrics.py
├── tests/
│   ├── test_cleaning_rules.py
│   ├── test_classification.py
│   ├── test_elt_flow.py
│   └── test_router.py
├── .gitignore
├── docker-compose.yml
├── pytest.ini
├── requirements.txt
└── README.md
```

---

## 6. Requirements

يتطلب التشغيل:

| المكوّن | الاستخدام |
|---|---|
| Python 3.10 أو أحدث | تشغيل الكود والاختبارات |
| Java 17 | تشغيل PySpark |
| MongoDB Community Server | تخزين Raw وValidated وQuarantine |
| PySpark 3.5.x | معالجة الملفات الكبيرة |
| MongoDB Spark Connector | الكتابة من Spark إلى MongoDB |

لا تستخدم Excel لفتح الملف الأصلي؛ حجمه كبير جدًا، كما أن فتحه ببرنامج جداول قد يغير الترميز أو الاقتباسات.

---

## 7. Installation — Windows PowerShell

افتح PowerShell داخل مجلد المشروع ونفذ:

```powershell
py -3.10 -m venv .venv310
.\.venv310\Scripts\Activate.ps1
python -m pip install --upgrade pip
python -m pip install -r requirements.txt
```

إذا منع PowerShell تشغيل البيئة الافتراضية:

```powershell
Set-ExecutionPolicy -Scope Process Bypass
.\.venv310\Scripts\Activate.ps1
```

تحقق من الإصدارات:

```powershell
python --version
java -version
```

---

## 8. MongoDB Configuration

يستخدم المشروع متغيرات البيئة حتى لا نضطر إلى تعديل الكود عند تغيير الاتصال.

الإعداد الافتراضي هو:

```text
mongodb://localhost:27017
```

إذا كانت هناك مشاريع أخرى على MongoDB الأساسية، يمكن تشغيل نسخة منفصلة للمشروع على المنفذ `27018`، ثم استخدام:

```powershell
$env:MONGO_URI = "mongodb://127.0.0.1:27018"
$env:MONGO_DATABASE = "orders_pipeline_big"
```

بهذا يتم عزل المشروع عن قواعد البيانات الموجودة على المنفذ `27017`.

يجب أن تكون MongoDB متاحة قبل تشغيل Pipeline. للتحقق من المنفذ:

```powershell
Test-NetConnection 127.0.0.1 -Port 27018
```

المطلوب:

```text
TcpTestSucceeded : True
```

---

## 9. Creating a Reproducible Sample

لا ترفع ملف البيانات الكبير إلى GitHub. بعد وضع الملف محليًا، أنشئ عينة باستخدام الأداة الرسمية:

```powershell
python -m src.create_small_sample `
  --input data/orders_huge_mixed_quality.csv `
  --output data/orders_sample.csv `
  --rows 100000
```

يمكن تغيير العدد، مثل إنشاء عينة من 10,000 صف:

```powershell
python -m src.create_small_sample --input data/orders_huge_mixed_quality.csv --output data/huge_preview_utf8.csv --rows 10000
```

تستخدم الأداة Streaming وتحافظ على Header وترميز UTF‑8 واقتباسات `items_json`.

---

## 10. Running the Python Batch Path

لتشغيل ملف صغير أو عينة أقل من `200 MB`:

```powershell
python -m src.main --input data/orders_sample.csv --batch-size 5000
```

يتوقع أن يظهر في بداية التشغيل:

```text
engine=python_batch
```

يقرأ `batch_loader.py` الصفوف باستخدام `csv.DictReader`، ويجمع عددًا محدودًا منها، ثم يستخدم `insert_many` لإدخالها إلى `orders_raw`.

---

## 11. Running the PySpark Path

لتشغيل الملف الكبير، يجب أن تكون Java وMongoDB جاهزتين، وأن يكون هناك مساحة كافية على القرص.

في جهاز محدود الموارد، استخدم إعدادًا محليًا منخفضًا:

```powershell
$env:SPARK_MASTER = "local[2]"
$env:SPARK_DRIVER_MEMORY = "2g"
$env:SPARK_EXECUTOR_MEMORY = "2g"
$env:PYSPARK_SUBMIT_ARGS = "--master local[2] --driver-memory 2g --executor-memory 2g pyspark-shell"
$env:SPARK_LOCAL_DIR = "D:\spark-temp"
New-Item -ItemType Directory -Force D:\spark-temp | Out-Null
```

ثم شغل:

```powershell
python -m src.main `
  --input data/orders_huge_mixed_quality.csv `
  --threshold-mb 200 `
  --spark-partitions 2
```

في بداية التشغيل يجب أن يظهر:

```text
engine=pyspark
```

ويظهر أيضًا ما يثبت عدم تنفيذ Shuffle كامل:

```text
no full repartition shuffle configured
```

> **تحذير مساحة:** ملف المصدر وحده حجمه نحو `12.65 GB`. يحتاج MongoDB مساحة إضافية لحفظ Raw وValidated وQuarantine، ويحتاج Spark مساحة مؤقتة. لا تبدأ التشغيل الكامل إذا كانت المساحة الفارغة أقل من المساحة المطلوبة للتخزين والنتائج.

---

## 12. Quality Rules

ينفذ `quality_rules.py` قواعد جودة متعددة، من أهمها:

| القاعدة | الإجراء |
|---|---|
| الأرقام العربية | تحويل الأرقام العربية والفواصل العشرية العربية |
| تنسيق الأرقام | إزالة أو تفسير الفواصل عند الحاجة |
| الأسعار بالكلمات أو القيم غير المعروفة | تصحيح قابل للتفسير أو عزل |
| الهاتف | التحقق من وجود تنسيق مقبول |
| البريد الإلكتروني | التحقق من الصيغة الأساسية |
| التاريخ | توحيد التاريخ وعزل التاريخ المستحيل |
| المرادفات | توحيد بعض القيم النصية |
| `items_json` | تحليل JSON العادي والمهروب |
| الإجماليات | إعادة حساب ومقارنة إجمالي الطلب |
| الحقول الحرجة | عزل السجل عند فقدان مفتاح أو قيمة أساسية |

كل سجل يحصل على حالة واحدة:

```text
valid
corrected
quarantined
```

---

## 13. Audit Trail and Quarantine

عند تصحيح سجل، تحفظ طبقة التدقيق معلومات مثل:

```text
اسم الحقل
القيمة الأصلية
القيمة المصححة
رمز قاعدة التصحيح
```

وعند تعذر التصحيح، ينتقل السجل إلى `orders_quarantine` مع:

```text
error_codes
error_details
raw_record
run_id
source_file
source_row_number
```

لا يتم إسقاط السجل السيئ بصمت، وهذا يجعل النتيجة قابلة للمراجعة والتفسير.

---

## 14. Upsert and Idempotency

يستخدم المشروع `order_id` كمفتاح العمل التجاري في `orders_validated`، ويستخدم `record_hash` لمعرفة هل تغيرت بيانات السجل.

عند إعادة التشغيل:

| الحالة | السلوك |
|---|---|
| `order_id` غير موجود | `inserted_count` يزيد |
| `order_id` موجود والبصمة تغيرت | `updated_count` يزيد |
| `order_id` موجود والبصمة لم تتغير | `unchanged_count` يزيد |

يتم تنفيذ Bulk Upsert بدل نمط `check-then-insert`، ويمنع Unique Index في الطبقة النهائية إنشاء أكثر من سجل تجاري لنفس `order_id`.

أما `orders_raw` فهي طبقة تاريخية؛ ولذلك يمكن أن تحتوي سجلات من تشغيلات متعددة مرتبطة بـ`run_id`.

---

## 15. Metrics and Consistency Check

يحفظ كل تشغيل نتيجة في:

```text
reports/results.json
```

وتتضمن النتائج عادة:

```text
run_id
file_name
file_size_mb
engine_used
rows_read
raw_loaded
valid_count
corrected_count
quarantine_count
elapsed_seconds
throughput
inserted_count
updated_count
unchanged_count
error_case_counts
status
```

يتحقق البرنامج من المعادلة التالية قبل اعتماد التشغيل:

```text
raw_loaded = valid_count + corrected_count + quarantine_count
```

نتيجة عينة صحيحة من 10,000 سجل:

```text
10000 = 7008 + 2050 + 942
```

---

## 16. Testing

شغل الاختبارات من داخل البيئة الافتراضية:

```powershell
pytest -q
```

تغطي الاختبارات:

```text
قواعد التنظيف
تحليل items_json
التواريخ والبريد والهاتف
تصنيف Validated وQuarantine
Upsert وIdempotency
ELT flow
File Router
```

---

## 17. Verified Evidence

تم التحقق من المشروع على مراحل مستقلة:

| الاختبار | النتيجة |
|---|---|
| عينة Python Batch | قراءة وتحميل ناجحان |
| عينة PySpark من 10,000 سجل | `7008 valid`, `2050 corrected`, `942 quarantine` |
| فحص اتساق العداد | `10000 = 7008 + 2050 + 942` |
| الملف الكبير | اختيار PySpark تلقائيًا بسبب الحجم |
| الاختبارات | نجاح مجموعة الاختبارات المحلية |

الأرقام الموجودة في `reports/results.json` هي نتائج تشغيل محلية، ويجب عدم اختلاق أرقام جديدة عند إعداد التقرير. إذا تغيرت إعدادات الجهاز أو قاعدة البيانات، قد يختلف الزمن ومعدل المعالجة.

---

## 18. GitHub Data Policy

لا ترفع الملفات التالية إلى GitHub:

```text
orders_huge_mixed_quality.csv
sample_orders.csv
huge_preview.csv
huge_preview_utf8.csv
.venv310/
reports/results.json
MongoDB data files
```

يرفع المستودع الكود والتوثيق والاختبارات وعينة العرض الصغيرة فقط. يظل ملف المقرر الكبير محليًا، أو يشارك الدكتور رابطًا رسميًا له.

للتأكد من الملفات قبل الرفع:

```powershell
git status --short
```

يجب ألا يظهر ملف البيانات الكبير ضمن الملفات التي ستتم إضافتها.

---

## 19. GitHub Submission

بعد إنشاء مستودع GitHub فارغ:

```powershell
git init
git add .
git commit -m "Complete hybrid orders data pipeline"
git branch -M main
git remote add origin https://github.com/<username>/<repository>.git
git push -u origin main
```

استبدل `<username>` و`<repository>` ببيانات حسابك. أرسل للدكتور رابط المستودع، وتأكد أن المستودع **Public** إذا كان الدكتور يحتاج فتحه دون تسجيل دخول.

---

## 20. Presentation Flow

لشرح المشروع في المناقشة، استخدم التسلسل التالي:

1. ابدأ بفكرة المشروع ومشكلة جودة البيانات.
2. اشرح أن `main.py` هو Orchestrator.
3. وضح أن `file_router.py` يختار المحرك حسب الحجم.
4. اعرض Python Batch للعينة الصغيرة.
5. اعرض PySpark للملف الكبير.
6. اشرح أن Raw تُحفظ قبل التنظيف وفق ELT.
7. اعرض `orders_validated` و`orders_quarantine`.
8. اشرح `error_codes` و`corrections` و`raw_record`.
9. اشرح Unique Index وBulk Upsert وIdempotency.
10. اعرض `results.json` ومعادلة الاتساق.
11. اختم بسبب عدم رفع ملف 12.65 GB إلى GitHub.

الجملة الختامية المقترحة:

> هذا مشروع خط بيانات هجين قابل للتتبع وإعادة التشغيل؛ يختار Python Batch أو PySpark تلقائيًا، يحفظ Raw قبل التحويل، يطبق قواعد جودة قابلة للتفسير، يعزل الأخطاء بدل إسقاطها، ويضمن عدم تكرار السجلات التجارية باستخدام Upsert وUnique Index.

---

## 21. Technical References

[1]: https://spark.apache.org/docs/latest/sql-data-sources-csv.html "Apache Spark CSV Data Source"

[2]: https://www.mongodb.com/docs/languages/python/pymongo-driver/current/crud/bulk-write/ "PyMongo Bulk Write Operations"

[3]: https://www.mongodb.com/docs/spark-connector/current/ "MongoDB Spark Connector"
