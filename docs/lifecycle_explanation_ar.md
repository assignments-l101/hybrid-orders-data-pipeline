# دورة حياة مشروع Hybrid Orders Data Pipeline

## 1. الفكرة العامة

هذا المشروع عبارة عن **خط بيانات هجين Hybrid Data Pipeline** لمعالجة ملف طلبات تجارة إلكترونية غير نظيف. كلمة هجين تعني أن البرنامج لا يستخدم محركًا واحدًا دائمًا، بل يختار محرك المعالجة بناءً على حجم الملف:

| حالة الملف | المحرك | سبب الاختيار |
|---|---|---|
| ملف صغير أو عينة أقل من الحد | Python Batch | مناسب للملفات التي يمكن قراءتها على دفعات صغيرة دون الحاجة إلى معالجة موزعة |
| ملف كبير يتجاوز الحد | PySpark | مناسب لمعالجة البيانات الكبيرة بتقسيمات متعددة وتقليل الضغط على الذاكرة |

البرنامج لا يحذف السجل السيئ مباشرة. بل يطبّق مبدأ **Raw First**: يحفظ نسخة من كل سجل كما وصل أولًا، ثم ينظفه ويصنفه إلى `Validated` أو `Quarantine`. بهذه الطريقة نستطيع الرجوع إلى المصدر، ونعرف ماذا تغير، ولماذا عُزل أي سجل.

> الفكرة الأساسية التي تقولها للدكتور: البرنامج يفصل بين **حفظ المصدر كما هو** وبين **اتخاذ قرار الجودة**. لذلك لا نفقد البيانات حتى عندما تكون تالفة أو ناقصة.

---

## 2. نقطة البداية: الأمر الذي يشغّل المشروع

الأمر المعتاد هو:

```powershell
python -m src.main --input data/orders_huge_mixed_quality.csv --threshold-mb 200 --spark-partitions 2
```

هذا الأمر يعني الآتي:

| الجزء | وظيفته |
|---|---|
| `python -m src.main` | تشغيل وحدة `main.py` كنقطة دخول رسمية للمشروع |
| `--input` | تحديد مسار ملف CSV المصدر |
| `--threshold-mb 200` | الحد الذي يقرر هل الملف صغير أم كبير |
| `--spark-partitions 2` | عدد تقسيمات Spark المستخدمة في الإعدادات المحلية |

في بيئة Windows المحلية احتاج التشغيل أيضًا إلى متغيرات مؤقتة، مثل `MONGO_URI` و`MONGO_DATABASE` و`SPARK_HOME`، لكن هذه المتغيرات لا تغير منطق دورة البيانات؛ هي فقط تحدد مكان الخدمة وموارد التشغيل.

---

## 3. المرحلة الأولى: `config/settings.py`

هذا الملف هو **مركز الإعدادات**. بدل أن نضع قيم MongoDB والذاكرة داخل كل ملف، يقرأها المشروع مرة واحدة من متغيرات البيئة ويضع لها قيمًا افتراضية.

أهم الإعدادات هي:

| الإعداد | القيمة الافتراضية | الاستخدام |
|---|---:|---|
| `MONGO_URI` | `mongodb://localhost:27017` | عنوان MongoDB |
| `MONGO_DATABASE` | `orders_pipeline` | اسم قاعدة البيانات |
| `SMALL_FILE_THRESHOLD_MB` | `200` | حد التحويل بين Python وSpark |
| `BATCH_SIZE` | `5000` | عدد السجلات في دفعة Python |
| `SPARK_PARTITIONS` | `8` | إعداد عدد تقسيمات Spark |
| `SPARK_MASTER` | `local[2]` | تشغيل Spark محليًا بنواتين |
| `SPARK_DRIVER_MEMORY` | `2g` | ذاكرة Driver |
| `SPARK_EXECUTOR_MEMORY` | `2g` | ذاكرة Executor |

كما يعرّف الملف أسماء المجموعات الثلاث:

```text
orders_raw
orders_validated
orders_quarantine
```

ويعرّف قائمة الأعمدة السبعة عشر المتوقعة، وهي نفس أعمدة ملف الدكتور. وجود قائمة موحدة مهم حتى لا يقرأ Python الأعمدة بطريقة ويقرأ Spark الأعمدة بطريقة مختلفة.

---

## 4. المرحلة الثانية: `src/main.py`

هذا هو **المنسق الرئيسي Orchestrator**. لا ينفذ كل تفاصيل التنظيف بنفسه، بل يستدعي الملفات المتخصصة بالترتيب.

دورة `main.py` بالتفصيل:

### 4.1 قراءة الخيارات

الدالة `parse_args()` تقرأ مسار الملف، وحد الحجم، وحجم دفعة Python، وعدد تقسيمات Spark، وتسمح بخيار اختبار اسمه `force-engine`.

### 4.2 فحص الملف واختيار المحرك

يستدعي البرنامج:

```python
route = inspect_and_route(args.input, args.threshold_mb)
```

ثم يحدد:

```python
engine = args.force_engine or route["engine"]
```

### 4.3 إنشاء `run_id`

لكل تشغيل رقم فريد:

```python
run_id = uuid.uuid4().hex
```

وظيفة `run_id` هي ربط كل السجلات والعدادات والتقرير بتشغيل واحد. إذا أعدنا تشغيل نفس الملف، لا تختلط سجلات التشغيل الأول بالثاني.

### 4.4 الاتصال بقاعدة البيانات

يستدعي `connect()` ثم يختبر MongoDB باستخدام `ping`. إذا فشل الاتصال يتوقف البرنامج قبل قراءة الملف، حتى لا يبدأ تشغيلًا ناقصًا.

### 4.5 تجهيز المجموعات والفهارس

يستدعي `setup_collections(db)` لإنشاء المجموعات والفهارس المطلوبة إذا لم تكن موجودة.

### 4.6 اختيار المسار

إذا كان المحرك `python_batch` يستدعي:

```python
run_python_elt(...)
```

أما إذا كان المحرك `pyspark` فيستدعي:

```python
load_large_with_spark(...).finish()
```

### 4.7 حفظ التقرير

بعد انتهاء المسار، يضيف البرنامج سبب اختيار المحرك واسم قاعدة البيانات والحالة، ثم يستدعي:

```python
write_results(settings.reports_file, result)
```

وفي النهاية يطبع:

```text
[Done] results saved to reports/results.json
```

---

## 5. المرحلة الثالثة: `src/file_router.py`

هذا الملف مسؤول عن **قرار التوجيه فقط**. لا يقرأ السجلات ولا ينظفها.

يعمل بالخطوات التالية:

1. يتأكد أن مسار الملف موجود.
2. يقرأ حجم الملف بالبايت.
3. يحوله إلى MB.
4. يقارن الحجم بالحد المحدد.
5. يعيد اسم المحرك وسبب القرار.

مثال ملف صغير:

```text
file_size_mb=125.2105 <= threshold_mb=200.0 engine=python_batch
```

مثال الملف الكبير:

```text
file_size_mb=12650.3196 > threshold_mb=200.0 engine=pyspark
```

القرار لا يعتمد على التخمين أو عدد الصفوف، بل على حجم الملف، وهذا يحقق متطلب **File Router**. في حالتك، الملف الكبير حجمه 12.354 GB، ولذلك اختار البرنامج PySpark تلقائيًا.

---

## 6. تجهيز MongoDB: `src/mongo_setup.py`

هذا الملف مسؤول عن ثلاثة أشياء: الاتصال، إنشاء البنية، والكتابة الآمنة.

### 6.1 `connect()`

ينشئ `MongoClient` ويستدعي:

```python
client.admin.command("ping")
```

إذا رجع MongoDB بنجاح، نعرف أن الاتصال صالح قبل بدء المعالجة.

### 6.2 `setup_collections()`

ينشئ المجموعات التالية:

| المجموعة | وظيفتها |
|---|---|
| `orders_raw` | حفظ المصدر كما وصل، مع تاريخ كل تشغيل |
| `orders_validated` | حفظ السجلات السليمة أو التي أمكن تصحيحها |
| `orders_quarantine` | حفظ السجلات التي تحتاج مراجعة بشرية |

سياسة `orders_raw` مختلفة عن الطبقة النهائية: لا يوجد عليها Unique Index على `order_id` ولا Validator صارم، لأن الهدف هو الاحتفاظ بكل ما جاء من المصدر حتى لو تكرر أو كان ناقصًا.

أما `orders_validated` ففيها:

```text
unique index on order_id
```

والسبب أن الطلب التجاري الواحد يجب ألا يظهر مرتين في الطبقة النهائية.

ويوجد فهرس على `run_id` في `orders_raw` و`orders_quarantine` لتسهيل تتبع سجلات تشغيل محدد.

### 6.3 `upsert_documents()`

هذه الدالة تحقق **Idempotency**. معناها أن إعادة تشغيل نفس السجلات لا تنشئ نسخًا مكررة في `orders_validated`.

الدورة هي:

1. تجميع السجلات حسب `order_id` داخل الدفعة.
2. قراءة السجلات الموجودة مسبقًا بنفس المفاتيح.
3. مقارنة `record_hash` القديم بالجديد.
4. إذا لم يوجد السجل: `inserted_count`.
5. إذا وجد وتغير: `updated_count`.
6. إذا وجد ولم يتغير: `unchanged_count`.
7. تنفيذ `bulk_write` باستخدام `UpdateOne(..., upsert=True)`.

هذه النقطة مهمة في المناقشة؛ لأن `insert_many` وحده قد ينشئ Duplicate، أما `Upsert` فيحدث السجل أو يضيفه حسب حالته.

---

## 7. مسار الملف الصغير: `src/batch_loader.py`

هذا المسار يستخدم Python عندما يكون الملف تحت الحد.

### 7.1 القراءة Streaming

يفتح الملف بترميز UTF‑8 ويدعم BOM:

```python
Path(input_path).open("r", encoding="utf-8-sig", newline="")
```

ثم يستخدم:

```python
csv.DictReader(handle)
```

وبذلك يصبح كل سجل قاموسًا باسم العمود وقيمته.

### 7.2 إضافة بيانات التتبع

لكل سجل يضيف البرنامج:

```text
_id = run_id:row_number
run_id
source_file
source_row_number
ingested_at
engine_used
raw_record
```

`raw_record` هو نسخة السجل الأصلي قبل التنظيف.

### 7.3 الكتابة على دفعات

لا يرسل كل سجل منفردًا إلى MongoDB. يضع السجلات في قائمة حتى تصل إلى `batch_size=5000`، ثم ينفذ:

```python
raw_collection.insert_many(current, ordered=False)
```

ميزة ذلك هي تقليل عدد الاتصالات وتحسين الأداء مع عدم تحميل الملف كاملًا إلى الذاكرة.

### 7.4 العدادات

يسجل:

```text
rows_read
raw_loaded
batch_count
raw_insert_errors
throughput
```

بعد اكتمال Raw يبدأ الجزء التالي من ELT.

---

## 8. مسار ELT: `src/elt_pipeline.py`

ELT تعني أن البرنامج **يحمّل المصدر أولًا ثم ينظفه داخل بيئة التخزين/المعالجة**.

الدالة الأساسية في المسار الصغير هي:

```python
run_python_elt()
```

وتعمل بترتيب واضح:

```text
1. load_raw_batch()
2. finalize_raw_run()
```

### 8.1 لماذا Raw قبل التنظيف؟

لأننا نريد ألا نفقد أي سجل، حتى لو كان غير صالح. إذا نظفنا قبل التخزين وفشل التنظيف، فقد يختفي السجل ولا نعرف ماذا وصل أصلًا.

### 8.2 قراءة Raw حسب `run_id`

تستخرج `finalize_raw_run()` سجلات التشغيل الحالي فقط:

```python
db["orders_raw"].find({"run_id": run_id}).sort("source_row_number", 1)
```

### 8.3 التنظيف والتصنيف

لكل `raw_doc` تستدعي:

```python
result = clean_record(raw_doc.get("raw_record", {}))
```

ثم تضيف metadata وتولد `record_hash`.

### 8.4 التوجيه إلى الطبقة النهائية

إذا كانت الحالة `quarantined`، تذهب إلى `orders_quarantine`.

وإذا كانت الحالة `valid` أو `corrected`، تذهب إلى `orders_validated` باستخدام Bulk Upsert.

### 8.5 دفعات ELT

يستخدم المسار دفعات نهائية حجمها 2,000 سجل، ويطبع تقدمًا كل 5,000 سجل:

```text
[ELT] classified=5000 valid=... corrected=... quarantined=...
```

في النهاية يتحقق من المعادلة:

```text
raw_loaded = valid_count + corrected_count + quarantine_count
```

هذه معادلة اتساق أساسية؛ إذا لم تتحقق فهذا يعني أن هناك سجلات اختفت أو تكررت أثناء التحويل.

---

## 9. قواعد الجودة: `src/quality_rules.py`

هذا هو قلب المشروع. الدالة:

```python
clean_record(raw)
```

لا تحذف السجل، بل تعيد نسخة مصنفة تحتوي على التصحيحات أو الأخطاء.

### القواعد بالتسلسل

| رقم | القاعدة | النتيجة |
|---:|---|---|
| 1 | إزالة المسافات الزائدة | توحيد النصوص |
| 2 | التحقق من `order_id` و`customer_id` | عزل المفتاح المفقود |
| 3 | تحويل الأرقام العربية | دعم الأرقام المحلية |
| 4 | تطبيع المبالغ والعملات | تحويل النصوص إلى أرقام و`YER` |
| 5 | تطبيع الهاتف | إزالة المسافات والشرطات ومعالجة `+967` |
| 6 | إصلاح رموز البريد الواضحة | معالجة `@@` و`..` عند الإمكان |
| 7 | توحيد التاريخ | تحويله إلى ISO ورفض التاريخ المستحيل |
| 8 | توحيد الحالات | مثل `confirmed` إلى `مؤكد` |
| 9 | تحليل `items_json` | تحويله إلى قائمة عناصر أو عزله |
| 10 | إعادة حساب الإجمالي | جمع العناصر والتوصيل عند صلاحية البيانات |

### حالة `valid` و`corrected`

إذا كان السجل صالحًا ولم يحتج أي تغيير:

```text
quality_status = valid
```

إذا كان صالحًا بعد تصحيح آلي:

```text
quality_status = corrected
```

أما إذا احتوى على خطأ جوهري، مثل JSON تالف أو مفتاح مفقود:

```text
quality_status = quarantined
```

ويحمل `error_codes` و`error_details` ليسهل على مسؤول البيانات معرفة سبب العزل.

### `items_json` ومشكلة CSV

حقل `items_json` يحتوي JSON داخل CSV، ولذلك توجد علامتان مختلفتان يجب التعامل معهما:

1. اقتباس CSV الخارجي.
2. علامات الاقتباس الداخلية الخاصة بـJSON.

في قارئ Spark تم استخدام:

```python
.option("quote", '"').option("escape", '"')
```

حتى تُقرأ قيمة مثل:

```text
"[{""sku"":""SKU-1010"",...}]"
```

كحقل واحد صحيح بدل تقسيمها على الفواصل الداخلية. هذه كانت نقطة عملية مهمة ظهرت أثناء اختبار الملف الكبير.

---

## 10. مسار الملف الكبير: `src/spark_loader.py`

عندما يختار Router محرك PySpark، تبدأ الدالة:

```python
load_large_with_spark()
```

### 10.1 تعريف Schema ثابت

يستخدم Spark `RAW_SCHEMA` لتحديد الأعمدة السبعة عشر ونوعها النصي. استخدام Schema ثابت أفضل من التخمين التلقائي؛ لأنه يحافظ على الأعمدة التي تحتوي أرقامًا عربية أو كلمات سعرية أو قيمًا ناقصة كقيم خام، ثم تترك مهمة تفسيرها لقواعد الجودة.

### 10.2 بناء SparkSession

الدالة `build_spark()` تضبط:

```text
spark_master
spark_driver_memory
spark_executor_memory
spark.driver.maxResultSize
spark.local.dir
MongoDB connector
```

في جهازك المحلي استخدمنا `local[2]` لتقليل الضغط على Java، وخصصنا `D:\spark-temp` للملفات المؤقتة.

### 10.3 قراءة CSV الكبيرة

يقرأ Spark الملف باستخدام:

```python
spark.read.option("header", True).option("mode", "PERMISSIVE")
    .option("quote", '"').option("escape", '"')
    .schema(RAW_SCHEMA).csv(str(input_path))
```

`PERMISSIVE` مهم لأنه يمنع انهيار القراءة بالكامل بسبب سجل غير سليم، ويتيح استمرار المعالجة مع الاحتفاظ بالبيانات الخام.

### 10.4 رقم السجل

يضيف Spark:

```python
monotonically_increasing_id()
```

في حقل `source_row_number` لتتبع السجل داخل التشغيل الموزع.

### 10.5 عدم تنفيذ Shuffle كامل

النسخة النهائية لا تستخدم `repartition()` على DataFrame كامل؛ لأن ذلك كان يسبب Shuffle كبيرًا يملأ القرص المؤقت. بدلًا من ذلك، يحتفظ Spark بتقسيمات القراءة الطبيعية ويمرر كل Partition إلى `mapPartitions()`.

ويظهر ذلك في السجل:

```text
[PySpark] input_partitions=99; no full repartition shuffle configured
```

### 10.6 حساب عدد السجلات

يحسب:

```python
metrics.data["rows_read"] = base_df.count()
```

ثم يُكتب كامل DataFrame الخام إلى `orders_raw` قبل التنظيف.

### 10.7 Raw Load في Spark

ينشئ `raw_df` ويضيف:

```text
run_id
source_file
ingested_at
engine_used
raw_record
```

ثم يستخدم MongoDB Spark Connector:

```python
raw_df.write.format("mongodb").mode("append").save()
```

هذه هي نقطة التحميل الموزع إلى الطبقة الخام.

### 10.8 التصنيف عبر UDF

ينشئ Spark UDF اسمه `classify_udf` ويطبق `clean_record()` على كل سجل:

```python
classified = base_df.withColumn(
    "classified",
    classify_udf(struct(*[col(c) for c in EXPECTED_COLUMNS]))
)
```

ثم يحول النتيجة إلى أعمدة منظمة وفق `CLASSIFIED_SCHEMA`.

### 10.9 الكتابة النهائية عبر `mapPartitions`

بدل جمع 30 مليون سجل داخل Driver، يستخدم:

```python
result_df.rdd.mapPartitions(
    lambda rows: _write_final_partition(...)
).collect()
```

كل Partition:

1. يفتح اتصال MongoDB خاصًا به.
2. يقرأ السجلات التي وصلته.
3. ينظفها وقد تم تنظيفها مسبقًا داخل UDF.
4. يضع السجلات السليمة في `valid_docs`.
5. يضع السجلات المعزولة في `quarantine_docs`.
6. يكتب على دفعات صغيرة.
7. يعيد عدادات صغيرة فقط إلى Driver.

النقطة المهمة أن `collect()` هنا لا يجمع السجلات، بل يجمع **العدادات فقط**، ولذلك لا يحمل كامل الملف إلى ذاكرة Driver.

### 10.10 فحص الاتساق

في النهاية يجمع النتائج من كل Partition ويتأكد:

```text
raw_loaded = valid_count + corrected_count + quarantine_count
```

إذا نجح الفحص، يرجع `RunMetrics` إلى `main.py`، ثم يحفظ التقرير.

---

## 11. `src/metrics.py`: كيف تُحسب النتائج؟

هذا الملف يحتوي على `RunMetrics`. عند إنشاء الكائن يبدأ مؤقت التشغيل ويضع العدادات الابتدائية بصفر.

أهم الحقول:

```text
rows_read
raw_loaded
valid_count
corrected_count
quarantine_count
inserted_count
updated_count
unchanged_count
error_case_counts
batch_count
input_partitions
raw_insert_errors
```

في `finish()` يحسب:

```text
elapsed_seconds
throughput = rows_read / elapsed_seconds
```

أما `write_results()` فيفتح `reports/results.json`، يضيف نتيجة التشغيل إلى القائمة، ويحفظها بترميز UTF‑8 مع `indent=2` حتى تكون مقروءة في التقرير.

لذلك لا يمثل `results.json` نتيجة واحدة فقط؛ بل هو **سجل تاريخي لكل عمليات التشغيل**.

---

## 12. ملفات الحزمة المساندة

| الملف | دوره |
|---|---|
| `src/__init__.py` | يجعل `src` حزمة Python قابلة للاستيراد |
| `config/__init__.py` | يجعل `config` حزمة Python |
| `requirements.txt` | يحدد مكتبات PySpark وPyMongo والاختبارات |
| `pytest.ini` | يضبط مسار الاختبارات |
| `docker-compose.yml` | تشغيل MongoDB اختياريًا عبر Docker، وليس مطلوبًا عند استخدام Community Server |
| `.gitignore` | يمنع رفع ملفات البيانات الكبيرة والبيئات المؤقتة |
| `create_small_sample.py` | إنشاء عينة Streaming من ملف كبير |
| `tests/` | اختبارات قواعد الجودة والـRouter والـELT والـUpsert |
| `reports/results.json` | سجل نتائج التشغيل بصيغة JSON |
| `reports/results.md` | قالب لكتابة نتائج المشروع |
| `docs/architecture.md` | وصف المعمارية |
| `docs/presentation_script.md` | نص عرض ومناقشة جاهز |

---

## 13. دورة حياة السجل الواحد

لنأخذ سجلًا من ملف CSV ونرى مساره:

```text
CSV source row
    ↓
Router chooses engine
    ↓
Read by Python DictReader or Spark CSV reader
    ↓
Add run_id and source_row_number
    ↓
Write unchanged record to orders_raw
    ↓
Apply clean_record()
    ↓
 ┌─────────────────────┬─────────────────────┐
 │ valid/corrected     │ quarantined         │
 ↓                     ↓
orders_validated       orders_quarantine
via Upsert              with error_codes
    ↓
Update counters and audit trail
    ↓
Append run summary to reports/results.json
```

### مثال السجل المرفق في التكليف

السجل الذي يحتوي على:

```text
qty = -2
```

لا يُحذف. أثناء `parse_items()` يكتشف البرنامج أن الكمية سالبة، فيضيف:

```text
AMBIGUOUS_NEGATIVE_VALUE
```

ثم يرسل السجل إلى `orders_quarantine` للمراجعة. أما إذا كان الخطأ قابلًا للتصحيح، مثل رقم عربي أو فاصل عشري عربي، فيتم تصحيحه ويذهب إلى `orders_validated` مع تسجيل التصحيح داخل `corrections`.

---

## 14. ماذا حدث في تشغيلك الفعلي؟

### تشغيل العينة Python Batch

تمت معالجة 300,000 سجل بنجاح، وكانت النتيجة:

```text
valid_count       = 211237
corrected_count   = 63537
quarantine_count  = 25226
```

وهذه الأرقام متسقة لأن مجموعها يساوي 300,000.

### اختبار PySpark المصحح على 10,000 سجل

بعد إصلاح إعداد قارئ CSV، كانت النتيجة:

```text
valid_count       = 7008
corrected_count   = 2050
quarantine_count  = 942
```

والتحقق:

```text
7008 + 2050 + 942 = 10000
```

هذه هي النتيجة الأفضل للاعتماد في شرح قواعد الجودة؛ لأنها تثبت أن Spark استطاع قراءة JSON الداخلي في CSV، ثم فرز السجلات إلى الحالات الثلاث.

### لماذا لا نعتمد التشغيل الكبير القديم؟

لأن التشغيل الأول للملف الكبير استخدم إعداد CSV لم يكن مناسبًا لـ`items_json`، فاعتبر معظم الحقول JSON تالفة. بعد اكتشاف السبب تم إصلاح:

```python
.option("quote", '"').option("escape", '"')
```

ثم تم إثبات الإصلاح على عينة ممثلة. لا تضع أرقام التشغيل الكبير القديم كإحصائية جودة نهائية؛ اذكره فقط كاختبار قدرة قراءة وتحقق، واعتبر أرقام العينة المصححة نتيجة التحقق الرسمية.

---

## 15. كيف تشرح المشروع في المناقشة خلال دقيقتين؟

يمكنك قول النص التالي:

> مشروعي عبارة عن Hybrid ELT Pipeline لمعالجة ملف طلبات تجارة إلكترونية كبير وغير نظيف. يبدأ البرنامج من `main.py`، ثم يفحص حجم الملف في `file_router.py`. إذا كان الملف صغيرًا يستخدم Python Batch بأسلوب Streaming، وإذا تجاوز 200 MB يستخدم PySpark. في كلتا الحالتين نحفظ المصدر أولًا في `orders_raw` مع `run_id` و`source_row_number`، ثم نطبق قواعد الجودة الموجودة في `quality_rules.py`. السجل السليم أو القابل للتصحيح يذهب إلى `orders_validated`، أما السجل الذي يحتوي خطأ جوهريًا فيذهب إلى `orders_quarantine` مع سبب العزل. استخدمت MongoDB لأنها مناسبة لتخزين JSON وطبقات Raw وValidated وQuarantine، واستخدمت Unique Index على `order_id` مع Upsert لتحقيق Idempotency. في مسار Spark استخدمت Schema ثابتة وقراءة CSV بإعداد quote/escape مناسبين لـitems_json، وتجنبت repartition الكامل حتى لا أسبب Shuffle يملأ القرص. في النهاية يجمع البرنامج Metrics مثل عدد السجلات المقروءة، والسليمة، والمصححة، والمعزولة، ويحفظها في `results.json`.

---

## 16. أسئلة متوقعة وإجاباتها

### لماذا استخدمت MongoDB؟

لأن البيانات تحتوي على `items_json` متداخل، وMongoDB مناسبة للوثائق شبه المنظمة. كما أنها تدعم الفهارس وعمليات Upsert بسهولة.

### لماذا Raw Layer؟

حتى لا نفقد السجل الأصلي، وحتى نستطيع إعادة التنظيف بقواعد جديدة دون إعادة قراءة الملف من المصدر.

### لماذا لا نضع Unique Index على Raw؟

لأن Raw تاريخية ويجب أن تحفظ كل وصول وكل تشغيل، حتى لو كان `order_id` مكررًا. الـUnique Index مطلوب في الطبقة التجارية النهائية فقط.

### ما الفرق بين Valid وCorrected؟

`valid` لم يحتاج تغييرًا، بينما `corrected` أصبح صالحًا بعد تصحيح آلي موثق في `corrections`.

### لماذا Quarantine بدل حذف السجل؟

لأن الخطأ قد يحتاج قرارًا بشريًا، والحذف يجعلنا نفقد المصدر والدليل.

### كيف تمنع التكرار عند إعادة التشغيل؟

باستخدام `order_id` كمفتاح عمل و`record_hash` لمعرفة هل تغيرت الوثيقة، ثم `UpdateOne(..., upsert=True)` مع Unique Index.

### لماذا لم تستخدم `collect()` لكل البيانات؟

لأن `collect()` على السجلات الكبيرة قد يملأ ذاكرة Driver. المشروع يجمع العدادات فقط، بينما الكتابة تتم داخل `mapPartitions`.

### لماذا أزلت `repartition()`؟

لأنه يسبب Shuffle كاملًا ويحتاج مساحة مؤقتة كبيرة. في التشغيل المحلي، استخدام التقسيمات الأصلية و`mapPartitions` أكثر أمانًا.

### ماذا يحدث إذا تعطل التشغيل في المنتصف؟

تبقى سجلات Raw التي تم تحميلها، ويحتوي كل تشغيل على `run_id` مستقل. يمكن إعادة التشغيل، وتمنع طبقة Validated التكرار باستخدام Upsert.

### كيف تتحقق من صحة النتائج؟

أقارن دائمًا:

```text
raw_loaded = valid_count + corrected_count + quarantine_count
```

وأراجع `error_case_counts` و`results.json` وأتحقق من المجموعات في MongoDB.

---

## 17. قائمة ما تعرضه للدكتور

| الدليل | ماذا يثبت؟ |
|---|---|
| رسالة Router | اختيار Python أو PySpark تلقائيًا |
| `orders_raw` | حفظ المصدر قبل التنظيف |
| `orders_validated` | وجود سجلات صالحة ومصححة |
| `orders_quarantine` | عزل السجلات مع أسبابها |
| `results.json` | Metrics وزمن ومعدل التشغيل |
| `pytest -q` | نجاح الاختبارات |
| `architecture.md` | فهم المعمارية |
| `presentation_script.md` | تسلسل العرض |
| معادلة الاتساق | عدم فقدان سجلات أثناء ELT |

الخلاصة التي يجب أن تظهر في المناقشة هي أن المشروع ليس مجرد قراءة CSV، بل دورة كاملة تبدأ من **توجيه الملف**، ثم **Raw Ingestion**، ثم **Quality Rules**، ثم **Classification**، ثم **Idempotent Final Load**، وأخيرًا **Metrics وAuditability**.
