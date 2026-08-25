# تقرير نتائج مشروع خط بيانات الطلبات

## 1. معلومات التشغيل

| الحقل | القيمة |
|---|---|
| `run_id` | يُملأ تلقائيًا في `results.json` |
| اسم الملف | يُملأ تلقائيًا |
| حجم الملف MB | يُملأ تلقائيًا |
| المحرك المستخدم | `python_batch` أو `pyspark` |
| سبب اختيار المحرك | يُحفظ في `router_reason` |
| حجم الدفعة | يُحفظ في `batch_size` |
| عدد التقسيمات | يُحفظ في `partitions` و`input_partitions` |

## 2. النتائج والاتساق

| المقياس | القيمة |
|---|---:|
| `rows_read` | من `results.json` |
| `raw_loaded` | من `results.json` |
| `valid_count` | من `results.json` |
| `corrected_count` | من `results.json` |
| `quarantine_count` | من `results.json` |
| `elapsed_seconds` | من `results.json` |
| `throughput` | من `results.json` |
| `inserted_count` | من `results.json` |
| `updated_count` | من `results.json` |
| `unchanged_count` | من `results.json` |

يجب أن تتحقق المعادلة التالية لكل تشغيل:

```text
raw_loaded = valid_count + corrected_count + quarantine_count
```

## 3. تفسير الجودة

ينتقل السجل إلى `orders_validated` إذا كانت أخطاؤه قابلة للتصحيح آليًا أو لم توجد أخطاء. تنتقل السجلات التي تحتوي على معرف طلب أو عميل مفقود، تاريخ مستحيل، JSON تالف، عناصر فارغة، سعر مجهول، قيمة سالبة غامضة، أو بريد غير قابل للإصلاح إلى `orders_quarantine`. يحتفظ السجل المعزول ببياناته الأصلية وأسباب العزل بدل إسقاطه.

## 4. مقارنة المحركين

| الجانب | Python Batch | PySpark |
|---|---|---|
| الاستخدام | العينة والملفات الصغيرة | الملف الأصلي 12.3 GB |
| القراءة | `csv.DictReader` Streaming | Spark DataFrame مع Schema ثابتة |
| الذاكرة | دفعة محدودة قابلة للضبط | معالجة موزعة حسب Partitions |
| الكتابة الخام | `insert_many` | MongoDB Spark Connector |
| القياسات | رقم الدفعة والزمن والسرعة | عدد Partitions والزمن والسرعة |
| الدليل العملي | رسالة Router وعينات MongoDB | Spark UI وMongoDB Compass |

## 5. اختبار Idempotency وUpsert

ينفذ الاختبار بثلاث لقطات أو نتائج موثقة. في التشغيل الأول، يجب أن يظهر `inserted_count` للسجلات الجديدة. عند إعادة تشغيل نفس المدخل، يجب ألا يزيد عدد السجلات في `orders_validated`، وأن تظهر السجلات التي لم تتغير ضمن `unchanged_count`. عند تغيير قيمة سجل موجود مع بقاء `order_id` نفسه، يجب أن يظهر `updated_count` وتُحدّث الوثيقة نفسها دون إنشاء Duplicate.

## 6. لقطات العرض

تُحفظ لقطات MongoDB Compass وSpark UI داخل مجلد `screenshots/`. يجب أن تتضمن اللقطات: سجلًا خامًا من `orders_raw`، سجلًا مصححًا مع `corrections`، سجلًا معزولًا مع `error_codes`، الفهرس الفريد على `orders_validated.order_id`، وواجهة Spark التي تعرض Jobs وStages وTasks وPartitions.
