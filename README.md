# Hybrid Orders Data Pipeline

## Big Data Midterm + Final Phase 2

مشروع فردي لخط بيانات طلبات تجارة إلكترونية غير متجانسة الجودة. يحتفظ المشروع بمسار النصفي كما هو، ويضيف متطلبات المرحلة النهائية داخل نفس المستودع: الاستعلامات والفهارس وExplain، خمسة تقارير Aggregation، عرضان ماديان Materialized Views بتحديث تزايدي، مهمتان مجدولتان، وواجهة FastAPI موحدة.

## 1. ما الذي ينجزه المشروع؟

- يختار تلقائيًا بين Python Batch للملفات حتى `200 MB` وPySpark للملفات الأكبر.
- ينفذ ELT: يحفظ المصدر أولًا في `orders_raw` ثم ينظف ويصنف إلى `orders_validated` أو `orders_quarantine`.
- يحفظ `corrections`, `error_codes`, `raw_record` وMetrics قابلة للتدقيق.
- يستخدم `order_id` وUnique Index وBulk Upsert و`record_hash` لضمان Idempotency.
- يضيف Phase 2 فوق `orders_validated` دون بناء مسار إدخال بديل.

## 2. التثبيت

المتطلبات: Python 3.10+، MongoDB Community Server، وJava 17 عند استخدام PySpark.

```powershell
py -3.10 -m venv .venv310
.\.venv310\Scripts\Activate.ps1
python -m pip install --upgrade pip
python -m pip install -r requirements.txt
Copy-Item .env.example .env
```

يمكن استخدام MongoDB الافتراضي `mongodb://localhost:27017` أو منفذ معزول:

```powershell
$env:MONGO_URI = "mongodb://127.0.0.1:27018"
$env:MONGO_DATABASE = "orders_pipeline_final"
```

## 3. تشغيل مسار النصفي

```powershell
python -m src.main --input data/demo_orders.csv --batch-size 5000
pytest -q
```

لإنشاء عينة من ملف كبير دون تحميله كاملًا إلى الذاكرة:

```powershell
python -m src.create_small_sample --input data/orders_huge_mixed_quality.csv --output data/orders_sample.csv --rows 10000
```

## 4. Phase 2: الاستعلامات والفهارس وExplain

هناك خمسة استعلامات مستقلة في `src/phase2.py`:

- `orders_by_city`
- `customer_orders`
- `status_orders`
- `date_range_orders`
- `high_value_orders`

وتنشئ `POST /indexes` الفهارس المطلوبة، ومنها Compound Indexes:

- `uq_order_id`
- `ix_city_order_date`
- `ix_status_payment_date`
- `ix_customer_order_date`

لتشغيل Explain لثلاثة استعلامات قبل وبعد إنشاء الفهارس:

```powershell
curl http://127.0.0.1:8000/explain
```

الاستجابة تحتوي على `executionStats` في MongoDB الحقيقي، وسبب اختيار كل فهرس موضح في أسماء الحقول: المدينة مع التاريخ، الحالة مع الدفع والتاريخ، والعميل مع التاريخ.

## 5. Phase 2: خمسة Aggregation Reports

التقارير المستقلة الموجودة في `src/phase2.py`:

- `sales_by_city`
- `top_products`
- `top_customers`
- `sales_by_period`
- `orders_by_status`

تشغيل أي تقرير:

```powershell
curl http://127.0.0.1:8000/aggregations
curl http://127.0.0.1:8000/aggregations/sales_by_city
curl http://127.0.0.1:8000/aggregations/top_products
```

كل تقرير ينفذ Aggregation فعلية على `orders_validated` ويعيد JSON بنتيجة البيانات.

## 6. Materialized Views والتحديث التزايدي

يتم إنشاء وتحديث العرضين التاليين:

- `daily_sales_summary`: المبيعات وعدد الطلبات حسب اليوم.
- `top_products_summary`: الكمية والمبيعات حسب المنتج.

تحديث كامل اختياري:

```powershell
curl -X POST http://127.0.0.1:8000/refresh-mv
```

بعد Ingest ناجح، تستدعي الواجهة التحديث التزايدي تلقائيًا باستخدام `run_id`. تتم إضافة نتائج التشغيل الجديد باستخدام `$inc`، ويُحفظ سجل `processed_runs` لمنع تطبيق نفس التشغيل مرتين.

## 7. المهام المجدولة

المهمتان المعرفة في `src/jobs.py` هما:

- `refresh_materialized_views`: تحديث العرضين تزايديًا بعد التشغيل.
- `write_daily_report`: إنشاء تقرير يومي محفوظ في `daily_aggregation_reports`.

```powershell
curl http://127.0.0.1:8000/jobs
curl -X POST "http://127.0.0.1:8000/jobs/refresh_materialized_views/run"
curl -X POST "http://127.0.0.1:8000/jobs/write_daily_report/run"
```

## 8. واجهة FastAPI الموحدة

تشغيل API:

```powershell
uvicorn src.api:app --host 127.0.0.1 --port 8000
```

Swagger متاح على: `http://127.0.0.1:8000/docs`

المسارات المطلوبة:

| Method | Endpoint | الوظيفة |
|---|---|---|
| GET | `/health` | فحص MongoDB والـAPI |
| POST | `/ingest` | تشغيل نفس Pipeline النصفي |
| POST | `/indexes` | إنشاء/التحقق من الفهارس |
| GET | `/queries` | قائمة الاستعلامات |
| GET | `/queries/{name}` | تشغيل استعلام محدد |
| GET | `/aggregations` | قائمة التقارير |
| GET | `/aggregations/{name}` | تشغيل تقرير محدد |
| GET | `/explain` | Explain executionStats قبل/بعد |
| POST | `/refresh-mv` | تحديث العروض المادية |
| GET | `/jobs` | قائمة المهام المجدولة |
| POST | `/jobs/{name}/run` | تشغيل مهمة محددة |

مثال Ingest:

```powershell
curl -X POST http://127.0.0.1:8000/ingest `
  -H "Content-Type: application/json" `
  -d '{"input":"data/demo_orders.csv","threshold_mb":200,"batch_size":5000}'
```

الـAPI ليست Backend مستقلًا؛ هي Adapter تستدعي وظائف المشروع الأصلية نفسها، خصوصًا `run_pipeline` ومسار `file_router` وELT.

## 9. الاختبارات والتسليم

```powershell
pytest -q
python -m src.main --input data/demo_orders.csv --batch-size 2
```

لا ترفع البيانات الكبيرة أو `.venv` أو ملفات MongoDB إلى GitHub. ارفع الكود، `requirements.txt`، `.env.example`، الاختبارات، README والعينة الصغيرة فقط.

## 10. بنية Phase 2

```text
src/phase2.py   # queries, indexes, aggregation reports, Explain, materialized views
src/jobs.py     # scheduled job definitions and runners
src/api.py      # unified FastAPI adapter and Swagger
.env.example    # safe configuration template
```
