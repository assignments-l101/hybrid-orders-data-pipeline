# Architecture: Hybrid ELT Orders Pipeline

## الهدف

يستقبل الخط ملف CSV غير نظيف لطلبات متجر إلكتروني، ويحافظ على قابلية التتبع من لحظة القراءة حتى القرار النهائي. المفتاح التجاري الثابت هو `order_id`، بينما `run_id` يميز كل محاولة تشغيل.

## التدفق

```mermaid
flowchart TD
    A[Dirty CSV 12.3 GB] --> B[File Router]
    B -->|size <= 200 MB| C[Python Batch Streaming]
    B -->|size > 200 MB| D[PySpark DataFrame]
    C --> E[orders_raw]
    D --> E
    E --> F[Transform and Quality]
    F --> G{Classification}
    G -->|valid or corrected| H[Idempotent Upsert]
    G -->|unsafe error| I[orders_quarantine]
    H --> J[orders_validated]
    C --> K[reports/results.json]
    D --> K
```

## مراحل التنفيذ

| المرحلة | القرار أو العملية | الدليل المتوقع |
|---|---|---|
| اكتشاف الملف | قراءة المسار والحجم وإنشاء `run_id` | رسالة Router وبيانات التشغيل |
| اختيار المحرك | 200 MB حد فاصل قابل للتغيير | `engine_used` و`router_reason` |
| Raw Load | حفظ كل الحقول كما وصلت مع metadata | `orders_raw` |
| Transform & Quality | تنظيف حتمي دون تخمين | `corrections` أو `error_codes` |
| Classification | `valid`, `corrected`, `quarantined` | عدادات النتائج |
| Final Load | Quarantine عبر insert، والنهائي عبر Upsert | المجموعات النهائية |
| Idempotency | إعادة تشغيل نفس المصدر | `unchanged_count` وعدم تكرار `order_id` |
| Metrics | حساب الزمن والسرعة والعدادات | `reports/results.json` |

## قواعد الجودة

تُطبق القواعد التالية بعد إدخال البيانات إلى Raw: إزالة المسافات الزائدة، تطبيع الأرقام العربية، إزالة رموز العملة وتحويلها إلى `YER`، إزالة فواصل الآلاف، تحويل الأسعار المكتوبة بالكلمات المعروفة فقط، تطبيع الهاتف، إصلاح الرموز المكررة الواضحة في البريد، توحيد التاريخ إلى ISO، توحيد المرادفات، تحليل `items_json`، وإعادة حساب الإجمالي فقط عندما تكون عناصر الطلب والتوصيل صالحة. الكمية السالبة لا تُصحح بالتخمين؛ لذلك تُعزل بالرمز `AMBIGUOUS_NEGATIVE_VALUE`.

## اتساق العدادات

لكل `run_id` يتحقق البرنامج من المعادلة التالية:

```text
raw_loaded = valid_count + corrected_count + quarantine_count
```

الطبقة الخام تاريخية وقد تحتفظ بتشغيل جديد لكل `run_id`. أما `orders_validated` فهي حالة تجارية فريدة حسب `order_id`، ولهذا يوجد عليها Unique Index وتُستخدم عملية Upsert.

## قرار حد 200 MB

الحد المطلوب في التكليف هو 200 MB، وتم اعتماده كإعداد قابل للتغيير. يسمح ذلك بإجراء اختبار المسار الصغير على العينة، ثم إجبار الملف البالغ 12.3 GB على المرور بمسار PySpark. لا يُستخدم Pandas في أي مسار، ولا تُستخدم قائمة تحتوي الملف كاملًا.

## مسؤوليات الوحدات

| الوحدة | المسؤولية |
|---|---|
| `file_router.py` | اختيار المحرك وتفسير القرار |
| `create_small_sample.py` | إنشاء عينة Streaming |
| `batch_loader.py` | قراءة CSV وإدخال Raw بدفعات |
| `spark_loader.py` | قراءة الملف الكبير Schema ثابتة والكتابة الموزعة |
| `quality_rules.py` | التنظيف والتصنيف وأثر التصحيح |
| `elt_pipeline.py` | تنفيذ ELT بعد Raw وتصحيح/عزل السجلات |
| `mongo_setup.py` | الاتصال، الفهارس، Validator، وUpsert |
| `metrics.py` | تجميع النتائج وحفظها |
| `main.py` | نقطة التشغيل الوحيدة |
