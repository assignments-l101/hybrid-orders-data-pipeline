# شرح ملف `src/mongo_setup.py` سطرًا سطرًا

## 1. الوظيفة العامة للملف

ملف `mongo_setup.py` هو طبقة التعامل مع MongoDB في المشروع. مسؤولياته الأساسية ثلاث:

```text
إنشاء اتصال واختباره
→ إنشاء وتجهيز Collections وIndexes
→ تنفيذ Bulk Upsert آمن وقابل لإعادة التشغيل
```

ولا يقوم هذا الملف بتنظيف JSON أو التحقق من البريد والتاريخ؛ تلك المسؤولية موجودة في `quality_rules.py`. كذلك لا يختار Python أو Spark؛ تلك مسؤولية `file_router.py` و`main.py`.

المجموعات التي يتعامل معها المشروع هي:

| المجموعة | الغرض |
|---|---|
| `orders_raw` | حفظ السجلات الواردة كما وصلت قبل التنظيف |
| `orders_validated` | حفظ السجلات السليمة أو التي تم تصحيحها آليًا |
| `orders_quarantine` | حفظ السجلات ذات الأخطاء الجوهرية للمراجعة |

---

## 2. شرح السطر 1

```python
"""MongoDB connection, collection setup, and idempotent upsert helpers."""
```

هذا وصف الملف، ويسمى **Module Docstring**.

معناه أن الملف يحتوي أدوات اتصال MongoDB، وتجهيز المجموعات، وتنفيذ Upsert قابل لإعادة التشغيل دون إنشاء نسخ مكررة.

---

## 3. شرح السطر 2

```python
from __future__ import annotations
```

يسمح لـPython بتأجيل تفسير تعريفات الأنواع `Type Hints` إلى وقت لاحق.

وجوده يجعل تعريفات مثل `dict[str, int]` و`MongoClient` أكثر مرونة، ولا يغير سلوك MongoDB أو Upsert.

---

## 4. السطر 3

السطر فارغ، ووظيفته تنظيم الكود وفصل وصف الملف عن الاستيرادات.

---

## 5. السطر 4

```python
from typing import Any, Iterable
```

يستورد نوعين للمساعدة في توضيح أنواع المتغيرات:

### `Any`

تعني أن القيمة يمكن أن تكون من أي نوع. استُخدمت مع `db` و`collection` لأن MongoClient وMongoDB database objects لها أنواع تشغيلية مختلفة.

### `Iterable`

تعني أن الدالة تستطيع استقبال أي مجموعة يمكن المرور على عناصرها واحدًا واحدًا، مثل:

```text
list
iterator
generator
```

استخدام `Iterable` يجعل `upsert_documents` لا تعتمد على قائمة فقط.

---

## 6. السطر 5

```python
from pymongo import ASCENDING, MongoClient, UpdateOne
```

يستورد ثلاثة عناصر من مكتبة PyMongo:

| العنصر | الاستخدام |
|---|---|
| `ASCENDING` | ترتيب الفهرس تصاعديًا |
| `MongoClient` | إنشاء اتصال بMongoDB |
| `UpdateOne` | تجهيز عملية تحديث واحدة داخل Bulk Write |

`UpdateOne` لا ينفذ العملية فور إنشائه؛ بل يجهز أمرًا يضاف إلى قائمة العمليات ثم تُنفذ القائمة دفعة واحدة في السطر 81.

---

## 7. السطر 6

```python
from pymongo.errors import CollectionInvalid
```

يستورد الخطأ الذي قد يحدث عند محاولة إنشاء Collection بإعداد غير صالح أو عندما تكون Collection قد أنشئت بالتزامن مع تشغيل آخر.

يُستخدم في السطر 38 لمعالجة هذا الاحتمال بأمان.

---

## 8. السطر 7

السطر فارغ للفصل بين مكتبات PyMongo واستيرادات ملفات المشروع.

---

## 9. السطر 8

```python
from config.settings import RAW_COLLECTION, VALIDATED_COLLECTION, QUARANTINE_COLLECTION, Settings
```

يستورد من `settings.py`:

```text
أسماء Collections الثلاث
Settings لتحديد عنوان MongoDB وقاعدة البيانات
```

الفائدة هي عدم تكرار أسماء مثل `orders_raw` كنصوص عشوائية في أكثر من ملف. إذا تغير اسم Collection، نغيره في مكان مركزي.

---

## 10. السطر 9

السطر فارغ ويفصل الاستيرادات عن الدوال.

---

# أولًا: دالة الاتصال

## 11. السطر 11

```python
def connect(settings: Settings) -> MongoClient:
```

يعرّف دالة اسمها `connect`.

تستقبل الدالة كائن إعدادات من نوع `Settings`، وتعيد كائن `MongoClient`.

تُستدعى من `main.py` تقريبًا بهذا الشكل:

```python
client = connect(runtime_settings)
```

فصل الاتصال في دالة مستقلة يمنع تكرار كود الاتصال داخل مسار Python ومسار Spark.

---

## 12. السطر 12

```python
client = MongoClient(settings.mongo_uri, serverSelectionTimeoutMS=5000)
```

ينشئ عميل MongoDB.

### `settings.mongo_uri`

هو عنوان الاتصال، مثل القيمة الافتراضية:

```text
mongodb://localhost:27017
```

أو العنوان الذي استخدمته لمشروعك المعزول:

```text
mongodb://127.0.0.1:27018
```

### `serverSelectionTimeoutMS=5000`

يعني أن PyMongo ينتظر حتى 5,000 ملي ثانية، أي 5 ثوانٍ، للعثور على خادم MongoDB مناسب.

بدون هذا الحد قد ينتظر البرنامج مدة طويلة عند توقف الخدمة. تحديد المهلة يجعل الخطأ يظهر بسرعة وبوضوح.

مهم: إنشاء `MongoClient` لا يعني بالضرورة أن الاتصال اختُبر فعليًا؛ الاختبار الحقيقي يحدث في السطر التالي.

---

## 13. السطر 13

```python
client.admin.command("ping")
```

يرسل أمر `ping` إلى MongoDB.

إذا ردت MongoDB بنجاح، فهذا يثبت أن:

```text
الخادم يعمل
عنوان الاتصال صحيح
المنفذ مفتوح
المكتبة تستطيع التواصل معه
```

إذا كان المنفذ خاطئًا أو الخدمة متوقفة، يظهر خطأ اتصال هنا قبل بدء معالجة البيانات.

في تشغيلك، ظهور خطأ `WinError 10061` عند المنفذ `27018` كان يعني أن MongoDB الثانية متوقفة، وليس أن ملف CSV فيه مشكلة.

---

## 14. السطر 14

```python
return client
```

يعيد كائن الاتصال إلى `main.py`.

بعد ذلك يستخدم `main.py` العميل لفتح قاعدة البيانات:

```python
db = client[runtime_settings.mongo_database]
```

ثم يمرر `db` إلى `setup_collections` وعمليات التحميل.

---

## 15. السطر 15

السطر فارغ ويفصل دالة الاتصال عن دالة تجهيز Collections.

---

# ثانيًا: تجهيز Collections وIndexes

## 16. السطر 17

```python
def setup_collections(db: Any) -> None:
```

يعرّف دالة اسمها `setup_collections`.

تستقبل قاعدة MongoDB المفتوحة، ولا تعيد قيمة؛ لذلك نوع الإرجاع هو:

```python
None
```

وظيفتها تجهيز البنية قبل إدخال البيانات.

---

## 17. السطر 18

```python
# Raw intentionally has no validator and no unique business-key index.
```

هذا تعليق يشرح قرارًا تصميميًا مهمًا:

> `orders_raw` يجب أن يحتفظ بالسجل الخام كما وصل، لذلك لا نضع عليه Validator صارمًا ولا Unique Index على `order_id`.

السبب أن Raw Layer تاريخية، وقد تحتوي على أكثر من نسخة لنفس الطلب عبر تشغيلات مختلفة، كما نحتاج حفظ الأخطاء دون رفضها من MongoDB.

---

## 18. السطر 19

```python
existing = set(db.list_collection_names())
```

يطلب أسماء Collections الموجودة في قاعدة البيانات، ثم يحولها إلى `set`.

استخدام `set` يجعل فحص العضوية سريعًا وواضحًا:

```python
if RAW_COLLECTION not in existing:
```

إذا كانت Collection موجودة، لا يحاول البرنامج إنشاءها مرة أخرى.

---

## 19. الأسطر 20 و21

```python
if RAW_COLLECTION not in existing:
    db.create_collection(RAW_COLLECTION)
```

إذا لم تكن `orders_raw` موجودة، ينشئها.

إذا كانت موجودة، يتجاوز الإنشاء ويحافظ على البيانات السابقة.

هذا مهم عند إعادة تشغيل Pipeline؛ لأننا لا نريد حذف Raw أو إعادة إنشاء Collection كل مرة.

---

## 20. السطر 22

```python
if VALIDATED_COLLECTION not in existing:
```

يتحقق هل Collection الخاصة بالسجلات المقبولة موجودة.

إذا لم تكن موجودة، يدخل إلى كتلة الإنشاء من السطر 23 إلى السطر 39.

---

## 21. السطر 23

```python
try:
```

يبدأ كتلة محاولة آمنة.

سبب استخدامها أن إنشاء Collection قد يسبب `CollectionInvalid` إذا حدث تشغيل متزامن أو تغيرت حالة القاعدة بين الفحص والإنشاء.

---

## 22. الأسطر 24 و25

```python
db.create_collection(
    VALIDATED_COLLECTION,
```

يطلب من MongoDB إنشاء:

```text
orders_validated
```

لكن هذه المرة يضيف Validator وإعدادات تحقق.

---

## 23. الأسطر 26 إلى34: Validator

```python
validator={"$jsonSchema": {
    "bsonType": "object",
    "required": ["order_id", "quality_status", "run_id"],
    "properties": {
        "order_id": {"bsonType": "string"},
        "quality_status": {"enum": ["valid", "corrected"]},
        "run_id": {"bsonType": "string"},
    },
}},
```

هذا Validator مبني على `$jsonSchema`، ويحدد الحد الأدنى المطلوب في كل سجل داخل `orders_validated`.

### `bsonType: object`

يطلب أن يكون المستند MongoDB Document، وليس قيمة مفردة مثل رقم أو نص.

### `required`

يشترط وجود ثلاثة حقول:

| الحقل | سبب ضرورته |
|---|---|
| `order_id` | مفتاح الطلب التجاري |
| `quality_status` | يوضح هل السجل `valid` أو `corrected` |
| `run_id` | يربط السجل بتشغيل محدد |

### `properties.order_id`

يشترط أن يكون `order_id` نصًا.

### `properties.quality_status`

يقبل قيمتين فقط:

```text
valid
corrected
```

ولا يسمح مثلًا بقيمة `quarantined` داخل Validated.

### `properties.run_id`

يشترط أن يكون رقم التشغيل نصًا، مثل:

```text
1011f29c444440c898b0711c1dd2d178
```

هذا Validator يطبق على `orders_validated` فقط، وليس على `orders_raw`، لأن السجلات الخام قد تكون ناقصة أو تالفة عمدًا.

---

## 24. السطران 35 و36

```python
validationLevel="strict",
validationAction="error",
```

### `validationLevel="strict"`

يعني أن MongoDB تطبق قواعد التحقق على عمليات الإدخال والتحديث العادية.

### `validationAction="error"`

يعني أن المستند الذي يخالف القواعد يُرفض بخطأ، بدل قبوله مع تحذير.

بذلك تصبح `orders_validated` طبقة محمية من السجلات التي لا تحتوي الحد الأدنى المطلوب.

---

## 25. الأسطر 37 إلى39

```python
            )
        except CollectionInvalid:
            pass
```

ينتهي استدعاء `create_collection`.

إذا حدث `CollectionInvalid`، يتجاهل البرنامج الخطأ ويكمل.

هذا لا يعني تجاهل أخطاء جودة البيانات؛ بل يعني فقط أن إنشاء Collection نفسه لم يكن ممكنًا، غالبًا لأنها أنشئت في نفس الوقت من تشغيل آخر. بعد ذلك تستمر مرحلة إنشاء الفهارس.

---

## 26. الأسطر 40 و41

```python
if QUARANTINE_COLLECTION not in existing:
    db.create_collection(QUARANTINE_COLLECTION)
```

إذا لم تكن `orders_quarantine` موجودة، ينشئها.

لم نضع Validator صارمًا عليها لأن وظيفة Quarantine هي الاحتفاظ بالسجلات التي تحتاج مراجعة، وقد تحتوي حقولًا ناقصة أو أخطاء متعمدة.

---

## 27. السطر 42: Unique Index

```python
db[VALIDATED_COLLECTION].create_index(
    [("order_id", ASCENDING)],
    unique=True,
    name="uq_order_id"
)
```

ينشئ فهرسًا على `order_id` داخل `orders_validated`.

### `ASCENDING`

ترتيب الفهرس تصاعدي.

### `unique=True`

يمنع وجود أكثر من مستند يحمل نفس `order_id` داخل `orders_validated`.

### `name="uq_order_id"`

يعطي الفهرس اسمًا واضحًا يمكن رؤيته في Compass.

هذا الفهرس هو خط الدفاع النهائي ضد Duplicate Business Records، حتى لو أخطأ كود التطبيق.

مهم: هذا الفهرس لا يمنع وجود نفس الطلب في `orders_raw`؛ لأن Raw تاريخية وليست جدولًا نهائيًا فريدًا.

---

## 28. السطر 43

```python
db[RAW_COLLECTION].create_index(
    [("run_id", ASCENDING)],
    name="ix_raw_run_id"
)
```

ينشئ فهرسًا عاديًا على `run_id` داخل `orders_raw`.

الفائدة هي تسريع البحث عن سجلات تشغيل معين، مثل:

```text
كل السجلات التي دخلت في run_id محدد
```

الفهرس ليس Unique؛ لأن التشغيل الواحد يحتوي آلاف أو ملايين السجلات، ولا نريد منعها من التكرار على مستوى `run_id`.

---

## 29. السطر 44

```python
db[QUARANTINE_COLLECTION].create_index(
    [("run_id", ASCENDING)],
    name="ix_quarantine_run_id"
)
```

ينشئ فهرسًا عاديًا على `run_id` داخل `orders_quarantine`.

الفائدة هي استخراج أخطاء تشغيل محدد بسرعة، مثل عرض كل السجلات المعزولة في آخر تشغيل.

---

## 30. السطر 45

السطر فارغ ويفصل تجهيز MongoDB عن دوال Business Key وUpsert.

---

# ثالثًا: مفتاح العمل

## 31. السطر 47

```python
def _business_key(document: dict[str, Any]) -> str:
```

يعرّف دالة داخلية اسمها `_business_key`.

وجود الشرطة السفلية في البداية يعني أنها دالة مساعدة داخلية وليست واجهة رئيسية للمشروع.

تستقبل Document وتعيد مفتاح الطلب كنص.

---

## 32. السطر 48

```python
return str(document["order_id"])
```

يأخذ قيمة `order_id` ويحولها إلى نص.

هذا مهم لأن مفتاح العمل يجب أن يكون موحدًا، حتى لو وصلت القيمة من مصدر بصيغة رقم أو نص.

إذا لم يوجد الحقل `order_id`، يظهر `KeyError`. لكن السجلات التي تفتقد `order_id` لا تصل عادة إلى Validated Upsert؛ بل تذهب إلى Quarantine.

---

## 33. السطر 49

السطر فارغ ويفصل مفتاح العمل عن دالة Upsert.

---

# رابعًا: Bulk Upsert وIdempotency

## 34. السطر 51

```python
def upsert_documents(
    collection: Any,
    documents: Iterable[dict[str, Any]]
) -> dict[str, int]:
```

يعرّف الدالة الرئيسية للكتابة النهائية.

تستقبل:

| المدخل | المعنى |
|---|---|
| `collection` | Collection المستهدفة، مثل Validated أو Quarantine |
| `documents` | السجلات المراد إدخالها أو تحديثها |

وتعيد قاموس عدادات:

```python
{
    "inserted_count": ...,
    "updated_count": ...,
    "unchanged_count": ...,
}
```

---

## 35. السطر 52

```python
"""Perform atomic bulk upserts and classify inserted/updated/unchanged rows."""
```

هذا وصف الدالة.

معناه أنها تنفذ Bulk Upsert، وتفرق بين ثلاث حالات:

```text
سجل جديد
سجل موجود وتغير
سجل موجود ولم يتغير
```

ملاحظة دقيقة للمناقشة: `bulk_write` ينفذ مجموعة عمليات بكفاءة، بينما كل `UpdateOne` يستخدم `upsert=True` لضمان إنشاء السجل إذا لم يوجد.

---

## 36. السطر 53

```python
docs_by_key: dict[str, dict[str, Any]] = {}
```

ينشئ قاموسًا مؤقتًا مفتاحه `order_id`، وقيمته آخر Document وصل بهذا المفتاح.

الهدف هو إزالة التكرار داخل نفس الدفعة قبل إرسالها إلى MongoDB.

---

## 37. الأسطر 54 و55

```python
for document in documents:
    docs_by_key[_business_key(document)] = document
```

يمر على كل Document.

ثم:

1. يستخرج `order_id`.
2. يستخدمه كمفتاح في `docs_by_key`.
3. يخزن المستند تحته.

إذا ظهر نفس `order_id` أكثر من مرة في نفس الدفعة، فإن المستند الأخير يحل محل السابق في هذا القاموس. هذا يمنع إرسال عمليتين متعارضتين لنفس المفتاح داخل نفس Bulk Write.

---

## 38. السطر 56

```python
docs = list(docs_by_key.values())
```

يحول قيم القاموس إلى قائمة Documents فريدة حسب `order_id`.

من هذه النقطة، كل مفتاح عمل يظهر مرة واحدة فقط داخل الدفعة.

---

## 39. السطر 57

```python
counts = {
    "inserted_count": 0,
    "updated_count": 0,
    "unchanged_count": 0
}
```

ينشئ عدادات تبدأ من صفر.

### `inserted_count`

عدد السجلات التي لا توجد في MongoDB وسيتم إنشاؤها.

### `updated_count`

عدد السجلات الموجودة لكن بصمة `record_hash` تغيرت.

### `unchanged_count`

عدد السجلات الموجودة وبصمتها مطابقة، لذلك لا تحتاج كتابة.

---

## 40. السطران 58 و59

```python
if not docs:
    return counts
```

إذا كانت القائمة فارغة، يرجع العدادات كلها بصفر فورًا.

هذا يمنع تنفيذ استعلام أو Bulk Write بلا فائدة، ويعالج حالات وجود Partition فارغ.

---

## 41. السطر 61

```python
keys = [_business_key(document) for document in docs]
```

ينشئ قائمة بكل مفاتيح الطلبات الفريدة.

مثلًا:

```python
["طلب-100000", "طلب-100001", "طلب-100002"]
```

ستستخدم هذه القائمة في استعلام `$in`.

---

## 42. الأسطر 62 إلى65

```python
existing = {
    item["order_id"]: item
    for item in collection.find(
        {"order_id": {"$in": keys}},
        {"order_id": 1, "record_hash": 1}
    )
}
```

يبحث في MongoDB عن السجلات الموجودة مسبقًا التي تملك أحد المفاتيح.

### شرط البحث

```python
{"order_id": {"$in": keys}}
```

يعني:

> أحضر كل مستند يكون `order_id` الخاص به واحدًا من المفاتيح الموجودة في الدفعة.

### Projection

```python
{"order_id": 1, "record_hash": 1}
```

يطلب من MongoDB إرجاع الحقلين الضروريين فقط:

```text
order_id
record_hash
```

وهذا يقلل البيانات المقروءة من MongoDB؛ لأننا لا نحتاج المستند كاملًا لتحديد هل تغير أم لا.

### شكل القاموس

بعد التنفيذ يصبح:

```python
{
    "طلب-100000": {
        "order_id": "طلب-100000",
        "record_hash": "..."
    }
}
```

---

## 43. السطر 66

```python
operations: list[UpdateOne] = []
```

ينشئ قائمة العمليات التي ستحتاج فعلًا إلى كتابة.

السجلات التي لم تتغير لا تضاف إلى القائمة؛ لأنها لا تحتاج Update.

---

## 44. السطر 67

```python
for document in docs:
```

يمر على كل Document فريد في الدفعة.

---

## 45. السطر 68

```python
key = _business_key(document)
```

يستخرج `order_id` الحالي مرة أخرى ويضعه في المتغير `key`.

---

## 46. السطر 69

```python
previous = existing.get(key)
```

يبحث هل يوجد سجل سابق بهذا المفتاح.

النتائج المحتملة:

| `previous` | المعنى |
|---|---|
| `None` | لا يوجد سجل سابق |
| Document | يوجد سجل سابق |

---

## 47. الأسطر 70 إلى72: unchanged

```python
if previous and previous.get("record_hash") == document.get("record_hash"):
    counts["unchanged_count"] += 1
    continue
```

هذا الشرط يختبر حالتين معًا:

1. وجود سجل سابق.
2. تطابق بصمة السجل القديم والجديد.

إذا تحققتا، يزيد عداد `unchanged_count` ثم يستخدم `continue` للانتقال إلى السجل التالي دون تجهيز عملية كتابة.

هذه هي نقطة مهمة في Idempotency: إعادة تشغيل نفس البيانات لا تعيد كتابة السجلات التي لم تتغير.

---

## 48. الأسطر 73 إلى76

```python
if previous:
    counts["updated_count"] += 1
else:
    counts["inserted_count"] += 1
```

إذا لم يكن السجل Unchanged، يحدد البرنامج هل هو:

### Updated

إذا كان `previous` موجودًا، فهذا يعني أن المفتاح موجود لكن البصمة تغيرت.

### Inserted

إذا لم يكن `previous` موجودًا، فهذا سجل جديد.

هذه العدادات تُستخدم لاحقًا في `results.json` وفي شرح Idempotency للدكتور.

---

## 49. السطر 77: تجهيز Upsert

```python
operations.append(
    UpdateOne(
        {"order_id": key},
        {"$set": document},
        upsert=True
    )
)
```

يجهز عملية `UpdateOne`.

### Filter

```python
{"order_id": key}
```

يحدد المستند المستهدف حسب Business Key.

### Update

```python
{"$set": document}
```

يحدث الحقول الموجودة في المستند بالقيم الجديدة.

### `upsert=True`

تعني:

```text
إذا وُجد المستند → حدّثه
إذا لم يوجد → أنشئه
```

لذلك لا نحتاج أولًا إلى Insert ثم Catch Duplicate؛ MongoDB تنفذ القرار في عملية Upsert واحدة.

---

## 50. السطر 78

السطر فارغ للتنظيم والفصل بين تجهيز العمليات وتنفيذها.

---

## 51. السطر 79

```python
if operations:
```

يتحقق هل توجد عمليات كتابة فعلية.

إذا كانت كل السجلات Unchanged، تكون القائمة فارغة، ولا ينفذ Bulk Write.

---

## 52. الأسطر 80 و81: Bulk Write

```python
try:
    collection.bulk_write(operations, ordered=False)
```

ينفذ كل عمليات `UpdateOne` دفعة واحدة.

### `bulk_write`

يقلل عدد ذهاب وعودة الشبكة بين Python وMongoDB مقارنة بتنفيذ عملية منفصلة لكل سجل.

### `ordered=False`

يسمح لـMongoDB بتنفيذ العمليات دون انتظار ترتيب تسلسلي صارم، وقد تستمر العمليات الأخرى إذا فشلت عملية واحدة.

هذا مناسب للبيانات الكبيرة ويحسن الأداء.

---

## 53. الأسطر 82 إلى86: توافق بيئة الاختبار

```python
except TypeError:
    # mongomock versions may lag the PyMongo operation signature. The production
    # path above remains a true bulk upsert; this fallback is test-only compatible.
    for operation in operations:
        collection.replace_one(
            operation._filter,
            operation._doc["$set"],
            upsert=True
        )
```

إذا أصدرت مكتبة الاختبار `mongomock` خطأ `TypeError` بسبب اختلاف توقيع `bulk_write`، يستخدم الكود مسارًا بديلًا للتوافق مع الاختبارات.

هذا المسار:

1. يمر على العمليات.
2. يأخذ Filter من العملية.
3. يأخذ المستند الموجود داخل `$set`.
4. ينفذ `replace_one(..., upsert=True)`.

مهم للمناقشة:

> في الإنتاج نستخدم `bulk_write` الحقيقي. المسار البديل مخصص لتوافق نسخة Mock في الاختبارات، ولا يغير تصميم الإنتاج.

---

## 54. السطر 87

```python
return counts
```

يعيد العدادات النهائية إلى `batch_loader.py` أو `elt_pipeline.py`، ثم يجمعها `main.py` داخل نتائج التشغيل.

مثال:

```json
{
  "inserted_count": 8980,
  "updated_count": 62,
  "unchanged_count": 0
}
```

---

# 55. دورة الملف داخل البرنامج

عند تشغيل المشروع، يتسلسل العمل هكذا:

```text
main.py
→ connect(settings)
→ client.admin.command("ping")
→ فتح database
→ setup_collections(db)
→ إنشاء Collections إن لم تكن موجودة
→ إنشاء Validators وIndexes
→ وصول السجلات النظيفة أو المعزولة
→ upsert_documents(collection, documents)
→ فحص order_id وrecord_hash
→ Bulk Upsert
→ إعادة counters
→ metrics.py يحفظها في results.json
```

---

# 56. كيف يعمل Raw وValidated وQuarantine؟

## `orders_raw`

يحفظ السجلات قبل التنظيف مع معلومات التشغيل، ولذلك لا نضع Unique Index على `order_id`.

## `orders_validated`

يحفظ السجلات التي حالتها:

```text
valid
corrected
```

ويحميها Validator وUnique Index.

## `orders_quarantine`

يحفظ السجلات التي تحتاج مراجعة، مع:

```text
error_codes
error_details
raw_record
run_id
```

ولا نرفضها بValidator صارم، لأن الغرض منها الاحتفاظ بالأخطاء.

---

# 57. كيف تشرح Idempotency؟

إذا شغلت نفس البيانات مرتين:

1. يستخدم البرنامج `order_id` كمفتاح تجاري.
2. يبحث عن السجل الموجود بهذا المفتاح.
3. يقارن `record_hash`.
4. إذا كانت البصمة نفسها، يسجل `unchanged_count` ولا يكتب من جديد.
5. إذا تغيرت البصمة، ينفذ Update.
6. إذا لم يوجد المفتاح، ينفذ Insert عبر `upsert=True`.

إذًا إعادة التشغيل لا تنشئ Duplicate في `orders_validated`.

أما `orders_raw` فقد يحتفظ بنسخة جديدة مرتبطة بـ`run_id` جديد، وهذا مقصود لأن Raw Layer تاريخية.

---

# 58. ملاحظة مهمة عن Duplicate داخل الدفعة

الأسطر 53–56 تلغي التكرار داخل نفس الدفعة باستخدام `order_id`، وتبقي آخر Document لنفس المفتاح.

هذا قرار عملي يمنع تنفيذ عمليتين لنفس `order_id` داخل Bulk Write واحد. لكن في المناقشة قل:

> Unique Index في Validated يمنع التكرار على مستوى قاعدة البيانات، بينما `docs_by_key` يقلل التكرار داخل الدفعة قبل الكتابة.

---

# 59. إجابة جاهزة للدكتور

> `mongo_setup.py` هو طبقة MongoDB في المشروع. يبدأ بإنشاء MongoClient واختبار الاتصال بأمر ping، ثم يجهز Collections الثلاث. نترك Raw بدون Validator وبدون Unique Business-Key Index لأننا نريد الاحتفاظ بالتاريخ الخام كاملًا، بينما نضع Validator وUnique Index على Validated لحماية الطبقة النهائية. بعد ذلك تستخدم الدالة `upsert_documents` `order_id` كمفتاح تجاري، وتقرأ البصمة السابقة، وتفرق بين inserted وupdated وunchanged. السجلات الجديدة أو المتغيرة تذهب إلى Bulk Upsert باستخدام `UpdateOne` و`upsert=True`، أما السجلات غير المتغيرة فلا يعاد كتابتها. بهذه الطريقة نحقق Idempotency ونمنع Duplicate عند إعادة التشغيل.

---

# 60. أسئلة مناقشة متوقعة

### لماذا لا يوجد Unique Index في Raw؟

لأن Raw تحفظ التاريخ الكامل لكل تشغيل، وقد تحتوي أكثر من نسخة لنفس الطلب، كما يجب ألا تمنع الأخطاء الخام من الدخول.

### لماذا يوجد Unique Index في Validated؟

لضمان وجود سجل واحد فقط لكل `order_id` في الطبقة النهائية.

### ما فائدة Validator؟

حماية Validated من مستند لا يحتوي `order_id` أو `quality_status` أو `run_id`، أو يحتوي حالة غير مسموحة.

### لماذا استخدمت `ping`؟

للتأكد من الاتصال فعليًا قبل بدء معالجة الملف.

### لماذا `serverSelectionTimeoutMS=5000`؟

حتى يفشل الاتصال بسرعة وبوضوح بدل الانتظار الطويل.

### لماذا استخدمت Bulk Write؟

لتقليل عدد عمليات الاتصال وتحسين الأداء عند معالجة آلاف أو ملايين السجلات.

### ماذا تعني `ordered=False`؟

السماح بتنفيذ عمليات Bulk دون فرض ترتيب تسلسلي، مما يحسن الأداء ويتيح استمرار العمليات الأخرى.

### ما هو مفتاح العمل؟

`order_id` هو Business Key؛ يستخدم لتحديد هل المستند جديد أو موجود.

### ما فائدة `record_hash`؟

يقارن نسخة السجل الجديدة بالسابقة، ويحدد هل تغيرت أم بقيت كما هي.

### هل `upsert=True` يعني دائمًا إدخال؟

لا. يعني تحديث السجل إذا كان موجودًا، وإنشاءه إذا لم يكن موجودًا.

### ماذا يحدث للسجل الذي يفشل Validator؟

لا ينبغي أن يصل إلى Validated إذا كان مسار الجودة صحيحًا، بل يذهب إلى Quarantine. أما أخطاء البنية فيتم الإبلاغ عنها من MongoDB.

### لماذا يوجد fallback لـ`replace_one`؟

لتوافق `mongomock` في الاختبارات عند اختلاف توقيع `bulk_write`. مسار الإنتاج يظل Bulk Write.

---

# 61. الخلاصة

احفظ هذه الجملة:

> `mongo_setup.py` يحول MongoDB من مجرد مكان تخزين إلى طبقة منظمة بثلاث Collections، وValidators، وفهارس، وBulk Upsert قابل لإعادة التشغيل. Raw تحفظ كل شيء، Validated تحمي البيانات النهائية، وQuarantine تحفظ الأخطاء للمراجعة.

والتسلسل المختصر هو:

```text
MongoClient
→ ping
→ database
→ collections
→ validator/indexes
→ business key
→ existing hash
→ inserted/updated/unchanged
→ bulk upsert
→ return counters
```
