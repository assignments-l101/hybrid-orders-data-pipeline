# شرح ملف `src/batch_loader.py` سطرًا سطرًا

## 1. وظيفة الملف

ملف `batch_loader.py` هو مسار التحميل الخاص بالملفات الصغيرة. يقرأ CSV بطريقة **Streaming**، ويبني Document لكل صف، ثم يرسل السجلات إلى MongoDB على دفعات بدل تحميل الملف كاملًا في الذاكرة.

تسلسله هو:

```text
فتح CSV
→ قراءة صف واحد
→ إضافة metadata
→ وضع الصف في batch
→ عند الوصول إلى batch_size: insert_many
→ تكرار العملية
→ إرسال الدفعة الأخيرة
→ إعادة Metrics
```

يستخدمه `main.py` عندما يختار `file_router.py` المحرك:

```text
python_batch
```

---

## 2. السطر 1

```python
"""Streaming CSV loader for small files."""
```

وصف الملف. معناه أن هذا Loader يقرأ CSV تدريجيًا، وهو مخصص للملفات الصغيرة نسبيًا.

كلمة Streaming مهمة؛ لأن البرنامج لا يضع كل الصفوف في قائمة واحدة قبل الكتابة.

---

## 3. السطر 2

```python
from __future__ import annotations
```

يجعل Python يؤجل تفسير تعريفات الأنواع، ويسمح بصياغات Type Hints الحديثة. لا يغير منطق التحميل.

---

## 4. السطر 4

```python
import csv
```

يستورد مكتبة CSV القياسية في Python. تستخدم لاحقًا في `csv.DictReader` لتحويل كل صف إلى قاموس تكون مفاتيحه أسماء الأعمدة.

مثلًا يتحول الصف إلى شكل قريب من:

```python
{
    "order_id": "طلب-100000",
    "order_date": "2025-02-24T21:29:00",
    "items_json": "[...]"
}
```

---

## 5. السطر 5

```python
import time
```

يستخدم لثلاثة أشياء:

```text
قياس سرعة إدخال الدفعة
إنشاء ingested_at
قياس الزمن بين بداية ونهاية insert_many
```

---

## 6. السطر 6

```python
from pathlib import Path
```

يستورد `Path` للتعامل مع مسار الملف، ثم يستخدمه في السطر 43 لفتح CSV.

---

## 7. السطر 7

```python
from typing import Any
```

يستورد `Any` لتعريف أنواع مرنة للمجموعة والـDocuments؛ لأن كائنات PyMongo التشغيلية ليست كلها بحاجة إلى نوع تفصيلي في هذا الملف.

---

## 8. السطر 9

```python
from .metrics import RunMetrics
```

يستورد `RunMetrics` من ملف `metrics.py` الموجود في نفس حزمة `src`.

هذا الكائن يجمع عدادات التشغيل مثل:

```text
rows_read
raw_loaded
raw_insert_errors
batch_count
throughput
```

النقطة قبل `metrics` تعني استيرادًا نسبيًا من نفس الحزمة.

---

## 9. السطر 12: تعريف الدالة

```python
def load_raw_batch(
```

يبدأ تعريف الدالة الرئيسية في الملف، واسمها `load_raw_batch`.

اسمها يوضح أنها تحمل البيانات الخام على دفعات.

---

## 10. الأسطر 13 إلى20: مدخلات الدالة

```python
input_path: str | Path,
raw_collection: Any,
run_id: str,
source_file: str,
batch_size: int,
engine_used: str = "python_batch",
metrics: RunMetrics | None = None,
) -> RunMetrics:
```

الدالة تستقبل سبعة مدخلات:

| المدخل | المعنى |
|---|---|
| `input_path` | مسار CSV، كنص أو `Path` |
| `raw_collection` | Collection `orders_raw` في MongoDB |
| `run_id` | معرف التشغيل الحالي |
| `source_file` | اسم الملف المصدر |
| `batch_size` | عدد السجلات في كل دفعة |
| `engine_used` | اسم المحرك، وقيمته الافتراضية `python_batch` |
| `metrics` | كائن العدادات إن كان موجودًا |

أما:

```python
-> RunMetrics
```

فتعني أن الدالة تعيد كائن `RunMetrics` بعد انتهاء التحميل.

---

## 11. السطر 21

```python
metrics = metrics or RunMetrics()
```

إذا وصل كائن Metrics من `main.py`، يستخدمه. وإذا كانت قيمته `None`، ينشئ كائنًا جديدًا.

المعنى العملي:

```text
استخدم العدادات الموجودة، وإلا ابدأ عدادات جديدة.
```

---

## 12. السطر 22

```python
metrics.data.update({"engine_used": engine_used, "batch_size": batch_size})
```

يسجل داخل قاموس العدادات محرك التنفيذ وحجم الدفعة.

مثلًا:

```json
{
  "engine_used": "python_batch",
  "batch_size": 5000
}
```

وتظهر هذه القيم لاحقًا في `results.json`.

---

## 13. السطر 23

```python
batch: list[dict[str, Any]] = []
```

ينشئ قائمة فارغة لتجميع Documents الدفعة الحالية.

كل عنصر في القائمة قاموس يمثل صفًا واحدًا.

عندما تصل القائمة إلى `batch_size`، ترسل إلى MongoDB ثم تُفرغ لإعادة استخدامها.

---

## 14. السطر 24

```python
row_number = 1
```

يبدأ عداد الصفوف من 1.

يستخدم هذا الرقم في:

```text
_id
source_row_number
```

مثلًا السجل الأول في تشغيل معين يحصل على:

```text
_id = run_id:1
source_row_number = 1
```

---

# الدالة الداخلية `flush`

## 15. السطر 26

```python
def flush(current: list[dict[str, Any]], batch_no: int) -> None:
```

يعرّف دالة داخلية اسمها `flush`.

وظيفتها إرسال الدفعة الحالية إلى MongoDB وتحديث العدادات وقياس السرعة.

كونها داخل `load_raw_batch` يسمح لها باستخدام `metrics` و`raw_collection` الموجودين في النطاق الخارجي.

---

## 16. الأسطر 27 و28

```python
if not current:
    return
```

إذا كانت الدفعة فارغة، تنتهي الدالة فورًا.

هذا يمنع تنفيذ `insert_many([])`، خصوصًا عندما يكون عدد الصفوف من مضاعفات حجم الدفعة وتصبح الدفعة الأخيرة فارغة.

---

## 17. السطر 29

```python
started = time.perf_counter()
```

يسجل وقت بداية عملية الإدخال.

`perf_counter()` مناسب لقياس الفترات الزمنية القصيرة بدقة، ويستخدم لاحقًا لحساب معدل الصفوف في الثانية.

---

## 18. السطر 30

```python
try:
```

يبدأ كتلة آمنة لتنفيذ الإدخال. إذا حدث خطأ في MongoDB، ينتقل البرنامج إلى `except`، ثم ينفذ `finally` قبل إعادة الخطأ.

---

## 19. السطر 31

```python
result = raw_collection.insert_many(current, ordered=False)
```

يرسل Documents الدفعة إلى `orders_raw`.

### `insert_many`

تعني إدخال عدة Documents في عملية واحدة بدل استدعاء Insert لكل سجل.

### `ordered=False`

يسمح لمحرك MongoDB بمتابعة إدخال بقية الدفعة حتى لو حدث خطأ في أحد السجلات، بدل إيقاف الدفعة عند أول خطأ.

في Raw، كل سجل يحصل على `_id` فريد مبني على `run_id` ورقم الصف، ولذلك يمكن حفظ السجل الخام لكل تشغيل.

---

## 20. السطر 32

```python
inserted = len(result.inserted_ids)
```

بعد نجاح `insert_many`، يرجع PyMongo IDs التي تم إدخالها.

هذا السطر يحسب عدد السجلات التي أُدخلت فعليًا في هذه الدفعة.

---

## 21. السطر 33

```python
metrics.data["raw_loaded"] += inserted
```

يزيد عداد `raw_loaded` بعدد السجلات التي دخلت MongoDB بنجاح.

إذا أُدخلت 5,000 سجلات في الدفعة، يصبح:

```text
raw_loaded = raw_loaded + 5000
```

---

## 22. السطر 34

```python
rate = inserted / max(time.perf_counter() - started, 1e-9)
```

يحسب معدل الإدخال:

```text
عدد السجلات / الزمن المستغرق
```

استخدام `max(..., 1e-9)` يمنع القسمة على صفر إذا كان الزمن المقاس صغيرًا جدًا.

---

## 23. السطر 35

```python
print(f"[Python Batch] batch={batch_no} rows={inserted} throughput={rate:.2f} rows/s")
```

يطبع تقدم الدفعة ومعدلها.

مثال من تشغيلك:

```text
[Python Batch] batch=60 rows=5000 throughput=34358.78 rows/s
```

هذا يساعد المستخدم على معرفة أن البرنامج يعمل، ويقدم دليلًا في المناقشة على قياس الأداء.

---

## 24. الأسطر 36 إلى39: التعامل مع الخطأ

```python
except Exception as exc:
    metrics.data["raw_insert_errors"] += len(current)
    print(f"[Python Batch] batch={batch_no} failed rows={len(current)} error={exc}")
    raise
```

إذا حدث أي استثناء أثناء الكتابة:

1. يزيد عداد `raw_insert_errors` بعدد سجلات الدفعة.
2. يطبع رقم الدفعة وعدد الصفوف والخطأ.
3. يعيد رفع الخطأ بواسطة `raise` حتى يعرف `main.py` أن التشغيل فشل.

إعادة رفع الخطأ مهمة؛ لأننا لا نريد تسجيل Pipeline كأنه نجح بينما فشل تحميل Raw.

ملاحظة دقيقة: عند حدوث خطأ جزئي داخل دفعة، عداد `raw_insert_errors` هنا يحتسب الدفعة كاملة، ولذلك هو عداد محافظ وليس بالضرورة عدد السجلات التي فشلت فرديًا.

---

## 25. الأسطر 40 و41

```python
finally:
    metrics.data["batch_count"] += 1
```

كتلة `finally` تنفذ سواء نجحت الدفعة أو فشلت.

لذلك يزيد `batch_count` بعد كل محاولة Flush.

هذا يضمن أن عداد الدفعات يعكس محاولات الإرسال، وليس النجاحات فقط.

---

# فتح الملف وقراءة الصفوف

## 26. السطر 43

```python
with Path(input_path).open("r", encoding="utf-8-sig", newline="") as handle:
```

يفتح ملف CSV للقراءة.

### `with`

يضمن إغلاق الملف تلقائيًا بعد انتهاء القراءة، حتى لو حدث خطأ.

### `"r"`

وضع القراءة.

### `encoding="utf-8-sig"`

يدعم UTF‑8 مع أو بدون BOM، ويمنع ظهور BOM داخل اسم أول عمود.

هذا مهم لملفك لأنه يحتوي على العربية.

### `newline=""`

إعداد موصى به عند استخدام مكتبة `csv`، حتى تتعامل المكتبة مع نهايات الأسطر بنفسها.

---

## 27. السطر 44

```python
reader = csv.DictReader(handle)
```

ينشئ قارئ CSV يعامل الصف الأول كرؤوس أعمدة، ويعيد كل صف لاحق كقاموس.

مثال:

```python
raw["order_id"]
raw["items_json"]
```

يمكن الوصول إلى الحقول بأسمائها بدل أرقام الأعمدة.

---

## 28. السطر 45

```python
for raw in reader:
```

يبدأ المرور على الصفوف واحدًا واحدًا.

هذا هو سبب عدم تحميل ملف 125 MB أو 12 GB كاملًا إلى الذاكرة في مسار Python Batch. كل دورة تتعامل مع صف، ثم تضعه في دفعة محدودة الحجم.

---

## 29. السطر 46

```python
metrics.data["rows_read"] += 1
```

يزيد عداد الصفوف التي قرأها البرنامج.

هذا العداد يزيد بمجرد قراءة الصف، قبل التأكد أن إدخاله في MongoDB نجح.

لذلك قد يختلف `rows_read` عن `raw_loaded` إذا حدث فشل في الإدخال.

---

## 30. الأسطر 47 إلى56: بناء Document الخام

```python
document = {
    **raw,
    "_id": f"{run_id}:{row_number}",
    "run_id": run_id,
    "source_file": source_file,
    "source_row_number": row_number,
    "ingested_at": time.strftime(
        "%Y-%m-%dT%H:%M:%SZ",
        time.gmtime()
    ),
    "engine_used": engine_used,
    "raw_record": dict(raw),
}
```

هذا الجزء يبني Document الذي سيحفظ في `orders_raw`.

### `**raw`

ينسخ كل أعمدة CSV الأصلية إلى Document.

مثل:

```text
order_id
order_date
status
customer_id
...
items_json
```

### `_id`

ينشئ معرف MongoDB ثابتًا داخل التشغيل:

```text
run_id:row_number
```

مثل:

```text
cd653bc819634fcd932ae4dea6fc68af:1
```

هذا يمنع تصادم السجل الأول مع السجل الأول في تشغيل آخر، لأن `run_id` مختلف.

### `run_id`

يربط السجل بالتشغيل الحالي، ويساعد على تتبع كل البيانات التي وصلت في عملية واحدة.

### `source_file`

يحفظ اسم الملف المصدر، مثل:

```text
sample_orders.csv
```

### `source_row_number`

يحفظ رقم الصف الأصلي في الملف، ويبدأ من 1 بعد رأس الأعمدة.

هذا مهم عند اكتشاف خطأ؛ إذ يمكن معرفة موقع السجل في المصدر.

### `ingested_at`

يحفظ وقت إدخال السجل بصيغة UTC:

```text
2026-08-22T12:42:16Z
```

استخدام UTC يجعل الأوقات موحدة عند تشغيل المشروع في مناطق زمنية مختلفة.

### `engine_used`

يحفظ المحرك الذي أدخل السجل:

```text
python_batch
```

أو:

```text
pyspark
```

### `raw_record`

يحفظ نسخة من قاموس CSV الأصلي قبل إضافة Metadata.

وجوده يحقق قابلية التتبع؛ لأننا نستطيع مقارنة السجل الخام بالنسخة التي تم تنظيفها لاحقًا.

---

## 31. السطر 57

```python
batch.append(document)
```

يضيف Document الحالي إلى الدفعة.

لا يتم إرساله إلى MongoDB فورًا؛ ينتظر حتى تبلغ القائمة العدد المحدد في `batch_size`.

---

## 32. الأسطر 58 و59

```python
if len(batch) >= batch_size:
    flush(batch, metrics.data["batch_count"] + 1)
```

يتحقق هل وصلت الدفعة إلى الحجم المطلوب.

إذا كان:

```text
batch_size = 5000
```

فعند وصول عدد Documents إلى 5,000، يستدعي `flush`.

رقم الدفعة يحسب من `batch_count + 1`؛ لأن `batch_count` يمثل عدد الدفعات التي أُرسلت سابقًا.

---

## 33. السطر 60

```python
batch = []
```

بعد إرسال الدفعة، يعيد إنشاء قائمة فارغة.

بهذا تُزال مراجع Documents القديمة من قائمة الدفعة، وتبدأ دورة تجميع جديدة.

هذه هي نقطة التحكم في الذاكرة.

---

## 34. السطر 61

```python
row_number += 1
```

يزيد رقم الصف بعد معالجة الصف الحالي.

لذلك يحصل الصف التالي على رقم مختلف في:

```text
_id
source_row_number
```

---

## 35. السطر 62

```python
flush(batch, metrics.data["batch_count"] + 1)
```

بعد انتهاء حلقة القراءة، قد تبقى دفعة أخيرة أصغر من `batch_size`.

هذا السطر يرسلها إلى MongoDB.

مثال: إذا كان عدد الصفوف 10,003 وحجم الدفعة 5,000:

```text
دفعة 1 = 5000
دفعة 2 = 5000
دفعة 3 = 3
```

بدون هذا السطر ستضيع آخر 3 سجلات.

إذا لم يبقَ شيء، فإن `flush` تفحص `if not current` وتعود دون إدخال فارغ.

---

## 36. السطر 63

```python
return metrics
```

يعيد كائن العدادات إلى `main.py`.

بعد ذلك تجمع طبقة التشغيل الزمن النهائي ومعدل الأداء، وتحفظ النتيجة في:

```text
reports/results.json
```

---

# 37. مثال دورة تشغيل فعلية

عند تشغيل:

```powershell
python -m src.main --input data/sample_orders.csv --batch-size 5000
```

يحدث التالي:

```text
1. main.py يختار python_batch
2. يفتح MongoDB وorders_raw
3. load_raw_batch يفتح CSV
4. يقرأ الصفوف باستخدام DictReader
5. يضيف Metadata لكل صف
6. يجمع 5000 Document
7. ينفذ insert_many
8. يزيد raw_loaded وbatch_count
9. يكرر حتى نهاية الملف
10. يرسل الدفعة الأخيرة
11. يعيد Metrics
12. تبدأ مرحلة ELT لاحقًا
```

في تشغيلك، ظهور:

```text
[Python Batch] batch=60 rows=5000 ...
```

يعني أن Loader كان يطبع تقدم دفعات الإدخال، وبعدها انتقل البرنامج إلى مرحلة ELT.

---

# 38. الفرق بين `rows_read` و`raw_loaded`

| العداد | متى يزيد؟ |
|---|---|
| `rows_read` | عند قراءة الصف من CSV |
| `raw_loaded` | بعد نجاح إدخاله في MongoDB |
| `raw_insert_errors` | عند فشل محاولة إدخال دفعة |
| `batch_count` | بعد كل محاولة Flush |

في التشغيل الناجح نتوقع:

```text
rows_read = raw_loaded
raw_insert_errors = 0
```

---

# 39. لماذا نستخدم Raw قبل التنظيف؟

البرنامج لا يرسل `document` مباشرة إلى `orders_validated`. أولًا يحفظه في `orders_raw`، ثم تقرأ مرحلة ELT السجل الخام وتطبّق `quality_rules.py`.

هذا يحقق:

```text
إمكانية إعادة التنظيف
إمكانية التدقيق
الاحتفاظ بالقيمة الأصلية
تتبع run_id ومصدر السجل
```

---

# 40. إجابة جاهزة للدكتور

> `batch_loader.py` هو Loader الملفات الصغيرة. يستخدم `csv.DictReader` مع Streaming، فيقرأ صفًا واحدًا ويبني له Document يحتوي الأعمدة الأصلية وMetadata مثل run_id وsource_file وsource_row_number وingested_at وraw_record. يجمع Documents في دفعة حجمها batch_size، ثم يستخدم insert_many لإدخالها إلى orders_raw، ويكرر ذلك حتى نهاية الملف، مع إرسال الدفعة الأخيرة حتى لو كانت أصغر من الحجم المحدد. أثناء ذلك يجمع rows_read وraw_loaded وbatch_count ويحسب throughput. بعد انتهاء Raw Load يعيد Metrics إلى main.py لكي تبدأ مرحلة ELT.

---

# 41. أسئلة مناقشة متوقعة

### لماذا لم تستخدم `read_csv` وتحمل الملف كاملًا؟

لأن المسار مصمم للملفات الصغيرة لكن قد يكون حجمها كبيرًا نسبيًا، وStreaming مع Batches يقلل استهلاك الذاكرة.

### لماذا استخدمت `insert_many`؟

لتقليل عدد عمليات الاتصال بـMongoDB وتحسين سرعة إدخال Raw.

### لماذا `ordered=False`؟

حتى لا تتوقف بقية الدفعة بسبب خطأ في سجل واحد، مع بقاء الخطأ ظاهرًا وإعادة رفعه.

### لماذا يوجد `_id` مكون من run_id ورقم الصف؟

لإعطاء كل سجل خام معرفًا فريدًا داخل كل تشغيل، والسماح بالاحتفاظ بتاريخ التشغيلات.

### لماذا نحتاج `raw_record`؟

للاحتفاظ بنسخة من الصف الأصلي قبل إضافة Metadata أو التنظيف.

### لماذا يوجد `source_row_number`؟

لتحديد موقع السجل في الملف عند التحقيق في خطأ.

### لماذا تستخدم `utf-8-sig`؟

لدعم UTF‑8 مع BOM وبدون BOM، خصوصًا مع الملفات التي تحتوي العربية.

### ماذا يحدث للدفعة الأخيرة؟

بعد انتهاء الحلقة ينفذ السطر 62 `flush`، حتى لا تضيع السجلات التي عددها أقل من `batch_size`.

### هل `rows_read` يعني أن البيانات دخلت MongoDB؟

لا. يعني أن الصفوف قُرئت. العداد الذي يدل على الإدخال الناجح هو `raw_loaded`.

### ما الفرق بين Batch وStreaming؟

Streaming يقرأ المصدر تدريجيًا، وBatch يجمع عددًا محدودًا من السجلات ثم يرسلها دفعة واحدة. الكود يستخدم الاثنين معًا.

---

# 42. الخلاصة

احفظ هذه الجملة:

> `batch_loader.py` يحول ملف CSV إلى Raw Documents بطريقة Streaming وBatching؛ يضيف هوية التشغيل ومصدر الصف، يكتب الدفعات إلى `orders_raw`، يجمع Metrics، ثم يترك التنظيف لمرحلة ELT.

والتسلسل المختصر:

```text
Path.open
→ DictReader
→ row_number
→ document + metadata
→ batch.append
→ insert_many
→ raw_loaded
→ final flush
→ return metrics
```
