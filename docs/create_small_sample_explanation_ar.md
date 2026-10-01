# شرح ملف `src/create_small_sample.py` سطرًا سطرًا

## 1. وظيفة الملف

هذا الملف ينشئ **عينة صغيرة قابلة لإعادة الإنتاج** من ملف CSV كبير دون تحميل الملف كله إلى الذاكرة.

فائدته في المشروع هي اختبار Pipeline بسرعة قبل تشغيل ملف حجمه 12.6 GB، مع الحفاظ على نفس رأس الأعمدة ونفس ترتيب الصفوف الأولى.

التسلسل العام:

```text
استقبال مسار الملف الكبير
→ فتح المصدر Streaming
→ قراءة رأس الأعمدة
→ كتابته في ملف العينة
→ نسخ عدد محدد من الصفوف
→ إغلاق الملفات
→ طباعة عدد الصفوف
```

---

## 2. السطر 1

```python
"""Create a reproducible, configurable sample without loading the huge CSV."""
```

هذا وصف الملف.

معناه أن الملف ينشئ عينة قابلة لإعادة الإنتاج وقابلة لتحديد الحجم، دون تحميل CSV الضخم كاملًا في الذاكرة.

كلمة `reproducible` تعني أن تشغيل نفس الأمر على نفس الملف يعطي نفس الصفوف الأولى.

---

## 3. السطر 2

```python
from __future__ import annotations
```

يسمح باستخدام تعريفات الأنواع الحديثة بطريقة مرنة. لا ينفذ عملية على البيانات.

---

## 4. السطر 4

```python
import argparse
```

يستورد مكتبة Python القياسية التي تسمح بقراءة الخيارات من سطر الأوامر.

بفضلها نستطيع تشغيل الملف هكذا:

```powershell
python -m src.create_small_sample --input data/orders_huge_mixed_quality.csv --output data/sample.csv --rows 10000
```

---

## 5. السطر 5

```python
import csv
```

يستورد قارئ وكاتب CSV من مكتبة Python القياسية.

استخدام `csv.reader` و`csv.writer` يحافظ على الحقول المقتبسة، وهو مهم لأن `items_json` يحتوي فواصل وعلامات اقتباس داخلية.

---

## 6. السطر 6

```python
from pathlib import Path
```

يستورد `Path` لفتح ملفات المصدر والهدف باستخدام مسارات منظمة.

---

## 7. السطر 7

السطر فارغ لتنظيم الاستيرادات.

---

# دالة create_sample

## 8. السطر 9

```python
def create_sample(input_path: str, output_path: str, rows: int) -> int:
```

يعرّف الدالة الرئيسية لإنشاء العينة.

تستقبل:

| المدخل | المعنى |
|---|---|
| `input_path` | مسار CSV الكبير |
| `output_path` | مسار ملف العينة الناتج |
| `rows` | عدد صفوف البيانات المطلوب نسخها |

وتعيد عددًا صحيحًا `int` يمثل عدد الصفوف التي كُتبت فعلًا.

---

## 9. السطر 10

```python
if rows <= 0:
```

يتحقق أن عدد الصفوف المطلوب أكبر من صفر.

---

## 10. السطر 11

```python
raise ValueError("rows must be positive")
```

إذا طلب المستخدم صفر صفوف أو قيمة سالبة، يوقف البرنامج برسالة واضحة:

```text
rows must be positive
```

هذا يمنع إنشاء عينة غير منطقية.

---

## 11. السطر 12

```python
written = 0
```

ينشئ عدادًا لعدد صفوف البيانات التي كُتبت في ملف العينة.

لا يحسب رأس الأعمدة ضمن هذا العداد؛ العداد خاص بالسجلات فقط.

---

## 12. الأسطر 13 إلى15: فتح المصدر والهدف

```python
with Path(input_path).open(
    "r",
    encoding="utf-8-sig",
    newline=""
) as source, Path(output_path).open(
    "w",
    encoding="utf-8",
    newline=""
) as target:
```

يفتح ملفين داخل `with`:

| الملف | الوضع | الغرض |
|---|---|---|
| `source` | قراءة `r` | الملف الكبير الأصلي |
| `target` | كتابة `w` | ملف العينة الجديد |

### `encoding="utf-8-sig"` للمصدر

يسمح بقراءة UTF‑8 مع BOM أو بدون BOM، ويحمي اسم أول عمود من احتواء BOM مخفي.

### `encoding="utf-8"` للهدف

يكتب العينة بترميز UTF‑8 حتى تبقى العربية صحيحة.

### `newline=""`

يترك إدارة نهايات الأسطر لمكتبة CSV، ويقلل مشكلات الأسطر الفارغة أو علامات الاقتباس.

### فائدة `with`

عند الخروج من الكتلة، تُغلق الملفات تلقائيًا حتى لو حدث خطأ.

---

## 13. السطر 16

```python
reader = csv.reader(source)
```

ينشئ قارئ CSV يعيد كل صف على شكل قائمة من القيم، مع احترام الفواصل والاقتباسات.

استخدمنا `reader` بدل تقسيم السطر يدويًا بـ`split(",")` لأن `items_json` يحتوي فواصل داخلية.

---

## 14. السطر 17

```python
writer = csv.writer(target)
```

ينشئ كاتب CSV لكتابة الصفوف إلى ملف العينة.

الكاتب يعيد وضع علامات الاقتباس بطريقة صحيحة عند وجود فواصل أو JSON داخل الحقل.

---

## 15. السطر 18

```python
try:
```

يبدأ محاولة قراءة رأس الملف.

---

## 16. السطر 19

```python
header = next(reader)
```

يقرأ أول صف من CSV ويخزنه في `header`.

هذا الصف هو رأس الأعمدة:

```text
order_id,order_date,status,...,items_json
```

استخدام `next(reader)` يستهلك الرأس مرة واحدة حتى لا يُحسب كسجل بيانات.

---

## 17. الأسطر 20 و21

```python
except StopIteration:
    raise ValueError("input CSV is empty")
```

إذا لم يوجد أي صف في الملف، فإن `next(reader)` يرفع `StopIteration`.

يمسك الكود هذا الاستثناء ويحوّله إلى رسالة أوضح:

```text
input CSV is empty
```

---

## 18. السطر 22

```python
writer.writerow(header)
```

يكتب رأس الأعمدة في أول سطر من ملف العينة.

هذه الخطوة ضرورية حتى يستطيع `csv.DictReader` أو Spark التعرف على أسماء الحقول لاحقًا.

---

## 19. السطر 23

```python
for row in reader:
```

يبدأ المرور على صفوف البيانات بعد الرأس، صفًا واحدًا في كل دورة.

هذه هي نقطة Streaming؛ فالبرنامج لا يقرأ 10,000 صف أو 30 مليون صف إلى قائمة واحدة.

---

## 20. الأسطر 24 و25

```python
if written >= rows:
    break
```

يتحقق هل وصل عدد الصفوف المكتوبة إلى العدد المطلوب.

إذا طلبنا:

```text
rows = 10000
```

فبعد كتابة الصف رقم 10,000، تتوقف الحلقة في الدورة التالية.

---

## 21. السطر 26

```python
writer.writerow(row)
```

يكتب الصف الحالي في ملف العينة.

بما أن `row` قائمة، يحافظ `csv.writer` على ترتيب الأعمدة وعلى الاقتباسات داخل `items_json`.

---

## 22. السطر 27

```python
written += 1
```

يزيد عداد الصفوف المكتوبة بمقدار واحد.

---

## 23. السطر 28

```python
print(f"[Sample] wrote {written} data rows to {output_path}")
```

بعد انتهاء الحلقة، يطبع عدد الصفوف التي كُتبت ومسار الملف الناتج.

مثال:

```text
[Sample] wrote 10000 data rows to data/huge_preview_utf8.csv
```

هذا يفيد في التأكد من نجاح إنشاء العينة.

---

## 24. السطر 29

```python
return written
```

يعيد عدد الصفوف المكتوبة إلى الكود الذي استدعى الدالة.

في الاستخدام الحالي، `main()` لا يطبع القيمة مرة ثانية، لكن إرجاعها يجعل الدالة مفيدة للاختبارات والبرمجة من ملفات أخرى.

---

# دالة main

## 25. السطر 32

```python
def main() -> int:
```

يعرّف نقطة تشغيل صغيرة للملف، وتعيد رمز خروج صحيحًا.

---

## 26. السطر 33

```python
parser = argparse.ArgumentParser(
    description="Extract a reproducible streaming sample"
)
```

ينشئ Parser لخيارات سطر الأوامر.

الوصف يظهر إذا نفذ المستخدم:

```powershell
python -m src.create_small_sample --help
```

---

## 27. السطر 34

```python
parser.add_argument("--input", required=True)
```

يضيف خيار مسار الملف الأصلي.

لأنه `required=True`، لا يمكن تشغيل الأداة دون تحديد المصدر.

مثال:

```powershell
--input data/orders_huge_mixed_quality.csv
```

---

## 28. السطر 35

```python
parser.add_argument("--output", default="data/orders_sample.csv")
```

يضيف خيار مسار ملف العينة.

إذا لم يحدد المستخدم `--output`، يستخدم المسار الافتراضي:

```text
data/orders_sample.csv
```

---

## 29. السطر 36

```python
parser.add_argument("--rows", type=int, default=100000)
```

يضيف خيار عدد الصفوف.

### `type=int`

يحول القيمة القادمة من سطر الأوامر إلى عدد صحيح.

### `default=100000`

إذا لم يحدد المستخدم العدد، تنشئ الأداة عينة من 100,000 صف.

مثال:

```powershell
--rows 10000
```

---

## 30. السطر 37

```python
args = parser.parse_args()
```

يقرأ الخيارات التي كتبها المستخدم ويضعها داخل `args`.

بعدها نستطيع الوصول إلى:

```python
args.input
args.output
args.rows
```

---

## 31. السطر 38

```python
create_sample(args.input, args.output, args.rows)
```

يستدعي الدالة الأساسية بالقيم التي قرأها Parser.

هنا تنتقل الأداة من مرحلة قراءة الخيارات إلى مرحلة إنشاء العينة الفعلية.

---

## 32. السطر 39

```python
return 0
```

يعيد رمز نجاح إلى نظام التشغيل.

في العادة:

```text
0 = نجاح
قيمة غير صفرية = فشل
```

---

# نقطة التشغيل

## 33. السطر 42

```python
if __name__ == "__main__":
```

يتحقق هل شُغل الملف مباشرة كبرنامج، وليس مستوردًا من ملف آخر.

---

## 34. السطر 43

```python
raise SystemExit(main())
```

يشغل `main()` ويحول القيمة الراجعة إلى رمز خروج للبرنامج.

إذا أعادت `main()` القيمة صفر، ينتهي البرنامج بنجاح.

---

# أمثلة تشغيل

## إنشاء عينة 10,000 صف

```powershell
python -m src.create_small_sample `
  --input data/orders_huge_mixed_quality.csv `
  --output data/huge_preview.csv `
  --rows 10000
```

في PowerShell يمكن كتابة الأمر في سطر واحد:

```powershell
python -m src.create_small_sample --input data/orders_huge_mixed_quality.csv --output data/huge_preview.csv --rows 10000
```

لكن يجب الانتباه إلى أن النسخة الحالية تكتب UTF‑8، وعند عرض الملف في Windows PowerShell القديم استخدم:

```powershell
Get-Content data/huge_preview.csv -Encoding UTF8 -TotalCount 2
```

حتى لا يظهر النص العربي مشوهًا.

---

# لماذا احتجنا إنشاء العينة يدويًا؟

استخدام PowerShell مباشرة مع:

```powershell
Get-Content ... | Set-Content ...
```

قد يعيد كتابة الملف بترميز مختلف حسب إصدار PowerShell. لهذا استخدمنا Python و`encoding="utf-8"` للحفاظ على العربية و`items_json`.

---

# إجابة جاهزة للدكتور

> `create_small_sample.py` أداة مساعدة تنشئ عينة قابلة لإعادة الإنتاج من CSV كبير. تفتح المصدر بطريقة Streaming، تقرأ رأس الأعمدة وتكتبه في الملف الجديد، ثم تنسخ عددًا محددًا من الصفوف باستخدام `csv.reader` و`csv.writer`. لا تحمل الملف كاملًا إلى الذاكرة، وتحافظ على UTF‑8 والاقتباسات داخل `items_json`. نستخدمها لاختبار Pipeline بسرعة قبل تشغيل الملف الكبير، مع إمكانية تغيير عدد الصفوف ومسار الإدخال والإخراج من سطر الأوامر.

---

# أسئلة مناقشة متوقعة

### هل الأداة تقرأ الملف الكبير كاملًا؟

لا، تقرأ صفًا واحدًا وتكتب صفًا واحدًا حتى تصل إلى العدد المطلوب.

### لماذا نكتب Header أولًا؟

حتى تحتفظ العينة بمخطط CSV وتستطيع أدوات القراءة معرفة أسماء الأعمدة.

### لماذا استخدمت csv.reader بدل split؟

لأن `items_json` يحتوي فواصل واقتباسات داخلية، وتقسيم السطر يدويًا قد يكسر الحقل.

### لماذا استخدمت utf-8-sig للمصدر؟

لدعم ملفات UTF‑8 التي تحتوي BOM أو لا تحتويه، خصوصًا مع العربية.

### هل الأداة تنظف البيانات؟

لا. هي تنسخ العينة فقط دون تعديل القيم، والتنظيف يحدث لاحقًا في `quality_rules.py`.

### لماذا نستخدمها قبل الملف الكبير؟

لتجربة Parser وقواعد الجودة وMongoDB بسرعة وتقليل خطر إضاعة الوقت أو المساحة.

### ماذا يحدث إذا كان الملف فارغًا؟

تظهر رسالة `input CSV is empty` بدل استمرار البرنامج بملف بلا مخطط.

### ماذا يحدث إذا طلب المستخدم عددًا سالبًا؟

يرفع البرنامج `ValueError` برسالة `rows must be positive`.

---

# الخلاصة

احفظ هذه الجملة:

> `create_small_sample.py` لا يعالج البيانات؛ هو ينشئ نسخة اختبار صغيرة، Streaming، محافظة على Header وUTF‑8 وCSV quoting، حتى نتحقق من Pipeline قبل تشغيل المصدر الكبير.

والتسلسل المختصر:

```text
argparse
→ input/output/rows
→ Path.open
→ csv.reader/writer
→ next(header)
→ writerow(header)
→ نسخ rows
→ print
→ return
```
