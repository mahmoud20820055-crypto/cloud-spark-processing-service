# الشخص 1: Cloud و Infrastructure

ملاحظات تقنية لما تم إعداده، كمرجع للفريق. ليست نص التقرير.

## 1. المنصة

| البند | القيمة |
|---|---|
| المنصة | Databricks Free Edition (تعمل فوق AWS، منطقة us-east-2) |
| رابط الـ workspace | https://dbc-ac8329d1-bdad.cloud.databricks.com |
| نوع الحوسبة | Serverless (بيئة serverless رقم 4، تدعم Spark MLlib عبر Spark Connect) |
| سبب الاختيار | GCP رفض البطاقة المسبقة الدفع، وAzure for Students محدود بـ 4 vCPU ولا يدعم HDInsight |

ملاحظة: بيئة serverless رقم 2 **لا تسمح** باستخدام `pyspark.ml` (خطأ `Py4JSecurityException`). استخدموا البيئة رقم 4 في كل الـ jobs.

## 2. التخزين السحابي (Cloud Storage)

Unity Catalog volumes، والتخزين الفعلي على Amazon S3:

| المسار | الاستخدام |
|---|---|
| `/Volumes/workspace/spark_project/uploads` | ملفات الـ dataset التي يرفعها المستخدم |
| `/Volumes/workspace/spark_project/results` | نتائج الـ Spark jobs |
| `/Volumes/workspace/spark_project/scripts` | ملفات مساعدة |

أكواد الـ jobs (ملفات `.py`) توضع في `/Workspace/Users/<email>/spark_project/` وليس في volume، لأن serverless jobs لا تقرأ ملف كود من volume.

## 3. الصلاحيات

- `account users` (كل عضو يُضاف للـ workspace): `USE_CATALOG`، و`USE_SCHEMA`، و`READ_VOLUME`، و`WRITE_VOLUME`، و`SELECT`، و`MODIFY`، و`CREATE_TABLE` على schema المشروع فقط.
- الـ service principal الخاص بالتطبيق: نفس صلاحيات القراءة والكتابة على schema المشروع فقط (مبدأ أقل صلاحية).
- إضافة زميل: `infra\add_teammate.ps1 -Email <email>`

## 4. النشر (Deployment)

| البند | القيمة |
|---|---|
| الخدمة | Databricks Apps |
| اسم التطبيق | `spark-service` |
| الرابط | https://spark-service-7474655524259377.aws.databricksapps.com |
| فحص الحالة | `/health` يعرض محتوى `uploads` و`results` |
| إعادة النشر | `infra\deploy_app.ps1` (يرفع مجلد `app/` وينشره) |

- صلاحيات التطبيق: `CAN_RUN` على مجلد `spark_project`، حتى يقدر يشغّل السكربتات كـ jobs. المسار `/selftest` يتحقق من هذا، فهو يشغّل `smoke_test.py` من داخل التطبيق.
- Free Edition توقف الـ compute الخاص بالتطبيق تلقائياً بعد فترة، فيظهر "App Not Available". السكربت `deploy_app.ps1` يعيد تشغيله، ويمكن تشغيله يدوياً بالأمر `databricks apps start spark-service`. **شغّلوه قبل العرض والتسليم.**

الموجود حالياً في `app/` تطبيق Flask مبدئي هدفه إثبات أن النشر والوصول للتخزين يعملان. الشخص 3 يستبدله بالواجهة الحقيقية مع الإبقاء على `app.yaml`، ثم يشغّل `deploy_app.ps1`.

## 5. تجارب الأداء (Performance Evaluation)

**القيد:** Databricks Free Edition من نوع serverless، فلا يمكن تحديد عدد الـ workers مباشرة. أقرب إعداد متاح (والملف يسمح بهذا مع التوثيق) هو **تحديد درجة التوازي (parallelism)** عند n = 1 و2 و4 و8:

- تُكتب نسخة من البيانات فيها **n ملفات بالضبط** (`repartition(n)`).
- `spark.sql.files.maxPartitionBytes = 4GB`، فلا يُقسَم أي ملف، وكل مرحلة قراءة فيها n مهام.
- `spark.sql.shuffle.partitions = n`، فكل مرحلة shuffle فيها n مهام.
- النتيجة: في أي مرحلة لا يعمل أكثر من n مهام بالتوازي، وهذا يعادل n من الـ cores أو الـ workers.
- `spark.sql.adaptive.enabled` غير مسموح تغييره على serverless، ويُذكر هذا كقيد.

**التشغيل:**

```powershell
.\perf\run_benchmark.ps1 -Source <جدول_الـdataset> -Fraction 1.0 -Label final
```

هذا الأمر يشغّل job على Databricks فيه مهمتان:
1. `benchmark_job.py`: كل مهمة × كل n × 3 مرات، والأزمنة تُحفظ في الجدول `workspace.spark_project.perf_timings` وفي `results/perf/timings.csv`.
2. `analyze.py`: يحسب الوسيط (median) والمتوسط والانحراف المعياري، والـ Speedup = T₁/Tₙ، والـ Efficiency = Speedup/n، ثم يرسم `performance.png`.

بعدها تُنزَّل الملفات `timings.csv` و`summary.csv` و`performance.png` إلى مجلد `perf/`.

**المهام الحالية في السكربت:** `aggregation` (groupBy مع sum وavg وcount) و`kmeans` (MLlib، k=4). هذه مؤقتة، تُستبدل بمهمتين من مهام الشخص 2 بعد جاهزيتها، وذلك بتعديل القاموس `TASKS` في `benchmark_job.py`. المهام يجب أن تنتهي بـ action (مثل `write.format("noop")` أو `fit`) حتى يُقاس التنفيذ الفعلي.

### نتائج التشغيل الأول (12/12/2026)

Dataset: عينة 20% من `samples.tpch.lineitem`. ثلاث مرات لكل إعداد، والقيم بالثواني (الوسيط):

| المهمة | n=1 | n=2 | n=4 | n=8 | Speedup عند 8 | Efficiency عند 8 |
|---|---|---|---|---|---|---|
| kmeans | 28.03 | 16.30 | 10.04 | 7.98 | 3.51 | 0.44 |
| aggregation | 0.67 | 0.52 | 0.46 | 0.45 | 1.49 | 0.19 |

الرسم في `perf/performance.png`. مهمة KMeans تتوسع بشكل جيد لأنها كثيفة الحساب (10 تكرارات على البيانات). أما الـ aggregation فزمنها أقل من ثانية، فيطغى عليها overhead الجدولة وبدء المهام، ولذلك الـ speedup فيها ضعيف. هذه نتائج أولية فقط، والنهائية تكون على dataset المشروع.

### نتائج Online Retail II (14/12/2026)

الـ dataset هو [UCI Online Retail II](https://archive.ics.uci.edu/dataset/502/online+retail+ii): 1,067,371 صف و8 أعمدة، وحجم الـ CSV حوالي 90.5 MB، ويغطي معاملات متجر إلكتروني بين 2009 و2011. البيانات محفوظة في الجدول `workspace.spark_project.online_retail` وفي المجلد `uploads/online_retail_ii/`، ويعيد تحميلها السكربت `infra/load_dataset.py`.

المهمتان: `aggregation` (إيرادات وطلبات وزبائن شهرياً لكل دولة) و`kmeans` (على Quantity وPrice وRevenue، مع k=4). كل إعداد شُغّل 3 مرات، والقيم بالثواني (الوسيط):

| المهمة | n=1 | n=2 | n=4 | n=8 | Speedup عند 8 | Efficiency عند 8 |
|---|---|---|---|---|---|---|
| kmeans | 6.51 | 4.88 | 3.83 | 3.75 | 1.74 | 0.22 |
| aggregation | 1.36 | 0.93 | 0.82 | 0.83 | 1.63 | 0.20 |

الـ speedup يتوقف تقريباً بعد n=4، لأن حجم البيانات (مليون صف تقريباً) صغير نسبياً، فيصبح overhead الجدولة والـ shuffle هو المسيطر. هذا يُناقَش في التقرير، ويمكن المقارنة مع نتيجة TPC-H الأكبر حجماً التي وصل فيها الـ speedup إلى 3.5.

### النتائج النهائية: مهام الشخص 2 (19/12/2026)

استخدمنا الدالتين `kmeans_task` و`fpgrowth_task` من ملفي `spark/kmeans_job.py` و`spark/fpgrowth_job.py`، والإدخال هو `results/prepared_data` (779,425 صف). كل إعداد شُغّل 3 مرات، والقيم هي الوسيط بالثواني.

| المهمة | البيانات | n=1 | n=2 | n=4 | n=8 | Speedup عند 8 |
|---|---|---|---|---|---|---|
| kmeans | ×1 | 4.93 | 5.46 | 4.66 | 5.23 | 0.94 |
| fpgrowth | ×1 | 5.85 | 5.83 | 6.37 | 6.48 | 0.90 |
| kmeans | ×10 (7.8 مليون صف) | 5.96 | 5.73 | 5.25 | 6.35 | 0.94 |
| fpgrowth | ×10 (7.8 مليون صف) | 14.70 | 17.47 | 21.80 | 30.76 | 0.48 |

في تجربة ×10 كُبّرت البيانات بعشر نسخ، ولكل نسخة أرقام فواتير وزبائن مختلفة (الخيار `--scale 10`).

**التفسير** (لنقاش الـ scalability):
- المهمتان تجمّعان البيانات في بدايتهما. K-Means تعمل على جدول RFM فيه 5,878 زبوناً (و58,780 في تجربة ×10)، وFP-Growth تعمل على السلال (حوالي 37 ألف فاتورة). الحمل الحسابي الفعلي بعد التجميع صغير، فيطغى عليه زمن الجدولة وبدء الـ jobs، ولذلك لا يتحسن الزمن بزيادة n.
- مهمة FP-Growth تصبح أبطأ كلما زاد n. السبب أن Spark يبني شجرة FP مشروطة لكل partition، فزيادة الـ partitions تعني توزيع العناصر على أشجار أكثر، وshuffle أكبر للسلال (وهي مصفوفات). أي أن كلفة التنسيق والتواصل تنمو أسرع من الفائدة.
- بالمقارنة، المهام التي تعمل على الصفوف الخام مباشرة توسّعت بشكل أفضل. KMeans على صفوف TPC-H وصلت إلى 3.5× عند n=8، وKMeans على صفوف Online Retail وصلت إلى 1.74× (انظر الأقسام السابقة). الخلاصة: الـ scalability تعتمد على حجم العمل **بعد** التجميع، وليس على عدد الصفوف الأصلي.
- قيد مهم: هذه محاكاة للـ workers عبر درجة التوازي على serverless، وليست workers حقيقيين. كما أن تغيير `spark.sql.adaptive.enabled` غير مسموح على serverless.

## 6. ما بقي

- [x] تجهيز dataset مقترح (Online Retail II) وتشغيل التجارب عليه. يحتاج تأكيد الفريق.
- [ ] استبدال المهمتين المؤقتتين بمهام الشخص 2.
- [x] إضافة الزملاء للـ workspace (13/12/2026)، مع صلاحية CAN_MANAGE على مجلد `spark_project` وعلى التطبيق.
- [ ] (اختياري) cluster حقيقي بعدد workers ثابت، عبر بطاقة Debit لـ GCP (المشروع `spark-cloud-80044` موجود) أو رصيد من الدكتور.
