# Databricks notebook source
from pyspark.sql import functions as F

w = spark.table("workspace.default.gold_ofi_windows")

res = (w.groupBy("symbol", "window")
        .agg(F.count("*").alias("n"),
             F.round(F.corr("ofi_sum", "dmid_w"), 3).alias("corr"),
             (F.covar_samp("ofi_sum", "dmid_w") / F.var_samp("ofi_sum")).alias("slope"))
        .withColumn("r2", F.round(F.col("corr") * F.col("corr"), 4))
        .withColumn("cents_per_1000_shares", F.round(F.col("slope") * 100000, 4))
        .drop("slope"))

spark.sql("DROP TABLE IF EXISTS workspace.default.model_uc1_ols")
res.write.saveAsTable("workspace.default.model_uc1_ols")

(spark.table("workspace.default.model_uc1_ols")
      .orderBy("symbol", "window")
      .show(20, truncate=False))

# COMMAND ----------

from pyspark.sql import functions as F, Window

t = spark.table("workspace.default.gold_trades").filter("dir != 0")

# time-ordered split per symbol: first 70% of trades = train, last 30% = test
w = Window.partitionBy("symbol").orderBy("trade_ts")
t = (t.withColumn("pr", F.percent_rank().over(w))
      .withColumn("split", F.when(F.col("pr") < 0.7, "train").otherwise("test"))
      .withColumn("eval_ok", F.col("prev_dir").isNotNull() & (F.col("prev_dir") != 0)))

spark.sql("DROP TABLE IF EXISTS workspace.default.model_uc2_data")
t.write.saveAsTable("workspace.default.model_uc2_data")

# the majority direction in the training part, per symbol
maj = (t.filter("split = 'train'").groupBy("symbol")
        .agg(F.when(F.avg((F.col("dir") > 0).cast("int")) >= 0.5, 1.0).otherwise(-1.0).alias("maj_dir")))

test = (t.filter("split = 'test' AND eval_ok").join(maj, "symbol")
          .withColumn("pred_majority", F.col("maj_dir"))
          .withColumn("pred_same_as_last", F.col("prev_dir"))
          .withColumn("pred_ofi_sign",
                      F.when(F.col("ofi_1s") != 0, F.signum("ofi_1s")).otherwise(F.col("maj_dir"))))

def acc(c):
    return F.round(F.avg((F.col(c) == F.col("dir")).cast("int")), 3)

(test.groupBy("symbol")
     .agg(F.count("*").alias("n_test"),
          F.round(F.avg((F.col("dir") > 0).cast("int")), 3).alias("share_buys"),
          acc("pred_majority").alias("majority"),
          acc("pred_same_as_last").alias("same_as_last"),
          acc("pred_ofi_sign").alias("ofi_sign"))
     .orderBy("symbol").show())

# COMMAND ----------

import numpy as np, pandas as pd, mlflow
from sklearn.linear_model import LogisticRegression
from sklearn.preprocessing import StandardScaler
from sklearn.pipeline import make_pipeline
from sklearn.metrics import roc_auc_score, accuracy_score, balanced_accuracy_score

pdf = spark.table("workspace.default.model_uc2_data").filter("eval_ok").toPandas()
pdf["y"] = (pdf["dir"] > 0).astype(int)

sets = {
    "A_last_trade": ["prev_dir"],
    "B_order_flow": ["ofi_gap10", "ofi_gap500", "depth_imb", "spread_before"],
    "C_both":       ["prev_dir", "ofi_gap10", "ofi_gap500", "depth_imb", "spread_before"],
}

rows = []
for sym in sorted(pdf["symbol"].unique()):
    d = pdf[pdf["symbol"] == sym]
    tr, te = d[d["split"] == "train"], d[d["split"] == "test"]
    base_last = accuracy_score(te["y"], (te["prev_dir"] > 0).astype(int))
    base_major = max(te["y"].mean(), 1 - te["y"].mean()) if tr["y"].mean() >= 0.5 else None
    major_pred = int(tr["y"].mean() >= 0.5)
    base_major = accuracy_score(te["y"], np.full(len(te), major_pred))
    for name, cols in sets.items():
        Xtr, Xte = tr[cols].astype(float).fillna(0), te[cols].astype(float).fillna(0)
        try:
            model = make_pipeline(StandardScaler(), LogisticRegression(max_iter=1000))
            model.fit(Xtr, tr["y"])
            p = model.predict_proba(Xte)[:, 1]
            pred = (p >= 0.5).astype(int)
            auc = roc_auc_score(te["y"], p)
            acc = accuracy_score(te["y"], pred)
            bal = balanced_accuracy_score(te["y"], pred)
        except ValueError:
            auc = acc = bal = np.nan
        with mlflow.start_run(run_name=f"uc2_logreg_{sym}_{name}"):
            mlflow.log_params({"symbol": sym, "features": name, "model": "logistic_regression"})
            mlflow.log_metrics({"auc": float(auc), "accuracy": float(acc),
                                "balanced_accuracy": float(bal), "n_test": len(te)})
        rows.append({"symbol": sym, "features": name, "n_test": len(te),
                     "auc": auc, "acc": acc, "bal_acc": bal,
                     "base_last": base_last, "base_major": base_major})

res = pd.DataFrame(rows).round(3)
print(res.to_string(index=False))

# COMMAND ----------

from sklearn.ensemble import HistGradientBoostingClassifier

rows = []
for sym in sorted(pdf["symbol"].unique()):
    d = pdf[pdf["symbol"] == sym]
    tr, te = d[d["split"] == "train"], d[d["split"] == "test"]
    for name, cols in sets.items():
        Xtr, Xte = tr[cols].astype(float).fillna(0), te[cols].astype(float).fillna(0)
        try:
            model = HistGradientBoostingClassifier(max_iter=200, learning_rate=0.05,
                                                   max_depth=4, random_state=42)
            model.fit(Xtr, tr["y"])
            p = model.predict_proba(Xte)[:, 1]
            pred = (p >= 0.5).astype(int)
            auc = roc_auc_score(te["y"], p)
            acc = accuracy_score(te["y"], pred)
            bal = balanced_accuracy_score(te["y"], pred)
        except ValueError:
            auc = acc = bal = np.nan
        with mlflow.start_run(run_name=f"uc2_gboost_{sym}_{name}"):
            mlflow.log_params({"symbol": sym, "features": name, "model": "hist_gradient_boosting",
                               "max_iter": 200, "learning_rate": 0.05, "max_depth": 4})
            mlflow.log_metrics({"auc": float(auc), "accuracy": float(acc),
                                "balanced_accuracy": float(bal), "n_test": len(te)})
        rows.append({"symbol": sym, "features": name, "auc": auc, "acc": acc, "bal_acc": bal})

gb = pd.DataFrame(rows)
comp = (res.merge(gb, on=["symbol", "features"], suffixes=("_lr", "_gb"))
           [["symbol", "features", "n_test", "base_last", "auc_lr", "auc_gb", "acc_lr", "acc_gb"]]
           .round(3))
print(comp.to_string(index=False))

spark.sql("DROP TABLE IF EXISTS workspace.default.model_uc2_results")
spark.createDataFrame(comp).write.saveAsTable("workspace.default.model_uc2_results")

# COMMAND ----------

leak_sets = {
    "ofi_1s (ends at trade)":         ["ofi_1s"],
    "ofi_100ms (ends at trade)":      ["ofi_100ms"],
    "ofi_1ms (ends at trade)":        ["ofi_1ms"],
    "ofi_gap10 (stops 10 ms early)":  ["ofi_gap10"],
    "ofi_gap500 (stops 500 ms early)": ["ofi_gap500"],
}

rows = []
for sym in ["SPY", "QQQ", "IWM"]:
    d = pdf[pdf["symbol"] == sym]
    tr, te = d[d["split"] == "train"], d[d["split"] == "test"]
    for name, cols in leak_sets.items():
        model = make_pipeline(StandardScaler(), LogisticRegression(max_iter=1000))
        model.fit(tr[cols].astype(float).fillna(0), tr["y"])
        p = model.predict_proba(te[cols].astype(float).fillna(0))[:, 1]
        rows.append({"symbol": sym, "feature": name,
                     "auc": roc_auc_score(te["y"], p),
                     "acc": accuracy_score(te["y"], (p >= 0.5).astype(int))})

print(pd.DataFrame(rows).round(3).to_string(index=False))