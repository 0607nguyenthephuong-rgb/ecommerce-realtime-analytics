"""Sparse, decayed profile projections from immutable daily statistics."""
import math

from pyspark.sql import Window, functions as F


def affinity_frames(category_daily, brand_daily, sessions, cutoff, config):
    settings = config["profile"]
    lam = math.log(2) / (settings["half_life_days"] * 86400)
    start = F.date_sub(F.to_date(F.lit(cutoff.isoformat())), settings["history_days"] - 1)
    decay = F.exp(-F.lit(lam) * (F.lit(int(cutoff.timestamp())) - F.to_timestamp("session_day").cast("long")))
    final = sessions.filter(F.col("is_final") & (F.col("session_day") >= start))
    evidence = final.withColumn("w", F.exp(-F.lit(lam) *
        (F.lit(int(cutoff.timestamp())) - F.col("last_event_time").cast("long")))).groupBy("user_id").agg(
            F.sum("w").alias("evidence"), F.sum(F.col("w") * F.col("w")).alias("evidence_sq"))
    evidence = evidence.withColumn("confidence", F.col("evidence") /
        (F.col("evidence") + F.lit(settings["confidence_prior_sessions"])))

    def dimension(daily, key, mass_col):
        weighted = daily.filter(F.col("session_day") >= start).withColumn("mass", F.col(mass_col) * decay)
        aggregate = weighted.groupBy("user_id", key).agg(
            F.sum("mass").alias("mass"), F.sum("session_support").alias("support"))
        totals = Window.partitionBy("user_id")
        aggregate = aggregate.withColumn("affinity", F.col("mass") / F.sum("mass").over(totals))
        prior = aggregate.groupBy(key).agg(F.sum("mass").alias("prior_mass"))
        population = prior.agg(F.sum("prior_mass").alias("population_mass"))
        aggregate = aggregate.join(prior, key).crossJoin(population).join(
            evidence.select("user_id", "confidence"), "user_id")
        return aggregate.withColumn("shrunk_affinity", F.col("confidence") * F.col("affinity") +
            (F.lit(1.0) - F.col("confidence")) * F.col("prior_mass") / F.col("population_mass")).select(
            "user_id", F.col(key).cast("string").alias("dimension_key"),
            "mass", "support", "affinity", "shrunk_affinity")

    return (evidence, dimension(category_daily, "category_id", "category_mass"),
            dimension(brand_daily, "brand", "brand_mass"))


def price_frame(items, purchase_events, final_sessions, cutoff, config):
    """One price observation per positive item/session and purchase item/session."""
    settings = config["profile"]
    lam = math.log(2) / (settings["half_life_days"] * 86400)
    start = F.date_sub(F.to_date(F.lit(cutoff.isoformat())), settings["history_days"] - 1)
    final = final_sessions.filter(F.col("session_day") >= start).select(
        "session_key", "session_day", "last_event_time")
    browse = items.filter((F.col("max_positive_weight") > 0) &
        F.col("category_id").isNotNull() & (F.col("observed_unit_price") >= 0)).select(
            "session_key", "user_id", "product_id", "category_id", "observed_unit_price"
        ).withColumn("channel", F.lit("browse"))
    latest = Window.partitionBy("session_key", "product_id").orderBy(
        F.desc("event_time"), F.desc("event_id"))
    purchase = purchase_events.filter(F.col("category_id").isNotNull() &
        (F.col("observed_unit_price") >= 0)).withColumn("rn", F.row_number().over(latest)).filter("rn=1").select(
            "session_key", "user_id", "product_id", "category_id", "observed_unit_price"
        ).withColumn("channel", F.lit("purchase"))
    observations = browse.unionByName(purchase).join(final, "session_key")
    support = Window.partitionBy("session_key", "channel")
    observations = observations.withColumn("x", F.log1p("observed_unit_price")).withColumn(
        "w", F.exp(-F.lit(lam) * (F.lit(int(cutoff.timestamp())) -
            F.col("last_event_time").cast("long"))) / F.count("product_id").over(support))
    return observations.groupBy("user_id", "category_id", "channel").agg(
        F.sum("w").alias("sum_w"), F.sum(F.col("w") * F.col("x")).alias("sum_wx"),
        F.sum(F.col("w") * F.col("x") * F.col("x")).alias("sum_wx2"),
        F.count("product_id").alias("support"))
