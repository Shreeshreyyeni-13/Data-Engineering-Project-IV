from pyspark import pipelines as dp


from pyspark.sql import functions as F



@dp.materialized_view(name="gold_churn_summary")
def gold_churn_summary():


    subscribers = dp.read("silver_subscribers")
    plans = dp.read("silver_plans")


    df = subscribers.join(
        plans.select(
            "plan_id",
            "plan_name",
            "plan_type"
        ),
        on="plan_id",
        how="left"
    )


    df = (
        df
        .withColumn(
            "is_churned",
            F.col("subscriber_status") == "CHURNED"
        )
        .withColumn(
            "plan_name",
            F.coalesce(F.col("plan_name"), F.lit("Unknown"))
        )
        .withColumn(
            "plan_type",
            F.coalesce(F.col("plan_type"), F.lit("UNKNOWN"))
        )
    )


    result = (
        df
        .groupBy(
            "region",
            "plan_type",
            "plan_name"
        )
        .agg(
            F.count("subscriber_id").alias("total_subscribers"),
            F.sum(
                F.when(F.col("is_churned"), 0).otherwise(1)
            ).alias("active_subscribers"),
            F.sum(
                F.when(F.col("is_churned"), 1).otherwise(0)
            ).alias("churned_subscribers"),
            F.sum(
                F.when(
                    F.col("is_churned") &
                    (F.col("churn_reason") == "PRICE"),
                    1
                ).otherwise(0)
            ).alias("churned_by_price"),
            F.sum(
                F.when(
                    F.col("is_churned") &
                    (F.col("churn_reason") == "NETWORK_QUALITY"),
                    1
                ).otherwise(0)
            ).alias("churned_by_network"),
            F.sum(
                F.when(
                    F.col("is_churned") &
                    (F.col("churn_reason") == "COMPETITOR_OFFER"),
                    1
                ).otherwise(0)
            ).alias("churned_by_competitor"),
            F.sum(
                F.when(
                    F.col("is_churned") &
                    (F.col("churn_reason") == "POOR_SERVICE"),
                    1
                ).otherwise(0)
            ).alias("churned_by_service"),
            F.sum(
                F.when(
                    F.col("is_churned") &
                    (F.col("churn_reason") == "RELOCATION"),
                    1
                ).otherwise(0)
            ).alias("churned_by_relocation")
        )
        .withColumn(
            "churn_rate_percentage",
            F.when(
                F.col("total_subscribers") > 0,
                F.round(
                    F.col("churned_subscribers") /
                    F.col("total_subscribers") * 100,
                    2
                )
            ).otherwise(0)
        )
    )


    return result



@dp.materialized_view(name="gold_usage_summary")
def gold_usage_summary():


    usage = dp.read("silver_usage")
    subscribers = dp.read("silver_subscribers")
    plans = dp.read("silver_plans")


    df = (
        usage
        .join(
            subscribers.select(
                "subscriber_id",
                "region",
                "plan_id"
            ),
            on="subscriber_id",
            how="left"
        )
        .join(
            plans.select(
                "plan_id",
                "plan_type"
            ),
            on="plan_id",
            how="left"
        )
    )


    df = (
        df
        .withColumn(
            "region",
            F.coalesce(F.col("region"), F.lit("Unknown"))
        )
        .withColumn(
            "plan_type",
            F.coalesce(F.col("plan_type"), F.lit("UNKNOWN"))
        )
    )


    result = (
        df
        .groupBy(
            "usage_month",
            "region",
            "plan_type"
        )
        .agg(
            F.countDistinct("subscriber_id").alias("usage_subscribers"),
            F.round(
                F.sum("data_used_gb"), 2
            ).alias("total_data_gb"),
            F.sum("voice_minutes").alias("total_voice_minutes"),
            F.sum("sms_count").alias("total_sms"),
            F.sum("dropped_calls").alias("total_dropped_calls"),
            F.round(
                F.sum("bill_amount"), 2
            ).alias("total_revenue")
        )
        .withColumn(
            "avg_revenue_per_subscriber",
            F.when(
                F.col("usage_subscribers") > 0,
                F.round(
                    F.col("total_revenue") /
                    F.col("usage_subscribers"),
                    2
                )
            ).otherwise(0)
        )
        .withColumn(
            "avg_data_gb_per_subscriber",
            F.when(
                F.col("usage_subscribers") > 0,
                F.round(
                    F.col("total_data_gb") /
                    F.col("usage_subscribers"),
                    2
                )
            ).otherwise(0)
        )
    )


    return result



@dp.materialized_view(name="gold_ticket_summary")
def gold_ticket_summary():


    tickets = dp.read("silver_tickets")
    subscribers = dp.read("silver_subscribers")


    df = tickets.join(
        subscribers.select(
            "subscriber_id",
            "region"
        ),
        on="subscriber_id",
        how="left"
    )


    df = (
        df
        .withColumn(
            "created_month",
            F.trunc("created_date", "month")
        )
        .withColumn(
            "region",
            F.coalesce(F.col("region"), F.lit("Unknown"))
        )
    )


    status = F.col("ticket_status")


    result = (
        df
        .groupBy(
            "created_month",
            "region",
            "category"
        )
        .agg(
            F.count("ticket_id").alias("total_tickets"),
            F.countDistinct("subscriber_id").alias("subscribers_with_tickets"),
            F.sum(
                F.when(status == "RESOLVED", 1).otherwise(0)
            ).alias("resolved_tickets"),
            F.sum(
                F.when(status == "OPEN", 1).otherwise(0)
            ).alias("open_tickets"),
            F.sum(
                F.when(status == "ESCALATED", 1).otherwise(0)
            ).alias("escalated_tickets"),
            F.sum(
                F.when(F.col("priority") == "HIGH", 1).otherwise(0)
            ).alias("high_priority_tickets"),
            F.round(
                F.sum("resolution_hours"), 2
            ).alias("total_resolution_hours")
        )
        .withColumn(
            "avg_resolution_hours",
            F.when(
                F.col("resolved_tickets") > 0,
                F.round(
                    F.col("total_resolution_hours") /
                    F.col("resolved_tickets"),
                    2
                )
            ).otherwise(0)
        )
    )


    return result



@dp.materialized_view(name="gold_churn_drivers")
def gold_churn_drivers():


    subscribers = dp.read("silver_subscribers")
    plans = dp.read("silver_plans")
    usage = dp.read("silver_usage")
    tickets = dp.read("silver_tickets")


    usage_per_subscriber = (
        usage
        .groupBy("subscriber_id")
        .agg(
            F.avg("dropped_calls").alias("avg_dropped_calls"),
            F.avg("bill_amount").alias("avg_monthly_bill")
        )
    )


    tickets_per_subscriber = (
        tickets
        .groupBy("subscriber_id")
        .agg(
            F.count("ticket_id").alias("ticket_count"),
            F.sum(
                F.when(
                    F.col("ticket_status").isin("OPEN", "ESCALATED"),
                    1
                ).otherwise(0)
            ).alias("unresolved_tickets")
        )
    )


    df = (
        subscribers
        .join(
            plans.select("plan_id", "plan_type"),
            on="plan_id",
            how="left"
        )
        .join(usage_per_subscriber, on="subscriber_id", how="left")
        .join(tickets_per_subscriber, on="subscriber_id", how="left")
        .withColumn(
            "ticket_count",
            F.coalesce(F.col("ticket_count"), F.lit(0))
        )
        .withColumn(
            "unresolved_tickets",
            F.coalesce(F.col("unresolved_tickets"), F.lit(0))
        )
        .withColumn(
            "ticket_band",
            F.when(F.col("ticket_count") == 0, "NO_TICKETS")
            .when(F.col("ticket_count") <= 2, "1_TO_2_TICKETS")
            .otherwise("3_OR_MORE_TICKETS")
        )
        .withColumn(
            "network_band",
            F.when(F.col("avg_dropped_calls").isNull(), "NO_USAGE")
            .when(F.col("avg_dropped_calls") <= 2, "GOOD")
            .when(F.col("avg_dropped_calls") <= 4, "FAIR")
            .otherwise("POOR")
        )
        .withColumn(
            "is_churned",
            F.col("subscriber_status") == "CHURNED"
        )
        .withColumn(
            "plan_type",
            F.coalesce(F.col("plan_type"), F.lit("UNKNOWN"))
        )
    )


    result = (
        df
        .groupBy(
            "plan_type",
            "ticket_band",
            "network_band"
        )
        .agg(
            F.count("subscriber_id").alias("total_subscribers"),
            F.sum(
                F.when(F.col("is_churned"), 1).otherwise(0)
            ).alias("churned_subscribers"),
            F.sum("unresolved_tickets").alias("unresolved_tickets"),
            F.round(
                F.avg("avg_monthly_bill"), 2
            ).alias("avg_monthly_bill")
        )
        .withColumn(
            "churn_rate_percentage",
            F.when(
                F.col("total_subscribers") > 0,
                F.round(
                    F.col("churned_subscribers") /
                    F.col("total_subscribers") * 100,
                    2
                )
            ).otherwise(0)
        )
    )


    return result
