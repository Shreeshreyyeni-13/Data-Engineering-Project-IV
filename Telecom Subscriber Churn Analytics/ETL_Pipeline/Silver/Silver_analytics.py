from pyspark import pipelines as dp


from pyspark.sql import functions as F
from pyspark.sql.window import Window




def clean_text(df, columns):


    for column_name in columns:


        df = df.withColumn(
            column_name,
            F.trim(F.col(column_name))
        )


    return df




def to_date_safe(df, column_name, date_format):


    return df.withColumn(
        column_name,
        F.expr(
            f"try_to_timestamp({column_name}, '{date_format}')"
        ).cast("date")
    )




def to_timestamp_safe(df, column_name, timestamp_format):


    return df.withColumn(
        column_name,
        F.expr(
            f"try_to_timestamp({column_name}, '{timestamp_format}')"
        )
    )




def to_number_safe(df, column_name, data_type):


    return df.withColumn(
        column_name,
        F.expr(
            f"try_cast({column_name} AS {data_type})"
        )
    )




def add_validation(df, rules):


    rejection_reasons = [
        F.when(
            ~F.coalesce(condition, F.lit(False)),
            F.lit(reason)
        )
        for condition, reason in rules
    ]


    df = (
        df
        .withColumn(
            "validation_reason",
            F.concat_ws("; ", *rejection_reasons)
        )
        .withColumn(
            "record_status",
            F.when(
                F.col("validation_reason") == "",
                F.lit("VALID")
            ).otherwise(F.lit("REJECTED"))
        )
    )


    return df




def add_duplicate_rule(df, key_column):


    duplicate_window = (
        Window
        .partitionBy(key_column)
    )


    return df.withColumn(
        "duplicate_count",
        F.count("*").over(duplicate_window)
    )




def add_rejection_metadata(df):


    return (
        df
        .withColumn(
            "rejected_timestamp",
            F.current_timestamp()
        )
    )



@dp.materialized_view(name="silver_plans_validated")
def silver_plans_validated():


    df = dp.read("bronze_plans")


    df = clean_text(
        df,
        [
            "plan_id",
            "plan_name",
            "plan_type"
        ]
    )


    df = (
        df
        .withColumn("plan_name", F.initcap("plan_name"))
        .withColumn("plan_type", F.upper("plan_type"))
    )


    df = to_number_safe(df, "monthly_fee", "double")
    df = to_number_safe(df, "data_limit_gb", "double")
    df = to_number_safe(df, "voice_limit_minutes", "long")
    df = to_number_safe(df, "contract_months", "int")


    df = add_duplicate_rule(df, "plan_id")


    rules = [
        (
            F.col("plan_id").isNotNull() &
            (F.col("plan_id") != ""),
            "MISSING_PLAN_ID"
        ),
        (
            F.col("plan_name").isNotNull() &
            (F.col("plan_name") != ""),
            "MISSING_PLAN_NAME"
        ),
        (
            F.col("monthly_fee").isNotNull() &
            (F.col("monthly_fee") >= 0),
            "INVALID_MONTHLY_FEE"
        ),
        (
            F.col("data_limit_gb").isNotNull() &
            (F.col("data_limit_gb") >= 0),
            "INVALID_DATA_LIMIT"
        ),
        (
            F.col("contract_months").isNotNull() &
            (F.col("contract_months") >= 0),
            "INVALID_CONTRACT_MONTHS"
        ),
        (
            F.col("duplicate_count") == 1,
            "DUPLICATE_PLAN_ID"
        )
    ]


    return add_validation(df, rules)



@dp.materialized_view(name="silver_plans")
def silver_plans():


    return (
        dp.read("silver_plans_validated")
        .filter(F.col("record_status") == "VALID")
        .drop(
            "record_status",
            "validation_reason",
            "duplicate_count"
        )
    )



@dp.materialized_view(name="silver_plans_rejected")
def silver_plans_rejected():


    df = (
        dp.read("silver_plans_validated")
        .filter(F.col("record_status") == "REJECTED")
    )


    return add_rejection_metadata(df)



@dp.materialized_view(name="silver_subscribers_validated")
def silver_subscribers_validated():


    df = dp.read("bronze_subscribers")


    df = clean_text(
        df,
        [
            "subscriber_id",
            "subscriber_name",
            "gender",
            "region",
            "plan_id",
            "subscriber_status",
            "churn_reason"
        ]
    )


    df = (
        df
        .withColumn("subscriber_name", F.initcap("subscriber_name"))
        .withColumn("gender", F.upper("gender"))
        .withColumn("region", F.initcap("region"))
        .withColumn("subscriber_status", F.upper("subscriber_status"))
        .withColumn("churn_reason", F.upper("churn_reason"))
    )


    df = to_date_safe(df, "activation_date", "yyyy-MM-dd")
    df = to_date_safe(df, "churn_date", "yyyy-MM-dd")


    df = add_duplicate_rule(df, "subscriber_id")


    rules = [
        (
            F.col("subscriber_id").isNotNull() &
            (F.col("subscriber_id") != ""),
            "MISSING_SUBSCRIBER_ID"
        ),
        (
            F.col("subscriber_name").isNotNull() &
            (F.col("subscriber_name") != ""),
            "MISSING_SUBSCRIBER_NAME"
        ),
        (
            F.col("plan_id").isNotNull() &
            (F.col("plan_id") != ""),
            "MISSING_PLAN_ID"
        ),
        (
            F.col("activation_date").isNotNull(),
            "INVALID_ACTIVATION_DATE"
        ),
        (
            F.coalesce(
                F.col("churn_date") >= F.col("activation_date"),
                F.lit(True)
            ),
            "INVALID_CHURN_DATE"
        ),
        (
            F.col("duplicate_count") == 1,
            "DUPLICATE_SUBSCRIBER_ID"
        )
    ]


    return add_validation(df, rules)



@dp.materialized_view(name="silver_subscribers")
def silver_subscribers():


    return (
        dp.read("silver_subscribers_validated")
        .filter(F.col("record_status") == "VALID")
        .drop(
            "record_status",
            "validation_reason",
            "duplicate_count"
        )
    )



@dp.materialized_view(name="silver_subscribers_rejected")
def silver_subscribers_rejected():


    df = (
        dp.read("silver_subscribers_validated")
        .filter(F.col("record_status") == "REJECTED")
    )


    return add_rejection_metadata(df)



@dp.materialized_view(name="silver_usage_validated")
def silver_usage_validated():


    df = dp.read("bronze_usage")


    df = clean_text(
        df,
        [
            "usage_id",
            "subscriber_id"
        ]
    )


    df = to_date_safe(df, "usage_month", "yyyy-MM-dd")


    df = to_number_safe(df, "data_used_gb", "double")
    df = to_number_safe(df, "voice_minutes", "long")
    df = to_number_safe(df, "sms_count", "long")
    df = to_number_safe(df, "dropped_calls", "long")
    df = to_number_safe(df, "bill_amount", "double")


    df = add_duplicate_rule(df, "usage_id")


    rules = [
        (
            F.col("usage_id").isNotNull() &
            (F.col("usage_id") != ""),
            "MISSING_USAGE_ID"
        ),
        (
            F.col("subscriber_id").isNotNull() &
            (F.col("subscriber_id") != ""),
            "MISSING_SUBSCRIBER_ID"
        ),
        (
            F.col("usage_month").isNotNull(),
            "INVALID_USAGE_MONTH"
        ),
        (
            F.col("data_used_gb").isNotNull() &
            (F.col("data_used_gb") >= 0),
            "INVALID_DATA_USED"
        ),
        (
            F.col("voice_minutes").isNotNull() &
            (F.col("voice_minutes") >= 0),
            "INVALID_VOICE_MINUTES"
        ),
        (
            F.col("bill_amount").isNotNull() &
            (F.col("bill_amount") >= 0),
            "INVALID_BILL_AMOUNT"
        ),
        (
            F.col("duplicate_count") == 1,
            "DUPLICATE_USAGE_ID"
        )
    ]


    return add_validation(df, rules)



@dp.materialized_view(name="silver_usage")
def silver_usage():


    return (
        dp.read("silver_usage_validated")
        .filter(F.col("record_status") == "VALID")
        .drop(
            "record_status",
            "validation_reason",
            "duplicate_count"
        )
    )



@dp.materialized_view(name="silver_usage_rejected")
def silver_usage_rejected():


    df = (
        dp.read("silver_usage_validated")
        .filter(F.col("record_status") == "REJECTED")
    )


    return add_rejection_metadata(df)



@dp.materialized_view(name="silver_tickets_validated")
def silver_tickets_validated():


    df = dp.read("bronze_tickets")


    df = clean_text(
        df,
        [
            "ticket_id",
            "subscriber_id",
            "category",
            "priority",
            "ticket_status"
        ]
    )


    df = (
        df
        .withColumn("category", F.upper("category"))
        .withColumn("priority", F.upper("priority"))
        .withColumn("ticket_status", F.upper("ticket_status"))
    )


    df = to_date_safe(df, "created_date", "yyyy-MM-dd")
    df = to_number_safe(df, "resolution_hours", "double")


    df = add_duplicate_rule(df, "ticket_id")


    rules = [
        (
            F.col("ticket_id").isNotNull() &
            (F.col("ticket_id") != ""),
            "MISSING_TICKET_ID"
        ),
        (
            F.col("subscriber_id").isNotNull() &
            (F.col("subscriber_id") != ""),
            "MISSING_SUBSCRIBER_ID"
        ),
        (
            F.col("created_date").isNotNull(),
            "INVALID_CREATED_DATE"
        ),
        (
            (
                (F.col("ticket_status") == "RESOLVED") &
                F.col("resolution_hours").isNotNull() &
                (F.col("resolution_hours") >= 0)
            ) |
            (
                F.col("ticket_status").isin("OPEN", "ESCALATED") &
                F.col("resolution_hours").isNull()
            ),
            "TICKET_STATUS_MISMATCH"
        ),
        (
            F.col("duplicate_count") == 1,
            "DUPLICATE_TICKET_ID"
        )
    ]


    return add_validation(df, rules)



@dp.materialized_view(name="silver_tickets")
def silver_tickets():


    return (
        dp.read("silver_tickets_validated")
        .filter(F.col("record_status") == "VALID")
        .drop(
            "record_status",
            "validation_reason",
            "duplicate_count"
        )
    )



@dp.materialized_view(name="silver_tickets_rejected")
def silver_tickets_rejected():


    df = (
        dp.read("silver_tickets_validated")
        .filter(F.col("record_status") == "REJECTED")
    )


    return add_rejection_metadata(df)
