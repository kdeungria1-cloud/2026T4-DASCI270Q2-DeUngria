import dagster as dg


@dg.schedule(
    cron_schedule="0 1 * * *",
    execution_timezone="Asia/Manila",
    target="*",
)
def daily_sales_schedule(
    context: dg.ScheduleEvaluationContext,
) -> dg.RunRequest | dg.SkipReason:
    # Chosen as a daily schedule because the assignment asks for a daily reporting pipeline.
    return dg.RunRequest()