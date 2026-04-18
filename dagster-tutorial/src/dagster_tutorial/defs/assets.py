import dagster as dg
import pandas as pd

from .resources import SalesIOResource


@dg.asset(group_name="sales_reporting")
def raw_sales(
    context: dg.AssetExecutionContext,
    sales_io: SalesIOResource,
) -> pd.DataFrame:
    """Read the raw transactional sales CSV."""
    df = sales_io.read_sales_csv()
    context.log.info("Loaded %s raw rows", len(df))
    return df


@dg.asset(group_name="sales_reporting")
def clean_sales(
    context: dg.AssetExecutionContext,
    raw_sales: pd.DataFrame,
    sales_io: SalesIOResource,
) -> pd.DataFrame:
    """Remove duplicates, handle missing and invalid values, and derive sales_amount."""
    df = raw_sales.copy()

    df["order_date"] = pd.to_datetime(df["order_date"], errors="coerce")
    df["quantity"] = pd.to_numeric(df["quantity"], errors="coerce")
    df["unit_price"] = pd.to_numeric(df["unit_price"], errors="coerce")
    df["region"] = df["region"].astype("string").str.strip()

    df = df.drop_duplicates(subset=["order_id"], keep="first")
    df = df.dropna(
        subset=[
            "order_id",
            "order_date",
            "region",
            "customer_id",
            "product_id",
            "quantity",
            "unit_price",
        ]
    )
    df = df[(df["quantity"] > 0) & (df["unit_price"] > 0)]

    df["sales_amount"] = df["quantity"] * df["unit_price"]

    sales_io.write_dataframe(df, "clean_sales.csv")
    context.log.info("Prepared %s clean rows", len(df))
    return df


@dg.asset(group_name="sales_reporting")
def sales_by_region(
    context: dg.AssetExecutionContext,
    clean_sales: pd.DataFrame,
    sales_io: SalesIOResource,
) -> pd.DataFrame:
    """Aggregate clean sales data by region."""
    summary = (
        clean_sales.groupby("region", as_index=False)
        .agg(
            total_sales=("sales_amount", "sum"),
            total_orders=("order_id", "nunique"),
        )
        .sort_values("total_sales", ascending=False)
        .reset_index(drop=True)
    )

    sales_io.write_dataframe(summary, "sales_by_region.csv")
    context.log.info("Built %s regional summary rows", len(summary))
    return summary


@dg.asset(group_name="sales_reporting")
def daily_metrics(
    context: dg.AssetExecutionContext,
    clean_sales: pd.DataFrame,
    sales_by_region: pd.DataFrame,
    sales_io: SalesIOResource,
) -> pd.DataFrame:
    """Produce one-row daily KPI output."""
    top_region = None if sales_by_region.empty else sales_by_region.iloc[0]["region"]

    business_date = None
    if not clean_sales.empty:
        business_date = clean_sales["order_date"].dt.date.min().isoformat()

    metrics = pd.DataFrame(
        [
            {
                "business_date": business_date,
                "total_sales": round(float(clean_sales["sales_amount"].sum()), 2),
                "total_orders": int(clean_sales["order_id"].nunique()),
                "unique_customers": int(clean_sales["customer_id"].nunique()),
                "top_region_by_sales": top_region,
            }
        ]
    )

    sales_io.write_dataframe(metrics, "daily_metrics.csv")
    context.log.info("Built daily metrics")
    return metrics


@dg.asset_check(asset=clean_sales)
def clean_sales_quality_check(clean_sales: pd.DataFrame) -> dg.AssetCheckResult:
    null_cells = int(
        clean_sales[
            [
                "order_id",
                "order_date",
                "region",
                "customer_id",
                "product_id",
                "quantity",
                "unit_price",
                "sales_amount",
            ]
        ]
        .isna()
        .sum()
        .sum()
    )
    duplicate_orders = int(clean_sales["order_id"].duplicated().sum())
    invalid_quantity_rows = int((clean_sales["quantity"] <= 0).sum())
    invalid_price_rows = int((clean_sales["unit_price"] <= 0).sum())
    invalid_sales_amount_rows = int((clean_sales["sales_amount"] <= 0).sum())

    passed = all(
        [
            len(clean_sales) > 0,
            null_cells == 0,
            duplicate_orders == 0,
            invalid_quantity_rows == 0,
            invalid_price_rows == 0,
            invalid_sales_amount_rows == 0,
        ]
    )

    return dg.AssetCheckResult(
        passed=passed,
        metadata={
            "row_count": int(len(clean_sales)),
            "null_cells": null_cells,
            "duplicate_order_ids": duplicate_orders,
            "invalid_quantity_rows": invalid_quantity_rows,
            "invalid_price_rows": invalid_price_rows,
            "invalid_sales_amount_rows": invalid_sales_amount_rows,
        },
    )


@dg.asset_check(asset=daily_metrics)
def daily_metrics_business_rule_check(
    daily_metrics: pd.DataFrame,
) -> dg.AssetCheckResult:
    if daily_metrics.empty:
        return dg.AssetCheckResult(
            passed=False,
            metadata={"reason": "daily_metrics is empty"},
        )

    row = daily_metrics.iloc[0]
    total_sales = float(row["total_sales"])
    total_orders = int(row["total_orders"])
    unique_customers = int(row["unique_customers"])
    top_region = row["top_region_by_sales"]

    passed = all(
        [
            total_sales >= 0,
            total_orders > 0,
            unique_customers >= 0,
            unique_customers <= total_orders,
            pd.notna(top_region),
            str(top_region).strip() != "",
        ]
    )

    return dg.AssetCheckResult(
        passed=passed,
        metadata={
            "total_sales": total_sales,
            "total_orders": total_orders,
            "unique_customers": unique_customers,
            "top_region_by_sales": None if pd.isna(top_region) else str(top_region),
        },
    )