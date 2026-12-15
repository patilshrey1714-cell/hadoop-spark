"""Bank Accounts Analysis (Dec 2021 vs Dec 2022) using Apache Spark (PySpark)."""

from pathlib import Path
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window


def main() -> None:
    spark = (
        SparkSession.builder.appName("BankAccountsAnalysisDec2021VsDec2022")
        .master("local[*]")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    base_path = Path(__file__).resolve().parent
    data_dir = base_path / "data"
    out_dir = base_path / "output"
    out_dir.mkdir(parents=True, exist_ok=True)

    df_2021 = (
        spark.read.option("header", True)
        .option("inferSchema", True)
        .csv(str(data_dir / "BRANCH DATA - dec2021.csv"))
    )
    df_2022 = (
        spark.read.option("header", True)
        .option("inferSchema", True)
        .csv(str(data_dir / "BRANCH DATA - dec2022.csv"))
    )

    # -------------------------------------------------------------------------
    # Data Validation: Check raw aggregated columns vs component sums
    # Note: In Dec 2021, CASA and AggregateCredit/AggregateBusiness have
    # discrepancies compared to raw component sums; Dec 2022 matches.
    # -------------------------------------------------------------------------
    def validate_and_enrich(df, year_label):
        validated = (
            df.withColumn("calc_CASA", F.col("CurrentDep") + F.col("SavingsDep"))
            .withColumn(
                "calc_AggregateDep",
                F.col("CurrentDep") + F.col("SavingsDep") + F.col("TermDep"),
            )
            .withColumn(
                "calc_AggregateCredit",
                F.col("RetailCredit") + F.col("Agriculture") + F.col("BusinessCredit"),
            )
            .withColumn(
                "calc_AggregateBusiness",
                F.col("CurrentDep")
                + F.col("SavingsDep")
                + F.col("TermDep")
                + F.col("RetailCredit")
                + F.col("Agriculture")
                + F.col("BusinessCredit"),
            )
            .withColumn(
                "casa_diff", F.col("CASA") - (F.col("CurrentDep") + F.col("SavingsDep"))
            )
            .withColumn(
                "credit_diff",
                F.col("AggregateCredit")
                - (F.col("RetailCredit") + F.col("Agriculture") + F.col("BusinessCredit")),
            )
            .withColumn("year", F.lit(year_label))
        )
        return validated

    v21 = validate_and_enrich(df_2021, 2021)
    v22 = validate_and_enrich(df_2022, 2022)

    print("=== Validation Summary: Non-zero CASA diffs ===")
    print("2021 CASA mismatches:", v21.filter(F.col("casa_diff") != 0).count())
    print("2022 CASA mismatches:", v22.filter(F.col("casa_diff") != 0).count())
    print("2021 Credit mismatches:", v21.filter(F.col("credit_diff") != 0).count())
    print("2022 Credit mismatches:", v22.filter(F.col("credit_diff") != 0).count())

    # Use validated component-derived totals for clean analysis
    c21 = v21.select(
        F.col("Branches"),
        F.col("CurrentDep").alias("curr_dep_21"),
        F.col("SavingsDep").alias("sav_dep_21"),
        F.col("calc_CASA").alias("casa_21"),
        F.col("TermDep").alias("term_dep_21"),
        F.col("calc_AggregateDep").alias("agg_dep_21"),
        F.col("RetailCredit").alias("retail_21"),
        F.col("Agriculture").alias("agri_21"),
        F.col("BusinessCredit").alias("business_21"),
        F.col("calc_AggregateCredit").alias("credit_21"),
    )
    c22 = v22.select(
        F.col("Branches"),
        F.col("CurrentDep").alias("curr_dep_22"),
        F.col("SavingsDep").alias("sav_dep_22"),
        F.col("calc_CASA").alias("casa_22"),
        F.col("TermDep").alias("term_dep_22"),
        F.col("calc_AggregateDep").alias("agg_dep_22"),
        F.col("RetailCredit").alias("retail_22"),
        F.col("Agriculture").alias("agri_22"),
        F.col("BusinessCredit").alias("business_22"),
        F.col("calc_AggregateCredit").alias("credit_22"),
    )

    # -------------------------------------------------------------------------
    # 1) Top 5 branches with CASA accounts in 2021
    # -------------------------------------------------------------------------
    top5_casa_2021 = c21.orderBy(F.col("casa_21").desc()).limit(5)
    print("\n--- 1) Top 5 Branches by Validated CASA (Dec 2021) ---")
    top5_casa_2021.show(truncate=False)

    # -------------------------------------------------------------------------
    # 2) Top 5 branches with Credit accounts in 2022
    # -------------------------------------------------------------------------
    top5_credit_2022 = c22.orderBy(F.col("credit_22").desc()).limit(5)
    print("\n--- 2) Top 5 Branches by Validated Credit Accounts (Dec 2022) ---")
    top5_credit_2022.show(truncate=False)

    # -------------------------------------------------------------------------
    # 3) Total Retail, Agri, Business Credit in 2021 & 2022 + YoY % change
    # -------------------------------------------------------------------------
    tot_21 = c21.agg(
        F.sum("retail_21").alias("retail_2021"),
        F.sum("agri_21").alias("agri_2021"),
        F.sum("business_21").alias("business_2021"),
        F.sum("credit_21").alias("total_credit_2021"),
        F.sum("agg_dep_21").alias("total_dep_2021"),
    ).collect()[0]

    tot_22 = c22.agg(
        F.sum("retail_22").alias("retail_2022"),
        F.sum("agri_22").alias("agri_2022"),
        F.sum("business_22").alias("business_2022"),
        F.sum("credit_22").alias("total_credit_2022"),
        F.sum("agg_dep_22").alias("total_dep_2022"),
    ).collect()[0]

    def yoy_pct(v_old, v_new):
        return round(((v_new - v_old) / v_old) * 100.0, 2) if v_old else None

    credit_summary = spark.createDataFrame(
        [
            (
                "Retail Credit",
                int(tot_21["retail_2021"]),
                int(tot_22["retail_2022"]),
                yoy_pct(tot_21["retail_2021"], tot_22["retail_2022"]),
            ),
            (
                "Agriculture Credit",
                int(tot_21["agri_2021"]),
                int(tot_22["agri_2022"]),
                yoy_pct(tot_21["agri_2021"], tot_22["agri_2022"]),
            ),
            (
                "Business Credit",
                int(tot_21["business_2021"]),
                int(tot_22["business_2022"]),
                yoy_pct(tot_21["business_2021"], tot_22["business_2022"]),
            ),
            (
                "Total Credit",
                int(tot_21["total_credit_2021"]),
                int(tot_22["total_credit_2022"]),
                yoy_pct(tot_21["total_credit_2021"], tot_22["total_credit_2022"]),
            ),
        ],
        ["Category", "Dec_2021", "Dec_2022", "YoY_Change_Pct"],
    )
    print("\n--- 3) Credit Totals (2021 vs 2022) & YoY % Change ---")
    credit_summary.show(truncate=False)

    # -------------------------------------------------------------------------
    # 4) YoY % change of CASA, Term Deposits, and Credit per Branch
    # 5) Deposit to Credit accounts ratio in % (per branch & overall)
    # -------------------------------------------------------------------------
    branch_comparison = (
        c21.join(c22, on="Branches", how="inner")
        .withColumn(
            "casa_yoy_pct",
            F.round(((F.col("casa_22") - F.col("casa_21")) / F.col("casa_21")) * 100, 2),
        )
        .withColumn(
            "term_dep_yoy_pct",
            F.round(
                ((F.col("term_dep_22") - F.col("term_dep_21")) / F.col("term_dep_21"))
                * 100,
                2,
            ),
        )
        .withColumn(
            "credit_yoy_pct",
            F.round(
                ((F.col("credit_22") - F.col("credit_21")) / F.col("credit_21")) * 100,
                2,
            ),
        )
        .withColumn(
            "deposit_to_credit_2021_pct",
            F.round((F.col("agg_dep_21") / F.col("credit_21")) * 100, 2),
        )
        .withColumn(
            "deposit_to_credit_2022_pct",
            F.round((F.col("agg_dep_22") / F.col("credit_22")) * 100, 2),
        )
    )

    print("\n--- 4 & 5) Branch YoY % Changes & Deposit-to-Credit Ratio (%) (Sample 15) ---")
    branch_comparison.select(
        "Branches",
        "casa_yoy_pct",
        "term_dep_yoy_pct",
        "credit_yoy_pct",
        "deposit_to_credit_2021_pct",
        "deposit_to_credit_2022_pct",
    ).orderBy("Branches").show(15, truncate=False)

    ratio_2021_pct = round(
        (tot_21["total_dep_2021"] / tot_21["total_credit_2021"]) * 100.0, 2
    )
    ratio_2022_pct = round(
        (tot_22["total_dep_2022"] / tot_22["total_credit_2022"]) * 100.0, 2
    )
    print(f"Overall Bank Deposit-to-Credit Ratio: 2021 = {ratio_2021_pct}%, 2022 = {ratio_2022_pct}%")

    # Save outputs to CSVs
    top5_casa_2021.toPandas().to_csv(out_dir / "top5_casa_2021.csv", index=False)
    top5_credit_2022.toPandas().to_csv(out_dir / "top5_credit_2022.csv", index=False)
    credit_summary.toPandas().to_csv(out_dir / "credit_yoy_summary.csv", index=False)
    branch_comparison.orderBy("Branches").toPandas().to_csv(
        out_dir / "branch_yoy_and_ratios.csv", index=False
    )

    spark.stop()


if __name__ == "__main__":
    main()
