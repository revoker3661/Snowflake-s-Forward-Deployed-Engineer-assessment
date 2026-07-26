"""
Line-length filtering helpers (Optimized Native PySpark Version).
"""

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F

# ---------------------------------------------------------------------------
# Filter helpers using NATIVE PySpark functions (NO UDFs!)
# ---------------------------------------------------------------------------

def filter_long_lines(df: DataFrame, col: str = "line") -> DataFrame:
    """Keep only lines longer than 100 characters."""
    # Using native F.length(). F.coalesce handles the 'None' case replacing it with 0.
    return df.filter(F.coalesce(F.length(F.col(col)), F.lit(0)) > 100)


def filter_short_lines(df: DataFrame, col: str = "line") -> DataFrame:
    """Keep only lines no longer than 40 characters."""
    return df.filter(F.coalesce(F.length(F.col(col)), F.lit(0)) <= 40)


def add_length_column(df: DataFrame, col: str = "line") -> DataFrame:
    """Append a 'line_len' column."""
    return df.withColumn("line_len", F.coalesce(F.length(F.col(col)), F.lit(0)))


# ---------------------------------------------------------------------------
# Demo
# ---------------------------------------------------------------------------

if __name__ == "__main__":
    spark = (
        SparkSession.builder
        .appName("LineLengthFilters_Optimized")
        .master("local[*]")
        .getOrCreate()
    )
    
    # Ye warning logs ko shant karega taaki output clean dikhe
    spark.sparkContext.setLogLevel("ERROR")

    sample_lines = [
        ("short",),
        ("this line is exactly forty characters long!!",),
        ("x" * 101,),
        (None,),
        ("a medium length line that is somewhere in the middle of the range",),
    ]

    df = spark.createDataFrame(sample_lines, ["line"])

    print("=== Long lines (>100 chars) ===")
    filter_long_lines(df).show(truncate=False)

    print("=== Short lines (<=40 chars) ===")
    filter_short_lines(df).show(truncate=False)

    print("=== With length column ===")
    print("\n--- 🔍 NEW PHYSICAL PLAN (Look Ma, No BatchEvalPython!) ---")
    add_length_column(df).explain(True)
    
    add_length_column(df).show(truncate=False)

    # Yeh script ko rok kar rakhega UI dekhne ke liye
    print("\n[!] SPARK UI IS LIVE. DON't CLOSE THIS TERMINAL.")
    print("[!] Open http://localhost:4040 in your web browser.")
    input("Press Enter here in the terminal to stop Spark...")

    spark.stop()