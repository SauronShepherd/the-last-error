import yaml
from collections import Counter

from pyspark.sql import SparkSession
from pyspark.sql.utils import ParseException, AnalysisException


def load_tests(path):
    """Open the forbidden YAML grimoire and read its cursed SQL spells."""
    with open(path, "r", encoding="utf-8") as f:
        doc = yaml.safe_load(f)
    tests = []
    for key, entry in doc.items():
        tests.append({
            "key": key,
            "exception": entry.get("exception"),
            "description": entry.get("description", ""),
            "sql": entry.get("sql")
        })
    return tests


def make_test_views(spark):
    """Summon an ephemeral temp view for our ritual experiments."""
    t = spark.createDataFrame(
        [(1, "a", 10), (2, "b", 20), (3, "c", 30)],
        ["id", "val", "score"]
    )
    t.createOrReplaceTempView("t")


def classify_exception(exc):
    """Discern which ancient curse was triggered—Parser, Analyzer, or Other."""
    if isinstance(exc, ParseException):
        return "ParseException"
    if isinstance(exc, AnalysisException):
        return "AnalysisException"

    msg = str(exc).lower() if exc else ""
    if any(tok in msg for tok in ("mismatched input", "no viable alternative", "unterminated", "expecting")):
        return "ParseException"
    return "Other"


def run_tests(spark, tests):
    """Invoke each SQL incantation and observe its manner of death."""
    results = []
    for t in tests:
        entry = {**t, "exception": None, "message": None}
        try:
            df = spark.sql(t["sql"])
            # Force Spark to reveal its true self: trigger parsing + analysis now
            df.limit(5).collect()
        except Exception as e:
            entry["exception"] = classify_exception(e)
            entry["message"] = str(e).lstrip('\n').splitlines()[0]

        results.append(entry)
    return results


def print_summary(results):
    """Present the final autopsy report."""
    total = len(results)
    counts = Counter()
    for r in results:
        e = r["exception"] if r["exception"] else "None"
        counts[e] += 1

    print("\n\n===== AUTOPSY SUMMARY =====")
    print(f"Total creatures: {total}")
    print(f"Survivors (None): {counts['None']}")
    print(f"Met Fate (ParserException): {counts['ParseException']}")
    print(f"Died horribly (AnalysisException) : {counts['AnalysisException']}")
    print(f"Unknown cause of death (Other) : {counts['Other']}")

    for r in results:
        print(f"\n- {r['key']}")
        print(f"  desc: {r['description']}")
        print(f"  sql: {r['sql']}")
        print(f"  exception: {r['exception']}")
        print(f"  message: {r['message']}")


def main():
    """The ritual entry point."""
    tests = load_tests("sql_tests.yml")

    spark = SparkSession.builder \
        .appName("the-last-error") \
        .master("local[*]") \
        .getOrCreate()

    try:
        make_test_views(spark)
        results = run_tests(spark, tests)
        print_summary(results)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
