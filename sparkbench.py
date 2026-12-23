"""Spark harness for the skew notebook: one job, its fixes, and task metrics.

The job joins ``orders`` to ``customers`` and aggregates per customer. Each
run executes in its own Spark job group under a time budget; afterwards the
harness reads every stage and task of that group from Spark's monitoring REST
API (the data the Spark UI shows): task durations, records read and spill.
"""

from __future__ import annotations

import json
import statistics
import threading
import time
import urllib.request
from dataclasses import dataclass
from typing import Callable

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

BASELINE_CONF: dict[str, str] = {
    "spark.sql.adaptive.enabled": "false",
    "spark.sql.autoBroadcastJoinThreshold": "-1",
}
"""Baseline: no adaptive execution, and customers treated as too large to
broadcast (as a customers table is at production scale), so the join is a
shuffled sort-merge join partitioned by customer id."""


def start(memory: str, local_dir: str | None = None, cores: str = "*", partitions: int = 200) -> SparkSession:
    """Start a local Spark session for the benchmark.

    Stopping the session deletes its shuffle and spill files, so callers
    restart it between measurements instead of letting files pile up.
    ``memory`` applies only when the JVM starts (the first session of the
    process); later sessions reuse that JVM, already warmed up.

    Args:
        memory: Driver heap (local mode runs every task in the driver JVM).
        local_dir: Directory for shuffle and spill files (``spark.local.dir``);
            ``None`` uses the system temp directory.
        cores: Local worker threads (``"*"`` = every core).
        partitions: ``spark.sql.shuffle.partitions`` (Spark's default is 200).

    Returns:
        The session.
    """
    builder = SparkSession.builder
    if local_dir is not None:
        builder = builder.config("spark.local.dir", local_dir)
    spark = (
        builder.master(f"local[{cores}]")
        .appName("skew-benchmark")
        .config("spark.driver.memory", memory)
        .config("spark.driver.host", "127.0.0.1")  # the UI's REST API, reached on localhost
        .config("spark.driver.bindAddress", "127.0.0.1")
        .config("spark.sql.shuffle.partitions", str(partitions))
        .config("spark.ui.showConsoleProgress", "false")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    return spark


def baseline_job(orders: DataFrame, customers: DataFrame) -> DataFrame:
    """Join orders to customers, then aggregate per customer.

    Args:
        orders: ``orders`` table.
        customers: ``customers`` table.

    Returns:
        One row per customer with its order count, revenue, refunds and
        latest order.
    """
    joined = orders.join(customers, orders.customer_id == customers.id)
    return _aggregate(joined)


def _aggregate(joined: DataFrame) -> DataFrame:
    """Per-customer aggregate shared by every variant of the job.

    Args:
        joined: Orders joined to their customer.

    Returns:
        The aggregated frame.
    """
    return joined.groupBy("customer_id", "segment", "country").agg(
        F.count("*").alias("orders"),
        F.sum("amount").alias("revenue"),
        F.sum(F.when(F.col("status") == "refunded", F.col("amount")).otherwise(0)).alias("refunded"),
        F.max("placed_at").alias("latest_order"),
    )


def broadcast_job(orders: DataFrame, customers: DataFrame) -> DataFrame:
    """Fix: broadcast the customers table, so the join needs no shuffle.

    The hot customer's orders stay where they were read; the aggregate that
    follows combines them per task before its own shuffle.

    Args:
        orders: ``orders`` table.
        customers: ``customers`` table.

    Returns:
        The aggregated frame.
    """
    joined = orders.join(F.broadcast(customers), orders.customer_id == customers.id)
    return _aggregate(joined)


def aggregate_first_job(orders: DataFrame, customers: DataFrame) -> DataFrame:
    """Fix: aggregate orders per customer first, then join one row per customer.

    The aggregate combines each task's rows per customer before its shuffle,
    so the hot customer reaches the shuffle as one partial row per task; the
    join then sees one row per customer on both sides.

    Args:
        orders: ``orders`` table.
        customers: ``customers`` table.

    Returns:
        The aggregated frame (same columns as :func:`baseline_job`).
    """
    per_customer = orders.groupBy("customer_id").agg(
        F.count("*").alias("orders"),
        F.sum("amount").alias("revenue"),
        F.sum(F.when(F.col("status") == "refunded", F.col("amount")).otherwise(0)).alias("refunded"),
        F.max("placed_at").alias("latest_order"),
    )
    return per_customer.join(customers, per_customer.customer_id == customers.id).select(
        "customer_id", "segment", "country", "orders", "revenue", "refunded", "latest_order"
    )


def hot_keys(orders: DataFrame, partitions: int, factor: float = 0.5) -> list[int]:
    """Customers whose orders alone exceed ``factor`` of an even partition.

    Args:
        orders: ``orders`` table.
        partitions: Shuffle partitions of the join.
        factor: Share of an even partition above which a key counts as hot.

    Returns:
        Ids of the hot customers.
    """
    total = orders.count()
    threshold = factor * total / partitions
    rows = orders.groupBy("customer_id").count().where(F.col("count") > threshold).collect()
    return [row.customer_id for row in rows]


def salted_job(orders: DataFrame, customers: DataFrame, hot: list[int], salts: int) -> DataFrame:
    """Fix: spread each hot customer's orders over ``salts`` join keys.

    Hot customers' orders get a random salt in ``[0, salts)`` and their
    customer row is repeated once per salt; every other customer keeps salt 0,
    so only the hot keys pay for the duplication.

    Args:
        orders: ``orders`` table.
        customers: ``customers`` table.
        hot: Hot customer ids (see :func:`hot_keys`).
        salts: Salts per hot customer.

    Returns:
        The aggregated frame.
    """
    is_hot_order = F.col("customer_id").isin(hot)
    salted_orders = orders.withColumn(
        "salt", F.when(is_hot_order, (F.rand(seed=7) * salts).cast("int")).otherwise(F.lit(0))
    )
    salted_customers = customers.withColumn(
        "salt",
        F.explode(
            F.when(F.col("id").isin(hot), F.sequence(F.lit(0), F.lit(salts - 1))).otherwise(F.array(F.lit(0)))
        ),
    )
    joined = salted_orders.join(
        salted_customers,
        (salted_orders.customer_id == salted_customers.id) & (salted_orders.salt == salted_customers.salt),
    )
    return _aggregate(joined)


@dataclass
class RunResult:
    """Outcome and task metrics of one benchmark run."""

    name: str
    finished: bool
    wall_s: float
    stages: list[dict]
    """One entry per stage of the run: id, tasks, task seconds (largest
    first), median / max task seconds, records read by the slowest task,
    shuffled records read, spill bytes."""

    def summary(self, partitions: int = 200) -> dict:
        """Headline metrics of the worst stage after a shuffle.

        Among the stages that read shuffled rows (the join, the per-customer
        aggregate, and any shuffle a fix adds), the one whose slowest task
        ran longest: that task is what a hot key delays. Scan stages are left
        out, since a hot key cannot reach them. A run without any shuffle
        falls back to all stages.

        ``rows_max_over_median`` is, over every stage after a shuffle, the
        largest ratio of a task's rows to the median task's rows in that
        stage: deterministic, and fair to stages whose partitions adaptive
        execution merged. ``rows_vs_even_share`` is, over the same stages, the
        largest ratio of one task's rows to an even share of that stage's
        rows over ``partitions``: it shows a hot key that coalescing hid
        behind fewer, larger tasks.

        Args:
            partitions: Shuffle partitions the job was configured with.

        Returns:
            Wall time, finished flag, that stage's task count, median and max
            task time and their ratio, records read by its slowest task and
            their ratio to an even share, and disk spill summed over every
            stage.
        """
        worst = self.worst_stage()
        shuffled = [s for s in self.stages if s["shuffle_read_records"] > 0]
        by_rows = max(shuffled, key=lambda s: s["max_task_records"] / s["shuffle_read_records"], default=None)
        rows_ratio = max((s["max_task_records"] / max(s["median_task_records"], 1) for s in shuffled), default=None)
        return {
            "run": self.name,
            "finished": self.finished,
            "wall_s": round(self.wall_s, 1),
            "tasks": worst["tasks"] if worst else 0,
            "median_task_s": round(worst["median_task_s"], 2) if worst else None,
            "max_task_s": round(worst["max_task_s"], 2) if worst else None,
            "max_over_median": round(worst["max_task_s"] / max(worst["median_task_s"], 0.001), 1) if worst else None,
            "slowest_task_records": worst["slowest_task_records"] if worst else None,
            "largest_task_records": by_rows["max_task_records"] if by_rows else None,
            "rows_max_over_median": round(rows_ratio, 1) if rows_ratio is not None else None,
            "rows_vs_even_share": round(by_rows["max_task_records"] / (by_rows["shuffle_read_records"] / partitions), 1)
            if by_rows else None,
            "spill_mb": round(sum(s["disk_spill_bytes"] for s in self.stages) / 2**20, 1),
        }

    def worst_stage(self) -> dict | None:
        """The stage :meth:`summary` reports on.

        Returns:
            That stage's metrics, or ``None`` when no stage ran.
        """
        shuffled = [s for s in self.stages if s["shuffle_read_records"] > 0]
        return max(shuffled or self.stages, key=lambda s: s["max_task_s"], default=None)


def _get(spark: SparkSession, path: str) -> list | dict:
    """GET a path of the application's monitoring REST API.

    Args:
        spark: Running session.
        path: Path below ``/api/v1/applications/<app id>``.

    Returns:
        Parsed JSON.
    """
    sc = spark.sparkContext
    url = f"{sc.uiWebUrl}/api/v1/applications/{sc.applicationId}{path}"
    with urllib.request.urlopen(url, timeout=60) as response:
        return json.load(response)


def _stage_metrics(spark: SparkSession, group: str) -> list[dict]:
    """Per-stage task metrics of every job in a job group.

    Args:
        spark: Running session.
        group: Job group of the run.

    Returns:
        Stage summaries (see :attr:`RunResult.stages`), skipped stages left out.
    """
    jobs = [job for job in _get(spark, "/jobs") if job.get("jobGroup") == group]
    stage_ids = sorted({sid for job in jobs for sid in job["stageIds"]})
    stages = []
    for sid in stage_ids:
        for attempt in _get(spark, f"/stages/{sid}"):
            if attempt["status"] == "SKIPPED" or attempt["numCompleteTasks"] + attempt["numActiveTasks"] == 0:
                continue
            tasks = _get(spark, f"/stages/{sid}/{attempt['attemptId']}/taskList?length=1000000")
            if not tasks:
                continue
            # executorRunTime: the task's own work, without scheduler delay and deserialization.
            durations = [t.get("taskMetrics", {}).get("executorRunTime", 0) / 1000 for t in tasks]
            slowest = max(tasks, key=lambda t: t.get("taskMetrics", {}).get("executorRunTime", 0))

            def records_of(task: dict) -> int:
                """Rows a task read: shuffled rows, else rows scanned from input.

                Args:
                    task: Task entry of the REST API's task list.

                Returns:
                    Rows read.
                """
                metrics = task.get("taskMetrics", {})
                return metrics.get("shuffleReadMetrics", {}).get("recordsRead", 0) or metrics.get(
                    "inputMetrics", {}
                ).get("recordsRead", 0)

            records = records_of(slowest)
            stages.append({
                "stage": sid,
                "name": attempt.get("name", ""),
                "attempt": attempt["attemptId"],
                "tasks": len(tasks),
                "durations": sorted(durations, reverse=True),
                "median_task_s": statistics.median(durations),
                "max_task_s": max(durations),
                "slowest_task_records": records,
                "max_task_records": max(records_of(t) for t in tasks),
                "median_task_records": statistics.median(records_of(t) for t in tasks),
                "shuffle_read_records": attempt.get("shuffleReadRecords", 0),
                "spill_bytes": attempt.get("diskBytesSpilled", 0) + attempt.get("memoryBytesSpilled", 0),
                "disk_spill_bytes": attempt.get("diskBytesSpilled", 0),
            })
    return stages


def run(spark: SparkSession, name: str, build: Callable[[], DataFrame], conf: dict[str, str],
        budget_s: float) -> RunResult:
    """Execute one job variant under a time budget and collect its metrics.

    The frame is written to Spark's ``noop`` sink, so the job computes every
    row but stores nothing. A run still going after ``budget_s`` is
    cancelled and reported as not finished.

    Args:
        spark: Running session.
        name: Run label, also the job group.
        build: Builds the frame to execute (called after ``conf`` is set).
        conf: Runtime SQL settings for this run (``BASELINE_CONF`` is applied first).
        budget_s: Seconds before the run is cancelled.

    Returns:
        The run's outcome and metrics.
    """
    for key, value in {**BASELINE_CONF, **conf}.items():
        spark.conf.set(key, value)
    sc = spark.sparkContext
    error: list[BaseException] = []

    def execute() -> None:
        """Run the job in its job group (in a thread, so it can be cancelled)."""
        sc.setJobGroup(name, name, interruptOnCancel=True)
        try:
            build().write.format("noop").mode("overwrite").save()
        except BaseException as exc:  # cancellation surfaces here
            error.append(exc)

    started = time.perf_counter()
    worker = threading.Thread(target=execute, daemon=True)
    worker.start()
    worker.join(budget_s)
    finished = not worker.is_alive() and not error
    if worker.is_alive():
        sc.cancelJobGroup(name)
        worker.join()
    wall = time.perf_counter() - started
    time.sleep(2)  # let the listener bus deliver the last task-end events
    return RunResult(name=name, finished=finished, wall_s=wall, stages=_stage_metrics(spark, name))
