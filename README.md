# Data skew in Spark, reproduced and fixed on synthetic data

Four synthetic datasets with the same schema, the same 6 million customers and the same 300 million orders. The only difference is how the orders are shared between customers. This repo runs one Spark job on all four, measures what the skew does to it, and tests the usual fixes on the same data.

**Result: when the top 1% of customers own 70% of the orders, one task reads 30x its share of the rows and runs 42x longer than the median task. Spark's adaptive query execution did not fix it. Salting, broadcasting and aggregating before the join did.**

Read the write-up: [Data Skew in Spark: How to Reproduce It, Spot It and Test the Fix](https://www.datastandin.com/blog/data-skew-in-spark)

## The data

Generated with [DataStandIn](https://datastandin.com/) from [`customers_orders.sql`](customers_orders.sql).

| Dataset | Mean orders | Median orders | Largest customer | Top 1% of customers own |
|---|---|---|---|---|
| `uniform` | 50 | 49 | 192 | 2.6% |
| `top10` | 50 | 36 | 60,000 | 10% |
| `top40` | 50 | 18 | 12,000,000 | 40% |
| `top70` | 50 | 7 | 45,000,000 | 70% |

The mean never moves, which is why test data built around an average customer never triggers the problem.

![Orders per customer](images/orders-per-customer.png)

## The job without a fix

Join orders to customers, then aggregate per customer, over 200 shuffle partitions. Adaptive query execution (AQE) and automatic broadcast are off. Task numbers are for the stage after the shuffle.

| Dataset | Median task | Slowest task | Rows in largest task | vs an even share | Disk spill | Job time |
|---|---|---|---|---|---|---|
| `uniform` | 1.38 s | 2.06 s | 1,555,024 | 1.0x | 0 | 65.3 s |
| `top10` | 1.38 s | 2.24 s | 1,591,349 | 1.0x | 0 | 67.3 s |
| `top40` | 1.28 s | 11.25 s | 13,891,457 | 9.1x | 0 | 66.0 s |
| `top70` | 0.99 s | 41.51 s | 46,101,649 | 30.1x | 415 MB | 92.5 s |

At `top40` the slowest task is already 9x the median, yet the job time has not moved: on 8 cores the other 199 tasks hide it.

![Task times](images/task-times.png)

## The fixes

| Fix | Slowest task, `top70` | vs an even share, `top70` | Job time, `top70` | Job time, `uniform` | Check |
|---|---|---|---|---|---|
| None (`baseline`) | 41.51 s | 30.1x | 92.5 s | 65.3 s | fail |
| AQE, defaults (`aqe_defaults`) | 41.18 s | 30.1x | 93.6 s | 68.3 s | not checked |
| AQE, partition merging off (`aqe_skew`) | 41.50 s | 30.1x | 96.2 s | 64.9 s | fail |
| AQE, skew split forced (`aqe_forced`) | 29.17 s | 30.7x | 114.2 s | 65.0 s | fail |
| Salting the hot customers (`salted`) | 4.80 s | 2.9x | 87.9 s | 65.9 s | pass |
| Broadcasting customers (`broadcast`) | 0.56 s | 1.0x | 66.2 s | 112.7 s | pass |
| Aggregating before the join (`aggregate_first`) | 0.65 s | 1.0x | 47.6 s | 80.9 s | pass |

The check is the regression test from the end of the notebook: the job finishes, and no task after a shuffle reads more than 5x an even share of the rows. `aqe_defaults` is left out because partition merging makes tasks large even without skew.

The two best fixes for skewed data made the uniform job slower, so test a fix on both.

![Fixes](images/fixes.png)

## Scope

- **One machine.** Spark 4.3 in local mode on 8 cores with a 24 GB driver heap (AWS `m7gd.2xlarge`). On a cluster with a core per partition, the slowest task sets the stage time, so skew costs more than the job times here suggest.
- **One run per configuration.** Treat job-time differences of a few percent as noise. Rows per task are exact.
- **One kind of skew:** children per parent, feeding a shuffle keyed by the parent.
- **The data is not in this repo.** It is several gigabytes per dataset. The notebook's outputs are included, so you can read every number without running anything.

## Files

| File | |
|---|---|
| `skew-biggest-customer.ipynb` | The notebook, with the outputs of the 300-million-order run |
| `skew-biggest-customer.html` | The same notebook as a single HTML page |
| `sparkbench.py` | The Spark job, each fix, and the code that reads task metrics from Spark's REST API |
| `customers_orders.sql` | The schema the datasets were generated from |
| `skew_profile.sql` | The query that measures a table's skew. Run it on production to get the numbers to reproduce |
| `images/` | The charts used in this README |
| `requirements.txt` | Python packages the notebook uses |

The notebook's first code cell also has a fallback for our own local test data, used only when `SKEW_JOBS` is not set. You can ignore it.

## Run it yourself

You need Java 17 or later and Python 3.11 or later.

1. **Generate four datasets.** In [DataStandIn](https://datastandin.com/), paste `customers_orders.sql` as your own schema, set the two row counts on **Size**, and choose Parquet. On **Customize**, expand `orders` and set **How evenly are they shared?** differently for each dataset:

   | Dataset | Answer | Top 1% own | Largest number of orders (at 300M) |
   |---|---|---|---|
   | `uniform` | About 50 each | | |
   | `top10` | Custom skew | 10% | 60,000 |
   | `top40` | Custom skew | 40% | 12,000,000 |
   | `top70` | Custom skew | 70% | 45,000,000 |

   You don't need 300 million orders. With 20,000 customers and 1 million orders, the largest `top70` task still held 29.6x an even share and every fix got the same verdict; only the task times become too short to compare. At that size, use 2,000 / 40,000 / 150,000 as the largest numbers.

2. **Unpack them** so that each dataset's `customers/` and `orders/` folders sit under `jobs/<name>/`:

   ```
   data/jobs/uniform/{customers,orders}/
   data/jobs/top10/{customers,orders}/
   data/jobs/top40/{customers,orders}/
   data/jobs/top70/{customers,orders}/
   ```

3. **Point the notebook at them.** In the first code cell, replace the `SKEW_JOBS = {...}` line with:

   ```python
   SKEW_JOBS = {"uniform": "uniform", "top10": "top10", "top40": "top40", "top70": "top70"}
   ```

4. **Run it** from this folder, with a driver heap that fits your machine:

   ```bash
   pip install -r requirements.txt jupyterlab
   ANALYSIS_DATA_DIR="$PWD/data" SPARK_MEMORY=4g jupyter lab skew-biggest-customer.ipynb
   ```

Spark writes its shuffle files to `data/jobs/spark-tmp`, so leave free disk space there for large datasets.

## License

Notebook and code: MIT. See `LICENSE`.
