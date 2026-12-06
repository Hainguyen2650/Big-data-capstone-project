"""Recompute a bounded set of annual health features from existing Silver facts."""
import argparse
import json
import time
from pyspark.sql import functions as F
from bronze_extract import _iceberg_spark
from financial_gold import build_health_features, GOLD, BALANCE, FLOW, RATIOS


def emit(event, **values):
    print('TRANSFORM_DEMO ' + json.dumps({'event': event, **values}, ensure_ascii=False, default=str), flush=True)


def snapshot(spark):
    rows = spark.sql(f'SELECT snapshot_id, committed_at FROM {GOLD}.snapshots ORDER BY committed_at DESC LIMIT 1').take(1)
    return rows[0].asDict() if rows else None


def main():
    started = time.perf_counter()
    parser = argparse.ArgumentParser(description='Rebuild Gold from current Silver using the shared financial rules')
    parser.add_argument('--tickers', default='FPT,HPG,VNM,ACB', help='Comma-separated issuers, or ALL')
    parser.add_argument('--year', type=int, help='Rebuild this year and its dependent following year; omit for all periods')
    parser.add_argument('--run-id', required=True)
    args = parser.parse_args()
    tickers = None if args.tickers.upper() == 'ALL' else [t.strip().upper() for t in args.tickers.split(',') if t.strip()]
    if tickers is not None and (not tickers or any(not t.isalnum() for t in tickers)):
        raise ValueError('Use alphanumeric tickers or ALL')
    spark = _iceberg_spark()
    spark.sparkContext.setLogLevel('WARN')
    spark.sparkContext.setJobGroup(args.run_id, 'Financial Silver to Gold', interruptOnCancel=True)
    emit('runtime', master=spark.sparkContext.master, application_id=spark.sparkContext.applicationId,
        spark_version=spark.version, default_parallelism=spark.sparkContext.defaultParallelism,
        settings={k:spark.sparkContext.getConf().get(k,'not_explicitly_set') for k in
            ['spark.executor.instances','spark.executor.cores','spark.sql.shuffle.partitions',
             'spark.sql.adaptive.enabled','spark.sql.adaptive.coalescePartitions.enabled','spark.task.maxFailures']})
    try:
        from financial_semantics import ensure_financial_tables
        ensure_financial_tables(spark)
        before = snapshot(spark)
        total_before = spark.table(GOLD).count()
        count = build_health_features(spark, args.run_id, tickers=tickers, year=args.year, on_progress=emit)
        after = snapshot(spark)
        updated = spark.table(GOLD).where(F.col('processing_run_id') == args.run_id)
        emit('gold_values', rows=[r.asDict() for r in updated.orderBy('ticker', 'reporting_period_end')
            .select('ticker', 'fiscal_year', *RATIOS, 'feature_coverage', 'accounting_status', 'reliability_status').limit(20).collect()])
        emit('completed', run_id=args.run_id, updated_rows=count,
            total_gold_rows_before=total_before, total_gold_rows_after=spark.table(GOLD).count(),
            before_snapshot=before, after_snapshot=after,
            process_seconds=round(time.perf_counter()-started, 3))
        tracker=spark.sparkContext.statusTracker()
        stages=set()
        for job_id in tracker.getJobIdsForGroup(args.run_id):
            job=tracker.getJobInfo(job_id)
            if job:
                stages.update(int(s) for s in job.stageIds)
        emit('spark_stages', stages=[{'stage_id':i,'tasks':info.numTasks,'completed':info.numCompletedTasks,
            'failed':info.numFailedTasks} for i in sorted(stages) if (info:=tracker.getStageInfo(i))])
    finally:
        spark.stop()


if __name__ == '__main__':
    main()
