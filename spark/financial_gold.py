"""One Silver-to-Gold rule set for both pipeline and bounded reruns.

Gold grain: issuer, scope, currency and exact flow interval. Run IDs are lineage,
never business identity. Source cells remain in Silver, including rejected ones.
"""
from __future__ import annotations

from decimal import Decimal
from pyspark.sql import functions as F
from pyspark.sql.window import Window

BALANCE = ['current_assets', 'current_liabilities', 'total_assets', 'total_liabilities',
           'equity', 'inventory', 'cash_and_cash_equivalents', 'cash', 'cash_equivalents',
           'noncurrent_assets', 'total_liabilities_and_equity']
FLOW = ['net_revenue', 'cost_of_sales', 'gross_profit', 'operating_profit',
        'profit_after_tax', 'operating_cash_flow']
RATIOS = ['current_ratio', 'quick_ratio_ex_inventory', 'cash_ratio', 'liabilities_to_assets',
          'liabilities_to_equity', 'gross_margin', 'operating_margin', 'net_margin',
          'roa_average_assets', 'roe_average_equity', 'operating_cashflow_to_net_income',
          'operating_cashflow_to_current_liabilities']
GOLD = 'nessie.gold.financial_health_features'
KEYS = ['ticker', 'reporting_scope', 'currency']
RULE_VERSION = 'financial-transform-2026-12-v12'


def _ratio(numerator, denominator, positive=False):
    ready = denominator > 0 if positive else denominator != 0
    # Bounded intermediate precision leaves eight fractional digits in Spark's
    # decimal division; dividing two DECIMAL(38,4) operands reduces scale to six.
    return F.when(ready, numerator.cast('decimal(30,4)') / denominator.cast('decimal(30,4)')).cast('decimal(24,8)')


def build_health_features(spark, run_id, tickers=None, year=None, on_progress=None):
    """Read current Silver across runs; persist only the requested issuer cohort.

    All periods for these issuers are rebuilt: a revised prior balance also
    changes the following year's ROA, ROE and growth. No existing Gold values
    are used as formula inputs or as a required baseline.
    """
    from financial_semantics import ensure_financial_tables
    ensure_financial_tables(spark)
    source = spark.table('nessie.silver.financial_statement_facts')
    if tickers is not None:
        source = source.where(F.col('ticker').isin(tickers))
    raw = (source.where(F.col('ticker').isNotNull()
        & F.col('reporting_scope').isin('consolidated', 'separate')
        & F.col('currency').isNotNull())
        .withColumn('ticker', F.upper(F.trim('ticker'))))
    # Classification comes from Silver metadata, never from old Gold outputs.
    dimensions = raw.groupBy(*KEYS).agg(
        F.sort_array(F.collect_set('sector')).alias('_sectors'),
        F.sort_array(F.collect_set('company_name')).alias('_companies'))
    dimensions = (dimensions
        .withColumn('sector', F.when(F.size('_sectors') == 1, F.element_at('_sectors', 1)))
        .withColumn('company_name', F.when(F.size('_companies') == 1, F.element_at('_companies', 1)))
        .withColumn('_sector_conflict', F.size('_sectors') > 1)
        .withColumn('_bank', F.lower('sector').rlike('ngân hàng|ngan hang|bank'))
        .withColumn('_sector_known', F.col('sector').isNotNull()))
    clean = (raw.where(F.col('reliability_status').isin('normalized_candidate',
            'normalized_inferred_candidate', 'normalized_structured_candidate')
        & F.col('normalized_value').isNotNull()
        & F.col('canonical_metric').isin(BALANCE + FLOW)
        & F.col('reporting_period_end').isNotNull()
        & ~F.coalesce(F.col('structure_status').isin('multi_line_row_review'), F.lit(False)))
        .withColumn('_start', F.when(F.col('statement_type') == 'balance_sheet',
            F.col('reporting_period_end')).otherwise(F.col('reporting_period_start')))
        .where(((F.col('statement_type') == 'balance_sheet')
                & F.col('period_role').isin('closing_balance', 'opening_balance'))
            | (F.col('statement_type').isin('income_statement', 'cash_flow')
                & F.col('period_role').isin('annual', 'year_to_date', 'current_period')
                & F.col('_start').isNotNull()
                & (F.col('_start') <= F.col('reporting_period_end'))))
        .withColumn('_priority', F.coalesce(F.col('source_priority'), F.lit(0))))
    # Choose ONE document per statement/interval, not the best cell from each
    # competing document. Tied documents with conflicting values are quarantined.
    statement_keys = KEYS + ['statement_type', '_start', 'reporting_period_end']
    source_level = Window.partitionBy(*statement_keys, 'source_uri')
    clean = (clean.withColumn('_source_priority', F.max('_priority').over(source_level))
        .where(F.col('_priority') == F.col('_source_priority')))
    bundles = clean.groupBy(*statement_keys, 'source_uri').agg(
        F.max('_priority').alias('_priority'), F.max('published_at').alias('_published'),
        F.max('processed_at').alias('_processed'),
        F.countDistinct('canonical_metric').alias('_concepts'))
    preference = Window.partitionBy(*statement_keys).orderBy(
        F.col('_priority').desc(), F.col('_published').desc_nulls_last())
    bundles = bundles.withColumn('_preference', F.dense_rank().over(preference)).where('_preference=1')
    contenders = clean.join(bundles.select(*statement_keys, 'source_uri'), statement_keys + ['source_uri'])
    fact_keys = statement_keys + ['canonical_metric']
    disagreements = contenders.groupBy(*fact_keys).agg(
        F.countDistinct('normalized_value').alias('_value_count'))
    bundle_rank = Window.partitionBy(*statement_keys).orderBy(
        F.col('_concepts').desc(), F.col('_processed').desc_nulls_last(), 'source_uri')
    winner = bundles.withColumn('_winner', F.row_number().over(bundle_rank)).where('_winner=1')
    selected = (clean.join(winner.select(*statement_keys, 'source_uri'), statement_keys + ['source_uri'])
        .join(disagreements, fact_keys)
        .withColumn('_local_count', F.size(F.collect_set('normalized_value').over(Window.partitionBy(*fact_keys, 'source_uri')))))
    cell_rank = Window.partitionBy(*fact_keys).orderBy('page_number', 'table_index', 'row_index', 'value_column_index', 'fact_id')
    selected = (selected.withColumn('_cell_rank', F.row_number().over(cell_rank)).where('_cell_rank=1')
        .withColumn('_conflict', (F.col('_value_count') != 1) | (F.col('_local_count') != 1))
        .withColumn('_value', F.when(~F.col('_conflict'), F.col('normalized_value'))))

    selected = selected.persist()
    try:
        selected_count = selected.count()
        if on_progress:
            on_progress('silver_inputs', source_rows=source.count(), selected_rows=selected_count,
                selected_partitions=selected.rdd.getNumPartitions(), tickers=tickers)
        def pivot(frame, keys, metrics):
            return frame.groupBy(*keys).agg(
                *[F.max(F.when(F.col('canonical_metric') == m, F.col('_value'))).alias(m) for m in metrics],
                F.max(F.col('_conflict').cast('int')).alias('_conflicts'),
                F.sort_array(F.collect_set('source_uri')).alias('_sources'),
                F.sort_array(F.collect_set('fact_id')).alias('_fact_ids'),
                F.sort_array(F.collect_set('data_origin')).alias('_origins'))

        balance = pivot(selected.where(F.col('statement_type') == 'balance_sheet'),
                        KEYS + ['reporting_period_end'], BALANCE)
        flows = pivot(selected.where(F.col('statement_type').isin('income_statement', 'cash_flow')),
                      KEYS + ['_start', 'reporting_period_end'], FLOW)
        # A balance-only issuer still has an inspectable row with missing flows.
        balance_only = (balance.select(*KEYS, 'reporting_period_end')
            .join(flows.select(*KEYS, 'reporting_period_end').distinct(), KEYS + ['reporting_period_end'], 'left_anti')
            .withColumn('_start', F.lit(None).cast('date')))
        retained_intervals = (raw.where(F.col('statement_type').isin('income_statement', 'cash_flow')
            & F.col('period_role').isin('annual', 'year_to_date', 'current_period')
            & F.col('reporting_period_start').isNotNull() & F.col('reporting_period_end').isNotNull())
            .select(*KEYS, F.col('reporting_period_start').alias('_start'), 'reporting_period_end').distinct())
        balance_only = balance_only.join(retained_intervals.select(*KEYS, 'reporting_period_end').distinct(),
            KEYS + ['reporting_period_end'], 'left_anti')
        periods = flows.select(*KEYS, '_start', 'reporting_period_end').unionByName(retained_intervals).unionByName(balance_only).distinct()
        base = periods.join(flows, KEYS + ['_start', 'reporting_period_end'], 'left')
        for name in ['_conflicts', '_sources', '_fact_ids', '_origins']:
            balance = balance.withColumnRenamed(name, '_balance' + name)
        retained_sources = raw.groupBy(*KEYS, 'reporting_period_end').agg(
            F.sort_array(F.collect_set('source_uri')).alias('_context_sources'))
        base = (base.join(balance, KEYS + ['reporting_period_end'], 'left').join(dimensions, KEYS, 'left')
            .join(retained_sources, KEYS + ['reporting_period_end'], 'left'))
        base = (base.withColumn('fiscal_year', F.year('reporting_period_end'))
            .withColumn('reporting_period_start', F.col('_start'))
            .withColumn('flow_period_role', F.when(F.col('_start').isNull(), 'missing_flow_statement')
                .when((F.month('_start') == 1) & (F.dayofmonth('_start') == 1)
                      & (F.month('reporting_period_end') == 12) & (F.dayofmonth('reporting_period_end') == 31), 'annual')
                .when((F.month('_start') == 1) & (F.dayofmonth('_start') == 1), 'year_to_date').otherwise('current_period'))
            .withColumn('_opening_date', F.date_sub('_start', 1)))
        opening = balance.select(*KEYS, F.col('reporting_period_end').alias('_opening_date'),
            F.col('total_assets').alias('_opening_assets'), F.col('equity').alias('_opening_equity'),
            F.col('total_liabilities').alias('_opening_liabilities'),
            F.col('_balance_sources').alias('_opening_sources'),
            F.col('_balance_fact_ids').alias('_opening_fact_ids'))
        base = base.join(opening, KEYS + ['_opening_date'], 'left')
        previous_assets = balance.select(*KEYS,
            F.add_months('reporting_period_end', 12).alias('reporting_period_end'),
            F.col('_balance_sources').alias('_previous_asset_sources'),
            F.col('_balance_fact_ids').alias('_previous_asset_fact_ids'),
            F.when(F.abs(F.col('total_assets')-F.col('total_liabilities')-F.col('equity'))
                <= F.greatest(F.lit(Decimal(1)), F.abs(F.col('total_assets'))*F.lit(Decimal('0.0001'))),
                F.col('total_assets')).alias('_previous_total_assets'))
        base = base.join(previous_assets, KEYS + ['reporting_period_end'], 'left')
        # YoY matches the exact interval shifted by twelve months; no YTD/quarter mix.
        previous_ok = ((F.coalesce(F.col('_conflicts'), F.lit(0)) == 0)
            & (F.coalesce(F.col('_balance_conflicts'), F.lit(0)) == 0)
            & (F.abs(F.col('total_assets')-F.col('total_liabilities')-F.col('equity'))
               <= F.greatest(F.lit(Decimal(1)), F.abs(F.col('total_assets'))*F.lit(Decimal('0.0001')))))
        previous = base.select(*KEYS, F.add_months('_start', 12).alias('_start'),
            F.add_months('reporting_period_end', 12).alias('reporting_period_end'),
            F.col('_sources').alias('_previous_sources'), F.col('_fact_ids').alias('_previous_fact_ids'),
            F.col('_balance_sources').alias('_previous_balance_sources'),
            F.col('_balance_fact_ids').alias('_previous_balance_fact_ids'),
            *[F.when(previous_ok, F.col(m)).alias('_previous_' + m)
              for m in ['net_revenue', 'profit_after_tax']])
        base = base.join(previous, KEYS + ['_start', 'reporting_period_end'], 'left')
        c = F.col
        def within(actual, expected):
            return F.abs(actual-expected) <= F.greatest(F.lit(Decimal(1)), F.abs(expected)*F.lit(Decimal('0.0001')))
        checks = {
            'assets_equals_liabilities_plus_equity': (c('total_assets'), c('total_liabilities')+c('equity')),
            'assets_equals_current_plus_noncurrent': (c('total_assets'), c('current_assets')+c('noncurrent_assets')),
            'assets_equals_total_funding': (c('total_assets'), c('total_liabilities_and_equity')),
            # Signed expenses: subtract a positive COGS, add a negative COGS.
            'gross_profit_equals_revenue_less_cost': (c('gross_profit'), c('net_revenue')-F.abs(c('cost_of_sales'))),
        }
        for name, (actual, expected) in checks.items():
            corporate_only = name in {'assets_equals_current_plus_noncurrent', 'gross_profit_equals_revenue_less_cost'}
            inapplicable = c('_bank') if corporate_only else F.lit(False)
            base = base.withColumn('_check_' + name, F.when(inapplicable, 'not_applicable')
                .when(actual.isNull() | expected.isNull(), 'not_evaluable')
                .when(within(actual, expected), 'passed').otherwise('failed'))
        check_cols = [c('_check_' + name) for name in checks]
        base = (base.withColumn('accounting_status', F.when(F.array_contains(F.array(*check_cols), 'failed'), 'failed')
                .when(F.array_contains(F.array(*check_cols), 'not_evaluable'), 'partial').otherwise('passed'))
            .withColumn('_negative_balance', F.coalesce(F.greatest(*[
                F.when(c(name) < 0, 1).otherwise(0) for name in
                ['total_assets', 'total_liabilities', 'current_assets', 'current_liabilities', 'inventory', 'cash_and_cash_equivalents', 'cash', 'cash_equivalents']]) > 0, F.lit(False)))
            .withColumn('_fatal', c('_negative_balance') | (F.coalesce(c('_conflicts'), F.lit(0)) > 0)
                | (F.coalesce(c('_balance_conflicts'), F.lit(0)) > 0)
                | (c('accounting_status') == 'failed') | F.coalesce(c('_sector_conflict'), F.lit(False))))
        # Cash may be reconstructed only when BOTH components are explicitly known.
        cash = F.coalesce(c('cash_and_cash_equivalents'), c('cash')+c('cash_equivalents'))
        opening_ok = within(c('_opening_assets'), c('_opening_liabilities')+c('_opening_equity'))
        avg_assets = F.when(opening_ok, (c('total_assets')+c('_opening_assets'))/2)
        avg_equity = F.when(opening_ok & (c('equity') > 0) & (c('_opening_equity') >= 0),
            (c('equity')+c('_opening_equity'))/2)
        definitions = {
            'current_ratio': _ratio(c('current_assets'), c('current_liabilities'), True),
            'quick_ratio_ex_inventory': _ratio(c('current_assets')-c('inventory'), c('current_liabilities'), True),
            'cash_ratio': _ratio(cash, c('current_liabilities'), True),
            'liabilities_to_assets': _ratio(c('total_liabilities'), c('total_assets'), True),
            'liabilities_to_equity': _ratio(c('total_liabilities'), c('equity'), True),
            'gross_margin': _ratio(c('gross_profit'), c('net_revenue'), True),
            'operating_margin': _ratio(c('operating_profit'), c('net_revenue'), True),
            'net_margin': _ratio(c('profit_after_tax'), c('net_revenue'), True),
            'roa_average_assets': _ratio(c('profit_after_tax'), avg_assets, True),
            'roe_average_equity': _ratio(c('profit_after_tax'), avg_equity, True),
            'operating_cashflow_to_net_income': _ratio(c('operating_cash_flow'), c('profit_after_tax'), True),
            'operating_cashflow_to_current_liabilities': _ratio(c('operating_cash_flow'), c('current_liabilities'), True),
        }
        bank_valid = {'liabilities_to_assets', 'liabilities_to_equity', 'roa_average_assets',
                      'roe_average_equity', 'operating_cashflow_to_net_income'}
        for name, expression in definitions.items():
            applicable = F.lit(True) if name in bank_valid else (c('_sector_known') & ~c('_bank'))
            base = base.withColumn(name, F.when(~c('_fatal') & applicable, expression))
        for name, metric in [('revenue_yoy', 'net_revenue'), ('profit_yoy', 'profit_after_tax'), ('assets_yoy', 'total_assets')]:
            base = base.withColumn(name, F.when(~c('_fatal'), _ratio(c(metric)-c('_previous_'+metric), F.abs(c('_previous_'+metric)))))
        empty = F.array().cast('array<string>')
        source_columns = ['_sources', '_balance_sources', '_opening_sources', '_previous_sources', '_previous_balance_sources', '_previous_asset_sources']
        id_columns = ['_fact_ids', '_balance_fact_ids', '_opening_fact_ids', '_previous_fact_ids', '_previous_balance_fact_ids', '_previous_asset_fact_ids']
        input_sources = F.sort_array(F.array_distinct(F.concat(*[F.coalesce(c(m), empty) for m in source_columns])))
        input_ids = F.sort_array(F.array_distinct(F.concat(*[F.coalesce(c(m), empty) for m in id_columns])))
        base = (base.withColumn('feature_coverage', sum(F.when(c(m).isNotNull(), 1).otherwise(0) for m in RATIOS))
            .withColumn('applicable_feature_count', F.when(c('_sector_known') & ~c('_bank'), 12).otherwise(5))
            .withColumn('review_reasons', F.concat_ws(';',
                F.when(c('_fatal'), 'conflicting_inputs_or_failed_accounting'),
                F.when(c('_negative_balance'), 'negative_balance_where_nonnegative_required'),
                F.when(~c('_sector_known'), 'unknown_sector_limited_applicability'),
                F.when(c('accounting_status') == 'partial', 'accounting_checks_not_fully_evaluable'),
                F.when(c('feature_coverage') < c('applicable_feature_count'), 'missing_or_invalid_ratio_inputs')))
            .withColumn('financial_warning_flags', F.concat_ws(';',
                F.when(c('profit_after_tax') <= 0, 'nonpositive_profit_cash_conversion_not_interpretable'),
                F.when(c('operating_cash_flow') < 0, 'negative_operating_cash_flow'),
                F.when(c('equity') <= 0, 'nonpositive_equity'),
                F.when(c('_opening_equity') < 0, 'negative_opening_equity_roe_not_interpretable'),
                F.when((c('profit_after_tax') < 0) & (c('operating_cash_flow') < 0), 'loss_and_cash_outflow')))
            .withColumn('reliability_status', F.when(c('_fatal'), 'blocked_quality_gate')
                .when(c('feature_coverage') == 0, 'insufficient_inputs')
                .when(F.length('review_reasons') > 0, 'partial_financial_inputs').otherwise('reconciled_candidate'))
            .withColumn('source_uri', F.concat_ws(';', F.when(F.size(input_sources) > 0, input_sources)
                .otherwise(c('_context_sources'))))
            .withColumn('input_fact_ids', input_ids)
            .withColumn('_origins_all', F.array_distinct(F.concat(F.coalesce(c('_origins'), empty), F.coalesce(c('_balance_origins'), empty))))
            .withColumn('data_origin', F.when(F.size('_origins_all') > 0, F.concat_ws(';', '_origins_all')).otherwise('source_ocr_candidate'))
            .withColumn('feature_id', F.sha2(F.concat_ws('|', *KEYS, F.coalesce(c('_start').cast('string'), F.lit('balance_only')),
                c('reporting_period_end').cast('string')), 256))
            .withColumn('transform_rule_version', F.lit(RULE_VERSION))
            .withColumn('processing_run_id', F.lit(run_id)).withColumn('processed_at', F.current_timestamp()))
        if year is not None:
            base = base.where(c('fiscal_year').isin(year, year+1))
        base = base.persist()
        try:
            base_count = base.count()
            if on_progress:
                on_progress('financial_assembly', feature_rows=base_count, feature_partitions=base.rdd.getNumPartitions(),
                    quality=[r.asDict() for r in base.groupBy('accounting_status','reliability_status').count().collect()])
            # Keep the selected accounting decisions alongside feature lineage.
            validations = None
            for name, (actual, expected) in checks.items():
                frame = (base.select('feature_id', 'ticker', 'processing_run_id', 'source_uri', 'reporting_period_end',
                    c('flow_period_role').alias('period_role'), F.lit('company_period').alias('statement_type'),
                    F.lit(name).alias('validation_rule'), c('_check_'+name).alias('validation_status'),
                    actual.alias('actual_value'), expected.alias('expected_value'))
                    .withColumn('difference_value', c('actual_value')-c('expected_value'))
                    .withColumn('tolerance_value', F.greatest(F.lit(Decimal(1)), F.abs(c('expected_value'))*F.lit(Decimal('0.0001'))))
                    .withColumn('validation_id', F.sha2(F.concat_ws('|', 'feature_id', 'validation_rule'), 256))
                    .withColumn('checked_at', F.current_timestamp()).drop('feature_id'))
                validations = frame if validations is None else validations.unionByName(frame)
            from financial_semantics import _upsert
            _upsert(spark, validations, 'nessie.gold.financial_validations', 'validation_id')
            target = spark.table(GOLD)
            output = base.select(*[(c(field.name).cast(field.dataType) if field.name in base.columns
                                   else F.lit(None).cast(field.dataType)).alias(field.name) for field in target.schema.fields]).persist()
            try:
                count = output.count()
                output.createOrReplaceTempView('health_features_update')
                updates = ', '.join(f't.`{name}`=s.`{name}`' for name in target.columns if name in base.columns)
                # Match legacy annual IDs by business grain as well, migrating them to
                # stable identity without using the old values to compute new values.
                spark.sql(f'''MERGE INTO {GOLD} t USING health_features_update s
                    ON t.feature_id=s.feature_id OR (t.ticker=s.ticker AND t.reporting_scope=s.reporting_scope
                      AND t.currency=s.currency AND t.reporting_period_end=s.reporting_period_end
                      AND (t.reporting_period_start <=> s.reporting_period_start
                        OR (t.reporting_period_start IS NULL AND t.flow_period_role=s.flow_period_role)))
                    WHEN MATCHED THEN UPDATE SET {updates} WHEN NOT MATCHED THEN INSERT *''')
                # If a reprocessed document no longer supplies a usable business key,
                # expose the invalidation instead of leaving an old healthy row visible.
                cohort = (spark.createDataFrame([(ticker,) for ticker in tickers], 'ticker STRING')
                    if tickers is not None else source.select('ticker').distinct())
                cohort.createOrReplaceTempView('health_issuer_cohort')
                stale_scope = f'AND fiscal_year IN ({int(year)}, {int(year)+1})' if year is not None else ''
                reset = ', '.join(f'{name}=NULL' for name in RATIOS + ['revenue_yoy', 'profit_yoy', 'assets_yoy',
                    'total_assets', 'total_liabilities', 'equity', 'net_revenue', 'profit_after_tax', 'operating_cash_flow'])
                safe_run = run_id.replace("'", "''")
                spark.sql(f'''UPDATE {GOLD} SET {reset}, feature_coverage=0,
                    reliability_status='no_current_silver_inputs', review_reasons='rebuild_could_not_resolve_business_context',
                    accounting_status='not_evaluable', processing_run_id='{safe_run}', processed_at=current_timestamp()
                    WHERE ticker IN (SELECT ticker FROM health_issuer_cohort) {stale_scope}
                      AND feature_id NOT IN (SELECT feature_id FROM health_features_update)''')
                return count
            finally:
                spark.catalog.dropTempView('health_features_update')
                output.unpersist()
        finally:
            base.unpersist()
    finally:
        selected.unpersist()
