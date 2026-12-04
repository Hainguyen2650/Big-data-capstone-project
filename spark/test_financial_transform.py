"""Regression: page amount units must never multiply EPS by a million."""
from decimal import Decimal
import unittest
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from financial_semantics import _normalize_fact_amounts
from financial_taxonomy import _canonical_metric

class UnitTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark=SparkSession.builder.master('local[1]').appName('financial-unit-regression').config('spark.ui.enabled','false').getOrCreate()
        cls.spark.sparkContext.setLogLevel('ERROR')
    @classmethod
    def tearDownClass(cls):cls.spark.stop()
    def test_money_and_eps_on_same_million_vnd_page(self):
        df=self.spark.createDataFrame([
            ('total_assets','Tổng tài sản','VND','million_vnd',Decimal('1000000'),Decimal('100')),
            ('basic_earnings_per_share','Lãi cơ bản trên cổ phiếu (VND)','VND','million_vnd',Decimal('1000000'),Decimal('3500')),
            ('diluted_earnings_per_share','EPS',None,'unknown',Decimal('1000000'),Decimal('3400')),
        ],'canonical_metric string, account_label string, currency string, unit string, unit_multiplier decimal(38,4), parsed_value decimal(38,4)')
        rows={r.canonical_metric:r for r in _normalize_fact_amounts(df).collect()}
        self.assertEqual(rows['total_assets'].normalized_value,Decimal('100000000'))
        self.assertEqual(rows['basic_earnings_per_share'].normalized_value,Decimal('3500'))
        self.assertEqual(rows['basic_earnings_per_share'].unit,'VND_per_share')
        self.assertIsNone(rows['diluted_earnings_per_share'].normalized_value)

    def test_taxonomy_is_importable_in_python_worker(self):
        source=self.spark.createDataFrame([('balance_sheet','CĐKT. TỔNG CỘNG TÀI SẢN'),
            ('income_statement','Thu nhập lãi thuần')],['statement','label'])
        actual=[r.metric for r in source.select(F.udf(_canonical_metric,'string')('statement','label').alias('metric')).collect()]
        self.assertEqual(actual,['total_assets','bank_net_interest_income'])

if __name__=='__main__':unittest.main()
