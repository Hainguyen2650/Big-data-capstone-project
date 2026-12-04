"""Semantic boundaries matter more than matching every source label."""
import unittest
from financial_taxonomy import _canonical_metric, _RULES

class TaxonomyTests(unittest.TestCase):
    def test_financial_meanings_stay_distinct(self):
        cases=[('balance_sheet','TỔNG TÀI SẢN','total_assets'),
            ('balance_sheet','Cho vay khách hàng','bank_customer_loans'),
            ('balance_sheet','Tiền gửi của khách hàng','bank_customer_deposits'),
            ('balance_sheet','CĐKT. Hàng tồn kho, ròng','inventory'),
            ('income_statement','KQKD. Doanh thu thuần','net_revenue'),
            ('income_statement','Thu nhập lãi thuần','bank_net_interest_income'),
            ('income_statement','Chi phí lãi vay','interest_expense'),
            ('income_statement','Chi phí tài chính','financial_expense'),
            ('income_statement','Lãi cơ bản trên cổ phiếu (VND)','basic_earnings_per_share')]
        for statement,label,want in cases:
            with self.subTest(label=label):self.assertEqual(_canonical_metric(statement,label),want)

    def test_no_ambiguous_aliases(self):
        targets={}
        for statement,alias,metric,_ in _RULES:
            key=(statement,alias)
            self.assertIn(targets.setdefault(key,metric),[metric],key)

    def test_statement_context_and_ambiguous_labels(self):
        self.assertEqual(_canonical_metric('balance_sheet','Lợi ích của cổ đông thiểu số'),'noncontrolling_interests')
        self.assertEqual(_canonical_metric('income_statement','Lợi ích của cổ đông thiểu số'),'profit_attributable_to_noncontrolling_interests')
        self.assertIsNone(_canonical_metric('balance_sheet','Trong đó: có kỳ hạn'))
        self.assertIsNone(_canonical_metric('notes','Tiền gửi của khách hàng'))

    def test_b02_codes(self):
        for code,metric in [('23','interest_expense'),('24','selling_expense'),('25','administrative_expense')]:
            self.assertEqual(_canonical_metric('income_statement','unreadable label',code),metric)

if __name__=='__main__':unittest.main()
