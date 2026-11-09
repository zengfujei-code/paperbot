from datetime import timedelta
from pathlib import Path
import json
import tempfile
import unittest

import test_native_orders
from paperbot_us.open_order_status import ORDERS_URL, PendingOrderReader, publish_orders


class PendingOrderStatusTests(unittest.TestCase):
    def setUp(self):
        fixture=test_native_orders.NativeOrderLedgerTests()
        fixture.setUp()
        self.addCleanup(fixture.doCleanups)
        self.now=fixture.now+timedelta(seconds=2)
        self.child={**fixture.child,'status':'new'}
        self.parent={**fixture.parent,'legs':None,'status':'held'}
        self.path=Path(fixture.f.path).with_name('private-orders.json')
        self.calls=[]

    def publish(self,rows):
        def transport(url,headers):
            self.calls.append(url)
            if isinstance(rows,Exception):
                raise rows
            return rows
        reader=PendingOrderReader('PK'+'T'*20,'T'*32,transport=transport,clock=lambda:self.now)
        result=publish_orders(self.path,reader)
        self.assertEqual(json.loads(self.path.read_text(encoding='utf-8')),result)
        return result

    def test_returns_only_active_orders_and_safe_fields_from_fixed_paper_read(self):
        result=self.publish([self.parent,self.child])
        self.assertEqual(self.calls,[ORDERS_URL])
        self.assertEqual(result['open_orders_count'],1)
        row=result['open_orders'][0]
        self.assertEqual((row['side'],row['kind'],row['stop_price_usd'],row['filled_quantity']),
                         ('sell','stop',145,0))
        self.assertNotIn(self.child['id'],json.dumps(result))
        self.assertNotIn('client_order_id',json.dumps(result))

    def test_failed_or_invalid_snapshot_clears_old_rows(self):
        self.assertEqual(self.publish([self.child])['status'],'ok')
        for rows in ([self.child,self.child],[self.child]*500,[{**self.child,'status':'canceled'}],
                     OSError('PRIVATE_PROVIDER_BODY')):
            with self.subTest(kind=type(rows)):
                result=self.publish(rows)
                self.assertEqual(result['status'],'unavailable')
                self.assertNotIn('open_orders',result)
                self.assertNotIn('PRIVATE',json.dumps(result))


if __name__=='__main__':
    unittest.main()
