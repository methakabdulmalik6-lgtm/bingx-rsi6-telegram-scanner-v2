"""Offline full-universe partition, global queue and strict coverage gates."""
import unittest
from tools.p192_full_market import shards, inventory, choose_work, summarize
from tools.p19_hybrid import Engine
from tools.p183_scope import USER_EXCLUDED
from test_p19_hybrid import T, raw, snapshot

class FullCoverageTests(unittest.TestCase):
    def test_546_shard_partition(self):
        selected=[f'COIN{i:04d}-USDT' for i in range(546)]
        result=shards(selected)
        self.assertEqual([len(g) for g in result],[100,100,100,100,100,46])
        self.assertEqual([s for group in result for s in group],selected)
    def test_no_duplicate_exclusion_or_oversize(self):
        for values,size in [(['BTC-USDT']*2,100),(['BTC-USDT'],101),([],100),(list(USER_EXCLUDED),100)]:
            with self.assertRaises(ValueError):shards(values,size)
    def test_inventory_user_exclusions(self):
        rows=[dict(symbol=s,currency='USDT',status=1) for s in sorted(USER_EXCLUDED|{'BTC-USDT','TA-USDT'})]
        schedule=[dict(symbol='NCSKDECK2USD-USDT',contractType='nonCryptoStock',marketStatus='open')]
        selected,meta=inventory(rows,schedule)
        self.assertEqual(selected,['BTC-USDT','TA-USDT'])
        self.assertEqual(meta['classification_counts']['excluded_user'],4)
        self.assertNotIn('TA-USDT',meta['explicit_exclusions'])
        self.assertNotIn('TA-USDT',meta['exclusions_present_in_active'])
    def test_global_candidate_priority(self):
        a,b=Engine(['A-USDT']),Engine(['B-USDT'])
        a.enqueue('A-USDT','audit',T)
        b.enqueue('B-USDT','candidate',T+1)
        e,job=choose_work([a,b],T+2)
        self.assertIs(e,b)
        self.assertEqual(job,('B-USDT','candidate',T+1))
    def ready(self,s):
        e=Engine([s]);e.seed(s,snapshot());e.acks.add(s)
        e.observe(s,raw(T),T+2)
        e.confirm(s,'audit',T+1,snapshot(),T+3)
        return e
    def test_all_current_full_gate(self):
        selected=['A-USDT','B-USDT'];engines=[self.ready(s) for s in selected]
        r=summarize(engines,selected,selected,T+4)
        self.assertTrue(r['data_passed'])
        self.assertEqual(r['fresh'],2)
    def test_never_hide_missing_or_stale(self):
        selected=['A-USDT','B-USDT'];a=self.ready(selected[0]);b=self.ready(selected[1])
        b.last[selected[1]]=(raw(T),T-40000)
        r=summarize([a,b],selected,selected,T+4)
        self.assertFalse(r['data_passed'])
        self.assertEqual(r['missing_fresh'],[selected[1]])
        self.assertEqual(r['expected'],2)
    def test_transport_not_data_pass_when_audit_missing(self):
        s='A-USDT';e=self.ready(s);e.verified.clear()
        r=summarize([e],[s],[s],T+4)
        self.assertTrue(r['transport_passed']);self.assertFalse(r['data_passed'])
        self.assertEqual(r['audit_missing'],[s])
    def test_duplicate_shard_rejected(self):
        e=self.ready('A-USDT')
        with self.assertRaises(ValueError):summarize([e,e],['A-USDT'],[],T+4)
    def test_stale_previous_hour_never_counted(self):
        s='A-USDT';e=self.ready(s)
        r=summarize([e],[s],[s],T+3600001)
        self.assertFalse(r['transport_passed'])
        self.assertEqual(r['missing_ready_history'],[s])
