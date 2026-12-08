"""Offline contract tests. No network, credentials or database clients."""
from pathlib import Path
import copy,json,sys,tempfile,unittest
from unittest.mock import patch
ROOT=Path(__file__).resolve().parents[1]
sys.path.insert(0,str(ROOT/'scripts'))
sys.path.insert(0,str(ROOT/'scripts/runtime_pipeline'))
sys.path.insert(0,str(ROOT/'scripts/runtime_pipeline/tools'))
import bounded_cursor as b
import plan_refresh as planner
import cloud_job as job
import test_cloud_job as fixture
from test_cloud_job import SyntheticOperations

def item(k,version='1',type='file'):
    return {'token':k,'type':type,'name':k+('.xlsx' if type=='file' else ''),'created_time':'1','modified_time':version}
def inventory(items):return {'status':'COMPLETE','complete':True,'pages':1,'errors':[],'root':'SyntheticRoot','items':items}

class CursorTests(unittest.TestCase):
    def setUp(self):self.temp=tempfile.TemporaryDirectory();self.root=Path(self.temp.name)
    def tearDown(self):self.temp.cleanup()
    def run_batch(self,old,new):
        actions,_=planner.plan_documents(old,new)
        selected,pending=b.partition(actions)
        path=self.root/('obs_'+str(len(list(self.root.iterdir())))+'.json');path.write_text(json.dumps(new))
        cursor=b.build(old,new,actions,selected,path)
        return actions,selected,pending,cursor
    def test_01_limit_and_stable_order(self):
        new=inventory([item(f'F{x:03}') for x in reversed(range(31))])
        _,s,q,c=self.run_batch(inventory([]),new)
        self.assertEqual([a['source_id'] for a in s],[f'F{x:03}' for x in range(15)])
        self.assertEqual(len(q),16);self.assertEqual(len(c['items']),15)
    def test_02_multiple_batches_never_drop_remaining(self):
        new=inventory([item(f'F{x:03}') for x in range(31)]+[item('SheetA',type='sheet')])
        cursor=inventory([]);counts=[];selected=[]
        for _ in range(4):
            _,s,q,cursor=self.run_batch(cursor,new);counts.append(len(s));selected.extend(a['source_id'] for a in s)
        self.assertEqual(counts,[15,15,1,0]);self.assertEqual(len(set(selected)),31)
        self.assertEqual([x['source_id'] for x in q],['SheetA']);self.assertNotIn('SheetA',b.index(cursor))
    def test_03_changed_deferred_keeps_old_version(self):
        old=inventory([item('Z','1')]);new=inventory([item(f'A{x:02}') for x in range(15)]+[item('Z','2')])
        _,s,q,c=self.run_batch(old,new);self.assertEqual(b.index(c)['Z']['modified_time'],'1')
        _,s2,_,c2=self.run_batch(c,new);self.assertEqual([a['source_id'] for a in s2],['Z']);self.assertEqual(b.index(c2)['Z']['modified_time'],'2')
    def test_04_same_source_revised_again_still_fetches(self):
        _,_,_,c=self.run_batch(inventory([]),inventory([item('F')]))
        _,s,_,c2=self.run_batch(c,inventory([item('F','3')]))
        self.assertEqual(len(s),1);self.assertEqual(b.index(c2)['F']['modified_time'],'3')
    def test_05_unsupported_retained_separate_queue(self):
        _,s,q,c=self.run_batch(inventory([]),inventory([item('F'),item('S',type='sheet')]))
        self.assertEqual(len(s),1);self.assertEqual(q[0]['reason'],'UNSUPPORTED_RESOURCE_REQUIRES_REVIEW');self.assertFalse(c['complete'])
    def test_06_resource_type_change_keeps_old(self):
        _,s,q,c=self.run_batch(inventory([item('S')]),inventory([item('S',type='sheet')]))
        self.assertEqual(s,[]);self.assertEqual(q[0]['reason'],'REVIEW_RESOURCE_TYPE_REQUIRED');self.assertEqual(b.index(c)['S']['type'],'file')
    def test_07_missing_keeps_prior_not_deleted(self):
        _,s,q,c=self.run_batch(inventory([item('F')]),inventory([]))
        self.assertIn('F',b.index(c));self.assertEqual(q[0]['reason'],'FLAG_SOURCE_MISSING_RETAIN_ARCHIVE')
    def test_22_missing_reappears_changed_is_still_fetchable(self):
        _,_,_,c=self.run_batch(inventory([item('F')]),inventory([]))
        _,s,q,c2=self.run_batch(c,inventory([item('F','2')]))
        self.assertEqual([a['source_id'] for a in s],['F']);self.assertEqual(q,[])
        self.assertEqual(b.index(c2)['F']['modified_time'],'2')
    def test_08_folders_not_consume_file_budget(self):
        _,s,_,c=self.run_batch(inventory([]),inventory([item('Dir',type='folder'),item('F')]))
        self.assertEqual(len(s),1);self.assertEqual(len(c['items']),2)
    def test_09_duplicate_actions_rejected(self):
        actions,_=planner.plan_documents(inventory([]),inventory([item('F')]))
        with self.assertRaisesRegex(b.CursorError,'DUPLICATE'):b.partition(actions*2)
    def test_10_tampered_observed_inventory_rejected(self):
        _,_,_,c=self.run_batch(inventory([]),inventory([item('F')]))
        b.validate_cursor(c);Path(c['observed_inventory']['path']).write_text('{}')
        with self.assertRaisesRegex(b.CursorError,'OBSERVATION_HASH'):b.validate_cursor(c)
    def test_11_changed_selection_rejected(self):
        old=inventory([]);new=inventory([item('F')]);actions,_=planner.plan_documents(old,new)
        p=self.root/'x.json';p.write_text(json.dumps(new))
        with self.assertRaisesRegex(b.CursorError,'SELECTION_CHANGED'):b.build(old,new,actions,[],p)
    def test_12_incomplete_observation_blocks(self):
        old=inventory([]);new=inventory([item('F')]);new['complete']=False
        a,_=planner.plan_documents(old,new);s,_=b.partition(a)
        with self.assertRaisesRegex(b.CursorError,'NOT_COMPLETE'):b.build(old,new,a,s,self.root/'x')
    def test_13_scope_change_blocks(self):
        old=inventory([]);new=inventory([item('F')]);new['root']='Other';a,_=planner.plan_documents(old,new);s,_=b.partition(a)
        with self.assertRaisesRegex(b.CursorError,'ROOT_CHANGED'):b.build(old,new,a,s,self.root/'x')
    def test_14_budget_cannot_increase(self):
        with self.assertRaisesRegex(b.CursorError,'BUDGET_INVALID'):b.partition([],16)
    def test_15_original_inputs_unchanged(self):
        old=inventory([item('F')]);new=inventory([item('F','2'),item('S',type='sheet')]);before=copy.deepcopy((old,new))
        self.run_batch(old,new);self.assertEqual((old,new),before)
    def test_16_zero_fetch_unknown_content_not_claimed_verified(self):
        old=inventory([item('F')]);_,s,q,c=self.run_batch(old,copy.deepcopy(old))
        self.assertEqual(s,[]);self.assertFalse(c['complete']);self.assertIn('Does not claim',c['semantics'])

class CloudQueueTests(unittest.TestCase):
    setUp=fixture.CloudJobTests.setUp
    tearDown=fixture.CloudJobTests.tearDown
    def queued_ops(self,publish_status='COMMITTED_VERIFIED',prepared=True):
        ops=SyntheticOperations(publish_status=publish_status,prepared=prepared);old=ops.stage
        def stage(cfg,out,kind,prior=None):
            result=old(cfg,out,kind,prior)
            if kind=='PREPARE':
                path=Path(out)/'pending_sources.json';job.write(path,{'items':[{'source_id':'SyntheticPending','reason':'DEFERRED_BATCH_LIMIT'}]})
                result.update(pending_fetch_count=1,pending_fetch_queue=str(path),pending_fetch_sha256=job.sha(path),source_scope_status='PARTIAL_PENDING',selected_source_ids=['SyntheticDone'] if prepared else [])
            return result
        ops.stage=stage;return ops
    def test_17_success_preserves_queue_in_receipt_and_state(self):
        result=job.run(self.config,execute=True,ops=self.queued_ops())
        self.assertEqual(result['status'],'COMMITTED_VERIFIED');self.assertEqual(result['pending_fetch_count'],1)
        state=job.read(self.state_root/'state.json');self.assertEqual(state['pending_fetch_count'],1);self.assertEqual(state['source_scope_status'],'PARTIAL_PENDING')
    def test_18_no_supported_files_no_publish_and_visible_pending(self):
        ops=self.queued_ops(prepared=False);result=job.run(self.config,execute=True,ops=ops)
        self.assertEqual(result['status'],'NO_SUPPORTED_INCREMENT_PENDING_REVIEW');self.assertFalse(any(x[0]=='publish' for x in ops.calls))
    def test_19_commit_unknown_preserves_old_cursor(self):
        old={'inventory':job.spec(self.initial)};job.write(self.state_root/'state.json',old)
        result=job.run(self.config,execute=True,ops=self.queued_ops(publish_status='COMMIT_UNKNOWN'))
        self.assertEqual(result['status'],'BLOCKED');self.assertFalse(result['cursor_advanced']);self.assertEqual(job.read(self.state_root/'state.json'),old)
        self.assertTrue((self.state_root/'pending_publication.json').exists())
    def test_20_publish_failure_never_advances_queue(self):
        old={'inventory':job.spec(self.initial)};job.write(self.state_root/'state.json',old)
        result=job.run(self.config,execute=True,ops=self.queued_ops(publish_status='ROLLED_BACK_VERIFIED'))
        self.assertEqual(job.read(self.state_root/'state.json'),old);self.assertFalse(result['cursor_advanced'])
    def test_21_queue_tamper_stops_before_publication(self):
        ops=self.queued_ops();old=ops.stage
        def stage(*args,**kwargs):
            res=old(*args,**kwargs)
            if res.get('pending_fetch_queue'):Path(res['pending_fetch_queue']).write_text('{}')
            return res
        ops.stage=stage;result=job.run(self.config,execute=True,ops=ops)
        self.assertEqual(result['error_code'],'PENDING_QUEUE_CHANGED');self.assertFalse(any(x[0]=='publish' for x in ops.calls))

if __name__=='__main__':unittest.main()
