"""Focused identity and SSH dependency-order regression tests; no real services."""
import sys,json,types,unittest
from pathlib import Path
from unittest.mock import patch,Mock
sys.path.insert(0,str(Path(__file__).resolve().parents[1]/'scripts'))
from publisher import adapter
class Conn:
 def __init__(self,identity):self.identity=identity;self.last='';self.closed=False;self.rollbacks=0
 def cursor(self):return self
 def __enter__(self):return self
 def __exit__(self,*args):pass
 def execute(self,sql,*args):self.last=sql
 def fetchone(self):return self.identity if self.last.startswith('SELECT @@server_uuid') else ('Ssl_cipher','TLS_TEST')
 def close(self):self.closed=True
 def rollback(self):self.rollbacks+=1
class IdentityRebindTests(unittest.TestCase):
 def check(self,identity,allowed):
  worker=adapter.load_worker();c=Conn(identity);driver=Mock();driver.connect.return_value=c
  with patch.dict(sys.modules,{'pymysql':driver}),patch.object(worker.provider,'load_connection_config',return_value=({},{})):
   if allowed:self.assertIs(worker.factory(),c)
   else:
    with self.assertRaisesRegex(ValueError,'TARGET_IDENTITY_CHANGED'):worker.factory()
  self.assertEqual(c.closed,not allowed)
 def test_confirmed_new_uuid_accepted(self):self.check(('0b5a3386-e8c8-11f1-aaa2-00163e1bf1a0','lingxing','8.0.36'),True)
 def test_old_uuid_no_longer_accepted(self):self.check(('5ee7874b-89d2-11ef-83b6-00163e025678','lingxing','8.0.36'),False)
 def test_wrong_schema_still_rejected(self):self.check((adapter.UUID,'other','8.0.36'),False)
 def test_wrong_version_still_rejected(self):self.check((adapter.UUID,'lingxing','9.0.0'),False)
 def test_old_payload_refused_before_factory(self):
  w=adapter.load_worker()
  with patch.object(w,'factory') as factory:
   with self.assertRaisesRegex(ValueError,'PAYLOAD_TARGET_MISMATCH'):w.execute_payload({'schema':'lingxing','server_uuid':'5ee7874b-89d2-11ef-83b6-00163e025678','action':'snapshot'})
   factory.assert_not_called()
 def test_ssh_sorted_json_loads_dependencies_before_worker(self):
  def fake_run(command,input,**kwargs):
   source=input.decode();prefix=source.split("r=sys.modules['scheduled_publisher_worker'].execute_payload",1)[0]
   self.assertNotIn('execute_payload',prefix)
   scope={}
   with patch.dict(sys.modules),patch('socket.create_connection',side_effect=AssertionError('NO_NETWORK')):
    for n in adapter.PINNED_ORDER+('scheduled_publisher_worker',):sys.modules.pop(n,None)
    exec(compile(prefix,'SSH_TEST','exec'),scope)
    self.assertTrue(set(adapter.PINNED_ORDER+('scheduled_publisher_worker',)).issubset(sys.modules))
   return types.SimpleNamespace(stdout=b'{"status":"TEST_ONLY"}',stderr=b'',returncode=0)
  with patch.object(adapter.subprocess,'run',side_effect=fake_run):
   result,transport=adapter.transport_run({'action':'snapshot'},'ssh')
  self.assertEqual(result['status'],'TEST_ONLY');self.assertEqual(transport['attempts'],1)
if __name__=='__main__':unittest.main()
