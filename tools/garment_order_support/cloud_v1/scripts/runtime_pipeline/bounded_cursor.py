"""Bounded file selection and explicit per-source acknowledged-version cursor.
A cursor is not a complete directory observation or a content verification claim.
Only promote it after a verified publication (or a no-write, no-selection cycle).
"""
from __future__ import annotations
from copy import deepcopy
import hashlib,json
from pathlib import Path

SCHEMA='garment_acknowledged_source_cursor/1'
CAP=15
class CursorError(ValueError):pass

def require(ok,code):
    if not ok:raise CursorError(code)
def digest(path):return hashlib.sha256(Path(path).read_bytes()).hexdigest()
def index(inv):
    require(isinstance(inv.get('items'),list),'CURSOR_ITEMS_REQUIRED')
    result={}
    for row in inv['items']:
        key=row.get('token')
        require(isinstance(key,str) and key and key not in result,'CURSOR_DUPLICATE_SOURCE')
        result[key]=row
    return result

def validate_cursor(inv):
    require(inv.get('schema_version')==SCHEMA and inv.get('status')=='ACKNOWLEDGED_CURSOR' and inv.get('complete') is False,'CURSOR_CONTRACT')
    require(not inv.get('errors') and isinstance(inv.get('root'),str),'CURSOR_SCOPE')
    index(inv)
    observed=inv.get('observed_inventory',{})
    p=Path(observed.get('path',''))
    require(p.is_file() and digest(p)==observed.get('sha256'),'CURSOR_OBSERVATION_HASH')
    full=json.loads(p.read_text(encoding='utf-8-sig'))
    require(full.get('complete') is True and full.get('status')=='COMPLETE' and not full.get('errors') and full.get('root')==inv['root'],'CURSOR_OBSERVATION_INCOMPLETE')
    index(full)
    require(isinstance(inv.get('pending'),list),'CURSOR_PENDING_REQUIRED')
    return p

def supported(action):
    return action.get('resource_type')=='file' and Path((action.get('current_metadata') or {}).get('name','')).suffix.lower() in ('.xlsx','.xlsm','.xls')

def partition(actions,cap=CAP):
    require(type(cap) is int and 1<=cap<=CAP,'FETCH_FILE_BUDGET_INVALID')
    wanted=[a for a in actions if a.get('action')=='FETCH_REQUIRED']
    require(len({a.get('source_id') for a in wanted})==len(wanted),'FETCH_DUPLICATE_SOURCE')
    require(all(isinstance(a.get('source_id'),str) and a['source_id'] for a in wanted),'FETCH_SOURCE_ID_REQUIRED')
    ordered=sorted(wanted,key=lambda a:a['source_id'])
    available=[a for a in ordered if supported(a)]
    selected=available[:cap]; ids={a['source_id'] for a in selected}
    pending=[]
    for a in ordered:
        if a['source_id'] in ids:continue
        pending.append({'source_id':a['source_id'],'resource_type':a['resource_type'],
          'reason':'DEFERRED_BATCH_LIMIT' if supported(a) else 'UNSUPPORTED_RESOURCE_REQUIRES_REVIEW',
          'action':deepcopy(a),'acknowledged':False})
    # Resource type switches and missing sources retain their previous version.
    for a in actions:
        if a.get('action') in ('REVIEW_RESOURCE_TYPE_REQUIRED','KEEP_AND_RECHECK_SCOPE','FLAG_SOURCE_MISSING_RETAIN_ARCHIVE'):
            pending.append({'source_id':a['source_id'],'resource_type':a['resource_type'],
               'reason':a['action'],'action':deepcopy(a),'acknowledged':False})
    return selected,pending

def build(previous,current,actions,selected,observed_path):
    old=index(previous); new=index(current)
    require(current.get('complete') is True and current.get('status')=='COMPLETE' and not current.get('errors'),'CURSOR_CURRENT_NOT_COMPLETE')
    require(previous.get('root')==current.get('root'),'CURSOR_ROOT_CHANGED')
    for key in ('scope','query_scope','filters','recursive'):
        require(previous.get(key)==current.get(key),'CURSOR_SCOPE_CHANGED')
    expected,pending=partition(actions)
    require(selected==expected,'CURSOR_SELECTION_CHANGED')
    selected_ids={a['source_id'] for a in selected}
    require(selected_ids<=set(new),'CURSOR_SELECTED_NOT_IN_OBSERVATION')
    action_by={a['source_id']:a for a in actions}
    require(len(action_by)==len(actions) and set(action_by)==set(old)|set(new),'CURSOR_ACTION_COVERAGE')
    result=deepcopy(old)
    for key,item in new.items():
        a=action_by[key]
        # Folder listing is observational only; it never confirms child bytes.
        if key in selected_ids or (item.get('type')=='folder' and a['action']=='DISCOVER_CHILDREN_REQUIRED'):
            result[key]=deepcopy(item)
        elif key in old and a['state'] in ('METADATA_UNCHANGED_CONTENT_UNVERIFIED','CONTENT_UNCHANGED_VERIFIED') and a['action'] not in ('REPARSE_VERIFIED_CONTENT',):
            result[key]=deepcopy(item)
    return {'schema_version':SCHEMA,'status':'ACKNOWLEDGED_CURSOR','complete':False,
       'root':current['root'],**{k:current[k] for k in ('scope','query_scope','filters','recursive') if k in current},
       'errors':[],'items':[result[k] for k in sorted(result)],
       'observed_inventory':{'path':str(Path(observed_path).resolve()),'sha256':digest(observed_path)},
       'selected_source_ids':sorted(selected_ids),'pending':pending,'pending_count':len(pending),
       'semantics':'Acknowledged versions only. Pending new files absent; pending changed files retain prior metadata. Missing sources retained. Does not claim directory/content completeness.'}
