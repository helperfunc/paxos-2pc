from pathlib import Path
import hashlib,json,re,zipfile
from xml.etree import ElementTree as E
O=Path(__file__).resolve().parent;R=O.parents[2];W=R/'tmp/pdfs/p3-storage-refresh-20260913'
sha=lambda p:hashlib.sha256(p.read_bytes()).hexdigest()
manifest=json.loads((O/'manifest.json').read_text());parsed=json.loads((O/'parsed_capture.json').read_text())['runs']
assert len(manifest['runs'])==12
assert all(x['exit_code']==0 and not x['timed_out'] for x in manifest['runs'])
assert all('--durable' not in x['argv'] and '--resume' not in x['argv'] for x in manifest['runs'])
assert all(p['finished'] and not p['warnings'] for p in parsed.values())
assert sum(len(c['benchmarks']) for p in parsed.values() for c in p['cases'].values())==36
assert len({n for p in parsed.values() for n in p['cases']})==15
starts=[x['start_utc'] for x in manifest['runs']];ends=[x['end_utc'] for x in manifest['runs']]
assert all(ends[i]<=starts[i+1] for i in range(11))
provenance=json.loads((O/'provenance/evidence_manifest.json').read_text())
assert all(sha(O/x['file'])==x['sha256'] for x in provenance)
d=W/'CSE535-F25-Project-3-Report-filled.docx'
if d.exists():
 with zipfile.ZipFile(d) as z:
  t=' '.join(E.fromstring(z.read('word/document.xml')).itertext())
 for q in ['Optional process restart durability','neither --durable nor --resume is enabled','149 Go top-level tests','150 C++ test cases','166163 assertions','n21 in Go and n22 in C++','record 3002 at failed n4','record 6001 at failed n7']:
  assert q in t,q
files=[]
for p in sorted(O.rglob('*')):
 if p.is_file() and 'data' not in p.relative_to(O).parts and p.suffix in ['.txt','.json','.md','.py'] and p.name not in ['portable_index.json','refresh_verification.json']:
  files.append({'file':p.relative_to(O).as_posix(),'sha256':sha(p),'bytes':p.stat().st_size})
(O/'portable_index.json').write_text(json.dumps({'scope':'Default class mode report observations and separate validation evidence; runtime databases are excluded.','files':files},indent=2)+'\n')
result={'passed':True,'captures':12,'cases':15,'benchmark_repetitions':36,'captured_serially':True,'all_default_class_mode':True,'parser_warnings':False,'durability_evidence_files':len(provenance),'docx_sha256':sha(d) if d.exists() else None}
(O/'refresh_verification.json').write_text(json.dumps(result,indent=2)+'\n');print(result)
