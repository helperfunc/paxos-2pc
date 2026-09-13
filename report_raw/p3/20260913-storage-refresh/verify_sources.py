from pathlib import Path
import hashlib,json
O=Path(__file__).resolve().parent;R=O.parents[2]
sha=lambda p:hashlib.sha256(p.read_bytes()).hexdigest()
records={}
for lang in ['go','cpp']:
 p=O/f'{lang}_provenance.json';d=json.loads(p.read_text());base=Path(d['source_root'])
 checks=[{'path':str(base/rel),'expected_sha256':h,'actual_sha256':sha(base/rel),'match':sha(base/rel)==h} for rel,h in d['source_sha256'].items()]
 records[lang]={'build_manifest':str(p),'all_match':all(c['match'] for c in checks),'checks':checks,'binary_match':sha(Path(d['binary']))==d['binary_sha256']}
(O/'source_verification.json').write_text(json.dumps(records,indent=2)+'\n')
assert all(v['all_match'] and v['binary_match'] for v in records.values())
print({lang:len(v['checks']) for lang,v in records.items()})
