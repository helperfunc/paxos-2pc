from pathlib import Path
import hashlib,json,shutil
O=Path(__file__).resolve().parent; R=O.parents[2]; P=O/'provenance';P.mkdir(exist_ok=True)
sha=lambda p:hashlib.sha256(p.read_bytes()).hexdigest()
files={
 'verification.json':'.scratch/codex_review/p3_reverify_20260913/verification.json',
 'durability_contract.md':'.scratch/codex_review/p3_durable_20260912/contract.md',
 'durability_review.md':'.scratch/codex_review/p3_durable_20260912/review.md',
 'storage_review.md':'.scratch/codex_review/p3_storage_20260912/review.md',
 'go_full_tests.txt':'.scratch/codex_review/p3_reverify_20260913/go/20260913_185141/full_tests.txt',
 'go_vet.txt':'.scratch/codex_review/p3_reverify_20260913/go/20260913_185141/vet.txt',
 'go_cli_verification.json':'.scratch/codex_review/p3_durable_20260912/go_cli_20260913_145430/verification.json',
 'cpp_verification.json':'.scratch/codex_review/p3_reverify_20260913/cpp/verification.json',
 'cpp_cli_verification.json':'.scratch/codex_review/p3_reverify_20260913/cpp/cpp_cli_20260913_145240/verification.json',
 'independent_report_check.json':'.scratch/codex_review/p3_report_storage_20260913/independent_docx_check.json',
 'independent_report_review.md':'.scratch/codex_review/p3_report_storage_20260913/raw_review.md',
 'report_text_qa.json':'tmp/pdfs/p3-storage-refresh-20260913/text_qa.json',
 'report_visual_qa.json':'tmp/pdfs/p3-storage-refresh-20260913/visual_content_review.json',
 'root_visual_review.json':'tmp/pdfs/p3-storage-refresh-20260913/root_visual_review.json',
 'author_visual_review.json':'tmp/pdfs/p3-storage-refresh-20260913/author_visual_review.json',
}
for suite in ['unit','system','process','durable','baseline']:
 files['cpp_'+suite+'.log']='.scratch/codex_review/p3_reverify_20260913/cpp/'+suite+'.log'
records=[]
for name,rel in files.items():
 src=R/rel;dst=P/name;shutil.copy2(src,dst)
 records.append({'file':'provenance/'+name,'source_relative_path':rel,'sha256':sha(src)})
(P/'evidence_manifest.json').write_text(json.dumps(records,indent=2)+'\n')
(P/'README.md').write_text('These are unchanged copies of validation evidence recorded before report capture. The original absolute paths inside JSON identify the local run; this directory supplies the cited verification records and test summaries for portable review. The evidence_manifest.json maps each copy to its original location and SHA-256. Default report captures do not use --durable or --resume.\n')
print('Copied',len(records),'provenance files')
