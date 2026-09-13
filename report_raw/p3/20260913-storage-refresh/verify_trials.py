"""Independently check every Case15 reply, queried balance and node inspection."""
from pathlib import Path
import json
import re
from parse_capture import parse_run

OUT = Path(__file__).resolve().parent
checks = []
for root in ['.']:
    for folder in [OUT/'go_case15',OUT/'cpp_case15']:
        if not folder.is_dir() or not (folder / 'manifest.json').exists():
            continue
        run = parse_run(folder)
        case = run['cases']['15']
        expected = {}
        for row in case['transaction_outcomes']['rows']:
            if row['outcome'] != 'success':
                continue
            a, b, amount = [int(v) for v in row['request'].strip('()').split(',')]
            expected[a] = expected.get(a, 10) - amount
            expected[b] = expected.get(b, 10) + amount
        balances = []
        for item, values in case['table_balances'].items():
            shard = (int(item) - 1) // 1800
            nodes = [f'n{shard * 5 + i}' for i in range(1, 6)]
            assert set(values) == set(nodes), (folder.name, item, values)
            for i, node in enumerate(nodes, 1):
                wanted = expected.get(int(item), 10) if i <= 3 else 10
                balances.append({'item': item, 'node': node, 'actual': values[node],
                                 'expected': wanted, 'pass': values[node] == wanted})
        statuses = re.findall(r'(?m)^\s*(n\d+): failed=(true|false) leader=(true|false)', case['status_text'])
        assert len(statuses) == 25, (folder.name, statuses)
        failed = {node for node, status, _ in statuses if status == 'true'}
        assert failed == {f'n{cl * 5 + i}' for cl in range(5) for i in (4, 5)}, folder.name
        final = True
        checks.append({'run': folder.relative_to(OUT).as_posix(), 'final_build_trial': final,
                       'all_25_statuses': True, 'queried_balance_count': len(balances),
                       'balances_follow_successful_transfers': all(b['pass'] for b in balances),
                       'balance_mismatches': [b for b in balances if not b['pass']],
                       'outcomes': case['transaction_outcomes']['counts_by_kind'],
                       'parser_warnings': run['warnings']})
result = {'trials': checks, 'final_trial_plan_complete': len(checks) == 2,
          'all_balance_checks_pass': all(c['balances_follow_successful_transfers'] for c in checks),
          'all_final_trials_commit_ten': all(c['outcomes']['transfer'] == {'success': 10} for c in checks if c['final_build_trial'])}
(OUT / 'trial_quality.json').write_text(json.dumps(result, indent=2) + '\n', encoding='utf-8')
print(json.dumps({'trials': len(checks), 'all_balance_checks_pass': result['all_balance_checks_pass'],
                  'all_final_trials_commit_ten': result['all_final_trials_commit_ten']}, indent=2))
