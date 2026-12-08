#!/usr/bin/env python3
"""Build isolated product mutations and require their exact business verdicts."""
from __future__ import annotations

import argparse
import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile

CASES = (
    ('discard-retain-bit', 'mqttiumd/src/codec.rs',
     # The non-mutant build's site since commit ec23f1ff.
     'let retain = flags & 0x20 != 0;', 'let retain = false;',
     'no-targets', 'retained_will_flag_lost_at_open'),
    ('skip-retained-without-targets', 'mqttiumd-store-sqlite/src/lib.rs',
     # The install condition is a named value since commit 6ff8893e.
     'let will_install_retained = retained_mask.is_some() && length > 0 && !expired;',
     'let will_install_retained = retained_mask.is_some() && length > 0 && !expired && (admit.will_source.is_none() || !targets.is_empty());',
     'no-targets', 'will_without_targets_missing_retained_value'),
    # A retained replacement releases its previous payload through the cached
    # inventory since commit 6ff8893e; the mutation frees it while another
    # reference still owes it, as `refs <= 1` after the decrement did before.
    ('release-owed-previous-payload', 'mqttiumd-store-sqlite/src/retained.rs',
     '.prepare_cached("DELETE FROM payloads WHERE id=?1 AND refs=?2")?\n'
     '        .execute(params![payload_bytes.as_slice(), u64_blob(1).as_slice()])?;',
     '.prepare_cached("DELETE FROM payloads WHERE id=?1 AND refs<=?2")?\n'
     '        .execute(params![payload_bytes.as_slice(), u64_blob(2).as_slice()])?;',
     'routing', 'retained_will_replacement_freed_owed_payload'),
    ('leave-committed-will-pending', 'mqttiumd-store-sqlite/src/will.rs',
     'DELETE FROM wills WHERE id=?1 AND state=2', 'UPDATE wills SET state=2 WHERE id=?1 AND state=2',
     'lost-admission', 'retained_will_lost_reply_left_pending_intent'),
    # CONNECT and the writer's Open guard share this durable lookup.
    ('allow-reconnect-before-will', 'mqttiumd-store-sqlite/src/will.rs',
     'Ok(found)', 'Ok(found && false)',
     'pressure', 'retained_will_reconnect_overtook_pending_write'),
)

# The retained_will_reception cases frozen by decision 0044 (see frozen_pressure).
FROZEN = {'pressure': 'case frozen: quota changed by decision 0051 (retained_topics 32 \u2192 4096)'}


def main(args):
    daemon = Path(__file__).resolve().parents[1]
    repo = daemon.parent
    out = args.out.resolve()
    if out.is_relative_to(repo) or subprocess.check_output(['git', 'status', '--porcelain'], cwd=repo).strip():
        raise ValueError('use a clean checkout and an output directory outside it')
    out.mkdir(parents=True)
    sha = subprocess.check_output(['git', 'rev-parse', 'HEAD'], cwd=repo, text=True).strip()
    env = dict(os.environ, CARGO_PROFILE_DEV_DEBUG='0', CARGO_INCREMENTAL='0')
    target = args.target.resolve()
    manifest = {'source_revision': sha, 'status': 'FAIL', 'mutants': []}

    def save():
        (out / 'receipt.json').write_text(json.dumps(manifest, indent=2) + '\n')

    with tempfile.TemporaryDirectory(prefix='mqttiumd-retained-will-mutant-') as temporary:
        worktree = Path(temporary) / 'repo'
        subprocess.run(['git', 'worktree', 'add', '--detach', str(worktree), sha], cwd=repo, check=True)
        try:
            for name, filename, original, mutated, case, reason in CASES:
                directory = out / name
                directory.mkdir()
                if case in FROZEN:
                    # Decision 0044: this control is read only through a frozen
                    # case; it is recorded as not exercised and not built.
                    manifest['mutants'].append({'name': name, 'criterion': name, 'case': case, 'expected': reason,
                                                'status': 'NOT_EXERCISED', 'not_exercised': FROZEN[case],
                                                'detected': None})
                    save()
                    print(f'{name} NOT_EXERCISED: {FROZEN[case]}', flush=True)
                    continue
                path = worktree / 'mqttiumd/crates' / filename
                source = path.read_text()
                if source.count(original) != 1:
                    raise ValueError(f'{name} injection site changed')
                changed = source.replace(original, mutated, 1)
                path.write_text(changed)
                try:
                    hooks = case == 'lost-admission'
                    build = ['cargo', 'build', '--locked', '-p', 'mqttiumd', '--target-dir', str(target)]
                    if hooks:
                        build += ['--features', 'test-hooks']
                    with (directory / 'build.log').open('w') as log:
                        subprocess.run(build, cwd=worktree / 'mqttiumd', env=env, stdout=log,
                                       stderr=subprocess.STDOUT, check=True, timeout=180)
                    binary = target / 'debug/mqttiumd'
                    args_cli = ['--binary', str(binary), '--out', str(directory / 'exercise'), '--case', case]
                    if hooks:
                        driver = 'will_boundaries.py'
                        args_cli += ['--binary-source-head', sha, '--retained']
                    else:
                        driver = 'retained_will_reception.py'
                        args_cli += ['--source', sha]
                    with (directory / 'exercise.log').open('w') as log:
                        status = subprocess.run([sys.executable, str(daemon / 'tests/system' / driver), *args_cli],
                                                stdout=log, stderr=subprocess.STDOUT, timeout=35).returncode
                    receipt = json.loads((directory / 'exercise/receipt.json').read_text())
                    verdict = receipt.get('failure', {}).get('code')
                    record = {'name': name, 'case': case, 'exit': status, 'expected': reason, 'observed': verdict,
                              'detected': status == 1 and verdict == reason,
                              'mutated_file_sha256': hashlib.sha256(changed.encode()).hexdigest(),
                              'binary_sha256': hashlib.sha256(binary.read_bytes()).hexdigest(),
                              'features': ['test-hooks'] if hooks else []}
                    manifest['mutants'].append(record)
                    save()
                    if not record['detected']:
                        raise ValueError(f'{name} expected {reason}, observed {verdict}')
                    print(f'{name} detected {verdict}', flush=True)
                finally:
                    path.write_text(source)
            manifest['status'] = 'PASS'
            save()
        finally:
            subprocess.run(['git', 'worktree', 'remove', str(worktree)], cwd=repo, check=True)


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('out', type=Path)
    parser.add_argument('--target', type=Path, required=True)
    main(parser.parse_args())
