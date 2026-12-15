"""Validate observations made by the preserved direct DTMF machine code."""
from pathlib import Path
import hashlib
import json

HERE = Path(__file__).resolve().parent
HIA_ROOT = HERE.parent
FIXTURE = HERE / 'data/dtmf_assets_auto_original_native.json'
DIRECT_SHA256 = 'f2b7eb5e101ad984cf90e8c824b8deec22f88e08cee4c0c01e1cb1af80f080e5'
ORIGINAL_DEPS = ['audio/wav', 'numeric/float64_ops', 'audio/sinc_math', 'audio/sinc', 'crypto/sha256']


def digest(raw):
    return hashlib.sha256(raw).hexdigest()


def canonical(value):
    return json.dumps(value, sort_keys=True, separators=(',', ':'), ensure_ascii=True).encode()


def validate(data, specs):
    if (data.get('schema') != 'pipecat.hia.dtmf-assets-auto-qualification.v1'
            or data.get('status') != 'PASS' or data.get('all_state_work_output_exact') is not True
            or data.get('original_fixture_sha256') != digest((HERE / 'data/dtmf_assets_original.json').read_bytes())
            or data.get('recorder_sha256') != digest((HERE / 'qualify_dtmf_assets_auto.py').read_bytes())
            or data.get('pack_sha256') != digest((HIA_ROOT / 'audio/assets/dtmf.pack').read_bytes())):
        raise ValueError('incomplete or unbound direct-native DTMF qualification')
    cases = data.get('cases')
    if (not isinstance(cases, list) or [x.get('input') for x in cases] != specs
            or data.get('observations_sha256') != digest(canonical(cases))):
        raise ValueError('direct-native DTMF output observations changed')
    recovery = data.get('recovery')
    if recovery is not None:
        count = recovery['completed_cases']
        if (recovery.get('schema') != 'pipecat.hia.dtmf-assets-auto-recovery.v1'
                or recovery.get('recorder_sha256') != digest((HERE / 'recover_dtmf_assets_auto.py').read_bytes())
                or type(count) is not int or not 0 < count < len(cases)
                or recovery['prefix_observations_sha256'] != digest(canonical(cases[:count]))):
            raise ValueError('native recovery recorder or completed prefix changed')
        partial = {key: value for key, value in data.items() if key != 'recovery'}
        partial.update(status='RUNNING', all_state_work_output_exact=False, cases=cases[:count],
                       observations_sha256=recovery['prefix_observations_sha256'])
        raw_partial = (json.dumps(partial, indent=2, sort_keys=True) + '\n').encode()
        if recovery['partial_sha256'] != digest(raw_partial):
            raise ValueError('original completed native observations changed during recovery')
    receipt = data['baseline_receipt']
    if (receipt.get('schema') != 'pipecat.hia.module-build.v1'
            or receipt.get('module') != 'audio/dtmf_assets'
            or receipt.get('status') != 'NATIVE_EMITTED'
            or receipt.get('source_sha256') != DIRECT_SHA256
            or digest((HIA_ROOT / 'audio/dtmf_assets.direct.hia.in').read_bytes()) != DIRECT_SHA256
            or receipt.get('compiler', {}).get('lock_sha256') != digest((HIA_ROOT / 'toolchain.lock.json').read_bytes())):
        raise ValueError('direct-native DTMF baseline identity changed')
    inputs = receipt['inputs']
    if [row['module'] for row in inputs] != ORIGINAL_DEPS + ['audio/dtmf_assets']:
        raise ValueError('direct-native DTMF baseline closure changed')
    for row in inputs[:-1]:
        stem = HIA_ROOT / row['module']
        if (row['source_sha256'] != digest(stem.with_suffix('.hia').read_bytes())
                or row['abi_sha256'] != digest(stem.with_suffix('.abi.json').read_bytes())):
            raise ValueError('direct-native DTMF original dependency changed')
    if inputs[-1]['source_sha256'] != DIRECT_SHA256:
        raise ValueError('direct-native DTMF baseline input changed')
    claims = receipt['artifacts']['shared']['claims']
    if claims.get('direct_machine_code') is not True or any(claims.get(k) is not False for k in
            ('fallback_used', 'c_codegen_used', 'rust_codegen_used', 'llvm_codegen_used', 'assembler_used')):
        raise ValueError('baseline was not direct HIA machine code')
    for row in cases:
        if (row['status'] != 2 * ((row['input']['rate'] + 1) // 2)
                or row['output_bytes'] != row['status'] + 17 or row['work_bytes'] != 112
                or row['original_max_lsb_error'] not in (0, 1)):
            raise ValueError('invalid direct-native DTMF observation shape')
        for name in ('state_sha256', 'output_sha256', 'work_sha256', 'pcm_sha256'):
            if len(bytes.fromhex(row[name])) != 32:
                raise ValueError('invalid direct-native DTMF digest')
    return cases


def load(specs):
    return validate(json.loads(FIXTURE.read_text()), specs)


def compare(row, state, output, work, status):
    if (status != row['status'] or len(state) != row['state_bytes']
            or len(output) != row['output_bytes'] or len(work) != row['work_bytes']
            or digest(state) != row['state_sha256'] or digest(output) != row['output_sha256']
            or digest(work) != row['work_sha256'] or digest(output[:status]) != row['pcm_sha256']):
        raise AssertionError(('direct-native DTMF full-state control mismatch', row['input']))
