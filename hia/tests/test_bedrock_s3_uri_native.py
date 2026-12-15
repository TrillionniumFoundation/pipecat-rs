"""S3 URI predicate against complete unchanged original Bedrock prepare."""
from __future__ import annotations
import copy, ctypes as C, gzip, hashlib, json, os, random, shutil, struct
import subprocess, sys, unittest
from pathlib import Path
from native import Buffer, HIA_ROOT, load_module
import bedrock_body_build_oracle as original
import bedrock_s3_uri_cases as corpus

HERE = Path(__file__).resolve().parent
MAX = 1 << 20
BAD, URI = 0x80000f01, 0x80000f10
ERROR = 'invalid request: invalid Bedrock S3 URI'
SCHEMA = 'pipecat.hia.bedrock-s3-uri-original.v1'
FIXTURE = HERE / 'data/bedrock_s3_uri_original.json.gz'
CORPUS = HERE / 'bedrock_s3_uri_cases.py'

def independent_cases():
    rows = []; seen = {uri for _, uri in corpus.cases()}
    def add(label, uri):
        if uri in seen: return
        if not uri.startswith('s3://'): raise ValueError('independent URI lacks source branch prefix')
        seen.add(uri); rows.append((label + '/' + str(len(rows)), uri))
    for host in ('127.1', '0xdeadbeef', '256.999.999.999', '999999999999999999999999',
                 '%2F', '%3A', '%40', '%5B::1%5D', '%FF', '%E9', 'a\x7fb', 'é😀中',
                 '[::ffff:0.0.0.0]', '[1:2:3:4:5:6:255.255.255.255]', '[1:2:3:4:5::0.0.0.0]'):
        for authority in (host, '@' + host, ':@' + host, '\t:\n@\r' + host):
            for tail in ('', '/a@b', '/a\\b', '/%3F%23', ':00065535\\path', ':00065536/key'):
                add('authority-combinations', 's3://' + authority + tail)
    for count in (0, 1, 2, 3, 4, 5, 6, 7, 8, 9):
        for pad in ('0', '0000', '00000', 'ffff', 'FFFF', 'g'):
            pieces = ':'.join([pad] * count)
            for text in (pieces, '::' + pieces, pieces + '::', '1::' + pieces):
                add('ipv6-piece-combinations', 's3://[' + text + ']/x')
    bases = ['s3://bucket/key', 's3://:@bucket:65535/key', 's3://[::1]/key',
             's3://[2001:db8:abcd::1]:80/key', 's3://[::ffff:192.0.2.1]/key',
             's3://bucket:0\\path', 's3://bücket/中文']
    alphabet = ':@[]/?#%\\ abcdefABCDEF0123456789\x00\x01\x1f\x7f\t\n\r中é😀'
    rng = random.Random(0x5333494e444550)
    for _ in range(2304):
        value = rng.choice(bases)
        for _ in range(rng.randrange(1, 4)):
            at = rng.randrange(5, len(value) + 1); operation = rng.randrange(3)
            if operation == 0: value = value[:at] + rng.choice(alphabet) + value[at:]
            elif operation == 1 and at < len(value): value = value[:at] + value[at + 1:]
            else: value = value[:at] + rng.choice(alphabet) + value[min(at + 1, len(value)):]
        add('seeded-mutation', value)
    return rows

def boundary_cases():
    prefixes = [('long-host', 's3://', 'a'), ('zero-port', 's3://bucket:', '0'),
                ('long-path', 's3://bucket/', 'x')]
    return [(label, prefix + fill * (MAX - len(prefix))) for label, prefix, fill in prefixes]

def groups():
    return [('primary', corpus.cases()), ('independent', independent_cases()), ('boundaries', boundary_cases())]

def all_cases():
    return [(group + '/' + label, uri) for group, rows in groups() for label, uri in rows]

def body_receipt():
    value = original.validate_fixture(json.loads(gzip.decompress((HERE / 'data/bedrock_body_original.json.gz').read_bytes())))
    return value['receipt']

def observe(library, uri):
    result = original.observe(library, corpus.request(uri))
    if result['ok']:
        retained = result['body']['messages'][0]['content'][0]['document']['source']['s3Location']['uri']
        if retained != uri or result['model'] != corpus.request(uri)['request']['model'] or result['noop_tool']:
            raise ValueError('original successful S3 request changed the source URI or request identity')
        return dict(status=0, original_error=None, preserved_uri=retained,
                    body_sha256=hashlib.sha256(result['body_json'].encode()).hexdigest())
    if result['error'] != ERROR:
        raise ValueError('S3 probe hit an unrelated original error: ' + result['error'])
    return dict(status=URI, original_error=result['error'], preserved_uri=None, body_sha256=None)

def execution(rows):
    counts = {}
    for group in ('primary', 'independent', 'boundaries'):
        selected = [row for row in rows if row['label'].split('/', 1)[0] == group]
        counts[group] = dict(cases=len(selected), accepted=sum(row['status'] == 0 for row in selected),
                             rejected=sum(row['status'] == URI for row in selected))
    accepted = sum(row['status'] == 0 for row in rows)
    return dict(cases=len(rows), accepted=accepted, original_s3_errors=len(rows) - accepted,
                original_prepare_calls=2 * len(rows), original_uri_preservation_checks=accepted,
                original_body_serializations=2 * accepted, groups=counts,
                observations_sha256=original.observation_digest(rows))

def validate_fixture(value):
    if (value['schema'] != SCHEMA or value['recorder_sha256'] != original.digest(__file__)
            or value['corpus_sha256'] != original.digest(CORPUS)):
        raise ValueError('S3 recorder or corpus source identity changed')
    original.validate_receipt(value['receipt'])
    if value['receipt'] != body_receipt():
        raise ValueError('S3 original build receipt differs from retained full Bedrock evidence')
    rows = all_cases(); observed = value['observations']
    if value['cases_sha256'] != corpus.input_digest(rows) or len(rows) != len(observed):
        raise ValueError('S3 original input set changed')
    for (label, uri), row in zip(rows, observed, strict=True):
        if (set(row) != {'label', 'input_sha256', 'request_sha256', 'status', 'original_error', 'preserved_uri', 'body_sha256'}
                or row['label'] != label or row['input_sha256'] != hashlib.sha256(uri.encode()).hexdigest()
                or row['request_sha256'] != hashlib.sha256(original.wire(corpus.request(uri))).hexdigest()):
            raise ValueError('S3 original input identity changed')
        if row['status'] == 0:
            if row['preserved_uri'] != uri or row['original_error'] is not None or not isinstance(row['body_sha256'], str) or len(row['body_sha256']) != 64:
                raise ValueError('S3 successful original URI witness changed')
        elif row['status'] == URI:
            if row['original_error'] != ERROR or row['preserved_uri'] is not None or row['body_sha256'] is not None:
                raise ValueError('S3 failure is not the exact original URI error')
        else:
            raise ValueError('unexpected original S3 result')
    if value['execution'] != execution(observed):
        raise ValueError('S3 original observations differ from execution receipt')
    return value

def fixture():
    return validate_fixture(json.loads(gzip.decompress(FIXTURE.read_bytes())))

def record(path):
    library = original.load(os.environ['PIPECAT_BEDROCK_BODY_ORACLE'])
    if library.receipt != body_receipt(): raise ValueError('S3 original binary differs from retained Bedrock build')
    recorder, corpus_hash = original.digest(__file__), original.digest(CORPUS)
    rows = all_cases(); observed = []
    for label, uri in rows:
        observed.append(dict(label=label, input_sha256=hashlib.sha256(uri.encode()).hexdigest(),
            request_sha256=hashlib.sha256(original.wire(corpus.request(uri))).hexdigest(), **observe(library, uri)))
    if recorder != original.digest(__file__) or corpus_hash != original.digest(CORPUS):
        raise ValueError('S3 test sources changed during original execution')
    value = dict(schema=SCHEMA, receipt=library.receipt, recorder_sha256=recorder, corpus_sha256=corpus_hash,
                 cases_sha256=corpus.input_digest(rows), execution=execution(observed), observations=observed)
    validate_fixture(value); path = Path(path); path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(gzip.compress((json.dumps(value, sort_keys=True, separators=(',', ':')) + '\n').encode(), mtime=0))
    print(json.dumps(dict(status='PASS', fixture=str(path), fixture_sha256=original.digest(path), **value['execution'])), flush=True)

class BedrockS3UriTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.lib = load_module('services/bedrock_s3_uri'); cls.calls = cls.retained = cls.live = 0
        path = os.environ.get('PIPECAT_BEDROCK_BODY_ORACLE')
        cls.oracle = original.load(path) if path else None
        cls.evidence = fixture()
    @classmethod
    def tearDownClass(cls):
        print(json.dumps(dict(bedrock_s3_retained=cls.retained, fresh_original_prepare_calls=cls.live,
                             native_calls=cls.calls, original_counts=cls.evidence['execution']['groups'])), flush=True)
    def execute(self, data, offset=0, size=None, expected=None):
        if isinstance(data, str): data = data.encode()
        if size is None: size = len(data) - offset
        source = Buffer(data)
        result = self.lib.pc_bedrock_s3_uri_validate(source.ptr, source.size, offset, size); type(self).calls += 1
        self.assertEqual(source.bytes(), data); source.assert_canaries()
        if expected is not None: self.assertEqual(result, expected)
        return result
    def test_01_all_retained_and_fresh_original_results(self):
        primary = self.evidence['execution']['groups']['primary']
        self.assertEqual(primary,dict(cases=6240,accepted=2770,rejected=3470))
        for (label,uri),row in zip(all_cases(),self.evidence['observations'],strict=True):
            self.assertEqual(self.execute(uri),row['status'],label);type(self).retained+=1
            if self.oracle:
                actual=observe(self.oracle,uri);type(self).live+=2
                self.assertEqual(actual,{key:row[key] for key in actual},label)
    def test_02_offsets_unaligned_borrow_and_poison_outside_span(self):
        examples=[('s3://bucket/key',0),('s3://:\t@bücket/中文\x00 ',0),
                  ('s3://[::ffff:192.0.2.1]:00080/key',0),('s3://bucket?query',URI),
                  ('s3://user@bucket/key',URI),('s3://[1:2:3]/key',URI)]
        for uri,wanted in examples:
            raw=uri.encode()
            for offset in range(1,17):
                prefix=(b'\xff\x80?\x00' * 5)[:offset];suffix=b'\xfe\xed\xa0\x80#@?'
                self.execute(prefix+raw+suffix,offset,len(raw),wanted)
                buffer=Buffer(prefix+raw+suffix)
                pointer=C.c_void_p(buffer.ptr.value+offset)
                self.assertEqual(self.lib.pc_bedrock_s3_uri_validate(pointer,len(raw),0,len(raw)),wanted);type(self).calls+=1
                self.assertEqual(buffer.bytes(),prefix+raw+suffix);buffer.assert_canaries()
    def test_03_utf8_and_prefix_admission(self):
        invalid=[b'\xff',b'\xfe',b'\x80',b'\xc0\x80',b'\xc2',b'\xe0\x80\x80',
                 b'\xe2\x82',b'\xed\xa0\x80',b'\xf0\x80\x80\x80',b'\xf0\x9f\x98',
                 b'\xf4\x90\x80\x80',b'\xf5\x80\x80\x80',b'\xe2(\xa1']
        for fragment in invalid:
            for raw in (b's3://b'+fragment+b'/x',b's3://bucket/x'+fragment):self.execute(raw,expected=BAD)
        for raw in (b'',b's',b's3:',b's3:/',b'S3://bucket',b' s3://bucket',b's3:\n//bucket',
                    b'http://bucket',b'data:s3://bucket',b's3:\x00//bucket'):self.execute(raw,expected=BAD)
        for uri in ('s3://é/😀','s3://bucket/\x00middle','s3://bucket/\u0085\u2003\u2028'):
            self.execute(uri,expected=0)
        self.execute('s3://',expected=URI)
    def test_04_all_span_edges_and_foreign_guards(self):
        raw=b's3://bucket/key';n=len(raw)
        for offset in range(n+3):
            for size in (0,1,2,3,4,n+1,n+2,0xffffffff):self.execute(raw,offset,size,BAD)
        for offset,size in ((0xffffffff,5),(0xffffffff,0xffffffff),(0xfffffffe,2),(n,5)):
            self.execute(raw,offset,size,BAD)
        for size in range(5,n+1):self.execute(raw,0,size,URI if size==5 else 0)
        for pointer,size,status in [(C.c_void_p(1),MAX+1,1),(C.c_void_p(),1,2),(C.c_void_p((1<<64)-8),16,3)]:
            self.assertEqual(self.lib.pc_bedrock_s3_uri_validate(pointer,size,0,5),status<<32)
        self.assertEqual(self.lib.pc_bedrock_s3_uri_validate(None,0,0,0),BAD)
    def test_05_three_exact_one_mib_boundaries(self):
        observations={row['label']:row for row in self.evidence['observations']}
        for label,uri in boundary_cases():
            raw=uri.encode();self.assertEqual(len(raw),MAX)
            wanted=observations['boundaries/'+label];self.assertEqual(wanted['status'],0)
            self.assertEqual(wanted['preserved_uri'],uri)
            self.execute(raw,0,MAX,0)
            self.execute(raw,1,MAX,BAD);self.execute(raw,0,MAX+1,BAD)
        self.assertEqual(self.lib.pc_bedrock_s3_uri_validate(C.c_void_p(1),MAX+1,0,MAX),1<<32)
    def test_06_no_allocation_or_host_callbacks(self):
        tool=shutil.which('nm');self.assertIsNotNone(tool)
        result=subprocess.run([tool,'-D','--undefined-only',str(self.lib.hia_artifact)],check=True,capture_output=True,text=True)
        for name in ('malloc','calloc','realloc','free','rust','python'):
            self.assertNotIn(name,result.stdout.lower())
        source=(HIA_ROOT/'services/bedrock_s3_uri.hia').read_text()
        for instruction in ('buffer.try_new','owner.drop','runtimecall'):
            self.assertNotIn(instruction,source)
    def test_07_generation_and_native_source_receipt(self):
        subprocess.run([sys.executable,'-B',str(HIA_ROOT/'services/generate_bedrock_s3_uri.py'),'--check'],check=True,capture_output=True,text=True)
        claims=self.lib.hia_receipt['artifacts']['shared']['claims'];self.assertTrue(claims['direct_machine_code'])
        for name in ('fallback_used','c_codegen_used','rust_codegen_used','llvm_codegen_used','assembler_used'):self.assertFalse(claims[name])
        self.assertEqual(self.lib.hia_receipt['functions'],7)
    def test_08_original_evidence_tampering_fails_closed(self):
        value=self.evidence;success=next(i for i,row in enumerate(value['observations']) if row['status']==0)
        failure=next(i for i,row in enumerate(value['observations']) if row['status']==URI)
        def changed(index=None):
            item=dict(value);item['observations']=list(value['observations']);item['execution']=copy.deepcopy(value['execution'])
            if index is not None:item['observations'][index]=dict(value['observations'][index])
            return item
        item=changed(success);item['observations'][success]['preserved_uri']+='changed'
        with self.assertRaisesRegex(ValueError,'URI witness'):validate_fixture(item)
        item=changed(failure);item['observations'][failure]['original_error']='unrelated error'
        with self.assertRaisesRegex(ValueError,'exact original'):validate_fixture(item)
        item=changed(success);item['observations'][success]['body_sha256']='0'*64
        with self.assertRaisesRegex(ValueError,'observations differ'):validate_fixture(item)
        item=changed();item['execution']['original_prepare_calls']+=2
        with self.assertRaisesRegex(ValueError,'observations differ'):validate_fixture(item)
        for field in ('recorder_sha256','corpus_sha256'):
            item=changed();item[field]='0'*64
            with self.assertRaisesRegex(ValueError,'source identity'):validate_fixture(item)
        item=changed();item['receipt']=copy.deepcopy(value['receipt']);item['receipt']['artifact_sha256']='0'*64
        with self.assertRaisesRegex(ValueError,'differs from retained'):validate_fixture(item)

if __name__=='__main__':
    if len(sys.argv)==3 and sys.argv[1]=='--record-original':record(sys.argv[2])
    else:unittest.main()
