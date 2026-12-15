"""Fixed source-bound checked-Core composition; no prebuilt Core is admitted."""
from __future__ import annotations
import hashlib,json,re
from pathlib import Path
ROOT=Path(__file__).resolve().parent.parent
PROFILE='tts_alignment_aggregate_v1'
ENTRY='text/tts_alignment_aggregate'
PLAN=ENTRY+'.inputs.json'
UNITS=['protocol/utf8','text/word_completion_bank','numeric/float64_ops','text/tts_alignment_frames']
EXPORTS=['pc_tts_alignment_aggregate_'+x for x in ('new','step','snapshot','clear')]+['pc_tts_frame_identity_init','pc_tts_frame_identity_validate']
AUTHORS=['text/tts_alignment_aggregate_composition.py','text/generate_tts_alignment_aggregate.py',
 'text/tts_alignment_aggregate_core.py','text/tts_alignment_aggregate_layout.py','text/tts_alignment_frames_layout.py',
 'text/generate_word_completion.py','text/generate_segment_map.py','protocol/generate_json_number_format.py',
 'text/segment_map_core.py','text/word_completion_bank_core.py']
NAME=re.compile(r'[A-Za-z_][A-Za-z_0-9]{0,127}\Z')
MODULE=re.compile(r'[a-z_][a-z_0-9]*/[a-z_][a-z_0-9]*\Z')
HEADER='hia-asm.v1 hepta.hia.program.v8 pipecat_tts_alignment_aggregate\n'
def digest(data):return hashlib.sha256(data).hexdigest()
def wire(value):return (json.dumps(value,sort_keys=True,indent=2)+'\n').encode()
def strict_object(pairs):
    out={}
    for k,v in pairs:
        if k in out:raise ValueError('duplicate JSON key: '+k)
        out[k]=v
    return out
def ordinary(root,name):
    path=root/name
    if not path.is_file() or path.is_symlink() or path.resolve().parent!=path.parent.resolve():
        raise ValueError('composition input must be an ordinary file: '+name)
    return path
def split(raw,label):
    lines=raw.decode().splitlines(keepends=True)
    if not lines or not lines[0].startswith('hia-asm.v1 hepta.hia.program.v8 '):
        raise ValueError('unexpected primitive source header: '+label)
    rows=[];seen=set();at=1
    while at<len(lines):
        if not lines[at].strip():at+=1;continue
        match=re.match(r'fn ([A-Za-z_][A-Za-z_0-9]*)\(',lines[at])
        if match is None:raise ValueError('text outside function: '+label)
        name=match.group(1)
        if not NAME.fullmatch(name) or name in seen:raise ValueError('duplicate or invalid function: '+name)
        seen.add(name);end=at+1;calls=[]
        while end<len(lines) and lines[end].strip()!='end':
            line=lines[end].strip()
            if line.startswith('fn '):raise ValueError('unterminated function: '+name)
            if '= call.indirect(' in line:raise ValueError('indirect call is not a static closure')
            if re.search(r'=\s*call\(',line):
                call=re.fullmatch(r'.*=\s*call\([^)]*\)\s+(\{.*\})',line)
                if call is None:raise ValueError('unresolved call syntax: '+name)
                attrs=json.loads(call.group(1),object_pairs_hook=strict_object)
                callee=attrs.get('function')
                if not isinstance(callee,str) or not NAME.fullmatch(callee):raise ValueError('invalid callee')
                calls.append(callee)
            end+=1
        if end==len(lines):raise ValueError('unterminated function: '+name)
        body=''.join(lines[at:end+1]).encode()
        rows.append(dict(name=name,source=body,sha256=digest(body),calls=sorted(set(calls))))
        at=end+1
    return rows
def abi():
    return dict(schema='pipecat.hia.abi.v1',dependencies=[],core_composition=PROFILE,
                borrowed_exports=[dict(name=n,max_extent=1048576) for n in EXPORTS])

def closed_units(root):
    inputs={};units=[]
    for selected in UNITS:
        stack=[];visited=set();bodies=[];records=[]
        def visit(module):
            if not isinstance(module,str) or not MODULE.fullmatch(module):raise ValueError('invalid dependency module')
            if module in stack:raise ValueError('cyclic source dependency')
            if module in visited:return
            stack.append(module)
            source=ordinary(root,module+'.hia').read_bytes()
            rawabi=ordinary(root,module+'.abi.json').read_bytes()
            contract=json.loads(rawabi,object_pairs_hook=strict_object)
            if contract.get('schema')!='pipecat.hia.abi.v1' or 'core_composition' in contract:
                raise ValueError('source unit must retain its ordinary ABI: '+module)
            deps=contract.get('dependencies',[])
            if not isinstance(deps,list) or len(set(deps))!=len(deps):raise ValueError('invalid dependency inventory')
            for dep in deps:visit(dep)
            record=dict(module=module,source_sha256=digest(source),abi_sha256=digest(rawabi))
            if module in inputs and inputs[module]!=record:raise ValueError('input changed while planning')
            inputs[module]=record;records.append(record);split(source,module)
            bodies.append(source.split(b'\n',1)[1]);stack.pop();visited.add(module)
        visit(selected)
        raw=HEADER.encode()+b''.join(bodies)
        if len(raw)>1048576 or len(raw.split(b'\n'))>16384:raise ValueError('source unit exceeds unchanged parse limits')
        units.append(dict(module=selected,source=raw,inputs=records))
    return units,list(inputs.values())

def plan(source_root=ROOT):
    root=Path(source_root).resolve(strict=True)
    units,inputs=closed_units(root)
    driver=ordinary(root,ENTRY+'.hia').read_bytes()
    rawabi=ordinary(root,ENTRY+'.abi.json').read_bytes()
    if rawabi!=wire(abi()):raise ValueError('aggregate ABI differs from fixed profile')
    if len(driver)>1048576 or len(driver.split(b'\n'))>16384:raise ValueError('driver exceeds unchanged parse limits')
    inventory={};origins={}
    for module,raw in [(u['module'],u['source']) for u in units]+[(ENTRY,driver)]:
        for row in split(raw,module):
            name=row['name']
            if name in inventory and inventory[name]['source']!=row['source']:
                raise ValueError('conflicting duplicate function: '+name)
            inventory[name]=row;origins.setdefault(name,[]).append(module)
    for name,row in inventory.items():
        if any(callee not in inventory for callee in row['calls']):raise ValueError('missing static callee: '+name)
    base_names=[r['name'] for r in split(units[0]['source'],UNITS[0])]
    selected=[];active=set();done=set()
    def reach(name):
        if name in done:return
        if name in active:raise ValueError('unexpected recursive component: '+name)
        if name not in inventory:raise ValueError('missing closure root: '+name)
        active.add(name)
        for callee in inventory[name]['calls']:reach(callee)
        active.remove(name);done.add(name);selected.append(name)
    for name in base_names+EXPORTS:reach(name)
    inputs.append(dict(module=ENTRY,source_sha256=digest(driver),abi_sha256=digest(rawabi)))
    authors=[dict(path=name,sha256=digest(ordinary(root,name).read_bytes())) for name in AUTHORS]
    value=dict(schema='pipecat.hia.checked-core-composition.v1',profile=PROFILE,exports=EXPORTS,
        base_unit=UNITS[0],source_inputs=inputs,generator_inputs=authors,
        source_units=[dict(module=u['module'],source_sha256=digest(u['source']),source_bytes=len(u['source']),
                          source_lines=len(u['source'].splitlines()),inputs=u['inputs']) for u in units],
        driver=dict(module=ENTRY,source_sha256=digest(driver),source_bytes=len(driver),source_lines=len(driver.splitlines())),
        closure_roots=base_names+EXPORTS,selected_functions=selected,selected_function_count=len(selected),
        function_inventory=[dict(name=name,source_origins=origins[name],source_sha256=row['sha256'],calls=row['calls'])
                            for name,row in inventory.items()],complete_unique_function_count=len(inventory),
        source_transform='none; retained function bodies byte-identical',source_sha256=digest(driver))
    return value,units,driver,inventory

def input_material(source_root=ROOT):
    root=Path(source_root).resolve(strict=True)
    value,_,_,_=plan(root);material=wire(value)
    if ordinary(root,PLAN).read_bytes()!=material:raise ValueError('composition plan differs from exact current inputs')
    inputs=value['source_inputs']+[dict(path=r['path'],sha256=r['sha256'],kind='composition-author') for r in value['generator_inputs']]
    inputs.append(dict(path=PLAN,sha256=digest(material),kind='composition-plan'))
    return material,inputs

def compose_core(source_root=ROOT):
    from hepta.hia_agent_assembly import assemble_program,_parse_assembly_document
    from hepta.hia_program import verify_program
    from hepta.hia_program_tools import apply_program_patch,PATCH_SCHEMA_V2
    material,inputs=input_material(source_root)
    value,units,driver,inventory=plan(source_root)
    definitions={};unit_receipts=[];base=None
    for unit in units:
        checked=assemble_program(unit['source'])
        if base is None:base=checked
        for fn in checked.as_dict()['functions']:
            if fn['name'] in definitions and definitions[fn['name']]!=fn:
                raise ValueError('closed source definitions disagree')
            definitions[fn['name']]=fn
        unit_receipts.append(dict(module=unit['module'],source_sha256=digest(unit['source']),
                                  core_sha256=checked.sha256,whole_source_unit_verified=True))
    # Parsing open author text grants no authority. Actual parsed definitions
    # enter the public complete-Core patch gate after their callees are present.
    for fn in _parse_assembly_document(driver)['functions']:
        if fn['name'] in definitions:raise ValueError('aggregate driver shadows a closed dependency')
        definitions[fn['name']]=fn
    present={fn['name'] for fn in base.as_dict()['functions']};patches=[];batch=[]
    def patch(rows):
        nonlocal base
        request=dict(schema=PATCH_SCHEMA_V2,expected_sha256=base.sha256,interface_policy='migrate',
            edits=[dict(action='add_function',function=fn['name'],definition=fn) for fn in rows])
        base,receipt=apply_program_patch(base,request)
        patches.append(dict(request_sha256=digest(wire(request)),functions=[fn['name'] for fn in rows],**receipt))
    for name in value['selected_functions']:
        if name in present:continue
        if len(batch)==64:patch(batch);batch=[]
        batch.append(definitions[name]);present.add(name)
    if batch:patch(batch)
    checked=verify_program(base);document=checked.as_dict()
    actual=document['functions']
    if {fn['name'] for fn in actual}!=set(value['selected_functions']):raise ValueError('final Core function inventory differs')
    if any(fn!=definitions[fn['name']] for fn in actual):raise ValueError('composition changed original function definitions')
    if input_material(source_root)!=(material,inputs):raise ValueError('inputs changed during Core admission')
    stack=[document];nodes=0
    while stack:
        node=stack.pop();nodes+=1
        if isinstance(node,dict):stack.extend(node.values())
        elif isinstance(node,list):stack.extend(node)
    receipt=dict(schema='pipecat.hia.checked-core-composition-result.v1',profile=PROFILE,
        material_sha256=digest(material),source_inputs=inputs,source_units=unit_receipts,
        function_inventory=value['function_inventory'],selected_functions=value['selected_functions'],
        patches=patches,final_core_sha256=checked.sha256,final_core_bytes=len(checked.canonical_bytes),
        final_core_nodes=nodes,final_function_count=len(actual),source_transform='none',
        retained_definitions_unchanged=True,every_patch_whole_core_verified=True,final_whole_core_verified=True,
        private_parser_grants_no_admission=True,compiler_limits_unchanged=True,
        native_module_graph_used=False,production_runtime_host_calls=False)
    return checked,receipt
