#!/usr/bin/env python3
"""Record deterministic observations from the complete original Rust crate."""
from __future__ import annotations
import argparse,collections,ctypes as C,hashlib,json
from pathlib import Path
import build_context_oracle as original
from context_cases import groups,input_update,output_update,wire
HERE=Path(__file__).resolve().parent
def execute(lib,buffers):
 owned=[C.create_string_buffer(b) for b in buffers]
 args=[x for owner,b in zip(owned,buffers) for x in (owner,len(b))]
 result=lib.oracle_context(*args)
 if result==(1<<64)-1:raise ValueError('original Context transport rejected input')
 return result
def main():
 p=argparse.ArgumentParser(description=__doc__);p.add_argument('--oracle',type=Path,required=True);p.add_argument('--output',type=Path,default=HERE/'data/context_original.json');a=p.parse_args()
 lib=original.load(a.oracle);summaries=[];total=0
 for name,rows in groups():
  ih,oh=hashlib.sha256(),hashlib.sha256();counts=collections.Counter()
  for label,c in rows:
   buffers=wire(c)
   if any(len(b)>1<<20 for b in buffers):raise ValueError('case outside bounded ABI: '+label)
   input_update(ih,label,buffers);status=execute(lib,buffers);output_update(oh,status);counts[hex(status)]+=1;total+=1
  summaries.append(dict(name=name,cases=len(rows),input_sha256=ih.hexdigest(),output_sha256=oh.hexdigest(),statuses=dict(sorted(counts.items()))))
 fixture=dict(schema='pipecat.hia.context-fixture.v1',receipt=lib.receipt,cases_sha256=original.digest(HERE/'context_cases.py'),fixture_builder_sha256=original.digest(HERE/'context_fixture.py'),forest_builder_sha256=original.digest(HERE/'value_forest_fixture.py'),recorder_sha256=original.digest(__file__),groups=summaries,total_original_calls=total)
 a.output.parent.mkdir(parents=True,exist_ok=True);a.output.write_text(json.dumps(fixture,indent=2,sort_keys=True)+'\n')
 print(json.dumps(dict(status='PASS',original_calls=total,fixture=str(a.output),sha256=original.digest(a.output))),flush=True)
if __name__=='__main__':main()
