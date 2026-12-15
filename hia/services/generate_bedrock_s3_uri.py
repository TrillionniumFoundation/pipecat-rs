#!/usr/bin/env python3
"""Emit the url 2.5.8 predicate used by Bedrock's s3:// media branch."""
from pathlib import Path
import argparse,json,sys
HERE=Path(__file__).resolve().parent
sys.path.insert(0,str(HERE.parent/'protocol'))
from generate_json_number_format import F
MAX=1<<20
BAD,URI=0x80000f01,0x80000f10
def eq(f,a,b):return f.cmp('eq',a,b)
def allof(f,*xs):
 v=xs[0]
 for x in xs[1:]:v=f.both(v,x)
 return v
def anyof(f,*xs):
 v=xs[0]
 for x in xs[1:]:v=f.either(v,x)
 return v
def byte(f,s,i):return f.cast(f.op('buffer.load',[s,f.cast(i,'usize')],'u8'),'u64')
def skip(f,s,i,stop):return f.call('_s3_skip',[s,i,stop])
def isdigit(f,c):return allof(f,f.cmp('ge',c,f.c(48)),f.cmp('le',c,f.c(57)))
def ishex(f,c):return anyof(f,isdigit(f,c),allof(f,f.cmp('ge',c,f.c(65)),f.cmp('le',c,f.c(70))),allof(f,f.cmp('ge',c,f.c(97)),f.cmp('le',c,f.c(102))))
def no(f):f.block('no');f.ret(f.c(False,'bool'))

def render():
 out=['hia-asm.v1 hepta.hia.program.v8 pipecat_bedrock_s3_uri\n']
 f=F('_s3_skip',['readbuf','u64','u64']);f.j('loop',*f.p)
 s,i,stop=f.block('loop',['readbuf','u64','u64']);f.br(f.cmp('lt',i,stop),'byte',[s,i,stop],'done',[i])
 s,i,stop=f.block('byte',['readbuf','u64','u64']);c=byte(f,s,i)
 ignored=anyof(f,*[eq(f,c,f.c(x)) for x in (9,10,13)])
 f.br(ignored,'loop',[s,f.add(i,f.c(1)),stop],'done',[i]);i,=f.block('done',['u64']);f.ret(i);out.append(f.end())
 f=F('_s3_ipv4',['readbuf','u64','u64'],'bool');s,start,stop=f.p;f.j('loop',s,stop,skip(f,s,start,stop),f.c(0),f.c(0),f.c(0));t=['readbuf']+['u64']*5
 a=f.block('loop',t);s,stop,i,parts,value,digits=a;f.br(f.cmp('lt',i,stop),'byte',a,'done',[parts,digits])
 a=f.block('byte',t);s,stop,i,parts,value,digits=a;c=byte(f,s,i)
 f.br(eq(f,c,f.c(46)),'dot',a,'digit',a+[c])
 a=f.block('dot',t);s,stop,i,parts,value,digits=a
 good=allof(f,f.cmp('lt',parts,f.c(3)),f.cmp('gt',digits,f.c(0)))
 f.br(good,'loop',[s,stop,skip(f,s,f.add(i,f.c(1)),stop),f.add(parts,f.c(1)),f.c(0),f.c(0)],'no',[])
 a=f.block('digit',t+['u64']);s,stop,i,parts,value,digits,c=a
 nextvalue=f.add(f.mul(value,f.c(10)),f.sub(c,f.c(48)))
 good=allof(f,isdigit(f,c),f.cmp('lt',digits,f.c(3)),anyof(f,eq(f,digits,f.c(0)),f.cmp('ne',value,f.c(0))),f.cmp('le',nextvalue,f.c(255)))
 f.br(good,'loop',[s,stop,skip(f,s,f.add(i,f.c(1)),stop),parts,nextvalue,f.add(digits,f.c(1))],'no',[])
 parts,digits=f.block('done',['u64','u64']);f.ret(allof(f,eq(f,parts,f.c(3)),f.cmp('gt',digits,f.c(0))));no(f);out.append(f.end())
 emit_ipv6(out)
 emit_authority(out)
 emit_public(out)
 return '\n'.join(out)

def emit_ipv6(out):
 f=F('_s3_ipv6',['readbuf','u64','u64'],'bool');s,start,stop=f.p;i=skip(f,s,start,stop)
 f.br(f.cmp('lt',i,stop),'first',[s,i,stop],'no',[])
 s,i,stop=f.block('first',['readbuf','u64','u64']);f.br(eq(f,byte(f,s,i),f.c(58)),'leading',[s,skip(f,s,f.add(i,f.c(1)),stop),stop],'loop',[s,stop,i,f.c(0),f.c(False,'bool')])
 s,i,stop=f.block('leading',['readbuf','u64','u64']);f.br(f.cmp('lt',i,stop),'leading_byte',[s,i,stop],'no',[])
 s,i,stop=f.block('leading_byte',['readbuf','u64','u64']);f.br(eq(f,byte(f,s,i),f.c(58)),'loop',[s,stop,skip(f,s,f.add(i,f.c(1)),stop),f.c(0),f.c(True,'bool')],'no',[])
 t=['readbuf','u64','u64','u64','bool'];a=f.block('loop',t);s,stop,i,count,compressed=a
 f.br(f.cmp('lt',i,stop),'piece',a,'done',[count,compressed])
 a=f.block('piece',t);s,stop,i,count,compressed=a;f.br(f.cmp('lt',count,f.c(8)),'hex',a+[i,f.c(0)],'no',[])
 ht=t+['u64','u64'];a=f.block('hex',ht);s,stop,i,count,compressed,start,digits=a
 f.br(allof(f,f.cmp('lt',i,stop),f.cmp('lt',digits,f.c(4))),'hex_byte',a,'after',a)
 a=f.block('hex_byte',ht);s,stop,i,count,compressed,start,digits=a
 f.br(ishex(f,byte(f,s,i)),'hex',[s,stop,skip(f,s,f.add(i,f.c(1)),stop),count,compressed,start,f.add(digits,f.c(1))],'after',a)
 a=f.block('after',ht);s,stop,i,count,compressed,start,digits=a
 f.br(f.cmp('gt',digits,f.c(0)),'nonempty',a,'no',[])
 a=f.block('nonempty',ht);s,stop,i,count,compressed,start,digits=a
 f.br(f.cmp('lt',i,stop),'delimiter',a,'done',[f.add(count,f.c(1)),compressed])
 a=f.block('delimiter',ht);s,stop,i,count,compressed,start,digits=a;c=byte(f,s,i)
 f.br(eq(f,c,f.c(46)),'ipv4',[s,start,stop,count,compressed],'colon',[s,stop,i,count,compressed,c])
 s,start,stop,count,compressed=f.block('ipv4',['readbuf','u64','u64','u64','bool']);good=f.call('_s3_ipv4',[s,start,stop],'bool');count=f.add(count,f.c(2))
 f.ret(allof(f,good,f.sel(compressed,f.cmp('lt',count,f.c(8)),eq(f,count,f.c(8)),'bool')))
 s,stop,i,count,compressed,c=f.block('colon',t+['u64']);f.br(eq(f,c,f.c(58)),'next',[s,stop,skip(f,s,f.add(i,f.c(1)),stop),f.add(count,f.c(1)),compressed],'no',[])
 a=f.block('next',t);s,stop,i,count,compressed=a;f.br(f.cmp('lt',i,stop),'next_byte',a,'no',[])
 a=f.block('next_byte',t);s,stop,i,count,compressed=a
 f.br(eq(f,byte(f,s,i),f.c(58)),'compress',a,'loop',a)
 a=f.block('compress',t);s,stop,i,count,compressed=a
 f.br(eq(f,compressed,f.c(False,'bool')),'loop',[s,stop,skip(f,s,f.add(i,f.c(1)),stop),count,f.c(True,'bool')],'no',[])
 count,compressed=f.block('done',['u64','bool']);f.ret(f.sel(compressed,f.cmp('lt',count,f.c(8)),eq(f,count,f.c(8)),'bool'));no(f);out.append(f.end())

def emit_authority(out):
 # rust-url drops the colon for an empty password, so both @ and :@ may
 # represent empty credentials. Any other authority userinfo is disallowed.
 f=F('_s3_authority',['readbuf','u64','u64'],'bool');s,start,stop=f.p;i=skip(f,s,start,stop)
 f.br(f.cmp('lt',i,stop),'initial',[s,i,stop],'no',[])
 s,i,stop=f.block('initial',['readbuf','u64','u64']);c=byte(f,s,i)
 f.br(eq(f,c,f.c(64)),'scan_start',[s,skip(f,s,f.add(i,f.c(1)),stop),stop],'maybe_colon',[s,i,stop,c])
 s,i,stop,c=f.block('maybe_colon',['readbuf']+['u64']*3);nextpos=skip(f,s,f.add(i,f.c(1)),stop)
 f.br(allof(f,eq(f,c,f.c(58)),f.cmp('lt',nextpos,stop)),'empty_password',[s,i,stop,nextpos],'scan_start',[s,i,stop])
 s,i,stop,nextpos=f.block('empty_password',['readbuf']+['u64']*3)
 f.br(eq(f,byte(f,s,nextpos),f.c(64)),'scan_start',[s,skip(f,s,f.add(nextpos,f.c(1)),stop),stop],'scan_start',[s,i,stop])
 s,start,stop=f.block('scan_start',['readbuf','u64','u64']);f.j('scan',s,start,stop,start)
 t=['readbuf']+['u64']*3;a=f.block('scan',t);s,start,stop,i=a;f.br(f.cmp('lt',i,stop),'scan_byte',a,'host_start',[s,start,stop])
 a=f.block('scan_byte',t);s,start,stop,i=a;c=byte(f,s,i)
 f.br(eq(f,c,f.c(64)),'no',[],'scan_not_at',a+[c])
 s,start,stop,i,c=f.block('scan_not_at',t+['u64']);f.br(eq(f,c,f.c(47)),'host_start',[s,start,stop],'scan',[s,start,stop,skip(f,s,f.add(i,f.c(1)),stop)])
 s,start,stop=f.block('host_start',['readbuf','u64','u64']);f.br(f.cmp('lt',start,stop),'host_byte',[s,start,stop],'no',[])
 s,start,stop=f.block('host_byte',['readbuf','u64','u64']);f.br(eq(f,byte(f,s,start),f.c(91)),'bracket',[s,start,stop,skip(f,s,f.add(start,f.c(1)),stop)],'opaque',[s,stop,start,f.c(0)])
 a=f.block('bracket',t);s,start,stop,i=a;f.br(f.cmp('lt',i,stop),'bracket_byte',a,'no',[])
 a=f.block('bracket_byte',t);s,start,stop,i=a;c=byte(f,s,i)
 f.br(eq(f,c,f.c(93)),'ipv6',[s,start,stop,i],'bracket_other',a+[c])
 s,start,stop,i,c=f.block('bracket_other',t+['u64']);f.br(anyof(f,eq(f,c,f.c(47)),eq(f,c,f.c(91))),'no',[],'bracket',[s,start,stop,skip(f,s,f.add(i,f.c(1)),stop)])
 s,start,stop,i=f.block('ipv6',t);good=f.call('_s3_ipv6',[s,f.add(start,f.c(1)),i],'bool')
 f.br(good,'host_end',[s,stop,skip(f,s,f.add(i,f.c(1)),stop)],'no',[])
 ot=['readbuf']+['u64']*3;a=f.block('opaque',ot);s,stop,i,count=a;f.br(f.cmp('lt',i,stop),'opaque_byte',a,'opaque_done',a)
 a=f.block('opaque_byte',ot);s,stop,i,count=a;c=byte(f,s,i)
 f.br(anyof(f,eq(f,c,f.c(58)),eq(f,c,f.c(47))),'opaque_done',a,'opaque_char',a+[c])
 s,stop,i,count,c=f.block('opaque_char',ot+['u64']);invalid=anyof(f,*[eq(f,c,f.c(x)) for x in (0,32,60,62,63,35,64,91,92,93,94,124)])
 f.br(invalid,'no',[],'opaque',[s,stop,skip(f,s,f.add(i,f.c(1)),stop),f.add(count,f.c(1))])
 s,stop,i,count=f.block('opaque_done',ot);f.br(f.cmp('gt',count,f.c(0)),'host_end',[s,stop,i],'no',[])
 s,stop,i=f.block('host_end',['readbuf','u64','u64']);f.br(f.cmp('lt',i,stop),'after_host',[s,stop,i],'yes',[])
 s,stop,i=f.block('after_host',['readbuf','u64','u64']);c=byte(f,s,i);f.br(eq(f,c,f.c(47)),'yes',[],'maybe_port',[s,stop,i,c])
 s,stop,i,c=f.block('maybe_port',['readbuf']+['u64']*3);f.br(eq(f,c,f.c(58)),'port',[s,stop,skip(f,s,f.add(i,f.c(1)),stop),f.c(0)],'no',[])
 a=f.block('port',ot);s,stop,i,value=a;f.br(f.cmp('lt',i,stop),'port_byte',a,'yes',[])
 a=f.block('port_byte',ot);s,stop,i,value=a;c=byte(f,s,i);f.br(anyof(f,eq(f,c,f.c(47)),eq(f,c,f.c(92))),'yes',[],'port_digit',a+[c])
 s,stop,i,value,c=f.block('port_digit',ot+['u64']);value=f.add(f.mul(value,f.c(10)),f.sub(c,f.c(48)))
 f.br(allof(f,isdigit(f,c),f.cmp('le',value,f.c(65535))),'port',[s,stop,skip(f,s,f.add(i,f.c(1)),stop),value],'no',[])
 f.block('yes');f.ret(f.c(True,'bool'));no(f);out.append(f.end())

def emit_public(out):
 f=F('pc_bedrock_s3_uri_validate',['readbuf','u32','u32'],'u32');s,start,size=f.p;start,size=f.cast(start,'u64'),f.cast(size,'u64');stop=f.add(start,size);extent=f.cast(f.op('buffer.len',[s],'usize'),'u64')
 f.br(allof(f,f.cmp('ge',size,f.c(5)),f.cmp('le',stop,extent)),'utf8',[s,start,stop],'bad',[])
 s,start,stop=f.block('utf8',['readbuf','u64','u64']);status=f.call('pc_utf8_validate_range',[s,f.cast(start,'usize'),f.cast(stop,'usize')],'u32')
 f.br(eq(f,status,f.c(0,'u32')),'prefix',[s,start,stop],'bad',[])
 s,start,stop=f.block('prefix',['readbuf','u64','u64']);good=f.c(True,'bool')
 for j,c in enumerate(b's3://'):good=f.both(good,eq(f,byte(f,s,f.add(start,f.c(j))),f.c(c)))
 f.br(good,'trim',[s,f.add(start,f.c(5)),stop],'bad',[])
 s,start,stop=f.block('trim',['readbuf','u64','u64']);f.br(f.cmp('gt',stop,start),'trim_byte',[s,start,stop],'invalid',[])
 s,start,stop=f.block('trim_byte',['readbuf','u64','u64']);last=f.sub(stop,f.c(1))
 f.br(f.cmp('le',byte(f,s,last),f.c(32)),'trim',[s,start,last],'query',[s,start,stop,start])
 t=['readbuf']+['u64']*3;a=f.block('query',t);s,start,stop,i=a;f.br(f.cmp('lt',i,stop),'query_byte',a,'authority',[s,start,stop])
 a=f.block('query_byte',t);s,start,stop,i=a;c=byte(f,s,i)
 f.br(anyof(f,eq(f,c,f.c(63)),eq(f,c,f.c(35))),'invalid',[],'query',[s,start,stop,f.add(i,f.c(1))])
 s,start,stop=f.block('authority',['readbuf','u64','u64']);valid=f.call('_s3_authority',[s,start,stop],'bool');f.ret(f.sel(valid,f.c(0,'u32'),f.c(URI,'u32'),'u32'))
 f.block('bad');f.ret(f.c(BAD,'u32'));f.block('invalid');f.ret(f.c(URI,'u32'));out.append(f.end())

def main():
 parser=argparse.ArgumentParser();parser.add_argument('--check',action='store_true');args=parser.parse_args()
 abi=dict(schema='pipecat.hia.abi.v1',dependencies=['protocol/utf8'],borrowed_exports=[dict(name='pc_bedrock_s3_uri_validate',max_extent=MAX)])
 for path,text in [(HERE/'bedrock_s3_uri.hia',render()),(HERE/'bedrock_s3_uri.abi.json',json.dumps(abi,indent=2)+'\n')]:
  if args.check:
   if not path.is_file() or path.read_text()!=text:raise SystemExit('generated source differs: '+str(path))
  else:path.write_text(text)

if __name__=='__main__':main()
