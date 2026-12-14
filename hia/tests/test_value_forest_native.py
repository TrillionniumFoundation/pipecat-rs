"""Actual native typed Value forest admission, structure and foreign-range qualification."""
from __future__ import annotations
import ctypes as C,hashlib,json,os,random,struct,subprocess,sys,tempfile,unittest
from pathlib import Path
from native import Buffer,load_module
from value_forest_fixture import Forest,Pool,mutate,reference,ROW,NONE,MAX
HERE=Path(__file__).resolve().parent;ROOT=HERE.parents[1];INVALID=0x80000801
class ValueForestTests(unittest.TestCase):
 @classmethod
 def setUpClass(cls):cls.lib=load_module("protocol/value_forest")
 def invoke(self,nodes,pool,expected=0):
  a,b=Buffer(nodes),Buffer(pool);before=[a.bytes(),b.bytes()]
  result=self.lib.pc_value_forest_validate(a.ptr,a.size,b.ptr,b.size)
  self.assertEqual(result,expected);self.assertEqual([a.bytes(),b.bytes()],before)
  a.assert_canaries();b.assert_canaries();return result
 def forest(self,*values):
  f=Forest()
  for value in values:f.add(value)
  return f.wire()
 def test_01_all_value_kinds_and_multiple_roots(self):
  values=[None,False,True,0,(1<<64)-1,-1,-(1<<63),0.0,-0.0,1.2345,5e-324,1.7976931348623157e308,
   "",'a\x00b\"\\\n',"é中😀",[],{},[None,[True],{"a":False}],{"":0,"A":[1,2],"é":{"中":"😀"}}]
  self.invoke(b"",b"\xff")
  for value in values:self.invoke(*self.forest(value))
  self.invoke(*self.forest(*values))
 def test_02_preorder_parent_end_and_child_count(self):
  nodes,pool=self.forest({"a":[1,{"k":2}],"b":[]},[3,4],{})
  self.assertTrue(reference(nodes,pool));self.invoke(nodes,pool)
  for index,field,value in [(0,1,0),(0,2,0),(0,2,99999),(0,3,99),(1,1,NONE),
   (1,2,2),(1,3,0),(2,1,0),(2,2,4),(3,1,3),(4,1,1),(6,1,0)]:
   altered=mutate(nodes,index,field,value)
   self.assertFalse(reference(altered,pool),(index,field,value))
   self.invoke(altered,pool,INVALID)
  self.invoke(nodes+b"\x00",pool,INVALID)
  self.invoke(nodes[:-1],pool,INVALID)
 def test_03_decoded_object_order_unique_and_utf8(self):
  nodes,pool=self.forest({"":None,"a":None,"é":None,"中":None,"😀":None})
  self.invoke(nodes,pool)
  rows=[struct.unpack("<8I2Q",nodes[i:i+ROW]) for i in range(0,len(nodes),ROW)]
  for field in [6,7]:
   bad=mutate(nodes,2,field,rows[1][field])
   if reference(bad,pool):continue
   self.invoke(bad,pool,INVALID)
  duplicate=mutate(mutate(nodes,2,6,rows[1][6]),2,7,rows[1][7]);self.invoke(duplicate,pool,INVALID)
  swapped=bytearray(nodes)
  swapped[ROW+24:ROW+32],swapped[2*ROW+24:2*ROW+32]=swapped[2*ROW+24:2*ROW+32],swapped[ROW+24:ROW+32]
  self.invoke(bytes(swapped),pool,INVALID)
  for raw in [b"\x80",b"\xc0\x80",b"\xed\xa0\x80",b"\xf4\x90\x80\x80",b"\xf0\x9f"]:
   f=Forest();f.add("");a,_=f.wire();a=mutate(a,0,5,len(raw));self.invoke(a,raw,INVALID)
  for value in ["", "\x00","\u007f","\u0080","\u07ff","\u0800","\ud7ff","\ue000","\uffff","\U00010000","\U0010ffff"]:
   self.invoke(*self.forest({"p":value}))
 def test_04_numbers_reserved_and_unused_fields(self):
  samples=[None,True,5,-5,1.0,"x",[],{}]
  for value in samples:
   nodes,pool=self.forest(value)
   self.invoke(mutate(nodes,0,9,1),pool,INVALID)
   self.invoke(mutate(nodes,0,0,8),pool,INVALID)
   self.invoke(mutate(nodes,0,6,1),pool,INVALID)
  for value,bits in [(True,2),(-1,1),(1.0,0x7ff0000000000000),(1.0,0xfff0000000000000),
   (1.0,0x7ff0000000000001),(1.0,0xfff8000000000000),(None,1),("",1),([],1),({},1)]:
   nodes,pool=self.forest(value);self.invoke(mutate(nodes,0,8,bits),pool,INVALID)
  for value in [None,1,[],{}]:
   nodes,pool=self.forest(value);self.invoke(mutate(nodes,0,4,1),pool,INVALID)
 def test_05_string_bounds_pool_sharing_and_deep_iteration(self):
  pool=Pool();pool.add(b"prefix\xffsuffix");f=Forest(pool);f.add({"s":"中"});f.add("中")
  self.invoke(*f.wire())
  nodes,pool=self.forest("x")
  for field,value in [(4,2),(5,2),(4,0xffffffff),(5,0xffffffff)]:
   self.invoke(mutate(nodes,0,field,value),pool,INVALID)
  f=Forest();f.add("x"*MAX);self.invoke(*f.wire())
  deep=[]
  depth=1024
  for i in range(depth):deep.append(struct.pack("<8I2Q",6,NONE if i==0 else i-1,depth+1,1,0,0,0,0,0,0))
  deep.append(struct.pack("<8I2Q",0,depth-1,depth+1,0,0,0,0,0,0,0))
  self.invoke(b"".join(deep),b"")
  many=self.forest([None]*((MAX//ROW)-1));self.invoke(*many)
 def test_06_seeded_forests_and_independent_stack_reference(self):
  rng=random.Random(0x56414c5545464f52)
  def value(depth=0):
   kind=rng.randrange(8 if depth<4 else 6)
   if kind==0:return None
   if kind==1:return bool(rng.randrange(2))
   if kind==2:return rng.randrange(-(1<<63),1<<64)
   if kind==3:return rng.uniform(-1e100,1e100)
   if kind==4:return "".join(rng.choice("ab\x00é中😀\n") for _ in range(rng.randrange(8)))
   if kind==5:return []
   if kind==6:return [value(depth+1) for _ in range(rng.randrange(5))]
   return {str(i)+rng.choice("aé中"):value(depth+1) for i in range(rng.randrange(5))}
  for i in range(512):
   nodes,pool=self.forest(*[value() for _ in range(rng.randrange(1,5))]);self.invoke(nodes,pool)
   for j in range(4):
    raw=bytearray(nodes);at=rng.randrange(len(raw));raw[at]^=1<<rng.randrange(8)
    expected=0 if reference(bytes(raw),pool) else INVALID
    self.invoke(bytes(raw),pool,expected)
 def test_07_foreign_guards_and_readonly_alias(self):
  node,pool=self.forest("x");a,b=Buffer(node),Buffer(pool)
  base=[a.ptr,a.size,b.ptr,b.size]
  for position in [0,2]:
   for pointer,length,status in [(C.c_void_p(1),MAX+1,1),(C.c_void_p(0),1,2),
    (C.c_void_p((1<<64)-8),16,3)]:
    args=base.copy();args[position]=pointer;args[position+1]=length
    result=self.lib.pc_value_forest_validate(*args)
    self.assertEqual(result>>32,status);self.assertEqual(result&0xffffffff,0)
  raw=struct.pack("<8I2Q",0,NONE,1,0,0,0,0,0,0,0);shared=Buffer(raw)
  self.assertEqual(self.lib.pc_value_forest_validate(shared.ptr,shared.size,shared.ptr,shared.size),0)
  shared.assert_canaries();a.assert_canaries();b.assert_canaries()
 def test_08_native_receipt_and_deterministic_generator(self):
  artifact=self.lib.hia_receipt["artifacts"]["shared"]
  claims=artifact["claims"]
  self.assertTrue(claims["direct_machine_code"])
  for key in ("fallback_used","c_codegen_used","rust_codegen_used","llvm_codegen_used","assembler_used"):self.assertFalse(claims[key])
  self.assertTrue(set(artifact["binary_inventory"]["unresolved_imports"])<=set(("abort","memcpy","memmove","memset")))
  with tempfile.TemporaryDirectory() as temporary:
   out=Path(temporary)/"value_forest.hia"
   subprocess.run([sys.executable,"-B",str(ROOT/"hia/protocol/generate_value_forest.py"),"--output",str(out)],check=True,capture_output=True,text=True)
   self.assertEqual(out.read_bytes(),(ROOT/"hia/protocol/value_forest.hia").read_bytes())
   self.assertEqual(out.with_suffix(".abi.json").read_bytes(),(ROOT/"hia/protocol/value_forest.abi.json").read_bytes())
if __name__=="__main__":unittest.main()
