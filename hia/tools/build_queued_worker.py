#!/usr/bin/env python3
"""Link the direct-HIA queued owner and its explicitly separate syscall carrier."""
from __future__ import annotations
import argparse
import hashlib
import importlib.util
import json
import os
from pathlib import Path
import platform
import subprocess
import sys

HIA=Path(__file__).resolve().parents[1]
MODULE="runtime/queued_worker"
OWNER=HIA/(MODULE+".hia")
CARRIER=HIA/"runtime/queued_worker_carrier.S"
_spec=importlib.util.spec_from_file_location("pipecat_queued_effect_tools",HIA/"tools/build_effect_runtime.py")
_base=importlib.util.module_from_spec(_spec);_spec.loader.exec_module(_base)
_hia_build=_base._hia_build
EXPECTED_EXPORTS=set("""
_pa_sat _pa_slot _pc_json_hex composition_arena_bytes composition_output_bytes
composition_queue_bytes lifecycle_commit_output_bytes lifecycle_state_bytes
owned_output_bytes owned_state_bytes owned_storage_bytes pc_json_value_parts_finite
pc_payload_state_bytes pc_payload_storage_bytes pc_queued_worker_composition_bytes
pc_queued_worker_init pc_queued_worker_step pc_queued_worker_storage_bytes
q_frame_properties queue_state_bytes
""".split())
ALLOWED_IMPORTS={"abort","malloc","calloc","free","memset","memcpy","memmove"}

def digest(value):return hashlib.sha256(value).hexdigest()
def file_hash(path):return digest(Path(path).read_bytes())
def write_json(path,value):path.write_text(json.dumps(value,indent=2,sort_keys=True)+"\n")

def source_hashes():
    files=[OWNER,OWNER.with_suffix(".abi.json"),CARRIER,Path(__file__).resolve(),
           HIA/"tools/build.py",HIA/"tools/build_effect_runtime.py",HIA/"toolchain.lock.json"]
    return {p.relative_to(HIA).as_posix():file_hash(p) for p in files}

def checked_owner(native):
    stem=native/MODULE
    raw=stem.with_suffix(".build.json").read_bytes()
    receipt=_hia_build.load_json(raw)
    assembled,inputs=_hia_build.module_inputs(OWNER,HIA)
    if (receipt.get("schema")!="pipecat.hia.module-build.v1"
        or receipt.get("status")!="NATIVE_EMITTED" or receipt.get("module")!=MODULE
        or receipt.get("source_sha256")!=file_hash(OWNER)
        or receipt.get("abi_sha256")!=file_hash(OWNER.with_suffix(".abi.json"))
        or receipt.get("inputs")!=inputs
        or receipt.get("assembled_source_sha256")!=digest(assembled)
        or receipt.get("compiler",{}).get("lock_sha256")!=file_hash(HIA/"toolchain.lock.json")):
        raise ValueError("queued owner receipt does not match current source/dependency/compiler bytes")
    artifact=receipt.get("artifacts",{}).get("object")
    if not isinstance(artifact,dict):raise ValueError("queued carrier requires a native object build")
    claims=artifact["claims"]
    if claims.get("direct_machine_code") is not True or any(claims.get(k) is not False for k in
         ("fallback_used","c_codegen_used","rust_codegen_used","llvm_codegen_used","assembler_used")):
        raise ValueError("queued owner must retain the direct-HIA build gate")
    obj=stem.with_suffix(".o").read_bytes()
    if digest(obj)!=artifact.get("artifact_sha256"):raise ValueError("queued owner artifact hash mismatch")
    symbols=_base.elf_inventory(obj)
    imports=set(symbols["undefined"])
    if (symbols["type"]!=1 or set(symbols["defined"])!=EXPECTED_EXPORTS
        or not imports.issubset(ALLOWED_IMPORTS) or not {"abort","calloc","free"}.issubset(imports)):
        raise ValueError("queued owner import/export profile changed: "+repr(symbols))
    return raw,obj,receipt,symbols

def build(destination,*,native_output=None,hepta=None):
    if (platform.system(),platform.machine(),sys.byteorder)!=("Linux","x86_64","little"):
        raise ValueError("queued carrier requires Linux x86-64")
    output=Path(destination).absolute()
    if output.exists() or output.is_symlink() or output.is_relative_to(HIA):
        raise ValueError("queued carrier output must be a fresh directory outside hia/")
    before=source_hashes()
    output.mkdir(parents=True,mode=0o700)
    commands=[]
    if native_output is None:
        compiler=hepta or os.environ.get("PIPECAT_HEPTA_ROOT")
        if not compiler:raise ValueError("set PIPECAT_HEPTA_ROOT or --hepta")
        native=output/"native"
        command=[sys.executable,"-I","-B",str(HIA/"tools/build.py"),"--hepta",
                 str(Path(compiler).resolve()),"--module",MODULE,"--kind","both",
                 "--output",str(native),"--jobs","1"]
        result=subprocess.run(command,capture_output=True,text=True,timeout=360)
        commands.append(dict(argv=command,returncode=result.returncode,stdout=result.stdout,stderr=result.stderr))
        if result.returncode:raise ValueError("queued HIA build failed: "+result.stderr+result.stdout)
    else:native=Path(native_output).resolve(strict=True)
    owner_raw,obj,receipt,symbols=checked_owner(native)
    (output/"owner.build.json").write_bytes(owner_raw)
    (output/"queued_worker.o").write_bytes(obj)
    carrier_raw=CARRIER.read_bytes()
    (output/"queued_worker_carrier.S").write_bytes(carrier_raw)
    assembler,linker=_base.tool_identity("as"),_base.tool_identity("ld")
    executable=output/"queued-worker"
    for command in (
        [assembler["path"],"--64","--fatal-warnings",str(output/"queued_worker_carrier.S"),
         "-o",str(output/"queued_worker_carrier.o")],
        [linker["path"],"-m","elf_x86_64","-static","-e","_start","--no-undefined",
         "--fatal-warnings","-z","noexecstack","-z","relro","-z","now","--build-id=none",
         str(output/"queued_worker_carrier.o"),str(output/"queued_worker.o"),"-o",str(executable)],
    ):
        result=subprocess.run(command,capture_output=True,text=True,timeout=60)
        commands.append(dict(argv=command,returncode=result.returncode,stdout=result.stdout,stderr=result.stderr))
        if result.returncode:raise ValueError("queued carrier link failed: "+result.stderr)
    inventory=_base.elf_inventory(executable.read_bytes())
    if (inventory["type"]!=2 or inventory["entry"]==0 or inventory["undefined"] or inventory["dynamic"]
        or inventory["interpreter"] or inventory["executable_stack"] or inventory["writable_executable_segment"]):
        raise ValueError("queued carrier ELF failed import/segment gate")
    if source_hashes()!=before or checked_owner(native)[:2]!=(owner_raw,obj):
        raise ValueError("queued carrier source/dependency/artifact changed during build")
    if file_hash(assembler["path"])!=assembler["sha256"] or file_hash(linker["path"])!=linker["sha256"]:
        raise ValueError("assembler/linker changed during build")
    report=dict(schema="pipecat.hia.queued-worker-build.v1",status="NATIVE_LINKED_NOT_EXECUTED",
        source_files=before,native_output=str(native),executable=str(executable),
        executable_sha256=file_hash(executable),executable_inventory=inventory,
        owner_receipt_sha256=digest(owner_raw),owner_object_sha256=digest(obj),
        owner_imports=symbols["undefined"],owner_exports=symbols["defined"],
        compiler=receipt["compiler"],inputs=receipt["inputs"],owner_module=MODULE,
        carrier_source_sha256=digest(carrier_raw),carrier_object_sha256=file_hash(output/"queued_worker_carrier.o"),
        assembler=assembler,linker=linker,commands=commands,
        claims=dict(owner_direct_hia_machine_code=True,owner_assembler_used=False,
            carrier_assembly_used=True,external_linker_used=True,syscall_carrier_explicit=True,
            c_or_rust_runtime_used=False,host_runtime_callbacks_used=False,
            dynamic_runtime_imports=False,hosted_build_driver=True,executable_qualified=False,
            whole_program_hia=False,complete_effect_runtime=False,async_scheduler=False,
            full_typed_frame_ownership=False,production_routes_replaced=False,whole_project_rewritten=False))
    write_json(output/"queued-worker.build.json",report)
    return report

def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output",type=Path,required=True)
    parser.add_argument("--native-output",type=Path)
    parser.add_argument("--hepta",type=Path,default=os.environ.get("PIPECAT_HEPTA_ROOT"))
    args=parser.parse_args()
    report=build(args.output,native_output=args.native_output,hepta=args.hepta)
    print(json.dumps({k:report[k] for k in ("status","executable","executable_sha256")}))
    return 0

if __name__=="__main__":
    try:raise SystemExit(main())
    except (OSError,ValueError,KeyError,subprocess.SubprocessError) as error:
        print("queued worker build refused: "+str(error),file=sys.stderr)
        raise SystemExit(1)
