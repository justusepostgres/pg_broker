from pathlib import Path
import hashlib,json,tarfile,io
root=Path.cwd();out=root/'benchmarks/omb/results/2026-11-11/spi-plan-build'
old=json.loads((root/'.dev/queryreset018-source-hashes.json').read_text())
verified=json.loads((root/'tests/results/2026-11-10-spi-plan-verified/verification.json').read_text())
replacements=['crates/extension/Cargo.toml','crates/extension/src/lib.rs','crates/extension/src/append_plan.rs']
for name in replacements:assert hashlib.sha256((root/name).read_bytes()).hexdigest()==verified['source_sha256'][name]
with tarfile.open(root/'.dev/omb-queryreset018-source.tar.gz') as archive:
 content={m.name:archive.extractfile(m).read() for m in archive.getmembers() if m.isfile()}
for name,digest in old.items():assert hashlib.sha256(content[name]).hexdigest()==digest
for name in replacements:content[name]=(root/name).read_bytes()
manifest={name:hashlib.sha256(data).hexdigest() for name,data in content.items()}
(out/'source-hashes.json').write_text(json.dumps(manifest,indent=2)+'\n')
bundle=root/'.dev/omb-spiplan018-source.tar.gz'
with tarfile.open(bundle,'w:gz') as archive:
 for name,data in content.items():
  info=tarfile.TarInfo(name);info.size=len(data);info.mode=0o644
  archive.addfile(info,io.BytesIO(data))
(out/'bundle.json').write_text(json.dumps(dict(sha256=hashlib.sha256(bundle.read_bytes()).hexdigest(),bytes=bundle.stat().st_size),indent=2)+'\n')
print(len(content),'frozen files',bundle.stat().st_size,'bytes')
