"""Export completed local evidence after both validation phases are terminal."""
from pathlib import Path
import json
import tarfile
root = Path('/tmp')
for name in ('31-closeout-final-linux-results.json', '31-closeout-serial-results.json'):
    assert (root / name).is_file(), 'validation_not_terminal:' + name
archive = root / '31-closeout-terminal-final.tar.gz'
assert not archive.exists(), 'do_not_overwrite_export'
exclude = {'31-closeout-state.json', '31-closeout-docs.py'}
files = [p for p in sorted(root.glob('31-closeout-*'))
         if p.name not in exclude and p.suffix in {'.xml', '.log', '.json', '.jsonl', '.txt', '.py'}
         and p.is_file() and not p.is_symlink()]
with tarfile.open(archive, 'w:gz') as target:
    for source in files:
        target.add(source, arcname=source.name, recursive=False)
print(json.dumps({'archive': str(archive), 'files': len(files), 'terminalPhases': 2}))
