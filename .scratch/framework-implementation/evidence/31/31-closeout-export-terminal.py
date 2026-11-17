"""Export immutable terminal module reports, never active test logs."""
from pathlib import Path
import json
import tarfile
rows=[json.loads(line) for line in Path('/tmp/31-closeout-final-linux-progress.jsonl').read_text().splitlines()]
files={Path(row[key]) for row in rows for key in ('log','junit')}
files.update(Path('/tmp')/name for name in ('31-closeout-diagnostic-pause.json','31-closeout-final-legacy-image-identity.json'))
archive=Path('/tmp/31-closeout-terminal-part2.tar.gz')
assert not archive.exists()
with tarfile.open(archive,'w:gz') as out:
 for file in sorted(files):
  assert file.is_file() and not file.is_symlink() and file.name.startswith('31-closeout-')
  out.add(file,arcname=file.name,recursive=False)
print(json.dumps({'archive':str(archive),'terminalModules':len(rows),'files':len(files)}))
