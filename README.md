# filewatcher

Simple file watcher using Python. Uses `watchdog` if available, otherwise falls back to a pure-Python polling backend (no external deps).

## Install (optional)
If you want the efficient backend:

```bash
pip install --break-system-packages -r requirements.txt
```

Or just use the built-in polling backend with `--backend polling` (no install required).

## Usage
- Basic (auto backend):
```bash
python filewatcher.py .
```
- Force polling backend and custom interval:
```bash
python filewatcher.py . --backend polling --interval 0.3
```
- Print JSON lines:
```bash
python filewatcher.py . --json
```
- Run a command on changes (events are in env `FILEWATCHER_EVENTS`):
```bash
python filewatcher.py src -c "pytest -q" --debounce 0.3
```

## CLI
- `path`: directory or file to watch
- `--include`: glob to include (repeatable)
- `--exclude`: glob to exclude (repeatable)
- `--events`: create|modify|delete|move|all
- `--recursive`/`--no-recursive`
- `--debounce`: quiet seconds before batching callback
- `--interval`: polling interval (polling backend)
- `--backend`: auto|watchdog|polling
- `--json`, `--quiet`, `-c/--command`
