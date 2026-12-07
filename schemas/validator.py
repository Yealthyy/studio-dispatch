"""Strict standard-library validator; paths use portable relative POSIX syntax."""
import hashlib
import json
import math
import re
from pathlib import Path, PureWindowsPath

IDENTIFIER = re.compile(r"^[A-Za-z0-9_-]{1,128}$")
SHA256 = re.compile(r"^[0-9a-f]{64}$")
FIELDS = {'schema_version', 'project_id', 'shot_id', 'shot_version',
          'candidate_id', 'seed', 'workflow_hash', 'model_manifest', 'inputs',
          'width', 'height', 'fps', 'frames', 'output_contract'}


def canonical(value):
    return json.dumps(value, ensure_ascii=False, sort_keys=True,
                      separators=(',', ':'), allow_nan=False).encode('utf-8')


def digest(path):
    h = hashlib.sha256()
    with Path(path).open('rb') as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b''):
            h.update(chunk)
    return h.hexdigest()


def identifier(value):
    if not isinstance(value, str) or not IDENTIFIER.fullmatch(value):
        raise ValueError('invalid identifier')
    return value


def safe_path(root, value):
    if (not isinstance(value, str) or not value or '\\' in value or ':' in value
            or '\x00' in value or PureWindowsPath(value).is_absolute()
            or value.startswith('/') or any(p in ('', '.', '..') for p in value.split('/'))):
        raise ValueError('path must be a safe relative POSIX path')
    # Windows ADS, reserved names and trailing dot/space are unsafe on every OS.
    reserved = {'CON', 'PRN', 'AUX', 'NUL'} | {f'{p}{i}' for p in ('COM', 'LPT') for i in range(1, 10)}
    for part in value.split('/'):
        if (any(c in part for c in '<>"|?*') or any(ord(c) < 32 for c in part)
                or part.endswith((' ', '.')) or part.split('.')[0].upper() in reserved):
            raise ValueError('nonportable path')
    root = Path(root).resolve()
    target = (root / value).resolve()
    if not target.is_relative_to(root):
        raise ValueError('path escapes root, including symlink')
    return target


def _hash(value):
    if not isinstance(value, str) or not SHA256.fullmatch(value):
        raise ValueError('expected lowercase sha256')


def _integer(value, low, high):
    if type(value) is not int or not low <= value <= high:
        raise ValueError('integer outside supported range')


def validate_spec(spec):
    if not isinstance(spec, dict) or set(spec) != FIELDS:
        raise ValueError('missing or unknown shot_spec fields')
    if type(spec['schema_version']) is not int or spec['schema_version'] != 1:
        raise ValueError('schema_version must be 1')
    for key in ('project_id', 'shot_id', 'candidate_id'):
        identifier(spec[key])
    _integer(spec['shot_version'], 1, 2**31 - 1)
    _integer(spec['seed'], 0, 2**64 - 1)
    _hash(spec['workflow_hash'])
    for key in ('width', 'height'):
        _integer(spec[key], 64, 16384)
        if spec[key] % 8:
            raise ValueError('dimensions must be multiples of 8')
    fps = spec['fps']
    if type(fps) not in (int, float) or not math.isfinite(fps) or not 1 <= fps <= 240:
        raise ValueError('invalid fps')
    _integer(spec['frames'], 1, 1000000)
    for key, id_key in (('model_manifest', 'id'), ('inputs', 'asset_id')):
        entries = spec[key]
        if not isinstance(entries, list) or (key == 'model_manifest' and not entries):
            raise ValueError('invalid manifest')
        seen = set()
        for entry in entries:
            if not isinstance(entry, dict) or set(entry) != {id_key, 'sha256', 'path'}:
                raise ValueError('manifest requires id, sha256 and local relative path')
            identifier(entry[id_key])
            _hash(entry['sha256'])
            safe_path(Path.cwd(), entry['path'])
            if entry[id_key] in seen:
                raise ValueError('duplicate manifest id')
            seen.add(entry[id_key])
    contract = spec['output_contract']
    if not isinstance(contract, dict) or set(contract) != {'paths', 'format'}:
        raise ValueError('output_contract requires paths and format')
    if contract['format'] not in ('mp4', 'png', 'wav') or not isinstance(contract['paths'], list) or not contract['paths']:
        raise ValueError('invalid output contract')
    if not all(isinstance(path, str) for path in contract['paths']):
        raise ValueError('output paths must be strings')
    if len(set(contract['paths'])) != len(contract['paths']):
        raise ValueError('duplicate output path')
    for path in contract['paths']:
        safe_path(Path.cwd(), path)
        if not path.endswith('.' + contract['format']):
            raise ValueError('output suffix disagrees with format')
    canonical(spec)
    return spec


def spec_hash(spec):
    validate_spec(spec)
    return hashlib.sha256(canonical(spec)).hexdigest()


def dry_run(spec, asset_root, workflow, node_classes):
    """Verify local files and allowed node classes before any submission."""
    validate_spec(spec)
    if not isinstance(workflow, dict) or not workflow or hashlib.sha256(canonical(workflow)).hexdigest() != spec['workflow_hash']:
        raise ValueError('workflow hash mismatch')
    for node in workflow.values():
        if not isinstance(node, dict) or node.get('class_type') not in node_classes:
            raise ValueError('unsupported workflow node')
    for key in ('model_manifest', 'inputs'):
        for entry in spec[key]:
            path = safe_path(asset_root, entry['path'])
            if not path.is_file() or digest(path) != entry['sha256']:
                raise ValueError('missing or corrupt local asset')
    return True
