"""Prepare a clean checkout from the public, pinned distribution sources."""

import argparse
import hashlib
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tarfile
from tempfile import TemporaryDirectory
from urllib.request import Request, urlopen
from zipfile import ZipFile


ROOT = Path(__file__).resolve().parents[1]
GITHUB = 'https://github.com'
SOURCES = {
    'Datus-agent': ('Datus-ai/Datus-agent', 'Datus-agent-main', 'uv.lock'),
    'Datus-Plugins': ('Datus-ai/Datus-Plugins', 'Datus-Plugins-{revision}', 'datus-airflow-plugin/pyproject.toml'),
    'data-eng-bench': ('Snowflake-Labs/data-eng-bench', 'data-eng-bench', 'dataset.toml'),
    'WrenAI': ('Canner/WrenAI', 'WrenAI-main', 'core/wren/pyproject.toml'),
    'DAComp': ('ByteDance-Seed/DAComp', 'DAComp', 'dacomp-de/evaluation_suite/evaluate.py'),
}


def command(*args):
    subprocess.run(args, cwd=ROOT, check=True)


def download(url, path):
    print(f'Downloading {url}', flush=True)
    request = Request(url, headers={'User-Agent': 'data-engineering-agent-bootstrap'})
    with urlopen(request, timeout=120) as response, path.open('wb') as output:
        shutil.copyfileobj(response, output)


def check_hash(path, expected):
    with path.open('rb') as stream:
        actual = hashlib.file_digest(stream, 'sha256').hexdigest()
    if actual != expected:
        raise ValueError(f'Unexpected SHA-256 for {path}: {actual}. Restore the locked input before retrying.')


def validate_existing_checkout(target, revision):
    if (target / '.git').exists():
        head = subprocess.check_output(['git', '-C', str(target), 'rev-parse', 'HEAD'],
                                       text=True, timeout=15).strip()
        if head != revision:
            raise ValueError(f'{target} is at {head}; the runtime requires {revision}.')
        return
    marker = target / '.bootstrap-revision'
    if marker.is_file():
        if marker.read_text(encoding='ascii').strip() != revision:
            raise ValueError(f'{target} was installed for another revision; the runtime requires {revision}.')
        return
    print(f'Using existing archive without a revision marker: {target.relative_to(ROOT)}', flush=True)


def locked_sources(names, scratch):
    source_lock = dict(line.split() for line in (ROOT / 'locks/upstream-commits.txt').read_text().splitlines())
    vendor = ROOT / 'vendor'
    vendor.mkdir(exist_ok=True)
    for name in names:
        repo, local_name, marker = SOURCES[name]
        revision = source_lock[name]
        target = vendor / local_name.format(revision=revision)
        if (target / marker).is_file():
            validate_existing_checkout(target, revision)
            print(f'Using existing {target.relative_to(ROOT)}', flush=True)
            continue
        if target.exists():
            raise FileExistsError(f'Move the incomplete source directory aside: {target}')
        archive = scratch / f'{name}.tar.gz'
        download(f'https://codeload.github.com/{repo}/tar.gz/{revision}', archive)
        extracted = scratch / name
        extracted.mkdir()
        with tarfile.open(archive) as package:
            package.extractall(extracted, filter='data')
        folder, = extracted.iterdir()
        if not (folder / marker).is_file():
            raise FileNotFoundError(f'Locked source archive is missing {marker}: {repo}')
        (folder / '.bootstrap-revision').write_text(revision + '\n', encoding='ascii')
        shutil.move(folder, target)
    return source_lock


def recruiting_data(scratch):
    lock = {name: digest for digest, name in
            (line.split() for line in (ROOT / 'locks/data-sha256.txt').read_text().splitlines())}
    folder = 'datus-de-lever-quickstart'
    database = f'{folder}/lever_start.duckdb'
    destination = ROOT / 'data'
    if (destination / database).is_file():
        check_hash(destination / database, lock[database])
        return
    if (destination / folder).exists():
        raise FileExistsError(f'Move the incomplete data directory aside: {destination / folder}')
    archive = f'{folder}-v1.zip'
    package = scratch / archive
    download(f'{GITHUB}/Datus-ai/datus-quickstart-data/releases/download/data-engineering-v1/{archive}', package)
    check_hash(package, lock[archive])
    staging = scratch / 'recruitment'
    staging.mkdir()
    with ZipFile(package) as zipped:
        zipped.extractall(staging)
    check_hash(staging / database, lock[database])
    destination.mkdir(exist_ok=True)
    shutil.move(staging / folder, destination / folder)


def retail_data(revision, scratch):
    source_lock = (ROOT / 'locks/retail-source.txt').read_text().splitlines()
    digest, source_path = source_lock[0].split()
    warehouse = ROOT / 'vendor/data-eng-bench' / source_path
    if not warehouse.exists() or warehouse.stat().st_size < 1024:
        candidate = scratch / 'retail.duckdb'
        download(f'https://media.githubusercontent.com/media/Snowflake-Labs/data-eng-bench/{revision}/{source_path}', candidate)
        check_hash(candidate, digest)
        warehouse.parent.mkdir(parents=True, exist_ok=True)
        os.replace(candidate, warehouse)
    check_hash(warehouse, digest)
    cache = ROOT / 'workspaces/retail/dbt-dependencies'
    project = ROOT / 'vendor/data-eng-bench/base-image/dbt_models_duckdb'
    package_lock = cache / 'package-lock.yml'
    pinned_lock = project / 'package-lock.yml'
    if (cache / 'dbt_packages/dbt_utils/dbt_project.yml').is_file():
        # This cache contains packages from the pinned image. Match the upstream lock before reusing it.
        if not package_lock.is_file() or package_lock.read_text(encoding='utf-8') != pinned_lock.read_text(encoding='utf-8'):
            raise ValueError(f'The installed dbt packages do not match {pinned_lock}; move {cache} aside and retry.')
    else:
        image = source_lock[1].strip()
        command('docker', 'pull', image)
        package_dir = scratch / 'dbt_packages'
        container = subprocess.check_output(['docker', 'create', image], text=True).strip()
        try:
            command('docker', 'cp', f'{container}:/app/dbt_models_duckdb/dbt_packages', str(package_dir))
        finally:
            command('docker', 'rm', container)
        cache.mkdir(parents=True, exist_ok=True)
        if (cache / 'dbt_packages').exists():
            raise FileExistsError(f'Move the incomplete package cache aside: {cache / "dbt_packages"}')
        shutil.move(package_dir, cache / 'dbt_packages')
        shutil.copyfile(pinned_lock, package_lock)
    corrections = ROOT / 'projects/retail/data-repairs-v11/corrections.json'
    if not corrections.is_file():
        raise FileNotFoundError(f'Missing versioned repair mapping: {corrections}')


def python_environment(directory, lock):
    executable = ROOT / directory / ('Scripts/python.exe' if os.name == 'nt' else 'bin/python')
    if not executable.is_file():
        command('uv', 'venv', '--python', '3.12', directory)
    command('uv', 'pip', 'sync', '--python', str(executable), lock)
    return str(executable)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--check-only', action='store_true', help='Check local tools and the Docker Linux engine')
    parser.add_argument('--evaluation', action='store_true', help='Install the Windows benchmark tooling')
    parser.add_argument('--semantic-check', action='store_true', help='Prepare the optional semantic cross-check runtime')
    args = parser.parse_args()
    if os.name != 'nt' or sys.version_info < (3, 12):
        parser.error('The locked bootstrap requires Windows and Python 3.12 or later.')
    for tool in ('uv', 'docker'):
        if not shutil.which(tool):
            parser.error(f'Install {tool} before running bootstrap.')
    try:
        engine = subprocess.run(
            ['docker', 'info', '--format', '{{.OSType}}'], cwd=ROOT,
            check=True, capture_output=True, text=True, timeout=20,
        ).stdout.strip()
    except (subprocess.CalledProcessError, subprocess.TimeoutExpired):
        parser.error('Docker Linux engine is unreachable. Start Docker Desktop and check the active context.')
    if engine != 'linux':
        parser.error(f'Expected the Docker Linux engine, received {engine!r}.')
    if args.check_only:
        print(f'Python {sys.version.split()[0]}, uv on PATH, and Docker Linux engine available.')
        return

    sources = ['Datus-agent', 'Datus-Plugins', 'data-eng-bench']
    if args.evaluation:
        sources.append('DAComp')
    if args.semantic_check:
        sources.append('WrenAI')
    with TemporaryDirectory(prefix='bootstrap-', dir=ROOT) as temp:
        scratch = Path(temp)
        revisions = locked_sources(sources, scratch)
        recruiting_data(scratch)
        retail_data(revisions['data-eng-bench'], scratch)
    if not (ROOT / '.env').exists():
        shutil.copyfile(ROOT / '.env.example', ROOT / '.env')
    for project in ('recruitment', 'retail'):
        # Docker needs an existing mountpoint inside the read-only project bind.
        (ROOT / 'projects' / project / '.datus').mkdir(exist_ok=True)
    platform = python_environment('.venv', 'requirements.lock')
    python_environment('.venv-dbt', 'locks/dbt-windows.lock')
    plugin = ROOT / 'vendor' / f'Datus-Plugins-{revisions["Datus-Plugins"]}' / 'datus-airflow-plugin'
    command('uv', 'pip', 'install', '--python', platform, '--no-deps', str(plugin))
    command(platform, '-m', 'platform_app.lever', '--agent')
    command(platform, '-m', 'platform_app.runtime.prepare_fastembed')
    command(platform, '-m', 'platform_app.runtime.prepare_agent_web')
    if args.evaluation:
        evaluator = python_environment('.venv-eval', 'locks/harbor-windows.lock')
        for name in ('dacomp-windows', 'harbor-platform-windows', 'dacomp-charts-windows'):
            command('uv', 'pip', 'install', '--python', evaluator, '-r', f'locks/{name}.lock')
    if args.semantic_check:
        semantic = python_environment('.venv-wren', 'locks/wren-windows.lock')
        command('uv', 'pip', 'install', '--python', semantic, '--no-deps', './vendor/WrenAI-main/core/wren')
    print('Bootstrap complete. Configure the local .env, then start the workbench.')


if __name__ == '__main__':
    main()
